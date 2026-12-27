package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

var (
	// ErrReplicatedSQLTransactionUnsupported fences every SQL shape whose exact
	// byte-native meaning is not represented by this narrow RF3 lowering.
	ErrReplicatedSQLTransactionUnsupported = errors.New(
		"gateway: SQL mutation shape is unavailable for replicated transactions",
	)
	// ErrReplicatedSQLTransactionMixed prevents one request from crossing the RF3
	// and legacy authorities. The request is refused before either transport runs.
	ErrReplicatedSQLTransactionMixed = errors.New(
		"gateway: SQL transaction mixes replicated and non-replicated tables",
	)
	// ErrReplicatedSQLTransactionDuplicate reports two statements that target the
	// same physical relation key. The replicated apply planner deliberately folds
	// duplicate keys, which is not SQL's statement-order affected-row contract.
	ErrReplicatedSQLTransactionDuplicate = errors.New(
		"gateway: replicated SQL transaction repeats a relation key",
	)
	errPreparedDirectFallback = errors.New(
		"gateway: prepared direct lowering requires a linearizable preimage",
	)
)

type replicatedSQLPreimageMode uint8

const (
	replicatedSQLLinearizablePreimage replicatedSQLPreimageMode = iota
	replicatedSQLCommittedLeaderPreimage
)

type replicatedSQLBoundStatement struct {
	prepared             *PreparedPlan
	bound                *BoundWritePlan
	profile              ReplicatedTableProfile
	assignmentExpression *query.DMLStatement
	// updateExec is allocated only for computed SET expressions. A plain
	// full-document UPDATE never touches it, so keeping the ~6KB query.Exec
	// inline would tax every single-statement write lowering.
	updateExec      *query.Exec
	conflictProgram []byte
	// int64Delta is a JID1 or JID2 operation descriptor for the prepared direct lane.
	// It is populated only when the exact point UPDATE can execute atomically at
	// the replicated apply index, so no gateway preimage is retained or read.
	int64Delta []byte
}

type replicatedSQLMutationIdentity struct {
	target      int
	relation    replication.RelationID
	key         []byte
	table       string
	uniqueIndex string
	kind        replication.MutationKind
}

// preparedDirectUpdateCandidate is the private precheck for the committed
// preimage lane. It is intentionally stricter than the ordinary RF3 lowerer:
// one exact primary-key row, declared column assignments, no maintained
// global indexes, and no assignment that can move the primary key.
func preparedDirectUpdateCandidate(
	queries []Query,
	statement *replicatedSQLBoundStatement,
	profile ReplicatedTableProfile,
) bool {
	if len(queries) != 1 || statement == nil || statement.prepared == nil ||
		statement.bound == nil || statement.profile.Relation == 0 ||
		statement.profile.Relation != profile.Relation {
		return false
	}
	prepared, bound := statement.prepared, statement.bound
	update := prepared.statement.Update
	if prepared.statement.Kind != sqlast.KindUpdate || bound.kind != sqlast.KindUpdate ||
		update == nil || len(update.Assignments) == 0 || len(bound.updateAssignments) == 0 ||
		len(prepared.writeGlobalIndexes) != 0 ||
		!replicatedSQLExactPrimaryFilter(update.Filter, profile.PrimaryKeys) ||
		replicatedSQLUpdateAssignsPrimary(update, profile.PrimaryKeys) {
		return false
	}
	_, ok := replicatedSQLExactConstraint(bound.constraints, len(profile.PrimaryKeys))
	return ok
}

func preparedDirectDeleteReturningCandidate(
	queries []Query,
	statement *replicatedSQLBoundStatement,
	profile ReplicatedTableProfile,
) bool {
	if len(queries) != 1 || statement == nil || statement.prepared == nil ||
		statement.bound == nil || statement.profile.Relation == 0 ||
		statement.profile.Relation != profile.Relation {
		return false
	}
	prepared, bound := statement.prepared, statement.bound
	del := prepared.statement.Delete
	if prepared.statement.Kind != sqlast.KindDelete || bound.kind != sqlast.KindDelete ||
		del == nil || del.Returning == nil || del.All ||
		len(del.OrderBy) != 0 || del.Limit != nil ||
		len(prepared.writeGlobalIndexes) != 0 ||
		!replicatedSQLExactPrimaryFilter(del.Filter, profile.PrimaryKeys) {
		return false
	}
	_, ok := replicatedSQLExactConstraint(bound.constraints, len(profile.PrimaryKeys))
	return ok
}

func replicatedSQLUpdateAssignsPrimary(update *sqlast.UpdateStmt, primaries []string) bool {
	if update == nil || len(update.Assignments) == 0 || len(primaries) == 0 {
		return false
	}
	for _, primary := range primaries {
		if len(primary) < 2 || primary[0] != '/' {
			continue
		}
		encoded := primary[1:]
		if strings.IndexByte(encoded, '/') >= 0 {
			continue
		}
		column := encoded
		if strings.IndexByte(encoded, '~') >= 0 {
			column = strings.ReplaceAll(strings.ReplaceAll(encoded, "~1", "/"), "~0", "~")
		}
		for _, assignment := range update.Assignments {
			if assignment.Column == column {
				return true
			}
		}
	}
	return false
}

// planReplicatedSQLTransaction is the allocation-focused lowering seam for
// mutations that require no indexed pre-read. Production durable execution
// always supplies its explicit ReplicatedExecutor through the WithData form.
func (executor *Executor) planReplicatedSQLTransaction(
	ctx context.Context,
	snapshot *Snapshot,
	queries []Query,
	profile Profile,
) ([]ReplicatedTransactionTarget, bool, error) {
	return executor.planReplicatedSQLTransactionWithData(ctx, snapshot, queries, profile, nil)
}

func (executor *Executor) planReplicatedSQLTransactionWithData(
	ctx context.Context,
	snapshot *Snapshot,
	queries []Query,
	profile Profile,
	data *ReplicatedExecutor,
) ([]ReplicatedTransactionTarget, bool, error) {
	return executor.planReplicatedSQLTransactionWithDataMode(
		ctx, snapshot, queries, profile, data,
		replicatedSQLLinearizablePreimage,
	)
}

type replicatedSQLPlanWorkspace struct {
	argsBuf           []any
	numArgsBuf        []query.Number
	strArgsBuf        []string
	boundWrites       []BoundWritePlan
	statements        []replicatedSQLBoundStatement
	bindScratch       sqldriver.ConstraintBindScratch
	insertLayout      query.InsertFlatLayout
	insertPlan        sqldriver.FlatInsertPlan
	insertTape        []vibejson.IndexEntry
	insertDocArena    []byte
	insertDocs        [][]byte
	insertDocBorrowed bool
	insertReuse       insertBindBuffers
	keyScalar         [replication.MaxMutationKeyBytes + 16]byte
}

func (ws *replicatedSQLPlanWorkspace) reset() {
	for i := range ws.boundWrites {
		b := &ws.boundWrites[i]
		if b.reuse != nil {
			// Returned mutation keys and values borrow this byte arena.
			// Only recycle the routing metadata after planning returns.
			b.reuse.arena = nil
		}
		b.resetWrite()
	}
	if cap(ws.boundWrites) > 512 {
		ws.boundWrites = nil
	} else {
		ws.boundWrites = ws.boundWrites[:0]
	}
	clear(ws.statements)
	if cap(ws.statements) > 512 {
		ws.statements = nil
	} else {
		ws.statements = ws.statements[:0]
	}
	clear(ws.argsBuf)
	if cap(ws.argsBuf) > 1024 {
		ws.argsBuf = nil
	} else {
		ws.argsBuf = ws.argsBuf[:0]
	}
	clear(ws.numArgsBuf)
	if cap(ws.numArgsBuf) > 1024 {
		ws.numArgsBuf = nil
	} else {
		ws.numArgsBuf = ws.numArgsBuf[:0]
	}
	clear(ws.strArgsBuf)
	if cap(ws.strArgsBuf) > 1024 {
		ws.strArgsBuf = nil
	} else {
		ws.strArgsBuf = ws.strArgsBuf[:0]
	}
	ws.bindScratch.Reset()
	ws.insertPlan.Reset()
	clear(ws.insertDocs)
	if cap(ws.insertDocs) > 1024 {
		ws.insertDocs = nil
	} else {
		ws.insertDocs = ws.insertDocs[:0]
	}
	if cap(ws.insertTape)*32 > maxPooledInsertBytes {
		ws.insertTape = nil
	} else {
		ws.insertTape = ws.insertTape[:0]
	}
	if ws.insertDocBorrowed || cap(ws.insertDocArena) > maxPooledInsertBytes {
		ws.insertDocArena = nil
	} else {
		ws.insertDocArena = ws.insertDocArena[:0]
	}
	ws.insertDocBorrowed = false
}

func (ws *replicatedSQLPlanWorkspace) prepare(queryCount, totalParams int) {
	if cap(ws.argsBuf) < totalParams {
		ws.argsBuf = make([]any, 0, totalParams)
	} else {
		ws.argsBuf = ws.argsBuf[:0]
	}
	if cap(ws.numArgsBuf) < totalParams {
		ws.numArgsBuf = make([]query.Number, 0, totalParams)
	} else {
		ws.numArgsBuf = ws.numArgsBuf[:0]
	}
	if cap(ws.strArgsBuf) < totalParams {
		ws.strArgsBuf = make([]string, 0, totalParams)
	} else {
		ws.strArgsBuf = ws.strArgsBuf[:0]
	}
	if cap(ws.boundWrites) < queryCount {
		ws.boundWrites = make([]BoundWritePlan, queryCount)
	} else {
		ws.boundWrites = ws.boundWrites[:queryCount]
	}
	ws.bindScratch.Reserve(queryCount, queryCount)
}

func (ws *replicatedSQLPlanWorkspace) appendRuntimeArgs(params []shardservice.Param) ([]any, error) {
	if len(params) == 0 {
		return nil, nil
	}
	start := len(ws.argsBuf)
	end := start + len(params)
	ws.argsBuf = ws.argsBuf[:end]
	ws.numArgsBuf = ws.numArgsBuf[:end]
	ws.strArgsBuf = ws.strArgsBuf[:end]
	args := ws.argsBuf[start:end:end]
	nums := ws.numArgsBuf[start:end:end]
	strs := ws.strArgsBuf[start:end:end]
	for i := range params {
		if !params[i].Valid() {
			return nil, fmt.Errorf("%w: parameter %d has invalid kind %d",
				ErrPlanParameters, i+1, params[i].Kind)
		}
		args[i] = params[i].RuntimeRef(&nums[i], &strs[i])
	}
	return args, nil
}

var replicatedSQLPlanWorkspacePool = sync.Pool{
	New: func() any {
		return &replicatedSQLPlanWorkspace{}
	},
}

func (executor *Executor) planReplicatedSQLTransactionWithDataMode(
	ctx context.Context,
	snapshot *Snapshot,
	queries []Query,
	profile Profile,
	data *ReplicatedExecutor,
	preimageMode replicatedSQLPreimageMode,
) (targets []ReplicatedTransactionTarget, handled bool, err error) {
	return executor.planReplicatedSQLTransactionPrepared(
		ctx, snapshot, queries, profile, data, preimageMode, false, nil,
	)
}

func (executor *Executor) planReplicatedSQLTransactionPrepared(
	ctx context.Context,
	snapshot *Snapshot,
	queries []Query,
	profile Profile,
	data *ReplicatedExecutor,
	preimageMode replicatedSQLPreimageMode,
	typedValidated bool,
	outSinglePrepared **PreparedPlan,
) (targets []ReplicatedTransactionTarget, handled bool, err error) {
	if executor == nil || snapshot == nil ||
		len(queries) == 0 {
		return nil, false, nil
	}
	if preimageMode == replicatedSQLCommittedLeaderPreimage && len(queries) != 1 {
		return nil, true, errPreparedDirectFallback
	}
	ws := replicatedSQLPlanWorkspacePool.Get().(*replicatedSQLPlanWorkspace)
	defer func() {
		ws.reset()
		replicatedSQLPlanWorkspacePool.Put(ws)
	}()
	totalParams := 0
	for index := range queries {
		totalParams += len(queries[index].Params)
	}
	ws.prepare(len(queries), totalParams)
	var inlineStatements [4]replicatedSQLBoundStatement
	var statements []replicatedSQLBoundStatement
	if len(queries) <= len(inlineStatements) {
		statements = inlineStatements[:len(queries)]
	} else {
		if cap(ws.statements) < len(queries) {
			ws.statements = make([]replicatedSQLBoundStatement, len(queries))
		} else {
			ws.statements = ws.statements[:len(queries)]
		}
		statements = ws.statements
	}
	var expressionCancel *query.CancelFlag
	committedPreimageRead := false
	if preimageMode == replicatedSQLCommittedLeaderPreimage {
		defer func() {
			// Only errors derived from a successfully read committed row need
			// a fresh linearizable evaluation. Binding/transport/fence errors
			// retain their original class without repeating unrelated work.
			if !committedPreimageRead || err == nil || errors.Is(err, errPreparedDirectFallback) {
				return
			}
			if ctx != nil && context.Cause(ctx) != nil {
				err = context.Cause(ctx)
				return
			}
			err = errors.Join(errPreparedDirectFallback, err)
		}()
	}
	var stopExpressionCancel func() bool
	defer func() {
		if stopExpressionCancel != nil {
			stopExpressionCancel()
		}
		for index := range statements {
			if statements[index].updateExec != nil {
				statements[index].updateExec.Release()
			}
			if statements[index].assignmentExpression != nil {
				statements[index].assignmentExpression.Release()
			}
		}
	}()
	replicatedCount := 0
	var insertBytes uint64
	var kept *keptInsertRows
	if len(queries) == 1 {
		kept = keptInsertRowsFrom(ctx)
	}
	for index := range queries {
		if !typedValidated {
			if err := validateTypedQuery(ctx, &queries[index]); err != nil {
				return nil, false, err
			}
		}
		args, err := ws.appendRuntimeArgs(queries[index].Params)
		if err != nil {
			return nil, false, err
		}
		prepared, err := snapshot.Prepare(ctx, queries[index].SQL)
		if err != nil {
			return nil, false, err
		}
		if len(queries) == 1 && outSinglePrepared != nil {
			*outSinglePrepared = prepared
		}
		if prepared.statement.Kind == sqlast.KindSelect {
			return nil, false, ErrExecRequiresMutation
		}
		entry, replicated := snapshot.replicatedTableAtBytes(
			byteview.Bytes(prepared.table),
		)
		var tableProfile ReplicatedTableProfile
		if replicated {
			if insert := prepared.statement.Insert; prepared.statement.Kind == sqlast.KindInsert && insert != nil {
				if insert.Source != nil {
					return nil, true, ErrReplicatedSQLTransactionUnsupported
				}
				if insert.OnConflictUpdate != nil && !replicatedConflictActionSupported(insert.OnConflictUpdate) {
					unsupported := sqlast.NewFeatureNotSupportedError(
						queries[index].SQL,
						replicatedSQLConflictActionPosition(insert),
						"RF3 ON CONFLICT requires branch-aware replicated writes",
					)
					return nil, true, errors.Join(
						ErrReplicatedSQLTransactionUnsupported, unsupported,
					)
				}
				if insert.HasConflictAction() && (insert.Returning != nil || len(prepared.writeGlobalIndexes) != 0) {
					unsupported := sqlast.NewFeatureNotSupportedError(
						queries[index].SQL,
						replicatedSQLConflictActionPosition(insert),
						"RF3 ON CONFLICT requires branch-aware replicated writes",
					)
					return nil, true, errors.Join(
						ErrReplicatedSQLTransactionUnsupported, unsupported,
					)
				}
			}
			var ok bool
			tableProfile, ok = snapshot.replicatedTableProfileAt(entry)
			if !ok {
				return nil, true, ErrReplicatedSQLTransactionUnsupported
			}
		}
		if prepared.writeNeedsTriggers {
			return nil, true, errTriggerNeedsInteractive
		}
		var bound *BoundWritePlan
		if replicated && prepared.alwaysReason != "" &&
			(prepared.statement.Kind == sqlast.KindUpdate || prepared.statement.Kind == sqlast.KindDelete) {
			return nil, true, ErrReplicatedSQLTransactionUnsupported
		} else {
			bound = &ws.boundWrites[index]
			if index == 0 && prepared.statement.Kind == sqlast.KindInsert && bound.reuse == nil {
				bound.reuse = &ws.insertReuse
			}
			if err = prepared.bindWriteAppendWithScratch(args, bound, &ws.bindScratch); err != nil {
				return nil, false, err
			}
		}
		statements[index].prepared = prepared
		statements[index].bound = bound
		if !replicated {
			preimageMode = replicatedSQLLinearizablePreimage
			continue
		}
		statements[index].profile = tableProfile
		if prepared.statement.Kind == sqlast.KindUpdate &&
			!isReplicatedExactPKUpdate(prepared, bound, tableProfile.PrimaryKeys) {
			return nil, true, ErrReplicatedSQLTransactionUnsupported
		} else if prepared.statement.Kind == sqlast.KindDelete &&
			!isReplicatedFinitePKDelete(prepared, bound, tableProfile.PrimaryKeys) {
			return nil, true, ErrReplicatedSQLTransactionUnsupported
		}
		if preimageMode == replicatedSQLCommittedLeaderPreimage &&
			!preparedDirectUpdateCandidate(
				queries, &statements[index], tableProfile,
			) && !preparedDirectDeleteReturningCandidate(
			queries, &statements[index], tableProfile,
		) {
			// The statement is already parsed and bound. Preserve ordinary
			// lowering without binding INSERT, DELETE or indexed UPDATE twice.
			preimageMode = replicatedSQLLinearizablePreimage
		}
		if preimageMode == replicatedSQLCommittedLeaderPreimage {
			statements[index].int64Delta, _ = preparedDirectInt64Delta(
				snapshot, &statements[index], tableProfile,
			)
		}
		var conflictParameterTypes []query.ParameterType
		if (hasComputedUpdateAssignments(&prepared.statement) && len(statements[index].int64Delta) == 0) ||
			hasConflictExpressions(&prepared.statement) {
			var paramTypesBuf [maxCachedTypedValidationParams]query.ParameterType
			parameterTypes, typeErr := resolveQueryParameterTypesInto(
				paramTypesBuf[:0], queries[index].ParamTypes, prepared.params,
			)
			if typeErr != nil {
				return nil, true, typeErr
			}
			expression, expressionErr := query.PrepareParsedDMLWithParameterTypes(
				queries[index].SQL, &prepared.statement, parameterTypes,
			)
			if expressionErr != nil {
				return nil, true, expressionErr
			}
			statements[index].assignmentExpression = expression
			if expression.HasConflictUpdateExpressions() {
				conflictParameterTypes = parameterTypes
				expressionErr = expression.ValidateConflictUpdateExpressionBindings(args)
			} else if expression.HasUpdateExpressions() {
				expressionErr = expression.ValidateUpdateExpressionBindings(args)
			} else {
				return nil, true, ErrReplicatedSQLTransactionUnsupported
			}
			if expressionErr != nil {
				return nil, true, expressionErr
			}
			if expressionCancel == nil {
				expressionCancel = new(query.CancelFlag)
			}
			if ctx != nil && ctx.Done() != nil && stopExpressionCancel == nil {
				stopExpressionCancel = context.AfterFunc(ctx, expressionCancel.Cancel)
			}
			// The replicas evaluate a conflict's assignments; an UPDATE's are
			// evaluated here.
			if expression.HasUpdateExpressions() {
				updateExec := &query.Exec{}
				updateExec.Options.Cancel = expressionCancel
				updateExec.Options.Clock = sqlClockFrom(ctx)
				statements[index].updateExec = updateExec
			}
		}
		if prepared.statement.Kind == sqlast.KindInsert {
			rowBytes, rowErr := executor.prepareReplicatedInsertRows(
				ctx, snapshot, kept, queries[index].SQL,
				prepared, bound, tableProfile, args, profile, insertBytes, ws,
			)
			if rowErr != nil {
				return nil, true, rowErr
			}
			insertBytes += rowBytes
		}
		if prepared.statement.Kind == sqlast.KindInsert &&
			prepared.statement.Insert.Returning == nil &&
			sqldriver.ReplicatedConflictProgram(prepared.statement.Insert.OnConflictUpdate) {
			action, encodeErr := sqldriver.BindConflictDefaults(
				prepared.statement.Insert.OnConflictUpdate, snapshot.declaredTableConstraints(prepared.table),
				int(tableProfile.MaxDocumentBytes), sqlExprEnv(ctx, executor.clusterIDGen()),
			)
			if encodeErr != nil {
				return nil, true, encodeErr
			}
			program, encodeErr := sqldriver.EncodeReplicatedConflictProgram(action, args, conflictParameterTypes)
			if encodeErr != nil {
				return nil, true, encodeErr
			}
			statements[index].conflictProgram = program
		}
		replicatedCount++
	}
	if replicatedCount == 0 {
		return nil, false, nil
	}
	if replicatedCount != len(statements) {
		return nil, true, ErrReplicatedSQLTransactionMixed
	}
	// Size the hot vectors from the exact, already-bounded base mutation count.
	// This avoids logarithmic slice growth for one wide VALUES/IN statement
	// without eagerly reserving its potential global-index side effects.
	returning := len(queries) == 1 && statements[0].prepared != nil && statements[0].prepared.statement.ReturnsRows()
	baseMutationCount := 0
	for statementIndex := range statements {
		count, countErr := replicatedSQLMutationInputCount(&statements[statementIndex], returning)
		if countErr != nil {
			return nil, true, countErr
		}
		if uint64(count) > profile.MaxTransactionMutations-uint64(baseMutationCount) {
			return nil, true, ErrTransactionMutationLimit
		}
		baseMutationCount += count
	}
	if baseMutationCount == 0 {
		return nil, true, nil
	}

	// Targets are built directly in the result slice: the former builder
	// wrapper held exactly one ReplicatedTransactionTarget, so a second
	// slice plus a final copy taxed every transaction for no reason.
	targets = make([]ReplicatedTransactionTarget, 0, min(baseMutationCount, 8))
	var inlineIdentities [8]replicatedSQLMutationIdentity
	var identities []replicatedSQLMutationIdentity
	if baseMutationCount <= len(inlineIdentities) {
		identities = inlineIdentities[:0]
	} else {
		identities = make([]replicatedSQLMutationIdentity, 0, min(baseMutationCount, 256))
	}
	keyArena := make([]byte, 0, min(baseMutationCount, 256)*32)
	targetHint := min(baseMutationCount, 4)
	// The slots past the ones targets own are the resolve scratch.
	replicas := make([]ReplicatedEndpoint, (targetHint+1)*ServingReplicaCount)
	owned := targetHint * ServingReplicaCount
	slab := replicatedSQLTargetSlab{
		replicas: replicas[:0:owned],
		batches:  make([]replication.RelationMutationBatch, 0, targetHint),
	}
	var byGroup map[raftmember.GroupKey]int
	var mutationBytes uint64
	var mutationCount uint64
	// One shared resolve scratch pair serves every mutation: resolved routes
	// are consumed synchronously (preimage reads) or duplicated on new groups
	// (appendReplicatedSQLMutation), so the shared backing never escapes the
	// call. Per-table prep and the last route are cached across statements;
	// the route digest is skipped everywhere here — grouping compares full
	// routes and participant digests are computed at proposal time.
	var txnPrep replicatedTableResolvePrep
	txnHavePrep := false
	var txnReuse ReplicatedRoute
	txnHaveReuse := false

	var returningDocs [][]byte
	needsReturnDocs := false
	for statementIndex := range statements {
		statement := &statements[statementIndex]
		inputCount, err := replicatedSQLMutationInputCount(statement, returning)
		if err != nil {
			return nil, true, err
		}
		// The placement mapper depends only on the statement spec; building
		// it once per statement preserves the exact first-mutation panic
		// timing of the per-mutation build it replaces.
		var statementMapper *distribution.NativeMapper
		hasOutgoingFKs := len(snapshot.declaredTableConstraints(statement.profile.Table).ForeignKeys()) != 0
		hasReferencingFKs := len(snapshot.referencingForeignKeys(statement.profile.Table)) != 0
		var (
			fkCheckDocs   [][]byte
			parentUpdates []parentUpdateDocs
			deletedTuples [][]distribution.Scalar
			deletedDocs   [][]byte
		)
		for inputOrdinal := 0; inputOrdinal < inputCount; inputOrdinal++ {
			tuple, document, kind, inputErr := replicatedSQLMutationInput(statement, inputOrdinal)
			if inputErr != nil {
				return nil, true, inputErr
			}

			var encodedKey [replication.MaxMutationKeyBytes]byte
			key, ok := appendReplicatedSQLTupleKey(encodedKey[:0], tuple.slice())
			if !ok || len(key) == 0 || len(key) > int(statement.profile.MaxKeyBytes) {
				return nil, true, ErrReplicatedSQLTransactionUnsupported
			}
			if kind == replication.MutationPutPresent && len(document) != 0 {
				if keyErr := checkReplicatedSQLDocumentKey(document, statement.profile.PrimaryKeys, key); keyErr != nil {
					return nil, true, keyErr
				}
			}
			if len(document) > int(statement.profile.MaxDocumentBytes) {
				return nil, true, ErrTransactionByteLimit
			}
			if statementMapper == nil {
				statementMapper = distribution.NewNativeMapperWithBucketBits(
					statement.bound.spec.Arity, statement.bound.spec.EffectiveBucketBits(),
				)
			}
			point, pointErr := statementMapper.PointFor(tuple.slice())
			if pointErr != nil {
				return nil, true, ErrReplicatedSQLTransactionUnsupported
			}
			target, targetOK := statement.bound.manifest.ResolvePointTarget(point)
			if !targetOK {
				return nil, true, ErrReplicatedSQLTransactionUnsupported
			}
			bits := statement.bound.spec.EffectiveBucketBits()
			bucket, bucketOK := distribution.VirtualBucketForPoint(point, bits)
			owner, ownerOK := statement.bound.manifest.ResolveVirtualBucket(bucket, bits)
			if !bucketOK || !ownerOK || owner.Shard != target.Shard ||
				owner.AllocationGeneration != target.AllocationGeneration {
				return nil, true, ErrReplicatedSQLTransactionUnsupported
			}

			keyStart := len(keyArena)
			keyArena = append(keyArena, key...)
			ownedKey := keyArena[keyStart:len(keyArena):len(keyArena)]
			table := byteview.Bytes(statement.bound.table)
			if !txnHavePrep || !bytes.Equal(txnPrep.table, table) {
				fresh, prepOK := snapshot.replicatedTableResolvePrepFor(table)
				if !prepOK {
					return nil, true, ErrReplicatedSQLTransactionUnsupported
				}
				txnPrep, txnHavePrep, txnHaveReuse = fresh, true, false
			}
			var txnReuseRoute ReplicatedRoute
			if txnHaveReuse {
				txnReuseRoute = txnReuse
			}
			resolved, resolvedOK := snapshot.resolveReplicatedTableKeyPrepared(
				&txnPrep, ownedKey, ws.keyScalar[:0], replicas[owned:owned:len(replicas)],
				false, txnReuseRoute, txnHaveReuse,
			)
			if !resolvedOK || resolved.Profile.Relation != statement.profile.Relation {
				return nil, true, ErrReplicatedSQLTransactionUnsupported
			}
			// Same reuse discipline as the read paths: only value fields are
			// read back, so the shared backing never escapes the call.
			txnReuse, txnHaveReuse = resolved.Route, true
			var (
				baseMutation replication.Mutation
				indexStart   = len(statement.bound.globalIndexes)
				indexEnd     = len(statement.bound.globalIndexes)
			)
			var oldDocument []byte
			missingPartial := false
			if kind == replication.MutationPutPresent && len(statement.bound.updateAssignments) != 0 {
				var found bool
				if preimageMode == replicatedSQLCommittedLeaderPreimage {
					oldDocument, found, err = readReplicatedSQLDocumentCommitted(
						data, ctx, resolved.Route, statement.profile, ownedKey,
					)
					committedPreimageRead = err == nil
				} else {
					oldDocument, found, err = readReplicatedSQLDocument(
						data, ctx, resolved.Route, statement.profile, ownedKey,
					)
				}
				if err != nil {
					return nil, true, err
				}
				if !found {
					if preimageMode == replicatedSQLCommittedLeaderPreimage {
						return nil, true, errPreparedDirectFallback
					}
					// Retain a real participant so the durable request ledger can
					// prove this zero-row result. Replicated apply checks PutPresent
					// presence before schema validation and never publishes this value.
					document = []byte("{}")
					missingPartial = true
				} else if statement.assignmentExpression != nil {
					constraints := snapshot.declaredTableConstraints(statement.profile.Table)
					if err = constraints.ValidateUpdateAssignments(statement.bound.updateAssignments); err == nil {
						document, err = sqldriver.MaterializePreparedUpdateAssignmentsWithDefaults(
							statement.assignmentExpression, statement.updateExec,
							oldDocument, statement.bound.updateArgs,
							int(statement.profile.MaxDocumentBytes),
							constraints, sqlExprEnv(ctx, executor.clusterIDGen()),
						)
						if err == nil && constraints.HasGenerated() {
							document, err = constraints.ApplyGenerated(document, int(statement.profile.MaxDocumentBytes))
						}
						if err == nil {
							document, err = vibejson.AppendCanonicalize(nil, document)
						}
					}
				} else {
					constraints := snapshot.declaredTableConstraints(statement.profile.Table)
					if err = constraints.ValidateUpdateAssignments(statement.bound.updateAssignments); err == nil {
						document, err = sqldriver.ApplyColumnAssignmentsWithDefaults(
							oldDocument, statement.bound.updateAssignments,
							statement.bound.updateArgs, int(statement.profile.MaxDocumentBytes),
							constraints, sqlExprEnv(ctx, executor.clusterIDGen()),
						)
						if err == nil && constraints.HasGenerated() {
							document, err = constraints.ApplyGenerated(document, int(statement.profile.MaxDocumentBytes))
						}
						if err == nil && (constraints.HasGenerated() || constraints.HasDefaults()) {
							document, err = vibejson.AppendCanonicalize(nil, document)
						}
					}
				}
				if err != nil {
					return nil, true, err
				}
				if len(document) > int(statement.profile.MaxDocumentBytes) {
					return nil, true, ErrTransactionByteLimit
				}
				statement.bound.updateDoc = document
			} else if kind == replication.MutationPutPresent && len(statement.bound.updateAssignments) == 0 && len(document) != 0 {
				constraints := snapshot.declaredTableConstraints(statement.profile.Table)
				if constraints.HasGenerated() {
					document, err = constraints.ApplyGenerated(document, int(statement.profile.MaxDocumentBytes))
					if err == nil {
						document, err = vibejson.AppendCanonicalize(nil, document)
					}
					if err != nil {
						return nil, true, err
					}
					if len(document) > int(statement.profile.MaxDocumentBytes) {
						return nil, true, ErrTransactionByteLimit
					}
					statement.bound.updateDoc = document
				}
			}
			if kind == replication.MutationPutPresent && len(statement.bound.updateAssignments) == 0 && hasReferencingFKs && oldDocument == nil {
				if data == nil {
					return nil, true, ErrReplicatedSQLTransactionUnsupported
				}
				var found bool
				oldDocument, found, err = readReplicatedSQLDocument(
					data, ctx, resolved.Route, statement.profile, ownedKey,
				)
				if err != nil {
					return nil, true, err
				}
				if !found {
					document = []byte("{}")
					missingPartial = true
				}
			}
			if kind == replication.MutationPutPresent && !missingPartial {
				if keyErr := checkReplicatedSQLDocumentKey(document, statement.profile.PrimaryKeys, key); keyErr != nil {
					return nil, true, keyErr
				}
				if hasOutgoingFKs {
					fkCheckDocs = append(fkCheckDocs, document)
				}
				if hasReferencingFKs && len(oldDocument) > 0 {
					parentUpdates = append(parentUpdates, parentUpdateDocs{oldDoc: oldDocument, newDoc: document})
				}
			}
			if statement.bound.kind == sqlast.KindInsert && len(document) > 0 && hasOutgoingFKs {
				fkCheckDocs = append(fkCheckDocs, document)
			}
			if statement.bound.kind == sqlast.KindDelete && hasReferencingFKs {
				rowTuple := make([]distribution.Scalar, tuple.arity)
				copy(rowTuple, tuple.slice())
				deletedTuples = append(deletedTuples, rowTuple)
				if len(oldDocument) > 0 {
					deletedDocs = append(deletedDocs, oldDocument)
				}
			}

			if kind == replication.MutationPutConflict {
				document, err = replication.AppendConflictValue(nil, document, statement.conflictProgram)
				if err != nil {
					return nil, true, err
				}
			}
			baseMutation = replication.Mutation{Kind: kind, Key: ownedKey, Value: document}
			if !missingPartial && len(statement.prepared.writeGlobalIndexes) != 0 &&
				(statement.bound.kind == sqlast.KindUpdate || statement.bound.kind == sqlast.KindDelete) {
				if oldDocument == nil {
					var readErr error
					oldDocument, readErr = readReplicatedSQLIndexedDocument(
						data, ctx, resolved.Route, statement.profile, ownedKey,
					)
					if readErr != nil {
						return nil, true, readErr
					}
				}
				postimage := shardservice.Cell{Null: true}
				if statement.bound.kind == sqlast.KindUpdate {
					postimage = shardservice.Cell{Bytes: document}
				}
				captureRows := [][]shardservice.Cell{{
					{Bytes: ownedKey}, {Bytes: oldDocument}, postimage,
				}}
				if captureErr := statement.prepared.bindGlobalIndexCapture(
					statement.bound, target, captureRows,
				); captureErr != nil {
					return nil, true, captureErr
				}
				indexStart = 0
				baseMutation.ExpectedValueLength = uint64(len(oldDocument))
				baseMutation.ExpectedValueDigest = replication.Digest(sha256.Sum256(oldDocument))
				if baseMutation.ExpectedValueDigest == (replication.Digest{}) {
					return nil, true, ErrReplicatedSQLTransactionUnsupported
				}
				if kind == replication.MutationDelete {
					baseMutation.Kind = replication.MutationDeleteDigestEqual
				} else {
					baseMutation.Kind = replication.MutationPutDigestEqual
				}
			}
			if kind == replication.MutationPutPresent && !missingPartial && len(oldDocument) != 0 && baseMutation.Kind == replication.MutationPutPresent {
				baseMutation.ExpectedValueLength = uint64(len(oldDocument))
				baseMutation.ExpectedValueDigest = replication.Digest(sha256.Sum256(oldDocument))
				baseMutation.Kind = replication.MutationPutDigestEqual
			}
			if returning {
				switch statement.bound.kind {
				case sqlast.KindInsert:
					returningDocs = append(returningDocs, bytes.Clone(document))
				case sqlast.KindUpdate:
					if baseMutation.Kind == replication.MutationJSONInt64Delta {
						// Replica evaluates the delta/patch and returns the exact
						// canonical post-image in the same consensus round (1 RT).
						baseMutation.ReturnDoc = true
						needsReturnDocs = true
						break
					}
					if len(statement.bound.updateAssignments) == 0 && oldDocument == nil {
						if data == nil {
							return nil, true, ErrReplicatedSQLTransactionUnsupported
						}
						var found bool
						oldDocument, found, err = readReplicatedSQLDocument(
							data, ctx, resolved.Route, statement.profile, ownedKey,
						)
						if err != nil {
							return nil, true, err
						}
						if !found {
							document = []byte("{}")
							missingPartial = true
						}
					}
					if !missingPartial {
						returningDocs = append(returningDocs, bytes.Clone(document))
						if len(oldDocument) != 0 && baseMutation.Kind == replication.MutationPutPresent {
							baseMutation.ExpectedValueLength = uint64(len(oldDocument))
							baseMutation.ExpectedValueDigest = replication.Digest(sha256.Sum256(oldDocument))
							baseMutation.Kind = replication.MutationPutDigestEqual
						}
					}
				case sqlast.KindDelete:
					if oldDocument == nil {
						if preimageMode == replicatedSQLCommittedLeaderPreimage &&
							len(statement.prepared.writeGlobalIndexes) == 0 &&
							!hasReferencingFKs && inputCount == 1 {
							// Replica returns the deleted pre-image in the same
							// consensus round (1 RT, zero pre-read).
							baseMutation.ReturnDoc = true
							needsReturnDocs = true
							break
						}
						if data == nil {
							return nil, true, ErrReplicatedSQLTransactionUnsupported
						}
						var found bool
						oldDocument, found, err = readReplicatedSQLDocument(
							data, ctx, resolved.Route, statement.profile, ownedKey,
						)
						if err != nil {
							return nil, true, err
						}
						if found {
							returningDocs = append(returningDocs, bytes.Clone(oldDocument))
							baseMutation.ExpectedValueLength = uint64(len(oldDocument))
							baseMutation.ExpectedValueDigest = replication.Digest(sha256.Sum256(oldDocument))
							baseMutation.Kind = replication.MutationDeleteDigestEqual
						}
					} else {
						returningDocs = append(returningDocs, bytes.Clone(oldDocument))
					}
				}
			}
			indexEnd = len(statement.bound.globalIndexes)
			if statement.bound.kind == sqlast.KindInsert {
				indexStart, indexEnd = replicatedSQLGlobalIndexRange(statement, inputOrdinal)
			}
			if baseMutation.Kind.StoresRow() {
				rules := snapshot.declaredTableConstraints(statement.bound.table)
				if rules.ReadsClock() || baseMutation.Kind == replication.MutationPutConflict && rules.ConflictReadsClock() {
					times := statementTimes(ctx)
					baseMutation.Times = &times
				}
			}
			targetIndex, appendErr := appendReplicatedSQLMutation(
				&targets, &byGroup, &slab, resolved.Route, bits,
				distributedtxn.IntentScope{Start: uint32(bucket), End: uint32(bucket) + 1},
				statement.profile.Relation, baseMutation, min(baseMutationCount, replicatedstate.MaxDistinctMutations),
			)
			if appendErr != nil {
				return nil, true, appendErr
			}
			if err := admitReplicatedSQLMutation(
				profile, &mutationCount, &mutationBytes, baseMutation,
			); err != nil {
				return nil, true, err
			}
			identities = append(identities, replicatedSQLMutationIdentity{
				target: targetIndex, relation: statement.profile.Relation, key: ownedKey,
			})

			for indexOrdinal := indexStart; indexOrdinal < indexEnd; indexOrdinal++ {
				index := &statement.bound.globalIndexes[indexOrdinal]
				indexRoute, indexProfile, routeErr := snapshot.resolveReplicatedSQLGlobalIndex(index)
				if routeErr != nil {
					return nil, true, routeErr
				}
				entryKey := statement.bound.globalIndexArena[index.entryStart:index.entryEnd]
				locator := statement.bound.globalIndexArena[index.valueStart:index.valueEnd]
				indexMutation := replication.Mutation{
					Kind: replication.MutationPutAbsentOrEqual, Key: entryKey, Value: locator,
				}
				if index.kind == shardservice.MutationGlobalIndexDelete &&
					indexOrdinal+1 < indexEnd {
					next := &statement.bound.globalIndexes[indexOrdinal+1]
					nextKey := statement.bound.globalIndexArena[next.entryStart:next.entryEnd]
					if sameReplicatedSQLGlobalIndexTarget(index, next) &&
						next.kind == shardservice.MutationGlobalIndexPut &&
						bytes.Equal(entryKey, nextKey) {
						nextLocator := statement.bound.globalIndexArena[next.valueStart:next.valueEnd]
						if len(nextLocator) == 0 || len(nextLocator) > int(indexProfile.MaxDocumentBytes) {
							return nil, true, ErrTransactionByteLimit
						}
						indexMutation.Kind = replication.MutationPutDigestEqual
						indexMutation.Value = nextLocator
						indexMutation.ExpectedValueLength = uint64(len(locator))
						indexMutation.ExpectedValueDigest = replication.Digest(sha256.Sum256(locator))
						indexOrdinal++
					}
				}
				if len(entryKey) == 0 || len(entryKey) > int(indexProfile.MaxKeyBytes) ||
					len(locator) == 0 || len(locator) > int(indexProfile.MaxDocumentBytes) {
					return nil, true, ErrTransactionByteLimit
				}
				if index.kind == shardservice.MutationGlobalIndexDelete {
					if indexMutation.Kind != replication.MutationPutDigestEqual {
						indexMutation.Kind = replication.MutationDeleteDigestEqual
						indexMutation.Value = nil
						indexMutation.ExpectedValueLength = uint64(len(locator))
						indexMutation.ExpectedValueDigest = replication.Digest(sha256.Sum256(locator))
					}
				} else if index.kind != shardservice.MutationGlobalIndexPut {
					return nil, true, ErrReplicatedSQLTransactionUnsupported
				}
				if (indexMutation.Kind == replication.MutationDeleteDigestEqual ||
					indexMutation.Kind == replication.MutationPutDigestEqual) &&
					indexMutation.ExpectedValueDigest == (replication.Digest{}) {
					return nil, true, ErrReplicatedSQLTransactionUnsupported
				}
				indexTarget, indexErr := appendReplicatedSQLMutation(
					&targets, &byGroup, &slab, indexRoute, index.bucketBits, index.scope,
					indexProfile.Relation, indexMutation, 1,
				)
				if indexErr != nil {
					return nil, true, indexErr
				}
				if err := admitReplicatedSQLMutation(
					profile, &mutationCount, &mutationBytes, indexMutation,
				); err != nil {
					return nil, true, err
				}
				uniqueIndex := ""
				if index.metadata.Flags&IndexUnique != 0 {
					uniqueIndex = index.metadata.Name
				}
				identities = append(identities, replicatedSQLMutationIdentity{
					target: indexTarget, relation: indexProfile.Relation, key: entryKey,
					table: index.metadata.Table, uniqueIndex: uniqueIndex, kind: indexMutation.Kind,
				})
			}
		}
		if len(fkCheckDocs) > 0 {
			if fkErr := executor.validateClusterForeignKeysAutocommit(ctx, snapshot, data, statement.profile.Table, fkCheckDocs, profile); fkErr != nil {
				return nil, true, fkErr
			}
		}
		if len(parentUpdates) > 0 {
			if fkErr := executor.validateClusterForeignKeysOnUpdateAutocommit(ctx, snapshot, data, statement.profile.Table, parentUpdates, profile); fkErr != nil {
				return nil, true, fkErr
			}
		}
		if len(deletedTuples) > 0 {
			if fkErr := executor.validateClusterForeignKeysOnDeleteAutocommit(ctx, snapshot, data, statement.profile.Table, deletedTuples, deletedDocs, profile); fkErr != nil {
				return nil, true, fkErr
			}
		}
	}

	slices.SortFunc(identities, func(left, right replicatedSQLMutationIdentity) int {
		if left.target != right.target {
			return left.target - right.target
		}
		if left.relation < right.relation {
			return -1
		}
		if left.relation > right.relation {
			return 1
		}
		return bytes.Compare(left.key, right.key)
	})
	for index := 1; index < len(identities); index++ {
		prior, current := identities[index-1], identities[index]
		if prior.target == current.target && prior.relation == current.relation &&
			bytes.Equal(prior.key, current.key) {
			if prior.uniqueIndex != "" &&
				prior.kind == replication.MutationPutAbsentOrEqual &&
				current.kind == replication.MutationPutAbsentOrEqual {
				return nil, true, &ReplicatedDataRefusalError{
					Code:  replicatedstate.ResultUniqueIndexViolation,
					Table: prior.table,
					Index: prior.uniqueIndex,
					cause: sqldriver.ErrUniqueConstraint,
				}
			}
			return nil, true, ErrReplicatedSQLTransactionDuplicate
		}
	}

	for index := range targets {
		slices.SortFunc(targets[index].Batches, func(
			left, right replication.RelationMutationBatch,
		) int {
			return int(left.Relation) - int(right.Relation)
		})
		targets[index].IntentScopes = coalesceIntentScopes(targets[index].IntentScopes)
		if len(targets[index].IntentScopes) == 0 ||
			len(targets[index].IntentScopes) > distributedtxn.MaxIntentScopes {
			return nil, true, ErrReplicatedSQLTransactionUnsupported
		}
	}
	if committedPreimageRead && !preparedDirectFullRowGuard(targets) {
		return nil, true, errPreparedDirectFallback
	}
	if returning && len(targets) > 0 {
		if len(returningDocs) > 0 {
			targets[0].ReturningDocs = returningDocs
		}
		if needsReturnDocs {
			targets[0].NeedsReturnDocs = true
		}
	}
	if len(targets) > 0 && len(ws.insertDocArena) > 0 {
		ws.insertDocBorrowed = true
	}
	return targets, true, nil
}

type replicatedSQLTargetSlab struct {
	replicas []ReplicatedEndpoint
	batches  []replication.RelationMutationBatch
}

func (s *replicatedSQLTargetSlab) copyReplicas(src []ReplicatedEndpoint) []ReplicatedEndpoint {
	if s != nil && len(s.replicas)+len(src) <= cap(s.replicas) {
		start := len(s.replicas)
		s.replicas = append(s.replicas, src...)
		return s.replicas[start:len(s.replicas):len(s.replicas)]
	}
	replicas := make([]ReplicatedEndpoint, len(src))
	copy(replicas, src)
	return replicas
}

func (s *replicatedSQLTargetSlab) allocBatchSlice() []replication.RelationMutationBatch {
	if s != nil && len(s.batches) < cap(s.batches) {
		start := len(s.batches)
		s.batches = s.batches[:start+1]
		return s.batches[start : start : start+1]
	}
	return make([]replication.RelationMutationBatch, 0, 1)
}

func appendReplicatedSQLMutation(
	targets *[]ReplicatedTransactionTarget,
	byGroup *map[raftmember.GroupKey]int,
	slab *replicatedSQLTargetSlab,
	route ReplicatedRoute,
	bucketBits uint8,
	scope distributedtxn.IntentScope,
	relation replication.RelationID,
	mutation replication.Mutation,
	mutationHint int,
) (int, error) {
	if targets == nil || byGroup == nil || relation == 0 || bucketBits == 0 ||
		!distributedtxn.ValidateIntentScope(scope, bucketBits) {
		return -1, ErrReplicatedSQLTransactionUnsupported
	}
	if mutationHint < 1 {
		mutationHint = 1
	}
	targetIndex := replicatedSQLTargetIndex(*targets, *byGroup, route.Group)
	if targetIndex < 0 {
		route.Replicas = slab.copyReplicas(route.Replicas)
		*targets = append(*targets, ReplicatedTransactionTarget{
			Route: route, BucketBits: bucketBits,
			Batches:      slab.allocBatchSlice(),
			IntentScopes: make([]distributedtxn.IntentScope, 0, mutationHint),
		})
		targetIndex = len(*targets) - 1
		if *byGroup != nil {
			(*byGroup)[route.Group] = targetIndex
		} else if len(*targets) == 16 {
			index := make(map[raftmember.GroupKey]int, len(*targets))
			for targetOrdinal := range *targets {
				index[(*targets)[targetOrdinal].Route.Group] = targetOrdinal
			}
			*byGroup = index
		}
	} else if !sameReplicatedSQLRoute(
		(*targets)[targetIndex].Route, route,
	) || (*targets)[targetIndex].BucketBits != bucketBits {
		return -1, ErrReplicatedSQLTransactionUnsupported
	}

	builder := &(*targets)[targetIndex]
	batchIndex := replicatedSQLRelationBatch(builder.Batches, relation)
	if batchIndex < 0 {
		if len(builder.Batches) == replication.MaxRelationBatches {
			return -1, ErrTransactionMutationLimit
		}
		builder.Batches = append(builder.Batches, replication.RelationMutationBatch{
			Relation:  relation,
			Mutations: make([]replication.Mutation, 0, mutationHint),
		})
		batchIndex = len(builder.Batches) - 1
	}
	batch := &builder.Batches[batchIndex]
	if len(batch.Mutations) >= replicatedstate.MaxDistinctMutations {
		return -1, ErrTransactionMutationLimit
	}
	batch.Mutations = append(batch.Mutations, mutation)
	builder.IntentScopes = append(builder.IntentScopes, scope)
	return targetIndex, nil
}

func admitReplicatedSQLMutation(
	profile Profile,
	count *uint64,
	bytesUsed *uint64,
	mutation replication.Mutation,
) error {
	if count == nil || bytesUsed == nil || *count >= profile.MaxTransactionMutations {
		return ErrTransactionMutationLimit
	}
	itemBytes := uint64(len(mutation.Key)) + uint64(len(mutation.Value))
	if mutation.Kind == replication.MutationDeleteDigestEqual ||
		mutation.Kind == replication.MutationPutDigestEqual ||
		mutation.Kind == replication.MutationCheckDigestEqual {
		itemBytes += replication.MutationDigestCompareBytes
	}
	if *bytesUsed > profile.MaxTransactionBytes ||
		itemBytes > profile.MaxTransactionBytes-*bytesUsed {
		return ErrTransactionByteLimit
	}
	(*count)++
	*bytesUsed += itemBytes
	return nil
}

func replicatedSQLTargetIndex(
	targets []ReplicatedTransactionTarget,
	byGroup map[raftmember.GroupKey]int,
	group raftmember.GroupKey,
) int {
	if byGroup != nil {
		if index, ok := byGroup[group]; ok {
			return index
		}
		return -1
	}
	for index := range targets {
		if targets[index].Route.Group == group {
			return index
		}
	}
	return -1
}

func replicatedSQLRelationBatch(
	batches []replication.RelationMutationBatch,
	relation replication.RelationID,
) int {
	for index := range batches {
		if batches[index].Relation == relation {
			return index
		}
	}
	return -1
}

func sameReplicatedSQLRoute(left, right ReplicatedRoute) bool {
	return left.Distribution == right.Distribution && left.Shard == right.Shard &&
		left.Group == right.Group && left.AllocationGeneration == right.AllocationGeneration &&
		left.Command == right.Command && left.RangeIdentity == right.RangeIdentity &&
		left.LineageDigest == right.LineageDigest &&
		left.ForwardingRuleDigest == right.ForwardingRuleDigest
}
