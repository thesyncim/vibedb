package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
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
	inputCount           int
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
	planner           replicatedSQLPlanner
	paramTypes        [maxCachedTypedValidationParams]query.ParameterType
	argsBuf           []any
	numArgsBuf        []query.Number
	strArgsBuf        []string
	boundWrites       []BoundWritePlan
	statements        []replicatedSQLBoundStatement
	bindScratch       clusterdriver.ConstraintBindScratch
	insertLayout      query.InsertFlatLayout
	insertPlan        sqldriver.FlatInsertPlan
	insertTape        []vibejson.IndexEntry
	insertDocArena    []byte
	insertDocs        [][]byte
	insertDocBorrowed bool
	insertReuse       insertBindBuffers
	identities        []replicatedSQLMutationIdentity
	replicaScratch    [ServingReplicaCount]ReplicatedEndpoint
	keyScalar         [replication.MaxMutationKeyBytes + 16]byte
}

func (ws *replicatedSQLPlanWorkspace) resetForPool() bool {
	ws.planner = replicatedSQLPlanner{}
	for i := range ws.boundWrites {
		b := &ws.boundWrites[i]
		if b.reuse != nil {
			// Returned mutation keys and values borrow this byte arena.
			// Only recycle the routing metadata after planning returns.
			b.reuse.arena = nil
		}
		b.resetWrite()
	}
	// The first bound INSERT can use the embedded buffers. If resetWrite
	// rejected them, the workspace itself must also relinquish that storage.
	if len(ws.boundWrites) == 0 || ws.boundWrites[0].reuse != &ws.insertReuse {
		ws.insertReuse = insertBindBuffers{}
	}
	ws.boundWrites = memlife.ReuseCap(ws.boundWrites, 512)
	ws.statements = memlife.ResetSlice(ws.statements, 512)
	ws.identities = memlife.ResetSlice(ws.identities, 1024)
	ws.argsBuf = memlife.ResetSlice(ws.argsBuf, 1024)
	ws.numArgsBuf = memlife.ResetSlice(ws.numArgsBuf, 1024)
	ws.strArgsBuf = memlife.ResetSlice(ws.strArgsBuf, 1024)
	clear(ws.replicaScratch[:])
	ws.bindScratch.Reset()
	ws.insertPlan.Reset()
	ws.insertDocs = memlife.ResetSlice(ws.insertDocs[:cap(ws.insertDocs)], 1024)
	ws.insertTape = memlife.ReuseCap(ws.insertTape, maxPooledInsertBytes/indexEntryBytes)
	if ws.insertDocBorrowed {
		ws.insertDocArena = nil
	} else {
		ws.insertDocArena = memlife.ReuseBytes(ws.insertDocArena, maxPooledInsertBytes)
	}
	ws.insertDocBorrowed = false
	return true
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
	ws.statements = slices.Grow(ws.statements[:0], queryCount)[:queryCount]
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

var replicatedSQLPlanWorkspacePool = memlife.NewPool(nil, (*replicatedSQLPlanWorkspace).resetForPool)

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
) ([]ReplicatedTransactionTarget, bool, error) {
	if executor == nil || snapshot == nil || len(queries) == 0 {
		return nil, false, nil
	}
	if preimageMode == replicatedSQLCommittedLeaderPreimage && len(queries) != 1 {
		return nil, true, errPreparedDirectFallback
	}
	ws := replicatedSQLPlanWorkspacePool.Get()
	defer replicatedSQLPlanWorkspacePool.Put(ws)

	p := &ws.planner
	p.ctx, p.executor, p.snapshot, p.data = ctx, executor, snapshot, data
	p.ws, p.profile, p.preimageMode = ws, profile, preimageMode
	defer p.close()
	handled, err := p.bind(queries, typedValidated, outSinglePrepared)
	if !handled || err != nil {
		return nil, handled, err
	}
	if err = p.lower(); err != nil {
		return nil, true, p.preimageError(err)
	}
	return p.targets, true, nil
}

// replicatedSQLPlanner owns one lowering pass. Targets and their keys survive
// it. Bound expressions, routing scratch and duplicate checks do not.
type replicatedSQLPlanner struct {
	ctx      context.Context
	executor *Executor
	snapshot *Snapshot
	data     *ReplicatedExecutor
	profile  Profile
	ws       *replicatedSQLPlanWorkspace

	preimageMode          replicatedSQLPreimageMode
	committedPreimageRead bool
	expressionCancel      *query.CancelFlag
	stopExpressionCancel  func() bool
	insertBytes           uint64

	targets                      []ReplicatedTransactionTarget
	byGroup                      map[raftmember.GroupKey]int
	storage                      []replicatedSQLTargetStorage
	keyArena                     []byte
	prep                         replicatedTableResolvePrep
	lastRoute                    ReplicatedRoute
	haveRoute                    bool
	mutationHint                 int
	mutationCount, mutationBytes uint64

	returning       bool
	returningDocs   [][]byte
	needsReturnDocs bool
}

func (p *replicatedSQLPlanner) close() {
	if p.stopExpressionCancel != nil {
		p.stopExpressionCancel()
	}
	for i := range p.ws.statements {
		s := &p.ws.statements[i]
		if s.updateExec != nil {
			s.updateExec.Release()
		}
		if s.assignmentExpression != nil {
			s.assignmentExpression.Release()
		}
	}
}

// Only an error derived from a successfully read committed row needs a
// linearizable retry. Binding, transport and fence errors keep their class.
func (p *replicatedSQLPlanner) preimageError(err error) error {
	if !p.committedPreimageRead || errors.Is(err, errPreparedDirectFallback) {
		return err
	}
	if p.ctx != nil && context.Cause(p.ctx) != nil {
		return context.Cause(p.ctx)
	}
	return errors.Join(errPreparedDirectFallback, err)
}

func (p *replicatedSQLPlanner) bind(queries []Query, typedValidated bool, outSinglePrepared **PreparedPlan) (bool, error) {
	ws, snapshot, ctx := p.ws, p.snapshot, p.ctx
	totalParams := 0
	for index := range queries {
		totalParams += len(queries[index].Params)
	}
	ws.prepare(len(queries), totalParams)
	replicatedCount := 0
	var kept *keptInsertRows
	if len(queries) == 1 {
		kept = keptInsertRowsFrom(ctx)
	}
	for index := range queries {
		if !typedValidated {
			if err := validateTypedQuery(ctx, &queries[index]); err != nil {
				return false, err
			}
		}
		args, err := ws.appendRuntimeArgs(queries[index].Params)
		if err != nil {
			return false, err
		}
		prepared, err := snapshot.Prepare(ctx, queries[index].SQL)
		if err != nil {
			return false, err
		}
		if len(queries) == 1 && outSinglePrepared != nil {
			*outSinglePrepared = prepared
		}
		if prepared.statement.Kind == sqlast.KindSelect {
			return false, ErrExecRequiresMutation
		}
		entry, replicated := snapshot.replicatedTableAtBytes(
			byteview.Bytes(prepared.table),
		)
		var tableProfile ReplicatedTableProfile
		if replicated {
			if err := prepared.validateReplicatedInsert(queries[index].SQL); err != nil {
				return true, err
			}
			var ok bool
			tableProfile, ok = snapshot.replicatedTableProfileAt(entry)
			if !ok {
				return true, ErrReplicatedSQLTransactionUnsupported
			}
		}
		if prepared.writeNeedsTriggers {
			return true, errTriggerNeedsInteractive
		}
		if replicated && prepared.alwaysReason != "" &&
			(prepared.statement.Kind == sqlast.KindUpdate || prepared.statement.Kind == sqlast.KindDelete) {
			return true, ErrReplicatedSQLTransactionUnsupported
		}
		bound := &ws.boundWrites[index]
		if index == 0 && prepared.statement.Kind == sqlast.KindInsert && bound.reuse == nil {
			bound.reuse = &ws.insertReuse
		}
		if err = prepared.bindWriteAppendWithScratch(args, bound, &ws.bindScratch); err != nil {
			return false, err
		}

		statement := &ws.statements[index]
		statement.prepared, statement.bound = prepared, bound
		if !replicated {
			p.preimageMode = replicatedSQLLinearizablePreimage
			continue
		}
		statement.profile = tableProfile
		if err := p.bindMutation(statement, queries, index, kept, args); err != nil {
			return true, err
		}
		replicatedCount++
	}
	if replicatedCount == 0 {
		return false, nil
	}
	if replicatedCount != len(queries) {
		return true, ErrReplicatedSQLTransactionMixed
	}
	return true, nil
}

func (prepared *PreparedPlan) validateReplicatedInsert(text string) error {
	insert := prepared.statement.Insert
	if prepared.statement.Kind != sqlast.KindInsert || insert == nil {
		return nil
	}
	if insert.Source != nil {
		return ErrReplicatedSQLTransactionUnsupported
	}
	if insert.OnConflictUpdate != nil && !replicatedConflictActionSupported(insert.OnConflictUpdate) ||
		insert.HasConflictAction() && (insert.Returning != nil || len(prepared.writeGlobalIndexes) != 0) {
		unsupported := sqlast.NewFeatureNotSupportedError(
			text, replicatedSQLConflictActionPosition(insert),
			"RF3 ON CONFLICT requires branch-aware replicated writes",
		)
		return errors.Join(ErrReplicatedSQLTransactionUnsupported, unsupported)
	}
	return nil
}

func (p *replicatedSQLPlanner) bindMutation(statement *replicatedSQLBoundStatement, queries []Query, index int, kept *keptInsertRows, args []any) error {
	prepared, bound, tableProfile := statement.prepared, statement.bound, statement.profile
	if prepared.statement.Kind == sqlast.KindUpdate &&
		!prepared.isReplicatedExactPKUpdate(bound, tableProfile.PrimaryKeys) {
		return ErrReplicatedSQLTransactionUnsupported
	} else if prepared.statement.Kind == sqlast.KindDelete &&
		!prepared.isReplicatedFinitePKDelete(bound, tableProfile.PrimaryKeys) {
		return ErrReplicatedSQLTransactionUnsupported
	}
	if p.preimageMode == replicatedSQLCommittedLeaderPreimage &&
		!preparedDirectUpdateCandidate(queries, statement, tableProfile) &&
		!preparedDirectDeleteReturningCandidate(queries, statement, tableProfile) {
		// The statement is already parsed and bound. Preserve ordinary
		// lowering without binding INSERT, DELETE or indexed UPDATE twice.
		p.preimageMode = replicatedSQLLinearizablePreimage
	}
	if p.preimageMode == replicatedSQLCommittedLeaderPreimage {
		statement.int64Delta, _ = p.snapshot.preparedDirectInt64Delta(statement, tableProfile)
	}

	types, err := p.bindExpressions(statement, queries[index], args)
	if err != nil || prepared.statement.Kind != sqlast.KindInsert {
		return err
	}
	rowBytes, err := p.executor.prepareReplicatedInsertRows(
		p.ctx, p.snapshot, kept, queries[index].SQL,
		prepared, bound, tableProfile, args, p.profile, p.insertBytes, p.ws,
	)
	if err != nil {
		return err
	}
	p.insertBytes += rowBytes
	insert := prepared.statement.Insert
	if insert.Returning == nil && clusterdriver.ReplicatedConflictProgram(insert.OnConflictUpdate) {
		action, err := sqldriver.BindConflictDefaults(
			insert.OnConflictUpdate, p.snapshot.declaredTableConstraints(prepared.table),
			int(tableProfile.MaxDocumentBytes), sqlExprEnv(p.ctx, p.executor.clusterIDGen()),
		)
		if err != nil {
			return err
		}
		statement.conflictProgram, err = clusterdriver.EncodeReplicatedConflictProgram(action, args, types)
		return err
	}
	return nil
}

func (p *replicatedSQLPlanner) bindExpressions(statement *replicatedSQLBoundStatement, q Query, args []any) ([]query.ParameterType, error) {
	prepared := statement.prepared
	if !(hasComputedUpdateAssignments(&prepared.statement) && len(statement.int64Delta) == 0) &&
		!hasConflictExpressions(&prepared.statement) {
		return nil, nil
	}
	parameterTypes, err := resolveQueryParameterTypesInto(p.ws.paramTypes[:0], q.ParamTypes, prepared.params)
	if err != nil {
		return nil, err
	}
	expression, err := query.PrepareParsedDMLWithParameterTypes(q.SQL, &prepared.statement, parameterTypes)
	if err != nil {
		return nil, err
	}
	statement.assignmentExpression = expression
	var conflictTypes []query.ParameterType
	switch {
	case expression.HasConflictUpdateExpressions():
		conflictTypes = parameterTypes
		err = expression.ValidateConflictUpdateExpressionBindings(args)
	case expression.HasUpdateExpressions():
		err = expression.ValidateUpdateExpressionBindings(args)
	default:
		return nil, ErrReplicatedSQLTransactionUnsupported
	}
	if err != nil {
		return nil, err
	}
	if p.expressionCancel == nil {
		p.expressionCancel = new(query.CancelFlag)
		if p.ctx != nil && p.ctx.Done() != nil {
			p.stopExpressionCancel = context.AfterFunc(p.ctx, p.expressionCancel.Cancel)
		}
	}
	// The replicas evaluate a conflict's assignments. An UPDATE's run here.
	if expression.HasUpdateExpressions() {
		statement.updateExec = new(query.Exec)
		statement.updateExec.Options.Cancel = p.expressionCancel
		statement.updateExec.Options.Clock = sqlClockFrom(p.ctx)
	}
	return conflictTypes, nil
}
