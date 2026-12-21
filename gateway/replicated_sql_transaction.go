package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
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
	conflictArgs    []any
	conflictProgram []byte
	// int64Delta is a JID1 or JID2 operation descriptor for the prepared direct lane.
	// It is populated only when the exact point UPDATE can execute atomically at
	// the replicated apply index, so no gateway preimage is retained or read.
	int64Delta []byte
	// scannedRows carries Phase-1 matched preimages for non-PK UPDATE/DELETE.
	scannedRows     []replicatedSQLScannedRow
	distributedScan bool
	insertSelect    bool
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

var (
	rf3SQLTypedCallerRequestDomain = []byte("vibedb/rf3-sql-typed-caller-request\x00")
	rf3SQLCallerRequestDomain      = []byte("vibedb/rf3-sql-caller-request\x00")
)

const requestDigestStackBytes = 512

type requestDigestStreamWorkspace struct {
	hasher hash.Hash
	buf    [1024]byte
	digest replication.Digest
}

var requestDigestStreamPool = sync.Pool{
	New: func() any {
		return &requestDigestStreamWorkspace{
			hasher: sha256.New(),
		}
	},
}

// replicatedSQLTransactionRequestDigest binds a request ID to the exact caller
// input before any catalog pin or SQL lowering. It is intentionally independent
// of routes and catalog generations so an exact retry survives topology change.
// Small requests frame directly onto the stack and hash with sha256.Sum256;
// larger batches stream through a pooled SHA-256 workspace with zero allocs.
func replicatedSQLTransactionRequestDigest(queries []Query) replication.Digest {
	typed := false
	for queryIndex := range queries {
		if len(queries[queryIndex].ParamTypes) != 0 {
			typed = true
			break
		}
	}
	domain := rf3SQLCallerRequestDomain
	if typed {
		domain = rf3SQLTypedCallerRequestDomain
	}
	total := len(domain) + 8
	overflow := false
	for queryIndex := range queries {
		q := &queries[queryIndex]
		if len(q.SQL) > requestDigestStackBytes-total-24 {
			overflow = true
			break
		}
		total += 24 + len(q.SQL)
		for paramIndex := range q.Params {
			pBytes := len(q.Params[paramIndex].Bytes)
			if pBytes > requestDigestStackBytes-total-16 {
				overflow = true
				break
			}
			total += 16 + pBytes
		}
		if overflow {
			break
		}
		if typed {
			if len(q.ParamTypes) > requestDigestStackBytes-total-8 {
				overflow = true
				break
			}
			total += 8 + len(q.ParamTypes)
		}
	}
	if !overflow {
		var stack [requestDigestStackBytes]byte
		n := copy(stack[:], domain)
		binary.LittleEndian.PutUint64(stack[n:n+8], uint64(len(queries)))
		n += 8
		for queryIndex := range queries {
			q := &queries[queryIndex]
			stack[n] = byte(q.Class)
			binary.LittleEndian.PutUint64(stack[n+8:n+16], uint64(len(q.SQL)))
			n += 16
			n += copy(stack[n:], q.SQL)
			binary.LittleEndian.PutUint64(stack[n:n+8], uint64(len(q.Params)))
			n += 8
			for paramIndex := range q.Params {
				p := &q.Params[paramIndex]
				stack[n] = byte(p.Kind)
				if p.Bool {
					stack[n+1] = 1
				}
				binary.LittleEndian.PutUint64(stack[n+8:n+16], uint64(len(p.Bytes)))
				n += 16
				n += copy(stack[n:], p.Bytes)
			}
			if typed {
				binary.LittleEndian.PutUint64(stack[n:n+8], uint64(len(q.ParamTypes)))
				n += 8
				for _, parameterType := range q.ParamTypes {
					stack[n] = byte(parameterType)
					n++
				}
			}
		}
		return replication.Digest(sha256.Sum256(stack[:n]))
	}
	return replicatedSQLTransactionRequestDigestStream(queries, domain, typed)
}

func replicatedSQLTransactionRequestDigestStream(
	queries []Query,
	domain []byte,
	typed bool,
) replication.Digest {
	ws := requestDigestStreamPool.Get().(*requestDigestStreamWorkspace)
	h := ws.hasher
	h.Reset()
	n := 0
	flush := func() {
		if n > 0 {
			_, _ = h.Write(ws.buf[:n])
			n = 0
		}
	}
	writeBytes := func(p []byte) {
		if len(p) == 0 {
			return
		}
		if len(p) <= len(ws.buf)-n {
			n += copy(ws.buf[n:], p)
			return
		}
		flush()
		if len(p) >= len(ws.buf) {
			_, _ = h.Write(p)
			return
		}
		n = copy(ws.buf[:], p)
	}
	writeU64 := func(v uint64) {
		if len(ws.buf)-n < 8 {
			flush()
		}
		binary.LittleEndian.PutUint64(ws.buf[n:n+8], v)
		n += 8
	}
	writeHeader16 := func(b0, b1 byte, v uint64) {
		if len(ws.buf)-n < 16 {
			flush()
		}
		ws.buf[n] = b0
		ws.buf[n+1] = b1
		clear(ws.buf[n+2 : n+8])
		binary.LittleEndian.PutUint64(ws.buf[n+8:n+16], v)
		n += 16
	}
	writeBytes(domain)
	writeU64(uint64(len(queries)))
	for queryIndex := range queries {
		q := &queries[queryIndex]
		writeHeader16(byte(q.Class), 0, uint64(len(q.SQL)))
		writeBytes(byteview.Bytes(q.SQL))
		writeU64(uint64(len(q.Params)))
		for paramIndex := range q.Params {
			p := &q.Params[paramIndex]
			var b1 byte
			if p.Bool {
				b1 = 1
			}
			writeHeader16(byte(p.Kind), b1, uint64(len(p.Bytes)))
			writeBytes(p.Bytes)
		}
		if typed {
			writeU64(uint64(len(q.ParamTypes)))
			for _, parameterType := range q.ParamTypes {
				if n == len(ws.buf) {
					flush()
				}
				ws.buf[n] = byte(parameterType)
				n++
			}
		}
	}
	flush()
	h.Sum(ws.digest[:0])
	digest := ws.digest
	h.Reset()
	requestDigestStreamPool.Put(ws)
	return digest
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
	argsBuf     []any
	numArgsBuf  []query.Number
	strArgsBuf  []string
	boundWrites []BoundWritePlan
	statements  []replicatedSQLBoundStatement
	bindScratch sqldriver.ConstraintBindScratch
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
	var expressionCancel query.CancelFlag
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
	var encodedFlatBytes uint64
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
		isInsertSelect := false
		if replicated {
			if insert := prepared.statement.Insert; prepared.statement.Kind == sqlast.KindInsert && insert != nil {
				if insert.Source != nil {
					isInsertSelect = true
				}
				isConflictReturning := insert.Returning != nil && (insert.OnConflictDoNothing || insert.OnConflictUpdate != nil)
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
				if insert.Source != nil && insert.OnConflictUpdate != nil {
					unsupported := sqlast.NewFeatureNotSupportedError(
						queries[index].SQL,
						replicatedSQLConflictActionPosition(insert),
						"INSERT ... SELECT with ON CONFLICT DO UPDATE is not supported",
					)
					return nil, true, errors.Join(
						ErrReplicatedSQLTransactionUnsupported, unsupported,
					)
				}
				if !isConflictReturning && len(prepared.writeGlobalIndexes) != 0 &&
					(insert.OnConflictUpdate != nil || insert.OnConflictDoNothing) {
					unsupported := sqlast.NewFeatureNotSupportedError(
						queries[index].SQL,
						replicatedSQLConflictActionPosition(insert),
						"RF3 ON CONFLICT requires branch-aware replicated writes",
					)
					return nil, true, errors.Join(
						ErrReplicatedSQLTransactionUnsupported, unsupported,
					)
				}
				if isConflictReturning && (data == nil || len(queries) != 1) {
					return nil, true, ErrReplicatedSQLTransactionUnsupported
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
		if replicated && (isInsertSelect || (prepared.alwaysReason != "" &&
			(prepared.statement.Kind == sqlast.KindUpdate || prepared.statement.Kind == sqlast.KindDelete))) {
			if data == nil {
				return nil, true, ErrReplicatedSQLTransactionUnsupported
			}
			bound, err = bindReplicatedBypassWritePlan(prepared, args, tableProfile.PrimaryKeys)
			if err != nil {
				return nil, true, err
			}
		} else {
			bound = &ws.boundWrites[index]
			if index == 0 && prepared.statement.Kind == sqlast.KindInsert && len(prepared.writeGlobalIndexes) > 0 && bound.reuse == nil {
				bound.reuse = new(insertBindBuffers)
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
		if isInsertSelect {
			if data == nil {
				return nil, true, ErrReplicatedSQLTransactionUnsupported
			}
			statements[index].insertSelect = true
			preimageMode = replicatedSQLLinearizablePreimage
		} else if prepared.statement.Kind == sqlast.KindUpdate &&
			!isReplicatedExactPKUpdate(prepared, bound, tableProfile.PrimaryKeys) {
			if data == nil {
				return nil, true, ErrReplicatedSQLTransactionUnsupported
			}
			statements[index].distributedScan = true
			preimageMode = replicatedSQLLinearizablePreimage
		} else if prepared.statement.Kind == sqlast.KindDelete &&
			!isReplicatedFinitePKDelete(prepared, bound, tableProfile.PrimaryKeys) {
			if data == nil {
				return nil, true, ErrReplicatedSQLTransactionUnsupported
			}
			statements[index].distributedScan = true
			preimageMode = replicatedSQLLinearizablePreimage
		}
		if preimageMode == replicatedSQLCommittedLeaderPreimage &&
			!preparedDirectUpdateCandidate(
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
			if ctx != nil && ctx.Done() != nil && stopExpressionCancel == nil {
				stopExpressionCancel = context.AfterFunc(ctx, expressionCancel.Cancel)
			}
			// The blind conflict lane (EncodeReplicatedConflictValue) never takes an
			// evaluator; computed UPDATE assignments and ON CONFLICT ... RETURNING
			// materialize post-images on the gateway through updateExec.
			if expression.HasUpdateExpressions() ||
				(expression.HasConflictUpdateExpressions() &&
					prepared.statement.Kind == sqlast.KindInsert &&
					prepared.statement.Insert != nil &&
					prepared.statement.Insert.Returning != nil) {
				updateExec := &query.Exec{}
				updateExec.Options.Cancel = &expressionCancel
				updateExec.Options.Clock = sqlClockFrom(ctx)
				statements[index].updateExec = updateExec
			}
		}
		if prepared.statement.Kind == sqlast.KindInsert &&
			prepared.statement.Insert != nil &&
			prepared.statement.Insert.Returning != nil &&
			prepared.statement.Insert.OnConflictUpdate != nil {
			statements[index].conflictArgs = args
		}
		if prepared.statement.Kind == sqlast.KindInsert && !isInsertSelect {
			constraints := snapshot.declaredTableConstraints(tableProfile.Table)
			if len(prepared.statement.Insert.Columns) != 0 {
				insert := prepared.statement.Insert
				if uint64(len(insert.Rows)) > profile.MaxTransactionMutations {
					return nil, true, ErrTransactionMutationLimit
				}
				encoder, encodeErr := constraints.PrepareFlatInsertEncoder(insert)
				if encodeErr != nil {
					return nil, true, encodeErr
				}
				encoder.BindExpressions(queries[index].SQL, sqlExprEnv(ctx, executor.clusterIDGen()))
				if len(insert.Rows) > 1 {
					bound.insertDocs = make([][]byte, len(insert.Rows))
				}
				for row := range insert.Rows {
					maxBytes := int(min(uint64(tableProfile.MaxDocumentBytes), profile.MaxTransactionBytes-encodedFlatBytes))
					document, encodeErr := encoder.Encode(&insert.Rows[row], args, maxBytes)
					if encodeErr != nil {
						return nil, true, encodeErr
					}
					if constraints.HasDefaults() {
						document, encodeErr = constraints.ApplyDefaultsWithIdentity(document, maxBytes, insert.Overriding, sqldriver.ExprEnv{Sequences: executor.clusterIDGen(), Clock: sqlClockFrom(ctx)})
						if encodeErr != nil {
							return nil, true, encodeErr
						}
					}
					if len(bound.rowKeys[row]) != len(tableProfile.PrimaryKeys) {
						pointers, ptrErr := ensureReplicatedKeyPointers(bound, tableProfile.PrimaryKeys)
						if ptrErr != nil {
							return nil, true, ptrErr
						}
						ws := acquireReplicatedSQLDocumentWorkspace()
						tuple, tupleErr := replicatedSQLDocumentPrimaryTupleOwned(document, pointers, ws)
						releaseReplicatedSQLDocumentWorkspace(ws)
						if tupleErr != nil {
							return nil, true, tupleErr
						}
						rowKey := make([]distribution.Scalar, tuple.arity)
						copy(rowKey, tuple.slice())
						bound.rowKeys[row] = rowKey
					}
					encodedFlatBytes += uint64(len(document))
					if len(insert.Rows) == 1 {
						bound.insertDoc = document
					} else {
						bound.insertDocs[row] = document
					}
				}
				if constraints.HasDefaults() && len(prepared.writeGlobalIndexes) != 0 {
					docs := bound.insertDocs
					var singleDoc [1][]byte
					if len(docs) == 0 {
						singleDoc[0] = bound.insertDoc
						docs = singleDoc[:]
					}
					if idxErr := prepared.bindGlobalIndexInsertDocuments(bound, docs); idxErr != nil {
						return nil, true, idxErr
					}
				}
			} else if constraints.HasDefaults() {
				if len(bound.insertDocs) > 0 {
					for row := range bound.insertDocs {
						maxBytes := int(min(uint64(tableProfile.MaxDocumentBytes), profile.MaxTransactionBytes-encodedFlatBytes))
						document, defErr := constraints.ApplyDefaultsWithIdentity(bound.insertDocs[row], maxBytes, prepared.statement.Insert.Overriding, sqldriver.ExprEnv{Sequences: executor.clusterIDGen(), Clock: sqlClockFrom(ctx)})
						if defErr != nil {
							return nil, true, defErr
						}
						bound.insertDocs[row] = document
					}
					if len(prepared.writeGlobalIndexes) != 0 {
						if idxErr := prepared.bindGlobalIndexInsertDocuments(bound, bound.insertDocs); idxErr != nil {
							return nil, true, idxErr
						}
					}
				} else if len(bound.insertDoc) > 0 {
					maxBytes := int(min(uint64(tableProfile.MaxDocumentBytes), profile.MaxTransactionBytes-encodedFlatBytes))
					document, defErr := constraints.ApplyDefaultsWithIdentity(bound.insertDoc, maxBytes, prepared.statement.Insert.Overriding, sqldriver.ExprEnv{Sequences: executor.clusterIDGen(), Clock: sqlClockFrom(ctx)})
					if defErr != nil {
						return nil, true, defErr
					}
					bound.insertDoc = document
					if len(prepared.writeGlobalIndexes) != 0 {
						var singleDoc [1][]byte
						singleDoc[0] = bound.insertDoc
						if idxErr := prepared.bindGlobalIndexInsertDocuments(bound, singleDoc[:]); idxErr != nil {
							return nil, true, idxErr
						}
					}
				}
			}
		}
		if prepared.statement.Kind == sqlast.KindInsert &&
			prepared.statement.Insert.Returning == nil &&
			sqldriver.ReplicatedConflictProgram(prepared.statement.Insert.OnConflictUpdate) {
			program, encodeErr := sqldriver.EncodeReplicatedConflictProgram(prepared.statement.Insert.OnConflictUpdate, args, conflictParameterTypes)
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
	documentWorkspace := acquireReplicatedSQLDocumentWorkspace()
	defer releaseReplicatedSQLDocumentWorkspace(documentWorkspace)
	var phase1Mutations uint64
	phase1Bytes := encodedFlatBytes
	for statementIndex := range statements {
		statement := &statements[statementIndex]
		if statement.distributedScan || statement.insertSelect {
			continue
		}
		if fixedCount, countErr := replicatedSQLMutationInputCountWithReturning(statement, false); countErr == nil {
			if uint64(fixedCount) > profile.MaxTransactionMutations-phase1Mutations {
				return nil, true, ErrTransactionMutationLimit
			}
			phase1Mutations += uint64(fixedCount)
		}
		if statement.bound != nil && statement.prepared != nil &&
			statement.prepared.statement.Kind == sqlast.KindInsert &&
			len(statement.prepared.statement.Insert.Columns) == 0 {
			if len(statement.bound.insertDocs) > 0 {
				for _, doc := range statement.bound.insertDocs {
					phase1Bytes += uint64(len(doc))
				}
			} else {
				phase1Bytes += uint64(len(statement.bound.insertDoc))
			}
		} else if statement.bound != nil && len(statement.bound.updateDoc) > 0 {
			phase1Bytes += uint64(len(statement.bound.updateDoc))
		}
	}
	for statementIndex := range statements {
		statement := &statements[statementIndex]
		if !statement.distributedScan && !statement.insertSelect {
			continue
		}
		remainingMutations := profile.MaxTransactionMutations - phase1Mutations
		remainingBytes := profile.MaxTransactionBytes
		if phase1Bytes < remainingBytes {
			remainingBytes -= phase1Bytes
		} else {
			remainingBytes = 0
		}
		if statement.distributedScan {
			scanBytes, scanErr := executor.scanReplicatedSQLStatement(
				ctx, snapshot, data, queries[statementIndex], statement,
				profile, remainingMutations, remainingBytes, documentWorkspace,
			)
			if scanErr != nil {
				return nil, true, scanErr
			}
			phase1Bytes += scanBytes
			phase1Mutations += uint64(len(statement.scannedRows))
		} else if statement.insertSelect {
			matBytes, matErr := executor.materializeReplicatedInsertSelect(
				ctx, snapshot, data, queries[statementIndex], statement,
				profile, remainingMutations, remainingBytes, documentWorkspace,
			)
			if matErr != nil {
				return nil, true, matErr
			}
			phase1Bytes += matBytes
			phase1Mutations += uint64(len(statement.bound.rowKeys))
		}
	}
	// Size the hot vectors from the exact, already-bounded base mutation count.
	// This avoids logarithmic slice growth for one wide VALUES/IN statement
	// without eagerly reserving its potential global-index side effects.
	returning := len(queries) == 1 && statements[0].prepared != nil && statements[0].prepared.statement.ReturnsRows()
	baseMutationCount := 0
	for statementIndex := range statements {
		count, countErr := replicatedSQLMutationInputCountWithReturning(&statements[statementIndex], returning)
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
	slab := replicatedSQLTargetSlab{
		replicas: make([]ReplicatedEndpoint, 0, targetHint*ServingReplicaCount),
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
	var txnScalar [replication.MaxMutationKeyBytes + 16]byte
	var txnReplicas [ServingReplicaCount]ReplicatedEndpoint
	var txnPrep replicatedTableResolvePrep
	txnHavePrep := false
	var txnReuse ReplicatedRoute
	txnHaveReuse := false

	var returningDocs [][]byte
	for statementIndex := range statements {
		statement := &statements[statementIndex]
		inputCount, err := replicatedSQLMutationInputCountWithReturning(statement, returning)
		if err != nil {
			return nil, true, err
		}
		// The placement mapper depends only on the statement spec; building
		// it once per statement preserves the exact first-mutation panic
		// timing of the per-mutation build it replaces.
		var statementMapper *distribution.NativeMapper
		hasOutgoingFKs := len(snapshot.declaredTableConstraints(statement.profile.Table).ForeignKeys()) != 0
		hasReferencingFKs := len(snapshot.referencingForeignKeys(statement.profile.Table)) != 0
		isConflictReturning := returning &&
			statement.prepared.statement.Kind == sqlast.KindInsert &&
			statement.prepared.statement.Insert != nil &&
			(statement.prepared.statement.Insert.OnConflictDoNothing ||
				statement.prepared.statement.Insert.OnConflictUpdate != nil)
		var (
			seenConflictKeys       map[string]struct{}
			seenConflictUniqueKeys map[string]struct{}
		)
		if isConflictReturning {
			seenConflictKeys = make(map[string]struct{}, inputCount)
			insert := statement.prepared.statement.Insert
			if insert.OnConflictDoNothing && insert.ConflictTarget == nil && len(statement.prepared.writeGlobalIndexes) != 0 {
				seenConflictUniqueKeys = make(map[string]struct{}, inputCount)
			}
			if insert.OnConflictUpdate != nil {
				constraints := snapshot.declaredTableConstraints(statement.profile.Table)
				if err := constraints.ValidateUpdateAssignments(insert.OnConflictUpdate.Assignments); err != nil {
					return nil, true, err
				}
			}
		}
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
				replacement, replacementErr := replicatedSQLDocumentPrimaryTuple(
					document, statement.bound.keyPointers, documentWorkspace,
				)
				if replacementErr != nil {
					return nil, true, replacementErr
				}
				var replacementKey [replication.MaxMutationKeyBytes]byte
				encodedReplacement, replacementOK := appendReplicatedSQLTupleKey(
					replacementKey[:0], replacement.slice(),
				)
				if !replacementOK || !bytes.Equal(key, encodedReplacement) {
					return nil, true, ErrWriteShardKeyMove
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
				&txnPrep, ownedKey, txnScalar[:0], txnReplicas[:0],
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
			if isConflictReturning {
				if data == nil {
					return nil, true, ErrReplicatedSQLTransactionUnsupported
				}
				constraints := snapshot.declaredTableConstraints(statement.profile.Table)
				document, err = vibejson.AppendCanonicalize(nil, document)
				if err != nil {
					return nil, true, err
				}
				if len(document) > int(statement.profile.MaxDocumentBytes) {
					return nil, true, ErrTransactionByteLimit
				}
				if constraints.HasSchema() {
					if schemaErr := constraints.ValidateSchema(document, int(statement.profile.MaxDocumentBytes)); schemaErr != nil {
						return nil, true, schemaErr
					}
				}
				if constraints.HasChecks() {
					if checkErr := constraints.ValidateCheck(document, sqlClockFrom(ctx)); checkErr != nil {
						return nil, true, checkErr
					}
				}
				insert := statement.prepared.statement.Insert
				keyStr := string(ownedKey)
				if _, dup := seenConflictKeys[keyStr]; dup {
					if insert.OnConflictDoNothing {
						continue
					}
					return nil, true, sqldriver.ErrUpsertCardinality
				}
				seenConflictKeys[keyStr] = struct{}{}

				oldDocument, found, readErr := readReplicatedSQLDocument(
					data, ctx, resolved.Route, statement.profile, ownedKey,
				)
				if readErr != nil {
					return nil, true, readErr
				}
				if insert.OnConflictDoNothing {
					if found {
						baseMutation = replication.Mutation{
							Kind:                replication.MutationCheckDigestEqual,
							Key:                 ownedKey,
							ExpectedValueLength: uint64(len(oldDocument)),
							ExpectedValueDigest: replication.Digest(sha256.Sum256(oldDocument)),
						}
					} else {
						if insert.ConflictTarget == nil && len(statement.prepared.writeGlobalIndexes) != 0 {
							skipped, uqHit, uqErr := checkReplicatedUniqueGlobalIndexConflict(
								ctx, snapshot, data, statement.prepared.writeGlobalIndexes,
								document, documentWorkspace, seenConflictUniqueKeys,
							)
							if uqErr != nil {
								return nil, true, uqErr
							}
							if skipped {
								continue
							}
							if uqHit != nil {
								uqTarget, uqAppendErr := appendReplicatedSQLMutation(
									&targets, &byGroup, &slab, uqHit.route, uqHit.bucketBits, uqHit.scope,
									uqHit.profile.Relation, uqHit.checkMutation, 1,
								)
								if uqAppendErr != nil {
									return nil, true, uqAppendErr
								}
								if admitErr := admitReplicatedSQLMutation(
									profile, &mutationCount, &mutationBytes, uqHit.checkMutation,
								); admitErr != nil {
									return nil, true, admitErr
								}
								identities = append(identities, replicatedSQLMutationIdentity{
									target: uqTarget, relation: uqHit.profile.Relation, key: uqHit.checkMutation.Key,
								})
								continue
							}
						}
						baseMutation = replication.Mutation{
							Kind:  replication.MutationPutAbsent,
							Key:   ownedKey,
							Value: document,
						}
						returningDocs = append(returningDocs, bytes.Clone(document))
						if hasOutgoingFKs {
							fkCheckDocs = append(fkCheckDocs, document)
						}
						if len(statement.prepared.writeGlobalIndexes) != 0 {
							captureRows := [][]shardservice.Cell{{{Bytes: ownedKey}, {Null: true}, {Bytes: document}}}
							if captureErr := statement.prepared.bindGlobalIndexCapture(
								statement.bound, target, captureRows,
							); captureErr != nil {
								return nil, true, captureErr
							}
							indexStart = 0
							indexEnd = len(statement.bound.globalIndexes)
							if seenConflictUniqueKeys != nil {
								for idxOrd := indexStart; idxOrd < indexEnd; idxOrd++ {
									idx := &statement.bound.globalIndexes[idxOrd]
									if idx.metadata.Flags&IndexUnique != 0 {
										ek := statement.bound.globalIndexArena[idx.entryStart:idx.entryEnd]
										seenConflictUniqueKeys[idx.metadata.Name+"\x00"+string(ek)] = struct{}{}
									}
								}
							}
						}
					}
				} else {
					if !found {
						baseMutation = replication.Mutation{
							Kind:  replication.MutationPutAbsent,
							Key:   ownedKey,
							Value: document,
						}
						returningDocs = append(returningDocs, bytes.Clone(document))
						if hasOutgoingFKs {
							fkCheckDocs = append(fkCheckDocs, document)
						}
						if len(statement.prepared.writeGlobalIndexes) != 0 {
							captureRows := [][]shardservice.Cell{{{Bytes: ownedKey}, {Null: true}, {Bytes: document}}}
							if captureErr := statement.prepared.bindGlobalIndexCapture(
								statement.bound, target, captureRows,
							); captureErr != nil {
								return nil, true, captureErr
							}
							indexStart = 0
							indexEnd = len(statement.bound.globalIndexes)
						}
					} else {
						updatedDoc, matched, matErr := materializeInteractiveConflictUpdate(
							statement.assignmentExpression, statement.updateExec, insert.OnConflictUpdate,
							oldDocument, document, statement.conflictArgs, int(statement.profile.MaxDocumentBytes),
							constraints, sqldriver.ExprEnv{Sequences: executor.clusterIDGen(), Clock: sqlClockFrom(ctx)},
						)
						if matErr != nil {
							return nil, true, matErr
						}
						if !matched {
							baseMutation = replication.Mutation{
								Kind:                replication.MutationCheckDigestEqual,
								Key:                 ownedKey,
								ExpectedValueLength: uint64(len(oldDocument)),
								ExpectedValueDigest: replication.Digest(sha256.Sum256(oldDocument)),
							}
						} else {
							pointers, ptrErr := ensureReplicatedKeyPointers(statement.bound, statement.profile.PrimaryKeys)
							if ptrErr != nil {
								return nil, true, ptrErr
							}
							replacement, replacementErr := replicatedSQLDocumentPrimaryTuple(
								updatedDoc, pointers, documentWorkspace,
							)
							if replacementErr != nil {
								return nil, true, replacementErr
							}
							var replacementKey [replication.MaxMutationKeyBytes]byte
							encodedReplacement, replacementOK := appendReplicatedSQLTupleKey(replacementKey[:0], replacement.slice())
							if !replacementOK || !bytes.Equal(ownedKey, encodedReplacement) {
								return nil, true, ErrWriteShardKeyMove
							}
							if len(updatedDoc) > int(statement.profile.MaxDocumentBytes) {
								return nil, true, ErrTransactionByteLimit
							}
							baseMutation = replication.Mutation{
								Kind:                replication.MutationPutDigestEqual,
								Key:                 ownedKey,
								Value:               updatedDoc,
								ExpectedValueLength: uint64(len(oldDocument)),
								ExpectedValueDigest: replication.Digest(sha256.Sum256(oldDocument)),
							}
							returningDocs = append(returningDocs, bytes.Clone(updatedDoc))
							if hasOutgoingFKs {
								fkCheckDocs = append(fkCheckDocs, updatedDoc)
							}
							if hasReferencingFKs {
								parentUpdates = append(parentUpdates, parentUpdateDocs{oldDoc: oldDocument, newDoc: updatedDoc})
							}
							if len(statement.prepared.writeGlobalIndexes) != 0 {
								captureRows := [][]shardservice.Cell{{{Bytes: ownedKey}, {Bytes: oldDocument}, {Bytes: updatedDoc}}}
								if captureErr := statement.prepared.bindGlobalIndexCapture(
									statement.bound, target, captureRows,
								); captureErr != nil {
									return nil, true, captureErr
								}
								indexStart = 0
								indexEnd = len(statement.bound.globalIndexes)
							}
						}
					}
				}
			} else {
				var oldDocument []byte
				if statement.distributedScan {
					oldDocument = statement.scannedRows[inputOrdinal].document
				}
				missingPartial := false
				if kind == replication.MutationPutPresent && len(statement.bound.updateAssignments) != 0 {
					found := statement.distributedScan
					if !statement.distributedScan {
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
								constraints, sqldriver.ExprEnv{Sequences: executor.clusterIDGen(), Clock: sqlClockFrom(ctx)},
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
								constraints, sqldriver.ExprEnv{Sequences: executor.clusterIDGen(), Clock: sqlClockFrom(ctx)},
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
					if !statement.distributedScan {
						statement.bound.updateDoc = document
					}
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
						if !statement.distributedScan {
							statement.bound.updateDoc = document
						}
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
					replacement, replacementErr := replicatedSQLDocumentPrimaryTuple(
						document, statement.bound.keyPointers, documentWorkspace,
					)
					if replacementErr != nil {
						return nil, true, replacementErr
					}
					var replacementKey [replication.MaxMutationKeyBytes]byte
					encodedReplacement, replacementOK := appendReplicatedSQLTupleKey(replacementKey[:0], replacement.slice())
					if !replacementOK || !bytes.Equal(key, encodedReplacement) {
						return nil, true, ErrWriteShardKeyMove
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
				if statement.distributedScan && !missingPartial {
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
				if returning {
					switch statement.bound.kind {
					case sqlast.KindInsert:
						returningDocs = append(returningDocs, bytes.Clone(document))
					case sqlast.KindUpdate:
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
	if returning && len(targets) > 0 && len(returningDocs) > 0 {
		targets[0].ReturningDocs = returningDocs
	}
	return targets, true, nil
}

func replicatedSQLConflictActionPosition(insert *sqlast.InsertStmt) int {
	if insert != nil && insert.OnConflictUpdate != nil {
		return insert.OnConflictUpdate.Pos
	}
	if insert != nil {
		return insert.OnConflictPos
	}
	return 0
}

func replicatedSQLMutationInputCount(
	statement *replicatedSQLBoundStatement,
) (int, error) {
	return replicatedSQLMutationInputCountWithReturning(statement, false)
}

func replicatedSQLMutationInputCountWithReturning(
	statement *replicatedSQLBoundStatement,
	allowReturning bool,
) (int, error) {
	if statement == nil || statement.prepared == nil || statement.bound == nil ||
		statement.profile.Relation == 0 {
		return 0, ErrReplicatedSQLTransactionUnsupported
	}
	arity := len(statement.profile.PrimaryKeys)
	if arity < 1 || arity > distribution.KeyspaceWidth {
		return 0, ErrReplicatedSQLTransactionUnsupported
	}
	prepared, bound := statement.prepared, statement.bound
	switch prepared.statement.Kind {
	case sqlast.KindInsert:
		insert := prepared.statement.Insert
		isConflictReturning := insert != nil && insert.Returning != nil && (insert.OnConflictDoNothing || insert.OnConflictUpdate != nil)
		if insert == nil ||
			(insert.Returning != nil && !allowReturning) ||
			(insert.OnConflictUpdate != nil && !replicatedConflictActionSupported(insert.OnConflictUpdate)) ||
			(insert.Source != nil && insert.OnConflictUpdate != nil) ||
			(!isConflictReturning && len(prepared.writeGlobalIndexes) != 0 && (insert.OnConflictUpdate != nil || insert.OnConflictDoNothing)) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		if statement.insertSelect {
			rowCount := len(bound.rowKeys)
			if rowCount == 0 {
				return 0, nil
			}
			if len(bound.globalIndexes) > rowCount*len(prepared.writeGlobalIndexes) {
				return 0, ErrReplicatedSQLTransactionUnsupported
			}
			if rowCount == 1 {
				if len(bound.rowKeys[0]) != arity || len(bound.insertDoc) == 0 {
					return 0, ErrReplicatedSQLTransactionUnsupported
				}
			} else {
				if len(bound.insertDocs) != rowCount {
					return 0, ErrReplicatedSQLTransactionUnsupported
				}
				for ordinal := range bound.rowKeys {
					if len(bound.rowKeys[ordinal]) != arity || len(bound.insertDocs[ordinal]) == 0 {
						return 0, ErrReplicatedSQLTransactionUnsupported
					}
				}
			}
			return rowCount, nil
		}
		if insert.Source != nil || len(insert.Rows) == 0 ||
			len(bound.rowKeys) != len(insert.Rows) ||
			len(bound.globalIndexes) > len(insert.Rows)*len(prepared.writeGlobalIndexes) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		if len(insert.Rows) == 1 {
			if len(bound.rowKeys[0]) != arity || len(bound.insertDoc) == 0 {
				return 0, ErrReplicatedSQLTransactionUnsupported
			}
		} else {
			if len(bound.insertDocs) != len(insert.Rows) {
				return 0, ErrReplicatedSQLTransactionUnsupported
			}
			for ordinal := range bound.rowKeys {
				if len(bound.rowKeys[ordinal]) != arity || len(bound.insertDocs[ordinal]) == 0 {
					return 0, ErrReplicatedSQLTransactionUnsupported
				}
			}
		}
		return len(insert.Rows), nil
	case sqlast.KindUpdate:
		update := prepared.statement.Update
		if update == nil || (update.Returning != nil && !allowReturning) ||
			(len(bound.updateDoc) == 0 && len(bound.updateAssignments) == 0) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		if statement.distributedScan {
			return len(statement.scannedRows), nil
		}
		if len(update.OrderBy) != 0 || update.Limit != nil || !replicatedSQLExactPrimaryFilter(
			update.Filter, statement.profile.PrimaryKeys,
		) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		if _, ok := replicatedSQLExactConstraint(bound.constraints, arity); !ok {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		return 1, nil
	case sqlast.KindDelete:
		deleteStatement := prepared.statement.Delete
		if deleteStatement == nil || (deleteStatement.Returning != nil && !allowReturning) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		if statement.distributedScan {
			return len(statement.scannedRows), nil
		}
		if len(deleteStatement.OrderBy) != 0 || deleteStatement.Limit != nil ||
			deleteStatement.All || !replicatedSQLFinitePrimaryFilter(
			deleteStatement.Filter, statement.profile.PrimaryKeys,
		) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		if arity == 1 {
			if len(bound.constraints) != 1 ||
				bound.constraints[0].Kind != distribution.DomainFinite ||
				len(bound.constraints[0].Values) == 0 {
				return 0, ErrReplicatedSQLTransactionUnsupported
			}
			return len(bound.constraints[0].Values), nil
		}
		if _, ok := replicatedSQLExactConstraint(bound.constraints, arity); !ok {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		return 1, nil
	default:
		return 0, ErrReplicatedSQLTransactionUnsupported
	}
}

func replicatedSQLMutationInput(
	statement *replicatedSQLBoundStatement,
	ordinal int,
) (replicatedSQLKeyTuple, []byte, replication.MutationKind, error) {
	arity := len(statement.profile.PrimaryKeys)
	if ordinal < 0 || arity < 1 || arity > distribution.KeyspaceWidth {
		return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
	}
	prepared, bound := statement.prepared, statement.bound
	switch prepared.statement.Kind {
	case sqlast.KindInsert:
		if ordinal >= len(bound.rowKeys) || len(bound.rowKeys[ordinal]) != arity {
			return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
		}
		document := bound.insertDoc
		if len(bound.rowKeys) > 1 {
			if ordinal >= len(bound.insertDocs) {
				return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
			}
			document = bound.insertDocs[ordinal]
		}
		kind := replication.MutationPutAbsent
		if prepared.statement.Insert.OnConflictDoNothing {
			kind = replication.MutationPutIfAbsent
		} else if action := prepared.statement.Insert.OnConflictUpdate; action.WholeDocument() && action.Where == nil {
			// Both branches publish exactly the canonical candidate. The native
			// put validates its schema and physical key at the replicated apply
			// point and retains one affected row for inserts and replacements.
			kind = replication.MutationPut
		} else if sqldriver.ReplicatedConflictProgram(prepared.statement.Insert.OnConflictUpdate) {
			kind = replication.MutationPutConflict
		}
		var tuple replicatedSQLKeyTuple
		tuple.arity = uint8(arity)
		copy(tuple.values[:arity], bound.rowKeys[ordinal])
		return tuple, document, kind, nil
	case sqlast.KindUpdate:
		if statement.distributedScan {
			if ordinal >= len(statement.scannedRows) {
				return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
			}
			var doc []byte
			if len(bound.updateAssignments) == 0 {
				doc = bound.updateDoc
			}
			return statement.scannedRows[ordinal].tuple, doc, replication.MutationPutPresent, nil
		}
		tuple, ok := replicatedSQLExactConstraint(bound.constraints, arity)
		if !ok || ordinal != 0 {
			return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
		}
		if len(statement.int64Delta) != 0 {
			return tuple, statement.int64Delta, replication.MutationJSONInt64Delta, nil
		}
		return tuple, bound.updateDoc, replication.MutationPutPresent, nil
	case sqlast.KindDelete:
		if statement.distributedScan {
			if ordinal >= len(statement.scannedRows) {
				return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
			}
			return statement.scannedRows[ordinal].tuple, nil, replication.MutationDelete, nil
		}
		if arity == 1 {
			if len(bound.constraints) != 1 ||
				bound.constraints[0].Kind != distribution.DomainFinite ||
				ordinal >= len(bound.constraints[0].Values) {
				return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
			}
			var tuple replicatedSQLKeyTuple
			tuple.arity = 1
			tuple.values[0] = bound.constraints[0].Values[ordinal]
			return tuple, nil, replication.MutationDelete, nil
		}
		tuple, ok := replicatedSQLExactConstraint(bound.constraints, arity)
		if !ok || ordinal != 0 {
			return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
		}
		return tuple, nil, replication.MutationDelete, nil
	default:
		return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
	}
}

// replicatedSQLGlobalIndexRange selects only the index mutations derived from
// one VALUES row. bindGlobalIndexInserts / bindGlobalIndexInsertDocuments emit
// mutations in non-decreasing rowOrdinal order (omitting rows whose key is
// NULL), so binary search finds the contiguous subrange without allocating.
// UPDATE/DELETE capture appends a single statement-wide vector and therefore
// keeps the full range.
func replicatedSQLGlobalIndexRange(
	statement *replicatedSQLBoundStatement,
	ordinal int,
) (int, int) {
	if statement == nil || statement.bound == nil {
		return 0, 0
	}
	if statement.prepared == nil || statement.bound.kind != sqlast.KindInsert {
		return 0, len(statement.bound.globalIndexes)
	}
	items := statement.bound.globalIndexes
	lo, hi := 0, len(items)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if items[mid].rowOrdinal < ordinal {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	start := lo
	end := start
	for end < len(items) && items[end].rowOrdinal == ordinal {
		end++
	}
	return start, end
}

func sameReplicatedSQLGlobalIndexTarget(
	left, right *boundGlobalIndexMutation,
) bool {
	return left != nil && right != nil &&
		left.metadata.IndexID == right.metadata.IndexID &&
		left.metadata.Incarnation == right.metadata.Incarnation &&
		left.metadata.Relation == right.metadata.Relation &&
		left.distribution == right.distribution &&
		sameWriteTarget(left.target, right.target) &&
		left.routingVersion == right.routingVersion && left.bucketBits == right.bucketBits &&
		left.scope == right.scope
}

func readReplicatedSQLIndexedDocument(
	data *ReplicatedExecutor,
	ctx context.Context,
	route ReplicatedRoute,
	profile ReplicatedTableProfile,
	key []byte,
) ([]byte, error) {
	value, found, err := readReplicatedSQLDocument(data, ctx, route, profile, key)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrReplicatedTransactionConflict
	}
	return value, nil
}

func readReplicatedSQLDocument(
	data *ReplicatedExecutor,
	ctx context.Context,
	route ReplicatedRoute,
	profile ReplicatedTableProfile,
	key []byte,
) ([]byte, bool, error) {
	if data == nil || profile.Relation == 0 ||
		profile.MaxDocumentBytes == 0 {
		return nil, false, ErrReplicatedSQLTransactionUnsupported
	}
	result, err := data.ReadPoint(
		ctx, route, ReplicatedPointRead{
			Relation: profile.Relation, Key: key, MinimumApplied: 1,
			MaxValueBytes: profile.MaxDocumentBytes, Linearizable: true,
		},
	)
	if err != nil {
		return nil, false, err
	}
	if !result.Found {
		return nil, false, nil
	}
	if len(result.Value) == 0 {
		return nil, false, ErrReplicatedRoute
	}
	return result.Value, true, nil
}

func readReplicatedSQLDocumentCommitted(
	data *ReplicatedExecutor,
	ctx context.Context,
	route ReplicatedRoute,
	profile ReplicatedTableProfile,
	key []byte,
) ([]byte, bool, error) {
	if data == nil || profile.Relation == 0 ||
		profile.MaxDocumentBytes == 0 {
		return nil, false, ErrReplicatedSQLTransactionUnsupported
	}
	result, err := data.readCommittedPoint(
		ctx, route, ReplicatedPointRead{
			Relation: profile.Relation, Key: key, MinimumApplied: 1,
			MaxValueBytes: profile.MaxDocumentBytes,
		}, serviceauthz.CapabilityDataRead,
	)
	if err != nil {
		return nil, false, err
	}
	if !result.Found {
		return nil, false, nil
	}
	if len(result.Value) == 0 {
		return nil, false, ErrReplicatedRoute
	}
	return result.Value, true, nil
}

func (snapshot *Snapshot) resolveReplicatedSQLGlobalIndex(
	index *boundGlobalIndexMutation,
) (ReplicatedRoute, ReplicatedTableProfile, error) {
	if snapshot == nil || index == nil || index.metadata.Relation == "" ||
		index.target.Shard == "" || index.bucketBits == 0 {
		return ReplicatedRoute{}, ReplicatedTableProfile{}, ErrReplicatedSQLTransactionUnsupported
	}
	entry, ok := snapshot.replicatedTableAtBytes(byteview.Bytes(index.metadata.Relation))
	if !ok {
		return ReplicatedRoute{}, ReplicatedTableProfile{}, ErrReplicatedSQLWriteUnavailable
	}
	profile, ok := snapshot.replicatedTableProfileAt(entry)
	if !ok || profile.Relation == 0 {
		return ReplicatedRoute{}, ReplicatedTableProfile{}, ErrReplicatedSQLWriteUnavailable
	}
	manifest, ok := snapshot.Manifest(index.distribution)
	if !ok || manifest.Version() != index.routingVersion {
		return ReplicatedRoute{}, ReplicatedTableProfile{}, ErrReplicatedSQLWriteUnavailable
	}
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, ok := snapshot.ResolveReplicatedRoute(
		index.distribution, index.target.Shard, replicas[:0],
	)
	if !ok || route.AllocationGeneration != uint64(index.target.AllocationGeneration) ||
		route.Command.OwnershipEpoch != uint64(index.target.OwnershipEpoch) ||
		route.Command.RoutingVersion > uint64(index.routingVersion) ||
		route.Command.SchemaGeneration != profile.SchemaGeneration ||
		route.LogicalSchemaDigest != profile.LogicalSchemaDigest {
		return ReplicatedRoute{}, ReplicatedTableProfile{}, ErrReplicatedSQLWriteUnavailable
	}
	return route, profile, nil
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

type replicatedSQLKeyTuple struct {
	values [distribution.KeyspaceWidth]distribution.Scalar
	arity  uint8
}

func (t *replicatedSQLKeyTuple) slice() []distribution.Scalar {
	return t.values[:t.arity]
}

func replicatedSQLExactPrimaryFilter(filter *sqlast.SelectStmt, primaries []string) bool {
	if filter == nil || filter.Where == nil || filter.With != nil || filter.Set != nil ||
		len(filter.From) != 1 ||
		filter.Having != nil || len(filter.GroupBy) != 0 || len(filter.OrderBy) != 0 ||
		filter.Limit != nil || filter.Offset != nil ||
		len(primaries) < 1 || len(primaries) > distribution.KeyspaceWidth {
		return false
	}
	if len(primaries) == 1 {
		where := filter.Where
		if path, value, ok := sqlast.NullSafeEqualityPathOperand(where); ok {
			where = &sqlast.Expr{Kind: sqlast.ExprCompare, Op: sqlast.OpEq, Path: path, Value: value, Column: -1}
		}
		if where.Kind != sqlast.ExprCompare || where.Op != sqlast.OpEq || where.Negated ||
			where.Agg != sqlast.AggNone || where.Column != -1 || where.Path == nil ||
			where.Path.Source != 0 || where.Path.MergedUsing != 0 || where.RightPath != nil ||
			where.Subquery != nil || len(where.Kids) != 0 {
			return false
		}
		var pointer [replication.MaxIdentityBytes]byte
		encoded := where.Path.AppendPointer(pointer[:0])
		return string(encoded) == primaries[0]
	}
	var seenMask uint8
	leafCount := 0
	var walk func(*sqlast.Expr) bool
	walk = func(expr *sqlast.Expr) bool {
		if expr == nil {
			return false
		}
		if expr.Kind == sqlast.ExprAnd {
			if expr.Negated || len(expr.Kids) == 0 {
				return false
			}
			for _, kid := range expr.Kids {
				if !walk(kid) {
					return false
				}
			}
			return true
		}
		if path, value, ok := sqlast.NullSafeEqualityPathOperand(expr); ok {
			expr = &sqlast.Expr{Kind: sqlast.ExprCompare, Op: sqlast.OpEq, Path: path, Value: value, Column: -1}
		}
		if expr.Kind != sqlast.ExprCompare || expr.Op != sqlast.OpEq || expr.Negated ||
			expr.Agg != sqlast.AggNone || expr.Column != -1 || expr.Path == nil ||
			expr.Path.Source != 0 || expr.Path.MergedUsing != 0 || expr.RightPath != nil ||
			expr.Subquery != nil || len(expr.Kids) != 0 {
			return false
		}
		var pointer [replication.MaxIdentityBytes]byte
		encoded := string(expr.Path.AppendPointer(pointer[:0]))
		idx := slices.Index(primaries, encoded)
		if idx < 0 || seenMask&(uint8(1)<<idx) != 0 {
			return false
		}
		seenMask |= uint8(1) << idx
		leafCount++
		return true
	}
	if !walk(filter.Where) {
		return false
	}
	return leafCount == len(primaries) && seenMask == uint8((1<<len(primaries))-1)
}

// replicatedSQLFinitePrimaryFilter accepts a positive primary-key equality or
// (for single-column PK) IN-membership predicate and no residual SQL operator.
func replicatedSQLFinitePrimaryFilter(filter *sqlast.SelectStmt, primaries []string) bool {
	if len(primaries) > 1 {
		return replicatedSQLExactPrimaryFilter(filter, primaries)
	}
	if len(primaries) != 1 || filter == nil || filter.Where == nil || filter.With != nil || filter.Set != nil ||
		len(filter.From) != 1 || filter.Having != nil || len(filter.GroupBy) != 0 ||
		len(filter.OrderBy) != 0 || filter.Limit != nil || filter.Offset != nil {
		return false
	}
	where := filter.Where
	if path, value, ok := sqlast.NullSafeEqualityPathOperand(where); ok {
		where = &sqlast.Expr{Kind: sqlast.ExprCompare, Op: sqlast.OpEq, Path: path, Value: value, Column: -1}
	}
	if where.Negated || where.Agg != sqlast.AggNone || where.Column != -1 ||
		where.Path == nil || where.Path.Source != 0 || where.Path.MergedUsing != 0 ||
		where.RightPath != nil || where.Subquery != nil || len(where.Kids) != 0 {
		return false
	}
	switch where.Kind {
	case sqlast.ExprCompare:
		if where.Op != sqlast.OpEq {
			return false
		}
	case sqlast.ExprIn:
		if len(where.List) == 0 {
			return false
		}
	default:
		return false
	}
	var pointer [replication.MaxIdentityBytes]byte
	encoded := where.Path.AppendPointer(pointer[:0])
	return string(encoded) == primaries[0]
}

func replicatedSQLExactConstraint(
	constraints distribution.BoundConstraints,
	arity int,
) (replicatedSQLKeyTuple, bool) {
	if arity < 1 || arity > distribution.KeyspaceWidth || len(constraints) != arity {
		return replicatedSQLKeyTuple{}, false
	}
	var tuple replicatedSQLKeyTuple
	tuple.arity = uint8(arity)
	for i := 0; i < arity; i++ {
		if constraints[i].Kind != distribution.DomainFinite || len(constraints[i].Values) != 1 {
			return replicatedSQLKeyTuple{}, false
		}
		tuple.values[i] = constraints[i].Values[0]
	}
	return tuple, true
}

func appendReplicatedSQLTupleKey(
	destination []byte,
	scalars []distribution.Scalar,
) ([]byte, bool) {
	if len(scalars) == 0 {
		return destination, false
	}
	out := destination
	for i := range scalars {
		var ok bool
		out, ok = appendReplicatedSQLScalarKey(out, scalars[i])
		if !ok {
			return destination, false
		}
	}
	return out, true
}

func appendReplicatedSQLScalarKey(
	destination []byte,
	scalar distribution.Scalar,
) ([]byte, bool) {
	switch scalar.Kind() {
	case distribution.KindString:
		value, ok := scalar.StringValue()
		if !ok {
			return destination, false
		}
		return orderedkey.AppendString(destination, byteview.Bytes(value), orderedkey.Ascending)
	case distribution.KindNumber:
		value, ok := scalar.NumberSpelling()
		if !ok {
			return destination, false
		}
		return orderedkey.AppendNumber(destination, byteview.Bytes(value), orderedkey.Ascending)
	default:
		return destination, false
	}
}

var replicatedSQLDocumentWorkspacePool = sync.Pool{
	New: func() any {
		return &GlobalIndexWorkspace{
			entries: make([]vibejson.IndexEntry, 0, 64),
		}
	},
}

func acquireReplicatedSQLDocumentWorkspace() *GlobalIndexWorkspace {
	return replicatedSQLDocumentWorkspacePool.Get().(*GlobalIndexWorkspace)
}

func releaseReplicatedSQLDocumentWorkspace(workspace *GlobalIndexWorkspace) {
	if workspace == nil {
		return
	}
	if cap(workspace.entries) > 1024 {
		workspace.entries = nil
	} else {
		workspace.entries = workspace.entries[:0]
	}
	if cap(workspace.decoded) > 4096 {
		workspace.decoded = nil
	} else {
		workspace.decoded = workspace.decoded[:0]
	}
	replicatedSQLDocumentWorkspacePool.Put(workspace)
}

func replicatedSQLDocumentPrimaryTuple(
	document []byte,
	pointers []vibejson.CompiledPointer,
	workspace *GlobalIndexWorkspace,
) (replicatedSQLKeyTuple, error) {
	return extractReplicatedSQLDocumentPrimaryTuple(document, pointers, workspace, false)
}

func replicatedSQLDocumentPrimaryTupleOwned(
	document []byte,
	pointers []vibejson.CompiledPointer,
	workspace *GlobalIndexWorkspace,
) (replicatedSQLKeyTuple, error) {
	return extractReplicatedSQLDocumentPrimaryTuple(document, pointers, workspace, true)
}

func extractReplicatedSQLDocumentPrimaryTuple(
	document []byte,
	pointers []vibejson.CompiledPointer,
	workspace *GlobalIndexWorkspace,
	cloneEscaped bool,
) (replicatedSQLKeyTuple, error) {
	arity := len(pointers)
	if len(document) == 0 || arity < 1 || arity > distribution.KeyspaceWidth || workspace == nil {
		return replicatedSQLKeyTuple{}, ErrReplicatedSQLTransactionUnsupported
	}
	if cap(workspace.entries) == 0 {
		workspace.entries = make([]vibejson.IndexEntry, 64)
	}
	index, err := vibejson.BuildIndex(document, workspace.entries[:cap(workspace.entries)])
	if errors.Is(err, jsondoc.ErrIndexFull) {
		needed, reqErr := vibejson.RequiredIndexEntries(document)
		if reqErr != nil {
			return replicatedSQLKeyTuple{}, ErrReplicatedSQLTransactionUnsupported
		}
		if cap(workspace.entries) < needed {
			workspace.entries = make([]vibejson.IndexEntry, needed)
		} else {
			workspace.entries = workspace.entries[:needed]
		}
		index, err = vibejson.BuildIndex(document, workspace.entries)
	}
	if err != nil {
		return replicatedSQLKeyTuple{}, ErrReplicatedSQLTransactionUnsupported
	}
	var tuple replicatedSQLKeyTuple
	tuple.arity = uint8(arity)
	workspace.decoded = workspace.decoded[:0]
	type decodedSpan struct {
		start, end int
		used       bool
	}
	var spans [distribution.KeyspaceWidth]decodedSpan
	root := index.Root()
	for i := 0; i < arity; i++ {
		node, found, ptrErr := root.PointerCompiled(pointers[i])
		if ptrErr != nil || !found || node.Raw().IsNull() {
			return replicatedSQLKeyTuple{}, ErrReplicatedSQLTransactionUnsupported
		}
		value := node.Raw()
		switch value.Kind() {
		case jsondoc.String:
			if text, ok := value.StringBytes(); ok {
				tuple.values[i] = distribution.NewString(byteview.String(text))
				continue
			}
			start := len(workspace.decoded)
			decoded, ok, decodeErr := value.AppendText(workspace.decoded)
			if decodeErr != nil || !ok {
				return replicatedSQLKeyTuple{}, ErrReplicatedSQLTransactionUnsupported
			}
			workspace.decoded = decoded
			spans[i] = decodedSpan{start: start, end: len(decoded), used: true}
		case jsondoc.Number:
			number, ok := value.NumberText()
			if !ok {
				return replicatedSQLKeyTuple{}, ErrReplicatedSQLTransactionUnsupported
			}
			scalar, numberErr := distribution.NewNumber(number)
			if numberErr != nil {
				return replicatedSQLKeyTuple{}, ErrReplicatedSQLTransactionUnsupported
			}
			tuple.values[i] = scalar
		default:
			return replicatedSQLKeyTuple{}, ErrReplicatedSQLTransactionUnsupported
		}
	}
	for i := 0; i < arity; i++ {
		if !spans[i].used {
			continue
		}
		raw := workspace.decoded[spans[i].start:spans[i].end]
		if cloneEscaped {
			tuple.values[i] = distribution.NewString(string(raw))
		} else {
			tuple.values[i] = distribution.NewString(byteview.String(raw))
		}
	}
	return tuple, nil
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

type replicatedUniqueIndexConflictHit struct {
	route         ReplicatedRoute
	profile       ReplicatedTableProfile
	bucketBits    uint8
	scope         distributedtxn.IntentScope
	checkMutation replication.Mutation
}

func checkReplicatedUniqueGlobalIndexConflict(
	ctx context.Context,
	snapshot *Snapshot,
	data *ReplicatedExecutor,
	indexes []preparedGlobalIndex,
	document []byte,
	workspace *GlobalIndexWorkspace,
	seen map[string]struct{},
) (skipped bool, hit *replicatedUniqueIndexConflictHit, err error) {
	docIndex, err := workspace.indexDocument(document)
	if err != nil {
		return false, nil, err
	}
	for i := range indexes {
		prog := &indexes[i].program
		if prog.metadata.Flags&IndexUnique == 0 {
			continue
		}
		route, present, rErr := prog.routeIndexedDocumentOptional(docIndex, len(document), workspace)
		if rErr != nil {
			return false, nil, rErr
		}
		if !present {
			continue
		}
		seenKey := prog.metadata.Name + "\x00" + string(route.EntryKey)
		if seen != nil {
			if _, dup := seen[seenKey]; dup {
				return true, nil, nil
			}
		}
		tmpBound := boundGlobalIndexMutation{
			metadata:       prog.metadata,
			distribution:   prog.indexSpec.Name,
			target:         route.IndexTarget,
			routingVersion: prog.indexManifest.Version(),
			bucketBits:     route.IndexBucketBits,
			scope:          route.IndexScope,
		}
		idxRoute, idxProfile, resolveErr := snapshot.resolveReplicatedSQLGlobalIndex(&tmpBound)
		if resolveErr != nil {
			return false, nil, resolveErr
		}
		existingLoc, found, readErr := readReplicatedSQLDocument(data, ctx, idxRoute, idxProfile, route.EntryKey)
		if readErr != nil {
			return false, nil, readErr
		}
		if found {
			if seen != nil {
				seen[seenKey] = struct{}{}
			}
			return false, &replicatedUniqueIndexConflictHit{
				route:      idxRoute,
				profile:    idxProfile,
				bucketBits: route.IndexBucketBits,
				scope:      route.IndexScope,
				checkMutation: replication.Mutation{
					Kind:                replication.MutationCheckDigestEqual,
					Key:                 bytes.Clone(route.EntryKey),
					ExpectedValueLength: uint64(len(existingLoc)),
					ExpectedValueDigest: replication.Digest(sha256.Sum256(existingLoc)),
				},
			}, nil
		}
	}
	return false, nil, nil
}
