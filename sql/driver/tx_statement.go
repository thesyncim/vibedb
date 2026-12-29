package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

func (t *tx) markSerializableRead(name string) {
	if t.isolation != IsolationSerializable || t.readOnly {
		return
	}
	if state := t.tables.get(name); state != nil {
		t.promoteSerializableRead(state)
	}
}

// trackSerializablePointReads retains exact primary-key dependencies until the
// transaction-wide key or owned-byte bound is reached. Promotion is monotonic:
// a coarse dependency supersedes and releases the table's exact set, and a
// later savepoint rollback can never narrow it again.
func (t *tx) trackSerializablePointReads(state *txTable, keys []string) {
	if t.isolation != IsolationSerializable || t.readOnly || state == nil ||
		state.serialReadCoarse {
		return
	}
	for _, key := range keys {
		if state.serialReadSet != nil && state.serialReadSet.Has(byteview.Bytes(key)) {
			continue
		}
		if t.serialReadKeys >= txSerializableReadKeys ||
			len(key) > txSerializableReadBytes-t.serialReadBytes {
			t.promoteSerializableRead(state)
			return
		}
		owned, ok := t.ownSerializableReadKey(state, key)
		if !ok {
			t.promoteSerializableRead(state)
			return
		}
		if state.serialReadSet == nil {
			state.serialReadSet = bytemap.NewSet(16)
		}
		state.serialReadSet.Add(byteview.Bytes(owned))
		state.serialReadOrder = append(state.serialReadOrder, owned)
		state.serialReadBytes += len(owned)
		t.serialReadKeys++
		t.serialReadBytes += len(owned)
	}
}

func (t *tx) trackSerializablePointRead(state *txTable, key string) {
	keys := [...]string{key}
	t.trackSerializablePointReads(state, keys[:])
}

func (t *tx) ownSerializableReadKey(
	state *txTable,
	key string,
) (string, bool) {
	if len(key) == 0 {
		return "", true
	}
	if cap(state.serialReadArena)-len(state.serialReadArena) < len(key) {
		remaining := txSerializableReadBytes - t.serialReadRetained
		if remaining < len(key) {
			return "", false
		}
		if cap(state.serialReadArena) != 0 {
			state.serialReadChunks = append(
				state.serialReadChunks, state.serialReadArena,
			)
		}
		next := cap(state.serialReadArena) * 2
		if next < 64 {
			next = 64
		}
		if next < len(key) {
			next = len(key)
		}
		if next > remaining {
			next = remaining
		}
		state.serialReadArena = make([]byte, 0, next)
		state.serialReadRetained += next
		t.serialReadRetained += next
	}
	start := len(state.serialReadArena)
	state.serialReadArena = append(state.serialReadArena, key...)
	return byteview.String(
		state.serialReadArena[start:len(state.serialReadArena):len(state.serialReadArena)],
	), true
}

func (t *tx) promoteSerializableRead(state *txTable) {
	if state == nil || state.serialReadCoarse {
		return
	}
	state.serialReadCoarse = true
	if t.serialReadKeys >= len(state.serialReadOrder) {
		t.serialReadKeys -= len(state.serialReadOrder)
	} else {
		t.serialReadKeys = 0
	}
	if t.serialReadBytes >= state.serialReadBytes {
		t.serialReadBytes -= state.serialReadBytes
	} else {
		t.serialReadBytes = 0
	}
	if t.serialReadRetained >= state.serialReadRetained {
		t.serialReadRetained -= state.serialReadRetained
	} else {
		t.serialReadRetained = 0
	}
	state.serialReadSet = nil
	state.serialReadOrder = nil
	state.serialReadBytes = 0
	state.serialReadArena = nil
	state.serialReadChunks = nil
	state.serialReadRetained = 0
}

func (t *tx) serializablePointQuery(statement *stmt) (*txTable, bool) {
	if t.isolation != IsolationSerializable || statement == nil ||
		statement.query == nil || !statement.serialPointSafe {
		return nil, false
	}
	state := t.tables.get(statement.query.Table())
	return state, state != nil && statement.pointCandidate &&
		statement.pointPath == state.rowKeyPath()
}

// serializableDirectRelationSelect proves that one SELECT has exactly one
// physical root and no nested execution that could read another row (including
// another reference to the same table, whose dependency name is deduplicated).
// It is intentionally narrower than the executor's single-source fast path.
func serializableDirectRelationSelect(
	statement *sqlast.SelectStmt,
	collection string,
) bool {
	if statement == nil || statement.With != nil || statement.Set != nil ||
		len(statement.From) != 1 {
		return false
	}
	relation := &statement.From[0]
	if relation.Kind != sqlast.RelationTable ||
		relation.Name != collection || relation.Query != nil ||
		relation.Lateral != nil || relation.On != nil {
		return false
	}
	if serializableExprHasSubquery(statement.Where) ||
		serializableExprHasSubquery(statement.Having) {
		return false
	}
	for i := range statement.Columns {
		if serializableScalarHasSubquery(statement.Columns[i].Scalar) {
			return false
		}
	}
	for i := range statement.OrderBy {
		if serializableScalarHasSubquery(statement.OrderBy[i].Scalar) {
			return false
		}
	}
	return true
}

func serializableExprHasSubquery(expression *sqlast.Expr) bool {
	if expression == nil {
		return false
	}
	if expression.Subquery != nil ||
		serializableScalarHasSubquery(expression.ScalarLeft) ||
		serializableScalarHasSubquery(expression.ScalarRight) {
		return true
	}
	for _, child := range expression.Kids {
		if serializableExprHasSubquery(child) {
			return true
		}
	}
	return false
}

func serializableScalarHasSubquery(expression *sqlast.ScalarExpr) bool {
	if expression == nil {
		return false
	}
	if serializableScalarHasSubquery(expression.Left) ||
		serializableScalarHasSubquery(expression.Right) ||
		serializableScalarHasSubquery(expression.Else) {
		return true
	}
	for i := range expression.Whens {
		when := &expression.Whens[i]
		if serializableExprHasSubquery(when.Predicate) ||
			serializableScalarHasSubquery(when.Match) ||
			serializableScalarHasSubquery(when.Result) {
			return true
		}
	}
	return false
}

func (t *tx) execMutation(statement *query.DMLStatement, args []any) (sqldriver.Result, error) {
	return t.execMutationContext(backgroundContext, statement, args)
}

func (t *tx) execMutationContext(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
) (sqldriver.Result, error) {
	return t.execMutationCore(ctx, statement, args, nil, nil, nil)
}

func (t *tx) execPreparedMutationContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
) (sqldriver.Result, error) {
	if prepared == nil {
		return nil, errors.New("vibedb: internal prepared transaction mutation is nil")
	}
	return t.execMutationCore(
		ctx, prepared.mutation, args, nil, nil, prepared,
	)
}

func (t *tx) execPreparedMutationReturningContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
) (query.Cursor, error) {
	if prepared == nil {
		return query.Cursor{}, errors.New(
			"vibedb: internal prepared transaction mutation is nil",
		)
	}
	var cursor query.Cursor
	_, err := t.execMutationCore(
		ctx, prepared.mutation, args, prepared.query, &cursor, prepared,
	)
	return cursor, err
}

// txStatement is one key-selected mutation on its way to the write set.
type txStatement struct {
	statement *query.DMLStatement
	prepared  *stmt
	tableName string
	state     *txTable
	limits    durable.Options
	event     sqlast.TriggerEvent
	// actionMeta is set when the table's triggers fire for this statement.
	actionMeta *tableMeta
	triggers   dmlTriggers
	work       *txDMLWork
	staged     []stagedTxMutation
	// prior holds what AFTER triggers need beyond the BEFORE pass. It keeps
	// stagedTxMutation small for tables without triggers.
	prior  txTriggerImages
	source insertSelectStageAccount
	// snapRev is the table's conflict revision observed immediately before
	// capturing a Read Committed statement snapshot, so concurrent commits
	// between snapshot capture and row-lock acquisition are detected for EPQ.
	snapRev uint64
}

func (t *tx) execMutationCore(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
	prepared *stmt,
) (sqldriver.Result, error) {
	return t.execMutationOver(ctx, statement, args, returning, returned, prepared, nil)
}

// execMutationOver is execMutationCore for a join-selected UPDATE or DELETE
// whose join reads relations outside the transaction view, such as temporary
// tables. joined runs that join; nil reads the transaction view.
func (t *tx) execMutationOver(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
	prepared *stmt,
	joined joinedRows,
) (res sqldriver.Result, resultErr error) {
	// Nested trigger writes already borrow the outer cancellation context.
	if flag := t.conn.exec.Options.Cancel; flag != nil && ctx != &t.mutationCtx {
		if t.mutationCtx.Context == nil {
			t.mutationCtx = cooperativeContext{ctx, flag}
			defer func() { t.mutationCtx = cooperativeContext{} }()
			ctx = &t.mutationCtx
		} else {
			ctx = withCooperativeCancellation(ctx, flag)
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if t.done {
		return nil, errors.New("vibedb: transaction is finished")
	}
	// Replicated mode takes precedence over read-only and DDL classification so
	// every direct DML/DDL/RETURNING attempt has one typed refusal.
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if t.refusesWrites() {
		return nil, ErrReadOnlyTransaction
	}
	if prepared != nil {
		if err := prepared.validateTransactionViewDependencies(); err != nil {
			return nil, err
		}
	}
	switch statement.Kind() {
	case query.DDLCreateTable, query.DDLCreateIndex, query.DDLAlterTable, query.DDLDropTable,
		query.DDLTruncate, query.DDLDropIndex:
		return t.execDDLStatement(ctx, statement)
	}
	// Object-kind and prepared view-rebind errors are more specific than a
	// missing physical table in a lazily captured Read Committed cut. Run this
	// immutable catalog preflight first; it also rechecks the live catalog, so a
	// mutation can never proceed using a stale table-as-view interpretation.
	if err := t.validateViewTableTarget(statement.Tree()); err != nil {
		return nil, err
	}
	var snapRev uint64
	if t.isolation == IsolationReadCommitted && t.distributedTarget == nil && t.conn.db != nil &&
		(statement.Kind() == query.DMLUpdate || statement.Kind() == query.DMLDelete) {
		snapRev = t.conn.db.observeTableConflict(statement.Table())
	}
	if err := t.beginMutationStatement(ctx, statement, prepared); err != nil {
		return nil, err
	}
	tableName := statement.Table()
	state, ok := t.tables.find(tableName)
	if !ok {
		return nil, fmt.Errorf(
			"%w: %q was not present when the transaction began",
			ErrTableNotFound, tableName)
	}
	if !t.shadowTableExists(tableName) {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	limits := state.limits
	var actionMeta *tableMeta
	event := sqlast.TriggerInsert
	switch statement.Kind() {
	case query.DMLUpdate:
		event = sqlast.TriggerUpdate
	case query.DMLDelete:
		event = sqlast.TriggerDelete
	}
	var triggers dmlTriggers
	if state.incarnation != nil && state.incarnation.meta.hasTriggerActions() && (event != sqlast.TriggerDelete || state.incarnation.meta.hasDeleteTriggers()) {
		if prepared == nil {
			// Trigger actions run as statements prepared on the owner.
			return nil, errTriggerShape
		}
		actionMeta = state.incarnation.meta
		upsert := event == sqlast.TriggerInsert && statement.Tree().Insert.OnConflictUpdate != nil
		triggers = prepared.dmlTriggers(actionMeta, event, upsert)
	}

	// A BEFORE statement program may have already written to other tables
	// when row selection, constraint checking or a later action fails. The
	// outermost statement owns the undo boundary for its whole trigger tree.
	beforeStatement, afterStatement, after := triggers.beforeStatement, triggers.afterStatement, triggers.afterRows
	if beforeStatement || triggers.beforeDynamic {
		if t.conn.triggerDepth == 0 {
			if err := t.savepoint(triggerMark); err != nil {
				return nil, err
			}
			defer func() { resultErr = finishTriggerMark(t, resultErr) }()
		}
		if err := triggers.fireBefore(ctx); err != nil {
			return nil, err
		}
	}
	// Park this table's scratch during nested trigger execution. A
	// recursive write to the same table must get a separate backing slice.
	work := state.work
	state.work = nil
	if work == nil {
		work = new(txDMLWork)
	}
	m := txStatement{
		statement: statement, prepared: prepared, tableName: tableName, state: state, limits: limits,
		event: event, actionMeta: actionMeta, triggers: triggers, work: work, staged: work.staged[:0],
		snapRev: snapRev,
	}
	defer func() {
		clear(m.staged)
		work.staged = m.staged[:0]
		work.recycle()
		state.work = work
	}()
	switch statement.Kind() {
	case query.DMLInsert:
		if done, err := t.stageInsert(ctx, &m, args, returning, returned); err != nil || done != nil {
			return done, err
		}
	case query.DMLUpdate, query.DMLDelete:
		return t.changeRows(ctx, &m, args, returning, returned, joined)
	default:
		return nil, fmt.Errorf("vibedb: unsupported transaction statement %s", statement.Kind())
	}

	staged := m.staged
	limit := limits.MaxBatchDocuments
	distinct := state.highWaterKeys
	if distinct < state.writes.count() {
		distinct = state.writes.count()
	}
	for _, mutation := range staged {
		if _, present := state.writes.get(mutation.key); !present {
			distinct++
		}
	}
	if distinct > limit {
		return nil, fmt.Errorf(
			"%w: statement would bring table %q to %d distinct keys, limit %d: %w",
			ErrTransactionTooLarge, tableName, distinct, limit, durable.ErrBatchTooLarge)
	}
	stagedBytes := state.highWaterBytes
	if stagedBytes < state.stagedBytes {
		stagedBytes = state.stagedBytes
	}
	probeBytes := state.stagedBytes
	for _, mutation := range staged {
		if previous, ok := state.writes.get(mutation.key); ok {
			probeBytes -= len(mutation.key) + len(previous.document())
		}
		probeBytes += len(mutation.key) + len(mutation.document)
		if probeBytes > stagedBytes {
			stagedBytes = probeBytes
		}
		if stagedBytes > limits.MaxBatchBytes {
			return nil, fmt.Errorf(
				"%w: statement would stage %d key/document bytes for table %q, limit %d: %w",
				ErrTransactionTooLarge, stagedBytes, tableName,
				limits.MaxBatchBytes, durable.ErrBatchTooLarge,
			)
		}
	}
	if err := t.resolveStagedMutationsContext(ctx, state, staged); err != nil {
		return nil, err
	}
	if err := state.checkUnique(ctx, staged); err != nil {
		return nil, err
	}
	if err := t.conn.db.validateTxExcludeLocked(tableName, state, staged); err != nil {
		return nil, err
	}
	after = after && len(staged) > 0
	applyBeforeReturning := after || afterStatement
	if applyBeforeReturning && !beforeStatement && t.conn.triggerDepth == 0 {
		if err := t.savepoint(triggerMark); err != nil {
			return nil, err
		}
		defer func() { resultErr = finishTriggerMark(t, resultErr) }()
	}
	if applyBeforeReturning {
		if handled, err := t.commitTxStagedWithFK(ctx, tableName, state, staged, nil, prepared); err != nil {
			return nil, err
		} else if !handled {
			if err := t.applyResolvedMutations(state, staged); err != nil {
				return nil, err
			}
		}

		if after {
			for i, row := range staged {
				if err := triggers.fireRow(ctx, row.document, m.prior.get(i), event); err != nil {
					return nil, err
				}
			}
		}
		// AFTER STATEMENT follows all AFTER ROW actions and runs once even
		// when the predicate selected no rows.
		if err := triggers.fireAfter(ctx); err != nil {
			return nil, err
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New(
				"vibedb: internal RETURNING cursor is nil",
			)
		}
		insertSource := statement.Kind() == query.DMLInsert &&
			prepared != nil && prepared.insertSource != nil
		// Trigger statements have reused the point documents that held
		// the INSERT ... SELECT rows; rebuild them from the detached rows.
		rebuild := !insertSource || applyBeforeReturning
		if rebuild {
			t.conn.pointDocs.Reset()
		}
		for i := range staged {
			if !rebuild {
				break
			}
			if _, err := t.conn.pointDocs.Append(staged[i].document); err != nil {
				return nil, err
			}
		}
		var cursor query.Cursor
		var err error
		if insertSource {
			if !m.source.active {
				return nil, errors.New(
					"vibedb: internal transaction INSERT SELECT account is inactive",
				)
			}
			cursor, err = runInsertSelectReturning(
				returning, &t.conn.exec,
				query.FromSegment(&t.conn.pointDocs),
				&m.source.budget,
				m.source.sourceRootBytes,
			)
		} else {
			cursor, err = returning.RunInto(
				&t.conn.exec, query.FromSegment(&t.conn.pointDocs), nil,
			)
		}
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if !applyBeforeReturning {
		if handled, err := t.commitTxStagedWithFK(ctx, tableName, state, staged, nil, prepared); err != nil {
			return nil, err
		} else if !handled {
			if err := t.applyResolvedMutations(state, staged); err != nil {
				return nil, err
			}
		}
	}
	return result{affected: int64(len(staged))}, nil
}

func (t *tx) consumePrimaryMutationGuard(relation string, selected []string) error {
	guard := t.primaryMutationGuard
	if guard == nil {
		return nil
	}
	t.primaryMutationGuard = nil
	if guard.relation != relation || len(guard.keys) != len(selected) {
		return ErrDistributedTransactionConflict
	}
	ordered := slices.Clone(selected)
	slices.Sort(ordered)
	for i := range ordered {
		if ordered[i] != guard.keys[i] {
			return ErrDistributedTransactionConflict
		}
	}
	return nil
}
