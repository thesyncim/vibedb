package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

// tryExecExtendedMutationNoReturningContext intercepts transactional
// UPDATE ... FROM, DELETE ... USING, and secondary-UNIQUE INSERT ... ON CONFLICT
// (unique_col[, ...]) mutations before the core single-table / PK-only tx path.
func (t *tx) tryExecExtendedMutationNoReturningContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
) (bool, sqldriver.Result, error) {
	if t == nil || prepared == nil || prepared.mutation == nil {
		return false, nil, nil
	}
	res, handled, err := t.tryExecExtendedMutationCore(ctx, prepared, args, nil, nil)
	return handled, res, err
}

// tryExecExtendedMutationReturningContext intercepts transactional
// UPDATE ... FROM ... RETURNING, DELETE ... USING ... RETURNING, and
// secondary-UNIQUE INSERT ... ON CONFLICT ... RETURNING mutations.
func (t *tx) tryExecExtendedMutationReturningContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
) (bool, query.Cursor, error) {
	if t == nil || prepared == nil || prepared.mutation == nil {
		return false, query.Cursor{}, nil
	}
	var cursor query.Cursor
	_, handled, err := t.tryExecExtendedMutationCore(ctx, prepared, args, prepared.query, &cursor)
	return handled, cursor, err
}

func (t *tx) tryExecExtendedMutationCore(
	ctx context.Context,
	prepared *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, bool, error) {
	statement := prepared.mutation
	if statement.JoinFilter() != nil &&
		(statement.Kind() == query.DMLUpdate || statement.Kind() == query.DMLDelete) {
		res, err := t.execMutationCore(ctx, statement, args, returning, returned, prepared)
		return res, true, err
	}
	if statement.Kind() == query.DMLInsert {
		tree := statement.Tree().Insert
		if tree != nil && tree.HasConflictAction() && t.uniqueIndexArbitrates(statement.SQL(), tree) {
			res, err := t.execTxInsertUniqueConflictContext(ctx, prepared, args, returning, returned)
			return res, true, err
		}
	}
	return nil, false, nil
}

// prepareTxExtendedMutation begins an extended mutation. Temporary tables
// the statement reads are outside the transaction view.
func (t *tx) prepareTxExtendedMutation(
	ctx context.Context,
	prepared *stmt,
) (string, *txTable, error) {
	statement := prepared.mutation
	ctx = withCooperativeCancellation(ctx, t.conn.exec.Options.Cancel)
	if err := contextCheckpoint(ctx); err != nil {
		return "", nil, err
	}
	if t.done {
		return "", nil, errors.New("vibedb: transaction is finished")
	}
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return "", nil, err
	}
	if t.refusesWrites() {
		return "", nil, ErrReadOnlyTransaction
	}
	if err := prepared.validateTransactionViewDependencies(); err != nil {
		return "", nil, err
	}
	if err := t.validateViewTableTarget(statement.Tree()); err != nil {
		return "", nil, err
	}
	dependencies := t.conn.durableDependencies(prepared.dependencies)
	if err := t.beginMutationStatementOver(ctx, statement, prepared, dependencies); err != nil {
		return "", nil, err
	}
	tableName := statement.Table()
	state, ok := t.tables[tableName]
	if !ok {
		return "", nil, fmt.Errorf(
			"%w: %q was not present when the transaction began",
			ErrTableNotFound, tableName,
		)
	}
	if !t.shadowTableExists(tableName) {
		return "", nil, fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	return tableName, state, nil
}

// beginTxExtendedTriggers fires the BEFORE statement triggers of an extended
// mutation. The outermost statement opens the undo boundary that covers every
// action of its trigger tree; finish closes it.
func (t *tx) beginTxExtendedTriggers(ctx context.Context, triggers *dmlTriggers) (finish func(error) error, err error) {
	finish = func(err error) error { return err }
	if !triggers.beforeStatement {
		return finish, nil
	}
	if t.conn.triggerDepth == 0 {
		if err := t.savepoint(triggerMark); err != nil {
			return finish, err
		}
		finish = func(err error) error { return finishTriggerMark(t, err) }
	}
	return finish, triggers.fireBefore(ctx)
}

// joinedRows runs a mutation's join filter over the rows it may read. The
// cursor's first cell is the target row; the assignments follow.
type joinedRows func() (query.Cursor, error)

// admitStagedMutations checks that one statement's staged rows keep the
// table's transaction write set within its document and byte limits.
func (t *tx) admitStagedMutations(tableName string, state *txTable, staged []stagedTxMutation) error {
	limits := state.limits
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
		return fmt.Errorf(
			"%w: statement would bring table %q to %d distinct keys, limit %d: %w",
			ErrTransactionTooLarge, tableName, distinct, limit, durable.ErrBatchTooLarge,
		)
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
			return fmt.Errorf(
				"%w: statement would stage %d key/document bytes for table %q, limit %d: %w",
				ErrTransactionTooLarge, stagedBytes, tableName,
				limits.MaxBatchBytes, durable.ErrBatchTooLarge,
			)
		}
	}
	return nil
}

func triggersIf(actions bool, triggers *dmlTriggers) *dmlTriggers {
	if !actions {
		return nil
	}
	return triggers
}

func txTableDocumentKey(state *txTable, document []byte, maxKeyBytes int) (string, error) {
	if state.incarnation != nil {
		return tableDocumentKey(state.incarnation, document, maxKeyBytes)
	}
	return documentKey(document, state.primaryKey, state.primary, maxKeyBytes)
}

// commitTxExtendedStagedTail publishes an extended mutation's resolved rows.
// With AFTER triggers the rows are published first and the triggers fire
// before RETURNING is built, because trigger statements reuse the
// connection's executor and point documents.
func (t *tx) commitTxExtendedStagedTail(
	ctx context.Context,
	prepared *stmt,
	tableName string,
	state *txTable,
	staged []stagedTxMutation,
	returning *query.Statement,
	returned *query.Cursor,
	joined *joinedReturning,
	triggers *dmlTriggers,
	images *txTriggerImages,
) (_ sqldriver.Result, resultErr error) {
	statement := prepared.mutation
	if err := t.admitStagedMutations(tableName, state, staged); err != nil {
		return nil, err
	}
	if err := t.resolveStagedMutationsContext(ctx, state, staged); err != nil {
		return nil, err
	}
	if err := checkTransactionUnique(ctx, state, staged); err != nil {
		return nil, err
	}
	fired := triggers != nil && (triggers.afterRows && len(staged) > 0 || triggers.afterStatement)
	if fired {
		if !triggers.beforeStatement && t.conn.triggerDepth == 0 {
			if err := t.savepoint(triggerMark); err != nil {
				return nil, err
			}
			defer func() { resultErr = finishTriggerMark(t, resultErr) }()
		}
		if err := t.publishTxExtendedStaged(ctx, prepared, tableName, state, staged); err != nil {
			return nil, err
		}
		if triggers.afterRows {
			for i := range staged {
				row := &staged[i]
				if err := triggers.fireRow(ctx, row.document, images.get(i), images.event(i, triggers.Event(0))); err != nil {
					return nil, err
				}
			}
		}
		if err := triggers.fireAfter(ctx); err != nil {
			return nil, err
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		t.conn.pointDocs.Reset()
		for i := range staged {
			var document []byte
			if statement.Kind() == query.DMLDelete && fired {
				document = images.get(i)
			} else if statement.Kind() == query.DMLDelete {
				raw, found, err := state.appendRaw(t.conn.pointRaw[:0], staged[i].key)
				if err != nil {
					return nil, err
				}
				if !found {
					continue
				}
				document = raw
			} else {
				document = joined.document(i, staged[i].document)
			}
			if _, err := t.conn.pointDocs.Append(document); err != nil {
				return nil, err
			}
		}
		cursor, err := returning.RunInto(
			&t.conn.exec, query.FromSegment(&t.conn.pointDocs), nil,
		)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if !fired {
		if err := t.publishTxExtendedStaged(ctx, prepared, tableName, state, staged); err != nil {
			return nil, err
		}
	}
	return result{affected: int64(len(staged))}, nil
}

func (t *tx) publishTxExtendedStaged(ctx context.Context, owner *stmt, tableName string, state *txTable, staged []stagedTxMutation) error {
	if handled, err := t.commitTxStagedWithFK(ctx, tableName, state, staged, nil, owner); err != nil || handled {
		return err
	}
	return t.applyResolvedMutations(state, staged)
}
