package driver

import (
	"context"
	sqldriver "database/sql/driver"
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
	return nil, false, nil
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

func txTableDocumentKey(state *txTable, document []byte, maxKeyBytes int) (string, error) {
	if state.incarnation != nil {
		return tableDocumentKey(state.incarnation, document, maxKeyBytes)
	}
	return documentKey(document, state.primaryKey, state.primary, maxKeyBytes)
}
