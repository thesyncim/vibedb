package driver

import (
	"context"
	sqldriver "database/sql/driver"

	"github.com/thesyncim/vibedb/query"
)

// stageInsert runs an INSERT and returns its result, or stages the rows of an
// INSERT ... SELECT that neither streams nor has ON CONFLICT.
func (t *tx) stageInsert(ctx context.Context, m *txStatement, args []any, returning *query.Statement, returned *query.Cursor) (sqldriver.Result, error) {
	statement, prepared, state := m.statement, m.prepared, m.state
	tree, meta := statement.Tree().Insert, state.incarnation.meta
	if _, err := conflictArbiter(tree, meta); err != nil {
		return nil, err
	}
	if err := validateConflictAction(statement, m.tableName, meta, args); err != nil {
		return nil, err
	}
	if t.insertSelectStreamable(statement, prepared, state, returning, m.actionMeta) {
		var triggers *dmlTriggers
		if m.actionMeta != nil {
			triggers = &m.triggers
		}
		affected, err := t.streamInsertSelect(
			ctx, statement, args, state, prepared.insertSource,
			triggers, m.actionMeta, returning, returned,
		)
		if err != nil {
			return nil, err
		}
		return result{affected: affected}, nil
	}
	if prepared == nil || prepared.insertSource == nil || tree.HasConflictAction() {
		return t.insertRows(ctx, m, args, returning, returned)
	}
	var err error
	m.staged, err = t.stageInsertSelect(ctx, statement, args, state, prepared.insertSource, m.staged, &m.source, m.actionMeta)
	if err != nil {
		return nil, err
	}
	if m.triggers.afterRows || m.triggers.afterStatement {
		// Nested trigger statements reuse the connection's point
		// documents, which hold the staged rows.
		detachStagedDocuments(m.staged)
	}
	return nil, nil
}
