package driver

import (
	"context"

	"github.com/thesyncim/vibedb/query"
)

// stageDelete stages the removal of every row a DELETE selects.
func (t *tx) stageDelete(ctx context.Context, m *txStatement, args []any, returning *query.Statement) error {
	statement, state, limits := m.statement, m.state, m.limits
	tableName, actionMeta, event := m.tableName, m.actionMeta, m.event
	after := m.triggers.afterRows
	afterStatement := m.triggers.afterStatement
	if err := t.conn.routeDelete(statement, args); err != nil {
		return err
	}
	keys, err := t.conn.matchingKeysTransaction(
		ctx, t, statement, args, state, 0)
	if err != nil {
		return err
	}
	if err := t.consumePrimaryMutationGuard(tableName, keys); err != nil {
		return err
	}
	for _, key := range keys {
		if actionMeta != nil {
			old, err := t.conn.triggerOld(state, key)
			if err != nil {
				return err
			}
			if _, err := rewriteTriggerImagesInto(nil, actionMeta, nil, old, event, limits.MaxDocumentBytes); err != nil {
				return err
			}
			if after || (afterStatement && returning != nil) {
				if err := m.prior.add(old, limits.MaxBatchBytes); err != nil {
					return err
				}
			}
		}
		m.staged = append(m.staged, stagedTxMutation{key: key, remove: true})
	}
	return nil
}
