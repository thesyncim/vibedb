package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"

	"github.com/thesyncim/vibedb/query"
)

func (c *conn) deleteLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
) (sqldriver.Result, error) {
	return c.deleteLockedReturning(ctx, statement, args, t, nil, nil)
}

func (c *conn) deleteLockedReturning(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	limits, err := tableMutationLimits(t)
	if err != nil {
		return nil, err
	}
	if err := c.routeDelete(statement, args); err != nil {
		return nil, err
	}
	var keys []string
	if jf := statement.JoinFilter(); jf != nil {
		keys, err = c.matchingJoinKeysLocked(ctx, statement.Tree().Delete.Filter, jf, args, t, limits)
	} else {
		keys, err = c.matchingKeysLocked(ctx, statement, args, t, limits, 0)
	}
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		if err := c.loadReturningDocuments(t, keys); err != nil {
			return nil, err
		}
		cursor, err := returning.RunInto(
			&c.exec, query.FromSegment(&c.pointDocs), nil,
		)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if t.collection == nil {
		return affectedResult(0), nil
	}
	if handled, fkAffected, fkErr := c.commitDeleteWithFKAutocommitLocked(ctx, statement.Table(), t, keys); handled {
		if fkErr != nil {
			return nil, fkErr
		}
		return affectedResult(fkAffected), nil
	}
	beforeGeneration := t.collection.Generation()
	affected, mutationErr := deleteKeysAtomicForTable(t, keys)
	if collectionMutationPublished(
		t.collection, beforeGeneration, mutationErr,
	) {
		t.conflicts.recordKeys(keys)
		c.db.hnswOnDeleteKeysLocked(statement.Table(), t, keys)
		c.db.sidecarsOnDeleteKeysLocked(statement.Table(), t, keys)
	}
	if mutationErr != nil {
		return nil, mutationErr
	}
	return affectedResult(int64(affected)), nil
}
