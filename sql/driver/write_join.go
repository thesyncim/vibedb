package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func (c *conn) runJoinFilterLocked(
	ctx context.Context,
	filterTree *sqlast.SelectStmt,
	jf *query.Statement,
	args []any,
	t *table,
) (query.Cursor, error) {
	deps := appendSelectScalarSubqueryDependencies(
		selectExecutablePhysicalDependencies(filterTree), filterTree,
	)
	clear(c.joinCatalog)
	collections := c.joinCatalog[:0]
	hasColumnarDep := false
	for _, dep := range deps {
		tbl := c.db.tables[dep.name]
		if tbl == nil {
			c.releaseJoinCatalog(collections)
			return query.Cursor{}, missingTableDependency(dep.name, dep.pos, false)
		}
		if tbl.isColumnar() {
			hasColumnarDep = true
		}
		collections = append(collections, durable.NamedTable{
			Name: dep.name, Table: tbl.collection,
		})
	}
	if err := durable.SnapshotTablesIntoContext(ctx, &c.joinSnapshot, collections); err != nil {
		c.releaseJoinCatalog(collections)
		return query.Cursor{}, err
	}
	c.releaseJoinCatalog(collections)
	var (
		cursor query.Cursor
		err    error
	)
	if jf.UsesDirectCatalogExecution() && !hasColumnarDep {
		cursor, err = runMutationJoin(jf, &c.exec, query.FromFileDatabase(c.joinSnapshot, jf.Table()), args, t)
	} else {
		var src query.Source
		src, err = c.materializeDurableJoinSource(ctx, &c.joinSnapshot, jf.Table(), deps)
		if err == nil {
			cursor, err = runMutationJoin(jf, &c.exec, src, args, t)
		}
	}
	closeErr := c.joinSnapshot.Close()
	if err != nil || closeErr != nil {
		return query.Cursor{}, errors.Join(err, closeErr)
	}
	return cursor, nil
}

func (c *conn) matchingJoinKeysLocked(
	ctx context.Context,
	filterTree *sqlast.SelectStmt,
	jf *query.Statement,
	args []any,
	t *table,
	limits durable.Options,
) ([]string, error) {
	cursor, err := c.runJoinFilterLocked(ctx, filterTree, jf, args, t)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{})
	var keys []string
	for cursor.Next() {
		key, err := joinedTargetKey(t, &cursor, limits.MaxKeyBytes)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		keys = append(keys, key)
	}
	return keys, nil
}

func (c *conn) updateFromJoinLockedReturning(
	ctx context.Context,
	statement *query.DMLStatement,
	jf *query.Statement,
	args []any,
	t *table,
	assignments []sqlast.UpdateAssignment,
	limits durable.Options,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	var joined joinedReturning
	_, seeds, err := c.materializeUpdateFromJoinLocked(
		ctx, statement, jf, args, t, assignments, limits, false, &joined,
	)
	if err != nil {
		return nil, err
	}

	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		for i, sd := range seeds {
			if _, err := c.pointDocs.Append(joined.document(i, sd.document)); err != nil {
				return nil, err
			}
		}
		retCur, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = retCur
	}
	if t.collection == nil || len(seeds) == 0 {
		return result{affected: int64(len(seeds))}, nil
	}
	if handled, fkErr := c.commitUpdateWithFKAutocommitLocked(ctx, statement.Table(), t, seeds); handled {
		if fkErr != nil {
			return nil, fkErr
		}
		return result{affected: int64(len(seeds))}, nil
	}
	beforeGeneration := t.collection.Generation()
	mutationErr := putSeedsAtomicForTable(t, seeds)
	if collectionMutationPublished(t.collection, beforeGeneration, mutationErr) {
		t.conflicts.recordSeeds(seeds)
		c.db.hnswOnPutSeedsLocked(statement.Table(), t, seeds)
		c.db.sidecarsOnPutSeedsLocked(statement.Table(), t, seeds)
	}
	if mutationErr != nil {
		return nil, mutationErr
	}
	return result{affected: int64(len(seeds))}, nil
}
