package driver

import (
	"context"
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
	deps := selectExecutablePhysicalDependencies(filterTree)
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
