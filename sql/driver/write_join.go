package driver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// runJoinFilterLocked runs a mutation's join filter jf. width is the
// statement's JoinKey.
func (c *conn) runJoinFilterLocked(
	ctx context.Context,
	filterTree *sqlast.SelectStmt,
	jf *query.Statement,
	width int,
	args []any,
	t *table,
) (query.Cursor, error) {
	deps := selectExecutablePhysicalDependencies(filterTree)
	clear(c.joinCatalog)
	collections := c.joinCatalog[:0]
	hasColumnarDep := false
	for _, dep := range deps {
		tbl := c.db.tables.get(dep.name)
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
	if snapshot, _ := c.joinSnapshot.Table(jf.Table()); snapshot != nil && width != 0 && !jf.RequiresCatalog() {
		src := query.FromFile(snapshot)
		var bounds primaryRangeBinding
		var bounded, empty bool
		bounds, bounded, empty, err = c.bindPrimaryRangeProgram(
			t.keyRangeProgram(filterTree.Where), args, t.collection.MaxKeyBytes())
		if empty {
			src = query.FromSnapshot(store.Snapshot{})
		} else if bounded {
			c.fileRange.Bind(bounds.lower, bounds.upper, bounds.lowerExclusive)
			src = query.FromFileRange(snapshot, &c.fileRange)
		}
		if err == nil {
			cursor, err = runMutationJoin(jf, &c.exec, src, args, t)
		}
	} else if jf.UsesDirectCatalogExecution() && !hasColumnarDep {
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
	width int,
	args []any,
	t *table,
	limits durable.Options,
) ([]string, error) {
	cursor, err := c.runJoinFilterLocked(ctx, filterTree, jf, width, args, t)
	if err != nil {
		return nil, err
	}
	var seen bytemap.Set
	var keys []string
	for cursor.Next() {
		key, err := t.joinedTargetKey(&cursor, width, limits.MaxKeyBytes)
		if err != nil {
			return nil, err
		}
		if !seen.AddString(key) {
			continue
		}
		keys = append(keys, key)
	}
	return keys, nil
}
