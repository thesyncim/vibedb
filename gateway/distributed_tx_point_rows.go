package gateway

import (
	"context"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// BackendRows is single-owner and closes exactly once, so a reusable
// callback can safely return its whole detached point result. The public
// QueryPrepared callback remains separately guarded against stale releases.
type wirePointRows struct {
	exec     query.Exec
	raw      query.ValidatedRawSource
	key, doc []byte
	close    func() error
}

var wirePointPool memlife.Pool[wirePointRows]

// Empty segments are immutable throughout query execution.
var emptyPointInput store.Segment

func (r *wirePointRows) release() error {
	r.raw.Bind(nil)
	r.exec.ResetReadForReuse(64 << 10)
	if cap(r.key)+cap(r.doc) <= 64<<10 {
		wirePointPool.Put(r)
	}
	return nil
}

// tryPointRows takes the single-key branch before materializing a table
// list. The compiled query still evaluates residual predicates, limits,
// aggregation and projections, including on an empty input.
func (s *DistributedTxSession) tryPointRows(ctx context.Context, compiled *query.Statement, tree *sqlast.SelectStmt, args []any, opts query.ExecOptions, rows *pgwire.BackendRows) (bool, error) {
	if s == nil || s.txn == nil || tree == nil || tree.LockMode != sqlast.RowLockNone || tree.Where == nil ||
		tree.With != nil || tree.Set != nil || len(tree.From) != 1 || tree.From[0].Kind != sqlast.RelationTable || tree.From[0].On != nil ||
		compiled.RequiresCatalog() || compiled.NumJoins() != 0 || dmlExprHasSubquery(tree.Where) || selectUsesFullText(tree) {
		return false, nil
	}
	snap := s.executor.catalog.Current()
	if snap == nil {
		return true, ErrNoCatalog
	}
	table := tree.From[0].Name
	pointers, _ := snap.distributedInsertMeta(table)
	if len(pointers) != 1 || strings.Contains(pointers[0], "~") || !snap.tableShardedByPrimaryKey(table, pointers) {
		return false, nil
	}
	scalar, _, ok := extractExactPKFromExpr(tree.Where, strings.TrimPrefix(pointers[0], "/"), args)
	if !ok {
		return false, nil
	}
	group, _, err := snap.routeTableScalar(table, scalar)
	if err != nil {
		return true, err
	}
	r := wirePointPool.Get()
	if r.close == nil {
		r.close = r.release
	}
	r.key = append(r.key[:0], table...)
	r.key = append(r.key, 0, 0)
	var tuple [1]distribution.Scalar
	tuple[0] = scalar
	key, ok := appendReplicatedSQLTupleKey(r.key, tuple[:])
	if !ok {
		_ = r.release()
		return false, nil
	}
	r.key = key
	doc, found, err := s.txn.ReadInto(ctx, group, r.key, r.doc)
	if err != nil {
		_ = r.release()
		return true, wrapDistributedTxError(err)
	}
	r.exec.Options = opts
	var src query.Source
	if found {
		r.doc = doc
		r.raw.Bind(doc)
		src = query.FromValidatedRaw(&r.raw)
	} else {
		src = query.FromSegment(&emptyPointInput)
	}
	cur, err := compiled.RunInto(&r.exec, src, args)
	if err == nil {
		err = rows.SetMaterialized(cur, r.close)
	}
	if err != nil {
		_ = r.release()
	}
	return true, err
}
