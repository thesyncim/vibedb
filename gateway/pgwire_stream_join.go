package gateway

import (
	"sync"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// Inner and cross joins distribute over disjoint page pairs. An outer
// join cannot declare an unmatched row until it has checked every page.
func streamJoinEligible(tree *sqlast.SelectStmt, compiled *query.Statement) bool {
	if tree == nil || compiled == nil || tree.With != nil || tree.Set != nil || tree.Extensions != nil ||
		tree.Distinct || tree.LockMode != sqlast.RowLockNone || len(tree.From) != 2 ||
		len(tree.GroupBy) != 0 || tree.Having != nil || len(tree.Windows) != 0 || len(tree.OrderBy) != 0 ||
		tree.Offset != nil || tree.Limit != nil || tree.Correlation != nil || !streamPredicate(tree.Where) {
		return false
	}
	for i := range tree.From {
		t := &tree.From[i]
		if t.Kind != sqlast.RelationTable || t.Query != nil || t.Lateral != nil || t.On != nil && !streamPredicate(t.On.Expr) {
			return false
		}
	}
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if col.Path == nil || col.Agg != sqlast.AggNone || col.Scalar != nil || col.Window != nil {
			return false
		}
	}
	return tree.From[1].Join == sqlast.JoinInner || tree.From[1].Join == sqlast.JoinCross
}

// A block nested loop trades repeated inner scans at the same MVCC cut for
// bounded input storage. Both batches outlive the borrowed result cursor.
type streamJoinState struct {
	inner       *distributedRowStream
	shards      []distributedShardTarget
	left, right *store.ScanBatch
	names       [2]query.NamedSnapshot
	plan        *query.Statement
	ownsPlan    bool
	reusable    bool
	probing     bool
	done        bool
}

var joinBatchPool = sync.Pool{New: func() any { return new(store.ScanBatch) }}

func (j *streamJoinState) close(s *distributedRowStream) {
	if j.ownsPlan {
		// Keep only a small, successfully run plan. A cursor can
		// close early or outlive the prepared statement.
		if j.reusable && len(s.args) == 0 && !s.oversize && !j.inner.oversize && s.stmt.compiled != nil && s.stmt.pageJoin == nil && len(s.stmt.tree.Columns) <= 4 {
			s.stmt.pageJoin = j.plan
		} else {
			j.plan.Release()
		}
	}
	if !s.oversize {
		j.left.Reset()
		joinBatchPool.Put(j.left)
	}
	if !j.inner.oversize {
		j.right.Reset()
		joinBatchPool.Put(j.right)
	}
	if j.inner.scratch != nil {
		j.inner.scratch.Reset()
		scanScratchPool.Put(j.inner.scratch)
		j.inner.scratch = nil
	}
}

func (s *distributedRowStream) openJoin() error {
	j := &streamJoinState{plan: s.stmt.compiled, left: joinBatchPool.Get().(*store.ScanBatch), right: joinBatchPool.Get().(*store.ScanBatch)}
	j.inner = &distributedRowStream{ctx: s.ctx, dtx: s.dtx, stmt: s.stmt, snap: s.snap, scratch: scanScratchPool.Get().(*distributedtxn.ScanScratch), batch: j.right}
	s.join = j
	s.batch = j.left
	from := s.stmt.tree.From
	j.names[0].Name = from[0].Name
	j.names[1].Name = from[1].Name
	if from[0].Name == from[1].Name {
		// Catalog lookup is by physical name. A self-join needs two
		// distinct snapshot bindings while preserving SQL aliases. Only
		// the transient in-memory plan sees this private relation name.
		j.names[1].Name = "\x00inner"
		if s.stmt.pageJoin != nil {
			j.plan, s.stmt.pageJoin = s.stmt.pageJoin, nil
		} else {
			tree := *s.stmt.tree
			tree.From = append([]sqlast.TableRef(nil), from...)
			tree.From[1].Name = j.names[1].Name
			hints, err := postgresQueryParameterTypes(s.stmt.cacheParameterTypes, tree.Params)
			if err != nil {
				return err
			}
			plan, err := query.PrepareParsedStatementWithParameterTypes(j.plan.SQL(), &tree, hints)
			if err != nil {
				return err
			}
			j.plan = plan
		}
		j.ownsPlan = true
		j.inner.prefix = s.prefix
		j.shards = s.shards
	} else {
		if err := j.inner.resetScan(from[1].Name); err != nil {
			return err
		}
		j.shards = j.inner.shards
	}
	return nil
}

func (s *distributedRowStream) nextJoin() (query.Cursor, bool, error) {
	if s.join == nil {
		if err := s.openJoin(); err != nil {
			return query.Cursor{}, false, err
		}
	}
	j := s.join
	for !j.done {
		j.reusable = false
		if !j.probing {
			ok, err := s.readPage()
			if err != nil {
				return query.Cursor{}, false, err
			}
			if !ok {
				j.done = true
				if s.evaluated {
					break
				}
				j.left.Reset()
				j.right.Reset()
			} else {
				j.inner.shards = j.shards
				j.inner.cursor = distributedtxn.ScanCursor{}
				j.probing = true
			}
			j.names[0].Snapshot = j.left.Snapshot()
		}
		if j.probing {
			ok, err := j.inner.readPage()
			if err != nil {
				return query.Cursor{}, false, err
			}
			if !ok {
				j.probing = false
				if s.evaluated {
					continue
				}
				// Empty inner side. Still bind the statement once.
				j.done = true
				j.right.Reset()
			}
		}
		j.names[1].Snapshot = j.right.Snapshot()
		s.evaluated = true
		cur, err := j.plan.RunInto(&s.exec, query.FromNamedSnapshots(j.names[:], j.plan.Table()), s.args)
		if err != nil {
			return query.Cursor{}, false, err
		}
		if err = s.budget.Admit(&s.exec.Result); err != nil {
			return query.Cursor{}, false, err
		}
		j.reusable = true
		return cur, true, nil
	}
	j.reusable = true
	return query.Cursor{}, false, nil
}
