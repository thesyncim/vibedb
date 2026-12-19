package gateway

import (
	"sync"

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
	switch tree.From[1].Join {
	case sqlast.JoinInner, sqlast.JoinCross, sqlast.JoinLeft, sqlast.JoinRight, sqlast.JoinFull:
		return true
	}
	return false
}

// Both batches outlive the borrowed result cursor.
type streamJoinState struct {
	outerStarted bool
	direct       bool // the first fixed page contains the whole preserved input
	innerScan    distributedRowStream
	outer        query.OuterPage
	replay       joinReplay
	inner        *distributedRowStream
	left, right  *store.ScanBatch
	names        [2]query.NamedSnapshot
	plan         *query.Statement
	ownsPlan     bool
	reusable     bool
	probing      bool
	done         bool
}

var joinStatePool = sync.Pool{New: func() any { return new(streamJoinState) }}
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
	j.replay.close()
	// Do not retain the transaction, plan, shard names or borrowed snapshots.
	// Self-joins share the outer prefix, which must stay with its owner.
	token := j.inner.cursor
	token.Reset()
	targets, prefix := j.inner.targets, j.inner.prefix
	if cap(targets) > 256 {
		targets = nil
	}
	clear(targets)
	if targets == nil || cap(prefix) > 1024 {
		prefix = nil
	}
	*j = streamJoinState{}
	j.innerScan.cursor = token
	j.innerScan.targets = targets[:0]
	j.innerScan.prefix = prefix[:0]
	joinStatePool.Put(j)
}

func (s *distributedRowStream) openJoin() error {
	j := joinStatePool.Get().(*streamJoinState)
	j.plan = s.stmt.compiled
	j.left, j.right = joinBatchPool.Get().(*store.ScanBatch), joinBatchPool.Get().(*store.ScanBatch)
	j.inner = &j.innerScan
	j.inner.ctx, j.inner.dtx, j.inner.stmt, j.inner.snap = s.ctx, s.dtx, s.stmt, s.snap
	// Both batches own their documents. Only one scan advances at a time.
	j.inner.scratch = s.scratch
	j.inner.batch = j.right
	s.join = j
	s.batch = j.left
	from := s.stmt.tree.From
	j.names[0].Name = from[0].Name
	j.names[1].Name = from[1].Name
	self := from[0].Name == from[1].Name
	outer := from[1].Join == sqlast.JoinLeft || from[1].Join == sqlast.JoinRight || from[1].Join == sqlast.JoinFull
	if self {
		// Catalog lookup is by physical name. A self-join needs two
		// distinct snapshot bindings while preserving SQL aliases.
		j.names[1].Name = "\x00inner"
	}
	if self || outer {
		if s.stmt.pageJoin != nil {
			j.plan, s.stmt.pageJoin = s.stmt.pageJoin, nil
		} else {
			tree := *s.stmt.tree
			tree.From = append([]sqlast.TableRef(nil), from...)
			tree.From[1].Name = j.names[1].Name
			if outer {
				// Let the page coordinator decide when an unmatched
				// row is definitive across the entire opposite input.
				tree.From[1].Join = sqlast.JoinFull
			}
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
	}
	if self {
		j.inner.targets = nil
		j.inner.prefix = s.prefix
		j.inner.shards = s.shards
	} else {
		if err := j.inner.resetScan(from[1].Name); err != nil {
			return err
		}
	}
	return nil
}

// A single fixed page never needs to rewind the probe input. Avoid
// creating a replay log (and possibly a spill file) in that case.
func (j *streamJoinState) probePage(probe *distributedRowStream) (bool, error) {
	if j.direct {
		return probe.readPage()
	}
	return j.replay.read(probe, readPageRows)
}

func (s *distributedRowStream) nextJoin() (query.Cursor, bool, error) {
	if s.hashJoin != nil {
		return s.nextHashJoin()
	}
	if s.join == nil {
		if left, right, ok := streamHashJoinKeys(s.stmt.tree); ok {
			if err := s.openHashJoin(left, right); err != nil {
				return query.Cursor{}, false, err
			}
			return s.nextHashJoin()
		}
		if err := s.openJoin(); err != nil {
			return query.Cursor{}, false, err
		}
	}
	j := s.join
	switch kind := s.stmt.tree.From[1].Join; kind {
	case sqlast.JoinLeft, sqlast.JoinRight, sqlast.JoinFull:
		return s.nextOuterJoin(kind)
	}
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
				j.direct = !s.evaluated && len(s.shards) == 0
				j.replay.rewind()
				j.probing = true
			}
			j.names[0].Snapshot = j.left.Snapshot()
		}
		if j.probing {
			ok, err := j.probePage(j.inner)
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
		j.reusable = true
		return cur, true, nil
	}
	j.reusable = true
	return query.Cursor{}, false, nil
}

// Hold one preserved page fixed until every page on the opposite side has
// been probed. A FULL join repeats in the opposite direction for unmatched
// right rows only, avoiding a table-sized set of matched right row IDs.
func (s *distributedRowStream) nextOuterJoin(kind sqlast.JoinKind) (query.Cursor, bool, error) {
	j := s.join
	if !j.outerStarted {
		j.outerStarted = true
		j.outer.Right = kind == sqlast.JoinRight
	}
	for !j.done {
		j.reusable = false
		fixed, probe := s, j.inner
		if j.outer.Right {
			fixed, probe = j.inner, s
		}
		final := false
		if !j.probing {
			var ok bool
			var err error
			if j.outer.Anti {
				ok, err = j.replay.read(fixed, readPageRows)
			} else {
				ok, err = fixed.readPage()
			}
			if err != nil {
				return query.Cursor{}, false, err
			}
			if !ok {
				if kind == sqlast.JoinFull && !j.outer.Right && !j.direct {
					j.outer = query.OuterPage{Right: true, Anti: true}
					j.replay.anti = true
					j.replay.rewind()
					continue
				}
				j.done = true
				if s.evaluated {
					break
				}
				// An empty join must still bind parameters.
				fixed.batch.Reset()
				probe.batch.Reset()
				final = true
			} else {
				j.outer = query.OuterPage{Right: j.outer.Right, Anti: j.outer.Anti}
				if j.outer.Anti {
					probe.batch.Reset()
					final = true
				} else {
					j.direct = !s.evaluated && len(fixed.shards) == 0
					j.outer.EmitProbeMisses = j.direct && kind == sqlast.JoinFull
					j.replay.rewind()
					j.probing = true
				}
			}
		}
		if j.probing {
			ok, err := j.probePage(probe)
			if err != nil {
				return query.Cursor{}, false, err
			}
			if !ok {
				probe.batch.Reset()
			}
			// A terminal page can still contain matches. Process these
			// together with unmatched rows instead of running an empty join.
			if !ok || j.replay.done() || j.direct && len(probe.shards) == 0 {
				j.probing = false
				final = true
			}
		}
		j.names[0].Snapshot = j.left.Snapshot()
		j.names[1].Snapshot = j.right.Snapshot()
		cur, err := j.outer.RunInto(j.plan, &s.exec, query.FromNamedSnapshots(j.names[:], j.plan.Table()), s.args, final)
		if err != nil {
			return query.Cursor{}, false, err
		}
		if kind == sqlast.JoinFull && !j.outer.Anti && !j.done && !j.direct {
			if err := j.replay.record(j.outer.ProbeMatches()); err != nil {
				return query.Cursor{}, false, err
			}
		}
		s.evaluated = true
		j.reusable = true
		return cur, true, nil
	}
	j.reusable = true
	return query.Cursor{}, false, nil
}
