package gateway

import (
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// Project page-local rows only. NULL extension is coordinated per join stage.
func streamMultiEligible(t *sqlast.SelectStmt, p *query.Statement) bool {
	if t == nil || p == nil || len(t.From) < 3 || t.With != nil || t.Set != nil || t.Extensions != nil ||
		t.Distinct || t.LockMode != sqlast.RowLockNone || len(t.GroupBy) != 0 || t.Having != nil ||
		len(t.Windows) != 0 || len(t.OrderBy) != 0 || t.Offset != nil || t.Limit != nil ||
		t.Correlation != nil || !streamPredicate(t.Where) {
		return false
	}
	for i := range t.From {
		f := &t.From[i]
		if f.Kind != sqlast.RelationTable || f.Query != nil || f.Lateral != nil ||
			(i > 0 && f.Join != sqlast.JoinCross && f.Join != sqlast.JoinInner && f.Join != sqlast.JoinLeft && f.Join != sqlast.JoinRight && f.Join != sqlast.JoinFull) ||
			(f.On != nil && !streamPredicate(f.On.Expr)) {
			return false
		}
	}
	for i := range t.Columns {
		c := &t.Columns[i]
		if c.Path == nil || c.Agg != sqlast.AggNone || c.Scalar != nil || c.Window != nil {
			return false
		}
	}
	return true
}

type streamMultiInput struct {
	scan   distributedRowStream
	shards []distributedShardTarget
	width  int
	replay joinReplay
	active bool
	direct bool
	kind   sqlast.JoinKind
}

type streamMultiState struct {
	inputs               []streamMultiInput
	pages                []query.MultiOuterPage
	names                []query.NamedSnapshot
	plan                 *query.Statement
	owns, done, reusable bool
	prefetched           bool
}

var multiStatePool = sync.Pool{New: func() any { return new(streamMultiState) }}

// Bound each output page to the same maximum product as a two-way join.
// A uniform width of 32 on every input would allow 32^N rows per result.
// Allocate whole bits of the product budget. Give the remainder to
// earlier inputs so fewer prefixes require a full replay of later pages.
func multiPageWidth(budget, remaining int) int {
	if remaining == 1 {
		return min(readPageRows, budget)
	}
	for n := readPageRows; n > 1; n >>= 1 {
		b := budget
		for i := 0; i < remaining && b != 0; i++ {
			b /= n
		}
		if b != 0 {
			return n
		}
	}
	return 1
}

func multiBinding(i int) string {
	common := [...]string{"", "\x00join1", "\x00join2", "\x00join3", "\x00join4", "\x00join5", "\x00join6", "\x00join7"}
	if i < len(common) {
		return common[i]
	}
	return "\x00join" + strconv.Itoa(i)
}

func (s *distributedRowStream) openMulti() error {
	j := multiStatePool.Get().(*streamMultiState)
	s.multi = j
	from := s.stmt.tree.From
	j.plan = s.stmt.compiled
	if cap(j.inputs) < len(from) {
		j.inputs = make([]streamMultiInput, len(from))
		j.names = make([]query.NamedSnapshot, len(from))
	}
	j.inputs = j.inputs[:len(from)]
	j.names = j.names[:len(from)]
	budget := readPageRows * readPageRows
	for i := len(from) - 1; i >= 0; i-- {
		j.inputs[i].width = multiPageWidth(budget, i+1)
		budget /= j.inputs[i].width
	}
	self := false
	for i := range from {
		r := &j.inputs[i]
		r.kind = from[i].Join
		if (r.kind == sqlast.JoinLeft || r.kind == sqlast.JoinRight || r.kind == sqlast.JoinFull) && len(j.pages) == 0 {
			if cap(j.pages) < len(from) {
				j.pages = make([]query.MultiOuterPage, len(from))
			}
			j.pages = j.pages[:len(from)]
		}
		r.scan.ctx, r.scan.dtx, r.scan.snap, r.scan.stmt = s.ctx, s.dtx, s.snap, s.stmt
		r.scan.scratch = s.scratch
		r.scan.batch = joinBatchPool.Get().(*store.ScanBatch)
		name := from[i].Name
		j.names[i].Name = name
		if i == 0 {
			r.scan.prefix, r.scan.shards = s.prefix, s.shards
		} else {
			for k := 0; k < i; k++ {
				if from[k].Name == name {
					r.scan.targets = nil
					r.scan.prefix, r.scan.shards = j.inputs[k].scan.prefix, j.inputs[k].shards
					j.names[i].Name = multiBinding(i)
					self = true
					break
				}
			}
			if j.names[i].Name == name {
				if err := r.scan.resetScan(name); err != nil {
					return err
				}
			}
		}
		r.shards = r.scan.shards
	}
	if self {
		// Physical names index the transient catalog. Keep aliases and
		// binding ordinals intact while giving repeated tables private slots.
		if s.stmt.pageJoin != nil {
			j.plan, s.stmt.pageJoin = s.stmt.pageJoin, nil
		} else {
			tree := *s.stmt.tree
			tree.From = append([]sqlast.TableRef(nil), from...)
			for i := range tree.From {
				tree.From[i].Name = j.names[i].Name
			}
			hints, err := postgresQueryParameterTypes(s.stmt.cacheParameterTypes, tree.Params)
			if err != nil {
				return err
			}
			j.plan, err = query.PrepareParsedStatementWithParameterTypes(s.stmt.compiled.SQL(), &tree, hints)
			if err != nil {
				return err
			}
		}
		j.owns = true
	}
	return nil
}

// Walk the page product depth first. One scratch key/value arena suffices:
// only the detached scan batches and opaque continuation tokens survive a read.
func (s *distributedRowStream) nextMulti() (query.Cursor, bool, error) {
	if s.multi == nil {
		if err := s.openMulti(); err != nil {
			return query.Cursor{}, false, err
		}
	}
	j := s.multi
	if j.done {
		return query.Cursor{}, false, nil
	}
	j.reusable = false
	// A repeated table that fits in one page needs only one source read.
	// Let each alias borrow the same immutable snapshot and avoid replay
	// and unmatched-row passes when the stage cardinalities permit it.
	if !s.evaluated && len(j.pages) != 0 && j.owns {
		if cur, complete, err := s.completeSelfJoin(); complete || err != nil {
			return cur, complete, err
		}
	}
	ok, err := s.advanceMulti(len(j.inputs) - 1)
	if err != nil {
		return query.Cursor{}, false, err
	}
	if !ok {
		j.done, j.reusable = true, true
		return query.Cursor{}, false, nil
	}
	s.evaluated = true
	src := query.FromNamedSnapshots(j.names, j.plan.Table())
	var cur query.Cursor
	if len(j.pages) == 0 {
		cur, err = j.plan.RunInto(&s.exec, src, s.args)
	} else {
		cur, err = j.plan.RunMultiOuterInto(&s.exec, src, s.args, j.pages)
		if err == nil {
			for i := 1; i < len(j.inputs); i++ {
				r := &j.inputs[i]
				p := &j.pages[i]
				if (r.kind == sqlast.JoinRight || r.kind == sqlast.JoinFull) && !p.Anti && p.RightMatches&^r.replay.matched != 0 {
					if err = r.replay.record(p.RightMatches); err != nil {
						break
					}
				}
			}
		}
	}
	if err == nil {
		err = s.budget.Admit(&s.exec.Result)
	}
	if err != nil {
		return query.Cursor{}, false, err
	}
	j.reusable = true
	return cur, true, nil
}

func (s *distributedRowStream) completeSelfJoin() (query.Cursor, bool, error) {
	j := s.multi
	from := s.stmt.tree.From
	for i := 1; i < len(from); i++ {
		if from[i].Name != from[0].Name {
			return query.Cursor{}, false, nil
		}
	}
	if _, err := s.advanceMulti(0); err != nil {
		return query.Cursor{}, false, err
	}
	j.prefetched = true
	if len(j.inputs[0].scan.shards) > 0 {
		return query.Cursor{}, false, nil
	}
	for i := 1; i < len(j.names); i++ {
		j.names[i].Snapshot = j.names[0].Snapshot
	}
	src := query.FromNamedSnapshots(j.names, j.plan.Table())
	cur, ok, err := j.plan.TryCompleteJoinPage(&s.exec, src, s.args, readPageRows*readPageRows)
	if err != nil || !ok {
		return query.Cursor{}, false, err
	}
	if err = s.budget.Admit(&s.exec.Result); err != nil {
		return query.Cursor{}, false, err
	}
	j.done, j.reusable, s.evaluated = true, true, true
	return cur, true, nil
}

// advanceMulti keeps each prefix fixed until all its probes finish.
// A missing input still produces an empty batch so later RIGHT/FULL stages
// can preserve their rows. Replay ordinals stay stable across prefix changes.
func (s *distributedRowStream) advanceMulti(i int) (bool, error) {
	j := s.multi
	r := &j.inputs[i]
	var ok bool
	var err error
	if i == 0 {
		if j.prefetched {
			j.prefetched = false
			return true, nil
		}
		ok, err = r.scan.readPageSize(r.width)
		if !ok && s.evaluated {
			return false, err
		}
	} else {
		if !r.active {
			if r.replay.anti || r.direct {
				return false, nil
			}
			prefix, err := s.advanceMulti(i - 1)
			if err != nil {
				return false, err
			}
			if !prefix {
				if r.kind != sqlast.JoinRight && r.kind != sqlast.JoinFull {
					return false, nil
				}
				// Every earlier input is exhausted. Empty them all, so the
				// unmatched replay cannot manufacture any additional pairs.
				for k := 0; k < i; k++ {
					batch := j.inputs[k].scan.batch
					batch.Reset()
					j.names[k].Snapshot = batch.Snapshot()
				}
				r.replay.anti = true
			}
			// When every prefix relation fits its first page, no future
			// prefix can match a right row. Emit unmatched rows directly
			// and skip both the replay log and the final anti pass.
			prev := &j.inputs[i-1]
			r.direct = !s.evaluated && (i == 1 && len(prev.scan.shards) == 0 || prev.direct && !prev.active)
			r.replay.rewind()
			if len(j.pages) != 0 {
				j.pages[i] = query.MultiOuterPage{Anti: r.replay.anti || r.direct}
			}
		}
		if r.direct {
			ok, err = r.scan.readPageSize(r.width)
			r.active = ok && len(r.scan.shards) > 0
		} else {
			for {
				ok, err = r.replay.read(&r.scan, r.width)
				if err != nil {
					return false, err
				}
				if !r.replay.anti || !ok || r.scan.batch.Snapshot().Len() != 0 {
					break
				}
				// A fully matched anti page contributes no prefix rows.
				// Skip downstream probes, even for later RIGHT/FULL stages:
				// those stages preserve their right side on their own pass.
			}
			if r.replay.anti && !ok {
				r.active = false
				return false, nil
			}
			r.active = ok && !r.replay.done()
		}
		if len(j.pages) != 0 {
			j.pages[i].Final = !r.active
			j.pages[i].RightMatches = 0
		}
	}
	if err != nil {
		return false, err
	}
	s.oversize = s.oversize || r.scan.oversize
	if !ok {
		r.scan.batch.Reset()
	}
	j.names[i].Snapshot = r.scan.batch.Snapshot()
	return true, nil
}

func (j *streamMultiState) close(s *distributedRowStream) {
	small := cap(j.inputs) <= 8
	for i := range j.inputs {
		j.inputs[i].replay.close()
		r := &j.inputs[i].scan
		if r.oversize || cap(r.targets) > 256 || cap(r.prefix) > 1024 {
			small = false
		} else if r.batch != nil {
			r.batch.Reset()
			joinBatchPool.Put(r.batch)
		}
	}
	if j.owns {
		if small && j.reusable && len(s.args) == 0 && s.stmt.compiled != nil && s.stmt.pageJoin == nil && len(s.stmt.tree.Columns) <= 4 {
			s.stmt.pageJoin = j.plan
		} else {
			j.plan.Release()
		}
	}
	if small {
		// Retain small continuation and owned routing buffers only.
		// Repeated-table inputs borrow the first occurrence's prefix.
		for i := range j.inputs {
			r := &j.inputs[i].scan
			token := r.cursor
			token.Reset()
			var prefix []byte
			if i > 0 && len(r.targets) > 0 {
				prefix = r.prefix[:0]
			}
			j.inputs[i] = streamMultiInput{scan: distributedRowStream{cursor: token, prefix: prefix, targets: r.targets[:0]}}
		}
		clear(j.names)
		clear(j.pages)
		*j = streamMultiState{inputs: j.inputs[:0], names: j.names[:0], pages: j.pages[:0]}
		multiStatePool.Put(j)
	}
}
