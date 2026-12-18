package gateway

import (
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// Inner and cross joins distribute over disjoint page tuples. NULL extension,
// grouping, ordering and other nonlocal operations require different plans.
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
			(i > 0 && f.Join != sqlast.JoinCross && f.Join != sqlast.JoinInner) ||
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
}

type streamMultiState struct {
	inputs               []streamMultiInput
	names                []query.NamedSnapshot
	plan                 *query.Statement
	owns, done, reusable bool
}

var multiStatePool = sync.Pool{New: func() any { return new(streamMultiState) }}

// Bound each output page to the same maximum product as a two-way join.
// A uniform width of 32 on every input would allow 32^N rows per result.
// Favor wider outer pages when rounding so the inner scans restart less.
func multiPageWidth(budget, remaining int) int {
	if remaining == 1 {
		return min(readPageRows, budget)
	}
	for n := readPageRows; n > 1; n-- {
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
	i := 0
	if s.evaluated {
		i = len(j.inputs) - 1
	}
	for i < len(j.inputs) {
		r := &j.inputs[i]
		ok, err := r.scan.readPageSize(r.width)
		if err != nil {
			return query.Cursor{}, false, err
		}
		s.oversize = s.oversize || r.scan.oversize
		if !ok {
			if !s.evaluated {
				// An empty relation makes the whole product empty. Still bind
				// once so parameter failures are independent of cardinality.
				j.done = true
				for k := range j.inputs {
					j.inputs[k].scan.batch.Reset()
					j.names[k].Snapshot = j.inputs[k].scan.batch.Snapshot()
				}
				break
			}
			if i == 0 {
				j.done, j.reusable = true, true
				return query.Cursor{}, false, nil
			}
			r.scan.cursor.Reset()
			r.scan.shards = r.shards
			i--
			continue
		}
		j.names[i].Snapshot = r.scan.batch.Snapshot()
		if j.names[i].Snapshot.Len() != 0 {
			i++
		}
	}
	s.evaluated = true
	cur, err := j.plan.RunInto(&s.exec, query.FromNamedSnapshots(j.names, j.plan.Table()), s.args)
	if err == nil {
		err = s.budget.Admit(&s.exec.Result)
	}
	if err != nil {
		return query.Cursor{}, false, err
	}
	j.reusable = true
	return cur, true, nil
}

func (j *streamMultiState) close(s *distributedRowStream) {
	small := cap(j.inputs) <= 8
	for i := range j.inputs {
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
		*j = streamMultiState{inputs: j.inputs[:0], names: j.names[:0]}
		multiStatePool.Put(j)
	}
}
