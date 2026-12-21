package driver

import (
	"errors"
	"strconv"

	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// Only independent pages may be projected separately. Outer joins
// additionally need a complete probe of the opposite side before emitting
// a missing row. Keep global operators on their ordinary plans.
// pageJoinShape checks the syntax alone, before any input is resolved.
func (s *stmt) pageJoinShape() bool {
	if s.tree == nil || s.tree.Kind != ast.KindSelect || s.views != nil || s.query == nil || s.explain {
		return false
	}
	t := s.tree.Select
	if t == nil || len(t.From) < 2 || t.With != nil || t.Set != nil || t.Extensions != nil || t.Distinct || t.LockMode != ast.RowLockNone || t.Correlation != nil || len(t.Windows)+len(t.GroupBy)+len(t.OrderBy) != 0 || t.Having != nil || t.Limit != nil || t.Offset != nil || !pageCursorPredicate(t.Where) {
		return false
	}
	for _, f := range t.From[1:] {
		switch f.Join {
		case ast.JoinInner, ast.JoinCross, ast.JoinLeft, ast.JoinRight, ast.JoinFull:
		default:
			return false
		}
	}
	for _, c := range t.Columns {
		if c.Path == nil || c.Agg != ast.AggNone || c.Scalar != nil || c.Window != nil {
			return false
		}
	}
	for i := range t.From {
		f := &t.From[i]
		if f.Kind != ast.RelationTable || f.Query != nil || f.Lateral != nil || f.On != nil && !pageCursorPredicate(f.On.Expr) {
			return false
		}
	}
	return true
}

func (s *stmt) pageJoinEligible(memory bool) bool {
	if !s.pageJoinShape() {
		return false
	}
	t := s.tree.Select
	for i := range t.From {
		f := &t.From[i]
		if memory {
			tbl, _, _ := s.conn.temps.lookup(f.Name)
			if tbl == nil || tbl.meta.isUnpopulatedMatView() {
				return false
			}
		} else {
			d := s.conn.tx.tables[f.Name]
			if d == nil || d.snapshot == nil || d.incarnation == nil {
				return false
			}
		}
	}
	return true
}

type localCursorJoin struct {
	inputs  []cursorJoinInput
	names   []query.NamedSnapshot
	stages  []cursorJoinStage
	pages   []query.MultiOuterPage
	capture *cursorJoinInput
	page    query.OuterPage
}

type cursorJoinInput struct {
	batch        store.ScanBatch
	mem          *memoryRows
	spool        query.PortalSpool
	replay       *query.PortalSpool
	count, bytes int
	large        bool
}

func (in *cursorJoinInput) appendDoc(q *localCursorPages, doc []byte) error {
	if err := q.ctx.Err(); err != nil {
		return err
	}
	in.bytes += len(doc) + 64
	if in.bytes > 256<<10 && !in.spool.Spilled() {
		if err := in.spool.Spill(); err != nil {
			return err
		}
	}
	cell, err := query.ParseJSONCell(doc)
	if err != nil {
		return err
	}
	in.count++
	return in.spool.Append([]query.Cell{cell})
}

func (in *cursorJoinInput) close() error {
	in.batch.Reset()
	err := in.spool.Close()
	if in.large {
		*in = cursorJoinInput{}
	} else {
		in.replay = nil
		in.mem = nil
		in.bytes = 0
		in.count = 0
	}
	return err
}

// Charge structural tape as well as document bytes so wide inputs stop earlier.
func (in *cursorJoinInput) load(q *localCursorPages, start, width int) (int, error) {
	if err := q.ctx.Err(); err != nil {
		return 0, err
	}
	in.batch.Reset()
	var size int64
	i := start
	for ; i < in.count && i-start < width && size < 64<<10; i++ {
		var doc []byte
		if m := in.mem; m != nil {
			if m.columns != nil {
				q.doc = m.columns.appendDocument(q.doc[:0], i, m.first)
				doc = q.doc
			} else {
				if m.order[i].page == 0 {
					continue
				}
				doc = m.value(m.order[i])
			}
		} else {
			cells, err := in.replay.Row(i)
			if err != nil {
				return 0, err
			}
			doc = cells[0].Payload()
		}
		n, err := in.batch.Append(doc)
		if err != nil {
			return 0, err
		}
		size += n
	}
	if size >= 64<<10 {
		in.large = true
	}
	return i, nil
}

func (q *localCursorPages) drainJoin() (err error) {
	if q.join == nil {
		q.join = new(localCursorJoin)
	}
	j := q.join
	s := q.step
	t := s.tree.Select
	kind := t.From[1].Join
	n := len(t.From)
	outer := n == 2 && (kind == ast.JoinLeft || kind == ast.JoinRight || kind == ast.JoinFull)
	if cap(j.inputs) < n {
		j.inputs = make([]cursorJoinInput, n)
		j.names = make([]query.NamedSnapshot, n)
	}
	j.inputs = j.inputs[:n]
	j.names = j.names[:n]
	defer func() {
		j.capture = nil
		clear(j.names)
		for i := range j.inputs {
			if e := j.inputs[i].close(); e != nil {
				err = errors.Join(err, e)
			}
		}
		if n > 8 {
			q.join = nil
		}
	}()
	self := false
	for i := range j.inputs {
		name := t.From[i].Name
		j.names[i].Name = name
		in := &j.inputs[i]
		for k := 0; k < i; k++ {
			if t.From[k].Name == name {
				self = true
				j.names[i].Name = joinBinding(i)
				in.replay = j.inputs[k].replay
				in.count = j.inputs[k].count
				in.mem = j.inputs[k].mem
				break
			}
		}
		if in.replay != nil || in.mem != nil {
			continue
		}
		if tbl, _, _ := s.conn.temps.lookup(name); tbl != nil {
			in.mem = &tbl.rows
			in.count = tbl.rows.count
			if in.mem.columns == nil {
				in.count = len(in.mem.order)
			}
			continue
		}
		// Durable input can include an uncommitted overlay. Take a single
		// sequential pass per table and replay the detached snapshot.
		in.replay = &in.spool
		if err = in.spool.Init(1); err != nil {
			return err
		}
		q.disk = s.conn.tx.tables[name]
		j.capture = in
		if err = q.scan(); err != nil {
			return err
		}
		j.capture = nil
		if err = in.spool.Seal(); err != nil {
			return err
		}
	}
	plan := s.query
	if self || outer {
		if s.pageJoin == nil {
			tree := *t
			tree.From = append([]ast.TableRef(nil), t.From...)
			for i := range tree.From {
				tree.From[i].Name = j.names[i].Name
			}
			if outer {
				tree.From[1].Join = ast.JoinFull
			}
			hints := make([]query.ParameterType, tree.Params)
			for k := range hints {
				hints[k] = plan.ParameterType(k)
			}
			s.pageJoin, err = query.PrepareParsedStatementWithParameterTypes(plan.SQL(), &tree, hints)
			if err != nil {
				return err
			}
		}
		plan = s.pageJoin
	}
	if n > 2 {
		return j.multi(q, plan)
	}
	fixed := 0
	if kind == ast.JoinRight {
		fixed = 1
	}
	if err = j.pass(q, plan, fixed, outer, false); err != nil {
		return err
	}
	if kind == ast.JoinFull {
		return j.pass(q, plan, 1, true, true)
	}
	return nil
}

func (j *localCursorJoin) pass(q *localCursorPages, plan *query.Statement, fixed int, outer, anti bool) error {
	a, b := &j.inputs[fixed], &j.inputs[1-fixed]
	e := &q.step.conn.exec
	// Keyed joins amortize hash construction over up to 64 rows, the
	// width of OuterPage's unmatched mask. Bound nested loops to 1024 pairs.
	width := 32
	if on := q.step.tree.Select.From[1].On; on != nil && len(on.Keys) > 0 {
		width = 64
	}
	for i := 0; ; {
		next, err := a.load(q, i, width)
		if err != nil {
			return err
		}
		j.names[fixed].Snapshot = a.batch.Snapshot()
		j.page = query.OuterPage{Right: fixed == 1, Anti: anti}
		for k := 0; ; {
			end, err := b.load(q, k, width)
			if err != nil {
				return err
			}
			j.names[1-fixed].Snapshot = b.batch.Snapshot()
			src := query.FromNamedSnapshots(j.names[:], plan.Table())
			var c query.Cursor
			if outer {
				c, err = j.page.RunInto(plan, e, src, q.args, end == b.count)
			} else {
				c, err = plan.RunInto(e, src, q.args)
			}
			if err != nil {
				return err
			}
			if err = q.budget.Admit(&e.Result); err != nil {
				return err
			}
			if err = q.emit(c); err != nil {
				return err
			}
			if end == b.count {
				break
			}
			k = end
		}
		if next == a.count {
			return nil
		}
		i = next
	}
}

func joinBinding(i int) string {
	const names = "\x00a\x00b\x00c\x00d\x00e\x00f\x00g\x00h"
	if i < 8 {
		return names[i*2 : i*2+2]
	}
	return "\x00join" + strconv.Itoa(i)
}
