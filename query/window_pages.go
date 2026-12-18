package query

import (
	"errors"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// A window's final sort uses the same SQL default as OVER, including
// when the sort is done on incoming pages.
func windowNullPlacement(desc bool, n sqlast.WindowNullOrder) sqlast.WindowNullOrder {
	if n != sqlast.WindowNullsDefault {
		return n
	}
	if desc {
		return sqlast.WindowNullsFirst
	}
	return sqlast.WindowNullsLast
}

// CanPageWindow admits one shared sort and functions whose answer at a row
// cannot change when a later row arrives. A final incompatible order would
// require a second sort over the window output.
func (s *Statement) CanPageWindow() bool {
	w := s.window()
	if w == nil || len(w.stages) != 1 {
		return false
	}
	t := s.tree
	if t.With != nil || t.Set != nil || t.Distinct || t.Extensions != nil || t.LockMode != sqlast.RowLockNone || t.Correlation != nil || len(t.From) != 1 || t.From[0].Kind != sqlast.RelationTable || t.From[0].Query != nil || len(t.GroupBy) != 0 || t.Having != nil || w.input.RequiresCatalog() || len(t.Columns) != s.outputs {
		return false
	}
	spec := w.stages[0].spec
	np := len(spec.PartitionBy)
	if len(t.OrderBy) > np+len(spec.OrderBy) {
		return false
	}
	for i, p := range spec.PartitionBy {
		if p == nil || i < len(spec.PartitionScalars) && spec.PartitionScalars[i] != nil {
			return false
		}
		if i < len(t.OrderBy) && !sameWindowPath(p, t.OrderBy[i].Path) {
			return false
		}
	}
	for i, k := range spec.OrderBy {
		if k.Path == nil || k.Scalar != nil {
			return false
		}
		if i+np < len(t.OrderBy) {
			f := t.OrderBy[i+np]
			if !sameWindowPath(f.Path, k.Path) || f.Desc != k.Desc || windowNullPlacement(f.Desc, f.Nulls) != windowNullPlacement(k.Desc, k.Nulls) {
				return false
			}
		}
	}
	for _, c := range t.Columns {
		if c.Window == nil {
			if c.Path == nil || len(c.Path.Segments) == 0 || c.Agg != sqlast.AggNone {
				return false
			}
			continue
		}
		x := c.Window
		if x.ArgumentScalar != nil || x.Distinct || x.IgnoreNulls || x.Spec.Frame.Exclusion != sqlast.WindowExcludeNoOthers {
			return false
		}
		f := x.Spec.Frame
		if f.Explicit && (f.Unit != sqlast.WindowFrameRows || f.Start.Kind != sqlast.WindowUnboundedPreceding || f.End.Kind != sqlast.WindowCurrentRow) {
			return false
		}
		switch x.Kind {
		case sqlast.WindowRowNumber, sqlast.WindowRank, sqlast.WindowDenseRank:
		case sqlast.WindowLag:
			if x.HasOffset || x.HasDefault {
				return false
			}
		case sqlast.WindowCount, sqlast.WindowSum, sqlast.WindowAvg, sqlast.WindowFirstValue, sqlast.WindowLastValue:
			if !f.Explicit {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// WindowPages consumes input in window order via the same external sort as
// ORDER BY. It carries only partition/peer keys, one LAG or FIRST_VALUE
// cell per expression, and exact running accumulators across output pages.
type WindowPages struct {
	owner, input     *Statement
	sorted           OrderedPages
	work             Exec
	budget           PageBudget
	window           PageWindow
	keys             []int
	prev             []Cell
	arena, scratch   []byte
	row, rank, dense int
	state            []pageWindowColumn
}
type pageWindowColumn struct {
	input int
	acc   aggAcc
	held  Cell
	data  []byte
}

// OpenWindowPages binds one execution. Close on all paths, including failed Add or Next.
func (s *Statement) OpenWindowPages(e *Exec, args []any) (*WindowPages, error) {
	if !s.CanPageWindow() || e == nil {
		return nil, errors.New("query: invalid window page execution")
	}
	w := s.window()
	a := w.idlePages
	w.idlePages = nil
	if a == nil {
		a = &WindowPages{owner: s}
		if err := a.prepare(s); err != nil {
			return nil, err
		}
	}
	if err := a.bind(s, e, args); err != nil {
		a.discard()
		return nil, err
	}
	return a, nil
}

func (a *WindowPages) bind(s *Statement, e *Exec, args []any) error {
	var err error
	a.window, err = s.BindPageWindow(args)
	if err != nil {
		return err
	}
	lim, err := normalizeAggregateBytes(e.Options)
	if err != nil {
		return err
	}
	e.Workspace.aggregateBudget.begin(lim)
	e.bindNodeMemory()
	a.work.Options = e.Options
	// Hidden sort keys are intermediate values, not caller-visible columns.
	a.work.Options.ResultBytes = -1
	a.work.Options.ResultRows = -1
	return nil
}
func (a *WindowPages) prepare(s *Statement) error {
	var err error
	w := s.window()
	spec := w.stages[0].spec
	t := w.inputTree
	t.Windows = nil
	for i, p := range spec.PartitionBy {
		k := sqlast.OrderTerm{Path: p}
		if i < len(s.tree.OrderBy) {
			k = s.tree.OrderBy[i]
			k.Nulls = windowNullPlacement(k.Desc, k.Nulls)
		}
		t.OrderBy = append(t.OrderBy, k)
		a.keys = append(a.keys, w.inputOrdinal(p))
	}
	for _, k := range spec.OrderBy {
		nulls := windowNullPlacement(k.Desc, k.Nulls)
		t.OrderBy = append(t.OrderBy, sqlast.OrderTerm{Path: k.Path, Desc: k.Desc, Nulls: nulls})
		a.keys = append(a.keys, w.inputOrdinal(k.Path))
	}
	a.prev = make([]Cell, len(a.keys))
	a.state = make([]pageWindowColumn, len(s.tree.Columns))
	for i, c := range s.tree.Columns {
		idx := w.originalInput[i]
		if c.Window != nil {
			idx = w.inputOrdinal(c.Window.Argument)
		}
		a.state[i].input = idx
	}
	if len(a.keys) == 0 {
		a.input = w.input
		return nil
	}
	hints := make([]ParameterType, s.params)
	for i := range hints {
		hints[i] = s.ParameterType(i)
	}
	a.input, err = PrepareParsedStatementWithParameterTypes(s.text, &t, hints)
	return err
}

func (a *WindowPages) Done() bool { return a.window.PageSize(1) == 0 }

// Ordered reports whether all source pages must be added before Next.
func (a *WindowPages) Ordered() bool { return len(a.keys) > 0 }

func (a *WindowPages) Add(seg *store.Segment, args []any) error {
	if a.Ordered() {
		return a.sorted.Add(a.input, &a.work, seg, args)
	}
	_, err := a.input.RunInto(&a.work, FromSegment(seg), args)
	return err
}

func (a *WindowPages) Next(e *Exec, n int) (Cursor, bool, error) {
	n = a.window.PageSize(n)
	if n == 0 {
		return Cursor{}, false, nil
	}
	if a.Ordered() {
		_, ok, err := a.sorted.Next(&a.work, n)
		if err != nil || !ok {
			return Cursor{}, false, err
		}
	}
	in, r := &a.work.Result, &e.Result
	rows := min(n, in.RowCount)
	maxRows, maxBytes, err := normalizeResultBudget(e.Options)
	if err != nil {
		return Cursor{}, false, err
	}
	r.abortResult()
	r.beginResultBudget(maxRows, maxBytes)
	if err = r.admitResultShape(len(a.state), rows); err != nil {
		return Cursor{}, false, err
	}
	r.Columns = resize(r.Columns, len(a.state))
	for i := range r.Columns {
		r.Columns[i].Header = a.owner.names[i]
		r.Columns[i].Cells = resize(r.Columns[i].Cells, rows)
	}
	e.Workspace.aggregateOut = e.Workspace.aggregateOut[:0]
	for i := 0; i < rows; i++ {
		if err := cancellationCheckpoint(e.Options.Cancel, i); err != nil {
			return Cursor{}, false, err
		}
		if err := a.write(e, in, i); err != nil {
			return Cursor{}, false, err
		}
	}
	r.RowCount = rows
	if err := a.budget.Admit(r); err != nil {
		return Cursor{}, false, err
	}
	c := Cursor{res: r, cur: -1, left: -1}
	a.window.Apply(&c)
	return c, true, nil
}

func (a *WindowPages) write(e *Exec, in *Result, row int) error {
	np := len(a.owner.window().stages[0].spec.PartitionBy)
	partition, peer := a.row == 0, a.row == 0
	a.scratch = a.scratch[:0]
	for i, k := range a.keys {
		x := in.Columns[k].Cells[row]
		if compareScalar(scalarFromResultCell(a.prev[i], &a.scratch), scalarFromResultCell(x, &a.scratch)) != 0 {
			partition = partition || i < np
			peer = true
		}
	}
	if peer {
		a.arena = a.arena[:0]
		for i, k := range a.keys {
			a.prev[i], a.arena = OwnCellInto(a.arena, in.Columns[k].Cells[row])
		}
	}
	if partition {
		a.row, a.dense = 0, 0
	}
	a.row++
	if peer {
		a.dense++
		a.rank = a.row
	}
	w := &e.Workspace
	for i, col := range a.owner.tree.Columns {
		st := &a.state[i]
		var v Cell
		if st.input >= 0 {
			v = in.Columns[st.input].Cells[row]
		}
		if x := col.Window; x != nil {
			if partition {
				if st.acc.num != nil {
					st.acc.num.reset()
				}
				st.acc = aggAcc{num: st.acc.num, lease: st.acc.lease}
				st.held = nullCell()
			}
			switch x.Kind {
			case sqlast.WindowRowNumber:
				v = w.countCell(a.row)
			case sqlast.WindowRank:
				v = w.countCell(a.rank)
			case sqlast.WindowDenseRank:
				v = w.countCell(a.dense)
			case sqlast.WindowCount:
				if st.input < 0 || !v.IsNull() {
					st.acc.count++
				}
				v = w.countCell(st.acc.count)
			case sqlast.WindowLag:
				prev := e.Result.ownFileCell(st.held)
				st.held, st.data = OwnCellInto(st.data[:0], v)
				v = prev
			case sqlast.WindowFirstValue:
				if partition {
					st.held, st.data = OwnCellInto(st.data[:0], v)
				}
				v = e.Result.ownFileCell(st.held)
			case sqlast.WindowSum, sqlast.WindowAvg:
				kind := aggSum
				if x.Kind == sqlast.WindowAvg {
					kind = aggAvg
				}
				if v.Kind() == TypeNumber {
					if err := st.acc.accumulateNumber(kind, scalarFromResultCell(v, &a.scratch), &w.aggregateBudget); err != nil {
						return err
					}
				}
				var err error
				if kind == aggSum {
					v, err = w.exactSumCell(&st.acc)
				} else {
					v, err = w.exactAverageCell(&st.acc)
				}
				if err != nil {
					return err
				}
			}
		}
		if err := e.Result.admitResultCell(v); err != nil {
			return err
		}
		e.Result.Columns[i].Cells[row] = v
	}
	return nil
}

func (a *WindowPages) discard() {
	if a.Ordered() && a.input != nil {
		a.input.Release()
	}
	a.work.Release()
}

// Close invalidates the receiver and returns bounded private buffers to its plan.
func (a *WindowPages) Close() error {
	if err := a.sorted.ResetForReuse(128 << 10); err != nil {
		return err
	}
	w := a.owner.window()
	retained := cap(a.arena) + cap(a.scratch)
	for i := range a.state {
		st := &a.state[i]
		retained += cap(st.data)
		*st = pageWindowColumn{input: st.input, data: st.data[:0]}
	}
	if w == nil || w.idlePages != nil || retained > 64<<10 || a.work.Result.ReuseCapacityBytes() > 128<<10 || len(a.state) > 16 || len(a.keys) > 16 || a.owner.params != 0 {
		a.discard()
		return nil
	}
	clear(a.prev)
	a.work.ClearBorrowedViews()
	a.work.Options = ExecOptions{}
	a.row, a.rank, a.dense = 0, 0, 0
	a.budget = PageBudget{}
	w.idlePages = a
	return nil
}
