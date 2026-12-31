package query

import (
	"errors"
	"math"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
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

// This threshold chooses between overlapping sort pages and independent
// forward positions. It does not bound the SQL offset.
const windowPageLookahead = 64

func windowPageOffset(op sqlast.Operand) (int, bool) {
	if op.Kind != sqlast.OperandNumber {
		return 0, false
	}
	n, err := strconv.Atoi(op.Text)
	return n, err == nil && n >= 0
}

// CanPageWindow admits one shared sort and functions whose answer needs
// bounded lookahead. A final incompatible order would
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
		if f.Explicit && (f.Unit != sqlast.WindowFrameRows || f.Start.Kind != sqlast.WindowUnboundedPreceding || f.End.Kind != sqlast.WindowCurrentRow && f.End.Kind != sqlast.WindowFollowing && f.End.Kind != sqlast.WindowUnboundedFollowing) {
			return false
		}
		if f.Explicit && f.End.Kind == sqlast.WindowUnboundedFollowing && np+len(spec.OrderBy) == 0 {
			return false
		}
		if f.Explicit && f.End.Kind == sqlast.WindowFollowing {
			if _, ok := windowPageOffset(f.End.Offset); !ok || np+len(spec.OrderBy) == 0 {
				return false
			}
		}
		switch x.Kind {
		case sqlast.WindowLead:
			if np+len(spec.OrderBy) == 0 {
				return false
			}
			if x.HasOffset {
				if _, ok := windowPageOffset(x.Offset); !ok {
					return false
				}
			}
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
	keySem           []semanticOrder
	prev             []Cell
	arena, scratch   []byte
	row, rank, dense int
	state            []pageWindowColumn
	lookahead        int
	ends             []int
	future           []futureWindow
}
type pageWindowColumn struct {
	input          int
	float          bool
	ahead, through int
	fallback       Cell
	acc            aggAcc
	held           Cell
	data           []byte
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
	if err := s.bind(args); err != nil {
		return err
	}
	for i, c := range s.tree.Columns {
		x := c.Window
		if x == nil {
			continue
		}
		st := &a.state[i]
		if x.Kind == sqlast.WindowLead {
			_, j := s.window().windowLocation(x)
			fn := s.window().stages[0].plan.functions[j]
			st.ahead = fn.offset
			st.fallback = nullCell()
			if fn.hasDefault {
				st.fallback = cellFromScalar(fn.defaultVal)
			}
		} else if sqlWindowFunctionUsesFrame(x.Kind) && x.Kind != sqlast.WindowFirstValue {
			switch x.Spec.Frame.End.Kind {
			case sqlast.WindowFollowing:
				st.ahead, _ = windowPageOffset(x.Spec.Frame.End.Offset)
			case sqlast.WindowUnboundedFollowing:
				st.ahead = math.MaxInt
			}
		}
		if st.ahead > windowPageLookahead {
			a.sorted.seekable = true
		} else {
			a.lookahead = max(a.lookahead, st.ahead)
		}
	}
	if a.sorted.seekable && len(a.future) == 0 {
		a.prepareFuture()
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
		a.keySem = append(a.keySem, semanticOrderOf(p.Type))
	}
	for _, k := range spec.OrderBy {
		nulls := windowNullPlacement(k.Desc, k.Nulls)
		t.OrderBy = append(t.OrderBy, sqlast.OrderTerm{Path: k.Path, Desc: k.Desc, Nulls: nulls})
		a.keys = append(a.keys, w.inputOrdinal(k.Path))
		a.keySem = append(a.keySem, semanticOrderOf(k.Path.Type))
	}
	a.prev = make([]Cell, len(a.keys))
	a.state = make([]pageWindowColumn, len(s.tree.Columns))
	for i, c := range s.tree.Columns {
		idx := w.originalInput[i]
		isFloat := false
		if c.Window != nil {
			idx = w.inputOrdinal(c.Window.Argument)
			if c.Window.Argument != nil {
				isFloat = c.Window.Argument.Type.IsFloat()
			}
		}
		a.state[i].input = idx
		a.state[i].float = isFloat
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

func (a *WindowPages) rowKeysEqual(keys []int, in *Result, rowA, rowB int) bool {
	a.scratch = a.scratch[:0]
	for i, k := range keys {
		cells := in.Columns[k].Cells
		if compareSemantic(a.keySem[i], scalarFromResultCell(cells[rowA], &a.scratch), scalarFromResultCell(cells[rowB], &a.scratch)) != 0 {
			return false
		}
	}
	return true
}

func accumulatePageWindow(st *pageWindowColumn, kind sqlast.WindowFunctionKind, v scalar, budget *aggregateBudget) error {
	if kind == sqlast.WindowCount {
		if st.input < 0 || v.kind != kindNull {
			st.acc.count++
		}
		return nil
	}
	if v.kind != kindNumber {
		return nil
	}
	if st.float {
		return st.acc.accumulateFloat(v)
	}
	ak := aggSum
	if kind == sqlast.WindowAvg {
		ak = aggAvg
	}
	return st.acc.accumulateNumber(ak, v, budget)
}

func (a *WindowPages) Next(e *Exec, n int) (Cursor, bool, error) {
	n = a.window.PageSize(n)
	if n == 0 {
		return Cursor{}, false, nil
	}
	if a.Ordered() {
		_, ok, err := a.sorted.next(&a.work, n, a.lookahead)
		if err != nil || !ok {
			return Cursor{}, false, err
		}
	}
	in, r := &a.work.Result, &e.Result
	rows := min(n, in.RowCount)
	if a.lookahead > 0 {
		a.ends = resize(a.ends, in.RowCount)
		end := in.RowCount
		np := len(a.owner.window().stages[0].spec.PartitionBy)
		for j := in.RowCount - 1; j >= 0; j-- {
			if j+1 < in.RowCount && !a.rowKeysEqual(a.keys[:np], in, j, j+1) {
				end = j + 1
			}
			a.ends[j] = end
		}
	}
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
		if err := e.Options.Cancel.checkpoint(i); err != nil {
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
		if compareSemantic(a.keySem[i], scalarFromResultCell(a.prev[i], &a.scratch), scalarFromResultCell(x, &a.scratch)) != 0 {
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
	for i := range a.future {
		if err := a.future[i].advance(a, e, partition, np); err != nil {
			return err
		}
	}
	for i, col := range a.owner.tree.Columns {
		st := &a.state[i]
		var v Cell
		if st.input >= 0 {
			v = in.Columns[st.input].Cells[row]
		}
		if x := col.Window; x != nil {
			if partition && st.ahead <= windowPageLookahead {
				st.resetPartition()
			}
			switch x.Kind {
			case sqlast.WindowRowNumber:
				v = w.countCell(a.row)
			case sqlast.WindowRank:
				v = w.countCell(a.rank)
			case sqlast.WindowDenseRank:
				v = w.countCell(a.dense)
			case sqlast.WindowLead:
				v = st.fallback
				if st.ahead > windowPageLookahead {
					if st.through-a.row == st.ahead {
						v = e.Result.ownFileCell(st.held)
					}
				} else if st.ahead == 0 || row+st.ahead < a.ends[row] {
					v = in.Columns[st.input].Cells[row+st.ahead]
				}
			case sqlast.WindowLastValue:
				if st.ahead > windowPageLookahead {
					v = e.Result.ownFileCell(st.held)
				} else if st.ahead > 0 {
					v = in.Columns[st.input].Cells[min(row+st.ahead, a.ends[row]-1)]
				}
			case sqlast.WindowLag:
				prev := e.Result.ownFileCell(st.held)
				st.held, st.data = OwnCellInto(st.data[:0], v)
				v = prev
			case sqlast.WindowFirstValue:
				if partition {
					st.held, st.data = OwnCellInto(st.data[:0], v)
				}
				v = e.Result.ownFileCell(st.held)
			case sqlast.WindowCount, sqlast.WindowSum, sqlast.WindowAvg:
				// Advance each accumulator once per input row, including when
				// the following frame crosses a page or clips at a partition end.
				end := a.row
				if st.ahead > 0 && st.ahead <= windowPageLookahead {
					end += min(st.ahead, a.ends[row]-row-1)
				}
				for st.through < end {
					if st.input >= 0 {
						v = in.Columns[st.input].Cells[row+1+st.through-a.row]
					}
					st.through++
					var sv scalar
					if st.input >= 0 {
						sv = scalarFromResultCell(v, &a.scratch)
					}
					if err := accumulatePageWindow(st, x.Kind, sv, &w.aggregateBudget); err != nil {
						return err
					}
				}
				if x.Kind == sqlast.WindowCount {
					v = w.countCell(st.acc.count)
					break
				}
				var err error
				if st.float {
					v, err = w.floatSumCell(&st.acc, x.Kind == sqlast.WindowAvg)
				} else if x.Kind == sqlast.WindowSum {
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
	var cleanup error
	for i := range a.future {
		f := &a.future[i]
		if f.reader != nil {
			cleanup = errors.Join(cleanup, f.reader.file.Close())
		}
		*f = futureWindow{cols: f.cols}
	}
	if err := errors.Join(cleanup, a.sorted.ResetForReuse(128<<10)); err != nil {
		return err
	}
	w := a.owner.window()
	retained := cap(a.arena) + cap(a.scratch) + 8*cap(a.ends)
	for i := range a.state {
		st := &a.state[i]
		retained += cap(st.data)
		*st = pageWindowColumn{input: st.input, float: st.float, data: st.data[:0]}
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

// Each distinct distant offset advances one position through the sorted
// input. It never retains the intervening rows. Positions across a partition
// boundary stay on the next partition's first row until output catches up.
type futureWindow struct {
	cols    []int
	at      int
	reader  *rowCursor
	pending bool
}

func (a *WindowPages) prepareFuture() {
outer:
	for i := range a.state {
		offset := a.state[i].ahead
		if offset <= windowPageLookahead {
			continue
		}
		for j := range a.future {
			f := &a.future[j]
			if a.state[f.cols[0]].ahead == offset {
				f.cols = append(f.cols, i)
				continue outer
			}
		}
		a.future = append(a.future, futureWindow{cols: []int{i}})
	}
}

func (st *pageWindowColumn) resetPartition() {
	if st.acc.num != nil {
		st.acc.num.reset()
	}
	st.acc = aggAcc{num: st.acc.num, lease: st.acc.lease}
	st.held = nullCell()
	st.through = 0
}

// peek borrows one row until the reader advances. In-memory sorts already
// own their rows. For spilled runs reuse a single decode buffer per offset.
func (f *futureWindow) peek(o *OrderedPages) ([]scalar, error) {
	if o.merge == nil {
		return o.rows[f.at].values, nil
	}
	if f.reader == nil {
		c, err := o.p.openRowCursor(o.sortedRun)
		if err != nil {
			return nil, err
		}
		f.reader = c
	} else if !f.pending {
		c := f.reader
		frame, err := c.fr.readFrame()
		if err != nil {
			return nil, spillDecodeError(err)
		}
		c.row, err = decodeSpillRowInto(frame, c.row.values[:cap(c.row.values)], len(o.p.columns), len(o.p.order))
		if err != nil {
			return nil, err
		}
	}
	f.pending = true
	return f.reader.row.values, nil
}

func (f *futureWindow) advance(a *WindowPages, e *Exec, partition bool, np int) error {
	if partition {
		for _, i := range f.cols {
			a.state[i].resetPartition()
		}
	}
	first := &a.state[f.cols[0]]
	for first.through-a.row < first.ahead && uint64(f.at) < a.sorted.ordinal {
		if err := e.Options.Cancel.checkpoint(f.at); err != nil {
			return err
		}
		vals, err := f.peek(&a.sorted)
		if err != nil {
			return err
		}
		a.scratch = a.scratch[:0]
		for j, k := range a.keys[:np] {
			if compareSemantic(a.keySem[j], scalarFromResultCell(a.prev[j], &a.scratch), vals[k]) != 0 {
				return nil
			}
		}
		for _, i := range f.cols {
			st := &a.state[i]
			st.through++
			var sv scalar
			if st.input >= 0 {
				sv = vals[st.input]
			}
			kind := a.owner.tree.Columns[i].Window.Kind
			switch kind {
			case sqlast.WindowCount, sqlast.WindowSum, sqlast.WindowAvg:
				if err := accumulatePageWindow(st, kind, sv, &e.Workspace.aggregateBudget); err != nil {
					return err
				}
			case sqlast.WindowLastValue, sqlast.WindowLead:
				st.held, st.data = OwnCellInto(st.data[:0], cellFromScalar(sv))
			}
		}
		f.at++
		f.pending = false
	}
	return nil
}
