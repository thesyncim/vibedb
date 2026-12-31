package query

import (
	"bytes"
	"slices"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// A SELECT with window functions compiles into two blocks. The inner one is
// the SELECT without them, whose output is every value that the functions, the
// select list and ORDER BY read. The outer one reads that output and the
// functions' results, and has ORDER BY and LIMIT.

// colWindows are the window functions of a block.
type colWindows struct {
	block *colBlock // the outer block
	inner *colBlock
	specs []colWindowSpec
	calls []colWindow

	sorter  colSort
	peers   []int32 // the first row of a sorted row's peers
	ends    []int32 // the row after the last of its peers
	from    []int32 // the frame of each sorted row
	to      []int32
	sums    []int64
	counts  []int32
	queue   []int32
	charged int64
	rows    []int32
	cut     int // the rows that inner is asked for, or negative for all
}

// colWindowSpec is a PARTITION BY and an ORDER BY. Its keys are columns of the
// inner block's output, first those that partition.
type colWindowSpec struct {
	keys  []colOrder
	parts int
}

// colWindow is one window function.
type colWindow struct {
	kind  sqlast.WindowFunctionKind
	spec  int
	typ   colType
	arg   int // a column of the inner block's output, or negative
	n     colCount
	value *colExpr // the default of lag and lead
	frame colFrame
	ints  []int64 // the results, by row of the inner block's output
	aux   []int64
	nulls []bool
	holes bool // some result is NULL
}

type colFrame struct {
	unit       sqlast.WindowFrameUnit
	start, end sqlast.WindowFrameBoundKind
	low, high  colCount // the offsets of start and end
}

// windowed compiles a select list that has window functions.
func (c *colCompiler) windowed() bool {
	w := &colWindows{inner: c.block, cut: -1}
	b := &colBlock{windows: w}
	b.sources = []*colSource{{query: c.block}}
	w.block, c.windows = b, w
	for i := range c.tree.Columns {
		column := &c.tree.Columns[i]
		if q := c.star(column); q != nil {
			for _, name := range q.names {
				b.output.exprs = append(b.output.exprs, w.input(c.column(column.Path.Source, name, sqlast.SQLTypeUnknown)))
			}
			continue
		}
		if column.Window != nil {
			call := c.window(column.Window)
			if call == nil {
				return false
			}
			w.calls = append(w.calls, *call)
			b.output.exprs = append(b.output.exprs, w.slot(-len(w.calls), call.typ))
			continue
		}
		e := c.item(column)
		if e == nil {
			return false
		}
		b.output.exprs = append(b.output.exprs, w.input(e))
	}
	b.width = len(b.output.exprs)
	return true
}

// slot reads a column of the outer block's source. Results of functions, whose
// number is only known once all inputs are, have negative ones.
func (w *colWindows) slot(column int, typ colType) *colExpr {
	b := w.block
	for i := range b.slots {
		if b.slots[i].output == column {
			return &colExpr{op: colOpSlot, slot: i, typ: typ}
		}
	}
	b.slots = append(b.slots, colSlot{output: column, typ: typ, path: strconv.Itoa(column)})
	return &colExpr{op: colOpSlot, slot: len(b.slots) - 1, typ: typ}
}

func (w *colWindows) column(e *colExpr) int {
	o := &w.inner.output
	at := slices.IndexFunc(o.exprs, e.equal)
	if at < 0 {
		at = len(o.exprs)
		o.exprs = append(o.exprs, e)
	}
	return at
}

// input has the inner block compute e and returns the outer's reading of it.
func (w *colWindows) input(e *colExpr) *colExpr { return w.slot(w.column(e), e.typ) }

func (c *colCompiler) window(x *sqlast.WindowExpr) *colWindow {
	w := c.windows
	if x.IgnoreNulls || x.FromLast || x.Distinct {
		return nil
	}
	call := &colWindow{kind: x.Kind, arg: -1, typ: colType{kind: colInt, width: 8}}
	if x.Argument != nil || x.ArgumentScalar != nil {
		e := c.value(x.Argument, x.ArgumentScalar)
		if e == nil || e.typ.kind == colNull {
			return nil
		}
		call.arg = w.column(e)
		arg := e.typ
		switch x.Kind {
		case sqlast.WindowCount:
		case sqlast.WindowSum:
			if !arg.integral() {
				return nil
			}
			if arg.kind == colNum || arg.width == 8 {
				call.typ = colType{kind: colNum}
			}
		case sqlast.WindowAvg:
			if !arg.integral() {
				return nil
			}
			call.typ = colType{kind: colAvg}
		case sqlast.WindowMin, sqlast.WindowMax:
			if !arg.integral() && arg.kind != colText {
				return nil
			}
			call.typ = arg
		default:
			call.typ = arg
		}
	}
	call.n.n = 1
	switch x.Kind {
	case sqlast.WindowRowNumber, sqlast.WindowRank, sqlast.WindowDenseRank, sqlast.WindowCount:
	case sqlast.WindowSum, sqlast.WindowAvg, sqlast.WindowMin, sqlast.WindowMax, sqlast.WindowFirstValue, sqlast.WindowLastValue:
		if call.arg < 0 {
			return nil
		}
	case sqlast.WindowNTile:
		call.typ.width = 4
		if !x.HasBuckets || !c.count(&x.Buckets, &call.n) {
			return nil
		}
	case sqlast.WindowNthValue:
		if call.arg < 0 || !x.HasNth || !c.count(&x.Nth, &call.n) {
			return nil
		}
	case sqlast.WindowLag, sqlast.WindowLead:
		if call.arg < 0 || x.HasOffset && !c.count(&x.Offset, &call.n) {
			return nil
		}
		if x.HasDefault && !x.DefaultNull {
			call.value = c.operand(&x.Default, call.typ)
			if e := call.value; e == nil || !call.typ.integral() || !e.typ.integral() ||
				e.typ.width > call.typ.width && call.typ.kind == colInt {
				return nil // Both decide the type, or it is a string to add.
			}
		}
	default:
		return nil
	}

	spec := colWindowSpec{}
	key := func(path *sqlast.PathExpr, scalar *sqlast.ScalarExpr) bool {
		e := c.value(path, scalar)
		if e == nil || !colKeyable(e.typ) {
			return false
		}
		spec.keys = append(spec.keys, colOrder{col: w.column(e)})
		return true
	}
	for i := range max(len(x.Spec.PartitionBy), len(x.Spec.PartitionScalars)) {
		var path *sqlast.PathExpr
		var scalar *sqlast.ScalarExpr
		if i < len(x.Spec.PartitionBy) {
			path = x.Spec.PartitionBy[i]
		}
		if i < len(x.Spec.PartitionScalars) {
			scalar = x.Spec.PartitionScalars[i]
		}
		if path == nil && scalar == nil || !key(path, scalar) {
			return nil
		}
	}
	spec.parts = len(spec.keys)
	for i := range x.Spec.OrderBy {
		term := &x.Spec.OrderBy[i]
		if !key(term.Path, term.Scalar) {
			return nil
		}
		k := &spec.keys[len(spec.keys)-1]
		k.desc, k.nullsFirst = term.Desc, term.Desc
		if term.Nulls != sqlast.WindowNullsDefault {
			k.nullsFirst = term.Nulls == sqlast.WindowNullsFirst
		}
	}
	call.spec = slices.IndexFunc(w.specs, func(s colWindowSpec) bool {
		return s.parts == spec.parts && slices.Equal(s.keys, spec.keys)
	})
	if call.spec < 0 {
		call.spec = len(w.specs)
		w.specs = append(w.specs, spec)
	}

	f, frame := &call.frame, &x.Spec.Frame
	f.unit, f.start, f.end = sqlast.WindowFrameRange, sqlast.WindowUnboundedPreceding, sqlast.WindowCurrentRow
	if frame.Explicit {
		if frame.Exclusion != sqlast.WindowExcludeNoOthers {
			return nil
		}
		f.unit, f.start, f.end = frame.Unit, frame.Start.Kind, frame.End.Kind
		if f.start == sqlast.WindowUnboundedFollowing ||
			f.end == sqlast.WindowUnboundedPreceding ||
			(f.start == sqlast.WindowCurrentRow && f.end == sqlast.WindowPreceding) ||
			(f.start == sqlast.WindowFollowing && (f.end == sqlast.WindowCurrentRow || f.end == sqlast.WindowPreceding)) {
			return nil
		}
		for _, bound := range []struct {
			ast *sqlast.WindowFrameBound
			n   *colCount
		}{{&frame.Start, &f.low}, {&frame.End, &f.high}} {
			if k := bound.ast.Kind; k == sqlast.WindowPreceding || k == sqlast.WindowFollowing {
				if f.unit != sqlast.WindowFrameRows || !c.count(&bound.ast.Offset, bound.n) {
					return nil
				}
			}
		}
	}
	return call
}

// framed reports whether the function reads its frame.
func (call *colWindow) framed() bool {
	switch call.kind {
	case sqlast.WindowCount, sqlast.WindowSum, sqlast.WindowAvg, sqlast.WindowMin, sqlast.WindowMax,
		sqlast.WindowFirstValue, sqlast.WindowLastValue, sqlast.WindowNthValue:
		return true
	}
	return false
}

// bind resolves placeholders and decides how many rows the inner block yields.
func (w *colWindows) bind(run *colRun) bool {
	for i := range w.calls {
		call := &w.calls[i]
		if !call.n.bind(run.args) || !call.frame.low.bind(run.args) || !call.frame.high.bind(run.args) {
			return false
		}
		if call.n.n == 0 && (call.kind == sqlast.WindowNTile || call.kind == sqlast.WindowNthValue) {
			return false // an error for the row executor to report
		}
		f := &call.frame
		if f.unit == sqlast.WindowFrameRows &&
			((f.start == sqlast.WindowPreceding && f.end == sqlast.WindowPreceding && f.low.n < f.high.n) ||
				(f.start == sqlast.WindowFollowing && f.end == sqlast.WindowFollowing && f.low.n > f.high.n)) {
			return false // an error (42P20) for the row executor to report
		}
	}
	in, out := &w.inner.output, &w.block.output
	in.keep, in.order, w.cut = -1, in.order[:0], -1
	out.sorted = len(out.order) != 0 && w.sorts(out.order)
	if out.sorted && out.keep > 0 {
		if ahead := w.ahead(); ahead >= 0 {
			w.cut = out.keep + ahead
		}
	}
	return true
}

// sorts reports whether the rows leave the last window in this order.
func (w *colWindows) sorts(order []colOrder) bool {
	keys := w.specs[len(w.specs)-1].keys
	if len(order) > len(keys) {
		return false
	}
	for i, key := range order {
		if key.col = w.block.slots[w.block.output.exprs[key.col].slot].output; key != keys[i] {
			return false
		}
	}
	return true
}

// ahead returns how many rows after a row the functions read for it, in a
// single window over all rows, or -1 when there is no such bound.
func (w *colWindows) ahead() int {
	if len(w.specs) != 1 || w.specs[0].parts != 0 {
		return -1
	}
	n := 0
	for i := range w.calls {
		switch call := &w.calls[i]; {
		case call.kind == sqlast.WindowNTile:
			return -1
		case call.kind == sqlast.WindowLead:
			n = max(n, call.n.n)
		case !call.framed():
		case call.frame.end == sqlast.WindowUnboundedFollowing:
			return -1
		case call.frame.end == sqlast.WindowFollowing:
			n = max(n, call.frame.high.n)
		}
	}
	return n
}

// peered reports whether some function reads all rows that sort like its own.
func (w *colWindows) peered() bool {
	for i := range w.calls {
		if call := &w.calls[i]; call.framed() && call.frame.unit != sqlast.WindowFrameRows && call.frame.end == sqlast.WindowCurrentRow {
			return true
		}
	}
	return false
}

// collect runs the inner block and the functions, and returns the numbers of
// the inner block's rows in the order of the last window.
func (w *colWindows) collect(run *colRun) ([]int32, error) {
	b := w.inner
	o := &b.output
	w.charged = 0
	for {
		o.keep, o.order = w.cut, o.order[:0]
		if w.cut >= 0 {
			// One row more shows whether the last peers are complete.
			o.keep++
			o.order = append(o.order, w.specs[0].keys...)
		}
		b.useKeyOrder(run, nil)
		b.stopEarly()
		rows, err := b.collect()
		if err != nil {
			return nil, err
		}
		if w.cut < 0 {
			if w.rows, err = nil, w.compute(run, nil); err != nil {
				return nil, err
			}
			w.rows = colGrow(w.rows, len(w.sorter.items))
			for i := range w.rows {
				w.rows[i] = w.sorter.items[i].row
			}
			return w.rows, nil
		}
		if len(rows) > w.cut && w.peered() {
			w.load(&w.specs[0])
			w.sorter.list(rows)
			if w.sorter.same(w.cut-1, w.cut, len(o.order)) {
				w.cut *= 4
				continue
			}
		}
		return rows, w.compute(run, rows)
	}
}

// load gives the sorter a window's keys.
func (w *colWindows) load(spec *colWindowSpec) {
	o := &w.inner.output
	keys := w.sorter.begin(len(spec.keys))
	for i, k := range spec.keys {
		keys[i] = colSortKey{vec: o.rows.vec(k.col), typ: o.exprs[k.col].typ, desc: k.desc, nullsFirst: k.nullsFirst}
	}
}

// compute runs the functions over the rows, which are all of the inner block's
// when the list is nil.
func (w *colWindows) compute(run *colRun, rows []int32) error {
	o := &w.inner.output
	stored := o.rows.n
	n := stored
	if rows != nil {
		n = len(rows)
	}
	for i := range w.calls {
		call := &w.calls[i]
		call.ints = colGrow(call.ints, stored)
		if call.typ.kind == colAvg {
			call.aux = colGrow(call.aux, stored)
		}
		call.nulls, call.holes = colGrow(call.nulls, stored), false
		clear(call.nulls)
	}
	for i := range w.specs {
		spec := &w.specs[i]
		w.load(spec)
		if rows != nil {
			w.sorter.list(rows)
		} else {
			w.sorter.sort(n)
		}
		if err := run.charge(&w.charged, w.bytes()); err != nil {
			return err
		}
		peers := false
		for k := range w.calls {
			call := &w.calls[k]
			peers = peers || call.spec == i && (call.kind == sqlast.WindowRank || call.kind == sqlast.WindowDenseRank ||
				call.framed() && call.frame.unit != sqlast.WindowFrameRows)
		}
		if peers {
			w.peers, w.ends = colGrow(w.peers, n), colGrow(w.ends, n)
		}
		for lo := 0; lo < n; {
			if err := run.canceled(); err != nil {
				return err
			}
			hi := lo + 1
			if spec.parts == 0 {
				hi = n
			} else {
				for hi < n && w.sorter.same(hi-1, hi, spec.parts) {
					hi++
				}
			}
			for at := lo; peers && at < hi; {
				end := at + 1
				if len(spec.keys) == spec.parts {
					end = hi
				}
				for end < hi && w.sorter.same(end-1, end, len(spec.keys)) {
					end++
				}
				for ; at < end; at++ {
					w.ends[at] = int32(end)
					if w.peers[at] = int32(at); at > lo && w.ends[at-1] == int32(end) {
						w.peers[at] = w.peers[at-1]
					}
				}
			}
			for k := range w.calls {
				if call := &w.calls[k]; call.spec == i && !w.run(call, w.sorter.items[lo:hi], lo) {
					return errColumnPlan
				}
			}
			lo = hi
		}
	}
	return run.charge(&w.charged, w.bytes())
}

func (w *colWindows) bytes() int64 {
	total := w.sorter.bytes() + int64(4*(cap(w.peers)+cap(w.ends)+cap(w.from)+cap(w.to)+cap(w.counts)+cap(w.queue)+cap(w.rows))+8*cap(w.sums))
	for i := range w.calls {
		call := &w.calls[i]
		total += int64(8*(cap(call.ints)+cap(call.aux)) + cap(call.nulls))
	}
	return total
}

// vec is the result of a function, by the inner block's rows.
func (w *colWindows) vec(call *colWindow) colVec {
	v := colVec{ints: call.ints}
	if call.holes {
		v.nulls = call.nulls
	}
	if call.typ.kind == colAvg {
		v.aux = call.aux
	}
	if call.typ.dictionary() {
		arg := w.inner.output.rows.vec(call.arg)
		v.dict, v.interned = arg.dict, arg.interned
	}
	return v
}

// run computes a function over one partition, whose first row is the base-th.
// It declines when a number does not fit.
func (w *colWindows) run(call *colWindow, part []colKeyed, base int) bool {
	n := len(part)
	out := call.ints
	switch call.kind {
	case sqlast.WindowRowNumber:
		for i := range part {
			out[part[i].row] = int64(i + 1)
		}
		return true
	case sqlast.WindowRank:
		for i, first := range w.peers[base : base+n] {
			out[part[i].row] = int64(int(first) - base + 1)
		}
		return true
	case sqlast.WindowDenseRank:
		rank := int64(0)
		for i, first := range w.peers[base : base+n] {
			rank += colBit(int(first) == base+i)
			out[part[i].row] = rank
		}
		return true
	case sqlast.WindowNTile:
		buckets := min(call.n.n, n)
		size, larger := n/buckets, n%buckets
		at := 0
		for b := range buckets {
			for range size + int(colBit(b < larger)) {
				out[part[at].row] = int64(b + 1)
				at++
			}
		}
		return true
	case sqlast.WindowLag, sqlast.WindowLead:
		w.shift(call, part)
		return true
	}
	w.frames(call, n, base)
	switch call.kind {
	case sqlast.WindowCount, sqlast.WindowSum, sqlast.WindowAvg:
		return w.total(call, part)
	case sqlast.WindowMin, sqlast.WindowMax:
		w.extreme(call, part)
		return true
	}
	arg := w.inner.output.rows.vec(call.arg)
	for i := range part {
		at, end := int(w.from[i]), int(w.to[i])
		switch call.kind {
		case sqlast.WindowLastValue:
			at = max(at, end-1)
		case sqlast.WindowNthValue:
			at += call.n.n - 1
		}
		if at >= end {
			call.null(part[i].row)
			continue
		}
		call.copy(part[i].row, &arg, part[at].row)
	}
	return true
}

func (call *colWindow) null(row int32) {
	call.ints[row], call.nulls[row], call.holes = 0, true, true
}

func (call *colWindow) copy(row int32, arg *colVec, from int32) {
	if arg.nulls != nil && arg.nulls[from] {
		call.null(row)
		return
	}
	call.ints[row] = arg.ints[from]
	if call.typ.kind == colAvg {
		call.aux[row] = arg.aux[from]
	}
}

func (w *colWindows) shift(call *colWindow, part []colKeyed) {
	arg := w.inner.output.rows.vec(call.arg)
	by := call.n.n
	if call.kind == sqlast.WindowLag {
		by = -by
	}
	for i := range part {
		if at := i + by; at >= 0 && at < len(part) {
			call.copy(part[i].row, &arg, part[at].row)
		} else if call.value == nil || call.value.konstN {
			call.null(part[i].row)
		} else {
			call.ints[part[i].row] = call.value.out.ints[0]
		}
	}
}

// frames finds the frame of each of a partition's n rows, as positions in the
// partition. An empty frame ends where it starts.
func (w *colWindows) frames(call *colWindow, n, base int) {
	w.from, w.to = colGrow(w.from, n), colGrow(w.to, n)
	f := &call.frame
	rows := f.unit == sqlast.WindowFrameRows
	bound := func(out []int32, kind sqlast.WindowFrameBoundKind, offset int, end bool) {
		after := int(colBit(end)) // An end is the row after the last.
		switch {
		case kind == sqlast.WindowUnboundedPreceding:
			clear(out)
		case kind == sqlast.WindowUnboundedFollowing:
			for i := range out {
				out[i] = int32(n)
			}
		case !rows && end:
			for i := range out {
				out[i] = w.ends[base+i] - int32(base)
			}
		case !rows:
			for i := range out {
				out[i] = w.peers[base+i] - int32(base)
			}
		default:
			if kind == sqlast.WindowPreceding {
				offset = -offset
			}
			for i := range out {
				out[i] = int32(min(max(i+offset+after, 0), n))
			}
		}
	}
	bound(w.from, f.start, f.low.n, false)
	bound(w.to, f.end, f.high.n, true)
	for i := range w.to {
		w.to[i] = max(w.to[i], w.from[i])
	}
}

// total computes COUNT, SUM and AVG of every frame from running totals.
func (w *colWindows) total(call *colWindow, part []colKeyed) bool {
	if call.arg < 0 {
		for i := range part {
			call.ints[part[i].row] = int64(w.to[i] - w.from[i])
		}
		return true
	}
	arg := w.inner.output.rows.vec(call.arg)
	counts := arg.nulls != nil
	if counts {
		w.counts = colGrow(w.counts, len(part)+1)
		w.counts[0] = 0
		for i := range part {
			w.counts[i+1] = w.counts[i] + int32(colBit(!arg.nulls[part[i].row]))
		}
	}
	count := func(i int) int64 {
		if counts {
			return int64(w.counts[w.to[i]] - w.counts[w.from[i]])
		}
		return int64(w.to[i] - w.from[i])
	}
	if call.kind == sqlast.WindowCount {
		for i := range part {
			call.ints[part[i].row] = count(i)
		}
		return true
	}
	w.sums = colGrow(w.sums, len(part)+1)
	sum := int64(0)
	w.sums[0] = 0
	for i := range part {
		if row := part[i].row; !counts || !arg.nulls[row] {
			next := sum + arg.ints[row]
			if (sum^next)&(arg.ints[row]^next) < 0 {
				return false
			}
			sum = next
		}
		w.sums[i+1] = sum
	}
	for i := range part {
		n, row := count(i), part[i].row
		if n == 0 {
			call.null(row)
			continue
		}
		low, high := w.sums[w.from[i]], w.sums[w.to[i]]
		diff := high - low
		if (high^low)&(high^diff) < 0 {
			return false
		}
		call.ints[row] = diff
		if call.typ.kind == colAvg {
			call.aux[row] = n
		}
	}
	return true
}

// extreme computes MIN and MAX. Both ends of the frames only move forward, so
// a queue holds the values that can still become the extreme.
func (w *colWindows) extreme(call *colWindow, part []colKeyed) {
	arg := w.inner.output.rows.vec(call.arg)
	text := call.typ.kind == colText
	beats := func(a, b int32) bool { // a or an equal value stands in for b
		x, y := arg.ints[a], arg.ints[b]
		if text {
			c := bytes.Compare(arg.dict[x].text, arg.dict[y].text)
			x, y = int64(c), 0
		}
		if call.kind == sqlast.WindowMin {
			return x <= y
		}
		return x >= y
	}
	queue, head, added := w.queue[:0], 0, 0
	for i := range part {
		for ; added < int(w.to[i]); added++ {
			row := part[added].row
			if arg.nulls != nil && arg.nulls[row] {
				continue
			}
			for len(queue) > head && beats(row, part[queue[len(queue)-1]].row) {
				queue = queue[:len(queue)-1]
			}
			queue = append(queue, int32(added))
		}
		for head < len(queue) && queue[head] < w.from[i] {
			head++
		}
		if head == len(queue) || w.from[i] == w.to[i] {
			call.null(part[i].row)
			continue
		}
		call.ints[part[i].row] = arg.ints[part[queue[head]].row]
	}
	w.queue = queue
}
