package query

import (
	"cmp"
	"hash/maphash"
	"slices"
)

func (p *plan) runProjectionInto(dst *Result, ctx *execCtx, selected []int, w *Workspace) error {
	if err := w.cancel.err(); err != nil {
		return err
	}
	if len(p.order) != 0 {
		if w.orderedPages != nil {
			return w.orderedPages.collect(p, ctx, selected)
		}
		if p.hasLimit && p.limit < len(selected) {
			var err error
			var ok bool
			if len(p.order) == 1 && len(selected) > 32 && p.limit > 0 && p.limit <= len(selected)/4 {
				if w.topKScratch == nil {
					w.topKScratch = new(vecTopKScratch)
				}
				selected, ok, err = vecTopKSelectScalars(
					selected, ctx.values[p.order[0].value], p.order[0].dir, p.limit, w.cancel, w.topKScratch,
				)
				if err != nil {
					return err
				}
			}
			if !ok {
				selected, err = topNFuncCancelable(selected, p.limit, w.cancel, func(a, b int) int {
					if c := p.compareRows(ctx, a, b); c != 0 {
						return c
					}
					return cmp.Compare(a, b)
				})
				if err != nil {
					return err
				}
			}
		} else {
			slices.SortStableFunc(selected, func(a, b int) int {
				return p.compareRows(ctx, a, b)
			})
			if err := w.cancel.err(); err != nil {
				return err
			}
		}
	}
	if p.hasLimit && len(selected) > p.limit {
		selected = selected[:p.limit]
	}
	if err := dst.prepare(p, len(selected)); err != nil {
		return err
	}
	for r, row := range selected {
		if err := w.cancel.checkpoint(r); err != nil {
			return err
		}
		for c, col := range p.columns {
			cell := Cell{kind: TypeNull}
			if col.value >= 0 {
				cell = cellFromScalar(ctx.values[col.value][row])
			}
			if err := dst.admitResultCell(cell); err != nil {
				return err
			}
			dst.Columns[c].Cells[r] = cell
		}
	}
	return w.cancel.err()
}

func (p *plan) compareRows(ctx *execCtx, a, b int) int {
	for _, o := range p.order {
		c := compareOrderedScalarSemantic(o.sem, ctx.values[o.value][a], ctx.values[o.value][b], o.dir)
		if c != 0 {
			return c
		}
	}
	return 0
}

func (p *plan) runAggregateDenseInto(dst *Result, ctx *execCtx, w *Workspace) error {
	return p.runAggregateMode(dst, ctx, nil, true, w)
}

func (p *plan) runAggregateInto(dst *Result, ctx *execCtx, selected []int, w *Workspace) error {
	return p.runAggregateMode(dst, ctx, selected, false, w)
}

func (p *plan) runAggregateMode(dst *Result, ctx *execCtx, selected []int, dense bool, w *Workspace) error {
	w.accs = resize(w.accs, len(p.columns))
	resetAggs(w.accs)
	if err := p.accumulateColumnBatch(w.accs, ctx, selected, dense, &w.aggregateBudget, w); err != nil {
		return err
	}
	rows := 1
	if p.hasLimit && p.limit == 0 {
		rows = 0
	}
	if err := dst.prepare(p, rows); err != nil {
		return err
	}
	if rows != 0 {
		return p.fillAggregateCells(dst, 0, w.accs, nil, w)
	}
	return nil
}

func (w *Workspace) groupedScratch() *groupedScratch {
	if w.grouped == nil {
		w.grouped = &groupedScratch{}
	}
	return w.grouped
}

func (gs *groupedScratch) clearTail(usedScalars, prevScalars, usedAccs, prevAccs int) {
	if usedScalars < prevScalars {
		clear(gs.scalars[usedScalars:prevScalars])
	}
	gs.scalars = gs.scalars[:usedScalars]
	if usedAccs < prevAccs {
		resetAggs(gs.accs[usedAccs:prevAccs])
	}
	gs.accs = gs.accs[:usedAccs]
}

func (p *plan) runGroupedInto(dst *Result, ctx *execCtx, selected []int, w *Workspace) error {
	return p.runGroupedMode(dst, ctx, selected, false, w)
}

func (p *plan) compareGroups(a, b []scalar) int {
	for _, o := range p.order {
		c := compareOrderedScalarSemantic(o.sem, a[o.slot], b[o.slot], o.dir)
		if c != 0 {
			return c
		}
	}
	return 0
}

func (p *plan) groupOrder(i int) semanticOrder {
	if i < len(p.groupOrders) {
		return p.groupOrders[i]
	}
	return semanticDefault
}

func (p *plan) groupKey(dst []byte, ctx *execCtx, row int) []byte {
	if len(p.groupOrders) == 0 {
		for _, gc := range p.groupCols {
			dst = appendGroupKey(dst, ctx.values[gc][row])
		}
		return dst
	}
	for i, gc := range p.groupCols {
		if sem := p.groupOrder(i); sem != semanticDefault {
			dst = appendSemanticGroupKey(dst, sem, ctx.values[gc][row])
		} else {
			dst = appendGroupKey(dst, ctx.values[gc][row])
		}
	}
	return dst
}

func (p *plan) groupKeyBytes(ctx *execCtx, row int) int64 {
	var bytes int64
	if len(p.groupOrders) == 0 {
		for _, gc := range p.groupCols {
			bytes = saturatedBytes(bytes, scalarGroupKeyBytes(ctx.values[gc][row]))
		}
		return bytes
	}
	for i, gc := range p.groupCols {
		if sem := p.groupOrder(i); sem != semanticDefault {
			bytes = saturatedBytes(bytes, semanticGroupKeyBytes(sem, ctx.values[gc][row]))
		} else {
			bytes = saturatedBytes(bytes, scalarGroupKeyBytes(ctx.values[gc][row]))
		}
	}
	return bytes
}

func (p *plan) groupKeyUpperBound(ctx *execCtx, row int) int64 {
	var bytes int64
	if len(p.groupOrders) == 0 {
		for _, gc := range p.groupCols {
			bytes = saturatedBytes(bytes, scalarGroupKeyUpperBound(ctx.values[gc][row]))
		}
		return bytes
	}
	for i, gc := range p.groupCols {
		if sem := p.groupOrder(i); sem != semanticDefault {
			bytes = saturatedBytes(bytes, semanticGroupKeyBytes(sem, ctx.values[gc][row]))
		} else {
			bytes = saturatedBytes(bytes, scalarGroupKeyUpperBound(ctx.values[gc][row]))
		}
	}
	return bytes
}

type group struct{}

// groupedScratch holds the flat stride-indexed group slabs and categorical
// string hash table lazily allocated on the first grouped execution, keeping
// non-grouped Workspace / joinBinding instances compact.
type groupedScratch struct {
	scalars    []scalar
	accs       []aggAcc
	stringHash []uint32
	stringSlot []uint32
	intSlots   []heapIntGroupSlot
	intGen     uint32
	hashSlots  []heapHashGroupSlot
	hashGen    uint32
	seed       maphash.Seed
	intSeed    uint64
	seeded     bool
	// columnarGroupOrdered reports whether runFileColumnarGroupedAgg already
	// applied groupPostOrder + LIMIT/OFFSET directly during group emission.
	// Stored on the lazy groupedScratch sidecar so Workspace / joinBinding
	// layout stays compact for non-grouped queries.
	columnarGroupOrdered     bool
	columnarGroupOrderedPlan *plan
}

func (w *Workspace) clearColumnarGroupOrdered() {
	if w.grouped != nil {
		w.grouped.columnarGroupOrdered = false
		w.grouped.columnarGroupOrderedPlan = nil
	}
}

func (w *Workspace) setColumnarGroupOrdered(p *plan) {
	gs := w.groupedScratch()
	gs.columnarGroupOrdered = true
	gs.columnarGroupOrderedPlan = p
}

func (w *Workspace) consumeColumnarGroupOrdered(p *plan) bool {
	if p == nil || w.grouped == nil || !w.grouped.columnarGroupOrdered || w.grouped.columnarGroupOrderedPlan != p {
		return false
	}
	w.grouped.columnarGroupOrdered = false
	w.grouped.columnarGroupOrderedPlan = nil
	return true
}

func (p *plan) accumulate(accs []aggAcc, ctx *execCtx, row int, budget *aggregateBudget) error {
	for c, col := range p.columns {
		switch col.agg {
		case aggCount:
			// COUNT(path) follows SQL's COUNT(expr): both an absent path and
			// an explicit JSON null are excluded. `present` intentionally has
			// different semantics for EXISTS/IS PRESENT predicates.
			if col.value < 0 {
				accs[c].count++
			} else if denseCols := ctx.denseColsSlice(); col.value < len(denseCols) && denseCols[col.value].valid {
				if !denseCols[col.value].isNull(row) {
					accs[c].count++
				}
			} else if ctx.values[col.value][row].kind != kindNull {
				accs[c].count++
			}
		case aggMin, aggMax:
			if col.num < 0 {
				if col.value < 0 {
					continue
				}
				if denseCols := ctx.denseColsSlice(); col.value < len(denseCols) && denseCols[col.value].valid {
					continue // a dense int64 column holds no strings
				}
				value := ctx.values[col.value][row]
				if value.kind != kindString {
					continue
				}
				if err := accs[c].foldExtreme(col.agg, ExtremeOrderOf(col.argType), value, 1, budget); err != nil {
					return err
				}
				continue
			}
			value := ctx.nums[col.num].scalarAt(row)
			if value.kind != kindNumber {
				continue
			}
			if err := accs[c].accumulateNumber(col.agg, value, budget); err != nil {
				return err
			}
		case aggSum, aggAvg:
			nc := &ctx.nums[col.num]
			value := nc.scalarAt(row)
			if value.kind != kindNumber {
				continue
			}
			if col.argType.IsFloat() {
				if err := accs[c].accumulateFloat(value); err != nil {
					return err
				}
				continue
			}
			if err := accs[c].accumulateNumber(col.agg, value, budget); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *plan) fillAggregateCells(dst *Result, row int, accs []aggAcc, groupScalars []scalar, w *Workspace) error {
	for c, col := range p.columns {
		if err := w.cancel.checkpoint(c); err != nil {
			return err
		}
		var cell Cell
		var err error
		switch col.agg {
		case aggNone:
			cell = cellFromScalar(groupScalars[col.slot])
		case aggCount:
			cell = w.countCell(accs[c].count)
		case aggSum:
			if col.argType.IsFloat() {
				cell, err = w.floatSumCell(&accs[c], false)
			} else {
				cell, err = w.exactSumCell(&accs[c])
			}
		case aggAvg:
			if col.argType.IsFloat() {
				cell, err = w.floatSumCell(&accs[c], true)
			} else {
				cell, err = w.exactAverageCell(&accs[c])
			}
		case aggMin, aggMax:
			cell = accs[c].extremeCell()
			// A whole float can have an integer JSON spelling. Preserve the
			// declared SQL type when publishing the compact accumulator.
			if col.argType.IsFloat() {
				if n, ok := cell.Int64(); ok {
					cell = FloatSpellingCell(float64(n), cell.Payload())
				}
			}
		}
		if err != nil {
			return err
		}
		if err := dst.admitResultCell(cell); err != nil {
			return err
		}
		dst.Columns[c].Cells[row] = cell
	}
	return nil
}

func (w *Workspace) countCell(n int) Cell {
	return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(n)}
}

func (dst *Result) prepare(p *plan, rows int) error {
	if err := dst.admitResultShape(len(p.columns), rows); err != nil {
		return err
	}
	if cap(dst.Columns) < len(p.columns) {
		dst.Columns = make([]ResultColumn, len(p.columns))
	} else {
		for i := len(p.columns); i < len(dst.Columns); i++ {
			cells := dst.Columns[i].Cells
			clear(cells)
			dst.Columns[i] = ResultColumn{Cells: cells[:0]}
		}
		dst.Columns = dst.Columns[:len(p.columns)]
	}
	for i := range p.columns {
		cells := dst.Columns[i].Cells
		if rows < len(cells) {
			clear(cells[rows:])
		}
		cells = resize(cells, rows)
		dst.Columns[i].Header = p.headers[i]
		dst.Columns[i].Cells = cells
	}
	dst.RowCount = rows
	return nil
}

func resize[T any](s []T, n int) []T {
	if cap(s) < n {
		out := make([]T, n, growCap(cap(s), n))
		copy(out, s)
		return out
	}
	return s[:n]
}

func growCap(old, need int) int {
	n := old * 2
	if n < 8 {
		n = 8
	}
	if n < need {
		n = need
	}
	return n
}
