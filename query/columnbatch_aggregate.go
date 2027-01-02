package query

import (
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
)

// selectionShape reports whether selected is strictly ascending within
// [0, rows) and whether it covers every row [0, rows) densely.
func selectionShape(selected []int, rows int) (dense, strictlyAscending bool) {
	if len(selected) == 0 {
		return rows == 0, true
	}
	prev := selected[0]
	if prev < 0 || prev >= rows {
		return false, false
	}
	for i := 1; i < len(selected); i++ {
		cur := selected[i]
		if cur <= prev || cur >= rows {
			return false, false
		}
		prev = cur
	}
	return len(selected) == rows, true
}

func visitSelectedRows(selected []int, dense bool, rowCount int, cancel *CancelFlag, fn func(row int) error) error {
	if dense {
		for row := 0; row < rowCount; row++ {
			if err := cancel.checkpoint(row); err != nil {
				return err
			}
			if err := fn(row); err != nil {
				return err
			}
		}
		return nil
	}
	for i, row := range selected {
		if err := cancel.checkpoint(i); err != nil {
			return err
		}
		if err := fn(row); err != nil {
			return err
		}
	}
	return nil
}

// accumulateColumnBatch reduces all single-row aggregates in p over selected
// using internal/columnbatch SIMD kernels (SumInt64, MinMaxInt64, CountNonNull)
// for dense int64 columns, with exact overflow fallback to arbitrary-precision
// decimalSum and scalar fallback for non-int64 / mixed columns.
func (p *plan) accumulateColumnBatch(
	accs []aggAcc,
	ctx *execCtx,
	selected []int,
	dense bool,
	budget *aggregateBudget,
	w *Workspace,
) error {
	rowCount := len(selected)
	strictlyAscending := true
	if dense {
		rowCount = ctx.rows
	} else {
		var isDense bool
		isDense, strictlyAscending = selectionShape(selected, ctx.rows)
		if isDense {
			dense = true
			rowCount = ctx.rows
		}
	}
	if rowCount == 0 {
		return nil
	}
	cancel := w.cancel
	var selection aggregateSelection
	if !dense && strictlyAscending {
		cb := ctx.ensureCB()
		if cap(cb.sel) < columnbatch.MaxBatchRows {
			cb.sel = make([]uint16, 0, columnbatch.MaxBatchRows)
		}
		selection.rows = cb.sel[:0]
	}
	denseCols := ctx.denseColsSlice()

	for c, col := range p.columns {
		switch col.agg {
		case aggCount:
			if col.value < 0 {
				accs[c].count += rowCount
				continue
			}
			hasDense := col.value < len(denseCols) && denseCols[col.value].valid
			if hasDense && (dense || strictlyAscending) {
				count, ok, err := denseCols[col.value].countNonNull(selected, dense, &selection, cancel)
				if err != nil {
					return err
				}
				if ok {
					accs[c].count += count
					continue
				}
			}
			if hasDense {
				d := &denseCols[col.value]
				if err := visitSelectedRows(selected, dense, rowCount, cancel, func(row int) error {
					if !d.isNull(row) {
						accs[c].count++
					}
					return nil
				}); err != nil {
					return err
				}
				continue
			}
			vals := ctx.values[col.value]
			if err := visitSelectedRows(selected, dense, rowCount, cancel, func(row int) error {
				if vals[row].kind != kindNull {
					accs[c].count++
				}
				return nil
			}); err != nil {
				return err
			}

		case aggSum, aggAvg, aggMin, aggMax:
			extreme := col.agg == aggMin || col.agg == aggMax
			if extreme && col.num < 0 {
				if err := accs[c].foldTextExtremes(col, ctx, selected, dense, rowCount, budget, cancel); err != nil {
					return err
				}
				continue
			}
			nc := &ctx.nums[col.num]
			if !extreme && col.argType.IsFloat() {
				if err := accs[c].sumFloatColumn(nc, selected, dense, rowCount, cancel); err != nil {
					return err
				}
				continue
			}
			if nc.denseInt && (dense || strictlyAscending) {
				var ok bool
				var err error
				if extreme {
					ok, err = accs[c].minMaxInt64ColumnBatch(col.agg, nc, selected, dense, budget, &selection, cancel)
				} else {
					ok, err = accs[c].sumInt64ColumnBatch(nc, selected, dense, budget, &selection, cancel)
				}
				if err != nil {
					return err
				}
				if ok {
					continue
				}
			}
			if err := visitSelectedRows(selected, dense, rowCount, cancel, func(row int) error {
				value := nc.scalarAt(row)
				if value.kind != kindNumber {
					return nil
				}
				return accs[c].accumulateNumber(col.agg, value, budget)
			}); err != nil {
				return err
			}
		}
	}
	return w.cancel.err()
}

// foldTextExtremes folds a typed text, date/time or interval MIN or MAX
// over the batch's selected rows.
func (acc *aggAcc) foldTextExtremes(
	col planColumn,
	ctx *execCtx,
	selected []int,
	dense bool,
	rowCount int,
	budget *aggregateBudget,
	cancel *CancelFlag,
) error {
	if col.value < 0 {
		return nil
	}
	if denseCols := ctx.denseColsSlice(); col.value < len(denseCols) && denseCols[col.value].valid {
		return nil // a dense int64 column holds no strings
	}
	vals := ctx.values[col.value]
	order := ExtremeOrderOf(col.argType)
	return visitSelectedRows(selected, dense, rowCount, cancel, func(row int) error {
		if vals[row].kind != kindString {
			return nil
		}
		return acc.foldExtreme(col.agg, order, vals[row], 1, budget)
	})
}

// aggregateSelection borrows the workspace buffer for one reduction. Every
// column sees the same strictly ascending row IDs. Reuse the last packed
// chunk across aggregates, but never across pages or separate selections.
type aggregateSelection struct {
	rows   []uint16
	lo, hi int
}

// Callers skip empty chunks. A full chunk uses the kernels' nil selection.
func (s *aggregateSelection) take(selected []int, lo, hi int) (rows []uint16, rest []int, ok bool) {
	if s.lo == lo && s.hi == hi {
		rows = s.rows
	} else {
		rows = s.rows[:0]
		for _, row := range selected {
			if row >= hi {
				break
			}
			if row < lo {
				return nil, nil, false
			}
			rows = append(rows, uint16(row-lo))
		}
		s.rows, s.lo, s.hi = rows, lo, hi
	}
	rest = selected[len(rows):]
	if len(rows) == hi-lo {
		rows = nil
	}
	return rows, rest, true
}

func (d *denseIntColumn) countNonNull(
	selected []int,
	dense bool,
	cbSel *aggregateSelection,
	cancel *CancelFlag,
) (int, bool, error) {
	var total int
	var cbCol columnbatch.Column
	for lo := 0; lo < d.rows && (dense || len(selected) != 0); lo += columnbatch.MaxBatchRows {
		if err := cancel.err(); err != nil {
			return 0, true, err
		}
		hi := min(lo+columnbatch.MaxBatchRows, d.rows)
		var sel []uint16
		if !dense {
			if selected[0] >= hi {
				continue
			}
			var ok bool
			sel, selected, ok = cbSel.take(selected, lo, hi)
			if !ok {
				return 0, false, nil
			}
		}
		d.viewChunk(&cbCol, lo, hi)
		total += int(columnbatch.CountNonNull(&cbCol, sel))
	}
	return total, dense || len(selected) == 0, nil
}

// sumFloatColumn folds a float8 SUM or AVG over a batch in row order, in
// double precision (aggAcc.accumulateFloat).
func (acc *aggAcc) sumFloatColumn(nc *numColumn, selected []int, dense bool, rowCount int, cancel *CancelFlag) error {
	return visitSelectedRows(selected, dense, rowCount, cancel, func(row int) error {
		if value := nc.scalarAt(row); value.kind == kindNumber {
			return acc.accumulateFloat(value)
		}
		return nil
	})
}

func nextNumColumnBatch(
	nc *numColumn,
	lo int,
	selected []int,
	dense bool,
	cbCol *columnbatch.Column,
	cbSel *aggregateSelection,
) (sel []uint16, rest []int, skip, ok bool) {
	hi := min(lo+columnbatch.MaxBatchRows, nc.rows)
	if !dense {
		if selected[0] >= hi {
			return nil, selected, true, true
		}
		sel, rest, ok = cbSel.take(selected, lo, hi)
		if !ok {
			return nil, selected, false, false
		}
	}
	nc.viewChunk(cbCol, lo, hi)
	return sel, rest, false, true
}

func (acc *aggAcc) sumInt64ColumnBatch(
	nc *numColumn,
	selected []int,
	dense bool,
	budget *aggregateBudget,
	cbSel *aggregateSelection,
	cancel *CancelFlag,
) (bool, error) {
	var cbCol columnbatch.Column
	for lo := 0; lo < nc.rows && (dense || len(selected) != 0); lo += columnbatch.MaxBatchRows {
		if err := cancel.err(); err != nil {
			return true, err
		}
		sel, rest, skip, ok := nextNumColumnBatch(nc, lo, selected, dense, &cbCol, cbSel)
		if !ok {
			return false, nil
		}
		selected = rest
		if skip {
			continue
		}
		sum, count, overflow := columnbatch.SumInt64(&cbCol, sel)
		if overflow {
			if err := acc.accumulateInt64ChunkExact(&cbCol, sel, budget); err != nil {
				return true, err
			}
		} else if count > 0 {
			if err := acc.addInt64Chunk(sum, int(count), budget); err != nil {
				return true, err
			}
		}
	}
	return dense || len(selected) == 0, nil
}

func (a *aggAcc) addInt64Chunk(chunkSum int64, chunkCount int, b *aggregateBudget) error {
	if a.flags&aggFlagOverflow == 0 {
		if err := a.lease.reserveSum(b, 0); err != nil {
			return err
		}
		if a.flags&aggFlagInlineSum == 0 {
			a.flags |= aggFlagInlineSum
			a.smallCoeff = chunkSum
			a.smallScale = 0
			a.numN += chunkCount
			return nil
		}
		if a.smallScale >= 0 {
			if current, ok := multiplyPow10Int64(a.smallCoeff, a.smallScale); ok {
				if sum, sumOK := checkedAddInt64(current, chunkSum); sumOK {
					a.smallCoeff = sum
					a.smallScale = 0
					a.numN += chunkCount
					return nil
				}
			}
		} else if sum, scale, ok := addSmallDecimals(a.smallCoeff, a.smallScale, chunkSum, 0); ok {
			a.smallCoeff = sum
			a.smallScale = scale
			a.numN += chunkCount
			return nil
		}
	}
	var intBuf [24]byte
	val := scalar{
		kind:  kindNumber,
		isInt: true,
		ival:  chunkSum,
		num:   strconv.AppendInt(intBuf[:0], chunkSum, 10),
	}
	n, err := a.number(b)
	if err != nil {
		return err
	}
	if err := n.sum.add(val, &a.lease, b); err != nil {
		return err
	}
	n.n += chunkCount
	return nil
}

func (a *aggAcc) accumulateInt64ChunkExact(
	col *columnbatch.Column,
	sel []uint16,
	b *aggregateBudget,
) error {
	var intBuf [24]byte
	vals := col.I64[:col.Rows]
	hasNulls := col.HasNulls()
	nulls := col.Nulls
	n, err := a.number(b)
	if err != nil {
		return err
	}
	add := func(i int) error {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			return nil
		}
		v := vals[i]
		val := scalar{kind: kindNumber, isInt: true, ival: v, num: strconv.AppendInt(intBuf[:0], v, 10)}
		if err := n.sum.add(val, &a.lease, b); err != nil {
			return err
		}
		n.n++
		return nil
	}
	if sel == nil {
		for i := range vals {
			if err := add(i); err != nil {
				return err
			}
		}
		return nil
	}
	for _, r := range sel {
		if err := add(int(r)); err != nil {
			return err
		}
	}
	return nil
}

func (acc *aggAcc) minMaxInt64ColumnBatch(
	kind aggKind,
	nc *numColumn,
	selected []int,
	dense bool,
	budget *aggregateBudget,
	cbSel *aggregateSelection,
	cancel *CancelFlag,
) (bool, error) {
	var cbCol columnbatch.Column
	var extreme int64
	var totalCount int
	for lo := 0; lo < nc.rows && (dense || len(selected) != 0); lo += columnbatch.MaxBatchRows {
		if err := cancel.err(); err != nil {
			return true, err
		}
		sel, rest, skip, ok := nextNumColumnBatch(nc, lo, selected, dense, &cbCol, cbSel)
		if !ok {
			return false, nil
		}
		selected = rest
		if skip {
			continue
		}
		cMin, cMax, count := columnbatch.MinMaxInt64(&cbCol, sel)
		if count == 0 {
			continue
		}
		if kind == aggMin {
			if totalCount == 0 || cMin < extreme {
				extreme = cMin
			}
		} else if totalCount == 0 || cMax > extreme {
			extreme = cMax
		}
		totalCount += int(count)
	}
	if !dense && len(selected) != 0 {
		return false, nil
	}
	if totalCount == 0 {
		return true, nil
	}
	if acc.flags&aggFlagOverflow == 0 {
		if err := acc.lease.reserve(budget, aggregateAccBaseBytes); err != nil {
			return true, err
		}
		if acc.flags&aggFlagInlineExtreme == 0 ||
			(kind == aggMin && extreme < acc.smallCoeff) ||
			(kind == aggMax && extreme > acc.smallCoeff) {
			acc.smallCoeff = extreme
			acc.flags |= aggFlagInlineExtreme
		}
		acc.numN += totalCount
		return true, nil
	}
	n, err := acc.number(budget)
	if err != nil {
		return true, err
	}
	cand := scalar{kind: kindNumber, isInt: true, ival: extreme}
	if n.n == 0 ||
		(kind == aggMin && compareScalar(cand, n.extreme) < 0) ||
		(kind == aggMax && compareScalar(cand, n.extreme) > 0) {
		n.owned = strconv.AppendInt(n.owned[:0], extreme, 10)
		cand.num = n.owned
		cand.raw = n.owned
		n.extreme = cand
	}
	n.n += totalCount
	return true, nil
}
