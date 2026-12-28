package query

import (
	"strconv"

	"github.com/thesyncim/vibedb/internal/columnbatch"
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
	var cbSel *[]uint16
	if !dense && strictlyAscending {
		cb := ctx.ensureCB()
		if cap(cb.sel) < columnbatch.MaxBatchRows {
			cb.sel = make([]uint16, 0, columnbatch.MaxBatchRows)
		}
		cbSel = &cb.sel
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
				count, ok, err := denseCols[col.value].countNonNull(selected, dense, cbSel, cancel)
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
				if dense {
					for row := 0; row < rowCount; row++ {
						if err := cancel.checkpoint(row); err != nil {
							return err
						}
						if !d.isNull(row) {
							accs[c].count++
						}
					}
				} else {
					for i, row := range selected {
						if err := cancel.checkpoint(i); err != nil {
							return err
						}
						if !d.isNull(row) {
							accs[c].count++
						}
					}
				}
				continue
			}
			vals := ctx.values[col.value]
			if dense {
				for row := 0; row < rowCount; row++ {
					if err := cancel.checkpoint(row); err != nil {
						return err
					}
					if vals[row].kind != kindNull {
						accs[c].count++
					}
				}
			} else {
				for i, row := range selected {
					if err := cancel.checkpoint(i); err != nil {
						return err
					}
					if vals[row].kind != kindNull {
						accs[c].count++
					}
				}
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
					ok, err = accs[c].minMaxInt64ColumnBatch(col.agg, nc, selected, dense, budget, cbSel, cancel)
				} else {
					ok, err = accs[c].sumInt64ColumnBatch(nc, selected, dense, budget, cbSel, cancel)
				}
				if err != nil {
					return err
				}
				if ok {
					continue
				}
			}
			if dense {
				for row := 0; row < rowCount; row++ {
					if err := cancel.checkpoint(row); err != nil {
						return err
					}
					value := nc.scalarAt(row)
					if value.kind != kindNumber {
						continue
					}
					if err := accs[c].accumulateNumber(col.agg, value, budget); err != nil {
						return err
					}
				}
			} else {
				for i, row := range selected {
					if err := cancel.checkpoint(i); err != nil {
						return err
					}
					value := nc.scalarAt(row)
					if value.kind != kindNumber {
						continue
					}
					if err := accs[c].accumulateNumber(col.agg, value, budget); err != nil {
						return err
					}
				}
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
	fold := func(i, row int) error {
		if err := cancel.checkpoint(i); err != nil {
			return err
		}
		if vals[row].kind != kindString {
			return nil
		}
		return acc.foldExtreme(col.agg, order, vals[row], 1, budget)
	}
	if dense {
		for row := 0; row < rowCount; row++ {
			if err := fold(row, row); err != nil {
				return err
			}
		}
		return nil
	}
	for i, row := range selected {
		if err := fold(i, row); err != nil {
			return err
		}
	}
	return nil
}

// takeBatchRows consumes the selected rows of [lo, hi). Callers skip empty
// chunks first. A full chunk uses the kernels' nil (dense) selection.
func takeBatchRows(selected []int, lo, hi int, scratch *[]uint16) (rows []uint16, rest []int, ok bool) {
	rows = (*scratch)[:0]
	for _, row := range selected {
		if row >= hi {
			break
		}
		if row < lo {
			return nil, nil, false
		}
		rows = append(rows, uint16(row-lo))
	}
	*scratch = rows
	rest = selected[len(rows):]
	if len(rows) == hi-lo {
		rows = nil
	}
	return rows, rest, true
}

func (d *denseIntColumn) countNonNull(
	selected []int,
	dense bool,
	cbSel *[]uint16,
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
			sel, selected, ok = takeBatchRows(selected, lo, hi, cbSel)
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
	if dense {
		for row := 0; row < rowCount; row++ {
			if err := cancel.checkpoint(row); err != nil {
				return err
			}
			if value := nc.scalarAt(row); value.kind == kindNumber {
				if err := acc.accumulateFloat(value); err != nil {
					return err
				}
			}
		}
		return nil
	}
	for i, row := range selected {
		if err := cancel.checkpoint(i); err != nil {
			return err
		}
		if value := nc.scalarAt(row); value.kind == kindNumber {
			if err := acc.accumulateFloat(value); err != nil {
				return err
			}
		}
	}
	return nil
}

func (acc *aggAcc) sumInt64ColumnBatch(
	nc *numColumn,
	selected []int,
	dense bool,
	budget *aggregateBudget,
	cbSel *[]uint16,
	cancel *CancelFlag,
) (bool, error) {
	var cbCol columnbatch.Column
	for lo := 0; lo < nc.rows && (dense || len(selected) != 0); lo += columnbatch.MaxBatchRows {
		if err := cancel.err(); err != nil {
			return true, err
		}
		hi := min(lo+columnbatch.MaxBatchRows, nc.rows)
		var sel []uint16
		if !dense {
			if selected[0] >= hi {
				continue
			}
			var ok bool
			sel, selected, ok = takeBatchRows(selected, lo, hi, cbSel)
			if !ok {
				return false, nil
			}
		}
		nc.viewChunk(&cbCol, lo, hi)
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
		if err := a.lease.reserve(b, aggregateAccBaseBytes+8*32); err != nil {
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
	if sel == nil {
		for i, v := range vals {
			if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				continue
			}
			val := scalar{
				kind:  kindNumber,
				isInt: true,
				ival:  v,
				num:   strconv.AppendInt(intBuf[:0], v, 10),
			}
			if err := n.sum.add(val, &a.lease, b); err != nil {
				return err
			}
			n.n++
		}
		return nil
	}
	for _, r := range sel {
		if hasNulls && (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
			continue
		}
		v := vals[r]
		val := scalar{
			kind:  kindNumber,
			isInt: true,
			ival:  v,
			num:   strconv.AppendInt(intBuf[:0], v, 10),
		}
		if err := n.sum.add(val, &a.lease, b); err != nil {
			return err
		}
		n.n++
	}
	return nil
}

func (acc *aggAcc) minMaxInt64ColumnBatch(
	kind aggKind,
	nc *numColumn,
	selected []int,
	dense bool,
	budget *aggregateBudget,
	cbSel *[]uint16,
	cancel *CancelFlag,
) (bool, error) {
	var cbCol columnbatch.Column
	var extreme int64
	var totalCount int
	for lo := 0; lo < nc.rows && (dense || len(selected) != 0); lo += columnbatch.MaxBatchRows {
		if err := cancel.err(); err != nil {
			return true, err
		}
		hi := min(lo+columnbatch.MaxBatchRows, nc.rows)
		var sel []uint16
		if !dense {
			if selected[0] >= hi {
				continue
			}
			var ok bool
			sel, selected, ok = takeBatchRows(selected, lo, hi, cbSel)
			if !ok {
				return false, nil
			}
		}
		nc.viewChunk(&cbCol, lo, hi)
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
