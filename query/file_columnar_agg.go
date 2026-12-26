package query

import (
	"errors"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

func (p *plan) allColumnarCountStar() bool {
	if len(p.columns) == 0 {
		return false
	}
	for _, pc := range p.columns {
		if pc.agg != aggCount || pc.value >= 0 {
			return false
		}
	}
	return true
}

// float64MinPG / float64MaxPG follow PostgreSQL's float8 ordering where NaN is
// greater than all non-NaN values (including +Inf), matching compareOrderedFloat64.
func float64MinPG(cur, v float64) float64 {
	if math.IsNaN(cur) {
		return v
	}
	if v < cur {
		return v
	}
	return cur
}

func float64MaxPG(cur, v float64) float64 {
	if math.IsNaN(cur) {
		return cur
	}
	if math.IsNaN(v) || v > cur {
		return v
	}
	return cur
}

func mergeColumnarAggState(dst, src *columnarAggState) bool {
	if src.count == 0 && !src.hasExtreme {
		return true
	}
	switch dst.kind {
	case aggCount:
		dst.count += src.count
		return true
	case aggSum, aggAvg:
		if dst.count == 0 {
			*dst = *src
			return true
		}
		switch dst.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			total, ok := checkedAddInt64(dst.sumI64, src.sumI64)
			if !ok {
				return false
			}
			dst.sumI64 = total
			dst.count += src.count
			return true
		case columnbatch.TypeFloat64:
			sum := dst.sumF64 + src.sumF64
			if math.IsInf(sum, 0) && !math.IsInf(dst.sumF64, 0) && !math.IsInf(src.sumF64, 0) {
				return false
			}
			dst.sumF64 = sum
			dst.count += src.count
			return true
		default:
			dst.count += src.count
			return true
		}
	case aggMin, aggMax:
		if !src.hasExtreme {
			return true
		}
		if !dst.hasExtreme {
			*dst = *src
			return true
		}
		switch dst.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			if src.minI64 < dst.minI64 {
				dst.minI64 = src.minI64
			}
			if src.maxI64 > dst.maxI64 {
				dst.maxI64 = src.maxI64
			}
		case columnbatch.TypeFloat64:
			dst.minF64 = float64MinPG(dst.minF64, src.minF64)
			dst.maxF64 = float64MaxPG(dst.maxF64, src.maxF64)
		}
		dst.count += src.count
		return true
	}
	return true
}

func accumulateColumnarAggColumns(
	planCols []planColumn,
	b *columnbatch.Batch,
	valToBatch []int,
	numToBatch []int,
	aggs []columnarAggState,
	sel []uint16,
	filtered bool,
) bool {
	for ci, pc := range planCols {
		st := &aggs[ci]
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				if filtered {
					st.count += int64(len(sel))
				} else {
					st.count += int64(b.Rows)
				}
			} else {
				slot := valToBatch[pc.value]
				if slot >= 0 {
					if filtered {
						st.count += columnbatch.CountNonNull(&b.Cols[slot], sel)
					} else {
						st.count += columnbatch.CountNonNull(&b.Cols[slot], nil)
					}
				}
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 {
				// A textual MIN/MAX (TypeBytes) folds in the row engine.
				return false
			}
			slot := numToBatch[pc.num]
			if slot < 0 {
				continue
			}
			if !accumulateColumnarBatchAgg(st, &b.Cols[slot], sel, filtered) {
				return false
			}
		}
	}
	return true
}

func (p *plan) accumulateColumnarSingleRowBatch(
	b *columnbatch.Batch,
	valToBatch []int,
	numToBatch []int,
	aggs []columnarAggState,
	pred *columnarPredScratch,
) error {
	var sel []uint16
	filtered := false
	if p.where != nil {
		var ok bool
		sel, ok = evalColumnarPredicate(p.where, b, valToBatch, nil, pred)
		if !ok {
			return errColumnarNeedFallback
		}
		filtered = true
		if len(sel) == 0 {
			return nil
		}
	}
	if !accumulateColumnarAggColumns(p.columns, b, valToBatch, numToBatch, aggs, sel, filtered) {
		return errColumnarNeedFallback
	}
	return nil
}

// runFileColumnarSingleRowAgg executes ungrouped aggregates (COUNT(*), COUNT(c),
// SUM, AVG, MIN, MAX) directly over ScanColumnarInto / ScanColumnarParallel
// with SIMD filter & agg kernels, plus an O(1) metadata fast path for
// unfiltered COUNT(*).
func (p *plan) runFileColumnarSingleRowAgg(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if p.hasLimit && p.limit == 0 {
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return true, err
		}
		stats.Workers = 1
		stats.ColumnarScan = true
		stats.ColumnarProjectedCols = len(projCols)
		e.Stats = stats
		return true, nil
	}

	// O(1) metadata fast path: SELECT COUNT(*) FROM t with no WHERE predicate
	// is answered directly from the snapshot's exact atomic row count without
	// scanning or decoding any columnar leaves.
	if p.where == nil && p.allColumnarCountStar() {
		r := &e.Result
		if err := prepareResult(r, p, 1); err != nil {
			return true, err
		}
		cnt := int64(snapshot.Len())
		for i := range p.columns {
			r.Columns[i].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cnt)}
		}
		r.RowCount = 1
		stats.Workers = 1
		stats.RowsScanned = 0
		stats.Batches = 0
		stats.PeakBatchRows = 0
		stats.ColumnarScan = true
		stats.ColumnarProjectedCols = 0
		e.Stats = stats
		return true, nil
	}

	numCols := len(p.columns)
	if cap(sc.aggs) < numCols {
		sc.aggs = make([]columnarAggState, numCols)
	} else {
		sc.aggs = sc.aggs[:numCols]
	}
	for i, col := range p.columns {
		sc.aggs[i].reset(col.agg)
	}

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	workers := stats.Workers
	if workers < 1 || snapshot.Len() < columnarParallelMinRows {
		workers = 1
	}

	var scanErr error
	if workers == 1 {
		scanErr = snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := acceptColumnarBatch(&e.Workspace, b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			return p.accumulateColumnarSingleRowBatch(b, sc.valToBatch, sc.numToBatch, sc.aggs, &sc.pred)
		})
	} else {
		ws := sc.ensureWorkers(workers)
		for w := 0; w < workers; w++ {
			if cap(ws[w].aggs) < numCols {
				ws[w].aggs = make([]columnarAggState, numCols)
			} else {
				ws[w].aggs = ws[w].aggs[:numCols]
			}
			for i, col := range p.columns {
				ws[w].aggs[i].reset(col.agg)
			}
			ws[w].rowsScanned = 0
			ws[w].batches = 0
			ws[w].peakRows = 0
		}
		scanErr = snapshot.ScanColumnarParallel(workers, projCols, func(w int, b *columnbatch.Batch) error {
			ww := &ws[w]
			if ok, err := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
				return err
			}
			return p.accumulateColumnarSingleRowBatch(b, sc.valToBatch, sc.numToBatch, ww.aggs, &ww.pred)
		})
		if scanErr == nil {
			for w := 0; w < workers; w++ {
				ww := &ws[w]
				rowsScanned += ww.rowsScanned
				batches += ww.batches
				if ww.peakRows > peakRows {
					peakRows = ww.peakRows
				}
				for ci := range p.columns {
					if !mergeColumnarAggState(&sc.aggs[ci], &ww.aggs[ci]) {
						scanErr = errColumnarNeedFallback
						break
					}
				}
				if scanErr != nil {
					break
				}
			}
		}
	}
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	// Materialize the single aggregate result row into e.Result (0 allocs warm).
	r := &e.Result
	if err := prepareResult(r, p, 1); err != nil {
		return true, err
	}
	for i := range p.columns {
		cell, err := finalizeColumnarAggCell(&sc.aggs[i], &e.Workspace, r)
		if err != nil {
			return true, err
		}
		r.Columns[i].Cells[0] = cell
	}
	r.RowCount = 1

	stats.Workers = workers
	stats.RowsScanned = rowsScanned
	stats.Batches = batches
	stats.PeakBatchRows = peakRows
	stats.ColumnarScan = true
	stats.ColumnarProjectedCols = len(projCols)
	e.Stats = stats
	return true, nil
}

func accumulateColumnarBatchAgg(
	st *columnarAggState,
	col *columnbatch.Column,
	sel []uint16,
	filtered bool,
) bool {
	if !filtered {
		sel = nil
	}
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		st.colType = col.Type
		st.scale = col.Scale
		switch st.kind {
		case aggSum, aggAvg:
			s, cnt, ovf := columnbatch.SumInt64(col, sel)
			if !ovf {
				if total, ok := checkedAddInt64(st.sumI64, s); ok {
					st.sumI64 = total
					st.count += cnt
					return true
				}
			}
			// Overflow exact-decimal path: fall back to exact row accumulation.
			return false
		case aggMin, aggMax:
			mn, mx, cnt := columnbatch.MinMaxInt64(col, sel)
			if cnt == 0 {
				return true
			}
			if !st.hasExtreme {
				st.minI64 = mn
				st.maxI64 = mx
				st.hasExtreme = true
			} else {
				if mn < st.minI64 {
					st.minI64 = mn
				}
				if mx > st.maxI64 {
					st.maxI64 = mx
				}
			}
			st.count += cnt
			return true
		}
	case columnbatch.TypeFloat64:
		st.colType = columnbatch.TypeFloat64
		switch st.kind {
		case aggSum, aggAvg:
			s, cnt := columnbatch.SumFloat64(col, sel)
			sum := st.sumF64 + s
			if math.IsInf(s, 0) || math.IsInf(sum, 0) {
				return false
			}
			st.sumF64 = sum
			st.count += cnt
			return true
		case aggMin, aggMax:
			var mn, mx float64
			var cnt int64
			if sel == nil {
				for i := 0; i < col.Rows; i++ {
					if col.IsNull(i) {
						continue
					}
					v := col.F64[i]
					if cnt == 0 {
						mn, mx = v, v
					} else {
						mn = float64MinPG(mn, v)
						mx = float64MaxPG(mx, v)
					}
					cnt++
				}
			} else {
				for _, r := range sel {
					i := int(r)
					if col.IsNull(i) {
						continue
					}
					v := col.F64[i]
					if cnt == 0 {
						mn, mx = v, v
					} else {
						mn = float64MinPG(mn, v)
						mx = float64MaxPG(mx, v)
					}
					cnt++
				}
			}
			if cnt == 0 {
				return true
			}
			if !st.hasExtreme {
				st.minF64 = mn
				st.maxF64 = mx
				st.hasExtreme = true
			} else {
				st.minF64 = float64MinPG(st.minF64, mn)
				st.maxF64 = float64MaxPG(st.maxF64, mx)
			}
			st.count += cnt
			return true
		}
	case columnbatch.TypeDynamic:
		// Dynamic (JSON/JSONB/union) columns may hold numeric values; fall back to exact path.
		return false
	default:
		// Non-numeric column (e.g. TypeBytes/TypeBool): numeric aggregates skip non-numbers.
		return true
	}
	return false
}

func finalizeColumnarAggCell(st *columnarAggState, w *Workspace, r *Result) (Cell, error) {
	switch st.kind {
	case aggCount:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.count)}, nil
	case aggSum:
		if st.count == 0 {
			return nullCell(), nil
		}
		switch st.colType {
		case columnbatch.TypeInt64:
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.sumI64)}, nil
		case columnbatch.TypeDecimal:
			return columnarDecimalCell(st.sumI64, st.scale, r), nil
		case columnbatch.TypeFloat64:
			return columnarFloatSumCell(st.sumF64), nil
		default:
			return nullCell(), nil
		}
	case aggAvg:
		if st.count == 0 {
			return nullCell(), nil
		}
		switch st.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			acc := aggAcc{
				smallCoeff: st.sumI64,
				smallScale: -int64(st.scale),
				dscale:     int32(max(int64(st.scale), 0)),
				numN:       int(st.count),
			}
			cell, err := w.exactAverageCell(&acc)
			if err != nil {
				return Cell{}, err
			}
			return r.ownFileCell(cell), nil
		case columnbatch.TypeFloat64:
			return columnarFloatAvgCell(st.sumF64, st.count), nil
		default:
			return nullCell(), nil
		}
	case aggMin:
		if !st.hasExtreme {
			return nullCell(), nil
		}
		switch st.colType {
		case columnbatch.TypeInt64:
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.minI64)}, nil
		case columnbatch.TypeDecimal:
			return columnarDecimalCell(st.minI64, st.scale, r), nil
		case columnbatch.TypeFloat64:
			return Cell{kind: TypeNumber, word: math.Float64bits(st.minF64)}, nil
		default:
			return nullCell(), nil
		}
	case aggMax:
		if !st.hasExtreme {
			return nullCell(), nil
		}
		switch st.colType {
		case columnbatch.TypeInt64:
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.maxI64)}, nil
		case columnbatch.TypeDecimal:
			return columnarDecimalCell(st.maxI64, st.scale, r), nil
		case columnbatch.TypeFloat64:
			return Cell{kind: TypeNumber, word: math.Float64bits(st.maxF64)}, nil
		default:
			return nullCell(), nil
		}
	default:
		return nullCell(), nil
	}
}

// SUM(float8) remains float8 even when the sum is mathematically integral.
// A cellInteger flag would expose a different driver type for those rows.
func columnarFloatSumCell(f float64) Cell {
	return Cell{kind: TypeNumber, word: math.Float64bits(f)}
}

// columnarFloatAvgCell is AVG over a float64 column: float8 division, as
// PostgreSQL's avg(float8) answers.
func columnarFloatAvgCell(sum float64, count int64) Cell {
	return Cell{kind: TypeNumber, word: math.Float64bits(sum / float64(count))}
}

func columnarDecimalCell(unscaled int64, scale int8, r *Result) Cell {
	if scale <= 0 {
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(unscaled)}
	}
	var buf [160]byte
	formatted := appendScaledInt64(buf[:0], unscaled, int(scale))
	raw := r.fileData.appendBytes(formatted)
	f := float64(unscaled) / math.Pow10(int(scale))
	return Cell{kind: TypeNumber, word: math.Float64bits(f), raw: raw}
}

func appendScaledInt64(dst []byte, v int64, scale int) []byte {
	if scale <= 0 {
		return strconv.AppendInt(dst, v, 10)
	}
	neg := v < 0
	var u uint64
	if neg {
		u = uint64(-v)
		dst = append(dst, '-')
	} else {
		u = uint64(v)
	}
	var digits [24]byte
	s := strconv.AppendUint(digits[:0], u, 10)
	if len(s) <= scale {
		dst = append(dst, '0', '.')
		for i := 0; i < scale-len(s); i++ {
			dst = append(dst, '0')
		}
		dst = append(dst, s...)
		return dst
	}
	split := len(s) - scale
	dst = append(dst, s[:split]...)
	dst = append(dst, '.')
	dst = append(dst, s[split:]...)
	return dst
}
