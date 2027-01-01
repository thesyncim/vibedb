package query

import (
	"math"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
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

func checkedAddFloat64(a, b float64) (float64, bool) {
	sum := a + b
	if math.IsInf(sum, 0) && !math.IsInf(a, 0) && !math.IsInf(b, 0) {
		return 0, false
	}
	return sum, true
}

func mergeExtremeI64(has *bool, mn, mx *int64, sMin, sMax int64) {
	if !*has {
		*mn, *mx, *has = sMin, sMax, true
		return
	}
	if sMin < *mn {
		*mn = sMin
	}
	if sMax > *mx {
		*mx = sMax
	}
}

func mergeExtremeF64(has *bool, mn, mx *float64, sMin, sMax float64) {
	if !*has {
		*mn, *mx, *has = sMin, sMax, true
		return
	}
	*mn = float64MinPG(*mn, sMin)
	*mx = float64MaxPG(*mx, sMax)
}

func columnarBoolCell(v bool) Cell {
	if v {
		return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
	}
	return Cell{kind: TypeBool, raw: falseBytes}
}

func (p *plan) prepareSingleRowAggShortcut(e *Exec, projCols int, totalRows uint64) (handled bool, usedCols int, err error) {
	if p.hasLimit && p.limit == 0 {
		return true, projCols, e.Result.prepare(p, 0)
	}
	// Metadata fast path: unfiltered SELECT COUNT(*) is answered from the exact
	// snapshot row count without scanning or decoding any columnar leaves.
	if p.where == nil && p.allColumnarCountStar() {
		r := &e.Result
		if err := r.prepare(p, 1); err != nil {
			return true, 0, err
		}
		cnt := int64(totalRows)
		for i := range p.columns {
			r.Columns[i].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cnt)}
		}
		return true, 0, nil
	}
	return false, 0, nil
}

func (dst *columnarAggState) merge(src *columnarAggState) bool {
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
		case columnbatch.TypeFloat64:
			sum, ok := checkedAddFloat64(dst.sumF64, src.sumF64)
			if !ok {
				return false
			}
			dst.sumF64 = sum
		}
		dst.count += src.count
		return true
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
			mergeExtremeI64(&dst.hasExtreme, &dst.minI64, &dst.maxI64, src.minI64, src.maxI64)
		case columnbatch.TypeFloat64:
			mergeExtremeF64(&dst.hasExtreme, &dst.minF64, &dst.maxF64, src.minF64, src.maxF64)
		}
		dst.count += src.count
		return true
	}
	return true
}

func (p *plan) resetColumnarAggs(aggs []columnarAggState) []columnarAggState {
	aggs = resetSliceCap(aggs, len(p.columns))
	for i, col := range p.columns {
		aggs[i].reset(col.agg)
	}
	return aggs
}

func (p *plan) emitColumnarAggs(e *Exec, aggs []columnarAggState) error {
	r := &e.Result
	if err := r.prepare(p, 1); err != nil {
		return err
	}
	for i := range p.columns {
		cell, err := aggs[i].finalizeCell(&e.Workspace, r)
		if err != nil {
			return err
		}
		r.Columns[i].Cells[0] = cell
	}
	return nil
}

func (p *plan) accumulateColumnarSingleRowBatch(
	sc *fileColumnarScratch, b *columnbatch.Batch, aggs []columnarAggState,
	where *compiledPredicate, pred *columnarPredScratch, sel []uint16,
) error {
	if where != nil && sel == nil && tryAccumulateColumnarBatchJIT(p, sc, b, aggs) {
		return nil
	}
	sel, active, err := where.filterColumnar(b, sc.valToBatch, sel, pred)
	if err != nil || active == 0 {
		return err
	}
	for ci, pc := range p.columns {
		st := &aggs[ci]
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				st.count += int64(active)
			} else if slot := sc.valToBatch[pc.value]; slot >= 0 {
				st.count += columnbatch.CountNonNull(&b.Cols[slot], sel)
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 {
				// Textual MIN/MAX folds in the row engine.
				return errColumnarNeedFallback
			}
			if slot := sc.numToBatch[pc.num]; slot >= 0 && !st.accumulateBatch(&b.Cols[slot], sel) {
				return errColumnarNeedFallback
			}
		}
	}
	return nil
}

// runFileColumnarSingleRowAgg executes ungrouped aggregates (COUNT(*), COUNT(c),
// SUM, AVG, MIN, MAX) directly over ScanColumnarInto / ScanColumnarParallel
// with SIMD filter & agg kernels, plus an O(1) metadata fast path for
// unfiltered COUNT(*).
type singleRowAggParallelCtx struct {
	p  *plan
	e  *Exec
	sc *fileColumnarScratch
	ws []fileColumnarWorker
}

func runSingleRowAggParallelBatch(rawCtx any, w int, b *columnbatch.Batch) error {
	ctx := rawCtx.(*singleRowAggParallelCtx)
	ww := &ctx.ws[w]
	if ok, err := ctx.e.Workspace.acceptColumnarBatch(b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
		return err
	}
	return ctx.p.accumulateColumnarSingleRowBatch(ctx.sc, b, ww.aggs, ctx.p.where, &ww.pred, nil)
}

func (p *plan) runFileColumnarSingleRowAgg(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if handled, usedCols, err := p.prepareSingleRowAggShortcut(e, len(projCols), snapshot.Len()); handled {
		if err != nil {
			return true, err
		}
		e.finishFileColumnarStats(stats, 1, usedCols, 0, 0, 0)
		return true, nil
	}

	if handled, err := p.tryRunFileColumnarFilterAggJIT(e, snapshot, projCols, sc, stats); handled || err != nil {
		return handled, err
	}
	if handled, err := p.tryRunFileColumnarMultiAggJIT(e, snapshot, projCols, sc, stats); handled || err != nil {
		return handled, err
	}

	sc.aggs = p.resetColumnarAggs(sc.aggs)

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	workers := columnarScanWorkerCount(stats.Workers, snapshot.Len())

	var scanErr error
	if workers == 1 {
		scanErr = snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			return p.accumulateColumnarSingleRowBatch(sc, b, sc.aggs, p.where, &sc.pred, nil)
		})
	} else {
		ws := sc.ensureWorkers(workers)
		resetColumnarWorkerStats(ws)
		for w := 0; w < workers; w++ {
			ws[w].aggs = p.resetColumnarAggs(ws[w].aggs)
		}
		ctx := &sc.singleParCtx
		*ctx = singleRowAggParallelCtx{p: p, e: e, sc: sc, ws: ws}
		scanErr = snapshot.ScanColumnarParallelCtxInto(&sc.colParScan, workers, projCols, ctx, runSingleRowAggParallelBatch)
		*ctx = singleRowAggParallelCtx{}
		if scanErr == nil {
			rowsScanned, batches, peakRows = sumColumnarWorkerStats(ws)
			if !p.mergeColumnarWorkerAggs(sc, ws, workers) {
				scanErr = errColumnarNeedFallback
			}
		}
	}
	if scanErr != nil {
		return columnarScanErr(scanErr)
	}

	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}

	e.finishFileColumnarStats(stats, workers, len(projCols), rowsScanned, batches, peakRows)
	return true, nil
}

func (st *columnarAggState) accumulateBatch(col *columnbatch.Column, sel []uint16) bool {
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
			mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, mn, mx)
			st.count += cnt
			return true
		}
	case columnbatch.TypeFloat64:
		st.colType = columnbatch.TypeFloat64
		switch st.kind {
		case aggSum, aggAvg:
			s, cnt := columnbatch.SumFloat64(col, sel)
			if math.IsInf(s, 0) {
				return false
			}
			sum, ok := checkedAddFloat64(st.sumF64, s)
			if !ok {
				return false
			}
			st.sumF64 = sum
			st.count += cnt
			return true
		case aggMin, aggMax:
			mn, mx, cnt := minMaxFloat64(col, sel)
			if cnt == 0 {
				return true
			}
			mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, mn, mx)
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

func (st *columnarAggState) finalizeCell(w *Workspace, r *Result) (Cell, error) {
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
		return columnarExtremeCell(st.hasExtreme, st.colType, st.minI64, st.minF64, st.scale, r), nil
	case aggMax:
		return columnarExtremeCell(st.hasExtreme, st.colType, st.maxI64, st.maxF64, st.scale, r), nil
	default:
		return nullCell(), nil
	}
}

func minMaxFloat64(col *columnbatch.Column, sel []uint16) (mn, mx float64, cnt int64) {
	n := col.Rows
	if sel != nil {
		n = len(sel)
	}
	for k := range n {
		i := k
		if sel != nil {
			i = int(sel[k])
		}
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
	return mn, mx, cnt
}

func columnarExtremeCell(has bool, typ columnbatch.ColType, iv int64, fv float64, scale int8, r *Result) Cell {
	if !has {
		return nullCell()
	}
	switch typ {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(iv)}
	case columnbatch.TypeDecimal:
		return columnarDecimalCell(iv, scale, r)
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(fv)}
	default:
		return nullCell()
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
	var u uint64
	if v < 0 {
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
		return append(dst, s...)
	}
	split := len(s) - scale
	dst = append(dst, s[:split]...)
	dst = append(dst, '.')
	return append(dst, s[split:]...)
}
