package query

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// colPlanTextExtreme tracks MIN/MAX over a TypeBytes column with zero JSON.
type colPlanTextExtreme struct {
	hasMin bool
	hasMax bool
	minBuf []byte
	maxBuf []byte
}

func (te *colPlanTextExtreme) reset() {
	te.hasMin = false
	te.hasMax = false
	te.minBuf = te.minBuf[:0]
	te.maxBuf = te.maxBuf[:0]
}

func (te *colPlanTextExtreme) updateMin(v []byte) {
	if !te.hasMin || bytes.Compare(v, te.minBuf) < 0 {
		te.hasMin = true
		te.minBuf = append(te.minBuf[:0], v...)
	}
}

func (te *colPlanTextExtreme) updateMax(v []byte) {
	if !te.hasMax || bytes.Compare(v, te.maxBuf) > 0 {
		te.hasMax = true
		te.maxBuf = append(te.maxBuf[:0], v...)
	}
}

type colPlanTextAggWorker struct {
	extremes        []colPlanTextExtreme
	aggs            []columnarAggState
	sel16Buf        []uint16
	pred            columnarPredScratch
	freqView        columnbatch.DictFreqView
	mmMinBuf        []byte
	mmMaxBuf        []byte
	rowsScanned     uint64
	batches         uint64
	peakRows        int
	fullColsDecoded uint64
}

func (tw *colPlanTextAggWorker) release() {
	tw.pred.release()
	*tw = colPlanTextAggWorker{}
}

type columnarTextAggCtx struct {
	p            *plan
	e            *Exec
	sc           *fileColumnarScratch
	cp           *colPlanScratch
	cScs         []*CompressedExecScratch
	projCols     []int
	hasUnhandled bool
	workers      []colPlanTextAggWorker
}

func (p *plan) hasColumnarTextExtreme() bool {
	if !p.singleRow || len(p.columns) == 0 {
		return false
	}
	hasText := false
	for _, pc := range p.columns {
		switch pc.agg {
		case aggCount:
		case aggSum, aggAvg:
			if pc.num < 0 {
				return false
			}
		case aggMin, aggMax:
			if pc.num < 0 {
				if pc.value < 0 {
					return false
				}
				hasText = true
			}
		default:
			return false
		}
	}
	return hasText
}

func (p *plan) accumulateColumnarSingleRowTextBatch(
	sc *fileColumnarScratch,
	b *columnbatch.Batch,
	aggs []columnarAggState,
	textEx []colPlanTextExtreme,
	where *compiledPredicate,
	pred *columnarPredScratch,
	sel []uint16,
) error {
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
		case aggSum, aggAvg:
			if pc.num < 0 {
				return errColumnarNeedFallback
			}
			if slot := sc.numToBatch[pc.num]; slot >= 0 && !st.accumulateBatch(&b.Cols[slot], sel) {
				return errColumnarNeedFallback
			}
		case aggMin, aggMax:
			if pc.num >= 0 {
				if slot := sc.numToBatch[pc.num]; slot >= 0 && !st.accumulateBatch(&b.Cols[slot], sel) {
					return errColumnarNeedFallback
				}
				continue
			}
			slot := sc.valToBatch[pc.value]
			if slot < 0 {
				continue
			}
			col := &b.Cols[slot]
			if col.Type != columnbatch.TypeBytes {
				return errColumnarNeedFallback
			}
			updateTextExtremeBatch(&textEx[ci], col, sel, pc.agg == aggMin)
		}
	}
	return nil
}

func updateTextExtremeBatch(te *colPlanTextExtreme, col *columnbatch.Column, sel []uint16, isMin bool) {
	if sel == nil {
		for row := range col.Rows {
			if col.IsNull(row) {
				continue
			}
			if isMin {
				te.updateMin(col.Bytes(row))
			} else {
				te.updateMax(col.Bytes(row))
			}
		}
		return
	}
	for _, rIdx := range sel {
		row := int(rIdx)
		if col.IsNull(row) {
			continue
		}
		if isMin {
			te.updateMin(col.Bytes(row))
		} else {
			te.updateMax(col.Bytes(row))
		}
	}
}

func (p *plan) tryEvalTextMinMaxStripeFast(
	sc *fileColumnarScratch,
	tw *colPlanTextAggWorker,
	cSc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	projCols []int,
	sel []uint32,
	hasSel bool,
) bool {
	for _, pc := range p.columns {
		if (pc.agg != aggMin && pc.agg != aggMax) || pc.num >= 0 {
			return false
		}
	}
	for _, pc := range p.columns {
		slot := sc.valToBatch[pc.value]
		if slot < 0 || slot >= len(projCols) {
			return false
		}
		physCol := projCols[slot]
		enc, colType, _, allNull, _, ok := vs.ColLayout(physCol)
		if !ok || colType != columnbatch.TypeBytes {
			return false
		}
		if allNull {
			continue
		}
		if hasSel && enc != columnbatch.EncDict && enc != columnbatch.EncRLE && enc != columnbatch.EncConst {
			return false
		}
		if !hasSel && enc != columnbatch.EncDict && enc != columnbatch.EncRLE && enc != columnbatch.EncConst &&
			enc != columnbatch.EncRaw && enc != columnbatch.EncUUID && enc != columnbatch.EncTemplate {
			return false
		}
	}
	if !hasSel {
		return p.evalTextMinMaxStripeUnfiltered(sc, tw, cSc, vs, projCols)
	}
	return p.evalTextMinMaxStripeFiltered(sc, tw, cSc, vs, projCols, sel)
}

func (p *plan) evalTextMinMaxStripeUnfiltered(
	sc *fileColumnarScratch,
	tw *colPlanTextAggWorker,
	cSc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	projCols []int,
) bool {
	lastCol := -1
	lastFound := false
	for ci, pc := range p.columns {
		slot := sc.valToBatch[pc.value]
		physCol := projCols[slot]
		_, _, _, allNull, _, _ := vs.ColLayout(physCol)
		if allNull {
			continue
		}
		var found bool
		if physCol == lastCol {
			found = lastFound
		} else {
			var (
				minOut []byte
				maxOut []byte
				okMM   bool
				merr   error
			)
			minOut, maxOut, found, okMM, merr = vs.MinMaxEncodedBytes(physCol, tw.mmMinBuf, tw.mmMaxBuf, &cSc.opScratch)
			tw.mmMinBuf = minOut
			tw.mmMaxBuf = maxOut
			if merr != nil || !okMM {
				return false
			}
			lastCol = physCol
			lastFound = found
		}
		if !found {
			continue
		}
		te := &tw.extremes[ci]
		if pc.agg == aggMin {
			te.updateMin(tw.mmMinBuf)
		} else {
			te.updateMax(tw.mmMaxBuf)
		}
	}
	return true
}

func (p *plan) evalTextMinMaxStripeFiltered(
	sc *fileColumnarScratch,
	tw *colPlanTextAggWorker,
	cSc *CompressedExecScratch,
	vs *columnbatch.VerifiedStripe,
	projCols []int,
	sel []uint32,
) bool {
	for ci, pc := range p.columns {
		slot := sc.valToBatch[pc.value]
		physCol := projCols[slot]
		_, _, _, allNull, _, _ := vs.ColLayout(physCol)
		if allNull {
			continue
		}
		okFreq, ferr := vs.AccumulateDictCodeFreq(physCol, sel, true, &tw.freqView, &cSc.opScratch)
		if ferr != nil || !okFreq {
			tw.freqView.DictLikeView = columnbatch.DictLikeView{}
			return false
		}
		te := &tw.extremes[ci]
		for _, code := range tw.freqView.Touched {
			v := tw.freqView.BytesAt(code)
			if pc.agg == aggMin {
				te.updateMin(v)
			} else {
				te.updateMax(v)
			}
		}
		tw.freqView.DictLikeView = columnbatch.DictLikeView{}
	}
	return true
}

func (p *plan) canSkipWideBlockForTextExtremes(
	sm columnbatch.WideSkipView,
	sc *fileColumnarScratch,
	projCols []int,
	extremes []colPlanTextExtreme,
) bool {
	if !sm.Valid() {
		return false
	}
	for ci, pc := range p.columns {
		if (pc.agg != aggMin && pc.agg != aggMax) || pc.num >= 0 {
			return false
		}
		slot := sc.valToBatch[pc.value]
		if slot < 0 || slot >= len(projCols) {
			return false
		}
		minB, maxB, maxTrunc, allNull, ok := sm.BytesMinMax(projCols[slot])
		if !ok {
			return false
		}
		if allNull {
			continue
		}
		te := &extremes[ci]
		if pc.agg == aggMin {
			if !te.hasMin || bytes.Compare(minB, te.minBuf) < 0 {
				return false
			}
		} else {
			if !te.hasMax || maxTrunc || bytes.Compare(maxB, te.maxBuf) > 0 {
				return false
			}
		}
	}
	return true
}

func evalColumnarTextAggBlock(rawCtx any, wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	ctx := rawCtx.(*columnarTextAggCtx)
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	tw := &ctx.workers[wIdx]
	cSc := ctx.cScs[wIdx]
	where := ctx.p.columnarResidual(ctx.hasUnhandled, residual)
	if where == nil && ctx.p.tryEvalTextMinMaxStripeFast(ctx.sc, tw, cSc, vs, ctx.projCols, sel, hasSel) {
		tw.batches++
		return nil
	}
	dst := cSc.ensureDecodeBatch()
	var err error
	tw.sel16Buf, err = decodeWideOrSparse(ctx.e, dst, vs, blockRows, ctx.projCols, sel, hasSel, where, tw.sel16Buf, &cSc.opScratch, &tw.rowsScanned, &tw.batches, &tw.peakRows, &tw.fullColsDecoded,
		func(b *columnbatch.Batch, sel16 []uint16) error {
			return ctx.p.accumulateColumnarSingleRowTextBatch(ctx.sc, b, tw.aggs, tw.extremes, where, &tw.pred, sel16)
		})
	return err
}

func (p *plan) prepareTextAggWorkers(cp *colPlanScratch, sc *fileColumnarScratch, workers int) []colPlanTextAggWorker {
	if cap(cp.textExtremes) < len(p.columns) {
		cp.textExtremes = make([]colPlanTextExtreme, len(p.columns))
	} else {
		cp.textExtremes = cp.textExtremes[:len(p.columns)]
	}
	for i := range cp.textExtremes {
		cp.textExtremes[i].reset()
	}
	sc.aggs = p.resetColumnarAggs(sc.aggs)
	tws := cp.ensureTextAggWorkers(workers)
	for w := range workers {
		tw := &tws[w]
		if cap(tw.extremes) < len(p.columns) {
			tw.extremes = make([]colPlanTextExtreme, len(p.columns))
		} else {
			tw.extremes = tw.extremes[:len(p.columns)]
		}
		for i := range tw.extremes {
			tw.extremes[i].reset()
		}
		tw.aggs = p.resetColumnarAggs(tw.aggs)
		tw.rowsScanned = 0
		tw.batches = 0
		tw.peakRows = 0
		tw.fullColsDecoded = 0
	}
	return tws
}

func (p *plan) mergeTextAggWorkers(cp *colPlanScratch, sc *fileColumnarScratch, tws []colPlanTextAggWorker, workers int, cs *CompressedExecStats) (batches uint64, peakRows int, ok bool) {
	ok = true
	for w := range workers {
		tw := &tws[w]
		batches += tw.batches
		if tw.peakRows > peakRows {
			peakRows = tw.peakRows
		}
		cs.FullColumnsDecoded += tw.fullColsDecoded
		for ci, pc := range p.columns {
			if (pc.agg == aggMin || pc.agg == aggMax) && pc.num < 0 {
				src := &tw.extremes[ci]
				dst := &cp.textExtremes[ci]
				if pc.agg == aggMin && src.hasMin {
					dst.updateMin(src.minBuf)
				} else if pc.agg == aggMax && src.hasMax {
					dst.updateMax(src.maxBuf)
				}
			} else if !sc.aggs[ci].merge(&tw.aggs[ci]) {
				ok = false
			}
		}
	}
	return batches, peakRows, ok
}

func (p *plan) emitTextAggResult(e *Exec, cp *colPlanScratch, sc *fileColumnarScratch) error {
	r := &e.Result
	if err := r.prepare(p, 1); err != nil {
		return err
	}
	for i, pc := range p.columns {
		if (pc.agg == aggMin || pc.agg == aggMax) && pc.num < 0 {
			te := &cp.textExtremes[i]
			if pc.agg == aggMin {
				if !te.hasMin {
					r.Columns[i].Cells[0] = nullCell()
				} else {
					copied := r.fileData.appendBytes(te.minBuf)
					r.Columns[i].Cells[0] = Cell{kind: TypeString, text: byteview.String(copied)}
				}
			} else {
				if !te.hasMax {
					r.Columns[i].Cells[0] = nullCell()
				} else {
					copied := r.fileData.appendBytes(te.maxBuf)
					r.Columns[i].Cells[0] = Cell{kind: TypeString, text: byteview.String(copied)}
				}
			}
			continue
		}
		cell, err := sc.aggs[i].finalizeCell(&e.Workspace, r)
		if err != nil {
			return err
		}
		r.Columns[i].Cells[0] = cell
	}
	return nil
}

func (p *plan) runColumnarSingleRowTextAgg(
	e *Exec,
	snaps []*durable.Snapshot,
	isWide bool,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if p.hasLimit && p.limit == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
		return true, nil
	}
	if handled, err := p.tryRunColumnarSingleRowTextAggVCSD(e, snaps, projCols, preds, hasUnhandled, sc, stats); handled || err != nil {
		return handled, err
	}
	cp := &sc.colPlan
	workers := columnarBlockWorkerCount(stats.Workers, len(snaps), stats.RowsTotal)
	if workers > 64 {
		workers = 64
	}
	tws := p.prepareTextAggWorkers(cp, sc, workers)
	cScs := sc.ensureCompressedWorkers(workers)
	ctx := &cp.textAggCtx
	*ctx = columnarTextAggCtx{
		p: p, e: e, sc: sc, cp: cp, cScs: cScs,
		projCols: projCols, hasUnhandled: hasUnhandled, workers: tws,
	}
	var (
		cs      CompressedExecStats
		scanErr error
	)
	if workers == 1 && len(snaps) == 1 && p.where == nil && len(preds) == 0 && !hasUnhandled {
		sc0 := cScs[0]
		sc0.stripeValidations = 0
		sc0.stripeValidationBytes = 0
		scanErr = snaps[0].ScanColumnarRawStripesInto(&sc0.rawScan, func(v *durable.ColumnarRawBlockView) error {
			if p.canSkipWideBlockForTextExtremes(v.SkipMeta(), sc, projCols, tws[0].extremes) {
				rows := uint64(v.Rows())
				cs.BlocksTotal++
				cs.BlocksSkippedMinMax++
				cs.RowsTotal += rows
				cs.RowsSkipped += rows
				return nil
			}
			stripe, skip, merr := recordAndMaterializeBlock(&cs, sc0, v, preds)
			if merr != nil || skip {
				return merr
			}
			if merr := openStripeOnce(sc0, stripe); merr != nil {
				return merr
			}
			defer sc0.releaseStripe()
			return evalColumnarTextAggBlock(ctx, 0, v.Rows(), &sc0.verified, nil, false, nil)
		})
		cs.StripeValidations = sc0.stripeValidations
		cs.StripeValidationBytes = sc0.stripeValidationBytes
	} else {
		cs, scanErr = scanWideBlocksParallelCtx(snaps, workers, preds, cScs, ctx, evalColumnarTextAggBlock)
	}
	*ctx = columnarTextAggCtx{}
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}
	batches, peakRows, ok := p.mergeTextAggWorkers(cp, sc, tws, workers, &cs)
	if !ok {
		return false, nil
	}
	if err := p.emitTextAggResult(e, cp, sc); err != nil {
		return true, err
	}
	cs.OutputGroups = 1
	e.finishMultiColumnarStats(sc, stats, cs, workers, len(projCols), batches, peakRows)
	return true, nil
}
