package query

import (
	"errors"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

type singleRowAggScanCtx struct {
	p               *plan
	e               *Exec
	sc              *fileColumnarScratch
	ws              []fileColumnarWorker
	projCols        []int
	preds           []CompressedPredicate
	hasUnhandled    bool
	isCountStarOnly bool
	aggSpec         compressedStripeAggSpec
	multiAggSpec    compressedMultiAggSpec
}

type groupedAggScanCtx struct {
	p            *plan
	e            *Exec
	sc           *fileColumnarScratch
	ws           []fileColumnarWorker
	projCols     []int
	hasUnhandled bool
}

type topNScanCtx struct {
	p            *plan
	e            *Exec
	sc           *fileColumnarScratch
	ws           []fileColumnarWorker
	projCols     []int
	orderSlots   []int
	projSlots    []int
	hasUnhandled bool
	unbounded    bool
	k            int
}

type projectionScanCtx struct {
	p            *plan
	e            *Exec
	sc           *fileColumnarScratch
	ws           []fileColumnarWorker
	r            *Result
	projResults  []Result
	projErrs     []error
	projCols     []int
	hasUnhandled bool
	limit        int
	workers      int
	projMatched  atomic.Int64
}

// A compressed scan can skip row evaluation only when it resolved every
// predicate on this block.
func (p *plan) columnarResidual(hasUnhandled bool, residual []CompressedPredicate) *compiledPredicate {
	if hasUnhandled || len(residual) != 0 {
		return p.where
	}
	return nil
}

// decodeSelectedWideChunks decodes only <= 4096-row chunks containing at least
// one row in sel (or all chunks when !hasSel) from an already-verified stripe
// using opScratch so steady-state chunk decodes allocate 0 B/op.
func decodeSelectedWideChunks(
	dst *columnbatch.Batch,
	vs *columnbatch.VerifiedStripe,
	totalRows int,
	projCols []int,
	sel []uint32,
	hasSel bool,
	sel16Buf []uint16,
	opScratch *columnbatch.CompressedOpScratch,
	fn func(b *columnbatch.Batch, sel16 []uint16) error,
) ([]uint16, error) {
	if !hasSel {
		for start := 0; start < totalRows; start += columnbatch.MaxBatchRows {
			chunkRows := min(columnbatch.MaxBatchRows, totalRows-start)
			if err := vs.DecodeWideChunkWithScratchInto(dst, start, chunkRows, projCols, opScratch); err != nil {
				return sel16Buf, err
			}
			if err := fn(dst, nil); err != nil {
				return sel16Buf, err
			}
		}
		return sel16Buf, nil
	}
	si := 0
	for si < len(sel) {
		chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
		chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, totalRows)
		chunkRows := chunkEnd - chunkStart
		if err := vs.DecodeWideChunkWithScratchInto(dst, chunkStart, chunkRows, projCols, opScratch); err != nil {
			return sel16Buf, err
		}
		sel16Buf = sel16Buf[:0]
		for si < len(sel) && int(sel[si]) < chunkEnd {
			sel16Buf = append(sel16Buf, uint16(int(sel[si])-chunkStart))
			si++
		}
		if len(sel16Buf) == 0 {
			continue
		}
		if err := fn(dst, sel16Buf); err != nil {
			return sel16Buf, err
		}
	}
	return sel16Buf, nil
}

func columnarWorkerCount(want, numSnaps int) int {
	if want < 1 || numSnaps <= 1 {
		return 1
	}
	return min(want, numSnaps)
}

func columnarBlockWorkerCount(want, numSnaps int, rows uint64) int {
	if want <= 1 {
		return 1
	}
	if numSnaps > 1 {
		return min(want, numSnaps)
	}
	if rows <= 65536 {
		return 1
	}
	return want
}

func decodeWideOrSparse(
	e *Exec,
	dst *columnbatch.Batch,
	vs *columnbatch.VerifiedStripe,
	totalRows int,
	projCols []int,
	sel []uint32,
	hasSel bool,
	where *compiledPredicate,
	sel16Buf []uint16,
	opScratch *columnbatch.CompressedOpScratch,
	rowsScanned, batches *uint64,
	peakRows *int,
	fullColsDecoded *uint64,
	fn func(b *columnbatch.Batch, sel16 []uint16) error,
) ([]uint16, error) {
	if hasSel && shouldSparseDecode(totalRows, len(sel)) && where == nil {
		if err := vs.DecodeSelectedRowsInto(dst, sel, projCols, opScratch); err != nil {
			return sel16Buf, err
		}
		if rowsScanned != nil {
			if ok, err := e.Workspace.acceptColumnarBatch(dst.Rows, rowsScanned, batches, peakRows); !ok {
				return sel16Buf, err
			}
		}
		return sel16Buf, fn(dst, nil)
	}
	decodedChunk := false
	return decodeSelectedWideChunks(dst, vs, totalRows, projCols, sel, hasSel, sel16Buf, opScratch,
		func(b *columnbatch.Batch, sel16 []uint16) error {
			if !decodedChunk && fullColsDecoded != nil {
				decodedChunk = true
				*fullColsDecoded += uint64(len(projCols))
			}
			if rowsScanned != nil {
				if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, rowsScanned, batches, peakRows); !ok {
					return err
				}
			}
			return fn(b, sel16)
		})
}

func (p *plan) mergeColumnarWorkerAggs(sc *fileColumnarScratch, ws []fileColumnarWorker, workers int) bool {
	for w := 0; w < workers; w++ {
		for ci := range p.columns {
			if !sc.aggs[ci].merge(&ws[w].aggs[ci]) {
				return false
			}
		}
	}
	return true
}

func evalSingleRowAggFallback(
	ctx *singleRowAggScanCtx,
	ww *fileColumnarWorker,
	vs *columnbatch.VerifiedStripe,
	blockRows int,
	sel []uint32,
	hasSel bool,
	residual []CompressedPredicate,
) error {
	if !ctx.hasUnhandled && len(residual) == 0 {
		okDirect, derr := ctx.p.tryEvalCompressedDirectScalarAgg(ctx.sc, vs, blockRows, ctx.projCols, sel, hasSel, ww)
		if derr != nil {
			return derr
		}
		if okDirect {
			return nil
		}
	}
	dst := ww.cSc.ensureDecodeBatch()
	where := ctx.p.columnarResidual(ctx.hasUnhandled, residual)
	var err error
	ww.sel16Buf, err = decodeWideOrSparse(ctx.e, dst, vs, blockRows, ctx.projCols, sel, hasSel, where, ww.sel16Buf, &ww.cSc.opScratch, &ww.rowsScanned, &ww.batches, &ww.peakRows, &ww.fullColsDecoded,
		func(b *columnbatch.Batch, sel16 []uint16) error {
			return ctx.p.accumulateColumnarSingleRowBatch(ctx.sc, b, ww.aggs, where, &ww.pred, sel16)
		})
	return err
}

func evalSingleRowAggJITBlock(ctx *singleRowAggScanCtx, wIdx int, blockRows int, stripe []byte, jitSc *compressedStripeJITScratch) error {
	ww := &ctx.ws[wIdx]
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	if err := openStripeOnce(&ww.cSc, stripe); err != nil {
		return err
	}
	defer ww.cSc.releaseStripe()
	defer clear(jitSc.in.CompressedCols[:ctx.aggSpec.nCols])
	vs := &ww.cSc.verified
	strat := chooseScalarAggStrategy(vs, ctx.aggSpec.physCols[:ctx.aggSpec.nCols], blockRows, ctx.p.where != nil, ctx.aggSpec.hasSumOrAvg, true)
	if strat == aggStrategyDirect && !ctx.hasUnhandled {
		if ctx.p.where == nil {
			okDirect, derr := ctx.p.tryEvalCompressedDirectScalarAgg(ctx.sc, vs, blockRows, ctx.projCols, nil, false, ww)
			if derr != nil {
				return derr
			}
			if okDirect {
				ww.rowsMatched += uint64(blockRows)
				return nil
			}
		}
	} else if strat == aggStrategyJIT {
		if matched, ok, jerr := tryEvalCompressedStripeAggJIT(&ctx.aggSpec, vs, blockRows, ww, jitSc); jerr != nil {
			return jerr
		} else if ok {
			ww.jitHits++
			ww.rowsMatched += matched
			return nil
		}
		ww.jitDeclines++
	} else {
		ww.jitDeclines++
	}
	sel, hasSel, residual, matched, merr := evalStripePreds(vs, blockRows, ctx.preds, &ww.cSc)
	if merr != nil || (hasSel && len(sel) == 0) {
		return merr
	}
	ww.rowsMatched += matched
	return evalSingleRowAggFallback(ctx, ww, vs, blockRows, sel, hasSel, residual)
}

func evalSingleRowMultiAggJITBlock(ctx *singleRowAggScanCtx, wIdx int, blockRows int, stripe []byte, mSc *compressedMultiAggScratch) error {
	ww := &ctx.ws[wIdx]
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	if err := openStripeOnce(&ww.cSc, stripe); err != nil {
		return err
	}
	defer ww.cSc.releaseStripe()
	defer clear(mSc.in.CompressedCols[:ctx.multiAggSpec.nCols])
	vs := &ww.cSc.verified
	hasSumOrAvg := false
	for ti := range ctx.multiAggSpec.nTargets {
		if ctx.multiAggSpec.targetSumAvg[ti] {
			hasSumOrAvg = true
			break
		}
	}
	strat := chooseScalarAggStrategy(vs, ctx.multiAggSpec.physCols[:ctx.multiAggSpec.nCols], blockRows, ctx.p.where != nil, hasSumOrAvg, true)
	if strat == aggStrategyDirect && !ctx.hasUnhandled && ctx.p.where == nil {
		okDirect, derr := ctx.p.tryEvalCompressedDirectScalarAgg(ctx.sc, vs, blockRows, ctx.projCols, nil, false, ww)
		if derr != nil {
			return derr
		}
		if okDirect {
			ww.rowsMatched += uint64(blockRows)
			return nil
		}
	} else if strat == aggStrategyJIT {
		if matched, ok, jerr := tryEvalCompressedStripeMultiAggJIT(&ctx.multiAggSpec, vs, blockRows, ww, mSc); jerr != nil {
			return jerr
		} else if ok {
			ww.jitHits++
			ww.rowsMatched += matched
			return nil
		}
		ww.jitDeclines++
	} else {
		ww.jitDeclines++
	}
	sel, hasSel, residual, matched, merr := evalStripePreds(vs, blockRows, ctx.preds, &ww.cSc)
	if merr != nil || (hasSel && len(sel) == 0) {
		return merr
	}
	ww.rowsMatched += matched
	return evalSingleRowAggFallback(ctx, ww, vs, blockRows, sel, hasSel, residual)
}

func evalSingleRowGeneralBlock(rawCtx any, wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	ctx := rawCtx.(*singleRowAggScanCtx)
	ww := &ctx.ws[wIdx]
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	// Zero-decompression COUNT(*) fast path: 0 columns decoded!
	if ctx.isCountStarOnly && !ctx.hasUnhandled && len(residual) == 0 {
		matched := int64(blockRows)
		if hasSel {
			matched = int64(len(sel))
		}
		for ci := range ctx.p.columns {
			ww.aggs[ci].count += matched
		}
		ww.directEncodedAggStripes++
		ww.batches++
		return nil
	}
	return evalSingleRowAggFallback(ctx, ww, vs, blockRows, sel, hasSel, residual)
}

func collectSingleRowAggStats(cs *CompressedExecStats, ws []fileColumnarWorker, workers int, includeJIT bool) {
	for w := range workers {
		if includeJIT {
			cs.RowsMatched += ws[w].rowsMatched
			cs.StripeValidations += ws[w].cSc.stripeValidations
			cs.StripeValidationBytes += ws[w].cSc.stripeValidationBytes
			cs.JITHits += ws[w].jitHits
			cs.JITDeclines += ws[w].jitDeclines
		}
		cs.DirectEncodedAggStripes += ws[w].directEncodedAggStripes
		cs.NumericValuesUnpacked += ws[w].numericUnpacked
		cs.FullColumnsDecoded += ws[w].fullColsDecoded
		cs.DictEntriesEvaluated += ws[w].dictEntriesEval
	}
	cs.OutputGroups = 1
}

func (p *plan) runMultiColumnarSingleRowAgg(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if handled, usedCols, err := p.prepareSingleRowAggShortcut(e, len(projCols), stats.RowsTotal); handled {
		if err != nil {
			return true, err
		}
		e.finishMultiColumnarStats(sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, usedCols, 0, 0)
		return true, nil
	}

	if len(snaps) == 1 {
		if handled, err := p.tryRunFileColumnarFilterAggJIT(e, snaps[0], projCols, sc, stats); handled || err != nil {
			return handled, err
		}
		if !sc.singleSnapWide && p.where != nil {
			if handled, err := p.tryRunFileColumnarMultiAggJIT(e, snaps[0], projCols, sc, stats); handled || err != nil {
				return handled, err
			}
		}
	}

	sc.aggs = p.resetColumnarAggs(sc.aggs)

	workers := columnarBlockWorkerCount(stats.Workers, len(snaps), stats.RowsTotal)
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	resetColumnarWorkerStats(ws)
	for w := 0; w < workers; w++ {
		ws[w].aggs = p.resetColumnarAggs(ws[w].aggs)
	}

	isCountStarOnly := p.allColumnarCountStar()
	ctx := &sc.singleRowCtx
	ctx.p = p
	ctx.e = e
	ctx.sc = sc
	ctx.ws = ws
	ctx.projCols = projCols
	ctx.preds = preds
	ctx.hasUnhandled = hasUnhandled
	ctx.isCountStarOnly = isCountStarOnly

	var (
		cs         CompressedExecStats
		scanErr    error
		includeJIT bool
	)
	if !isCountStarOnly {
		if spec, ok := p.matchCompressedStripeAgg(sc, projCols); ok {
			ctx.aggSpec = spec
			cs, scanErr = scanWideBlocksForAggJITCtx(snaps, workers, preds, cScs, ctx, evalSingleRowAggJITBlock)
			includeJIT = true
		} else if mspec, ok := p.matchCompressedStripeMultiAgg(sc, projCols); ok {
			ctx.multiAggSpec = mspec
			cs, scanErr = scanWideBlocksForMultiAggJITCtx(snaps, workers, preds, cScs, ctx, evalSingleRowMultiAggJITBlock)
			includeJIT = true
		} else {
			cs, scanErr = scanWideBlocksParallelCtx(snaps, workers, preds, cScs, ctx, evalSingleRowGeneralBlock)
		}
	} else {
		cs, scanErr = scanWideBlocksParallelCtx(snaps, workers, preds, cScs, ctx, evalSingleRowGeneralBlock)
	}
	sc.singleRowCtx = singleRowAggScanCtx{}
	if scanErr != nil {
		return columnarScanErr(scanErr)
	}
	collectSingleRowAggStats(&cs, ws, workers, includeJIT)

	_, totalBatches, peakRows := sumColumnarWorkerStats(ws)
	if !p.mergeColumnarWorkerAggs(sc, ws, workers) {
		return false, nil
	}

	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}
	e.finishMultiColumnarStats(sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
	return true, nil
}

func evalGroupedAggBlock(rawCtx any, wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	ctx := rawCtx.(*groupedAggScanCtx)
	ww := &ctx.ws[wIdx]
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	if ctx.p.tryEvalCompressedDenseFORGroupAgg(ctx.sc, vs, blockRows, ctx.projCols, sel, hasSel, ctx.hasUnhandled, residual, ww) {
		ww.directEncodedAggStripes++
		return nil
	}
	if !ctx.hasUnhandled && len(residual) == 0 {
		okDict, derr := ctx.p.tryEvalCompressedEncodedDictGroupAgg(ctx.sc, vs, blockRows, ctx.projCols, sel, hasSel, ww)
		if derr != nil {
			return derr
		}
		if okDict {
			return nil
		}
	}
	dst := ww.cSc.ensureDecodeBatch()
	where := ctx.p.columnarResidual(ctx.hasUnhandled, residual)
	var err error
	ww.sel16Buf, err = decodeWideOrSparse(ctx.e, dst, vs, blockRows, ctx.projCols, sel, hasSel, where, ww.sel16Buf, &ww.cSc.opScratch, &ww.rowsScanned, &ww.batches, &ww.peakRows, &ww.fullColsDecoded,
		func(b *columnbatch.Batch, sel16 []uint16) error {
			return ctx.p.processColumnarGroupBatch(ctx.sc, b, &ww.groups, where, &ww.pred, sel16, &ww.hashes, &ww.aggOps)
		})
	return err
}

func (p *plan) runMultiColumnarGroupedAgg(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if len(snaps) == 1 {
		if handled, err := p.tryRunFileColumnarDenseInt64Group(e, snaps[0], projCols, sc, stats); handled || err != nil {
			return handled, err
		}
		if len(preds) == 0 && !hasUnhandled {
			if handled, err := p.tryRunColumnarGroupByBytesVCSD(e, snaps[0], projCols, sc, stats); handled || err != nil {
				return handled, err
			}
		}
	}

	sc.groups.reset()

	workers := columnarBlockWorkerCount(stats.Workers, len(snaps), stats.RowsTotal)
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	resetColumnarWorkerStats(ws)
	for w := 0; w < workers; w++ {
		ws[w].groups.reset()
	}

	ctx := &sc.groupedCtx
	ctx.p = p
	ctx.e = e
	ctx.sc = sc
	ctx.ws = ws
	ctx.projCols = projCols
	ctx.hasUnhandled = hasUnhandled
	cs, scanErr := scanWideBlocksParallelCtx(snaps, workers, preds, cScs, ctx, evalGroupedAggBlock)
	sc.groupedCtx = groupedAggScanCtx{}
	if scanErr != nil {
		return columnarScanErr(scanErr)
	}
	for w := range workers {
		cs.DirectEncodedAggStripes += ws[w].directEncodedAggStripes
		cs.NumericValuesUnpacked += ws[w].numericUnpacked
		cs.FullColumnsDecoded += ws[w].fullColsDecoded
		cs.DictEntriesEvaluated += ws[w].dictEntriesEval
	}

	_, totalBatches, peakRows := sumColumnarWorkerStats(ws)

	handled, err := p.mergeAndMaterializeColumnarGroups(e, sc, ws, workers)
	if !handled || err != nil {
		return handled, err
	}
	cs.OutputGroups = uint64(e.Result.RowCount)
	e.finishMultiColumnarStats(sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
	return true, nil
}

// Both scan modes bind once per query. The executor owns the slots, and all
// parallel readers finish before the next binding can replace them.
func (p *plan) fillTopNSlots(sc *fileColumnarScratch) (orderSlots, projSlots []int) {
	n := len(p.order) + len(p.columns)
	buf := sc.slotBuf[:]
	if n > len(buf) {
		sc.extraSlots = resetSliceCap(sc.extraSlots, n)
		buf = sc.extraSlots
	}
	orderSlots = buf[:len(p.order):len(p.order)]
	for i, o := range p.order {
		orderSlots[i] = sc.valToBatch[o.value]
	}
	projSlots = buf[len(p.order):n:n]
	for i, pc := range p.columns {
		projSlots[i] = sc.valToBatch[pc.value]
	}
	return orderSlots, projSlots
}

func hasDynamicCol(b *columnbatch.Batch, slots []int) bool {
	for _, s := range slots {
		if s >= 0 && b.Cols[s].Type == columnbatch.TypeDynamic {
			return true
		}
	}
	return false
}

func hasDynamicTopNCol(b *columnbatch.Batch, orderSlots, projSlots []int) bool {
	return hasDynamicCol(b, orderSlots) || hasDynamicCol(b, projSlots)
}

func evalTopNBlock(rawCtx any, wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	ctx := rawCtx.(*topNScanCtx)
	ww := &ctx.ws[wIdx]
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	where := ctx.p.columnarResidual(ctx.hasUnhandled, residual)
	if !ctx.unbounded && where == nil {
		handled, terr := ctx.p.tryEvalCompressedStripeTopN(
			ctx.e, ctx.sc, vs, blockRows, ctx.projCols, ctx.orderSlots, ctx.projSlots,
			sel, hasSel, where, ctx.k, ww,
		)
		if terr != nil {
			return terr
		}
		if handled {
			return nil
		}
	}
	dst := ww.cSc.ensureDecodeBatch()
	var err error
	ww.sel16Buf, err = decodeWideOrSparse(ctx.e, dst, vs, blockRows, ctx.projCols, sel, hasSel, where, ww.sel16Buf, &ww.cSc.opScratch, &ww.rowsScanned, &ww.batches, &ww.peakRows, &ww.fullColsDecoded,
		func(b *columnbatch.Batch, sel16 []uint16) error {
			if hasDynamicTopNCol(b, ctx.orderSlots, ctx.projSlots) {
				return errColumnarNeedFallback
			}
			sel16, active, ferr := where.filterColumnar(b, ctx.sc.valToBatch, sel16, &ww.pred)
			if ferr != nil || active == 0 {
				return ferr
			}
			for idx := 0; idx < active; idx++ {
				row := idx
				if sel16 != nil {
					row = int(sel16[idx])
				}
				if ctx.unbounded {
					if ww.topN.count >= maxUnboundedOrderRows {
						return errColumnarNeedFallback
					}
					ww.topN.pushFromBatch(b, row, ctx.orderSlots, ctx.projSlots)
				} else if ww.topN.count < ctx.k || rowBeatsHeapRoot(b, row, &ww.topN, ctx.orderSlots, 0) {
					ww.topN.pushFromBatch(b, row, ctx.orderSlots, ctx.projSlots)
				}
			}
			return nil
		})
	return err
}

func (p *plan) runMultiColumnarTopN(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	unbounded := !p.hasLimit
	k := p.limit
	if unbounded {
		k = maxUnboundedOrderRows
	} else if k == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		e.finishMultiColumnarStats(sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, len(projCols), 0, 0)
		return true, nil
	}
	if !p.columnarTopNEligible() {
		return false, nil
	}
	if len(snaps) == 1 && !unbounded && p.where == nil && len(preds) == 0 && !hasUnhandled && len(p.order) == 1 {
		if handled, err := p.tryRunColumnarDynamicTopK(e, snaps[0], projCols, sc, stats); handled || err != nil {
			return handled, err
		}
	}
	ctx := &sc.topNCtx
	orderSlots, projSlots := p.fillTopNSlots(sc)

	workers := columnarBlockWorkerCount(stats.Workers, len(snaps), stats.RowsTotal)
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	resetColumnarWorkerStats(ws)
	for w := 0; w < workers; w++ {
		ws[w].topN.reset(k, p.order, len(p.columns))
	}

	ctx.p = p
	ctx.e = e
	ctx.sc = sc
	ctx.ws = ws
	ctx.projCols = projCols
	ctx.orderSlots = orderSlots
	ctx.projSlots = projSlots
	ctx.hasUnhandled = hasUnhandled
	ctx.unbounded = unbounded
	ctx.k = k

	var (
		cs      CompressedExecStats
		scanErr error
	)
	if workers == 1 && len(snaps) == 1 && !unbounded && len(p.order) == 1 && orderSlots[0] >= 0 && orderSlots[0] < len(projCols) {
		orderPhysCol := projCols[orderSlots[0]]
		orderDir := p.order[0].dir
		ww := &ws[0]
		sc0 := cScs[0]
		sc0.stripeValidations = 0
		sc0.stripeValidationBytes = 0
		scanErr = snaps[0].ScanColumnarRawStripesInto(&sc0.rawScan, func(v *durable.ColumnarRawBlockView) error {
			if canSkipWideBlockForTopK(v.SkipMeta(), orderPhysCol, &ww.topN, k, orderDir) {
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
			vs := &sc0.verified
			sel, hasSel, residual, matched, merr := evalStripePreds(vs, v.Rows(), preds, sc0)
			if merr != nil || (hasSel && len(sel) == 0) {
				return merr
			}
			cs.RowsMatched += matched
			return evalTopNBlock(ctx, 0, v.Rows(), vs, sel, hasSel, residual)
		})
		cs.StripeValidations = sc0.stripeValidations
		cs.StripeValidationBytes = sc0.stripeValidationBytes
	} else {
		cs, scanErr = scanWideBlocksParallelCtx(snaps, workers, preds, cScs, ctx, evalTopNBlock)
	}
	sc.topNCtx = topNScanCtx{}
	if scanErr != nil {
		return columnarScanErr(scanErr)
	}
	for w := range workers {
		cs.DirectEncodedAggStripes += ws[w].directEncodedAggStripes
		cs.NumericValuesUnpacked += ws[w].numericUnpacked
		cs.FullColumnsDecoded += ws[w].fullColsDecoded
		cs.DictEntriesEvaluated += ws[w].dictEntriesEval
	}

	h := &ws[0].topN
	totalBatches, peakRows, ok := mergeTopNWorkers(h, ws, unbounded)
	if !ok {
		return false, nil
	}

	outRows := len(h.slots)
	sc.groupOrder = resize(sc.groupOrder, outRows)
	copy(sc.groupOrder, h.slots)
	if _, err := p.emitColumnarTopNWinners(e, h, sc.groupOrder); err != nil {
		return true, err
	}
	e.finishMultiColumnarStats(sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
	return true, nil
}

func (p *plan) appendColumnarBatchWorker(
	r *Result, b *columnbatch.Batch, valToBatch []int, pred *columnarPredScratch,
	where *compiledPredicate, sel []uint16, limit int, checkBudget bool,
) (int, error) {
	sel, addCount, err := where.filterColumnar(b, valToBatch, sel, pred)
	if err != nil || addCount == 0 {
		return 0, err
	}
	if limit >= 0 && r.RowCount+addCount > limit {
		addCount = limit - r.RowCount
	}
	if checkBudget {
		if err := r.admitResultShape(len(p.columns), r.RowCount+addCount); err != nil {
			return 0, err
		}
	}
	for _, pc := range p.columns {
		if pc.value < 0 {
			return 0, errColumnarNeedFallback
		}
		slot := valToBatch[pc.value]
		if slot >= 0 && b.Cols[slot].Type == columnbatch.TypeDynamic {
			return 0, errColumnarNeedFallback
		}
	}
	for ci, pc := range p.columns {
		slot := valToBatch[pc.value]
		dst := slices.Grow(r.Columns[ci].Cells, addCount)
		if slot < 0 {
			for range addCount {
				dst = append(dst, nullCell())
			}
			r.Columns[ci].Cells = dst
			continue
		}
		col := &b.Cols[slot]
		if sel != nil {
			for k := range addCount {
				dst = append(dst, columnarCellAt(col, int(sel[k]), r))
			}
		} else {
			for k := range addCount {
				dst = append(dst, columnarCellAt(col, k, r))
			}
		}
		r.Columns[ci].Cells = dst
	}
	r.RowCount += addCount
	if limit >= 0 && r.RowCount >= limit {
		return addCount, errStopColumnarScan
	}
	return addCount, nil
}

func mergeProjectionWorkers(r *Result, numCols, limit int, projResults []Result, workers int) error {
	for w := range workers {
		src := &projResults[w]
		if src.RowCount == 0 {
			continue
		}
		addCount := src.RowCount
		if limit >= 0 {
			rem := limit - r.RowCount
			if rem <= 0 {
				return nil
			}
			if addCount > rem {
				addCount = rem
			}
		}
		if err := r.admitResultShape(numCols, r.RowCount+addCount); err != nil {
			return err
		}
		for ci := range numCols {
			srcCells := src.Columns[ci].Cells[:addCount]
			dst := slices.Grow(r.Columns[ci].Cells, addCount)
			for _, cell := range srcCells {
				if cell.kind == TypeString && len(cell.text) > 0 {
					copied := r.fileData.appendBytes(byteview.Bytes(cell.text))
					cell.text = byteview.String(copied)
				} else if len(cell.raw) > 0 {
					cell.raw = r.fileData.appendBytes(cell.raw)
				}
				dst = append(dst, cell)
			}
			r.Columns[ci].Cells = dst
		}
		r.RowCount += addCount
	}
	return nil
}

func evalProjectionBlock(rawCtx any, wIdx int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	ctx := rawCtx.(*projectionScanCtx)
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		if ctx.workers > 1 {
			ctx.projErrs[wIdx] = err
		}
		return err
	}
	if ctx.workers > 1 && ctx.limit >= 0 && ctx.projMatched.Load() >= int64(ctx.limit) {
		return errStopColumnarScan
	}
	ww := &ctx.ws[wIdx]
	cSc := &ww.cSc
	dst := cSc.ensureDecodeBatch()
	where := ctx.p.columnarResidual(ctx.hasUnhandled, residual)
	target := ctx.r
	checkBudget := true
	if ctx.workers > 1 {
		target = &ctx.projResults[wIdx]
		checkBudget = false
	}
	appendBatch := func(b *columnbatch.Batch, sel16 []uint16) error {
		added, perr := ctx.p.appendColumnarBatchWorker(target, b, ctx.sc.valToBatch, &ww.pred, where, sel16, ctx.limit, checkBudget)
		if ctx.workers > 1 && added > 0 && ctx.limit >= 0 {
			if ctx.projMatched.Add(int64(added)) >= int64(ctx.limit) && perr == nil {
				return errStopColumnarScan
			}
		}
		if ctx.workers > 1 && perr != nil && !errors.Is(perr, errStopColumnarScan) {
			ctx.projErrs[wIdx] = perr
		}
		return perr
	}
	if hasSel && shouldSparseDecode(v.Rows(), len(sel)) && where == nil && ctx.limit >= 0 && target.RowCount+len(sel) > ctx.limit {
		if derr := vs.DecodeSelectedRowsInto(dst, sel[:ctx.limit-target.RowCount], ctx.projCols, &cSc.opScratch); derr != nil {
			if ctx.workers > 1 {
				ctx.projErrs[wIdx] = derr
			}
			return derr
		}
		if ok, aerr := ctx.e.Workspace.acceptColumnarBatch(dst.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
			if ctx.workers > 1 && aerr != nil {
				ctx.projErrs[wIdx] = aerr
			}
			return aerr
		}
		return appendBatch(dst, nil)
	}
	if !hasSel && where == nil && ctx.limit >= 0 {
		totalRows := v.Rows()
		decodedChunk := false
		for start := 0; start < totalRows; start += columnbatch.MaxBatchRows {
			rem := ctx.limit - target.RowCount
			if ctx.workers > 1 {
				if gRem := ctx.limit - int(ctx.projMatched.Load()); gRem < rem {
					rem = gRem
				}
			}
			if rem <= 0 {
				return errStopColumnarScan
			}
			chunkRows := min(columnbatch.MaxBatchRows, totalRows-start, rem)
			if derr := vs.DecodeWideChunkWithScratchInto(dst, start, chunkRows, ctx.projCols, &cSc.opScratch); derr != nil {
				if ctx.workers > 1 {
					ctx.projErrs[wIdx] = derr
				}
				return derr
			}
			if !decodedChunk {
				decodedChunk = true
				ww.fullColsDecoded += uint64(len(ctx.projCols))
			}
			if ok, aerr := ctx.e.Workspace.acceptColumnarBatch(dst.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
				if ctx.workers > 1 && aerr != nil {
					ctx.projErrs[wIdx] = aerr
				}
				return aerr
			}
			if perr := appendBatch(dst, nil); perr != nil {
				return perr
			}
		}
		return nil
	}
	var err error
	ww.sel16Buf, err = decodeWideOrSparse(ctx.e, dst, vs, v.Rows(), ctx.projCols, sel, hasSel, where, ww.sel16Buf, &cSc.opScratch, &ww.rowsScanned, &ww.batches, &ww.peakRows, &ww.fullColsDecoded, appendBatch)
	if ctx.workers > 1 && err != nil && !errors.Is(err, errStopColumnarScan) {
		ctx.projErrs[wIdx] = err
	}
	return err
}

func (p *plan) runMultiColumnarProjection(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	r := &e.Result
	if err := r.prepare(p, 0); err != nil {
		return true, err
	}

	limit := -1
	if p.hasLimit {
		limit = p.limit
		if limit == 0 {
			e.finishMultiColumnarStats(sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, len(projCols), 0, 0)
			return true, nil
		}
	}

	workers := columnarBlockWorkerCount(stats.Workers, len(snaps), stats.RowsTotal)
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	resetColumnarWorkerStats(ws)

	coord := cScs[0]
	var projResults []Result
	var projErrs []error
	if workers > 1 {
		if cap(coord.projResults) < workers {
			grown := make([]Result, workers)
			copy(grown, coord.projResults)
			coord.projResults = grown
		}
		projResults = coord.projResults[:workers]
		numCols := len(p.columns)
		for w := range workers {
			pr := &projResults[w]
			if cap(pr.Columns) < numCols {
				pr.Columns = make([]ResultColumn, numCols)
			} else {
				pr.Columns = pr.Columns[:numCols]
			}
			for ci := range numCols {
				pr.Columns[ci].Cells = pr.Columns[ci].Cells[:0]
			}
			pr.RowCount = 0
			pr.fileData.reset()
			pr.resultRowsLimit = -1
			pr.resultBytesLimit = -1
			pr.rootIntermediateActive = false
		}
		if cap(coord.parErrs) < workers {
			coord.parErrs = make([]error, workers)
		}
		projErrs = coord.parErrs[:workers]
		clear(projErrs)
	}

	ctx := &sc.projCtx
	ctx.p = p
	ctx.e = e
	ctx.sc = sc
	ctx.ws = ws
	ctx.r = r
	ctx.projResults = projResults
	ctx.projErrs = projErrs
	ctx.projCols = projCols
	ctx.hasUnhandled = hasUnhandled
	ctx.limit = limit
	ctx.workers = workers
	ctx.projMatched.Store(0)

	cs, scanErr := scanWideSnapshotsParallelRawCtx(snaps, workers, preds, cScs, ctx, evalProjectionBlock)
	if workers > 1 {
		if errors.Is(scanErr, errStopColumnarScan) {
			for w := range workers {
				if projErrs[w] != nil {
					scanErr = projErrs[w]
					break
				}
			}
		}
		clear(projErrs)
	}
	sc.projCtx = projectionScanCtx{}
	for w := range workers {
		cs.FullColumnsDecoded += ws[w].fullColsDecoded
	}
	_, totalBatches, peakRows := sumColumnarWorkerStats(ws)
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil && !errors.Is(scanErr, errStopColumnarScan) {
		return true, scanErr
	}
	if workers > 1 {
		if merr := mergeProjectionWorkers(r, len(p.columns), limit, projResults, workers); merr != nil {
			return true, merr
		}
	}
	stats.ProjectedRows = uint64(r.RowCount)
	e.finishMultiColumnarStats(sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
	return true, nil
}

// runMultiColumnarFallback handles plans declined by the direct fast path
// (e.g., complex OR/expression GROUP BY, computed ORDER BY, UDFs, TypeDynamic).
// It STILL performs WSK1/VTT1 block skip pruning and zero-decompression WHERE
// evaluation FIRST, late-materializing only surviving rows into fallbackSeg!
func (p *plan) runMultiColumnarFallback(
	e *Exec,
	snaps []*durable.Snapshot,
	colNames []string,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) error {
	_ = hasUnhandled
	sc.fallbackSeg.Reset()
	var allColsBuf [64]int
	allCols := allColsBuf[:]
	if len(colNames) > len(allCols) {
		sc.extraSlots = resetSliceCap(sc.extraSlots, len(colNames))
		allCols = sc.extraSlots
	}
	allCols = allCols[:len(colNames)]
	for i := range allCols {
		allCols[i] = i
	}
	var batches uint64
	var peakRows int
	var fullColsDecoded uint64
	cScs := sc.ensureCompressedWorkers(1)
	cs, scanErr := scanWideSnapshotsParallel(snaps, 1, preds, cScs,
		func(_ int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, _ []CompressedPredicate) error {
			if err := e.Workspace.cancel.err(); err != nil {
				return err
			}
			dst := cScs[0].ensureDecodeBatch()
			cols := allCols
			if len(cols) == 0 {
				cols = nil
			}
			var err error
			sc.sel16Buf, err = decodeWideOrSparse(e, dst, vs, v.Rows(), cols, sel, hasSel, nil, sc.sel16Buf, &cScs[0].opScratch, nil, nil, nil, &fullColsDecoded,
				func(b *columnbatch.Batch, sel16 []uint16) error {
					batches++
					peakRows = max(peakRows, b.Rows)
					var aerr error
					sc.rowJSON, aerr = appendColumnarFallbackRows(&sc.fallbackSeg, sc.rowJSON, b, sel16)
					return aerr
				})
			return err
		})
	cs.FullColumnsDecoded += fullColsDecoded
	if scanErr != nil {
		return scanErr
	}
	if err := p.runInto(&e.Result, &sc.fallbackSeg, &e.Workspace, e.Options.Workers); err != nil {
		return err
	}
	e.finishMultiColumnarStats(sc, stats, cs, 1, len(allCols), batches, peakRows)
	return nil
}
