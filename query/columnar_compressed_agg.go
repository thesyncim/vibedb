package query

import (
	"errors"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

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
	if !isCountStarOnly {
		if spec, ok := p.matchCompressedStripeAgg(sc, projCols); ok {
			cs, scanErr := scanWideBlocksForAggJIT(snaps, workers, preds, cScs,
				func(wIdx int, blockRows int, stripe []byte, jitSc *compressedStripeJITScratch) error {
					ww := &ws[wIdx]
					if err := e.Workspace.cancel.err(); err != nil {
						return err
					}
					if err := openStripeOnce(&ww.cSc, stripe); err != nil {
						return err
					}
					vs := &ww.cSc.verified
					strat := chooseScalarAggStrategy(vs, spec.physCols[:spec.nCols], blockRows, p.where != nil, spec.hasSumOrAvg, true)
					if strat == aggStrategyDirect && !hasUnhandled {
						if p.where == nil {
							okDirect, derr := p.tryEvalCompressedDirectScalarAgg(sc, vs, blockRows, projCols, nil, false, ww)
							if derr != nil {
								return derr
							}
							if okDirect {
								ww.rowsMatched += uint64(blockRows)
								return nil
							}
						}
					} else if strat == aggStrategyJIT {
						if matched, ok, jerr := tryEvalCompressedStripeAggJIT(&spec, vs, blockRows, ww, jitSc); jerr != nil {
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
					sel, hasSel, residual, matched, merr := evalStripePreds(vs, blockRows, preds, &ww.cSc)
					if merr != nil || (hasSel && len(sel) == 0) {
						return merr
					}
					ww.rowsMatched += matched
					if !hasUnhandled && len(residual) == 0 {
						okDirect, derr := p.tryEvalCompressedDirectScalarAgg(sc, vs, blockRows, projCols, sel, hasSel, ww)
						if derr != nil {
							return derr
						}
						if okDirect {
							return nil
						}
					}
					dst := ww.cSc.ensureDecodeBatch()
					where := p.columnarResidual(hasUnhandled, residual)
					var err error
					ww.sel16Buf, err = decodeWideOrSparse(e, dst, vs, blockRows, projCols, sel, hasSel, where, ww.sel16Buf, &ww.cSc.opScratch, &ww.rowsScanned, &ww.batches, &ww.peakRows, &ww.fullColsDecoded,
						func(b *columnbatch.Batch, sel16 []uint16) error {
							return p.accumulateColumnarSingleRowBatch(sc, b, ww.aggs, where, &ww.pred, sel16)
						})
					return err
				})
			if scanErr != nil {
				return columnarScanErr(scanErr)
			}
			for w := range workers {
				cs.RowsMatched += ws[w].rowsMatched
				cs.StripeValidations += ws[w].cSc.stripeValidations
				cs.StripeValidationBytes += ws[w].cSc.stripeValidationBytes
				cs.JITHits += ws[w].jitHits
				cs.JITDeclines += ws[w].jitDeclines
				cs.DirectEncodedAggStripes += ws[w].directEncodedAggStripes
				cs.NumericValuesUnpacked += ws[w].numericUnpacked
				cs.FullColumnsDecoded += ws[w].fullColsDecoded
				cs.DictEntriesEvaluated += ws[w].dictEntriesEval
			}
			cs.OutputGroups = 1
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
		if mspec, ok := p.matchCompressedStripeMultiAgg(sc, projCols); ok {
			cs, scanErr := scanWideBlocksForMultiAggJIT(snaps, workers, preds, cScs,
				func(wIdx int, blockRows int, stripe []byte, mSc *compressedMultiAggScratch) error {
					ww := &ws[wIdx]
					if err := e.Workspace.cancel.err(); err != nil {
						return err
					}
					if err := openStripeOnce(&ww.cSc, stripe); err != nil {
						return err
					}
					vs := &ww.cSc.verified
					hasSumOrAvg := false
					for ti := range mspec.nTargets {
						if mspec.targetSumAvg[ti] {
							hasSumOrAvg = true
							break
						}
					}
					strat := chooseScalarAggStrategy(vs, mspec.physCols[:mspec.nCols], blockRows, p.where != nil, hasSumOrAvg, true)
					if strat == aggStrategyDirect && !hasUnhandled && p.where == nil {
						okDirect, derr := p.tryEvalCompressedDirectScalarAgg(sc, vs, blockRows, projCols, nil, false, ww)
						if derr != nil {
							return derr
						}
						if okDirect {
							ww.rowsMatched += uint64(blockRows)
							return nil
						}
					} else if strat == aggStrategyJIT {
						if matched, ok, jerr := tryEvalCompressedStripeMultiAggJIT(&mspec, vs, blockRows, ww, mSc); jerr != nil {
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
					sel, hasSel, residual, matched, merr := evalStripePreds(vs, blockRows, preds, &ww.cSc)
					if merr != nil || (hasSel && len(sel) == 0) {
						return merr
					}
					ww.rowsMatched += matched
					if !hasUnhandled && len(residual) == 0 {
						okDirect, derr := p.tryEvalCompressedDirectScalarAgg(sc, vs, blockRows, projCols, sel, hasSel, ww)
						if derr != nil {
							return derr
						}
						if okDirect {
							return nil
						}
					}
					dst := ww.cSc.ensureDecodeBatch()
					where := p.columnarResidual(hasUnhandled, residual)
					var err error
					ww.sel16Buf, err = decodeWideOrSparse(e, dst, vs, blockRows, projCols, sel, hasSel, where, ww.sel16Buf, &ww.cSc.opScratch, &ww.rowsScanned, &ww.batches, &ww.peakRows, &ww.fullColsDecoded,
						func(b *columnbatch.Batch, sel16 []uint16) error {
							return p.accumulateColumnarSingleRowBatch(sc, b, ww.aggs, where, &ww.pred, sel16)
						})
					return err
				})
			if scanErr != nil {
				return columnarScanErr(scanErr)
			}
			for w := range workers {
				cs.RowsMatched += ws[w].rowsMatched
				cs.StripeValidations += ws[w].cSc.stripeValidations
				cs.StripeValidationBytes += ws[w].cSc.stripeValidationBytes
				cs.JITHits += ws[w].jitHits
				cs.JITDeclines += ws[w].jitDeclines
				cs.DirectEncodedAggStripes += ws[w].directEncodedAggStripes
				cs.NumericValuesUnpacked += ws[w].numericUnpacked
				cs.FullColumnsDecoded += ws[w].fullColsDecoded
				cs.DictEntriesEvaluated += ws[w].dictEntriesEval
			}
			cs.OutputGroups = 1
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
	}
	cs, scanErr := scanWideBlocksParallel(snaps, workers, preds, cScs,
		func(wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.cancel.err(); err != nil {
				return err
			}
			// Zero-decompression COUNT(*) fast path: 0 columns decoded!
			if isCountStarOnly && !hasUnhandled && len(residual) == 0 {
				matched := int64(blockRows)
				if hasSel {
					matched = int64(len(sel))
				}
				for ci := range p.columns {
					ww.aggs[ci].count += matched
				}
				ww.directEncodedAggStripes++
				ww.batches++
				return nil
			}
			if !hasUnhandled && len(residual) == 0 {
				okDirect, derr := p.tryEvalCompressedDirectScalarAgg(sc, vs, blockRows, projCols, sel, hasSel, ww)
				if derr != nil {
					return derr
				}
				if okDirect {
					return nil
				}
			}
			dst := ww.cSc.ensureDecodeBatch()
			where := p.columnarResidual(hasUnhandled, residual)
			var err error
			ww.sel16Buf, err = decodeWideOrSparse(e, dst, vs, blockRows, projCols, sel, hasSel, where, ww.sel16Buf, &ww.cSc.opScratch, &ww.rowsScanned, &ww.batches, &ww.peakRows, &ww.fullColsDecoded,
				func(b *columnbatch.Batch, sel16 []uint16) error {
					return p.accumulateColumnarSingleRowBatch(sc, b, ww.aggs, where, &ww.pred, sel16)
				})
			return err
		})
	if scanErr != nil {
		return columnarScanErr(scanErr)
	}
	for w := range workers {
		cs.DirectEncodedAggStripes += ws[w].directEncodedAggStripes
		cs.NumericValuesUnpacked += ws[w].numericUnpacked
		cs.FullColumnsDecoded += ws[w].fullColsDecoded
		cs.DictEntriesEvaluated += ws[w].dictEntriesEval
	}
	cs.OutputGroups = 1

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
	}

	sc.groups.reset()

	workers := columnarBlockWorkerCount(stats.Workers, len(snaps), stats.RowsTotal)
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	resetColumnarWorkerStats(ws)
	for w := 0; w < workers; w++ {
		ws[w].groups.reset()
	}

	cs, scanErr := scanWideBlocksParallel(snaps, workers, preds, cScs,
		func(wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.cancel.err(); err != nil {
				return err
			}
			if p.tryEvalCompressedDenseFORGroupAgg(sc, vs, blockRows, projCols, sel, hasSel, hasUnhandled, residual, ww) {
				ww.directEncodedAggStripes++
				return nil
			}
			if !hasUnhandled && len(residual) == 0 {
				okDict, derr := p.tryEvalCompressedEncodedDictGroupAgg(sc, vs, blockRows, projCols, sel, hasSel, ww)
				if derr != nil {
					return derr
				}
				if okDict {
					return nil
				}
			}
			dst := ww.cSc.ensureDecodeBatch()
			where := p.columnarResidual(hasUnhandled, residual)
			var err error
			ww.sel16Buf, err = decodeWideOrSparse(e, dst, vs, blockRows, projCols, sel, hasSel, where, ww.sel16Buf, &ww.cSc.opScratch, &ww.rowsScanned, &ww.batches, &ww.peakRows, &ww.fullColsDecoded,
				func(b *columnbatch.Batch, sel16 []uint16) error {
					return p.processColumnarGroupBatch(sc, b, &ww.groups, where, &ww.pred, sel16, &ww.hashes, &ww.aggOps)
				})
			return err
		})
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

func (p *plan) fillTopNSlots(sc *fileColumnarScratch, orderBuf, projBuf []int) (orderSlots, projSlots []int) {
	orderSlots = stackOrAlloc(orderBuf, len(p.order))
	for i, o := range p.order {
		orderSlots[i] = sc.valToBatch[o.value]
	}
	projSlots = stackOrAlloc(projBuf, len(p.columns))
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
	var orderSlotsBuf [16]int
	var projSlotsBuf [32]int
	orderSlots, projSlots := p.fillTopNSlots(sc, orderSlotsBuf[:], projSlotsBuf[:])

	workers := columnarBlockWorkerCount(stats.Workers, len(snaps), stats.RowsTotal)
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	resetColumnarWorkerStats(ws)
	for w := 0; w < workers; w++ {
		ws[w].topN.reset(k, p.order, len(p.columns))
	}

	var (
		cs      CompressedExecStats
		scanErr error
	)
	processTopNBlock := func(ww *fileColumnarWorker, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
		if err := e.Workspace.cancel.err(); err != nil {
			return err
		}
		dst := ww.cSc.ensureDecodeBatch()
		where := p.columnarResidual(hasUnhandled, residual)
		var err error
		ww.sel16Buf, err = decodeWideOrSparse(e, dst, vs, blockRows, projCols, sel, hasSel, where, ww.sel16Buf, &ww.cSc.opScratch, &ww.rowsScanned, &ww.batches, &ww.peakRows, &ww.fullColsDecoded,
			func(b *columnbatch.Batch, sel16 []uint16) error {
				if hasDynamicTopNCol(b, orderSlots, projSlots) {
					return errColumnarNeedFallback
				}
				sel16, active, ferr := where.filterColumnar(b, sc.valToBatch, sel16, &ww.pred)
				if ferr != nil || active == 0 {
					return ferr
				}
				for idx := 0; idx < active; idx++ {
					row := idx
					if sel16 != nil {
						row = int(sel16[idx])
					}
					if unbounded {
						if ww.topN.count >= maxUnboundedOrderRows {
							return errColumnarNeedFallback
						}
						ww.topN.pushFromBatch(b, row, orderSlots, projSlots)
					} else if ww.topN.count < k || rowBeatsHeapRoot(b, row, &ww.topN, orderSlots, 0) {
						ww.topN.pushFromBatch(b, row, orderSlots, projSlots)
					}
				}
				return nil
			})
		return err
	}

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
			vs := &sc0.verified
			sel, hasSel, residual, matched, merr := evalStripePreds(vs, v.Rows(), preds, sc0)
			if merr != nil || (hasSel && len(sel) == 0) {
				return merr
			}
			cs.RowsMatched += matched
			return processTopNBlock(ww, v.Rows(), vs, sel, hasSel, residual)
		})
		cs.StripeValidations = sc0.stripeValidations
		cs.StripeValidationBytes = sc0.stripeValidationBytes
	} else {
		cs, scanErr = scanWideBlocksParallel(snaps, workers, preds, cScs,
			func(wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
				return processTopNBlock(&ws[wIdx], blockRows, vs, sel, hasSel, residual)
			})
	}
	if scanErr != nil {
		return columnarScanErr(scanErr)
	}
	for w := range workers {
		cs.FullColumnsDecoded += ws[w].fullColsDecoded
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

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	var fullColsDecoded uint64
	cScs := sc.ensureCompressedWorkers(1)
	cs, scanErr := scanWideSnapshotsParallel(snaps, 1, preds, cScs,
		func(_ int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			if err := e.Workspace.cancel.err(); err != nil {
				return err
			}
			dst := cScs[0].ensureDecodeBatch()
			where := p.columnarResidual(hasUnhandled, residual)
			processBatch := func(b *columnbatch.Batch, sel16 []uint16) error {
				if ok, aerr := e.Workspace.acceptColumnarBatch(b.Rows, &rowsScanned, &batches, &peakRows); !ok {
					return aerr
				}
				return p.appendColumnarBatch(r, b, sc, where, sel16, limit)
			}
			if hasSel && shouldSparseDecode(v.Rows(), len(sel)) && where == nil && limit >= 0 && r.RowCount+len(sel) > limit {
				if derr := vs.DecodeSelectedRowsInto(dst, sel[:limit-r.RowCount], projCols, &cScs[0].opScratch); derr != nil {
					return derr
				}
				return processBatch(dst, nil)
			}
			if !hasSel && limit >= 0 {
				totalRows := v.Rows()
				decodedChunk := false
				for start := 0; start < totalRows; start += columnbatch.MaxBatchRows {
					rem := limit - r.RowCount
					if rem <= 0 {
						return errStopColumnarScan
					}
					chunkRows := min(columnbatch.MaxBatchRows, totalRows-start, rem)
					if derr := vs.DecodeWideChunkWithScratchInto(dst, start, chunkRows, projCols, &cScs[0].opScratch); derr != nil {
						return derr
					}
					if !decodedChunk {
						decodedChunk = true
						fullColsDecoded += uint64(len(projCols))
					}
					if perr := processBatch(dst, nil); perr != nil {
						return perr
					}
				}
				return nil
			}
			var err error
			sc.sel16Buf, err = decodeWideOrSparse(e, dst, vs, v.Rows(), projCols, sel, hasSel, where, sc.sel16Buf, &cScs[0].opScratch, &rowsScanned, &batches, &peakRows, &fullColsDecoded,
				func(b *columnbatch.Batch, sel16 []uint16) error {
					return p.appendColumnarBatch(r, b, sc, where, sel16, limit)
				})
			return err
		})
	cs.FullColumnsDecoded += fullColsDecoded
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil && !errors.Is(scanErr, errStopColumnarScan) {
		return true, scanErr
	}
	stats.ProjectedRows = uint64(r.RowCount)
	e.finishMultiColumnarStats(sc, stats, cs, 1, len(projCols), batches, peakRows)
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
	allCols := stackOrAlloc(allColsBuf[:], len(colNames))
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
