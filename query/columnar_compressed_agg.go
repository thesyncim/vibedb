package query

import (
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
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

// decodeSelectedWideChunksWithScratch decodes only <= 4096-row chunks containing
// at least one row in sel (or all chunks when !hasSel) using opScratch so
// steady-state chunk decodes allocate 0 B/op.
func decodeSelectedWideChunksWithScratch(
	dst *columnbatch.Batch,
	stripe []byte,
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
			if err := columnbatch.DecodeWideStripeChunkWithScratchInto(dst, stripe, start, chunkRows, projCols, opScratch); err != nil {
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
		if err := columnbatch.DecodeWideStripeChunkWithScratchInto(dst, stripe, chunkStart, chunkRows, projCols, opScratch); err != nil {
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

func (p *plan) runMultiColumnarSingleRowAgg(
	e *Exec,
	snaps []*durable.Snapshot,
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
		e.finishMultiColumnarStats(sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, len(projCols), 0, 0)
		return true, nil
	}

	// O(len(snaps)) metadata fast path for unfiltered COUNT(*).
	if p.where == nil && p.allColumnarCountStar() {
		r := &e.Result
		if err := r.prepare(p, 1); err != nil {
			return true, err
		}
		cnt := int64(stats.RowsTotal)
		for i := range p.columns {
			r.Columns[i].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cnt)}
		}
		e.finishMultiColumnarStats(sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, 0, 0, 0)
		return true, nil
	}

	sc.aggs = p.resetColumnarAggs(sc.aggs)

	workers := stats.Workers
	if workers < 1 || len(snaps) == 0 {
		workers = 1
	} else if len(snaps) > 1 && workers > len(snaps) {
		workers = len(snaps)
	}
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	for w := 0; w < workers; w++ {
		ws[w].aggs = p.resetColumnarAggs(ws[w].aggs)
		ws[w].rowsScanned = 0
		ws[w].batches = 0
		ws[w].peakRows = 0
	}

	isCountStarOnly := p.allColumnarCountStar()
	cs, scanErr := scanWideBlocksParallel(snaps, workers, preds, cScs,
		func(wIdx int, blockRows int, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.cancel.err(); err != nil {
				return err
			}
			// Zero-decompression COUNT(*) fast path: 0 columns decoded!
			if isCountStarOnly && !hasUnhandled && len(residual) == 0 {
				var matched int64
				if hasSel {
					matched = int64(len(sel))
				} else {
					matched = int64(blockRows)
				}
				for ci := range p.columns {
					ww.aggs[ci].count += matched
				}
				ww.batches++
				return nil
			}
			dst := ww.cSc.ensureDecodeBatch()
			where := p.columnarResidual(hasUnhandled, residual)
			if hasSel && len(sel) <= sparseDecodeThreshold && where == nil {
				if derr := columnbatch.DecodeSelectedRowsInto(dst, stripe, sel, projCols, &ww.cSc.opScratch); derr != nil {
					return derr
				}
				if ok, aerr := e.Workspace.acceptColumnarBatch(dst.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
					return aerr
				}
				return p.accumulateColumnarSingleRowBatch(sc, dst, ww.aggs, nil, &ww.pred, nil)
			}
			var err error
			ww.sel16Buf, err = decodeSelectedWideChunksWithScratch(dst, stripe, blockRows, projCols, sel, hasSel, ww.sel16Buf, &ww.cSc.opScratch,
				func(b *columnbatch.Batch, sel16 []uint16) error {
					if ok, aerr := e.Workspace.acceptColumnarBatch(b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
						return aerr
					}
					return p.accumulateColumnarSingleRowBatch(sc, b, ww.aggs, where, &ww.pred, sel16)
				})
			return err
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	var totalBatches uint64
	var peakRows int
	for w := 0; w < workers; w++ {
		totalBatches += ws[w].batches
		if ws[w].peakRows > peakRows {
			peakRows = ws[w].peakRows
		}
		for ci := range p.columns {
			if !sc.aggs[ci].merge(&ws[w].aggs[ci]) {
				return false, nil
			}
		}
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
	sc.groups.reset()

	workers := stats.Workers
	if workers < 1 || len(snaps) <= 1 {
		workers = 1
	}
	if workers > len(snaps) {
		workers = len(snaps)
	}
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	for w := 0; w < workers; w++ {
		ws[w].groups.reset()
		ws[w].rowsScanned = 0
		ws[w].batches = 0
		ws[w].peakRows = 0
	}

	cs, scanErr := scanWideSnapshotsParallel(snaps, workers, preds, cScs,
		func(wIdx int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.cancel.err(); err != nil {
				return err
			}
			dst := ww.cSc.ensureDecodeBatch()
			where := p.columnarResidual(hasUnhandled, residual)
			if hasSel && len(sel) <= sparseDecodeThreshold && where == nil {
				if derr := columnbatch.DecodeSelectedRowsInto(dst, stripe, sel, projCols, &ww.cSc.opScratch); derr != nil {
					return derr
				}
				if ok, aerr := e.Workspace.acceptColumnarBatch(dst.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
					return aerr
				}
				return p.processColumnarGroupBatch(sc, dst, &ww.groups, nil, &ww.pred, nil, &ww.hashes, &ww.aggOps)
			}
			var err error
			ww.sel16Buf, err = decodeSelectedWideChunksWithScratch(dst, stripe, v.Rows(), projCols, sel, hasSel, ww.sel16Buf, &ww.cSc.opScratch,
				func(b *columnbatch.Batch, sel16 []uint16) error {
					if ok, aerr := e.Workspace.acceptColumnarBatch(b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
						return aerr
					}
					return p.processColumnarGroupBatch(sc, b, &ww.groups, where, &ww.pred, sel16, &ww.hashes, &ww.aggOps)
				})
			return err
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	var totalBatches uint64
	var peakRows int
	for w := 0; w < workers; w++ {
		totalBatches += ws[w].batches
		if ws[w].peakRows > peakRows {
			peakRows = ws[w].peakRows
		}
	}

	handled, err := p.mergeAndMaterializeColumnarGroups(e, sc, ws, workers)
	if !handled || err != nil {
		return handled, err
	}
	e.finishMultiColumnarStats(sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
	return true, nil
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
	for _, pc := range p.columns {
		if pc.value < 0 {
			return false, nil
		}
	}
	var orderSlotsBuf [16]int
	var orderSlots []int
	if len(p.order) <= len(orderSlotsBuf) {
		orderSlots = orderSlotsBuf[:len(p.order)]
	} else {
		orderSlots = make([]int, len(p.order))
	}
	for i, o := range p.order {
		orderSlots[i] = sc.valToBatch[o.value]
	}
	var projSlotsBuf [32]int
	var projSlots []int
	if len(p.columns) <= len(projSlotsBuf) {
		projSlots = projSlotsBuf[:len(p.columns)]
	} else {
		projSlots = make([]int, len(p.columns))
	}
	for i, pc := range p.columns {
		projSlots[i] = sc.valToBatch[pc.value]
	}

	workers := stats.Workers
	if workers < 1 || len(snaps) == 0 {
		workers = 1
	} else if len(snaps) > 1 && workers > len(snaps) {
		workers = len(snaps)
	}
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	for w := 0; w < workers; w++ {
		ws[w].topN.reset(k, p.order, len(p.columns))
		ws[w].rowsScanned = 0
		ws[w].batches = 0
		ws[w].peakRows = 0
	}

	cs, scanErr := scanWideBlocksParallel(snaps, workers, preds, cScs,
		func(wIdx int, blockRows int, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.cancel.err(); err != nil {
				return err
			}
			dst := ww.cSc.ensureDecodeBatch()
			where := p.columnarResidual(hasUnhandled, residual)
			processBatch := func(b *columnbatch.Batch, sel16 []uint16) error {
				if ok, aerr := e.Workspace.acceptColumnarBatch(b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
					return aerr
				}
				for _, os := range orderSlots {
					if os >= 0 && b.Cols[os].Type == columnbatch.TypeDynamic {
						return errColumnarNeedFallback
					}
				}
				for _, ps := range projSlots {
					if ps >= 0 && b.Cols[ps].Type == columnbatch.TypeDynamic {
						return errColumnarNeedFallback
					}
				}
				sel16, active, err := where.filterColumnar(b, sc.valToBatch, sel16, &ww.pred)
				if err != nil || active == 0 {
					return err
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
			}
			if hasSel && len(sel) <= sparseDecodeThreshold && where == nil {
				if derr := columnbatch.DecodeSelectedRowsInto(dst, stripe, sel, projCols, &ww.cSc.opScratch); derr != nil {
					return derr
				}
				return processBatch(dst, nil)
			}
			var err error
			ww.sel16Buf, err = decodeSelectedWideChunksWithScratch(dst, stripe, blockRows, projCols, sel, hasSel, ww.sel16Buf, &ww.cSc.opScratch, processBatch)
			return err
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	var totalBatches uint64
	var peakRows int
	totalCount := 0
	for w := 0; w < workers; w++ {
		totalCount += ws[w].topN.count
	}
	if unbounded && totalCount > maxUnboundedOrderRows {
		return false, nil
	}
	h := &ws[0].topN
	for w := 0; w < workers; w++ {
		totalBatches += ws[w].batches
		if ws[w].peakRows > peakRows {
			peakRows = ws[w].peakRows
		}
		if w > 0 {
			h.mergeFrom(&ws[w].topN)
		}
	}

	outRows := len(h.slots)
	if cap(sc.groupOrder) < outRows {
		sc.groupOrder = make([]int, outRows)
	} else {
		sc.groupOrder = sc.groupOrder[:outRows]
	}
	copy(sc.groupOrder, h.slots)
	numOrder := h.numOrder
	slices.SortFunc(sc.groupOrder, func(a, b int) int {
		baseA := a * numOrder
		baseB := b * numOrder
		for i := 0; i < numOrder; i++ {
			c := h.orderVals[baseA+i].compare(&h.orderVals[baseB+i], h.arena, h.arena, h.orderDirs[i])
			if c != 0 {
				return c
			}
		}
		return 0
	})

	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	numProj := len(p.columns)
	for rowOut := 0; rowOut < outRows; rowOut++ {
		slot := sc.groupOrder[rowOut]
		for ci := 0; ci < numProj; ci++ {
			r.Columns[ci].Cells[rowOut] = h.projVals[slot*numProj+ci].cell(h.arena, r)
		}
	}
	r.RowCount = outRows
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
	cScs := sc.ensureCompressedWorkers(1)
	cs, scanErr := scanWideSnapshotsParallel(snaps, 1, preds, cScs,
		func(_ int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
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
			if hasSel && len(sel) <= sparseDecodeThreshold && where == nil {
				useSel := sel
				if limit >= 0 && r.RowCount+len(useSel) > limit {
					useSel = useSel[:limit-r.RowCount]
				}
				if derr := columnbatch.DecodeSelectedRowsInto(dst, stripe, useSel, projCols, &cScs[0].opScratch); derr != nil {
					return derr
				}
				return processBatch(dst, nil)
			}
			if !hasSel && limit >= 0 {
				totalRows := v.Rows()
				for start := 0; start < totalRows; start += columnbatch.MaxBatchRows {
					rem := limit - r.RowCount
					if rem <= 0 {
						return errStopColumnarScan
					}
					chunkRows := min(columnbatch.MaxBatchRows, totalRows-start, rem)
					if derr := columnbatch.DecodeWideStripeChunkWithScratchInto(dst, stripe, start, chunkRows, projCols, &cScs[0].opScratch); derr != nil {
						return derr
					}
					if perr := processBatch(dst, nil); perr != nil {
						return perr
					}
				}
				return nil
			}
			var err error
			sc.sel16Buf, err = decodeSelectedWideChunksWithScratch(dst, stripe, v.Rows(), projCols, sel, hasSel, sc.sel16Buf, &cScs[0].opScratch, processBatch)
			return err
		})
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
	var allCols []int
	if len(colNames) <= len(allColsBuf) {
		allCols = allColsBuf[:len(colNames)]
	} else {
		allCols = make([]int, len(colNames))
	}
	for i := range allCols {
		allCols[i] = i
	}
	var batches uint64
	var peakRows int
	cScs := sc.ensureCompressedWorkers(1)
	cs, scanErr := scanWideSnapshotsParallel(snaps, 1, preds, cScs,
		func(_ int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, _ []CompressedPredicate) error {
			if err := e.Workspace.cancel.err(); err != nil {
				return err
			}
			dst := cScs[0].ensureDecodeBatch()
			cols := allCols
			if len(cols) == 0 {
				cols = nil
			}
			appendBatch := func(b *columnbatch.Batch, sel16 []uint16) error {
				batches++
				if b.Rows > peakRows {
					peakRows = b.Rows
				}
				if sel16 == nil {
					for row := 0; row < b.Rows; row++ {
						sc.rowJSON = appendColumnarRowJSON(sc.rowJSON[:0], b, row)
						if _, aerr := sc.fallbackSeg.Append(sc.rowJSON); aerr != nil {
							return aerr
						}
					}
				} else {
					for _, r := range sel16 {
						sc.rowJSON = appendColumnarRowJSON(sc.rowJSON[:0], b, int(r))
						if _, aerr := sc.fallbackSeg.Append(sc.rowJSON); aerr != nil {
							return aerr
						}
					}
				}
				return nil
			}
			if hasSel && len(sel) <= sparseDecodeThreshold {
				if derr := columnbatch.DecodeSelectedRowsInto(dst, stripe, sel, cols, &cScs[0].opScratch); derr != nil {
					return derr
				}
				return appendBatch(dst, nil)
			}
			var err error
			sc.sel16Buf, err = decodeSelectedWideChunksWithScratch(dst, stripe, v.Rows(), cols, sel, hasSel, sc.sel16Buf, &cScs[0].opScratch, appendBatch)
			return err
		})
	if scanErr != nil {
		return scanErr
	}
	if err := p.runInto(&e.Result, &sc.fallbackSeg, &e.Workspace, e.Options.Workers); err != nil {
		return err
	}
	e.finishMultiColumnarStats(sc, stats, cs, 1, len(allCols), batches, peakRows)
	return nil
}
