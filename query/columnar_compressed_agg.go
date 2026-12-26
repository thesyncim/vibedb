package query

import (
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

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
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return true, err
		}
		finishMultiColumnarStats(e, sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, len(projCols), 0, 0)
		return true, nil
	}

	// O(len(snaps)) metadata fast path for unfiltered COUNT(*).
	if p.where == nil && p.allColumnarCountStar() {
		r := &e.Result
		if err := prepareResult(r, p, 1); err != nil {
			return true, err
		}
		cnt := int64(stats.RowsTotal)
		for i := range p.columns {
			r.Columns[i].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cnt)}
		}
		r.RowCount = 1
		finishMultiColumnarStats(e, sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, 0, 0, 0)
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

	workers := stats.Workers
	if workers < 1 || len(snaps) == 0 {
		workers = 1
	} else if len(snaps) > 1 && workers > len(snaps) {
		workers = len(snaps)
	}
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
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

	isCountStarOnly := p.allColumnarCountStar()
	cs, scanErr := scanWideBlocksParallel(snaps, workers, preds, cScs,
		func(wIdx int, blockRows int, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.checkCanceled(); err != nil {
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
			needEval := p.where != nil && (hasUnhandled || len(residual) > 0)
			var err error
			ww.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, blockRows, projCols, sel, hasSel, ww.sel16Buf,
				func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
					if ok, aerr := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
						return aerr
					}
					if needEval {
						var ok bool
						sel16, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, sel16, &ww.pred)
						if !ok {
							return errColumnarNeedFallback
						}
						filtered = true
						if len(sel16) == 0 {
							return nil
						}
					}
					if !accumulateColumnarAggColumns(p.columns, b, sc.valToBatch, sc.numToBatch, ww.aggs, sel16, filtered) {
						return errColumnarNeedFallback
					}
					return nil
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
			if !mergeColumnarAggState(&sc.aggs[ci], &ws[w].aggs[ci]) {
				return false, nil
			}
		}
	}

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
	finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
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
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			dst := ww.cSc.ensureDecodeBatch()
			needEval := p.where != nil && (hasUnhandled || len(residual) > 0)
			var err error
			ww.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, v.Rows(), projCols, sel, hasSel, ww.sel16Buf,
				func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
					if ok, aerr := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
						return aerr
					}
					if needEval {
						var ok bool
						sel16, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, sel16, &ww.pred)
						if !ok {
							return errColumnarNeedFallback
						}
						filtered = true
						if len(sel16) == 0 {
							return nil
						}
					}
					return p.processColumnarGroupBatchPreFiltered(sc, b, &ww.groups, sel16, filtered, &ww.hashes, &ww.aggOps)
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
	finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
	return true, nil
}

func (p *plan) processColumnarGroupBatchPreFiltered(
	sc *fileColumnarScratch,
	b *columnbatch.Batch,
	groups *columnarGroupTable,
	sel []uint16,
	filtered bool,
	hashes *[]uint64,
	aggOps *[]columnarAggOp,
) error {
	active := b.Rows
	if filtered {
		active = len(sel)
	}
	if active == 0 {
		return nil
	}
	ops, opsOK := buildColumnarAggOps(*aggOps, p.columns, sc.valToBatch, sc.numToBatch, b)
	*aggOps = ops
	if !opsOK {
		return errColumnarNeedFallback
	}
	if len(p.groupCols) == 1 {
		gSlot := sc.valToBatch[p.groupCols[0]]
		if gSlot >= 0 {
			gCol := &b.Cols[gSlot]
			if (gCol.Type == columnbatch.TypeInt64 || gCol.Type == columnbatch.TypeDecimal) && !gCol.HasNulls() {
				i64 := gCol.I64
				colType := gCol.Type
				scale := gCol.Scale
				for idx := 0; idx < active; idx++ {
					row := idx
					if filtered {
						row = int(sel[idx])
					}
					gIdx := groups.findOrInsertInt64(i64[row], colType, scale, p.columns)
					aggs := groups.aggs[groups.entries[gIdx].aggStart:]
					if !applyColumnarAggOps(aggs, ops, b, row) {
						return errColumnarNeedFallback
					}
				}
				return nil
			}
		}
	}
	h := *hashes
	if cap(h) < active {
		h = make([]uint64, active)
	} else {
		h = h[:active]
	}
	clear(h)
	for _, vc := range p.groupCols {
		slot := sc.valToBatch[vc]
		if slot < 0 {
			continue
		}
		col := &b.Cols[slot]
		if col.Type == columnbatch.TypeDynamic {
			return errColumnarNeedFallback
		}
		if filtered {
			h = columnbatch.HashColumn64(col, sel, h)
		} else {
			h = columnbatch.HashColumn64(col, nil, h)
		}
	}
	*hashes = h
	for idx := 0; idx < active; idx++ {
		row := idx
		if filtered {
			row = int(sel[idx])
		}
		gIdx := groups.findOrInsert(h[idx], b, p.groupCols, sc.valToBatch, p.columns, row)
		aggs := groups.aggs[groups.entries[gIdx].aggStart:]
		if !applyColumnarAggOps(aggs, ops, b, row) {
			return errColumnarNeedFallback
		}
	}
	return nil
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
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return true, err
		}
		finishMultiColumnarStats(e, sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, len(projCols), 0, 0)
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

	needEval := p.where != nil && hasUnhandled
	cs, scanErr := scanWideBlocksParallel(snaps, workers, preds, cScs,
		func(wIdx int, blockRows int, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			dst := ww.cSc.ensureDecodeBatch()
			evalNow := needEval || len(residual) > 0
			processBatch := func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
				if ok, aerr := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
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
				if evalNow {
					var ok bool
					sel16, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, sel16, &ww.pred)
					if !ok {
						return errColumnarNeedFallback
					}
					filtered = true
					if len(sel16) == 0 {
						return nil
					}
				}
				active := b.Rows
				if filtered {
					active = len(sel16)
				}
				for idx := 0; idx < active; idx++ {
					row := idx
					if filtered {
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
			if hasSel && len(sel) <= sparseDecodeThreshold && !evalNow {
				if derr := columnbatch.DecodeSelectedRowsInto(dst, stripe, sel, projCols, &ww.cSc.opScratch); derr != nil {
					return derr
				}
				return processBatch(dst, nil, false)
			}
			var err error
			ww.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, blockRows, projCols, sel, hasSel, ww.sel16Buf, processBatch)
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
			c := compareColumnarKeyVal(&h.orderVals[baseA+i], &h.orderVals[baseB+i], h.arena, h.arena, h.orderDirs[i])
			if c != 0 {
				return c
			}
		}
		return 0
	})

	r := &e.Result
	if err := prepareResult(r, p, outRows); err != nil {
		return true, err
	}
	numProj := len(p.columns)
	for rowOut := 0; rowOut < outRows; rowOut++ {
		slot := sc.groupOrder[rowOut]
		for ci := 0; ci < numProj; ci++ {
			r.Columns[ci].Cells[rowOut] = columnarGroupKeyCell(&h.projVals[slot*numProj+ci], h.arena, r)
		}
	}
	r.RowCount = outRows
	finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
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
	if err := prepareResult(r, p, 0); err != nil {
		return true, err
	}
	for i := range r.Columns {
		r.Columns[i].Cells = r.Columns[i].Cells[:0]
	}
	r.RowCount = 0

	limit := -1
	if p.hasLimit {
		limit = p.limit
		if limit == 0 {
			finishMultiColumnarStats(e, sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, len(projCols), 0, 0)
			return true, nil
		}
	}

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	cScs := sc.ensureCompressedWorkers(1)
	cs, scanErr := scanWideSnapshotsParallel(snaps, 1, preds, cScs,
		func(_ int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			dst := cScs[0].ensureDecodeBatch()
			needEval := p.where != nil && (hasUnhandled || len(residual) > 0)
			processBatch := func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
				if ok, aerr := acceptColumnarBatch(&e.Workspace, b.Rows, &rowsScanned, &batches, &peakRows); !ok {
					return aerr
				}
				if needEval {
					var ok bool
					sel16, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, sel16, &sc.pred)
					if !ok {
						return errColumnarNeedFallback
					}
					filtered = true
					if len(sel16) == 0 {
						return nil
					}
				}
				addCount := b.Rows
				if filtered {
					addCount = len(sel16)
				}
				if limit >= 0 && r.RowCount+addCount > limit {
					addCount = limit - r.RowCount
				}
				if err := r.admitResultShape(len(p.columns), r.RowCount+addCount); err != nil {
					return err
				}
				for _, pc := range p.columns {
					if pc.value < 0 {
						return errColumnarNeedFallback
					}
					slot := sc.valToBatch[pc.value]
					if slot >= 0 && b.Cols[slot].Type == columnbatch.TypeDynamic {
						return errColumnarNeedFallback
					}
				}
				for ci, pc := range p.columns {
					slot := sc.valToBatch[pc.value]
					dstCells := r.Columns[ci].Cells
					if slot < 0 {
						for k := 0; k < addCount; k++ {
							dstCells = append(dstCells, nullCell())
						}
						r.Columns[ci].Cells = dstCells
						continue
					}
					col := &b.Cols[slot]
					if filtered {
						for k := 0; k < addCount; k++ {
							dstCells = append(dstCells, columnarCellAt(col, int(sel16[k]), r))
						}
					} else {
						for k := 0; k < addCount; k++ {
							dstCells = append(dstCells, columnarCellAt(col, k, r))
						}
					}
					r.Columns[ci].Cells = dstCells
				}
				r.RowCount += addCount
				if limit >= 0 && r.RowCount >= limit {
					return errStopColumnarScan
				}
				return nil
			}
			if hasSel && len(sel) <= sparseDecodeThreshold && !needEval {
				useSel := sel
				if limit >= 0 && r.RowCount+len(useSel) > limit {
					useSel = useSel[:limit-r.RowCount]
				}
				if derr := columnbatch.DecodeSelectedRowsInto(dst, stripe, useSel, projCols, &cScs[0].opScratch); derr != nil {
					return derr
				}
				return processBatch(dst, nil, false)
			}
			var err error
			sc.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, v.Rows(), projCols, sel, hasSel, sc.sel16Buf, processBatch)
			return err
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil && !errors.Is(scanErr, errStopColumnarScan) {
		return true, scanErr
	}
	stats.ProjectedRows = uint64(r.RowCount)
	finishMultiColumnarStats(e, sc, stats, cs, 1, len(projCols), batches, peakRows)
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
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			dst := cScs[0].ensureDecodeBatch()
			cols := allCols
			if len(cols) == 0 {
				cols = nil
			}
			var err error
			sc.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, v.Rows(), cols, sel, hasSel, sc.sel16Buf,
				func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
					batches++
					if b.Rows > peakRows {
						peakRows = b.Rows
					}
					if !filtered {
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
				})
			return err
		})
	if scanErr != nil {
		return scanErr
	}
	if err := p.runInto(&e.Result, &sc.fallbackSeg, &e.Workspace, e.Options.Workers); err != nil {
		return err
	}
	finishMultiColumnarStats(e, sc, stats, cs, 1, len(allCols), batches, peakRows)
	return nil
}
