package query

import (
	"cmp"
	"errors"
	"math/bits"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

type colPlanOrderWorker struct {
	cols        []colPlanCol
	initialized bool
	rows        int
	txtStack    []colPlanTextTask
	hists       [256]int32
	nullCount   int
	byteTotals  []int
	byteOffsets []int
}

func (ow *colPlanOrderWorker) resetTable(nCols int) {
	if cap(ow.cols) < nCols {
		ow.cols = make([]colPlanCol, nCols)
	} else {
		ow.cols = ow.cols[:nCols]
	}
	ow.initialized = false
	ow.rows = 0
	ow.nullCount = 0
}

func (ow *colPlanOrderWorker) release() {
	for i := range ow.cols {
		ow.cols[i].release()
	}
	*ow = colPlanOrderWorker{}
}

func (ow *colPlanOrderWorker) appendBatch(b *columnbatch.Batch, sel []uint16) bool {
	add := b.Rows
	if sel != nil {
		add = len(sel)
	}
	if add == 0 {
		return true
	}
	if len(b.Cols) != len(ow.cols) {
		return false
	}
	if !ow.initialized {
		for i := range ow.cols {
			t := b.Cols[i].Type
			if t == columnbatch.TypeDynamic {
				return false
			}
			ow.cols[i].reset(t, b.Cols[i].Scale)
		}
		ow.initialized = true
	}
	baseRow := ow.rows
	if baseRow+add > colPlanRowLocalMask {
		return false
	}
	for i := range ow.cols {
		if b.Cols[i].Type != ow.cols[i].typ {
			return false
		}
		if !ow.cols[i].appendFromBatch(&b.Cols[i], sel, baseRow) {
			return false
		}
	}
	ow.rows = baseRow + add
	return true
}

type columnarFullOrderCtx struct {
	p               *plan
	e               *Exec
	sc              *fileColumnarScratch
	cp              *colPlanScratch
	cScs            []*CompressedExecScratch
	sel16Bufs       [][]uint16
	preds           []columnarPredScratch
	projCols        []int
	hasUnhandled    bool
	rowsScanned     []uint64
	batches         []uint64
	peakRows        []int
	fullColsDecoded []uint64
}

type colPlanOrderParState struct {
	workers          int
	outRows          int
	orderCols        []int
	orderDirs        []Direction
	orderDirBuf      [16]Direction
	projSlots        []int
	primCol          int
	primDir          Direction
	primDesc         bool
	primDescMask     uint64
	workLo           int
	workHi           int
	tasks            []colPlanOrderTask
	nextTask         atomic.Int32
	splitLo          int
	splitHi          int
	splitOrigLcp     int
	splitLcp         int
	splitRef         []byte
	splitVerifiedLcp atomic.Int32
	splitShift       uint
	splitHasShort    bool
	splitDiff        atomic.Uint64
	splitOffsets     [256]int32
	splitCounts      [256]int32
	nullOffsets      [64]int32
	workOffsets      [64]int32
	result           *Result
	outByteCols      []int
	outByteDst       [][]byte
}

// --- Zero-JSON Full ORDER BY over columnbatch.Batch / VerifiedStripe ---

func (p *plan) canRunColumnarFullOrder() bool {
	if len(p.order) == 0 || p.grouped || p.singleRow {
		return false
	}
	if len(p.groupOrders) != 0 || len(p.joins) != 0 || len(p.marks) != 0 || p.matchCount != 0 || p.correlationSlots != 0 || p.tinTopK.set {
		return false
	}
	for i := range p.order {
		if p.order[i].value < 0 || p.order[i].sem != semanticDefault {
			return false
		}
	}
	for i := range p.columns {
		if p.columns[i].value < 0 {
			return false
		}
	}
	return p.canEvalColumnarPathsAndWhere()
}

func evalColumnarFullOrderBlock(rawCtx any, wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	ctx := rawCtx.(*columnarFullOrderCtx)
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	cSc := ctx.cScs[wIdx]
	dst := cSc.ensureDecodeBatch()
	where := ctx.p.columnarResidual(ctx.hasUnhandled, residual)
	ow := &ctx.cp.orderWk[wIdx]
	var err error
	ctx.sel16Bufs[wIdx], err = decodeWideOrSparse(ctx.e, dst, vs, blockRows, ctx.projCols, sel, hasSel, where, ctx.sel16Bufs[wIdx], &cSc.opScratch, &ctx.rowsScanned[wIdx], &ctx.batches[wIdx], &ctx.peakRows[wIdx], &ctx.fullColsDecoded[wIdx],
		func(b *columnbatch.Batch, sel16 []uint16) error {
			sel16, active, ferr := where.filterColumnar(b, ctx.sc.valToBatch, sel16, &ctx.preds[wIdx])
			if ferr != nil || active == 0 {
				return ferr
			}
			if !ow.appendBatch(b, sel16) {
				return errColumnarNeedFallback
			}
			return nil
		})
	return err
}

func (cp *colPlanScratch) ensureOrderItems(totalRows int, needSpare bool) {
	if cap(cp.items) < totalRows {
		cp.items = make([]colPlanKeyedRow, totalRows)
	} else {
		cp.items = cp.items[:totalRows]
	}
	if needSpare {
		if cap(cp.spare) < totalRows {
			cp.spare = make([]colPlanKeyedRow, totalRows)
		} else {
			cp.spare = cp.spare[:totalRows]
		}
	}
}

func (cp *colPlanScratch) partitionOrderNulls(workers, totalRows int, orderCols []int, orderDirs []Direction) (nullLo, nullHi, workLo, workHi int) {
	st := &cp.orderState
	st.workers = workers
	st.orderCols = orderCols
	st.orderDirs = orderDirs
	st.primCol = orderCols[0]
	st.primDir = orderDirs[0]
	st.primDesc = st.primDir.descending()
	st.primDescMask = 0
	if st.primDesc {
		st.primDescMask = ^uint64(0)
	}
	anyNulls := false
	for w := range workers {
		if cp.orderWk[w].rows > 0 && cp.orderWk[w].cols[st.primCol].hasNulls {
			anyNulls = true
			break
		}
	}
	if anyNulls {
		if workers > 1 {
			cp.runParallel(workers, colPlanOrderCountNullsFn)
		} else {
			colPlanOrderCountNullsFn(cp, 0)
		}
	} else {
		for w := range workers {
			cp.orderWk[w].nullCount = 0
		}
	}
	totalNulls := 0
	for w := range workers {
		totalNulls += cp.orderWk[w].nullCount
	}
	nonNulls := totalRows - totalNulls
	workLo, workHi = 0, nonNulls
	if totalNulls > 0 {
		if st.primDir.nullsFirst() {
			nullLo, nullHi = 0, totalNulls
			workLo, workHi = totalNulls, totalRows
		} else {
			nullLo, nullHi = nonNulls, totalRows
		}
	}
	nAt, wAt := int32(nullLo), int32(workLo)
	for w := range workers {
		st.nullOffsets[w] = nAt
		st.workOffsets[w] = wAt
		nc := cp.orderWk[w].nullCount
		nAt += int32(nc)
		wAt += int32(cp.orderWk[w].rows - nc)
	}
	if workers > 1 {
		cp.runParallel(workers, colPlanOrderScatterInitialFn)
	} else {
		colPlanOrderScatterInitialFn(cp, 0)
	}
	return nullLo, nullHi, workLo, workHi
}

func (cp *colPlanScratch) sortOrderParallel(workers, totalRows int, orderCols []int, orderDirs []Direction) {
	cp.ensureOrderItems(totalRows, true)
	nullLo, nullHi, workLo, workHi := cp.partitionOrderNulls(workers, totalRows, orderCols, orderDirs)
	if nullHi > nullLo {
		cp.sortSmallPacked(cp.items[nullLo:nullHi], orderCols, orderDirs, 1)
	}
	if workHi-workLo <= 1 {
		return
	}
	st := &cp.orderState
	st.workLo, st.workHi = workLo, workHi
	tasks := cp.splitOrderTasksParallel(workers, workLo, workHi)
	slices.SortFunc(tasks, func(a, b colPlanOrderTask) int {
		return cmp.Compare(b.hi-b.lo, a.hi-a.lo)
	})
	st.tasks = tasks
	st.nextTask.Store(0)
	cp.runParallel(workers, colPlanOrderSortTasksFn)
	st.orderCols = nil
	st.orderDirs = nil
}

func (cp *colPlanScratch) splitOrderTasksParallel(workers, workLo, workHi int) []colPlanOrderTask {
	st := &cp.orderState
	nonNulls := workHi - workLo
	tasks := st.tasks[:0]
	tasks = append(tasks, colPlanOrderTask{lo: workLo, hi: workHi, lcp: 0, step: 8})
	splitThresh := max(4096, nonNulls/(workers*2))
	maxTasks := min(256, max(64, workers*4))
	for len(tasks) < maxTasks {
		best := -1
		bestLen := splitThresh
		for i := range tasks {
			if n := tasks[i].hi - tasks[i].lo; n > bestLen {
				bestLen = n
				best = i
			}
		}
		if best < 0 {
			break
		}
		t := tasks[best]
		tasks = append(tasks[:best], tasks[best+1:]...)
		lcp, step, diff, okSplit := cp.splitOrderTaskParallel(workers, t)
		if !okSplit {
			tasks = append(tasks, colPlanOrderTask{lo: t.lo, hi: t.hi, lcp: lcp, step: 8})
			break
		}
		shift := uint(7-step) * 8
		clear(st.splitCounts[:])
		for w := range workers {
			for b := range 256 {
				st.splitCounts[b] += cp.orderWk[w].hists[b]
			}
		}
		var at int32
		for b, c := range st.splitCounts {
			st.splitOffsets[b] = at
			at += c
		}
		st.splitShift = shift
		cp.runParallel(workers, colPlanOrderSplitScatterFn)
		cp.runParallel(workers, colPlanOrderCopyBackFn)

		nextStep := step + 1
		for nextStep < 8 && (diff>>(uint(7-nextStep)*8))&0xff == 0 {
			nextStep++
		}
		subLo := t.lo
		for b := range 256 {
			c := int(st.splitCounts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			if c > 1 {
				tasks = append(tasks, colPlanOrderTask{lo: subLo, hi: subHi, lcp: lcp, step: nextStep, diff: diff})
			}
			subLo = subHi
		}
	}
	return tasks
}

func (cp *colPlanScratch) splitOrderTaskParallel(workers int, t colPlanOrderTask) (lcp int, step uint8, diff uint64, ok bool) {
	st := &cp.orderState
	lo, hi := t.lo, t.hi
	lcp = t.lcp
	step = t.step
	diff = t.diff
	slot := st.primCol
	if step == 8 {
		ref := cp.orderBytesAt(cp.items[lo].row, slot)
		cand := len(ref)
		stride := max(1, (hi-lo)/64)
		for i := lo + stride; i < hi && cand > lcp; i += stride {
			cand = colPlanCommonPrefixLen(ref[:cand], cp.orderBytesAt(cp.items[i].row, slot), lcp)
		}
		if cand > lcp {
			st.splitLo, st.splitHi = lo, hi
			st.splitOrigLcp, st.splitLcp = lcp, cand
			st.splitRef = ref[:cand]
			st.splitVerifiedLcp.Store(int32(cand))
			cp.runParallel(workers, colPlanOrderSplitVerifyLcpFn)
			lcp = int(st.splitVerifiedLcp.Load())
			st.splitRef = nil
		}
		st.splitLo, st.splitHi, st.splitLcp = lo, hi, lcp
		st.splitDiff.Store(0)
		cp.runParallel(workers, colPlanOrderSplitLoadFn)
		orDiff := st.splitDiff.Load()
		if orDiff == 0 {
			return lcp, 8, 0, false
		}
		step = uint8(bits.LeadingZeros64(orDiff) / 8)
		diff = orDiff
	}
	st.splitLo, st.splitHi, st.splitLcp = lo, hi, lcp
	st.splitShift = uint(7-step) * 8
	cp.runParallel(workers, colPlanOrderSplitHistFn)
	return lcp, step, diff, true
}

func (cp *colPlanScratch) sortSingleTextOrderPacked(totalRows int, orderCols []int, orderDirs []Direction, keep int) {
	cp.ensureOrderItems(totalRows, true)
	nullLo, nullHi, workLo, workHi := cp.partitionOrderNulls(1, totalRows, orderCols, orderDirs)
	if nullHi > nullLo && nullLo < keep {
		cp.sortSmallPacked(cp.items[nullLo:nullHi], orderCols, orderDirs, 1)
	}
	if workHi > workLo && workLo < keep {
		subKeep := min(workHi, keep) - workLo
		if workHi-workLo < colPlanTextRadixMin {
			cp.sortSmallPacked(cp.items[workLo:workHi], orderCols, orderDirs, 0)
		} else {
			cp.txtStack = cp.sortTextRunPacked(
				cp.items[workLo:workHi], cp.spare[workLo:workHi],
				orderCols[0], orderCols, orderDirs,
				0, 8, 0, subKeep, cp.txtStack[:0],
			)
		}
	}
	cp.orderState.orderCols = nil
	cp.orderState.orderDirs = nil
}

func (cp *colPlanScratch) sortNonBytesOrderPacked(workers, totalRows int, orderCols []int, orderDirs []Direction, keep int) {
	cp.ensureOrderItems(totalRows, false)
	if orderCols[0] < 0 {
		st := &cp.orderState
		st.workers = workers
		at := 0
		for w := range workers {
			for r := range cp.orderWk[w].rows {
				cp.items[at] = colPlanKeyedRow{row: packColPlanRow(w, r)}
				at++
			}
		}
		cp.sortSmallPacked(cp.items[:totalRows], orderCols, orderDirs, 0)
		return
	}
	nullLo, nullHi, workLo, workHi := cp.partitionOrderNulls(workers, totalRows, orderCols, orderDirs)
	if nullHi > nullLo && nullLo < keep {
		cp.sortSmallPacked(cp.items[nullLo:nullHi], orderCols, orderDirs, 1)
	}
	if workHi-workLo > 1 && workLo < keep {
		primTyp := cp.orderWk[0].cols[orderCols[0]].typ
		if primTyp == columnbatch.TypeInt64 {
			st := &cp.orderState
			st.workLo, st.workHi = workLo, workHi
			if workers > 1 && workHi-workLo >= 4096 {
				cp.runParallel(workers, colPlanOrderLoadInt64KeysFn)
			} else {
				colPlanOrderLoadInt64KeysFn(cp, 0)
			}
			work := cp.items[workLo:workHi]
			if len(orderCols) == 1 {
				slices.SortFunc(work, func(a, b colPlanKeyedRow) int {
					if c := cmp.Compare(a.key, b.key); c != 0 {
						return c
					}
					return cmp.Compare(a.row, b.row)
				})
			} else {
				slices.SortFunc(work, func(a, b colPlanKeyedRow) int {
					if c := cmp.Compare(a.key, b.key); c != 0 {
						return c
					}
					return cp.comparePackedOrderRows(a.row, b.row, orderCols, orderDirs, 1)
				})
			}
		} else {
			cp.sortSmallPacked(cp.items[workLo:workHi], orderCols, orderDirs, 0)
		}
	}
	cp.orderState.orderCols = nil
	cp.orderState.orderDirs = nil
}

func (cp *colPlanScratch) materializeOrderParallel(r *Result, workers, outRows int, projSlots []int) bool {
	if outRows < 16384 || workers <= 1 {
		return false
	}
	for _, slot := range projSlots {
		if slot >= 0 && cp.orderWk[0].cols[slot].typ == columnbatch.TypeDecimal {
			return false
		}
	}
	st := &cp.orderState
	st.workers = workers
	st.outRows = outRows
	st.projSlots = projSlots
	st.result = r
	st.outByteCols = st.outByteCols[:0]
	for ci, slot := range projSlots {
		if slot >= 0 && cp.orderWk[0].cols[slot].typ == columnbatch.TypeBytes {
			st.outByteCols = append(st.outByteCols, ci)
		}
	}
	nByteCols := len(st.outByteCols)
	if nByteCols > 0 {
		for w := range workers {
			ow := &cp.orderWk[w]
			if cap(ow.byteTotals) < nByteCols {
				ow.byteTotals = make([]int, nByteCols)
			} else {
				ow.byteTotals = ow.byteTotals[:nByteCols]
			}
			if cap(ow.byteOffsets) < nByteCols {
				ow.byteOffsets = make([]int, nByteCols)
			} else {
				ow.byteOffsets = ow.byteOffsets[:nByteCols]
			}
		}
		cp.runParallel(workers, colPlanOrderMeasureBytesFn)
		if cap(st.outByteDst) < nByteCols {
			st.outByteDst = make([][]byte, nByteCols)
		} else {
			st.outByteDst = st.outByteDst[:nByteCols]
		}
		totalAll := 0
		for bi := range nByteCols {
			for w := range workers {
				totalAll += cp.orderWk[w].byteTotals[bi]
			}
		}
		r.fileData.resetExact(totalAll)
		r.unpinVCSDCols()
		for bi := range nByteCols {
			colTotal := 0
			for w := range workers {
				cp.orderWk[w].byteOffsets[bi] = colTotal
				colTotal += cp.orderWk[w].byteTotals[bi]
			}
			st.outByteDst[bi] = r.fileData.alloc(colTotal)
		}
	}
	cp.runParallel(workers, colPlanOrderEmitFn)
	st.result = nil
	st.orderCols = nil
	st.orderDirs = nil
	st.projSlots = nil
	clear(st.outByteDst)
	r.RowCount = outRows
	return true
}

func (cp *colPlanScratch) materializeOrderPackedSeq(r *Result, outRows int, projSlots []int) {
	items := cp.items[:outRows]
	hasDecimal := false
	totalBytes := 0
	for _, slot := range projSlots {
		if slot < 0 {
			continue
		}
		typ := cp.orderWk[0].cols[slot].typ
		if typ == columnbatch.TypeDecimal {
			hasDecimal = true
		} else if typ == columnbatch.TypeBytes {
			for _, item := range items {
				col, lr := cp.orderColAt(item.row, slot)
				if !col.isNull(lr) {
					totalBytes += int(col.byteLen[lr])
				}
			}
		}
	}
	if totalBytes > 0 && !hasDecimal {
		r.fileData.resetExact(totalBytes)
		r.unpinVCSDCols()
	}
	for ci := range r.Columns {
		slot := projSlots[ci]
		cells := r.Columns[ci].Cells
		if slot < 0 {
			for outIdx := range outRows {
				cells[outIdx] = nullCell()
			}
			continue
		}
		if !hasDecimal && cp.orderWk[0].cols[slot].typ == columnbatch.TypeBytes {
			for outIdx, item := range items {
				col, lr := cp.orderColAt(item.row, slot)
				if col.isNull(lr) {
					cells[outIdx] = nullCell()
					continue
				}
				copied := r.fileData.appendBytes(col.bytesAt(lr))
				cells[outIdx] = Cell{kind: TypeString, text: byteview.String(copied)}
			}
			continue
		}
		for outIdx, item := range items {
			col, lr := cp.orderColAt(item.row, slot)
			cells[outIdx] = col.cellAt(lr, r)
		}
	}
	r.RowCount = outRows
}

func (cp *colPlanScratch) prepareFullOrderCtx(
	p *plan, e *Exec, sc *fileColumnarScratch, cScs []*CompressedExecScratch,
	projCols []int, hasUnhandled bool, workers int,
) *columnarFullOrderCtx {
	ctx := &cp.fullOrderCtx
	if cap(ctx.sel16Bufs) < workers {
		grown := make([][]uint16, workers)
		copy(grown, ctx.sel16Bufs[:cap(ctx.sel16Bufs)])
		ctx.sel16Bufs = grown
	} else {
		ctx.sel16Bufs = ctx.sel16Bufs[:workers]
	}
	if cap(ctx.preds) < workers {
		grown := make([]columnarPredScratch, workers)
		copy(grown, ctx.preds[:cap(ctx.preds)])
		ctx.preds = grown
	} else {
		ctx.preds = ctx.preds[:workers]
	}
	if cap(ctx.rowsScanned) < workers {
		ctx.rowsScanned = make([]uint64, workers)
		ctx.batches = make([]uint64, workers)
		ctx.peakRows = make([]int, workers)
		ctx.fullColsDecoded = make([]uint64, workers)
	} else {
		ctx.rowsScanned = ctx.rowsScanned[:workers]
		ctx.batches = ctx.batches[:workers]
		ctx.peakRows = ctx.peakRows[:workers]
		ctx.fullColsDecoded = ctx.fullColsDecoded[:workers]
	}
	clear(ctx.rowsScanned)
	clear(ctx.batches)
	clear(ctx.peakRows)
	clear(ctx.fullColsDecoded)
	ctx.p = p
	ctx.e = e
	ctx.sc = sc
	ctx.cp = cp
	ctx.cScs = cScs
	ctx.projCols = projCols
	ctx.hasUnhandled = hasUnhandled
	return ctx
}

func (p *plan) runColumnarFullOrder(
	e *Exec,
	snaps []*durable.Snapshot,
	isWide bool,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if len(projCols) == 0 {
		return false, nil
	}
	if handled, err := p.tryRunColumnarFullOrderVCSD(e, snaps, projCols, preds, hasUnhandled, sc, stats); handled || err != nil {
		return handled, err
	}
	cp := &sc.colPlan
	workers := columnarBlockWorkerCount(stats.Workers, len(snaps), stats.RowsTotal)
	if workers > 64 {
		workers = 64
	}
	owSlice := cp.ensureOrderWorkers(workers)
	for w := range workers {
		owSlice[w].resetTable(len(projCols))
	}
	cScs := sc.ensureCompressedWorkers(workers)
	ctx := cp.prepareFullOrderCtx(p, e, sc, cScs, projCols, hasUnhandled, workers)
	cs, scanErr := scanWideBlocksParallelCtx(snaps, workers, preds, cScs, ctx, evalColumnarFullOrderBlock)
	var batches uint64
	var peakRows int
	for w := range workers {
		batches += ctx.batches[w]
		if ctx.peakRows[w] > peakRows {
			peakRows = ctx.peakRows[w]
		}
		cs.FullColumnsDecoded += ctx.fullColsDecoded[w]
	}
	ctx.p, ctx.e, ctx.sc, ctx.cp, ctx.cScs, ctx.projCols = nil, nil, nil, nil, nil, nil
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	totalRows := 0
	for w := range workers {
		totalRows += owSlice[w].rows
	}
	outRows := totalRows
	if p.hasLimit {
		if p.limit <= 0 {
			outRows = 0
		} else if p.limit < outRows {
			outRows = p.limit
		}
	}
	if outRows > 0 {
		if err := p.sortAndEmitColumnarOrder(e, sc, cp, owSlice[:workers], workers, totalRows, outRows); err != nil {
			return true, err
		}
	} else if err := e.Result.prepare(p, 0); err != nil {
		return true, err
	}

	stats.ProjectedRows = uint64(outRows)
	e.finishMultiColumnarStats(sc, stats, cs, workers, len(projCols), batches, peakRows)
	return true, nil
}

func (p *plan) sortAndEmitColumnarOrder(
	e *Exec,
	sc *fileColumnarScratch,
	cp *colPlanScratch,
	owSlice []colPlanOrderWorker,
	workers, totalRows, outRows int,
) error {
	orderCols, projSlots := p.fillTopNSlots(sc)
	var orderDirs []Direction
	if len(p.order) <= len(cp.orderState.orderDirBuf) {
		orderDirs = cp.orderState.orderDirBuf[:len(p.order)]
	} else {
		orderDirs = make([]Direction, len(p.order))
	}
	for i := range p.order {
		orderDirs[i] = p.order[i].dir
	}
	// Ensure worker 0 holds schema info (may have 0 rows on skewed split).
	for w := range workers {
		if owSlice[w].rows > 0 {
			if w > 0 {
				owSlice[0], owSlice[w] = owSlice[w], owSlice[0]
			}
			break
		}
	}
	if orderCols[0] >= 0 && firstOrderWorkerColType(owSlice, orderCols[0]) == columnbatch.TypeBytes {
		if workers > 1 && totalRows >= 4096 {
			cp.sortOrderParallel(workers, totalRows, orderCols, orderDirs)
		} else {
			cp.sortSingleTextOrderPacked(totalRows, orderCols, orderDirs, outRows)
		}
	} else {
		cp.sortNonBytesOrderPacked(workers, totalRows, orderCols, orderDirs, outRows)
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return err
	}
	if !cp.materializeOrderParallel(r, workers, outRows, projSlots) {
		cp.materializeOrderPackedSeq(r, outRows, projSlots)
	}
	return nil
}

func firstOrderWorkerColType(ows []colPlanOrderWorker, slot int) columnbatch.ColType {
	for i := range ows {
		if ows[i].initialized && ows[i].rows > 0 {
			return ows[i].cols[slot].typ
		}
	}
	return columnbatch.TypeDynamic
}

func (cp *colPlanScratch) appendOrderWorkerCols(ow *colPlanOrderWorker) {
	baseRow := cp.rows
	add := ow.rows
	for i := range cp.cols {
		dst := &cp.cols[i]
		src := &ow.cols[i]
		if src.hasNulls {
			dst.hasNulls = true
			dst.ensureNullWords(baseRow + add)
			for r := range add {
				if src.isNull(r) {
					dst.nulls[(baseRow+r)>>6] |= uint64(1) << uint((baseRow+r)&63)
				}
			}
		} else if dst.hasNulls {
			dst.ensureNullWords(baseRow + add)
		}
		switch src.typ {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			dst.i64 = append(dst.i64, src.i64...)
		case columnbatch.TypeFloat64:
			dst.f64 = append(dst.f64, src.f64...)
		case columnbatch.TypeBool:
			dst.ensureBoolWords(baseRow + add)
			for r := range add {
				if src.boolAt(r) {
					dst.bools[(baseRow+r)>>6] |= uint64(1) << uint((baseRow+r)&63)
				}
			}
		case columnbatch.TypeBytes:
			baseOff := uint32(len(dst.arena))
			dst.arena = append(dst.arena, src.arena...)
			dst.byteLen = append(dst.byteLen, src.byteLen...)
			for _, off := range src.byteOff {
				dst.byteOff = append(dst.byteOff, baseOff+off)
			}
		}
	}
	cp.rows = baseRow + add
}
