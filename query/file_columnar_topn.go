package query

import (
	"bytes"
	"cmp"
	"errors"
	"math"
	"runtime"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// runFileColumnarProjection executes a direct projected scan (SELECT a, b FROM t WHERE ... [LIMIT n])
// without JSON materialization.
func (p *plan) runFileColumnarProjection(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	r := &e.Result
	if err := r.prepare(p, 0); err != nil {
		return true, err
	}

	var rowsScanned uint64
	var batches uint64
	var peakRows int

	limit := -1
	if p.hasLimit {
		limit = p.limit
		if limit == 0 {
			stats.Workers = 1
			stats.ColumnarScan = true
			stats.ColumnarProjectedCols = len(projCols)
			e.Stats = stats
			return true, nil
		}
	}
	if handled, err := p.tryRunFileColumnarProjectionJIT(e, snapshot, projCols, sc, stats, limit); handled || err != nil {
		return handled, err
	}

	scanErr := snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
		if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, &rowsScanned, &batches, &peakRows); !ok {
			return err
		}

		return p.appendColumnarBatch(r, b, sc, p.where, nil, limit)
	})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil && !errors.Is(scanErr, errStopColumnarScan) {
		return true, scanErr
	}

	stats.ProjectedRows = uint64(r.RowCount)
	e.finishFileColumnarStats(stats, 1, len(projCols), rowsScanned, batches, peakRows)
	return true, nil
}

func (p *plan) appendColumnarBatch(
	r *Result, b *columnbatch.Batch, sc *fileColumnarScratch,
	where *compiledPredicate, sel []uint16, limit int,
) error {
	sel, addCount, err := where.filterColumnar(b, sc.valToBatch, sel, &sc.pred)
	if err != nil || addCount == 0 {
		return err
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
		dst := slices.Grow(r.Columns[ci].Cells, addCount)
		if slot < 0 {
			for k := 0; k < addCount; k++ {
				dst = append(dst, nullCell())
			}
			r.Columns[ci].Cells = dst
			continue
		}
		col := &b.Cols[slot]
		if sel != nil {
			for k := 0; k < addCount; k++ {
				cell := columnarCellAt(col, int(sel[k]), r)
				dst = append(dst, cell)
			}
		} else {
			for k := 0; k < addCount; k++ {
				cell := columnarCellAt(col, k, r)
				dst = append(dst, cell)
			}
		}
		r.Columns[ci].Cells = dst
	}
	r.RowCount += addCount
	if limit >= 0 && r.RowCount >= limit {
		return errStopColumnarScan
	}
	return nil
}

func columnarCellAt(col *columnbatch.Column, row int, r *Result) Cell {
	if col.IsNull(row) {
		return nullCell()
	}
	switch col.Type {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(col.I64[row])}
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(col.F64[row])}
	case columnbatch.TypeBool:
		return columnarBoolCell(col.Bool(row))
	case columnbatch.TypeDecimal:
		return columnarDecimalCell(col.I64[row], col.Scale, r)
	case columnbatch.TypeBytes:
		raw := col.Bytes(row)
		copied := r.fileData.appendBytes(raw)
		return Cell{kind: TypeString, text: byteview.String(copied)}
	default:
		return nullCell()
	}
}

func compareColumnarTyped(typ columnbatch.ColType, ai64, bi64 int64, af, bf float64, ab, bb bool, as, bs []byte, dir Direction) int {
	var c int
	switch typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		c = cmp.Compare(ai64, bi64)
	case columnbatch.TypeFloat64:
		c = cmpFloat64PG(af, bf)
	case columnbatch.TypeBool:
		c = cmpBool(ab, bb)
	case columnbatch.TypeBytes:
		c = bytes.Compare(as, bs)
	}
	return applyOrderDir(c, dir)
}

func (a *columnarGroupKeyVal) compare(b *columnarGroupKeyVal, arenaA, arenaB []byte, dir Direction) int {
	if a.isNull || b.isNull {
		return compareOrderedNulls(a.isNull, b.isNull, dir)
	}
	var as, bs []byte
	if a.typ == columnbatch.TypeBytes {
		as, bs = arenaA[a.strOff:a.strOff+a.strLen], arenaB[b.strOff:b.strOff+b.strLen]
	}
	return compareColumnarTyped(a.typ, a.i64, b.i64, a.f64, b.f64, a.bval, b.bval, as, bs, dir)
}

func compareBatchCellToKeyVal(
	col *columnbatch.Column,
	row int,
	kv *columnarGroupKeyVal,
	arena []byte,
	dir Direction,
) int {
	aNull := col == nil || col.IsNull(row)
	if aNull || kv.isNull {
		return compareOrderedNulls(aNull, kv.isNull, dir)
	}
	var ai64 int64
	var af float64
	var ab bool
	var as, bs []byte
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		ai64 = col.I64[row]
	case columnbatch.TypeFloat64:
		af = col.F64[row]
	case columnbatch.TypeBool:
		ab = col.Bool(row)
	case columnbatch.TypeBytes:
		as, bs = col.Bytes(row), arena[kv.strOff:kv.strOff+kv.strLen]
	}
	return compareColumnarTyped(col.Type, ai64, kv.i64, af, kv.f64, ab, kv.bval, as, bs, dir)
}

func extractBatchKeyVal(col *columnbatch.Column, row int, arena *[]byte) columnarGroupKeyVal {
	if col == nil || col.IsNull(row) {
		if col != nil {
			return columnarGroupKeyVal{isNull: true, typ: col.Type, scale: col.Scale}
		}
		return columnarGroupKeyVal{isNull: true}
	}
	kv := columnarGroupKeyVal{typ: col.Type, scale: col.Scale}
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		kv.i64 = col.I64[row]
	case columnbatch.TypeFloat64:
		kv.f64 = col.F64[row]
	case columnbatch.TypeBool:
		kv.bval = col.Bool(row)
	case columnbatch.TypeBytes:
		raw := col.Bytes(row)
		kv.strOff = len(*arena)
		kv.strLen = len(raw)
		*arena = append(*arena, raw...)
	}
	return kv
}

// columnarTopNHeap maintains a bounded max-heap of at most limit winning rows
// (worst winner at index 0) with zero Go pointers per row so warm Top-N scans
// allocate nothing.
type columnarTopNHeap struct {
	limit              int
	numOrder           int
	numProj            int
	orderDirs          []Direction
	slots              []int                 // heap of slot indices into orderVals/projVals
	orderVals          []columnarGroupKeyVal // stride numOrder per slot
	projVals           []columnarGroupKeyVal // stride numProj per slot
	arena              []byte
	arenaTmp           []byte
	liveBytes          int
	count              int
	vcsdPool           *vcsdParPool
	vcsdPoolCleanup    runtime.Cleanup
	vcsdPoolHasCleanup bool
}

func (h *columnarTopNHeap) reset(limit int, order []planOrder, numProj int) {
	h.limit = limit
	h.numOrder = len(order)
	h.numProj = numProj
	h.orderDirs = resetSliceCap(h.orderDirs, len(order))
	for i := range order {
		h.orderDirs[i] = order[i].dir
	}
	h.slots = h.slots[:0]
	h.orderVals = h.orderVals[:0]
	h.projVals = h.projVals[:0]
	h.arena = h.arena[:0]
	h.arenaTmp = h.arenaTmp[:0]
	h.liveBytes = 0
	h.count = 0
}

func (h *columnarTopNHeap) release() {
	if h.vcsdPoolHasCleanup {
		h.vcsdPoolCleanup.Stop()
		h.vcsdPoolHasCleanup = false
	}
	if h.vcsdPool != nil {
		h.vcsdPool.stop()
		h.vcsdPool = nil
	}
	h.orderDirs = nil
	h.slots = nil
	h.orderVals = nil
	h.projVals = nil
	h.arena = nil
	h.arenaTmp = nil
	h.liveBytes = 0
	h.count = 0
}

func compactKeyValArena(vals []columnarGroupKeyVal, src, dst []byte) []byte {
	for i := range vals {
		kv := &vals[i]
		if !kv.isNull && kv.typ == columnbatch.TypeBytes && kv.strLen > 0 {
			off := len(dst)
			dst = append(dst, src[kv.strOff:kv.strOff+kv.strLen]...)
			kv.strOff = off
		}
	}
	return dst
}

// compactArenaIfNeeded reclaims dead string bytes left behind by evicted heap
// winners so pathological eviction orders stay bounded to O(live winners).
func (h *columnarTopNHeap) compactArenaIfNeeded() {
	if len(h.arena) <= 64*1024 || len(h.arena) <= h.liveBytes*4 {
		return
	}
	dst := compactKeyValArena(h.orderVals, h.arena, h.arenaTmp[:0])
	dst = compactKeyValArena(h.projVals, h.arena, dst)
	h.arenaTmp = h.arena[:0]
	h.arena = dst
	h.liveBytes = len(dst)
}

// worse reports whether slotA sorts strictly AFTER slotB (so slotA should sit
// closer to the max-heap root and be evicted first).
func (h *columnarTopNHeap) worse(slotA, slotB int) bool {
	baseA := slotA * h.numOrder
	baseB := slotB * h.numOrder
	for i := 0; i < h.numOrder; i++ {
		c := h.orderVals[baseA+i].compare(&h.orderVals[baseB+i], h.arena, h.arena, h.orderDirs[i])
		if c != 0 {
			return c > 0
		}
	}
	return false
}

func (h *columnarTopNHeap) siftUp(idx int) {
	for idx > 0 {
		parent := (idx - 1) >> 1
		if !h.worse(h.slots[idx], h.slots[parent]) {
			break
		}
		h.slots[idx], h.slots[parent] = h.slots[parent], h.slots[idx]
		idx = parent
	}
}

func (h *columnarTopNHeap) siftDown(idx int) {
	n := len(h.slots)
	for {
		left := (idx << 1) + 1
		if left >= n {
			break
		}
		largest := left
		if right := left + 1; right < n && h.worse(h.slots[right], h.slots[left]) {
			largest = right
		}
		if !h.worse(h.slots[largest], h.slots[idx]) {
			break
		}
		h.slots[idx], h.slots[largest] = h.slots[largest], h.slots[idx]
		idx = largest
	}
}

func (h *columnarTopNHeap) fillSlots(dst []columnarGroupKeyVal, base int, b *columnbatch.Batch, row int, slots []int, replacing bool) []columnarGroupKeyVal {
	for i, s := range slots {
		var col *columnbatch.Column
		if s >= 0 {
			col = &b.Cols[s]
		}
		if replacing {
			h.liveBytes -= dst[base+i].strLen
		}
		kv := extractBatchKeyVal(col, row, &h.arena)
		h.liveBytes += kv.strLen
		if replacing {
			dst[base+i] = kv
		} else {
			dst = append(dst, kv)
		}
	}
	return dst
}

func (h *columnarTopNHeap) pushFromBatch(
	b *columnbatch.Batch,
	row int,
	orderSlots []int,
	projSlots []int,
) {
	if h.count < h.limit {
		slot := h.count
		h.count++
		h.orderVals = h.fillSlots(h.orderVals, 0, b, row, orderSlots, false)
		h.projVals = h.fillSlots(h.projVals, 0, b, row, projSlots, false)
		h.slots = append(h.slots, slot)
		h.siftUp(len(h.slots) - 1)
		return
	}
	slot := h.slots[0]
	h.orderVals = h.fillSlots(h.orderVals, slot*h.numOrder, b, row, orderSlots, true)
	h.projVals = h.fillSlots(h.projVals, slot*h.numProj, b, row, projSlots, true)
	h.siftDown(0)
	h.compactArenaIfNeeded()
}

func (h *columnarTopNHeap) cloneKeyVal(kv columnarGroupKeyVal, srcArena []byte) columnarGroupKeyVal {
	if !kv.isNull && kv.typ == columnbatch.TypeBytes {
		raw := srcArena[kv.strOff : kv.strOff+kv.strLen]
		kv.strOff = len(h.arena)
		h.arena = append(h.arena, raw...)
		h.liveBytes += len(raw)
	}
	return kv
}

func (h *columnarTopNHeap) mergeFrom(src *columnarTopNHeap) {
	for _, srcSlot := range src.slots {
		oSrc := srcSlot * src.numOrder
		pSrc := srcSlot * src.numProj
		if h.count < h.limit {
			slot := h.count
			h.count++
			for i := 0; i < h.numOrder; i++ {
				h.orderVals = append(h.orderVals, h.cloneKeyVal(src.orderVals[oSrc+i], src.arena))
			}
			for i := 0; i < h.numProj; i++ {
				h.projVals = append(h.projVals, h.cloneKeyVal(src.projVals[pSrc+i], src.arena))
			}
			h.slots = append(h.slots, slot)
			h.siftUp(len(h.slots) - 1)
			continue
		}
		worstSlot := h.slots[0]
		wBase := worstSlot * h.numOrder
		better := false
		for i := 0; i < h.numOrder; i++ {
			c := src.orderVals[oSrc+i].compare(&h.orderVals[wBase+i], src.arena, h.arena, h.orderDirs[i])
			if c != 0 {
				better = c < 0
				break
			}
		}
		if !better {
			continue
		}
		for i := 0; i < h.numOrder; i++ {
			h.liveBytes -= h.orderVals[wBase+i].strLen
			h.orderVals[wBase+i] = h.cloneKeyVal(src.orderVals[oSrc+i], src.arena)
		}
		pBase := worstSlot * h.numProj
		for i := 0; i < h.numProj; i++ {
			h.liveBytes -= h.projVals[pBase+i].strLen
			h.projVals[pBase+i] = h.cloneKeyVal(src.projVals[pSrc+i], src.arena)
		}
		h.siftDown(0)
		h.compactArenaIfNeeded()
	}
}

// runFileColumnarTopN executes SELECT ... FROM t [WHERE ...] ORDER BY ... LIMIT k
// directly over ScanColumnarInto / ScanColumnarParallel using a bounded max-heap
// of size k with fast first-key rejection and zero JSON materialization.
func (p *plan) columnarTopNEligible() bool {
	for _, pc := range p.columns {
		if pc.value < 0 {
			return false
		}
	}
	return true
}

func mergeTopNWorkers(dst *columnarTopNHeap, ws []fileColumnarWorker, unbounded bool) (batches uint64, peakRows int, ok bool) {
	if unbounded {
		totalCount := 0
		for w := range ws {
			totalCount += ws[w].topN.count
		}
		if totalCount > maxUnboundedOrderRows {
			return 0, 0, false
		}
	}
	for w := range ws {
		batches += ws[w].batches
		if ws[w].peakRows > peakRows {
			peakRows = ws[w].peakRows
		}
		if dst != &ws[w].topN {
			dst.mergeFrom(&ws[w].topN)
		}
	}
	return batches, peakRows, true
}

type topNParallelScanCtx struct {
	p          *plan
	e          *Exec
	sc         *fileColumnarScratch
	ws         []fileColumnarWorker
	orderSlots []int
	projSlots  []int
	dir0       Direction
	os0        int
	numOrder   int
	k          int
}

func (tc *topNParallelScanCtx) processBatch(b *columnbatch.Batch, h *columnarTopNHeap, pred *columnarPredScratch) error {
	p, sc, orderSlots, projSlots, dir0, os0, numOrder, k := tc.p, tc.sc, tc.orderSlots, tc.projSlots, tc.dir0, tc.os0, tc.numOrder, tc.k
	if hasDynamicTopNCol(b, orderSlots, projSlots) {
		return errColumnarNeedFallback
	}
	sel, active, err := p.where.filterColumnar(b, sc.valToBatch, nil, pred)
	if err != nil || active == 0 {
		return err
	}
	filtered := sel != nil
	var col0 *columnbatch.Column
	if os0 >= 0 {
		col0 = &b.Cols[os0]
	}
	// Specialized inner loop for non-null float64 or int64 primary sort key
	// once the heap is full (rejects >99.9% of rows in 1 compare).
	if col0 != nil && !col0.HasNulls() {
		desc := dir0.descending()
		switch col0.Type {
		case columnbatch.TypeFloat64:
			f64 := col0.F64
			for idx := 0; idx < active; idx++ {
				row := idx
				if filtered {
					row = int(sel[idx])
				}
				if h.count == k {
					w0 := &h.orderVals[h.slots[0]*numOrder]
					if !w0.isNull {
						v := f64[row]
						if (desc && v < w0.f64) || (!desc && v > w0.f64) {
							continue
						}
						if ((desc && !(v > w0.f64)) || (!desc && !(v < w0.f64))) && !rowBeatsHeapRoot(b, row, h, orderSlots, 0) {
							continue
						}
					} else if !rowBeatsHeapRoot(b, row, h, orderSlots, 0) {
						continue
					}
				}
				h.pushFromBatch(b, row, orderSlots, projSlots)
			}
			return nil
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			i64 := col0.I64
			for idx := 0; idx < active; idx++ {
				row := idx
				if filtered {
					row = int(sel[idx])
				}
				if h.count == k {
					w0 := &h.orderVals[h.slots[0]*numOrder]
					if !w0.isNull {
						v := i64[row]
						if (desc && v < w0.i64) || (!desc && v > w0.i64) {
							continue
						}
						if v == w0.i64 && !rowBeatsHeapRoot(b, row, h, orderSlots, 1) {
							continue
						}
					} else if !rowBeatsHeapRoot(b, row, h, orderSlots, 0) {
						continue
					}
				}
				h.pushFromBatch(b, row, orderSlots, projSlots)
			}
			return nil
		}
	}
	// General typed loop (nullable columns, bytes, bool).
	for idx := 0; idx < active; idx++ {
		row := idx
		if filtered {
			row = int(sel[idx])
		}
		if h.count == k && !rowBeatsHeapRoot(b, row, h, orderSlots, 0) {
			continue
		}
		h.pushFromBatch(b, row, orderSlots, projSlots)
	}
	return nil
}

func runTopNParallelBatch(rawCtx any, w int, b *columnbatch.Batch) error {
	tc := rawCtx.(*topNParallelScanCtx)
	ww := &tc.ws[w]
	if ok, err := tc.e.Workspace.acceptColumnarBatch(b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
		return err
	}
	return tc.processBatch(b, &ww.topN, &ww.pred)
}

func (p *plan) runFileColumnarTopN(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	k := p.limit
	if k == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
		return true, nil
	}
	if !p.columnarTopNEligible() {
		return false, nil
	}
	if handled, err := p.tryRunFileColumnarTopNJIT(e, snapshot, projCols, sc, stats); handled || err != nil {
		return handled, err
	}
	if handled, err := p.tryRunFileColumnarVCSDTextTopN(e, snapshot, projCols, sc, stats); handled || err != nil {
		return handled, err
	}

	orderSlots, projSlots := p.fillTopNSlots(sc)
	tc := &sc.topNParCtx
	*tc = topNParallelScanCtx{
		p: p, e: e, sc: sc,
		orderSlots: orderSlots, projSlots: projSlots,
		dir0: p.order[0].dir, os0: orderSlots[0], numOrder: len(p.order), k: k,
	}

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	workers := columnarScanWorkerCount(stats.Workers, snapshot.Len())

	sc.topN.reset(k, p.order, len(p.columns))
	var scanErr error
	if workers == 1 {
		scanErr = snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			return tc.processBatch(b, &sc.topN, &sc.pred)
		})
	} else {
		ws := sc.ensureWorkers(workers)
		resetColumnarWorkerStats(ws)
		for w := 0; w < workers; w++ {
			ws[w].topN.reset(k, p.order, len(p.columns))
		}
		tc.ws = ws
		scanErr = snapshot.ScanColumnarParallelCtxInto(&sc.colParScan, workers, projCols, tc, runTopNParallelBatch)
		tc.ws = nil
		if scanErr == nil {
			rowsScanned, _, _ = sumColumnarWorkerStats(ws)
			batches, peakRows, _ = mergeTopNWorkers(&sc.topN, ws, false)
		}
	}
	*tc = topNParallelScanCtx{}
	if scanErr != nil {
		return columnarScanErr(scanErr)
	}

	outRows, err := p.emitColumnarTopNWinners(e, &sc.topN, sc.topN.slots)
	if err != nil {
		return true, err
	}

	stats.ProjectedRows = uint64(outRows)
	e.finishFileColumnarStats(stats, workers, len(projCols), rowsScanned, batches, peakRows)
	return true, nil
}

func (p *plan) emitColumnarTopNWinners(e *Exec, h *columnarTopNHeap, winners []int) (int, error) {
	numOrder := h.numOrder
	slices.SortFunc(winners, func(a, b int) int {
		baseA := a * numOrder
		baseB := b * numOrder
		for i := 0; i < numOrder; i++ {
			if c := h.orderVals[baseA+i].compare(&h.orderVals[baseB+i], h.arena, h.arena, h.orderDirs[i]); c != 0 {
				return c
			}
		}
		return 0
	})
	outRows := len(winners)
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return 0, err
	}
	numProj := len(p.columns)
	for rowOut, slot := range winners {
		pBase := slot * numProj
		for ci := range numProj {
			r.Columns[ci].Cells[rowOut] = h.projVals[pBase+ci].cell(h.arena, r)
		}
	}
	r.RowCount = outRows
	return outRows, nil
}

func rowBeatsHeapRoot(
	b *columnbatch.Batch,
	row int,
	h *columnarTopNHeap,
	orderSlots []int,
	startKey int,
) bool {
	worstSlot := h.slots[0]
	wBase := worstSlot * h.numOrder
	for i := startKey; i < h.numOrder; i++ {
		var col *columnbatch.Column
		if os := orderSlots[i]; os >= 0 {
			col = &b.Cols[os]
		}
		c := compareBatchCellToKeyVal(col, row, &h.orderVals[wBase+i], h.arena, h.orderDirs[i])
		if c != 0 {
			return c < 0
		}
	}
	return false
}
