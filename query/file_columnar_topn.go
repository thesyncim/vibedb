package query

import (
	"bytes"
	"errors"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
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
	if err := prepareResult(r, p, 0); err != nil {
		return true, err
	}
	for i := range r.Columns {
		r.Columns[i].Cells = r.Columns[i].Cells[:0]
	}
	r.RowCount = 0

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

	scanErr := snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
		if ok, err := acceptColumnarBatch(&e.Workspace, b.Rows, &rowsScanned, &batches, &peakRows); !ok {
			return err
		}

		var sel []uint16
		filtered := false
		if p.where != nil {
			var ok bool
			sel, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, nil, &sc.pred)
			if !ok {
				return errColumnarNeedFallback
			}
			filtered = true
			if len(sel) == 0 {
				return nil
			}
		}

		addCount := b.Rows
		if filtered {
			addCount = len(sel)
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
			dst := r.Columns[ci].Cells
			if slot < 0 {
				for k := 0; k < addCount; k++ {
					dst = append(dst, nullCell())
				}
				r.Columns[ci].Cells = dst
				continue
			}
			col := &b.Cols[slot]
			if filtered {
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
	})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil && !errors.Is(scanErr, errStopColumnarScan) {
		return true, scanErr
	}

	stats.Workers = 1
	stats.RowsScanned = rowsScanned
	stats.ProjectedRows = uint64(r.RowCount)
	stats.Batches = batches
	stats.PeakBatchRows = peakRows
	stats.ColumnarScan = true
	stats.ColumnarProjectedCols = len(projCols)
	e.Stats = stats
	return true, nil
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
		if col.Bool(row) {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
		return Cell{kind: TypeBool, raw: falseBytes}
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

// --- Columnar Ordered Comparison & Bounded Top-N Heap ---

func compareColumnarKeyVal(a, b *columnarGroupKeyVal, arenaA, arenaB []byte, dir Direction) int {
	if a.isNull || b.isNull {
		return compareOrderedNulls(a.isNull, b.isNull, dir)
	}
	var cmp int
	switch a.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		switch {
		case a.i64 < b.i64:
			cmp = -1
		case a.i64 > b.i64:
			cmp = 1
		}
	case columnbatch.TypeFloat64:
		af, bf := a.f64, b.f64
		switch {
		case af < bf:
			cmp = -1
		case af > bf:
			cmp = 1
		case math.IsNaN(af) && !math.IsNaN(bf):
			cmp = 1
		case !math.IsNaN(af) && math.IsNaN(bf):
			cmp = -1
		}
	case columnbatch.TypeBool:
		if a.bval != b.bval {
			if !a.bval {
				cmp = -1
			} else {
				cmp = 1
			}
		}
	case columnbatch.TypeBytes:
		cmp = bytes.Compare(arenaA[a.strOff:a.strOff+a.strLen], arenaB[b.strOff:b.strOff+b.strLen])
	}
	if dir.descending() {
		return -cmp
	}
	return cmp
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
	var cmp int
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		av, bv := col.I64[row], kv.i64
		if av < bv {
			cmp = -1
		} else if av > bv {
			cmp = 1
		}
	case columnbatch.TypeFloat64:
		af, bf := col.F64[row], kv.f64
		switch {
		case af < bf:
			cmp = -1
		case af > bf:
			cmp = 1
		case math.IsNaN(af) && !math.IsNaN(bf):
			cmp = 1
		case !math.IsNaN(af) && math.IsNaN(bf):
			cmp = -1
		}
	case columnbatch.TypeBool:
		av, bv := col.Bool(row), kv.bval
		if av != bv {
			if !av {
				cmp = -1
			} else {
				cmp = 1
			}
		}
	case columnbatch.TypeBytes:
		cmp = bytes.Compare(col.Bytes(row), arena[kv.strOff:kv.strOff+kv.strLen])
	}
	if dir.descending() {
		return -cmp
	}
	return cmp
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
	limit     int
	numOrder  int
	numProj   int
	orderDirs []Direction
	slots     []int                 // heap of slot indices into orderVals/projVals
	orderVals []columnarGroupKeyVal // stride numOrder per slot
	projVals  []columnarGroupKeyVal // stride numProj per slot
	arena     []byte
	arenaTmp  []byte
	liveBytes int
	count     int
}

func (h *columnarTopNHeap) reset(limit int, order []planOrder, numProj int) {
	h.limit = limit
	h.numOrder = len(order)
	h.numProj = numProj
	if cap(h.orderDirs) < len(order) {
		h.orderDirs = make([]Direction, len(order))
	} else {
		h.orderDirs = h.orderDirs[:len(order)]
	}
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
	h.orderDirs = nil
	h.slots = nil
	h.orderVals = nil
	h.projVals = nil
	h.arena = nil
	h.arenaTmp = nil
	h.liveBytes = 0
	h.count = 0
}

// compactArenaIfNeeded reclaims dead string bytes left behind by evicted heap
// winners so pathological eviction orders stay bounded to O(live winners).
func (h *columnarTopNHeap) compactArenaIfNeeded() {
	if len(h.arena) <= 64*1024 || len(h.arena) <= h.liveBytes*4 {
		return
	}
	dst := h.arenaTmp[:0]
	for i := range h.orderVals {
		kv := &h.orderVals[i]
		if !kv.isNull && kv.typ == columnbatch.TypeBytes && kv.strLen > 0 {
			off := len(dst)
			dst = append(dst, h.arena[kv.strOff:kv.strOff+kv.strLen]...)
			kv.strOff = off
		}
	}
	for i := range h.projVals {
		kv := &h.projVals[i]
		if !kv.isNull && kv.typ == columnbatch.TypeBytes && kv.strLen > 0 {
			off := len(dst)
			dst = append(dst, h.arena[kv.strOff:kv.strOff+kv.strLen]...)
			kv.strOff = off
		}
	}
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
		c := compareColumnarKeyVal(&h.orderVals[baseA+i], &h.orderVals[baseB+i], h.arena, h.arena, h.orderDirs[i])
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

func (h *columnarTopNHeap) pushFromBatch(
	b *columnbatch.Batch,
	row int,
	orderSlots []int,
	projSlots []int,
) {
	if h.count < h.limit {
		slot := h.count
		h.count++
		for _, os := range orderSlots {
			var col *columnbatch.Column
			if os >= 0 {
				col = &b.Cols[os]
			}
			kv := extractBatchKeyVal(col, row, &h.arena)
			h.liveBytes += kv.strLen
			h.orderVals = append(h.orderVals, kv)
		}
		for _, ps := range projSlots {
			var col *columnbatch.Column
			if ps >= 0 {
				col = &b.Cols[ps]
			}
			kv := extractBatchKeyVal(col, row, &h.arena)
			h.liveBytes += kv.strLen
			h.projVals = append(h.projVals, kv)
		}
		h.slots = append(h.slots, slot)
		h.siftUp(len(h.slots) - 1)
		return
	}
	// Replace worst element at heap root (h.slots[0]).
	slot := h.slots[0]
	oBase := slot * h.numOrder
	for i, os := range orderSlots {
		var col *columnbatch.Column
		if os >= 0 {
			col = &b.Cols[os]
		}
		h.liveBytes -= h.orderVals[oBase+i].strLen
		kv := extractBatchKeyVal(col, row, &h.arena)
		h.liveBytes += kv.strLen
		h.orderVals[oBase+i] = kv
	}
	pBase := slot * h.numProj
	for i, ps := range projSlots {
		var col *columnbatch.Column
		if ps >= 0 {
			col = &b.Cols[ps]
		}
		h.liveBytes -= h.projVals[pBase+i].strLen
		kv := extractBatchKeyVal(col, row, &h.arena)
		h.liveBytes += kv.strLen
		h.projVals[pBase+i] = kv
	}
	h.siftDown(0)
	h.compactArenaIfNeeded()
}

func (h *columnarTopNHeap) mergeFrom(src *columnarTopNHeap) {
	for _, srcSlot := range src.slots {
		oSrc := srcSlot * src.numOrder
		pSrc := srcSlot * src.numProj
		if h.count < h.limit {
			slot := h.count
			h.count++
			for i := 0; i < h.numOrder; i++ {
				kv := src.orderVals[oSrc+i]
				if !kv.isNull && kv.typ == columnbatch.TypeBytes {
					raw := src.arena[kv.strOff : kv.strOff+kv.strLen]
					kv.strOff = len(h.arena)
					h.arena = append(h.arena, raw...)
					h.liveBytes += len(raw)
				}
				h.orderVals = append(h.orderVals, kv)
			}
			for i := 0; i < h.numProj; i++ {
				kv := src.projVals[pSrc+i]
				if !kv.isNull && kv.typ == columnbatch.TypeBytes {
					raw := src.arena[kv.strOff : kv.strOff+kv.strLen]
					kv.strOff = len(h.arena)
					h.arena = append(h.arena, raw...)
					h.liveBytes += len(raw)
				}
				h.projVals = append(h.projVals, kv)
			}
			h.slots = append(h.slots, slot)
			h.siftUp(len(h.slots) - 1)
			continue
		}
		// Compare srcSlot against h's worst element at h.slots[0].
		worstSlot := h.slots[0]
		wBase := worstSlot * h.numOrder
		better := false
		for i := 0; i < h.numOrder; i++ {
			c := compareColumnarKeyVal(&src.orderVals[oSrc+i], &h.orderVals[wBase+i], src.arena, h.arena, h.orderDirs[i])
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
			kv := src.orderVals[oSrc+i]
			if !kv.isNull && kv.typ == columnbatch.TypeBytes {
				raw := src.arena[kv.strOff : kv.strOff+kv.strLen]
				kv.strOff = len(h.arena)
				h.arena = append(h.arena, raw...)
				h.liveBytes += len(raw)
			}
			h.orderVals[wBase+i] = kv
		}
		pBase := worstSlot * h.numProj
		for i := 0; i < h.numProj; i++ {
			h.liveBytes -= h.projVals[pBase+i].strLen
			kv := src.projVals[pSrc+i]
			if !kv.isNull && kv.typ == columnbatch.TypeBytes {
				raw := src.arena[kv.strOff : kv.strOff+kv.strLen]
				kv.strOff = len(h.arena)
				h.arena = append(h.arena, raw...)
				h.liveBytes += len(raw)
			}
			h.projVals[pBase+i] = kv
		}
		h.siftDown(0)
		h.compactArenaIfNeeded()
	}
}

// runFileColumnarTopN executes SELECT ... FROM t [WHERE ...] ORDER BY ... LIMIT k
// directly over ScanColumnarInto / ScanColumnarParallel using a bounded max-heap
// of size k with fast first-key rejection and zero JSON materialization.
func (p *plan) runFileColumnarTopN(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	k := p.limit
	if k == 0 {
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return true, err
		}
		stats.Workers = 1
		stats.ColumnarScan = true
		stats.ColumnarProjectedCols = len(projCols)
		e.Stats = stats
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

	dir0 := p.order[0].dir
	os0 := orderSlots[0]
	numOrder := len(p.order)

	processBatch := func(b *columnbatch.Batch, h *columnarTopNHeap, pred *columnarPredScratch) error {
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

		var sel []uint16
		filtered := false
		if p.where != nil {
			var ok bool
			sel, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, nil, pred)
			if !ok {
				return errColumnarNeedFallback
			}
			filtered = true
			if len(sel) == 0 {
				return nil
			}
		}

		active := b.Rows
		if filtered {
			active = len(sel)
		}

		var col0 *columnbatch.Column
		if os0 >= 0 {
			col0 = &b.Cols[os0]
		}

		// Specialized inner loop for the hottest case: non-null float64 or int64
		// primary sort key once the heap is full (rejects >99.9% of rows in 1 compare).
		if col0 != nil && !col0.HasNulls() {
			switch col0.Type {
			case columnbatch.TypeFloat64:
				f64 := col0.F64
				desc := dir0.descending()
				for idx := 0; idx < active; idx++ {
					row := idx
					if filtered {
						row = int(sel[idx])
					}
					if h.count == k {
						worstSlot := h.slots[0]
						w0 := &h.orderVals[worstSlot*numOrder]
						if !w0.isNull {
							v := f64[row]
							if desc {
								if v < w0.f64 {
									continue
								}
								if !(v > w0.f64) {
									if !rowBeatsHeapRoot(b, row, h, orderSlots, 0) {
										continue
									}
								}
							} else {
								if v > w0.f64 {
									continue
								}
								if !(v < w0.f64) {
									if !rowBeatsHeapRoot(b, row, h, orderSlots, 0) {
										continue
									}
								}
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
				desc := dir0.descending()
				for idx := 0; idx < active; idx++ {
					row := idx
					if filtered {
						row = int(sel[idx])
					}
					if h.count == k {
						worstSlot := h.slots[0]
						w0 := &h.orderVals[worstSlot*numOrder]
						if !w0.isNull {
							v := i64[row]
							if desc {
								if v < w0.i64 {
									continue
								}
								if v == w0.i64 {
									if !rowBeatsHeapRoot(b, row, h, orderSlots, 1) {
										continue
									}
								}
							} else {
								if v > w0.i64 {
									continue
								}
								if v == w0.i64 {
									if !rowBeatsHeapRoot(b, row, h, orderSlots, 1) {
										continue
									}
								}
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

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	workers := stats.Workers
	if workers < 1 || snapshot.Len() < columnarParallelMinRows {
		workers = 1
	}

	sc.topN.reset(k, p.order, len(p.columns))
	var scanErr error
	if workers == 1 {
		scanErr = snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := acceptColumnarBatch(&e.Workspace, b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			return processBatch(b, &sc.topN, &sc.pred)
		})
	} else {
		ws := sc.ensureWorkers(workers)
		for w := 0; w < workers; w++ {
			ws[w].topN.reset(k, p.order, len(p.columns))
			ws[w].rowsScanned = 0
			ws[w].batches = 0
			ws[w].peakRows = 0
		}
		scanErr = snapshot.ScanColumnarParallel(workers, projCols, func(w int, b *columnbatch.Batch) error {
			ww := &ws[w]
			if ok, err := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
				return err
			}
			return processBatch(b, &ww.topN, &ww.pred)
		})
		if scanErr == nil {
			for w := 0; w < workers; w++ {
				ww := &ws[w]
				rowsScanned += ww.rowsScanned
				batches += ww.batches
				if ww.peakRows > peakRows {
					peakRows = ww.peakRows
				}
				sc.topN.mergeFrom(&ww.topN)
			}
		}
	}
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	// Sort the <= k winners in exact ORDER BY order.
	winners := sc.topN.slots
	slices.SortFunc(winners, func(a, b int) int {
		baseA := a * numOrder
		baseB := b * numOrder
		for i := 0; i < numOrder; i++ {
			c := compareColumnarKeyVal(&sc.topN.orderVals[baseA+i], &sc.topN.orderVals[baseB+i], sc.topN.arena, sc.topN.arena, sc.topN.orderDirs[i])
			if c != 0 {
				return c
			}
		}
		return 0
	})

	outRows := len(winners)
	r := &e.Result
	if err := prepareResult(r, p, outRows); err != nil {
		return true, err
	}
	numProj := len(p.columns)
	for rowOut, slot := range winners {
		pBase := slot * numProj
		for ci := 0; ci < numProj; ci++ {
			r.Columns[ci].Cells[rowOut] = columnarGroupKeyCell(&sc.topN.projVals[pBase+ci], sc.topN.arena, r)
		}
	}
	r.RowCount = outRows

	stats.Workers = workers
	stats.RowsScanned = rowsScanned
	stats.ProjectedRows = uint64(outRows)
	stats.Batches = batches
	stats.PeakBatchRows = peakRows
	stats.ColumnarScan = true
	stats.ColumnarProjectedCols = len(projCols)
	e.Stats = stats
	return true, nil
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
