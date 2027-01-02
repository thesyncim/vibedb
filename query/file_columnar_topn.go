package query

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"math"
	"runtime"
	"slices"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/scratchlease"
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

// --- Columnar Ordered Comparison & Bounded Top-N Heap ---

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

const vcsdTopKMaxTieKeys = 15

type vcsdTopKKey struct {
	k          int
	minMode    bool
	nullsFirst bool
}

var vcsdTopKCache struct {
	mu sync.RWMutex
	m  map[vcsdTopKKey]*exprjit.DynamicTopKExecutor
}

func getVCSDTopKExecutor(k int, minMode, nullsFirst bool) *exprjit.DynamicTopKExecutor {
	key := vcsdTopKKey{k: k, minMode: minMode, nullsFirst: nullsFirst}
	vcsdTopKCache.mu.RLock()
	ex := vcsdTopKCache.m[key]
	vcsdTopKCache.mu.RUnlock()
	if ex != nil {
		return ex
	}
	vcsdTopKCache.mu.Lock()
	defer vcsdTopKCache.mu.Unlock()
	if ex = vcsdTopKCache.m[key]; ex != nil {
		return ex
	}
	var err error
	if ex, err = exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
		K: k, MinMode: minMode, NullsFirst: nullsFirst, Cache: getVCSDInstantJIT().Cache(),
	}); err != nil {
		return nil
	}
	if vcsdTopKCache.m == nil {
		vcsdTopKCache.m = make(map[vcsdTopKKey]*exprjit.DynamicTopKExecutor, 8)
	}
	if len(vcsdTopKCache.m) >= 64 {
		for ok := range vcsdTopKCache.m {
			delete(vcsdTopKCache.m, ok)
			break
		}
	}
	vcsdTopKCache.m[key] = ex
	return ex
}

type vcsdTopKTieCtx struct {
	cols       [vcsdTopKMaxTieKeys]*vcsdCachedCol
	dirs       [vcsdTopKMaxTieKeys]Direction
	nKeys      int
	tieBreakFn func(int32, int32) int
	execs      map[vcsdTopKKey]*exprjit.DynamicTopKExecutor
	winNull    []bool
}

func (tc *vcsdTopKTieCtx) compareTie(rowA, rowB int32) int {
	ra, rb := int(rowA), int(rowB)
	for i := range tc.nKeys {
		c := tc.cols[i]
		dir := tc.dirs[i]
		var aNull, bNull bool
		if c.hasNulls {
			aNull = (c.nulls[ra>>6] & (uint64(1) << uint(ra&63))) != 0
			bNull = (c.nulls[rb>>6] & (uint64(1) << uint(rb&63))) != 0
		}
		if aNull || bNull {
			if aNull && bNull {
				continue
			}
			return compareOrderedNulls(aNull, bNull, dir)
		}
		var d int
		switch c.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool:
			d = cmp.Compare(c.vals[ra], c.vals[rb])
		case columnbatch.TypeFloat64:
			d = cmpFloat64PG(c.f64[ra], c.f64[rb])
		case columnbatch.TypeBytes:
			d = vcsdStrViewCompare(c.strViews[ra], c.strViews[rb], c.strArena)
		}
		if d != 0 {
			return applyOrderDir(d, dir)
		}
	}
	return 0
}

func (tc *vcsdTopKTieCtx) ensureExec(k int, minMode, nullsFirst bool) *exprjit.DynamicTopKExecutor {
	key := vcsdTopKKey{k: k, minMode: minMode, nullsFirst: nullsFirst}
	if ex := tc.execs[key]; ex != nil {
		return ex
	}
	ex, err := exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
		K: k, MinMode: minMode, NullsFirst: nullsFirst, TieBreak: tc.tieBreakFn,
		Cache: getVCSDInstantJIT().Cache(),
	})
	if err != nil {
		return nil
	}
	if tc.execs == nil {
		tc.execs = make(map[vcsdTopKKey]*exprjit.DynamicTopKExecutor, 4)
	}
	if len(tc.execs) >= 16 {
		for old := range tc.execs {
			delete(tc.execs, old)
			break
		}
	}
	tc.execs[key] = ex
	return ex
}

var vcsdTopKTiePool scratchlease.Pool[vcsdTopKTieCtx]

func sortVCSDTopKWinnersFull[T cmp.Ordered](idxs []int32, scores []T, nulls []bool, desc, nullsFirst bool, tieBreak func(int32, int32) int) {
	better := func(ai int32, as T, an bool, bi int32, bs T, bn bool) bool {
		if an || bn {
			if an != bn {
				return an == nullsFirst
			}
		} else if as != bs {
			if desc {
				return as > bs
			}
			return as < bs
		}
		if tieBreak != nil {
			if c := tieBreak(ai, bi); c != 0 {
				return c < 0
			}
		}
		return ai < bi
	}
	for i := 1; i < len(idxs); i++ {
		iv, sv, nv, j := idxs[i], scores[i], nulls[i], i-1
		for j >= 0 && better(iv, sv, nv, idxs[j], scores[j], nulls[j]) {
			idxs[j+1], scores[j+1], nulls[j+1] = idxs[j], scores[j], nulls[j]
			j--
		}
		idxs[j+1], scores[j+1], nulls[j+1] = iv, sv, nv
	}
}

func sortTopKWinners[T cmp.Ordered](idxs []int32, scores []T, desc bool) {
	for i := 1; i < len(idxs); i++ {
		iv, sv, j := idxs[i], scores[i], i-1
		for j >= 0 && ((desc && sv > scores[j]) || (!desc && sv < scores[j]) || (sv == scores[j] && iv < idxs[j])) {
			idxs[j+1], scores[j+1] = idxs[j], scores[j]
			j--
		}
		idxs[j+1], scores[j+1] = iv, sv
	}
}

func appendStrView16Bytes(r *Result, v exprjit.StringView16, arena []byte) ([]byte, bool) {
	if v.Len <= exprjit.StringView16MaxInline {
		var buf [exprjit.StringView16MaxInline]byte
		binary.BigEndian.PutUint32(buf[0:4], v.Prefix)
		binary.BigEndian.PutUint64(buf[4:12], v.Tail)
		return r.fileData.appendBytes(buf[:v.Len]), true
	}
	arenaLen := uint64(len(arena))
	if v.Tail > arenaLen || uint64(v.Len) > arenaLen-v.Tail {
		return nil, false
	}
	return r.fileData.appendBytes(arena[v.Tail : v.Tail+uint64(v.Len)]), true
}

func validateVCSDProjectedCols(p *plan, sc *fileColumnarScratch, cols []*vcsdCachedCol) bool {
	for _, pc := range p.columns {
		if pc.value < 0 || pc.value >= len(sc.valToBatch) {
			return false
		}
		slot := sc.valToBatch[pc.value]
		if slot < 0 {
			continue
		}
		if slot >= len(cols) {
			return false
		}
		switch cols[slot].colType {
		case columnbatch.TypeInt64, columnbatch.TypeFloat64, columnbatch.TypeBytes, columnbatch.TypeDecimal, columnbatch.TypeBool:
		default:
			return false
		}
	}
	return true
}

func gatherVCSDProjectedCells(p *plan, r *Result, sc *fileColumnarScratch, cols []*vcsdCachedCol, idxs []uint32) bool {
	nOut := len(idxs)
	for ci, pc := range p.columns {
		slot := sc.valToBatch[pc.value]
		cells := r.Columns[ci].Cells
		if slot < 0 {
			for rowOut := range nOut {
				cells[rowOut] = nullCell()
			}
			continue
		}
		c := cols[slot]
		for rowOut, wi := range idxs {
			ri := int(wi)
			if c.hasNulls && (c.nulls[ri>>6]&(1<<uint(ri&63))) != 0 {
				cells[rowOut] = nullCell()
				continue
			}
			switch c.colType {
			case columnbatch.TypeInt64:
				cells[rowOut] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(c.vals[ri])}
			case columnbatch.TypeBool:
				cells[rowOut] = columnarBoolCell(c.vals[ri] != 0)
			case columnbatch.TypeDecimal:
				cells[rowOut] = columnarDecimalCell(c.vals[ri], c.scale, r)
			case columnbatch.TypeFloat64:
				cells[rowOut] = Cell{kind: TypeNumber, word: math.Float64bits(c.f64[ri])}
			case columnbatch.TypeBytes:
				copied, okB := appendStrView16Bytes(r, c.strViews[ri], c.strArena)
				if !okB {
					return false
				}
				cells[rowOut] = Cell{kind: TypeString, text: byteview.String(copied)}
			default:
				return false
			}
		}
	}
	return true
}

func (p *plan) tryRunFileColumnarProjectionJIT(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats, limit int,
) (bool, error) {
	if p.where == nil || len(projCols) == 0 || len(projCols) > 16 ||
		snapshot.Len() < 1024 || snapshot.Len() > vcsdCacheMaxRows {
		return false, nil
	}
	for _, pc := range p.columns {
		if pc.value < 0 || pc.value >= len(sc.valToBatch) {
			return false, nil
		}
	}
	rowCount := int(snapshot.Len())
	matched, ok := evalVCSDCachedWhereIndicesLimited(p, snapshot, projCols, sc, rowCount, limit)
	if !ok {
		return false, nil
	}
	outRows := matched
	if limit >= 0 && outRows > limit {
		outRows = limit
	}
	if outRows == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		stats.ProjectedRows = 0
		e.finishFileColumnarStats(stats, 1, len(projCols), uint64(rowCount), 1, rowCount)
		return true, nil
	}
	var cols [16]*vcsdCachedCol
	batches, peakRows, hit := lookupVCSDCachedColsN(snapshot, projCols, cols[:len(projCols)])
	if !hit {
		return false, nil
	}
	defer releaseVCSDCols(cols[:len(projCols)])
	if !validateVCSDProjectedCols(p, sc, cols[:len(projCols)]) {
		return false, nil
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	if !gatherVCSDProjectedCells(p, r, sc, cols[:len(projCols)], sc.strSelIdx[:outRows]) {
		r.RowCount = 0
		for ci := range r.Columns {
			r.Columns[ci].Cells = r.Columns[ci].Cells[:0]
		}
		return false, nil
	}
	r.RowCount = outRows
	stats.ProjectedRows = uint64(outRows)
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(rowCount), batches, peakRows)
	return true, nil
}

func topKRowWorse[T cmp.Ordered](si T, ii int32, sj T, ij int32, minMode bool) bool {
	if minMode {
		return si > sj || (si == sj && ii > ij)
	}
	return si < sj || (si == sj && ii > ij)
}

func evalTopKOverIndices[T cmp.Ordered](vals []T, sel []uint32, k int, minMode bool, outIdx []int32, outScore []T) int {
	n := 0
	for _, r := range sel {
		ri := int32(r)
		v := vals[r]
		if n < k {
			outIdx[n], outScore[n] = ri, v
			pos := n
			n++
			for pos > 0 {
				parent := (pos - 1) >> 1
				if !topKRowWorse(outScore[pos], outIdx[pos], outScore[parent], outIdx[parent], minMode) {
					break
				}
				outIdx[pos], outIdx[parent] = outIdx[parent], outIdx[pos]
				outScore[pos], outScore[parent] = outScore[parent], outScore[pos]
				pos = parent
			}
			continue
		}
		if !topKRowWorse(outScore[0], outIdx[0], v, ri, minMode) {
			continue
		}
		outIdx[0], outScore[0] = ri, v
		pos := 0
		for {
			l := (pos << 1) + 1
			if l >= k {
				break
			}
			w := l
			if rIdx := l + 1; rIdx < k && topKRowWorse(outScore[rIdx], outIdx[rIdx], outScore[l], outIdx[l], minMode) {
				w = rIdx
			}
			if !topKRowWorse(outScore[w], outIdx[w], outScore[pos], outIdx[pos], minMode) {
				break
			}
			outIdx[pos], outIdx[w] = outIdx[w], outIdx[pos]
			outScore[pos], outScore[w] = outScore[w], outScore[pos]
			pos = w
		}
	}
	sortTopKWinners(outIdx[:n], outScore[:n], !minMode)
	return n
}

func (p *plan) tryRunFileColumnarTopNJIT(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	k := p.limit
	if len(p.order) == 0 || len(p.order) > 1+vcsdTopKMaxTieKeys || k < 1 || k > 1024 ||
		snapshot.Len() < 1024 || snapshot.Len() > vcsdCacheMaxRows || len(projCols) == 0 || len(projCols) > 16 {
		return false, nil
	}
	if p.order[0].value < 0 || p.order[0].value >= len(sc.valToBatch) {
		return false, nil
	}
	oSlot := sc.valToBatch[p.order[0].value]
	if oSlot < 0 || oSlot >= len(projCols) {
		return false, nil
	}
	var cols [16]*vcsdCachedCol
	batches, peakRows, hit := lookupVCSDCachedColsN(snapshot, projCols, cols[:len(projCols)])
	if !hit {
		return false, nil
	}
	defer releaseVCSDCols(cols[:len(projCols)])
	if !validateVCSDProjectedCols(p, sc, cols[:len(projCols)]) {
		return false, nil
	}
	oCol := cols[oSlot]
	if (oCol.colType != columnbatch.TypeInt64 && oCol.colType != columnbatch.TypeDecimal &&
		oCol.colType != columnbatch.TypeBool && oCol.colType != columnbatch.TypeFloat64) ||
		(oCol.colType == columnbatch.TypeFloat64 && oCol.hasNaN) {
		return false, nil
	}
	hasTie := len(p.order) > 1
	var tc *vcsdTopKTieCtx
	if hasTie {
		tc = vcsdTopKTiePool.Get()
		if tc == nil {
			tc = &vcsdTopKTieCtx{}
			tc.tieBreakFn = tc.compareTie
		}
		defer func() {
			clear(tc.cols[:tc.nKeys])
			tc.nKeys = 0
			if cap(tc.winNull) > 4096 {
				tc.winNull = nil
			}
			vcsdTopKTiePool.Put(tc)
		}()
		nTie := len(p.order) - 1
		for i := range nTie {
			ord := p.order[i+1]
			if ord.value < 0 || ord.value >= len(sc.valToBatch) {
				return false, nil
			}
			ts := sc.valToBatch[ord.value]
			if ts < 0 || ts >= len(projCols) {
				return false, nil
			}
			c := cols[ts]
			switch c.colType {
			case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool, columnbatch.TypeBytes:
			case columnbatch.TypeFloat64:
				if c.hasNaN {
					return false, nil
				}
			default:
				return false, nil
			}
			tc.cols[i] = c
			tc.dirs[i] = ord.dir
		}
		tc.nKeys = nTie
	}
	s := vcsdJITPool.Get()
	defer vcsdJITPool.Put(s)
	nExpr := 0
	if p.where != nil && !collectVCSDWhereSlots(p.where, sc.valToBatch, s.slots[:], &nExpr) {
		return false, nil
	}
	if slices.Index(s.slots[:nExpr], oSlot) < 0 {
		if nExpr >= len(s.slots) {
			return false, nil
		}
		s.slots[nExpr] = oSlot
		nExpr++
	}
	isF64 := oCol.colType == columnbatch.TypeFloat64
	s.in.RowCount = vcsdColRowCount(oCol, oCol.colType)
	var exprCols [exprjit.MaxCols]*vcsdCachedCol
	for i := range nExpr {
		sl := s.slots[i]
		if sl < 0 || sl >= len(projCols) {
			return false, nil
		}
		exprCols[i] = cols[sl]
	}
	if !bindVCSDCachedCols(s, exprCols[:nExpr]) {
		return false, nil
	}
	b := newVCSDExprBuilder(sc.valToBatch, s.slots[:nExpr], s.types[:nExpr], nExpr, s.nodesBuf[:], &s.in)
	b.setStrViewSlots(s.strColSlot[:nExpr])
	b.setScales(s.scales[:nExpr])
	filtNode := -1
	if p.where != nil {
		fn, ok := b.lower(p.where)
		if !ok {
			return false, nil
		}
		filtNode = int(fn)
	}
	oNode, _, ok := b.colRef(p.order[0].value)
	if !ok {
		return false, nil
	}
	sink := exprjit.SinkTopKI64
	if isF64 {
		sink = exprjit.SinkTopKF64
	}
	desc := p.order[0].dir.descending()
	nullsFirst := p.order[0].dir.nullsFirst()
	execNullsFirst := oCol.hasNulls && nullsFirst
	var stackNull [1024]bool
	var winNull []bool
	if tc != nil {
		if cap(tc.winNull) < k {
			tc.winNull = make([]bool, k)
		}
		winNull = tc.winNull[:k]
	} else {
		winNull = stackNull[:k]
	}
	sc.topKIdx = growKeepCap(sc.topKIdx, k)
	outIdx := sc.topKIdx[:k]
	var nWin int
	if !hasTie && !oCol.hasNulls && b.usesStrView && filtNode >= 0 {
		sc.strSelIdx = growKeepCap(sc.strSelIdx, s.in.RowCount)
		s.in.OutIndices = sc.strSelIdx[:s.in.RowCount]
		fProg := exprjit.Program{Nodes: b.nodes, NumCols: nExpr, FilterNode: filtNode, ValueNode: -1, GroupCol: -1, Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict}
		s.res = exprjit.EvalResult{}
		if err := getVCSDInstantJIT().Eval(&fProg, &s.in, &s.res); err != nil {
			return false, nil
		}
		sel := sc.strSelIdx[:s.res.Count]
		if isF64 {
			sc.topKF64 = growKeepCap(sc.topKF64, k)
			nWin = evalTopKOverIndices(oCol.f64, sel, k, !desc, outIdx, sc.topKF64[:k])
		} else {
			sc.topKI64 = growKeepCap(sc.topKI64, k)
			nWin = evalTopKOverIndices(oCol.vals, sel, k, !desc, outIdx, sc.topKI64[:k])
		}
	} else {
		var ex *exprjit.DynamicTopKExecutor
		if hasTie {
			ex = tc.ensureExec(k, !desc, execNullsFirst)
		} else {
			ex = getVCSDTopKExecutor(k, !desc, execNullsFirst)
		}
		if ex == nil {
			return false, nil
		}
		scoreProg := exprjit.Program{Nodes: b.nodes, NumCols: nExpr, FilterNode: filtNode, ValueNode: int(oNode), GroupCol: -1, Sink: sink, FloatMode: exprjit.FloatStrict}
		var tb func(int32, int32) int
		if hasTie {
			tb = tc.tieBreakFn
		}
		var err error
		if isF64 {
			sc.topKF64 = growKeepCap(sc.topKF64, k)
			nWin, _, err = ex.EvalTopKF64(&scoreProg, &s.in, outIdx, sc.topKF64[:k])
			if err != nil {
				return false, nil
			}
			if hasTie || oCol.hasNulls {
				for i, wi := range outIdx[:nWin] {
					ri := int(wi)
					isN := oCol.hasNulls && (oCol.nulls[ri>>6]&(1<<uint(ri&63))) != 0
					winNull[i] = isN
					if !isN {
						sc.topKF64[i] = oCol.f64[ri]
					}
				}
				sortVCSDTopKWinnersFull(outIdx[:nWin], sc.topKF64[:nWin], winNull[:nWin], desc, nullsFirst, tb)
			} else {
				sortTopKWinners(outIdx[:nWin], sc.topKF64[:nWin], desc)
			}
		} else {
			sc.topKI64 = growKeepCap(sc.topKI64, k)
			nWin, _, err = ex.EvalTopKI64(&scoreProg, &s.in, outIdx, sc.topKI64[:k])
			if err != nil {
				return false, nil
			}
			if hasTie || oCol.hasNulls {
				for i, wi := range outIdx[:nWin] {
					ri := int(wi)
					isN := oCol.hasNulls && (oCol.nulls[ri>>6]&(1<<uint(ri&63))) != 0
					winNull[i] = isN
					if !isN {
						sc.topKI64[i] = oCol.vals[ri]
					}
				}
				sortVCSDTopKWinnersFull(outIdx[:nWin], sc.topKI64[:nWin], winNull[:nWin], desc, nullsFirst, tb)
			} else {
				sortTopKWinners(outIdx[:nWin], sc.topKI64[:nWin], desc)
			}
		}
	}
	r := &e.Result
	if err := r.prepare(p, nWin); err != nil {
		return true, err
	}
	winners := outIdx[:nWin]
	for ci, pc := range p.columns {
		slot := sc.valToBatch[pc.value]
		cells := r.Columns[ci].Cells
		if slot < 0 {
			for rowOut := range nWin {
				cells[rowOut] = nullCell()
			}
			continue
		}
		c := cols[slot]
		for rowOut, wi := range winners {
			ri := int(wi)
			if c.hasNulls && (c.nulls[ri>>6]&(1<<uint(ri&63))) != 0 {
				cells[rowOut] = nullCell()
				continue
			}
			switch c.colType {
			case columnbatch.TypeInt64:
				cells[rowOut] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(c.vals[ri])}
			case columnbatch.TypeBool:
				cells[rowOut] = columnarBoolCell(c.vals[ri] != 0)
			case columnbatch.TypeDecimal:
				cells[rowOut] = columnarDecimalCell(c.vals[ri], c.scale, r)
			case columnbatch.TypeFloat64:
				cells[rowOut] = Cell{kind: TypeNumber, word: math.Float64bits(c.f64[ri])}
			case columnbatch.TypeBytes:
				copied, okB := appendStrView16Bytes(r, c.strViews[ri], c.strArena)
				if !okB {
					r.RowCount = 0
					for cj := range r.Columns {
						r.Columns[cj].Cells = r.Columns[cj].Cells[:0]
					}
					return false, nil
				}
				cells[rowOut] = Cell{kind: TypeString, text: byteview.String(copied)}
			}
		}
	}
	r.RowCount = nWin
	stats.ProjectedRows = uint64(nWin)
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(s.in.RowCount), batches, peakRows)
	return true, nil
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
