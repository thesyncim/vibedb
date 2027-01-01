package query

import (
	"cmp"
	"runtime"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

func vcsdTopNJoinWorkers(nRows, hint int) int {
	if hint == 1 {
		return 1
	}
	return vcsdStrWorkerCount(nRows, 0)
}

type vcsdParMode uint8

const (
	vcsdParTextTopK vcsdParMode = iota
	vcsdParJoinI64Bitset
	vcsdParJoinI64Hash
	vcsdParJoinBytes
)

type vcsdParTask struct {
	mode       vcsdParMode
	nRows      int
	workers    int
	k          int
	desc       bool
	nullsFirst bool
	oCol       *vcsdCachedCol
	orderCols  [1 + vcsdTopKMaxTieKeys]*vcsdCachedCol
	orderDirs  [1 + vcsdTopKMaxTieKeys]Direction
	numOrder   int

	// Join fields (pointer-free except column/table references cleared after dispatch).
	joinMode  columnbatch.JoinMode
	i64Col    *vcsdCachedCol
	dimMin    int64
	dimMax    int64
	bitset    []uint64
	slotKeys  []int64
	slotOcc   []uint64
	slotFirst []int32
	entries   []colJoinDimEntry
	bloom     []uint32
	bloomMask uint32
	dimUnique bool
	bytesCol  *vcsdCachedCol
	bytesTab  *vcsdBytesDimTable
}

func (t *vcsdParTask) clearRefs() {
	t.oCol = nil
	clear(t.orderCols[:])
	t.i64Col = nil
	t.bitset = nil
	t.slotKeys = nil
	t.slotOcc = nil
	t.slotFirst = nil
	t.entries = nil
	t.bloom = nil
	t.bytesCol = nil
	t.bytesTab = nil
}

func (t *vcsdParTask) chunkBounds(wi int) (start, end int) {
	chunk := ((t.nRows+t.workers-1)/t.workers + 63) &^ 63
	start = wi * chunk
	if start >= t.nRows {
		return t.nRows, t.nRows
	}
	end = min(start+chunk, t.nRows)
	return start, end
}

type vcsdParPool struct {
	task       vcsdParTask
	topKHeaps  [vcsdStrMaxWorkers][]int32
	topKCounts [vcsdStrMaxWorkers]int
	counts     [vcsdStrMaxWorkers]uint64
	wake       []chan struct{}
	runWG      sync.WaitGroup
	exitWG     sync.WaitGroup
}

func (p *vcsdParPool) ensureWorkers(n int) {
	for len(p.wake) < n {
		idx := len(p.wake) + 1
		wake := make(chan struct{}, 1)
		p.wake = append(p.wake, wake)
		p.exitWG.Add(1)
		go p.serve(idx, wake)
	}
}

func (p *vcsdParPool) serve(wi int, wake chan struct{}) {
	defer p.exitWG.Done()
	for range wake {
		p.runWorker(wi)
		p.runWG.Done()
	}
}

func (p *vcsdParPool) stop() {
	for _, ch := range p.wake {
		close(ch)
	}
	p.exitWG.Wait()
	p.wake = nil
	clear(p.topKHeaps[:])
	p.task.clearRefs()
}

func (p *vcsdParPool) dispatch(workers int) {
	p.task.workers = workers
	p.ensureWorkers(workers - 1)
	p.runWG.Add(workers - 1)
	for i := 0; i < workers-1; i++ {
		p.wake[i] <- struct{}{}
	}
	p.runWorker(0)
	p.runWG.Wait()
}

func (p *vcsdParPool) runWorker(wi int) {
	t := &p.task
	start, end := t.chunkBounds(wi)
	if start >= end {
		p.topKCounts[wi] = 0
		p.counts[wi] = 0
		return
	}
	switch t.mode {
	case vcsdParTextTopK:
		p.topKHeaps[wi] = growKeepCap(p.topKHeaps[wi], t.k)
		p.topKCounts[wi] = runVCSDTextTopKRange(t, start, end, p.topKHeaps[wi][:t.k])
	case vcsdParJoinI64Bitset:
		p.counts[wi] = evalVCSDI64JoinBitsetRange(t, start, end)
	case vcsdParJoinI64Hash:
		p.counts[wi] = evalVCSDI64JoinHashRange(t, start, end)
	case vcsdParJoinBytes:
		p.counts[wi] = evalVCSDBytesJoinRange(t, start, end)
	}
}

func (h *columnarTopNHeap) ensureVCSDPool(owner *fileColumnarScratch) *vcsdParPool {
	if h.vcsdPool == nil {
		p := new(vcsdParPool)
		h.vcsdPool = p
		if owner != nil {
			h.vcsdPoolCleanup = runtime.AddCleanup(owner, (*vcsdParPool).stop, p)
			h.vcsdPoolHasCleanup = true
		}
	}
	return h.vcsdPool
}

func compareVCSDColRows(c *vcsdCachedCol, ra, rb int, dir Direction) int {
	if c == nil {
		return 0
	}
	var aNull, bNull bool
	if c.hasNulls {
		aNull = (c.nulls[ra>>6] & (uint64(1) << uint(ra&63))) != 0
		bNull = (c.nulls[rb>>6] & (uint64(1) << uint(rb&63))) != 0
	}
	if aNull || bNull {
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
	return applyOrderDir(d, dir)
}

func compareVCSDOrderRows(cols []*vcsdCachedCol, dirs []Direction, nOrder, ra, rb int) int {
	for i := range nOrder {
		if c := compareVCSDColRows(cols[i], ra, rb, dirs[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(ra, rb)
}

// vcsdHeapWorse reports whether row a sorts strictly AFTER row b (max-heap root
// is the worst surviving winner, evicted first).
func vcsdHeapWorse(t *vcsdParTask, ra, rb int32) bool {
	return compareVCSDOrderRows(t.orderCols[:t.numOrder], t.orderDirs[:t.numOrder], t.numOrder, int(ra), int(rb)) > 0
}

func vcsdTextSiftUp(heap []int32, pos int, t *vcsdParTask) {
	for pos > 0 {
		parent := (pos - 1) >> 1
		if !vcsdHeapWorse(t, heap[pos], heap[parent]) {
			break
		}
		heap[pos], heap[parent] = heap[parent], heap[pos]
		pos = parent
	}
}

func vcsdTextSiftDown(heap []int32, n, pos int, t *vcsdParTask) {
	for {
		left := (pos << 1) + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && vcsdHeapWorse(t, heap[right], heap[left]) {
			worst = right
		}
		if !vcsdHeapWorse(t, heap[worst], heap[pos]) {
			break
		}
		heap[pos], heap[worst] = heap[worst], heap[pos]
		pos = worst
	}
}

func runVCSDTextTopKRange(t *vcsdParTask, start, end int, heap []int32) int {
	k := t.k
	oCol := t.oCol
	views := oCol.strViews
	arena := oCol.strArena
	hasNulls := oCol.hasNulls
	nulls := oCol.nulls
	desc := t.desc
	nullsFirst := t.nullsFirst
	singleKey := t.numOrder == 1

	n := 0
	var worstRow int32
	var worstNull bool
	var worstSV exprjit.StringView16

	refreshWorst := func() {
		worstRow = heap[0]
		if hasNulls {
			wr := int(worstRow)
			worstNull = (nulls[wr>>6] & (uint64(1) << uint(wr&63))) != 0
		}
		if !worstNull {
			worstSV = views[worstRow]
		}
	}

	for r := start; r < end; r++ {
		if n < k {
			heap[n] = int32(r)
			vcsdTextSiftUp(heap, n, t)
			n++
			if n == k {
				refreshWorst()
			}
			continue
		}
		var rNull bool
		if hasNulls {
			rNull = (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0
		}
		if rNull {
			if !nullsFirst {
				continue
			}
			if worstNull && singleKey {
				// Within a single worker chunk, r > worstRow strictly.
				continue
			}
			if worstNull && !vcsdHeapWorse(t, worstRow, int32(r)) {
				continue
			}
			heap[0] = int32(r)
			vcsdTextSiftDown(heap, k, 0, t)
			refreshWorst()
			continue
		}
		if worstNull {
			if nullsFirst {
				continue
			}
			heap[0] = int32(r)
			vcsdTextSiftDown(heap, k, 0, t)
			refreshWorst()
			continue
		}
		sv := views[r]
		if desc {
			if sv.Prefix < worstSV.Prefix {
				continue
			}
			if sv.Prefix == worstSV.Prefix {
				if singleKey {
					if sv.Len <= exprjit.StringView16MaxInline && worstSV.Len <= exprjit.StringView16MaxInline {
						if sv.Tail < worstSV.Tail || (sv.Tail == worstSV.Tail && sv.Len <= worstSV.Len) {
							continue
						}
					} else if vcsdStrViewCompare(sv, worstSV, arena) <= 0 {
						continue
					}
				} else if !vcsdHeapWorse(t, worstRow, int32(r)) {
					continue
				}
			}
		} else {
			if sv.Prefix > worstSV.Prefix {
				continue
			}
			if sv.Prefix == worstSV.Prefix {
				if singleKey {
					if sv.Len <= exprjit.StringView16MaxInline && worstSV.Len <= exprjit.StringView16MaxInline {
						if sv.Tail > worstSV.Tail || (sv.Tail == worstSV.Tail && sv.Len >= worstSV.Len) {
							continue
						}
					} else if vcsdStrViewCompare(sv, worstSV, arena) >= 0 {
						continue
					}
				} else if !vcsdHeapWorse(t, worstRow, int32(r)) {
					continue
				}
			}
		}
		heap[0] = int32(r)
		vcsdTextSiftDown(heap, k, 0, t)
		refreshWorst()
	}
	return n
}

func (p *plan) validateVCSDOrderCols(sc *fileColumnarScratch, cols []*vcsdCachedCol, orderSlots []int, orderDirs []Direction) bool {
	for i, ord := range p.order {
		if ord.sem != semanticDefault || ord.value < 0 || ord.value >= len(sc.valToBatch) {
			return false
		}
		slot := sc.valToBatch[ord.value]
		orderSlots[i] = slot
		orderDirs[i] = ord.dir
		if slot < 0 {
			continue
		}
		if slot >= len(cols) {
			return false
		}
		c := cols[slot]
		switch c.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool, columnbatch.TypeBytes:
		case columnbatch.TypeFloat64:
			if c.hasNaN {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (p *plan) tryRunFileColumnarVCSDTextTopN(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	k := p.limit
	if p.where != nil || !p.hasLimit || k < 1 || k > 1024 ||
		len(p.order) < 1 || len(p.order) > 1+vcsdTopKMaxTieKeys ||
		len(projCols) == 0 || len(projCols) > 16 ||
		snapshot == nil || snapshot.Len() < 1024 || snapshot.Len() > vcsdStrViewCacheMaxRows {
		return false, nil
	}
	for _, pc := range p.columns {
		if pc.value < 0 || pc.value >= len(sc.valToBatch) {
			return false, nil
		}
	}
	for _, ord := range p.order {
		if ord.sem != semanticDefault || ord.value < 0 || ord.value >= len(sc.valToBatch) {
			return false, nil
		}
	}
	oSlot := sc.valToBatch[p.order[0].value]
	if oSlot < 0 || oSlot >= len(projCols) {
		return false, nil
	}
	oPhys := projCols[oSlot]
	oCol, _, _, _, hit := lookupVCSDStrCols(snapshot, oPhys, -1)
	if !hit {
		return false, nil
	}
	n := int(snapshot.Len())
	if oCol.colType != columnbatch.TypeBytes || len(oCol.strViews) != n {
		oCol.release()
		return false, nil
	}

	var allCols [16]*vcsdCachedCol
	var hasAllCols bool
	defer func() {
		if hasAllCols {
			releaseVCSDCols(allCols[:len(projCols)])
		}
		oCol.release()
	}()

	var batches uint64
	var peakRows int
	var orderSlots [1 + vcsdTopKMaxTieKeys]int
	var orderDirs [1 + vcsdTopKMaxTieKeys]Direction
	nOrder := len(p.order)
	orderSlots[0] = oSlot
	orderDirs[0] = p.order[0].dir
	if nOrder > 1 {
		var ok bool
		batches, peakRows, ok = lookupVCSDStrColsN(snapshot, projCols, allCols[:len(projCols)])
		if !ok {
			return false, nil
		}
		hasAllCols = true
		if !validateVCSDProjectedCols(p, sc, allCols[:len(projCols)]) ||
			!p.validateVCSDOrderCols(sc, allCols[:len(projCols)], orderSlots[:nOrder], orderDirs[:nOrder]) {
			return false, nil
		}
	}

	nw := vcsdTopNJoinWorkers(n, stats.Workers)
	pool := sc.topN.ensureVCSDPool(sc)
	t := &pool.task
	t.mode = vcsdParTextTopK
	t.nRows = n
	t.k = k
	t.desc = p.order[0].dir.descending()
	t.nullsFirst = p.order[0].dir.nullsFirst()
	t.oCol = oCol
	t.numOrder = nOrder
	t.orderCols[0] = oCol
	t.orderDirs[0] = p.order[0].dir
	for i := 1; i < nOrder; i++ {
		if sl := orderSlots[i]; sl >= 0 {
			t.orderCols[i] = allCols[sl]
		} else {
			t.orderCols[i] = nil
		}
		t.orderDirs[i] = orderDirs[i]
	}

	var nWin int
	sc.topKIdx = growKeepCap(sc.topKIdx, k)
	merged := sc.topKIdx[:k]
	if nw <= 1 {
		nWin = runVCSDTextTopKRange(t, 0, n, merged)
	} else {
		pool.dispatch(nw)
		for wi := range nw {
			cnt := pool.topKCounts[wi]
			wHeap := pool.topKHeaps[wi][:cnt]
			for _, row := range wHeap {
				if nWin < k {
					merged[nWin] = row
					vcsdTextSiftUp(merged, nWin, t)
					nWin++
				} else if vcsdHeapWorse(t, merged[0], row) {
					merged[0] = row
					vcsdTextSiftDown(merged, k, 0, t)
				}
			}
		}
	}
	// Pop max-heap backwards to produce exact ascending output order.
	for end := nWin; end > 1; end-- {
		merged[0], merged[end-1] = merged[end-1], merged[0]
		vcsdTextSiftDown(merged, end-1, 0, t)
	}
	t.clearRefs()

	if !hasAllCols {
		var ok bool
		batches, peakRows, ok = lookupVCSDStrColsN(snapshot, projCols, allCols[:len(projCols)])
		if !ok {
			return false, nil
		}
		hasAllCols = true
		if !validateVCSDProjectedCols(p, sc, allCols[:len(projCols)]) {
			return false, nil
		}
	}

	sc.strSelIdx = growKeepCap(sc.strSelIdx, nWin)
	outU32 := sc.strSelIdx[:nWin]
	for i := range nWin {
		outU32[i] = uint32(merged[i])
	}
	r := &e.Result
	if err := r.prepare(p, nWin); err != nil {
		return true, err
	}
	if !gatherVCSDStrProjCells(p, r, sc, allCols[:len(projCols)], outU32, -1, nil) {
		r.RowCount = 0
		for ci := range r.Columns {
			r.Columns[ci].Cells = r.Columns[ci].Cells[:0]
		}
		return false, nil
	}
	r.RowCount = nWin
	stats.ProjectedRows = uint64(nWin)
	e.finishFileColumnarStats(stats, nw, len(projCols), uint64(n), batches, peakRows)
	return true, nil
}

func vcsdOrderSiftDownU32(sel []uint32, n, pos int, cols []*vcsdCachedCol, dirs []Direction, nOrder int) {
	for {
		left := (pos << 1) + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && compareVCSDOrderRows(cols, dirs, nOrder, int(sel[right]), int(sel[left])) > 0 {
			worst = right
		}
		if compareVCSDOrderRows(cols, dirs, nOrder, int(sel[worst]), int(sel[pos])) <= 0 {
			break
		}
		sel[pos], sel[worst] = sel[worst], sel[pos]
		pos = worst
	}
}

func vcsdSortIndicesByOrder(sel []uint32, k int, cols []*vcsdCachedCol, dirs []Direction, nOrder int) []uint32 {
	n := len(sel)
	if n <= 1 || k == 0 {
		if k == 0 {
			return sel[:0]
		}
		return sel
	}
	if k > 0 && k < n {
		for i := (k / 2) - 1; i >= 0; i-- {
			vcsdOrderSiftDownU32(sel, k, i, cols, dirs, nOrder)
		}
		for i := k; i < n; i++ {
			if compareVCSDOrderRows(cols, dirs, nOrder, int(sel[0]), int(sel[i])) > 0 {
				sel[0], sel[i] = sel[i], sel[0]
				vcsdOrderSiftDownU32(sel, k, 0, cols, dirs, nOrder)
			}
		}
		sel = sel[:k]
		for end := k; end > 1; end-- {
			sel[0], sel[end-1] = sel[end-1], sel[0]
			vcsdOrderSiftDownU32(sel, end-1, 0, cols, dirs, nOrder)
		}
		return sel
	}
	for i := (n / 2) - 1; i >= 0; i-- {
		vcsdOrderSiftDownU32(sel, n, i, cols, dirs, nOrder)
	}
	for end := n; end > 1; end-- {
		sel[0], sel[end-1] = sel[end-1], sel[0]
		vcsdOrderSiftDownU32(sel, end-1, 0, cols, dirs, nOrder)
	}
	return sel
}

func (p *plan) tryRunFileColumnarVCSDFilteredOrder(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	if p.where == nil || len(projCols) == 0 || len(projCols) > 16 ||
		len(p.order) < 1 || len(p.order) > 1+vcsdTopKMaxTieKeys ||
		snapshot == nil || snapshot.Len() < 1024 || snapshot.Len() > vcsdStrViewCacheMaxRows {
		return false, nil
	}
	op, target, ok := strView16OpOf(p.where)
	if !ok {
		return false, nil
	}
	wCol := p.where.col
	if p.where.kind == predNot && len(p.where.kids) == 1 {
		wCol = p.where.kids[0].col
	}
	if wCol < 0 || wCol >= len(sc.valToBatch) {
		return false, nil
	}
	fSlot := sc.valToBatch[wCol]
	if fSlot < 0 || fSlot >= len(projCols) {
		return false, nil
	}
	fPhys := projCols[fSlot]
	if p.where.kind == predCmp && p.where.lit.kind == kindString && !p.where.insensitive {
		sidecar := sc.sidecarAt(fPhys)
		if sidecar == ColumnarSidecarDate || sidecar == ColumnarSidecarTimestamp {
			if _, _, okTS := parseVCSDTemporalBytes(target); okTS {
				return false, nil
			}
		}
		if sidecar == ColumnarSidecarUUID {
			if _, _, okUUID := parseVCSDCanonicalUUID(target); okUUID {
				return false, nil
			}
		}
	}
	for _, pc := range p.columns {
		if pc.value < 0 || pc.value >= len(sc.valToBatch) {
			return false, nil
		}
	}
	for _, ord := range p.order {
		if ord.sem != semanticDefault || ord.value < 0 || ord.value >= len(sc.valToBatch) {
			return false, nil
		}
	}
	limit := -1
	if p.hasLimit {
		if p.limit == 0 {
			if err := e.Result.prepare(p, 0); err != nil {
				return true, err
			}
			stats.ProjectedRows = 0
			e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
			return true, nil
		}
		if p.limit > 0 {
			limit = p.limit
		}
	}
	fCol, _, fBatches, fPeakRows, hit := lookupVCSDStrCols(snapshot, fPhys, -1)
	if !hit {
		return false, nil
	}
	defer fCol.release()
	n := len(fCol.strViews)
	if fCol.colType != columnbatch.TypeBytes || n == 0 ||
		(isStrViewCaseInsensitive(op) && len(target) > 0 && (!fCol.allASCII || !vcsdBytesAllASCII(target))) {
		return false, nil
	}
	nw := vcsdTopNJoinWorkers(n, stats.Workers)
	sc.strSelIdx = growKeepCap(sc.strSelIdx, n)
	var outRows int
	if op == exprjit.StrOpEq && len(fCol.strPrints) == n {
		outRows = evalVCSDStrEqIndicesPar(sc, fCol, target, sc.strSelIdx[:n], -1, nw)
	} else {
		cp := getVCSDStrView16(op, true)
		if cp == nil {
			return false, nil
		}
		var err error
		outRows, err = evalVCSDStrView16IndicesPar(sc, cp, fCol, target, sc.strSelIdx[:n], -1, nw)
		if err != nil {
			return false, nil
		}
	}
	if outRows == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		stats.ProjectedRows = 0
		e.finishFileColumnarStats(stats, nw, len(projCols), uint64(n), fBatches, fPeakRows)
		return true, nil
	}
	var cols [16]*vcsdCachedCol
	batches, peakRows, hit := lookupVCSDStrColsN(snapshot, projCols, cols[:len(projCols)])
	if !hit {
		return false, nil
	}
	defer releaseVCSDCols(cols[:len(projCols)])
	var orderSlots [1 + vcsdTopKMaxTieKeys]int
	var orderDirs [1 + vcsdTopKMaxTieKeys]Direction
	nOrder := len(p.order)
	if !validateVCSDProjectedCols(p, sc, cols[:len(projCols)]) ||
		!p.validateVCSDOrderCols(sc, cols[:len(projCols)], orderSlots[:nOrder], orderDirs[:nOrder]) {
		return false, nil
	}
	sel := sc.strSelIdx[:outRows]
	var orderCols [1 + vcsdTopKMaxTieKeys]*vcsdCachedCol
	for i := range nOrder {
		if sl := orderSlots[i]; sl >= 0 {
			orderCols[i] = cols[sl]
		}
	}
	sorted := false
	if nOrder == 1 && orderCols[0] != nil && !orderDirs[0].descending() && !orderCols[0].hasNulls &&
		(orderCols[0].colType == columnbatch.TypeInt64 || orderCols[0].colType == columnbatch.TypeDecimal) {
		vals := orderCols[0].vals
		sorted = true
		for i := 1; i < outRows; i++ {
			if vals[sel[i-1]] > vals[sel[i]] {
				sorted = false
				break
			}
		}
	}
	var winners []uint32
	if sorted {
		if limit > 0 && limit < outRows {
			winners = sel[:limit]
		} else {
			winners = sel
		}
	} else {
		winners = vcsdSortIndicesByOrder(sel, limit, orderCols[:nOrder], orderDirs[:nOrder], nOrder)
	}
	r := &e.Result
	if err := r.prepare(p, len(winners)); err != nil {
		return true, err
	}
	eqSlot := -1
	if op == exprjit.StrOpEq {
		eqSlot = fSlot
	}
	if !gatherVCSDStrProjCells(p, r, sc, cols[:len(projCols)], winners, eqSlot, target) {
		r.RowCount = 0
		for ci := range r.Columns {
			r.Columns[ci].Cells = r.Columns[ci].Cells[:0]
		}
		return false, nil
	}
	r.RowCount = len(winners)
	stats.ProjectedRows = uint64(len(winners))
	e.finishFileColumnarStats(stats, nw, len(projCols), uint64(n), batches, peakRows)
	return true, nil
}
