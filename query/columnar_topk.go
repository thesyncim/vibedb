package query

import (
	"bytes"
	"cmp"
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibecodec/colview"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	// columnarTopKBlockSize chooses 256-row zone-map blocks so 16K-20K row
	// tables expose 64-80 blocks for dynamic threshold pruning.
	columnarTopKBlockSize = 256
	// columnarTopKMaxCachedRows caps cached ZoneMap + payload storage so huge
	// analytical tables stay on the streaming WSK1-pruned heap path.
	columnarTopKMaxCachedRows = 262144
	// columnarTopKMaxDictEntries caps text dictionary building per snapshot.
	columnarTopKMaxDictEntries = 16384
)

type columnarTopKCol struct {
	typ      columnbatch.ColType
	hasNulls bool
	nulls    []uint64
	ints     []int64
	floats   []float64
	bools    []uint64
	byteOff  []uint32
	byteLen  []uint32
}

func (c *columnarTopKCol) reset(typ columnbatch.ColType) {
	c.typ = typ
	c.hasNulls = false
	c.nulls = c.nulls[:0]
	c.ints = c.ints[:0]
	c.floats = c.floats[:0]
	c.bools = c.bools[:0]
	c.byteOff = c.byteOff[:0]
	c.byteLen = c.byteLen[:0]
}

type topKFastItem[T cmp.Ordered] struct {
	key T
	row uint32
}

// columnarTopKCache caches an immutable colview.ColView, ZoneMapIndex,
// reusable DynamicTopKScanner, and projected typed payload slices for a single
// VCSD snapshot generation so repeated ORDER BY col LIMIT K queries run in
// tens of microseconds with zero warm allocations.
type columnarTopKCache struct {
	router         *storeio.ResidentPrimaryRouter
	gen            uint64
	rows           uint64
	orderPhysCol   int
	projCols       []int
	eligible       bool
	orderSlot      int
	hasNaN         bool
	cols           []columnarTopKCol
	arena          []byte
	colView        colview.ColView
	zm             ZoneMapIndex
	blockOrderAsc  []uint32
	blockOrderDesc []uint32
	fastIntHeap    []topKFastItem[int64]
	fastFltHeap    []topKFastItem[float64]
	scanner        DynamicTopKScanner
	dict           [][]byte
	dictCodes      []uint32
	dictSlots      []uint32
	winners        []uint32
	batch          columnbatch.Batch
}

func (tc *columnarTopKCache) ensure(
	snap *durable.Snapshot,
	router *storeio.ResidentPrimaryRouter,
	orderPhysCol int,
	orderSlot int,
	projCols []int,
) bool {
	gen := snap.Generation()
	rows := snap.Len()
	if tc.router == router && tc.gen == gen && tc.rows == rows &&
		tc.orderPhysCol == orderPhysCol && slices.Equal(tc.projCols, projCols) {
		return tc.eligible
	}
	tc.router = router
	tc.gen = gen
	tc.rows = rows
	tc.orderPhysCol = orderPhysCol
	tc.orderSlot = orderSlot
	tc.projCols = append(tc.projCols[:0], projCols...)
	tc.eligible = false

	if rows == 0 || rows > columnarTopKMaxCachedRows || orderSlot < 0 || orderSlot >= len(projCols) {
		return false
	}

	if cap(tc.cols) < len(projCols) {
		tc.cols = make([]columnarTopKCol, len(projCols))
	} else {
		tc.cols = tc.cols[:len(projCols)]
	}
	tc.arena = tc.arena[:0]
	initialized := false
	rowCount := 0
	ok := true
	err := snap.ScanColumnarInto(projCols, &tc.batch, func(b *columnbatch.Batch) error {
		if b.Rows == 0 {
			return nil
		}
		if len(b.Cols) != len(tc.cols) || rowCount+b.Rows > columnarTopKMaxCachedRows {
			ok = false
			return errColumnarNeedFallback
		}
		if !initialized {
			for i := range tc.cols {
				t := b.Cols[i].Type
				if t != columnbatch.TypeInt64 && t != columnbatch.TypeFloat64 && t != columnbatch.TypeBool && t != columnbatch.TypeBytes {
					ok = false
					return errColumnarNeedFallback
				}
				tc.cols[i].reset(t)
			}
			initialized = true
		}
		for i := range tc.cols {
			src := &b.Cols[i]
			dst := &tc.cols[i]
			if src.Type != dst.typ {
				ok = false
				return errColumnarNeedFallback
			}
			if !appendColumnarTopKCol(dst, src, b.Rows, rowCount, &tc.arena) {
				ok = false
				return errColumnarNeedFallback
			}
		}
		rowCount += b.Rows
		return nil
	})
	if err != nil || !ok || !initialized || rowCount == 0 {
		return false
	}

	oCol := &tc.cols[orderSlot]
	var cv colview.ColView
	cv.RowCount = rowCount
	if oCol.hasNulls {
		cv.Nulls = oCol.nulls[:colview.NullBitmapWords(rowCount)]
	}
	switch oCol.typ {
	case columnbatch.TypeInt64:
		cv.Kind = colview.ColInt64
		cv.Ints = oCol.ints[:rowCount]
	case columnbatch.TypeFloat64:
		cv.Kind = colview.ColFloat64
		cv.Floats = oCol.floats[:rowCount]
	case columnbatch.TypeBytes:
		dict, codes, slots, dOK := buildColumnarTextDictInto(
			tc.dict, tc.dictCodes, tc.dictSlots,
			oCol.byteOff[:rowCount], oCol.byteLen[:rowCount], tc.arena, cv.Nulls,
		)
		if !dOK {
			return false
		}
		tc.dict = dict
		tc.dictCodes = codes
		tc.dictSlots = slots
		cv.Kind = colview.ColDictText
		cv.Dict = dict
		cv.DictCodes = codes
	default:
		return false
	}

	blockSize := columnarTopKBlockSize
	if rowCount >= 65536 {
		blockSize = 1024
	}
	if err := BuildZoneMapIndexInto(&tc.zm, cv, blockSize); err != nil {
		return false
	}
	tc.hasNaN = false
	if cv.Kind == colview.ColFloat64 {
		for i := range tc.zm.Blocks {
			if tc.zm.Blocks[i].HasNaN {
				tc.hasNaN = true
				break
			}
		}
	}
	nBlocks := len(tc.zm.Blocks)
	tc.blockOrderAsc = resizeFileProjection(tc.blockOrderAsc, nBlocks)
	tc.blockOrderDesc = resizeFileProjection(tc.blockOrderDesc, nBlocks)
	for i := range nBlocks {
		tc.blockOrderAsc[i] = uint32(i)
		tc.blockOrderDesc[i] = uint32(i)
	}
	blocks := tc.zm.Blocks
	switch cv.Kind {
	case colview.ColInt64:
		sortTopKBlockOrder(tc.blockOrderAsc, blocks, false, func(b BlockZoneMap) int64 { return b.MinInt })
		sortTopKBlockOrder(tc.blockOrderDesc, blocks, true, func(b BlockZoneMap) int64 { return b.MaxInt })
	case colview.ColFloat64:
		if !tc.hasNaN {
			sortTopKBlockOrder(tc.blockOrderAsc, blocks, false, func(b BlockZoneMap) float64 { return b.MinFlt })
			sortTopKBlockOrder(tc.blockOrderDesc, blocks, true, func(b BlockZoneMap) float64 { return b.MaxFlt })
		}
	}
	tc.colView = cv
	tc.eligible = true
	return true
}

func sortTopKBlockOrder[T cmp.Ordered](order []uint32, blocks []BlockZoneMap, desc bool, key func(BlockZoneMap) T) {
	slices.SortFunc(order, func(a, b uint32) int {
		c := cmp.Compare(key(blocks[a]), key(blocks[b]))
		if desc {
			c = -c
		}
		if c != 0 {
			return c
		}
		return cmp.Compare(blocks[a].Start, blocks[b].Start)
	})
}

func scanFastNoNullDesc[T cmp.Ordered](
	h []topKFastItem[T],
	vals []T,
	start, end, k int,
) []topKFastItem[T] {
	r := start
	for len(h) < k && r < end {
		h = append(h, topKFastItem[T]{key: vals[r], row: uint32(r)})
		siftUpFastDesc(h, len(h)-1)
		r++
	}
	if r < end {
		_ = vals[end-1]
		rootKey, rootRow := h[0].key, h[0].row
		for ; r < end; r++ {
			v := vals[r]
			if v < rootKey || (v == rootKey && uint32(r) >= rootRow) {
				continue
			}
			h[0] = topKFastItem[T]{key: v, row: uint32(r)}
			siftDownFastDesc(h, 0)
			rootKey, rootRow = h[0].key, h[0].row
		}
	}
	return h
}

func scanFastNoNullAsc[T cmp.Ordered](
	h []topKFastItem[T],
	vals []T,
	start, end, k int,
) []topKFastItem[T] {
	r := start
	for len(h) < k && r < end {
		h = append(h, topKFastItem[T]{key: vals[r], row: uint32(r)})
		siftUpFastAsc(h, len(h)-1)
		r++
	}
	if r < end {
		_ = vals[end-1]
		rootKey, rootRow := h[0].key, h[0].row
		for ; r < end; r++ {
			v := vals[r]
			if v > rootKey || (v == rootKey && uint32(r) >= rootRow) {
				continue
			}
			h[0] = topKFastItem[T]{key: v, row: uint32(r)}
			siftDownFastAsc(h, 0)
			rootKey, rootRow = h[0].key, h[0].row
		}
	}
	return h
}

func drainFastTopK[T cmp.Ordered](h []topKFastItem[T], winners []uint32, desc bool) ([]topKFastItem[T], []uint32) {
	out := resizeFileProjection(winners, len(h))
	for i := len(h) - 1; i >= 0; i-- {
		out[i] = h[0].row
		last := len(h) - 1
		h[0] = h[last]
		h = h[:last]
		if len(h) > 1 {
			if desc {
				siftDownFastDesc(h, 0)
			} else {
				siftDownFastAsc(h, 0)
			}
		}
	}
	return h, out
}

func scanFastNoNullTyped[T int64 | float64](
	blocks []BlockZoneMap,
	order []uint32,
	vals []T,
	heap []topKFastItem[T],
	winners []uint32,
	rowCount, k int,
	desc bool,
	bound func(*BlockZoneMap) T,
) ([]topKFastItem[T], []uint32, TopKStats) {
	var stats TopKStats
	stats.TotalBlocks = len(blocks)
	k = min(k, rowCount)
	if cap(heap) < k {
		heap = make([]topKFastItem[T], 0, k)
	} else {
		heap = heap[:0]
	}
	biIdx := 0
	for biIdx < len(order) && len(heap) < k {
		z := &blocks[order[biIdx]]
		biIdx++
		stats.BlocksVisited++
		start, end := int(z.Start), int(z.End)
		stats.RowsScanned += end - start
		if desc {
			heap = scanFastNoNullDesc(heap, vals, start, end, k)
		} else {
			heap = scanFastNoNullAsc(heap, vals, start, end, k)
		}
	}
	if len(heap) == k {
		rootKey, rootRow := heap[0].key, heap[0].row
		for ; biIdx < len(order); biIdx++ {
			z := &blocks[order[biIdx]]
			zb := bound(z)
			if (desc && zb < rootKey) || (!desc && zb > rootKey) {
				stats.BlocksSkipped = stats.TotalBlocks - stats.BlocksVisited
				stats.EarlyStopped = true
				break
			}
			if zb == rootKey && z.Start >= rootRow {
				stats.BlocksSkipped++
				continue
			}
			stats.BlocksVisited++
			start, end := int(z.Start), int(z.End)
			stats.RowsScanned += end - start
			if desc {
				heap = scanFastNoNullDesc(heap, vals, start, end, k)
			} else {
				heap = scanFastNoNullAsc(heap, vals, start, end, k)
			}
			rootKey, rootRow = heap[0].key, heap[0].row
		}
	}
	heap, winners = drainFastTopK(heap, winners, desc)
	return heap, winners, stats
}

func blockMinInt(z *BlockZoneMap) int64   { return z.MinInt }
func blockMaxInt(z *BlockZoneMap) int64   { return z.MaxInt }
func blockMinFlt(z *BlockZoneMap) float64 { return z.MinFlt }
func blockMaxFlt(z *BlockZoneMap) float64 { return z.MaxFlt }

func (tc *columnarTopKCache) scanFastInt64NoNull(k int, desc bool) (winners []uint32, stats TopKStats) {
	order, bound := tc.blockOrderAsc, blockMinInt
	if desc {
		order, bound = tc.blockOrderDesc, blockMaxInt
	}
	tc.fastIntHeap, tc.winners, stats = scanFastNoNullTyped(tc.zm.Blocks, order, tc.colView.Ints, tc.fastIntHeap, tc.winners, tc.colView.RowCount, k, desc, bound)
	return tc.winners, stats
}

func (tc *columnarTopKCache) scanFastFloat64NoNullNoNaN(k int, desc bool) (winners []uint32, stats TopKStats) {
	order, bound := tc.blockOrderAsc, blockMinFlt
	if desc {
		order, bound = tc.blockOrderDesc, blockMaxFlt
	}
	tc.fastFltHeap, tc.winners, stats = scanFastNoNullTyped(tc.zm.Blocks, order, tc.colView.Floats, tc.fastFltHeap, tc.winners, tc.colView.RowCount, k, desc, bound)
	return tc.winners, stats
}

// DESC keeps a min-heap (worst = smallest key, or largest rowID on tie).
func siftUpFastDesc[T cmp.Ordered](h []topKFastItem[T], i int) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		pv := h[p]
		if item.key > pv.key || (item.key == pv.key && item.row < pv.row) {
			break
		}
		h[i], i = pv, p
	}
	h[i] = item
}

func siftDownFastDesc[T cmp.Ordered](h []topKFastItem[T], i int) {
	n, item := len(h), h[i]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		w, wv := l, h[l]
		if r := l + 1; r < n {
			rv := h[r]
			if rv.key < wv.key || (rv.key == wv.key && rv.row > wv.row) {
				w, wv = r, rv
			}
		}
		if item.key < wv.key || (item.key == wv.key && item.row > wv.row) {
			break
		}
		h[i], i = wv, w
	}
	h[i] = item
}

// ASC keeps a max-heap (worst = largest key, or largest rowID on tie).
func siftUpFastAsc[T cmp.Ordered](h []topKFastItem[T], i int) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		pv := h[p]
		if item.key < pv.key || (item.key == pv.key && item.row < pv.row) {
			break
		}
		h[i], i = pv, p
	}
	h[i] = item
}

func siftDownFastAsc[T cmp.Ordered](h []topKFastItem[T], i int) {
	n, item := len(h), h[i]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		w, wv := l, h[l]
		if r := l + 1; r < n {
			rv := h[r]
			if rv.key > wv.key || (rv.key == wv.key && rv.row > wv.row) {
				w, wv = r, rv
			}
		}
		if item.key > wv.key || (item.key == wv.key && item.row > wv.row) {
			break
		}
		h[i], i = wv, w
	}
	h[i] = item
}

func growBitmapWords(dst []uint64, words int) []uint64 {
	if cap(dst) < words {
		next := make([]uint64, words)
		copy(next, dst)
		return next
	}
	prev := len(dst)
	dst = dst[:words]
	clear(dst[prev:words])
	return dst
}

func appendColumnarTopKCol(dst *columnarTopKCol, src *columnbatch.Column, n, rowBase int, arena *[]byte) bool {
	if src.HasNulls() {
		dst.hasNulls = true
		dst.nulls = growBitmapWords(dst.nulls, colview.NullBitmapWords(rowBase+n))
		for i := range n {
			if src.IsNull(i) {
				r := rowBase + i
				dst.nulls[r>>6] |= uint64(1) << uint(r&63)
			}
		}
	}
	switch dst.typ {
	case columnbatch.TypeInt64:
		dst.ints = append(dst.ints, src.I64[:n]...)
	case columnbatch.TypeFloat64:
		dst.floats = append(dst.floats, src.F64[:n]...)
	case columnbatch.TypeBool:
		dst.bools = growBitmapWords(dst.bools, colview.NullBitmapWords(rowBase+n))
		for i := range n {
			if !src.IsNull(i) && src.Bool(i) {
				r := rowBase + i
				dst.bools[r>>6] |= uint64(1) << uint(r&63)
			}
		}
	case columnbatch.TypeBytes:
		for i := range n {
			if src.IsNull(i) {
				dst.byteOff = append(dst.byteOff, 0)
				dst.byteLen = append(dst.byteLen, 0)
				continue
			}
			raw := src.Bytes(i)
			off := len(*arena)
			if uint64(off) > math.MaxUint32 || uint64(len(raw)) > math.MaxUint32-uint64(off) {
				return false
			}
			*arena = append(*arena, raw...)
			dst.byteOff = append(dst.byteOff, uint32(off))
			dst.byteLen = append(dst.byteLen, uint32(len(raw)))
		}
	default:
		return false
	}
	return true
}

func buildColumnarTextDictInto(
	dict [][]byte,
	codes []uint32,
	slots []uint32,
	byteOff []uint32,
	byteLen []uint32,
	arena []byte,
	nulls []uint64,
) ([][]byte, []uint32, []uint32, bool) {
	n := len(byteOff)
	codes = resetSliceCap(codes, n)
	dict = dict[:0]

	const initialTable = 128
	const maxTable = columnarTopKMaxDictEntries * 2
	tableSize := initialTable
	if cap(slots) >= initialTable {
		prev := min(cap(slots), maxTable)
		for tableSize*2 <= prev {
			tableSize *= 2
		}
	}
	slots = resizeFileProjection(slots, tableSize)
	clear(slots)
	mask := uint64(tableSize - 1)
	hasNulls := len(nulls) > 0

	for r := range n {
		if hasNulls && colview.IsNullBit(nulls, r) {
			codes[r] = 0
			continue
		}
		off := byteOff[r]
		s := arena[off : off+byteLen[r]]
		h := columnbatch.CanonicalHash64(s)
		pos := h & mask
		found := false
		for {
			entry := slots[pos]
			if entry == 0 {
				break
			}
			if bytes.Equal(dict[entry-1], s) {
				codes[r] = entry - 1
				found = true
				break
			}
			pos = (pos + 1) & mask
		}
		if found {
			continue
		}
		if len(dict) >= columnarTopKMaxDictEntries {
			return dict[:0], codes[:0], slots, false
		}
		if (len(dict)+1)*2 > tableSize {
			tableSize *= 2
			if tableSize > maxTable {
				return dict[:0], codes[:0], slots, false
			}
			slots = resizeFileProjection(slots, tableSize)
			clear(slots)
			mask = uint64(tableSize - 1)
			for i, existing := range dict {
				p := columnbatch.CanonicalHash64(existing) & mask
				for slots[p] != 0 {
					p = (p + 1) & mask
				}
				slots[p] = uint32(i + 1)
			}
			pos = h & mask
			for slots[pos] != 0 {
				pos = (pos + 1) & mask
			}
		}
		code := uint32(len(dict))
		dict = append(dict, s)
		slots[pos] = code + 1
		codes[r] = code
	}
	return dict, codes, slots, true
}

func materializeColumnarTopKCol(dst []Cell, col *columnarTopKCol, winners []uint32, arena []byte, r *Result) {
	if !col.hasNulls {
		switch col.typ {
		case columnbatch.TypeInt64:
			ints := col.ints
			for rowOut, rid := range winners {
				dst[rowOut] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(ints[rid])}
			}
		case columnbatch.TypeFloat64:
			floats := col.floats
			for rowOut, rid := range winners {
				dst[rowOut] = Cell{kind: TypeNumber, word: math.Float64bits(floats[rid])}
			}
		case columnbatch.TypeBool:
			bools := col.bools
			for rowOut, rid := range winners {
				dst[rowOut] = columnarBoolCell((bools[rid>>6]>>uint(rid&63))&1 != 0)
			}
		case columnbatch.TypeBytes:
			byteOff, byteLen := col.byteOff, col.byteLen
			for rowOut, rid := range winners {
				off, ln := byteOff[rid], byteLen[rid]
				copied := r.fileData.appendBytes(arena[off : off+ln])
				dst[rowOut] = Cell{kind: TypeString, text: byteview.String(copied)}
			}
		default:
			for rowOut := range winners {
				dst[rowOut] = nullCell()
			}
		}
		return
	}
	nulls := col.nulls
	switch col.typ {
	case columnbatch.TypeInt64:
		ints := col.ints
		for rowOut, rid := range winners {
			if colview.IsNullBit(nulls, int(rid)) {
				dst[rowOut] = nullCell()
			} else {
				dst[rowOut] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(ints[rid])}
			}
		}
	case columnbatch.TypeFloat64:
		floats := col.floats
		for rowOut, rid := range winners {
			if colview.IsNullBit(nulls, int(rid)) {
				dst[rowOut] = nullCell()
			} else {
				dst[rowOut] = Cell{kind: TypeNumber, word: math.Float64bits(floats[rid])}
			}
		}
	case columnbatch.TypeBool:
		bools := col.bools
		for rowOut, rid := range winners {
			if colview.IsNullBit(nulls, int(rid)) {
				dst[rowOut] = nullCell()
			} else {
				dst[rowOut] = columnarBoolCell((bools[rid>>6]>>uint(rid&63))&1 != 0)
			}
		}
	case columnbatch.TypeBytes:
		byteOff, byteLen := col.byteOff, col.byteLen
		for rowOut, rid := range winners {
			if colview.IsNullBit(nulls, int(rid)) {
				dst[rowOut] = nullCell()
			} else {
				off, ln := byteOff[rid], byteLen[rid]
				copied := r.fileData.appendBytes(arena[off : off+ln])
				dst[rowOut] = Cell{kind: TypeString, text: byteview.String(copied)}
			}
		}
	default:
		for rowOut := range winners {
			dst[rowOut] = nullCell()
		}
	}
}

func (p *plan) tryRunColumnarDynamicTopK(
	e *Exec,
	snap *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if snap == nil || snap.Len() == 0 || snap.Len() > columnarTopKMaxCachedRows {
		return false, nil
	}
	router := snap.PrimaryRouter()
	if router == nil || router.Generation() != snap.Generation() {
		return false, nil
	}
	if !p.columnarTopNEligible() || len(p.order) != 1 || p.order[0].value < 0 {
		return false, nil
	}
	orderSlot := sc.valToBatch[p.order[0].value]
	if orderSlot < 0 || orderSlot >= len(projCols) {
		return false, nil
	}
	if sc.cSc.topKCache == nil {
		sc.cSc.topKCache = &columnarTopKCache{}
	}
	tc := sc.cSc.topKCache
	if !tc.ensure(snap, router, projCols[orderSlot], orderSlot, projCols) {
		return false, nil
	}
	dir := p.order[0].dir
	var (
		winners []uint32
		tkStats TopKStats
		err     error
	)
	if len(tc.colView.Nulls) == 0 && tc.colView.Kind == colview.ColInt64 {
		winners, tkStats = tc.scanFastInt64NoNull(p.limit, dir.descending())
	} else if len(tc.colView.Nulls) == 0 && !tc.hasNaN && tc.colView.Kind == colview.ColFloat64 {
		winners, tkStats = tc.scanFastFloat64NoNullNoNaN(p.limit, dir.descending())
	} else {
		spec := OrderSpec{
			Desc:        dir.descending(),
			NullsLast:   !dir.nullsFirst(),
			TieBreakAsc: true,
		}
		winners, tkStats, err = tc.scanner.Scan(tc.winners[:0], tc.colView, &tc.zm, p.limit, spec)
		if err != nil {
			return false, nil
		}
		tc.winners = winners
	}

	r := &e.Result
	outRows := len(winners)
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	for ci, pc := range p.columns {
		dst := r.Columns[ci].Cells
		slot := sc.valToBatch[pc.value]
		if slot < 0 {
			for rowOut := range winners {
				dst[rowOut] = nullCell()
			}
			continue
		}
		materializeColumnarTopKCol(dst, &tc.cols[slot], winners, tc.arena, r)
	}
	r.RowCount = outRows
	stats.ProjectedRows = uint64(outRows)
	cs := CompressedExecStats{
		BlocksTotal:         tkStats.TotalBlocks,
		BlocksSkippedMinMax: tkStats.BlocksSkipped,
		BlocksScanned:       tkStats.BlocksVisited,
		RowsTotal:           snap.Len(),
		RowsScanned:         uint64(tkStats.RowsScanned),
		RowsSkipped:         snap.Len() - uint64(tkStats.RowsScanned),
	}
	e.finishMultiColumnarStats(sc, stats, cs, 1, len(projCols), uint64(tkStats.BlocksVisited), tkStats.RowsScanned)
	return true, nil
}

// canSkipWideBlockForTopK checks inline WSK1 min/max bounds against the current
// worst element of a full single-key Top-K heap before reading overflow extents
// or decompressing stripe columns.
func canSkipWideBlockForTopK(
	sm storeio.WideBlockSkipView,
	orderPhysCol int,
	h *columnarTopNHeap,
	k int,
	dir Direction,
) bool {
	if !sm.Valid() || h.count < k || len(h.slots) == 0 || h.numOrder != 1 {
		return false
	}
	worst := &h.orderVals[h.slots[0]]
	if worst.isNull {
		return false
	}
	desc := dir.descending()
	nullsFirst := dir.nullsFirst()
	switch worst.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		minV, maxV, hasNull, allNull, ok := sm.Int64Bounds(orderPhysCol)
		if !ok {
			return false
		}
		if allNull {
			return !nullsFirst
		}
		if nullsFirst && hasNull {
			return false
		}
		if desc {
			return maxV < worst.i64
		}
		return minV > worst.i64
	case columnbatch.TypeFloat64:
		if nullsFirst || math.IsNaN(worst.f64) {
			return false
		}
		if desc {
			return sm.CanSkipFloat64Range(orderPhysCol, worst.f64, 0, true, false)
		}
		return sm.CanSkipFloat64Range(orderPhysCol, 0, worst.f64, false, true)
	case columnbatch.TypeBytes:
		if nullsFirst {
			return false
		}
		wb := h.arena[worst.strOff : worst.strOff+worst.strLen]
		if desc {
			return sm.CanSkipBytesRange(orderPhysCol, wb, nil, true, false)
		}
		return sm.CanSkipBytesRange(orderPhysCol, nil, wb, false, true)
	default:
		return false
	}
}
