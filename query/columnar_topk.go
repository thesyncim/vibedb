package query

import (
	"bytes"
	"cmp"
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibecodec/colview"
	"github.com/thesyncim/vibedb/internal/storeio"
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

func (c *columnarTopKCol) isNull(row int) bool {
	if !c.hasNulls {
		return false
	}
	return colview.IsNullBit(c.nulls, row)
}

func (c *columnarTopKCol) cell(row int, arena []byte, r *Result) Cell {
	if c.isNull(row) {
		return nullCell()
	}
	switch c.typ {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(c.ints[row])}
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(c.floats[row])}
	case columnbatch.TypeBool:
		return columnarBoolCell((c.bools[row>>6]>>uint(row&63))&1 != 0)
	case columnbatch.TypeBytes:
		off, ln := c.byteOff[row], c.byteLen[row]
		copied := r.fileData.appendBytes(arena[off : off+ln])
		return Cell{kind: TypeString, text: byteview.String(copied)}
	default:
		return nullCell()
	}
}

type topKFastInt struct {
	key int64
	row uint32
}

type topKFastFlt struct {
	key float64
	row uint32
}

// columnarTopKCache caches an immutable colview.ColView, ZoneMapIndex,
// reusable DynamicTopKScanner, and projected typed payload slices for a single
// VCSB snapshot generation so repeated ORDER BY col LIMIT K queries run in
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
	fastIntHeap    []topKFastInt
	fastFltHeap    []topKFastFlt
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
		slices.SortFunc(tc.blockOrderAsc, func(a, b uint32) int {
			if c := cmp.Compare(blocks[a].MinInt, blocks[b].MinInt); c != 0 {
				return c
			}
			return cmp.Compare(blocks[a].Start, blocks[b].Start)
		})
		slices.SortFunc(tc.blockOrderDesc, func(a, b uint32) int {
			if c := cmp.Compare(blocks[b].MaxInt, blocks[a].MaxInt); c != 0 {
				return c
			}
			return cmp.Compare(blocks[a].Start, blocks[b].Start)
		})
	case colview.ColFloat64:
		if !tc.hasNaN {
			slices.SortFunc(tc.blockOrderAsc, func(a, b uint32) int {
				if c := cmp.Compare(blocks[a].MinFlt, blocks[b].MinFlt); c != 0 {
					return c
				}
				return cmp.Compare(blocks[a].Start, blocks[b].Start)
			})
			slices.SortFunc(tc.blockOrderDesc, func(a, b uint32) int {
				if c := cmp.Compare(blocks[b].MaxFlt, blocks[a].MaxFlt); c != 0 {
					return c
				}
				return cmp.Compare(blocks[a].Start, blocks[b].Start)
			})
		}
	}
	tc.colView = cv
	tc.eligible = true
	return true
}

func (tc *columnarTopKCache) scanFastInt64NoNull(k int, desc bool) (winners []uint32, stats TopKStats) {
	blocks := tc.zm.Blocks
	vals := tc.colView.Ints
	stats.TotalBlocks = len(blocks)
	if k > tc.colView.RowCount {
		k = tc.colView.RowCount
	}
	h := tc.fastIntHeap
	if cap(h) < k {
		h = make([]topKFastInt, 0, k)
	} else {
		h = h[:0]
	}
	order := tc.blockOrderAsc
	if desc {
		order = tc.blockOrderDesc
	}
	if desc {
		for _, bi := range order {
			z := blocks[bi]
			if len(h) == k {
				if z.MaxInt < h[0].key || (z.MaxInt == h[0].key && z.Start >= h[0].row) {
					stats.BlocksSkipped++
					if z.MaxInt < h[0].key {
						stats.BlocksSkipped = stats.TotalBlocks - stats.BlocksVisited
						stats.EarlyStopped = true
						break
					}
					continue
				}
			}
			stats.BlocksVisited++
			start, end := int(z.Start), int(z.End)
			stats.RowsScanned += end - start
			r := start
			for len(h) < k && r < end {
				h = append(h, topKFastInt{key: vals[r], row: uint32(r)})
				siftUpFastIntDesc(h, len(h)-1)
				r++
			}
			if r < end {
				rootKey := h[0].key
				rootRow := h[0].row
				for ; r < end; r++ {
					v := vals[r]
					if v < rootKey {
						continue
					}
					if v == rootKey && uint32(r) >= rootRow {
						continue
					}
					h[0] = topKFastInt{key: v, row: uint32(r)}
					siftDownFastIntDesc(h, 0)
					rootKey = h[0].key
					rootRow = h[0].row
				}
			}
		}
		tc.fastIntHeap = h
		out := resizeFileProjection(tc.winners, len(h))
		for i := len(h) - 1; i >= 0; i-- {
			out[i] = h[0].row
			last := len(h) - 1
			h[0] = h[last]
			h = h[:last]
			if len(h) > 1 {
				siftDownFastIntDesc(h, 0)
			}
		}
		tc.winners = out
		return out, stats
	}
	for _, bi := range order {
		z := blocks[bi]
		if len(h) == k {
			if z.MinInt > h[0].key || (z.MinInt == h[0].key && z.Start >= h[0].row) {
				stats.BlocksSkipped++
				if z.MinInt > h[0].key {
					stats.BlocksSkipped = stats.TotalBlocks - stats.BlocksVisited
					stats.EarlyStopped = true
					break
				}
				continue
			}
		}
		stats.BlocksVisited++
		start, end := int(z.Start), int(z.End)
		stats.RowsScanned += end - start
		r := start
		for len(h) < k && r < end {
			h = append(h, topKFastInt{key: vals[r], row: uint32(r)})
			siftUpFastIntAsc(h, len(h)-1)
			r++
		}
		if r < end {
			rootKey := h[0].key
			rootRow := h[0].row
			for ; r < end; r++ {
				v := vals[r]
				if v > rootKey {
					continue
				}
				if v == rootKey && uint32(r) >= rootRow {
					continue
				}
				h[0] = topKFastInt{key: v, row: uint32(r)}
				siftDownFastIntAsc(h, 0)
				rootKey = h[0].key
				rootRow = h[0].row
			}
		}
	}
	tc.fastIntHeap = h
	out := resizeFileProjection(tc.winners, len(h))
	for i := len(h) - 1; i >= 0; i-- {
		out[i] = h[0].row
		last := len(h) - 1
		h[0] = h[last]
		h = h[:last]
		if len(h) > 1 {
			siftDownFastIntAsc(h, 0)
		}
	}
	tc.winners = out
	return out, stats
}

func (tc *columnarTopKCache) scanFastFloat64NoNullNoNaN(k int, desc bool) (winners []uint32, stats TopKStats) {
	blocks := tc.zm.Blocks
	vals := tc.colView.Floats
	stats.TotalBlocks = len(blocks)
	if k > tc.colView.RowCount {
		k = tc.colView.RowCount
	}
	h := tc.fastFltHeap
	if cap(h) < k {
		h = make([]topKFastFlt, 0, k)
	} else {
		h = h[:0]
	}
	order := tc.blockOrderAsc
	if desc {
		order = tc.blockOrderDesc
	}
	if desc {
		for _, bi := range order {
			z := blocks[bi]
			if len(h) == k {
				if z.MaxFlt < h[0].key || (z.MaxFlt == h[0].key && z.Start >= h[0].row) {
					stats.BlocksSkipped++
					if z.MaxFlt < h[0].key {
						stats.BlocksSkipped = stats.TotalBlocks - stats.BlocksVisited
						stats.EarlyStopped = true
						break
					}
					continue
				}
			}
			stats.BlocksVisited++
			start, end := int(z.Start), int(z.End)
			stats.RowsScanned += end - start
			r := start
			for len(h) < k && r < end {
				h = append(h, topKFastFlt{key: vals[r], row: uint32(r)})
				siftUpFastFltDesc(h, len(h)-1)
				r++
			}
			if r < end {
				rootKey := h[0].key
				rootRow := h[0].row
				for ; r < end; r++ {
					v := vals[r]
					if v < rootKey {
						continue
					}
					if v == rootKey && uint32(r) >= rootRow {
						continue
					}
					h[0] = topKFastFlt{key: v, row: uint32(r)}
					siftDownFastFltDesc(h, 0)
					rootKey = h[0].key
					rootRow = h[0].row
				}
			}
		}
		tc.fastFltHeap = h
		out := resizeFileProjection(tc.winners, len(h))
		for i := len(h) - 1; i >= 0; i-- {
			out[i] = h[0].row
			last := len(h) - 1
			h[0] = h[last]
			h = h[:last]
			if len(h) > 1 {
				siftDownFastFltDesc(h, 0)
			}
		}
		tc.winners = out
		return out, stats
	}
	for _, bi := range order {
		z := blocks[bi]
		if len(h) == k {
			if z.MinFlt > h[0].key || (z.MinFlt == h[0].key && z.Start >= h[0].row) {
				stats.BlocksSkipped++
				if z.MinFlt > h[0].key {
					stats.BlocksSkipped = stats.TotalBlocks - stats.BlocksVisited
					stats.EarlyStopped = true
					break
				}
				continue
			}
		}
		stats.BlocksVisited++
		start, end := int(z.Start), int(z.End)
		stats.RowsScanned += end - start
		r := start
		for len(h) < k && r < end {
			h = append(h, topKFastFlt{key: vals[r], row: uint32(r)})
			siftUpFastFltAsc(h, len(h)-1)
			r++
		}
		if r < end {
			rootKey := h[0].key
			rootRow := h[0].row
			for ; r < end; r++ {
				v := vals[r]
				if v > rootKey {
					continue
				}
				if v == rootKey && uint32(r) >= rootRow {
					continue
				}
				h[0] = topKFastFlt{key: v, row: uint32(r)}
				siftDownFastFltAsc(h, 0)
				rootKey = h[0].key
				rootRow = h[0].row
			}
		}
	}
	tc.fastFltHeap = h
	out := resizeFileProjection(tc.winners, len(h))
	for i := len(h) - 1; i >= 0; i-- {
		out[i] = h[0].row
		last := len(h) - 1
		h[0] = h[last]
		h = h[:last]
		if len(h) > 1 {
			siftDownFastFltAsc(h, 0)
		}
	}
	tc.winners = out
	return out, stats
}

// DESC top-K keeps a min-heap (worst = smallest key, or largest rowID on tie).
func siftUpFastIntDesc(h []topKFastInt, i int) {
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

func siftDownFastIntDesc(h []topKFastInt, i int) {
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

// ASC top-K keeps a max-heap (worst = largest key, or largest rowID on tie).
func siftUpFastIntAsc(h []topKFastInt, i int) {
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

func siftDownFastIntAsc(h []topKFastInt, i int) {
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

func siftUpFastFltDesc(h []topKFastFlt, i int) {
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

func siftDownFastFltDesc(h []topKFastFlt, i int) {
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

func siftUpFastFltAsc(h []topKFastFlt, i int) {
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

func siftDownFastFltAsc(h []topKFastFlt, i int) {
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

func appendColumnarTopKCol(dst *columnarTopKCol, src *columnbatch.Column, n, rowBase int, arena *[]byte) bool {
	if src.HasNulls() {
		dst.hasNulls = true
		words := colview.NullBitmapWords(rowBase + n)
		if cap(dst.nulls) < words {
			next := make([]uint64, words)
			copy(next, dst.nulls)
			dst.nulls = next
		} else {
			prev := len(dst.nulls)
			dst.nulls = dst.nulls[:words]
			clear(dst.nulls[prev:words])
		}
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
		words := colview.NullBitmapWords(rowBase + n)
		if cap(dst.bools) < words {
			next := make([]uint64, words)
			copy(next, dst.bools)
			dst.bools = next
		} else {
			prev := len(dst.bools)
			dst.bools = dst.bools[:words]
			clear(dst.bools[prev:words])
		}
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

func hashColumnarBytesFNV(b []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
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
	if cap(codes) < n {
		codes = make([]uint32, n)
	} else {
		codes = codes[:n]
	}
	dict = dict[:0]

	const initialTable = 128
	const maxTable = columnarTopKMaxDictEntries * 2
	tableSize := initialTable
	if cap(slots) >= initialTable {
		prev := min(cap(slots), maxTable)
		for tableSize*2 <= prev {
			tableSize *= 2
		}
		slots = slots[:tableSize]
		clear(slots)
	} else {
		slots = make([]uint32, tableSize)
	}
	mask := uint64(tableSize - 1)
	hasNulls := len(nulls) > 0

	for r := range n {
		if hasNulls && colview.IsNullBit(nulls, r) {
			codes[r] = 0
			continue
		}
		off := byteOff[r]
		s := arena[off : off+byteLen[r]]
		h := hashColumnarBytesFNV(s)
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
			if cap(slots) >= tableSize {
				slots = slots[:tableSize]
				clear(slots)
			} else {
				slots = make([]uint32, tableSize)
			}
			mask = uint64(tableSize - 1)
			for i, existing := range dict {
				p := hashColumnarBytesFNV(existing) & mask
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
	for rowOut, rid := range winners {
		rowIdx := int(rid)
		for ci, pc := range p.columns {
			slot := sc.valToBatch[pc.value]
			if slot < 0 {
				r.Columns[ci].Cells[rowOut] = nullCell()
				continue
			}
			r.Columns[ci].Cells[rowOut] = tc.cols[slot].cell(rowIdx, tc.arena, r)
		}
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
