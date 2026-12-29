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
	exprjit "github.com/thesyncim/vibeexpr"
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
	typ       columnbatch.ColType
	hasNulls  bool
	nulls     []uint64
	intsOff   *exprjit.OffHeapInt64Slice
	floatsOff *exprjit.OffHeapFloat64Slice
	ints      []int64
	floats    []float64
	bools     []uint64
	byteOff   []uint32
	byteLen   []uint32
}

func (c *columnarTopKCol) reset(typ columnbatch.ColType) {
	c.typ = typ
	c.hasNulls = false
	c.nulls = c.nulls[:0]
	if typ != columnbatch.TypeInt64 && c.intsOff != nil {
		c.intsOff.Release()
		c.intsOff = nil
	} else if c.intsOff != nil {
		c.intsOff.Reset()
	}
	if typ != columnbatch.TypeFloat64 && c.floatsOff != nil {
		c.floatsOff.Release()
		c.floatsOff = nil
	} else if c.floatsOff != nil {
		c.floatsOff.Reset()
	}
	c.ints = nil
	c.floats = nil
	c.bools = c.bools[:0]
	c.byteOff = c.byteOff[:0]
	c.byteLen = c.byteLen[:0]
}

func (c *columnarTopKCol) release() {
	if c.intsOff != nil {
		c.intsOff.Release()
		c.intsOff = nil
	}
	if c.floatsOff != nil {
		c.floatsOff.Release()
		c.floatsOff = nil
	}
	c.ints = nil
	c.floats = nil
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

type topKFastItem[T cmp.Ordered] struct {
	key T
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
	fastIntHeap    []topKFastItem[int64]
	fastFltHeap    []topKFastItem[float64]
	scanner        DynamicTopKScanner
	dict           [][]byte
	dictCodes      []uint32
	dictSlots      []uint32
	winners        []uint32
	dynExec        *exprjit.DynamicTopKExecutor
	dynK           int
	dynMinMode     bool
	dynZoneMaps    []exprjit.ZoneMap
	dynIdx         []int32
	dynI64Scores   []int64
	dynF64Scores   []float64
	dynI64Prog     exprjit.Program
	dynF64Prog     exprjit.Program
	batch          columnbatch.Batch
}

// Close releases off-heap column backing slices and any DynamicTopKExecutor.
func (tc *columnarTopKCache) Close() error {
	if tc == nil {
		return nil
	}
	var err error
	if tc.dynExec != nil {
		err = tc.dynExec.Close()
		tc.dynExec = nil
	}
	for i := range tc.cols {
		tc.cols[i].release()
	}
	tc.cols = nil
	tc.dynZoneMaps = nil
	return err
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
		prev := tc.cols
		tc.cols = make([]columnarTopKCol, len(projCols))
		copy(tc.cols, prev)
	} else {
		for i := len(projCols); i < len(tc.cols); i++ {
			tc.cols[i].release()
		}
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

	return tc.rebuildIndex(cv, rowCount)
}

func (tc *columnarTopKCache) rebuildIndex(cv colview.ColView, rowCount int) bool {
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
	tc.rebuildDynZoneMaps(cv.Kind, blocks)
	if tc.dynExec != nil {
		_ = tc.dynExec.Close()
		tc.dynExec = nil
	}
	tc.colView = cv
	tc.eligible = true
	return true
}

func (tc *columnarTopKCache) rebuildDynZoneMaps(kind colview.ColKind, blocks []BlockZoneMap) {
	if cap(tc.dynZoneMaps) < len(blocks) {
		tc.dynZoneMaps = make([]exprjit.ZoneMap, len(blocks))
	} else {
		tc.dynZoneMaps = tc.dynZoneMaps[:len(blocks)]
	}
	for i, b := range blocks {
		if b.NonNullCount == 0 {
			tc.dynZoneMaps[i].Cols = nil
			continue
		}
		switch kind {
		case colview.ColInt64:
			tc.dynZoneMaps[i].Cols = []exprjit.ColRange{{
				Min:      b.MinInt,
				Max:      b.MaxInt,
				HasNulls: b.HasNull,
			}}
		case colview.ColFloat64:
			if b.HasNaN || !b.HasNonNaN {
				tc.dynZoneMaps[i].Cols = nil
			} else {
				tc.dynZoneMaps[i].Cols = []exprjit.ColRange{{
					HasF64:   true,
					MinF64:   b.MinFlt,
					MaxF64:   b.MaxFlt,
					HasNulls: b.HasNull,
					HasNaN:   false,
				}}
			}
		default:
			tc.dynZoneMaps[i].Cols = nil
		}
	}
}

func (tc *columnarTopKCache) ensureDynExec(k int, minMode bool) (*exprjit.DynamicTopKExecutor, error) {
	if tc.dynExec != nil && tc.dynK == k && tc.dynMinMode == minMode {
		return tc.dynExec, nil
	}
	if tc.dynExec != nil {
		_ = tc.dynExec.Close()
		tc.dynExec = nil
	}
	ex, err := exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
		K:          k,
		MinMode:    minMode,
		MorselRows: tc.zm.BlockSize,
		Cache:      vcsbJITCodeCache,
		ZoneMaps:   tc.dynZoneMaps,
	})
	if err != nil {
		return nil, err
	}
	tc.dynExec = ex
	tc.dynK = k
	tc.dynMinMode = minMode
	return ex, nil
}

func sortTopKWinnersOrdered[T cmp.Ordered](idxs []int32, scores []T, desc bool) {
	n := len(idxs)
	for i := 1; i < n; i++ {
		ki, ks := idxs[i], scores[i]
		j := i - 1
		for j >= 0 {
			sj, ij := scores[j], idxs[j]
			if desc {
				if sj > ks || (sj == ks && ij < ki) {
					break
				}
			} else {
				if sj < ks || (sj == ks && ij < ki) {
					break
				}
			}
			idxs[j+1], scores[j+1] = ij, sj
			j--
		}
		idxs[j+1], scores[j+1] = ki, ks
	}
}

func (tc *columnarTopKCache) appendTrailingNullRows(out []uint32, k int) []uint32 {
	if len(out) >= k || len(tc.colView.Nulls) == 0 {
		return out
	}
	for r := range tc.colView.RowCount {
		if colview.IsNullBit(tc.colView.Nulls, r) {
			out = append(out, uint32(r))
			if len(out) >= k {
				break
			}
		}
	}
	return out
}

func (tc *columnarTopKCache) scanWithDynamicTopK(k int, desc, nullsLast bool) (winners []uint32, stats TopKStats, ok bool) {
	hasNulls := len(tc.colView.Nulls) > 0
	if hasNulls && !nullsLast {
		return nil, stats, false
	}
	kind := tc.colView.Kind
	if kind != colview.ColInt64 && (kind != colview.ColFloat64 || tc.hasNaN) {
		return nil, stats, false
	}
	k = min(k, tc.colView.RowCount)
	if k <= 0 {
		return tc.winners[:0], stats, true
	}
	ex, err := tc.ensureDynExec(k, !desc)
	if err != nil {
		return nil, stats, false
	}
	if cap(tc.dynIdx) < k {
		tc.dynIdx = make([]int32, k)
	} else {
		tc.dynIdx = tc.dynIdx[:k]
	}
	in := exprjit.EvalInput{
		RowCount:    tc.colView.RowCount,
		TopK:        k,
		TopKMinMode: !desc,
	}
	if hasNulls {
		in.ColNulls[0] = tc.colView.Nulls
	}
	ex.ResetStats()
	var n int
	if kind == colview.ColInt64 {
		if len(tc.dynI64Prog.Nodes) == 0 {
			tc.dynI64Prog = exprjit.Program{
				NumCols:    1,
				Nodes:      []exprjit.Node{exprjit.ColRef(0)},
				FilterNode: -1,
				ValueNode:  0,
				Sink:       exprjit.SinkTopKI64,
			}
		}
		if cap(tc.dynI64Scores) < k {
			tc.dynI64Scores = make([]int64, k)
		} else {
			tc.dynI64Scores = tc.dynI64Scores[:k]
		}
		in.Cols[0] = tc.colView.Ints
		n, _, err = ex.EvalTopKI64(&tc.dynI64Prog, &in, tc.dynIdx, tc.dynI64Scores)
		if err != nil {
			return nil, stats, false
		}
		sortTopKWinnersOrdered(tc.dynIdx[:n], tc.dynI64Scores[:n], desc)
	} else {
		if len(tc.dynF64Prog.Nodes) == 0 {
			tc.dynF64Prog = exprjit.Program{
				NumCols:    1,
				Nodes:      []exprjit.Node{exprjit.F64ColRef(0)},
				FilterNode: -1,
				ValueNode:  0,
				Sink:       exprjit.SinkTopKF64,
			}
		}
		if cap(tc.dynF64Scores) < k {
			tc.dynF64Scores = make([]float64, k)
		} else {
			tc.dynF64Scores = tc.dynF64Scores[:k]
		}
		in.F64Cols[0] = tc.colView.Floats
		n, _, err = ex.EvalTopKF64(&tc.dynF64Prog, &in, tc.dynIdx, tc.dynF64Scores)
		if err != nil {
			return nil, stats, false
		}
		sortTopKWinnersOrdered(tc.dynIdx[:n], tc.dynF64Scores[:n], desc)
	}
	out := resizeFileProjection(tc.winners, n)
	for i := range n {
		out[i] = uint32(tc.dynIdx[i])
	}
	if n < k && hasNulls {
		out = tc.appendTrailingNullRows(out, k)
	}
	tc.winners = out
	ds := ex.Stats()
	stats = TopKStats{
		TotalBlocks:   int(ds.MorselsTotal),
		BlocksSkipped: int(ds.MorselsZoneSkipped),
		BlocksVisited: int(ds.MorselsTotal - ds.MorselsZoneSkipped),
		RowsScanned:   int(ds.RowsScanned),
		EarlyStopped:  ds.MorselsZoneSkipped > 0,
	}
	return out, stats, true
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

func (tc *columnarTopKCache) scanFastInt64NoNull(k int, desc bool) (winners []uint32, stats TopKStats) {
	blocks := tc.zm.Blocks
	vals := tc.colView.Ints
	stats.TotalBlocks = len(blocks)
	k = min(k, tc.colView.RowCount)
	h := tc.fastIntHeap
	if cap(h) < k {
		h = make([]topKFastItem[int64], 0, k)
	} else {
		h = h[:0]
	}
	order := tc.blockOrderAsc
	if desc {
		order = tc.blockOrderDesc
	}
	for _, bi := range order {
		z := blocks[bi]
		if len(h) == k {
			zb := z.MinInt
			if desc {
				zb = z.MaxInt
			}
			if (desc && zb < h[0].key) || (!desc && zb > h[0].key) {
				stats.BlocksSkipped = stats.TotalBlocks - stats.BlocksVisited
				stats.EarlyStopped = true
				break
			}
			if zb == h[0].key && z.Start >= h[0].row {
				stats.BlocksSkipped++
				continue
			}
		}
		stats.BlocksVisited++
		start, end := int(z.Start), int(z.End)
		stats.RowsScanned += end - start
		if desc {
			h = scanFastNoNullDesc(h, vals, start, end, k)
		} else {
			h = scanFastNoNullAsc(h, vals, start, end, k)
		}
	}
	tc.fastIntHeap, tc.winners = drainFastTopK(h, tc.winners, desc)
	return tc.winners, stats
}

func (tc *columnarTopKCache) scanFastFloat64NoNullNoNaN(k int, desc bool) (winners []uint32, stats TopKStats) {
	blocks := tc.zm.Blocks
	vals := tc.colView.Floats
	stats.TotalBlocks = len(blocks)
	k = min(k, tc.colView.RowCount)
	h := tc.fastFltHeap
	if cap(h) < k {
		h = make([]topKFastItem[float64], 0, k)
	} else {
		h = h[:0]
	}
	order := tc.blockOrderAsc
	if desc {
		order = tc.blockOrderDesc
	}
	for _, bi := range order {
		z := blocks[bi]
		if len(h) == k {
			zb := z.MinFlt
			if desc {
				zb = z.MaxFlt
			}
			if (desc && zb < h[0].key) || (!desc && zb > h[0].key) {
				stats.BlocksSkipped = stats.TotalBlocks - stats.BlocksVisited
				stats.EarlyStopped = true
				break
			}
			if zb == h[0].key && z.Start >= h[0].row {
				stats.BlocksSkipped++
				continue
			}
		}
		stats.BlocksVisited++
		start, end := int(z.Start), int(z.End)
		stats.RowsScanned += end - start
		if desc {
			h = scanFastNoNullDesc(h, vals, start, end, k)
		} else {
			h = scanFastNoNullAsc(h, vals, start, end, k)
		}
	}
	tc.fastFltHeap, tc.winners = drainFastTopK(h, tc.winners, desc)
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
		if dst.intsOff == nil {
			s, err := exprjit.NewOffHeapInt64Slice(nil, max(n, 256))
			if err != nil {
				return false
			}
			dst.intsOff = s
		}
		if err := dst.intsOff.AppendSlice(src.I64[:n]); err != nil {
			return false
		}
		dst.ints = dst.intsOff.Data()
	case columnbatch.TypeFloat64:
		if dst.floatsOff == nil {
			s, err := exprjit.NewOffHeapFloat64Slice(nil, max(n, 256))
			if err != nil {
				return false
			}
			dst.floatsOff = s
		}
		if err := dst.floatsOff.AppendSlice(src.F64[:n]); err != nil {
			return false
		}
		dst.floats = dst.floatsOff.Data()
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
		usedDyn bool
	)
	winners, tkStats, usedDyn = tc.scanWithDynamicTopK(p.limit, dir.descending(), !dir.nullsFirst())
	if !usedDyn {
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
