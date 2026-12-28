package query

import (
	"bytes"
	"cmp"
	"math"
)

// --- generic heap & block-order helpers ---

func heapifyBlocksBy(order []uint32, blocks []BlockZoneMap, better func(a, b BlockZoneMap) bool) {
	for i := len(order)/2 - 1; i >= 0; i-- {
		siftDownBlockBy(order, i, blocks, better)
	}
}

func siftDownBlockBy(order []uint32, i int, blocks []BlockZoneMap, better func(a, b BlockZoneMap) bool) {
	n := len(order)
	idx := order[i]
	z := blocks[idx]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		best, bestIdx := l, order[l]
		bestZ := blocks[bestIdx]
		if r := l + 1; r < n {
			rIdx := order[r]
			if rZ := blocks[rIdx]; better(rZ, bestZ) {
				best, bestIdx, bestZ = r, rIdx, rZ
			}
		}
		if !better(bestZ, z) {
			break
		}
		order[i] = bestIdx
		i = best
	}
	order[i] = idx
}

func siftUpTopK[T any](h []T, i int, outranks func(a, b T) bool) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		if !outranks(h[p], item) {
			break
		}
		h[i] = h[p]
		i = p
	}
	h[i] = item
}

func siftDownTopK[T any](h []T, i int, outranks func(a, b T) bool) {
	n := len(h)
	item := h[i]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && outranks(h[worst], h[r]) {
			worst = r
		}
		if !outranks(item, h[worst]) {
			break
		}
		h[i] = h[worst]
		i = worst
	}
	h[i] = item
}

func drainTopKRowIDs[T any](dst []uint32, h []T, rowID func(T) uint32, outranks func(a, b T) bool) []uint32 {
	n := len(h)
	dst = resize(dst, n)
	for out := n - 1; out >= 0; out-- {
		dst[out] = rowID(h[0])
		last := len(h) - 1
		h[0] = h[last]
		h = h[:last]
		if len(h) > 1 {
			siftDownTopK(h, 0, outranks)
		}
	}
	return dst
}

func topKOutranks(aValid, bValid bool, aRowID, bRowID uint32, spec OrderSpec, keyCmp func() int) bool {
	if aValid != bValid {
		if spec.NullsLast {
			return aValid
		}
		return !aValid
	}
	if aValid {
		if c := keyCmp(); c != 0 {
			if spec.Desc {
				return c > 0
			}
			return c < 0
		}
	}
	if spec.TieBreakAsc {
		return aRowID < bRowID
	}
	return aRowID > bRowID
}

func topKBlockBetter(a, b BlockZoneMap, spec OrderSpec, keyCmp func(a, b BlockZoneMap) int) bool {
	aNull := blockBestIsNull(a, spec.NullsLast)
	bNull := blockBestIsNull(b, spec.NullsLast)
	if c := cmpNullClass(aNull, bNull, spec.NullsLast); c != 0 {
		return c < 0
	}
	if !aNull {
		if c := keyCmp(a, b); c != 0 {
			if spec.Desc {
				return c > 0
			}
			return c < 0
		}
	}
	return cmpTieRowID(bestBlockRowID(a, spec.TieBreakAsc), bestBlockRowID(b, spec.TieBreakAsc), spec.TieBreakAsc) < 0
}

func topKBlockCanBeat(z BlockZoneMap, worstValid bool, worstRowID uint32, spec OrderSpec, keyCmp func(z BlockZoneMap) int) bool {
	if !worstValid {
		if !spec.NullsLast {
			return z.HasNull && tieRowIDOutranks(z, worstRowID, spec.TieBreakAsc)
		}
		if z.NonNullCount > 0 {
			return true
		}
		return tieRowIDOutranks(z, worstRowID, spec.TieBreakAsc)
	}
	if !spec.NullsLast && z.HasNull {
		return true
	}
	if z.NonNullCount == 0 {
		return false
	}
	c := keyCmp(z)
	if spec.Desc {
		if c > 0 {
			return true
		}
		if c < 0 {
			return false
		}
	} else {
		if c < 0 {
			return true
		}
		if c > 0 {
			return false
		}
	}
	return tieRowIDOutranks(z, worstRowID, spec.TieBreakAsc)
}

// --- int64 ordering & heap helpers ---

func intOutranks(a, b topKIntEntry, spec OrderSpec) bool {
	return topKOutranks(a.valid, b.valid, a.rowID, b.rowID, spec, func() int { return cmp.Compare(a.key, b.key) })
}

func intBlockBetter(a, b BlockZoneMap, spec OrderSpec) bool {
	return topKBlockBetter(a, b, spec, func(a, b BlockZoneMap) int {
		if spec.Desc {
			return cmp.Compare(a.MaxInt, b.MaxInt)
		}
		return cmp.Compare(a.MinInt, b.MinInt)
	})
}

func intBlockCanBeat(z BlockZoneMap, worst topKIntEntry, spec OrderSpec) bool {
	return topKBlockCanBeat(z, worst.valid, worst.rowID, spec, func(z BlockZoneMap) int {
		if spec.Desc {
			return cmp.Compare(z.MaxInt, worst.key)
		}
		return cmp.Compare(z.MinInt, worst.key)
	})
}

func heapifyBlocksInt(order []uint32, blocks []BlockZoneMap, spec OrderSpec) {
	heapifyBlocksBy(order, blocks, func(a, b BlockZoneMap) bool { return intBlockBetter(a, b, spec) })
}
func siftDownBlockInt(order []uint32, i int, blocks []BlockZoneMap, spec OrderSpec) {
	siftDownBlockBy(order, i, blocks, func(a, b BlockZoneMap) bool { return intBlockBetter(a, b, spec) })
}
func siftUpInt(h []topKIntEntry, i int, spec OrderSpec) {
	siftUpTopK(h, i, func(a, b topKIntEntry) bool { return intOutranks(a, b, spec) })
}
func siftDownInt(h []topKIntEntry, i int, spec OrderSpec) {
	siftDownTopK(h, i, func(a, b topKIntEntry) bool { return intOutranks(a, b, spec) })
}
func drainIntRowIDs(dst []uint32, h []topKIntEntry, spec OrderSpec) []uint32 {
	return drainTopKRowIDs(dst, h, func(e topKIntEntry) uint32 { return e.rowID }, func(a, b topKIntEntry) bool { return intOutranks(a, b, spec) })
}

// --- float64 (PG16 NaN > +Inf) ordering & heap helpers ---

func blockBestFloat(z BlockZoneMap, desc bool) float64 {
	if desc {
		if z.HasNaN {
			return math.NaN()
		}
		return z.MaxFlt
	}
	if z.HasNonNaN {
		return z.MinFlt
	}
	return math.NaN()
}

func fltOutranks(a, b topKFltEntry, spec OrderSpec) bool {
	return topKOutranks(a.valid, b.valid, a.rowID, b.rowID, spec, func() int { return cmpFloatPG(a.key, b.key) })
}
func fltBlockBetter(a, b BlockZoneMap, spec OrderSpec) bool {
	return topKBlockBetter(a, b, spec, func(a, b BlockZoneMap) int {
		return cmpFloatPG(blockBestFloat(a, spec.Desc), blockBestFloat(b, spec.Desc))
	})
}
func fltBlockCanBeat(z BlockZoneMap, worst topKFltEntry, spec OrderSpec) bool {
	return topKBlockCanBeat(z, worst.valid, worst.rowID, spec, func(z BlockZoneMap) int {
		return cmpFloatPG(blockBestFloat(z, spec.Desc), worst.key)
	})
}
func heapifyBlocksFlt(order []uint32, blocks []BlockZoneMap, spec OrderSpec) {
	heapifyBlocksBy(order, blocks, func(a, b BlockZoneMap) bool { return fltBlockBetter(a, b, spec) })
}
func siftDownBlockFlt(order []uint32, i int, blocks []BlockZoneMap, spec OrderSpec) {
	siftDownBlockBy(order, i, blocks, func(a, b BlockZoneMap) bool { return fltBlockBetter(a, b, spec) })
}
func siftUpFlt(h []topKFltEntry, i int, spec OrderSpec) {
	siftUpTopK(h, i, func(a, b topKFltEntry) bool { return fltOutranks(a, b, spec) })
}
func siftDownFlt(h []topKFltEntry, i int, spec OrderSpec) {
	siftDownTopK(h, i, func(a, b topKFltEntry) bool { return fltOutranks(a, b, spec) })
}
func drainFltRowIDs(dst []uint32, h []topKFltEntry, spec OrderSpec) []uint32 {
	return drainTopKRowIDs(dst, h, func(e topKFltEntry) uint32 { return e.rowID }, func(a, b topKFltEntry) bool { return fltOutranks(a, b, spec) })
}

// --- dict text ordering & heap helpers ---

func txtOutranks(a, b topKTxtEntry, spec OrderSpec, dictSorted bool) bool {
	return topKOutranks(a.valid, b.valid, a.rowID, b.rowID, spec, func() int {
		if dictSorted {
			return cmp.Compare(a.code, b.code)
		}
		return bytes.Compare(a.bytes, b.bytes)
	})
}
func txtBlockBetter(a, b BlockZoneMap, spec OrderSpec, dictSorted bool) bool {
	return topKBlockBetter(a, b, spec, func(a, b BlockZoneMap) int {
		if dictSorted {
			if spec.Desc {
				return cmp.Compare(a.MaxCode, b.MaxCode)
			}
			return cmp.Compare(a.MinCode, b.MinCode)
		}
		if spec.Desc {
			return bytes.Compare(a.MaxBytes, b.MaxBytes)
		}
		return bytes.Compare(a.MinBytes, b.MinBytes)
	})
}
func txtBlockCanBeat(z BlockZoneMap, worst topKTxtEntry, spec OrderSpec, dictSorted bool) bool {
	return topKBlockCanBeat(z, worst.valid, worst.rowID, spec, func(z BlockZoneMap) int {
		if dictSorted {
			if spec.Desc {
				return cmp.Compare(z.MaxCode, worst.code)
			}
			return cmp.Compare(z.MinCode, worst.code)
		}
		if spec.Desc {
			return bytes.Compare(z.MaxBytes, worst.bytes)
		}
		return bytes.Compare(z.MinBytes, worst.bytes)
	})
}
func heapifyBlocksTxt(order []uint32, blocks []BlockZoneMap, spec OrderSpec, dictSorted bool) {
	heapifyBlocksBy(order, blocks, func(a, b BlockZoneMap) bool { return txtBlockBetter(a, b, spec, dictSorted) })
}
func siftDownBlockTxt(order []uint32, i int, blocks []BlockZoneMap, spec OrderSpec, dictSorted bool) {
	siftDownBlockBy(order, i, blocks, func(a, b BlockZoneMap) bool { return txtBlockBetter(a, b, spec, dictSorted) })
}
func siftUpTxt(h []topKTxtEntry, i int, spec OrderSpec, dictSorted bool) {
	siftUpTopK(h, i, func(a, b topKTxtEntry) bool { return txtOutranks(a, b, spec, dictSorted) })
}
func siftDownTxt(h []topKTxtEntry, i int, spec OrderSpec, dictSorted bool) {
	siftDownTopK(h, i, func(a, b topKTxtEntry) bool { return txtOutranks(a, b, spec, dictSorted) })
}
func drainTxtRowIDs(dst []uint32, h []topKTxtEntry, spec OrderSpec, dictSorted bool) []uint32 {
	return drainTopKRowIDs(dst, h, func(e topKTxtEntry) uint32 { return e.rowID }, func(a, b topKTxtEntry) bool { return txtOutranks(a, b, spec, dictSorted) })
}
