package query

import (
	"bytes"
	"math"
)

// --- int64 ordering & heap helpers ---

func intOutranks(a, b topKIntEntry, spec OrderSpec) bool {
	if a.valid != b.valid {
		if spec.NullsLast {
			return a.valid
		}
		return !a.valid
	}
	if a.valid && a.key != b.key {
		if spec.Desc {
			return a.key > b.key
		}
		return a.key < b.key
	}
	if spec.TieBreakAsc {
		return a.rowID < b.rowID
	}
	return a.rowID > b.rowID
}

func intBlockBetter(a, b BlockZoneMap, spec OrderSpec) bool {
	aNull := blockBestIsNull(a, spec.NullsLast)
	bNull := blockBestIsNull(b, spec.NullsLast)
	if c := cmpNullClass(aNull, bNull, spec.NullsLast); c != 0 {
		return c < 0
	}
	if !aNull {
		var av, bv int64
		if spec.Desc {
			av, bv = a.MaxInt, b.MaxInt
		} else {
			av, bv = a.MinInt, b.MinInt
		}
		if av != bv {
			if spec.Desc {
				return av > bv
			}
			return av < bv
		}
	}
	return cmpTieRowID(bestBlockRowID(a, spec.TieBreakAsc), bestBlockRowID(b, spec.TieBreakAsc), spec.TieBreakAsc) < 0
}

func intBlockCanBeat(z BlockZoneMap, worst topKIntEntry, spec OrderSpec) bool {
	if !worst.valid {
		if !spec.NullsLast {
			return z.HasNull && tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
		}
		if z.NonNullCount > 0 {
			return true
		}
		return tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
	}
	if !spec.NullsLast && z.HasNull {
		return true
	}
	if z.NonNullCount == 0 {
		return false
	}
	if spec.Desc {
		if z.MaxInt > worst.key {
			return true
		}
		if z.MaxInt < worst.key {
			return false
		}
	} else {
		if z.MinInt < worst.key {
			return true
		}
		if z.MinInt > worst.key {
			return false
		}
	}
	return tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
}

func heapifyBlocksInt(order []uint32, blocks []BlockZoneMap, spec OrderSpec) {
	for i := len(order)/2 - 1; i >= 0; i-- {
		siftDownBlockInt(order, i, blocks, spec)
	}
}

func siftDownBlockInt(order []uint32, i int, blocks []BlockZoneMap, spec OrderSpec) {
	n := len(order)
	idx := order[i]
	z := blocks[idx]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		best := l
		bestIdx := order[l]
		bestZ := blocks[bestIdx]
		if r := l + 1; r < n {
			rIdx := order[r]
			rZ := blocks[rIdx]
			if intBlockBetter(rZ, bestZ, spec) {
				best = r
				bestIdx = rIdx
				bestZ = rZ
			}
		}
		if !intBlockBetter(bestZ, z, spec) {
			break
		}
		order[i] = bestIdx
		i = best
	}
	order[i] = idx
}

func siftUpInt(h []topKIntEntry, i int, spec OrderSpec) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		if !intOutranks(h[p], item, spec) {
			break
		}
		h[i] = h[p]
		i = p
	}
	h[i] = item
}

func siftDownInt(h []topKIntEntry, i int, spec OrderSpec) {
	n := len(h)
	item := h[i]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && intOutranks(h[worst], h[r], spec) {
			worst = r
		}
		if !intOutranks(item, h[worst], spec) {
			break
		}
		h[i] = h[worst]
		i = worst
	}
	h[i] = item
}

func drainIntRowIDs(dst []uint32, h []topKIntEntry, spec OrderSpec) []uint32 {
	n := len(h)
	if cap(dst) < n {
		dst = make([]uint32, n)
	} else {
		dst = dst[:n]
	}
	for out := n - 1; out >= 0; out-- {
		dst[out] = h[0].rowID
		last := len(h) - 1
		h[0] = h[last]
		h = h[:last]
		if len(h) > 1 {
			siftDownInt(h, 0, spec)
		}
	}
	return dst
}

// --- float64 (PG16 NaN > +Inf) ordering & heap helpers ---

func fltOutranks(a, b topKFltEntry, spec OrderSpec) bool {
	if a.valid != b.valid {
		if spec.NullsLast {
			return a.valid
		}
		return !a.valid
	}
	if a.valid {
		if c := cmpFloatPG(a.key, b.key); c != 0 {
			if spec.Desc {
				return c > 0
			}
			return c < 0
		}
	}
	if spec.TieBreakAsc {
		return a.rowID < b.rowID
	}
	return a.rowID > b.rowID
}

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

func fltBlockBetter(a, b BlockZoneMap, spec OrderSpec) bool {
	aNull := blockBestIsNull(a, spec.NullsLast)
	bNull := blockBestIsNull(b, spec.NullsLast)
	if c := cmpNullClass(aNull, bNull, spec.NullsLast); c != 0 {
		return c < 0
	}
	if !aNull {
		if c := cmpFloatPG(blockBestFloat(a, spec.Desc), blockBestFloat(b, spec.Desc)); c != 0 {
			if spec.Desc {
				return c > 0
			}
			return c < 0
		}
	}
	return cmpTieRowID(bestBlockRowID(a, spec.TieBreakAsc), bestBlockRowID(b, spec.TieBreakAsc), spec.TieBreakAsc) < 0
}

func fltBlockCanBeat(z BlockZoneMap, worst topKFltEntry, spec OrderSpec) bool {
	if !worst.valid {
		if !spec.NullsLast {
			return z.HasNull && tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
		}
		if z.NonNullCount > 0 {
			return true
		}
		return tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
	}
	if !spec.NullsLast && z.HasNull {
		return true
	}
	if z.NonNullCount == 0 {
		return false
	}
	c := cmpFloatPG(blockBestFloat(z, spec.Desc), worst.key)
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
	return tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
}

func heapifyBlocksFlt(order []uint32, blocks []BlockZoneMap, spec OrderSpec) {
	for i := len(order)/2 - 1; i >= 0; i-- {
		siftDownBlockFlt(order, i, blocks, spec)
	}
}

func siftDownBlockFlt(order []uint32, i int, blocks []BlockZoneMap, spec OrderSpec) {
	n := len(order)
	idx := order[i]
	z := blocks[idx]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		best := l
		bestIdx := order[l]
		bestZ := blocks[bestIdx]
		if r := l + 1; r < n {
			rIdx := order[r]
			rZ := blocks[rIdx]
			if fltBlockBetter(rZ, bestZ, spec) {
				best = r
				bestIdx = rIdx
				bestZ = rZ
			}
		}
		if !fltBlockBetter(bestZ, z, spec) {
			break
		}
		order[i] = bestIdx
		i = best
	}
	order[i] = idx
}

func siftUpFlt(h []topKFltEntry, i int, spec OrderSpec) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		if !fltOutranks(h[p], item, spec) {
			break
		}
		h[i] = h[p]
		i = p
	}
	h[i] = item
}

func siftDownFlt(h []topKFltEntry, i int, spec OrderSpec) {
	n := len(h)
	item := h[i]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && fltOutranks(h[worst], h[r], spec) {
			worst = r
		}
		if !fltOutranks(item, h[worst], spec) {
			break
		}
		h[i] = h[worst]
		i = worst
	}
	h[i] = item
}

func drainFltRowIDs(dst []uint32, h []topKFltEntry, spec OrderSpec) []uint32 {
	n := len(h)
	if cap(dst) < n {
		dst = make([]uint32, n)
	} else {
		dst = dst[:n]
	}
	for out := n - 1; out >= 0; out-- {
		dst[out] = h[0].rowID
		last := len(h) - 1
		h[0] = h[last]
		h = h[:last]
		if len(h) > 1 {
			siftDownFlt(h, 0, spec)
		}
	}
	return dst
}

// --- dict text ordering & heap helpers ---

func txtOutranks(a, b topKTxtEntry, spec OrderSpec, dictSorted bool) bool {
	if a.valid != b.valid {
		if spec.NullsLast {
			return a.valid
		}
		return !a.valid
	}
	if a.valid {
		var c int
		if dictSorted {
			if a.code < b.code {
				c = -1
			} else if a.code > b.code {
				c = 1
			}
		} else {
			c = bytes.Compare(a.bytes, b.bytes)
		}
		if c != 0 {
			if spec.Desc {
				return c > 0
			}
			return c < 0
		}
	}
	if spec.TieBreakAsc {
		return a.rowID < b.rowID
	}
	return a.rowID > b.rowID
}

func txtBlockBetter(a, b BlockZoneMap, spec OrderSpec, dictSorted bool) bool {
	aNull := blockBestIsNull(a, spec.NullsLast)
	bNull := blockBestIsNull(b, spec.NullsLast)
	if c := cmpNullClass(aNull, bNull, spec.NullsLast); c != 0 {
		return c < 0
	}
	if !aNull {
		var c int
		if dictSorted {
			var ac, bc uint32
			if spec.Desc {
				ac, bc = a.MaxCode, b.MaxCode
			} else {
				ac, bc = a.MinCode, b.MinCode
			}
			if ac < bc {
				c = -1
			} else if ac > bc {
				c = 1
			}
		} else {
			if spec.Desc {
				c = bytes.Compare(a.MaxBytes, b.MaxBytes)
			} else {
				c = bytes.Compare(a.MinBytes, b.MinBytes)
			}
		}
		if c != 0 {
			if spec.Desc {
				return c > 0
			}
			return c < 0
		}
	}
	return cmpTieRowID(bestBlockRowID(a, spec.TieBreakAsc), bestBlockRowID(b, spec.TieBreakAsc), spec.TieBreakAsc) < 0
}

func txtBlockCanBeat(z BlockZoneMap, worst topKTxtEntry, spec OrderSpec, dictSorted bool) bool {
	if !worst.valid {
		if !spec.NullsLast {
			return z.HasNull && tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
		}
		if z.NonNullCount > 0 {
			return true
		}
		return tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
	}
	if !spec.NullsLast && z.HasNull {
		return true
	}
	if z.NonNullCount == 0 {
		return false
	}
	var c int
	if dictSorted {
		var zc uint32
		if spec.Desc {
			zc = z.MaxCode
		} else {
			zc = z.MinCode
		}
		if zc < worst.code {
			c = -1
		} else if zc > worst.code {
			c = 1
		}
	} else {
		if spec.Desc {
			c = bytes.Compare(z.MaxBytes, worst.bytes)
		} else {
			c = bytes.Compare(z.MinBytes, worst.bytes)
		}
	}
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
	return tieRowIDOutranks(z, worst.rowID, spec.TieBreakAsc)
}

func heapifyBlocksTxt(order []uint32, blocks []BlockZoneMap, spec OrderSpec, dictSorted bool) {
	for i := len(order)/2 - 1; i >= 0; i-- {
		siftDownBlockTxt(order, i, blocks, spec, dictSorted)
	}
}

func siftDownBlockTxt(order []uint32, i int, blocks []BlockZoneMap, spec OrderSpec, dictSorted bool) {
	n := len(order)
	idx := order[i]
	z := blocks[idx]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		best := l
		bestIdx := order[l]
		bestZ := blocks[bestIdx]
		if r := l + 1; r < n {
			rIdx := order[r]
			rZ := blocks[rIdx]
			if txtBlockBetter(rZ, bestZ, spec, dictSorted) {
				best = r
				bestIdx = rIdx
				bestZ = rZ
			}
		}
		if !txtBlockBetter(bestZ, z, spec, dictSorted) {
			break
		}
		order[i] = bestIdx
		i = best
	}
	order[i] = idx
}

func siftUpTxt(h []topKTxtEntry, i int, spec OrderSpec, dictSorted bool) {
	item := h[i]
	for i > 0 {
		p := (i - 1) >> 1
		if !txtOutranks(h[p], item, spec, dictSorted) {
			break
		}
		h[i] = h[p]
		i = p
	}
	h[i] = item
}

func siftDownTxt(h []topKTxtEntry, i int, spec OrderSpec, dictSorted bool) {
	n := len(h)
	item := h[i]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && txtOutranks(h[worst], h[r], spec, dictSorted) {
			worst = r
		}
		if !txtOutranks(item, h[worst], spec, dictSorted) {
			break
		}
		h[i] = h[worst]
		i = worst
	}
	h[i] = item
}

func drainTxtRowIDs(dst []uint32, h []topKTxtEntry, spec OrderSpec, dictSorted bool) []uint32 {
	n := len(h)
	if cap(dst) < n {
		dst = make([]uint32, n)
	} else {
		dst = dst[:n]
	}
	for out := n - 1; out >= 0; out-- {
		dst[out] = h[0].rowID
		last := len(h) - 1
		h[0] = h[last]
		h = h[:last]
		if len(h) > 1 {
			siftDownTxt(h, 0, spec, dictSorted)
		}
	}
	return dst
}
