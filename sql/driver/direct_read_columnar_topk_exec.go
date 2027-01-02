package driver

import (
	"context"
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
)

func (tp *durableTopKPlan) ensureExec(k int) (*exprjit.DynamicTopKExecutor, error) {
	if tp.tkExec != nil && tp.tkCap == k {
		return tp.tkExec, nil
	}
	tk, err := exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
		K:          k,
		MinMode:    !tp.desc,
		NullsFirst: tp.nullsFirst,
		TieBreak:   tp.tieBreakFn,
		Cache:      query.SharedExprJIT().Cache(),
	})
	if err != nil {
		return nil, err
	}
	tp.tkExec, tp.tkCap = tk, k
	return tk, nil
}

func cmpTopKF64PG(a, b float64) int {
	aNaN, bNaN := math.IsNaN(a), math.IsNaN(b)
	if aNaN || bNaN {
		if aNaN && bNaN {
			return 0
		}
		if aNaN {
			return 1
		}
		return -1
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func (tp *durableTopKPlan) compareTie(rowA, rowB int32) int {
	cc := tp.tieCC
	ra, rb := int(rowA), int(rowB)
	for i := range tp.tieKeys {
		tk := &tp.tieKeys[i]
		col := cc.cols[tk.pos]
		var aNull, bNull bool
		if tk.isJSONBStr {
			if tp.curOrdHasNulls {
				aNull = (tp.curOrdNulls[ra>>6] & (uint64(1) << uint(ra&63))) != 0
				bNull = (tp.curOrdNulls[rb>>6] & (uint64(1) << uint(rb&63))) != 0
			}
		} else if col.hasNulls {
			aNull = (col.nulls[ra>>6] & (uint64(1) << uint(ra&63))) != 0
			bNull = (col.nulls[rb>>6] & (uint64(1) << uint(rb&63))) != 0
		}
		if aNull || bNull {
			if aNull && bNull {
				continue
			}
			if aNull == tk.nullsFirst {
				return -1
			}
			return 1
		}
		var c int
		switch tk.typ {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			va, vb := col.ints[ra], col.ints[rb]
			if va < vb {
				c = -1
			} else if va > vb {
				c = 1
			}
		case columnbatch.TypeFloat64:
			c = cmpTopKF64PG(col.floats[ra], col.floats[rb])
		case columnbatch.TypeBool:
			ba := (col.bools[ra>>6] >> uint(ra&63)) & 1
			bb := (col.bools[rb>>6] >> uint(rb&63)) & 1
			if ba < bb {
				c = -1
			} else if ba > bb {
				c = 1
			}
		case columnbatch.TypeBytes:
			switch {
			case tk.isUUIDLo:
				va, vb := col.uuidLo[ra], col.uuidLo[rb]
				if va < vb {
					c = -1
				} else if va > vb {
					c = 1
				}
			case isTemporalTypedKind(tk.kind):
				va, vb := col.tsMicros[ra], col.tsMicros[rb]
				if va < vb {
					c = -1
				} else if va > vb {
					c = 1
				}
			case tk.kind == typedUUID:
				ha, hb := col.uuidHi[ra], col.uuidHi[rb]
				if ha < hb {
					c = -1
				} else if ha > hb {
					c = 1
				} else if la, lb := col.uuidLo[ra], col.uuidLo[rb]; la < lb {
					c = -1
				} else if la > lb {
					c = 1
				}
			default:
				c = compareStrView16(col.strViews[ra], col.strViews[rb], col.strArena.Bytes())
			}
		case columnbatch.TypeDynamic:
			if tk.isJSONBStr {
				c = compareStrView16(tp.curOrdViews[ra], tp.curOrdViews[rb], tp.curOrdArena)
			}
		}
		if c != 0 {
			if tk.desc {
				return -c
			}
			return c
		}
	}
	return 0
}

func topKWinnerBetterI64(ai int32, as int64, aNull bool, bi int32, bs int64, bNull bool, desc, nullsFirst bool, tieBreak func(int32, int32) int) bool {
	if aNull || bNull {
		if aNull != bNull {
			return aNull == nullsFirst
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

func topKWinnerBetterF64(ai int32, as float64, aNull bool, bi int32, bs float64, bNull bool, desc, nullsFirst bool, tieBreak func(int32, int32) int) bool {
	if aNull || bNull {
		if aNull != bNull {
			return aNull == nullsFirst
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

func sortTopKI64Full(idxs []int32, scores []int64, nulls []bool, desc, nullsFirst bool, tieBreak func(int32, int32) int) {
	n := len(idxs)
	if n <= 32 {
		for i := 1; i < n; i++ {
			iv, sv, nv, j := idxs[i], scores[i], nulls[i], i-1
			for j >= 0 && topKWinnerBetterI64(iv, sv, nv, idxs[j], scores[j], nulls[j], desc, nullsFirst, tieBreak) {
				idxs[j+1], scores[j+1], nulls[j+1] = idxs[j], scores[j], nulls[j]
				j--
			}
			idxs[j+1], scores[j+1], nulls[j+1] = iv, sv, nv
		}
		return
	}
	// Max-heap by winner order (worst element at root) -> descending sort places best first.
	siftDown := func(lo, hi int) {
		iv, sv, nv := idxs[lo], scores[lo], nulls[lo]
		root := lo
		for {
			child := root*2 + 1
			if child >= hi {
				break
			}
			ci, cs, cn := idxs[child], scores[child], nulls[child]
			if child+1 < hi {
				ri, rs, rn := idxs[child+1], scores[child+1], nulls[child+1]
				if topKWinnerBetterI64(ci, cs, cn, ri, rs, rn, desc, nullsFirst, tieBreak) {
					child, ci, cs, cn = child+1, ri, rs, rn
				}
			}
			if !topKWinnerBetterI64(iv, sv, nv, ci, cs, cn, desc, nullsFirst, tieBreak) {
				break
			}
			idxs[root], scores[root], nulls[root] = ci, cs, cn
			root = child
		}
		idxs[root], scores[root], nulls[root] = iv, sv, nv
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		idxs[0], idxs[end] = idxs[end], idxs[0]
		scores[0], scores[end] = scores[end], scores[0]
		nulls[0], nulls[end] = nulls[end], nulls[0]
		siftDown(0, end)
	}
}

func sortTopKF64Full(idxs []int32, scores []float64, nulls []bool, desc, nullsFirst bool, tieBreak func(int32, int32) int) {
	n := len(idxs)
	if n <= 32 {
		for i := 1; i < n; i++ {
			iv, sv, nv, j := idxs[i], scores[i], nulls[i], i-1
			for j >= 0 && topKWinnerBetterF64(iv, sv, nv, idxs[j], scores[j], nulls[j], desc, nullsFirst, tieBreak) {
				idxs[j+1], scores[j+1], nulls[j+1] = idxs[j], scores[j], nulls[j]
				j--
			}
			idxs[j+1], scores[j+1], nulls[j+1] = iv, sv, nv
		}
		return
	}
	siftDown := func(lo, hi int) {
		iv, sv, nv := idxs[lo], scores[lo], nulls[lo]
		root := lo
		for {
			child := root*2 + 1
			if child >= hi {
				break
			}
			ci, cs, cn := idxs[child], scores[child], nulls[child]
			if child+1 < hi {
				ri, rs, rn := idxs[child+1], scores[child+1], nulls[child+1]
				if topKWinnerBetterF64(ci, cs, cn, ri, rs, rn, desc, nullsFirst, tieBreak) {
					child, ci, cs, cn = child+1, ri, rs, rn
				}
			}
			if !topKWinnerBetterF64(iv, sv, nv, ci, cs, cn, desc, nullsFirst, tieBreak) {
				break
			}
			idxs[root], scores[root], nulls[root] = ci, cs, cn
			root = child
		}
		idxs[root], scores[root], nulls[root] = iv, sv, nv
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		idxs[0], idxs[end] = idxs[end], idxs[0]
		scores[0], scores[end] = scores[end], scores[0]
		nulls[0], nulls[end] = nulls[end], nulls[0]
		siftDown(0, end)
	}
}

func sortTopKI64InPlace(idxs []int32, scores []int64, desc bool) {
	n := len(idxs)
	if n <= 32 {
		for i := 1; i < n; i++ {
			iv, sv, j := idxs[i], scores[i], i-1
			for j >= 0 && ((desc && sv > scores[j]) || (!desc && sv < scores[j]) || (sv == scores[j] && iv < idxs[j])) {
				idxs[j+1], scores[j+1] = idxs[j], scores[j]
				j--
			}
			idxs[j+1], scores[j+1] = iv, sv
		}
		return
	}
	siftDown := func(lo, hi int) {
		iv, sv := idxs[lo], scores[lo]
		root := lo
		for {
			child := root*2 + 1
			if child >= hi {
				break
			}
			ci, cs := idxs[child], scores[child]
			if child+1 < hi {
				ri, rs := idxs[child+1], scores[child+1]
				if (desc && (rs < cs || (rs == cs && ri > ci))) || (!desc && (rs > cs || (rs == cs && ri > ci))) {
					child, ci, cs = child+1, ri, rs
				}
			}
			if (desc && (cs > sv || (cs == sv && ci <= iv))) || (!desc && (cs < sv || (cs == sv && ci <= iv))) {
				break
			}
			idxs[root], scores[root] = ci, cs
			root = child
		}
		idxs[root], scores[root] = iv, sv
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		idxs[0], idxs[end] = idxs[end], idxs[0]
		scores[0], scores[end] = scores[end], scores[0]
		siftDown(0, end)
	}
}

func sortTopKF64InPlace(idxs []int32, scores []float64, desc bool) {
	n := len(idxs)
	if n <= 32 {
		for i := 1; i < n; i++ {
			iv, sv, j := idxs[i], scores[i], i-1
			for j >= 0 && ((desc && sv > scores[j]) || (!desc && sv < scores[j]) || (sv == scores[j] && iv < idxs[j])) {
				idxs[j+1], scores[j+1] = idxs[j], scores[j]
				j--
			}
			idxs[j+1], scores[j+1] = iv, sv
		}
		return
	}
	siftDown := func(lo, hi int) {
		iv, sv := idxs[lo], scores[lo]
		root := lo
		for {
			child := root*2 + 1
			if child >= hi {
				break
			}
			ci, cs := idxs[child], scores[child]
			if child+1 < hi {
				ri, rs := idxs[child+1], scores[child+1]
				if (desc && (rs < cs || (rs == cs && ri > ci))) || (!desc && (rs > cs || (rs == cs && ri > ci))) {
					child, ci, cs = child+1, ri, rs
				}
			}
			if (desc && (cs > sv || (cs == sv && ci <= iv))) || (!desc && (cs < sv || (cs == sv && ci <= iv))) {
				break
			}
			idxs[root], scores[root] = ci, cs
			root = child
		}
		idxs[root], scores[root] = iv, sv
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		idxs[0], idxs[end] = idxs[end], idxs[0]
		scores[0], scores[end] = scores[end], scores[0]
		siftDown(0, end)
	}
}

func copyTopKIndices(idxs []int32, off int, out []uint32) []uint32 {
	if off >= len(idxs) {
		return out[:0]
	}
	win := idxs[off:]
	out = growSlice(out, len(win))
	for i, idx := range win {
		out[i] = uint32(idx)
	}
	return out[:len(win)]
}

func finishTopKI64(idxs []int32, scores []int64, off int, desc bool, out []uint32) []uint32 {
	sortTopKI64InPlace(idxs, scores, desc)
	return copyTopKIndices(idxs, off, out)
}

func finishTopKF64(idxs []int32, scores []float64, off int, desc bool, out []uint32) []uint32 {
	sortTopKF64InPlace(idxs, scores, desc)
	return copyTopKIndices(idxs, off, out)
}

// topKSelectI64Sel maintains a bounded binary heap of the best k row indices
// from sel ranked by scores[r] with lowest-row-index tie-breaking (matching
// vibeexpr's DynamicTopKExecutor semantics), returning the kept row indices in
// sorted best-first order in outRows.
//
// Retained for filtered shapes where vibeexpr v0.6.2's DynamicTopKExecutor is
// slower than native SinkFilterIndices + zero-copy heap selection:
//   - StrView16 durable filters (1.21x-1.66x slower under DynamicTopKExecutor
//     because OpStrView16Cmp uses scalar spill code evaluated before $cutoff).
//   - In-memory filters on compressed non-order columns (1.44x slower under
//     DynamicTopKExecutor because CompressedCols are not sliced per morsel).
func topKSelectI64Sel(sel []uint32, scores []int64, k int, desc bool, heapIdx []int32, heapScore []int64, outRows []uint32) []uint32 {
	if k <= 0 || len(sel) == 0 {
		return outRows[:0]
	}
	heapIdx = heapIdx[:k]
	heapScore = heapScore[:k]
	if k == 1 {
		bestI := int32(sel[0])
		bestS := scores[bestI]
		if desc {
			for _, r := range sel[1:] {
				s := scores[r]
				if s > bestS || (s == bestS && int32(r) < bestI) {
					bestI, bestS = int32(r), s
				}
			}
		} else {
			for _, r := range sel[1:] {
				s := scores[r]
				if s < bestS || (s == bestS && int32(r) < bestI) {
					bestI, bestS = int32(r), s
				}
			}
		}
		outRows = growSlice(outRows, 1)
		outRows[0] = uint32(bestI)
		return outRows[:1]
	}
	if desc {
		n := topKSelectI64Desc(sel, scores, k, heapIdx, heapScore)
		return finishTopKI64(heapIdx[:n], heapScore[:n], 0, true, outRows)
	}
	n := topKSelectI64Asc(sel, scores, k, heapIdx, heapScore)
	return finishTopKI64(heapIdx[:n], heapScore[:n], 0, false, outRows)
}

func siftDownTopKI64Min(heapIdx []int32, heapScore []int64, k int, idx int32, s int64) {
	i := 0
	for {
		l := (i << 1) + 1
		if l >= k {
			break
		}
		w, ws, wi := l, heapScore[l], heapIdx[l]
		if rc := l + 1; rc < k {
			if cs, ci := heapScore[rc], heapIdx[rc]; cs < ws || (cs == ws && ci > wi) {
				w, ws, wi = rc, cs, ci
			}
		}
		if ws > s || (ws == s && wi <= idx) {
			break
		}
		heapIdx[i], heapScore[i] = wi, ws
		i = w
	}
	heapIdx[i], heapScore[i] = idx, s
}

func siftDownTopKI64Max(heapIdx []int32, heapScore []int64, k int, idx int32, s int64) {
	i := 0
	for {
		l := (i << 1) + 1
		if l >= k {
			break
		}
		w, ws, wi := l, heapScore[l], heapIdx[l]
		if rc := l + 1; rc < k {
			if cs, ci := heapScore[rc], heapIdx[rc]; cs > ws || (cs == ws && ci > wi) {
				w, ws, wi = rc, cs, ci
			}
		}
		if ws < s || (ws == s && wi <= idx) {
			break
		}
		heapIdx[i], heapScore[i] = wi, ws
		i = w
	}
	heapIdx[i], heapScore[i] = idx, s
}

func siftUpTopKI64Min(heapIdx []int32, heapScore []int64, n int, idx int32, s int64) {
	i := n
	for i > 0 {
		p := (i - 1) >> 1
		ps, pi := heapScore[p], heapIdx[p]
		if s > ps || (s == ps && idx < pi) {
			break
		}
		heapIdx[i], heapScore[i] = pi, ps
		i = p
	}
	heapIdx[i], heapScore[i] = idx, s
}

func siftUpTopKI64Max(heapIdx []int32, heapScore []int64, n int, idx int32, s int64) {
	i := n
	for i > 0 {
		p := (i - 1) >> 1
		ps, pi := heapScore[p], heapIdx[p]
		if s < ps || (s == ps && idx < pi) {
			break
		}
		heapIdx[i], heapScore[i] = pi, ps
		i = p
	}
	heapIdx[i], heapScore[i] = idx, s
}

func topKSelectI64Desc(sel []uint32, scores []int64, k int, heapIdx []int32, heapScore []int64) int {
	if len(sel) <= k {
		for n, r := range sel {
			siftUpTopKI64Min(heapIdx, heapScore, n, int32(r), scores[r])
		}
		return len(sel)
	}
	// When scores trend upward across sel (common on PK / append-only timestamp
	// scans), walking backward places the top-k winners in the heap immediately
	// and avoids O(n log k) sift-downs. Row indices still break ties identically.
	if scores[sel[len(sel)-1]] > scores[sel[0]] {
		end := len(sel) - k
		for n := range k {
			r := sel[len(sel)-1-n]
			siftUpTopKI64Min(heapIdx, heapScore, n, int32(r), scores[r])
		}
		rootS, rootI := heapScore[0], heapIdx[0]
		pos := end - 1
		for ; pos >= 3; pos -= 4 {
			r0, r1, r2, r3 := sel[pos], sel[pos-1], sel[pos-2], sel[pos-3]
			s0, s1, s2, s3 := scores[r0], scores[r1], scores[r2], scores[r3]
			if s0 < rootS && s1 < rootS && s2 < rootS && s3 < rootS {
				continue
			}
			for _, p := range [4]struct {
				r uint32
				s int64
			}{{r0, s0}, {r1, s1}, {r2, s2}, {r3, s3}} {
				if p.s < rootS || (p.s == rootS && int32(p.r) >= rootI) {
					continue
				}
				siftDownTopKI64Min(heapIdx, heapScore, k, int32(p.r), p.s)
				rootS, rootI = heapScore[0], heapIdx[0]
			}
		}
		for ; pos >= 0; pos-- {
			r := sel[pos]
			s := scores[r]
			if s < rootS || (s == rootS && int32(r) >= rootI) {
				continue
			}
			siftDownTopKI64Min(heapIdx, heapScore, k, int32(r), s)
			rootS, rootI = heapScore[0], heapIdx[0]
		}
		return k
	}
	for n, r := range sel[:k] {
		siftUpTopKI64Min(heapIdx, heapScore, n, int32(r), scores[r])
	}
	rootS, rootI := heapScore[0], heapIdx[0]
	rest := sel[k:]
	pos := 0
	for ; pos+4 <= len(rest); pos += 4 {
		c := rest[pos : pos+4 : pos+4]
		r0, r1, r2, r3 := c[0], c[1], c[2], c[3]
		s0, s1, s2, s3 := scores[r0], scores[r1], scores[r2], scores[r3]
		if s0 < rootS && s1 < rootS && s2 < rootS && s3 < rootS {
			continue
		}
		for _, p := range [4]struct {
			r uint32
			s int64
		}{{r0, s0}, {r1, s1}, {r2, s2}, {r3, s3}} {
			if p.s < rootS || (p.s == rootS && int32(p.r) >= rootI) {
				continue
			}
			siftDownTopKI64Min(heapIdx, heapScore, k, int32(p.r), p.s)
			rootS, rootI = heapScore[0], heapIdx[0]
		}
	}
	for _, r := range rest[pos:] {
		s := scores[r]
		if s < rootS || (s == rootS && int32(r) >= rootI) {
			continue
		}
		siftDownTopKI64Min(heapIdx, heapScore, k, int32(r), s)
		rootS, rootI = heapScore[0], heapIdx[0]
	}
	return k
}

func topKSelectI64Asc(sel []uint32, scores []int64, k int, heapIdx []int32, heapScore []int64) int {
	if len(sel) <= k {
		for n, r := range sel {
			siftUpTopKI64Max(heapIdx, heapScore, n, int32(r), scores[r])
		}
		return len(sel)
	}
	if scores[sel[len(sel)-1]] < scores[sel[0]] {
		end := len(sel) - k
		for n := range k {
			r := sel[len(sel)-1-n]
			siftUpTopKI64Max(heapIdx, heapScore, n, int32(r), scores[r])
		}
		rootS, rootI := heapScore[0], heapIdx[0]
		pos := end - 1
		for ; pos >= 3; pos -= 4 {
			r0, r1, r2, r3 := sel[pos], sel[pos-1], sel[pos-2], sel[pos-3]
			s0, s1, s2, s3 := scores[r0], scores[r1], scores[r2], scores[r3]
			if s0 > rootS && s1 > rootS && s2 > rootS && s3 > rootS {
				continue
			}
			for _, p := range [4]struct {
				r uint32
				s int64
			}{{r0, s0}, {r1, s1}, {r2, s2}, {r3, s3}} {
				if p.s > rootS || (p.s == rootS && int32(p.r) >= rootI) {
					continue
				}
				siftDownTopKI64Max(heapIdx, heapScore, k, int32(p.r), p.s)
				rootS, rootI = heapScore[0], heapIdx[0]
			}
		}
		for ; pos >= 0; pos-- {
			r := sel[pos]
			s := scores[r]
			if s > rootS || (s == rootS && int32(r) >= rootI) {
				continue
			}
			siftDownTopKI64Max(heapIdx, heapScore, k, int32(r), s)
			rootS, rootI = heapScore[0], heapIdx[0]
		}
		return k
	}
	for n, r := range sel[:k] {
		siftUpTopKI64Max(heapIdx, heapScore, n, int32(r), scores[r])
	}
	rootS, rootI := heapScore[0], heapIdx[0]
	rest := sel[k:]
	pos := 0
	for ; pos+4 <= len(rest); pos += 4 {
		c := rest[pos : pos+4 : pos+4]
		r0, r1, r2, r3 := c[0], c[1], c[2], c[3]
		s0, s1, s2, s3 := scores[r0], scores[r1], scores[r2], scores[r3]
		if s0 > rootS && s1 > rootS && s2 > rootS && s3 > rootS {
			continue
		}
		for _, p := range [4]struct {
			r uint32
			s int64
		}{{r0, s0}, {r1, s1}, {r2, s2}, {r3, s3}} {
			if p.s > rootS || (p.s == rootS && int32(p.r) >= rootI) {
				continue
			}
			siftDownTopKI64Max(heapIdx, heapScore, k, int32(p.r), p.s)
			rootS, rootI = heapScore[0], heapIdx[0]
		}
	}
	for _, r := range rest[pos:] {
		s := scores[r]
		if s > rootS || (s == rootS && int32(r) >= rootI) {
			continue
		}
		siftDownTopKI64Max(heapIdx, heapScore, k, int32(r), s)
		rootS, rootI = heapScore[0], heapIdx[0]
	}
	return k
}

// topKSelectF64Sel is the float64 counterpart to topKSelectI64Sel (ignoring NaN).
func topKSelectF64Sel(sel []uint32, scores []float64, k int, desc bool, heapIdx []int32, heapScore []float64, outRows []uint32) []uint32 {
	if k <= 0 || len(sel) == 0 {
		return outRows[:0]
	}
	heapIdx = heapIdx[:k]
	heapScore = heapScore[:k]
	if desc {
		n := topKSelectF64Desc(sel, scores, k, heapIdx, heapScore)
		return finishTopKF64(heapIdx[:n], heapScore[:n], 0, true, outRows)
	}
	n := topKSelectF64Asc(sel, scores, k, heapIdx, heapScore)
	return finishTopKF64(heapIdx[:n], heapScore[:n], 0, false, outRows)
}

func siftDownTopKF64Min(heapIdx []int32, heapScore []float64, k int, idx int32, s float64) {
	i := 0
	for {
		l := (i << 1) + 1
		if l >= k {
			break
		}
		w, ws, wi := l, heapScore[l], heapIdx[l]
		if rc := l + 1; rc < k {
			if cs, ci := heapScore[rc], heapIdx[rc]; cs < ws || (cs == ws && ci > wi) {
				w, ws, wi = rc, cs, ci
			}
		}
		if !(ws < s || (ws == s && wi > idx)) {
			break
		}
		heapIdx[i], heapScore[i] = wi, ws
		i = w
	}
	heapIdx[i], heapScore[i] = idx, s
}

func siftDownTopKF64Max(heapIdx []int32, heapScore []float64, k int, idx int32, s float64) {
	i := 0
	for {
		l := (i << 1) + 1
		if l >= k {
			break
		}
		w, ws, wi := l, heapScore[l], heapIdx[l]
		if rc := l + 1; rc < k {
			if cs, ci := heapScore[rc], heapIdx[rc]; cs > ws || (cs == ws && ci > wi) {
				w, ws, wi = rc, cs, ci
			}
		}
		if !(ws > s || (ws == s && wi > idx)) {
			break
		}
		heapIdx[i], heapScore[i] = wi, ws
		i = w
	}
	heapIdx[i], heapScore[i] = idx, s
}

func topKSelectF64Desc(sel []uint32, scores []float64, k int, heapIdx []int32, heapScore []float64) int {
	n := 0
	pos := 0
	for ; pos < len(sel) && n < k; pos++ {
		r := sel[pos]
		s := scores[r]
		if math.IsNaN(s) {
			continue
		}
		idx := int32(r)
		i := n
		n++
		for i > 0 {
			p := (i - 1) >> 1
			ps, pi := heapScore[p], heapIdx[p]
			if !(s < ps || (s == ps && idx > pi)) {
				break
			}
			heapIdx[i], heapScore[i] = pi, ps
			i = p
		}
		heapIdx[i], heapScore[i] = idx, s
	}
	if n < k {
		return n
	}
	rootS, rootI := heapScore[0], heapIdx[0]
	rest := sel[pos:]
	j := 0
	for ; j+4 <= len(rest); j += 4 {
		c := rest[j : j+4 : j+4]
		r0, r1, r2, r3 := c[0], c[1], c[2], c[3]
		s0, s1, s2, s3 := scores[r0], scores[r1], scores[r2], scores[r3]
		// Strict < returns false for NaN, ==, and >, leaving all non-trivial cases to the scalar loop.
		if s0 < rootS && s1 < rootS && s2 < rootS && s3 < rootS {
			continue
		}
		for _, p := range [4]struct {
			r uint32
			s float64
		}{{r0, s0}, {r1, s1}, {r2, s2}, {r3, s3}} {
			if !(p.s > rootS) && (p.s != rootS || int32(p.r) >= rootI) {
				continue
			}
			siftDownTopKF64Min(heapIdx, heapScore, k, int32(p.r), p.s)
			rootS, rootI = heapScore[0], heapIdx[0]
		}
	}
	for _, r := range rest[j:] {
		s := scores[r]
		if !(s > rootS) && (s != rootS || int32(r) >= rootI) {
			continue
		}
		siftDownTopKF64Min(heapIdx, heapScore, k, int32(r), s)
		rootS, rootI = heapScore[0], heapIdx[0]
	}
	return k
}

func topKSelectF64Asc(sel []uint32, scores []float64, k int, heapIdx []int32, heapScore []float64) int {
	n := 0
	pos := 0
	for ; pos < len(sel) && n < k; pos++ {
		r := sel[pos]
		s := scores[r]
		if math.IsNaN(s) {
			continue
		}
		idx := int32(r)
		i := n
		n++
		for i > 0 {
			p := (i - 1) >> 1
			ps, pi := heapScore[p], heapIdx[p]
			if !(s > ps || (s == ps && idx > pi)) {
				break
			}
			heapIdx[i], heapScore[i] = pi, ps
			i = p
		}
		heapIdx[i], heapScore[i] = idx, s
	}
	if n < k {
		return n
	}
	rootS, rootI := heapScore[0], heapIdx[0]
	rest := sel[pos:]
	j := 0
	for ; j+4 <= len(rest); j += 4 {
		c := rest[j : j+4 : j+4]
		r0, r1, r2, r3 := c[0], c[1], c[2], c[3]
		s0, s1, s2, s3 := scores[r0], scores[r1], scores[r2], scores[r3]
		if s0 > rootS && s1 > rootS && s2 > rootS && s3 > rootS {
			continue
		}
		for _, p := range [4]struct {
			r uint32
			s float64
		}{{r0, s0}, {r1, s1}, {r2, s2}, {r3, s3}} {
			if !(p.s < rootS) && (p.s != rootS || int32(p.r) >= rootI) {
				continue
			}
			siftDownTopKF64Max(heapIdx, heapScore, k, int32(p.r), p.s)
			rootS, rootI = heapScore[0], heapIdx[0]
		}
	}
	for _, r := range rest[j:] {
		s := scores[r]
		if !(s < rootS) && (s != rootS || int32(r) >= rootI) {
			continue
		}
		siftDownTopKF64Max(heapIdx, heapScore, k, int32(r), s)
		rootS, rootI = heapScore[0], heapIdx[0]
	}
	return k
}

func topKSelectI64SelFull(
	sel []uint32, scores []int64, colNulls []uint64, hasNulls bool, k int,
	desc, nullsFirst bool, tieBreak func(int32, int32) int,
	heapIdx []int32, heapScore []int64, heapNull []bool, outRows []uint32,
) []uint32 {
	if k <= 0 || len(sel) == 0 {
		return outRows[:0]
	}
	heapIdx, heapScore, heapNull = heapIdx[:k], heapScore[:k], heapNull[:k]
	fillEnd := min(k, len(sel))
	for n, r := range sel[:fillEnd] {
		idx := int32(r)
		isN := hasNulls && (colNulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
		var s int64
		if !isN {
			s = scores[r]
		}
		i := n
		for i > 0 {
			p := (i - 1) >> 1
			if topKWinnerBetterI64(idx, s, isN, heapIdx[p], heapScore[p], heapNull[p], desc, nullsFirst, tieBreak) {
				break
			}
			heapIdx[i], heapScore[i], heapNull[i] = heapIdx[p], heapScore[p], heapNull[p]
			i = p
		}
		heapIdx[i], heapScore[i], heapNull[i] = idx, s, isN
	}
	if fillEnd == k {
		rootI, rootS, rootN := heapIdx[0], heapScore[0], heapNull[0]
		for _, r := range sel[fillEnd:] {
			idx := int32(r)
			isN := hasNulls && (colNulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
			var s int64
			if !isN {
				s = scores[r]
			}
			if !topKWinnerBetterI64(idx, s, isN, rootI, rootS, rootN, desc, nullsFirst, tieBreak) {
				continue
			}
			i := 0
			for {
				l := (i << 1) + 1
				if l >= k {
					break
				}
				w := l
				if rc := l + 1; rc < k && !topKWinnerBetterI64(heapIdx[rc], heapScore[rc], heapNull[rc], heapIdx[l], heapScore[l], heapNull[l], desc, nullsFirst, tieBreak) {
					w = rc
				}
				if topKWinnerBetterI64(heapIdx[w], heapScore[w], heapNull[w], idx, s, isN, desc, nullsFirst, tieBreak) {
					break
				}
				heapIdx[i], heapScore[i], heapNull[i] = heapIdx[w], heapScore[w], heapNull[w]
				i = w
			}
			heapIdx[i], heapScore[i], heapNull[i] = idx, s, isN
			rootI, rootS, rootN = heapIdx[0], heapScore[0], heapNull[0]
		}
	}
	sortTopKI64Full(heapIdx[:fillEnd], heapScore[:fillEnd], heapNull[:fillEnd], desc, nullsFirst, tieBreak)
	return copyTopKIndices(heapIdx[:fillEnd], 0, outRows)
}

func topKSelectF64SelFull(
	sel []uint32, scores []float64, colNulls []uint64, hasNulls bool, k int,
	desc, nullsFirst bool, tieBreak func(int32, int32) int,
	heapIdx []int32, heapScore []float64, heapNull []bool, outRows []uint32,
) []uint32 {
	if k <= 0 || len(sel) == 0 {
		return outRows[:0]
	}
	heapIdx, heapScore, heapNull = heapIdx[:k], heapScore[:k], heapNull[:k]
	n := 0
	pos := 0
	for ; pos < len(sel) && n < k; pos++ {
		r := sel[pos]
		idx := int32(r)
		isN := hasNulls && (colNulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
		var s float64
		if !isN {
			s = scores[r]
			if math.IsNaN(s) {
				continue
			}
		}
		i := n
		n++
		for i > 0 {
			p := (i - 1) >> 1
			if topKWinnerBetterF64(idx, s, isN, heapIdx[p], heapScore[p], heapNull[p], desc, nullsFirst, tieBreak) {
				break
			}
			heapIdx[i], heapScore[i], heapNull[i] = heapIdx[p], heapScore[p], heapNull[p]
			i = p
		}
		heapIdx[i], heapScore[i], heapNull[i] = idx, s, isN
	}
	if n == k {
		rootI, rootS, rootN := heapIdx[0], heapScore[0], heapNull[0]
		for _, r := range sel[pos:] {
			idx := int32(r)
			isN := hasNulls && (colNulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
			var s float64
			if !isN {
				s = scores[r]
				if math.IsNaN(s) {
					continue
				}
			}
			if !topKWinnerBetterF64(idx, s, isN, rootI, rootS, rootN, desc, nullsFirst, tieBreak) {
				continue
			}
			i := 0
			for {
				l := (i << 1) + 1
				if l >= k {
					break
				}
				w := l
				if rc := l + 1; rc < k && !topKWinnerBetterF64(heapIdx[rc], heapScore[rc], heapNull[rc], heapIdx[l], heapScore[l], heapNull[l], desc, nullsFirst, tieBreak) {
					w = rc
				}
				if topKWinnerBetterF64(heapIdx[w], heapScore[w], heapNull[w], idx, s, isN, desc, nullsFirst, tieBreak) {
					break
				}
				heapIdx[i], heapScore[i], heapNull[i] = heapIdx[w], heapScore[w], heapNull[w]
				i = w
			}
			heapIdx[i], heapScore[i], heapNull[i] = idx, s, isN
			rootI, rootS, rootN = heapIdx[0], heapScore[0], heapNull[0]
		}
	}
	sortTopKF64Full(heapIdx[:n], heapScore[:n], heapNull[:n], desc, nullsFirst, tieBreak)
	return copyTopKIndices(heapIdx[:n], 0, outRows)
}

func (tp *durableTopKPlan) finishWinners(
	idxs []int32, cnt int, off int, cc *directColumnarCache, in *exprjit.EvalInput, anyInputNull bool,
) []uint32 {
	if cnt == 0 {
		return tp.rowBuf[:0]
	}
	if !tp.isScalarOrder {
		if !tp.curOrdHasNulls && len(tp.tieKeys) == 0 {
			if tp.isFloat {
				return finishTopKF64(idxs[:cnt], tp.outF64[:cnt], off, tp.desc, tp.rowBuf)
			}
			return finishTopKI64(idxs[:cnt], tp.outI64[:cnt], off, tp.desc, tp.rowBuf)
		}
		tp.winNull = growSlice(tp.winNull, cnt)
		winNull := tp.winNull[:cnt]
		colNulls, hasNulls := tp.curOrdNulls, tp.curOrdHasNulls
		if tp.isFloat {
			scores := tp.outF64[:cnt]
			vals := tp.curOrdF64
			for i, idx := range idxs[:cnt] {
				r := int(idx)
				isN := hasNulls && (colNulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
				winNull[i] = isN
				if !isN {
					scores[i] = vals[r]
				}
			}
			sortTopKF64Full(idxs[:cnt], scores, winNull, tp.desc, tp.nullsFirst, tp.tieBreakFn)
			return copyTopKIndices(idxs[:cnt], off, tp.rowBuf)
		}
		scores := tp.outI64[:cnt]
		vals := tp.curOrdI64
		for i, idx := range idxs[:cnt] {
			r := int(idx)
			isN := hasNulls && (colNulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
			winNull[i] = isN
			if !isN {
				scores[i] = vals[r]
			}
		}
		sortTopKI64Full(idxs[:cnt], scores, winNull, tp.desc, tp.nullsFirst, tp.tieBreakFn)
		return copyTopKIndices(idxs[:cnt], off, tp.rowBuf)
	}
	if !anyInputNull && !tp.ordHasNullOp && len(tp.tieKeys) == 0 {
		if tp.isFloat {
			return finishTopKF64(idxs[:cnt], tp.outF64[:cnt], off, tp.desc, tp.rowBuf)
		}
		return finishTopKI64(idxs[:cnt], tp.outI64[:cnt], off, tp.desc, tp.rowBuf)
	}
	tp.winNull = growSlice(tp.winNull, cnt)
	winNull := tp.winNull[:cnt]
	if tp.isFloat {
		scores := tp.outF64[:cnt]
		for i, idx := range idxs[:cnt] {
			raw, isN := evalTopKExprRow(tp.prog.Nodes, tp.prog.ValueNode, int(idx), in, &tp.evalVals, &tp.evalNulls)
			winNull[i] = isN
			if !isN {
				scores[i] = math.Float64frombits(uint64(raw))
			}
		}
		sortTopKF64Full(idxs[:cnt], scores, winNull, tp.desc, tp.nullsFirst, tp.tieBreakFn)
		return copyTopKIndices(idxs[:cnt], off, tp.rowBuf)
	}
	scores := tp.outI64[:cnt]
	for i, idx := range idxs[:cnt] {
		raw, isN := evalTopKExprRow(tp.prog.Nodes, tp.prog.ValueNode, int(idx), in, &tp.evalVals, &tp.evalNulls)
		winNull[i] = isN
		if !isN {
			scores[i] = raw
		}
	}
	sortTopKI64Full(idxs[:cnt], scores, winNull, tp.desc, tp.nullsFirst, tp.tieBreakFn)
	return copyTopKIndices(idxs[:cnt], off, tp.rowBuf)
}

func prepareTopKTieCols(tp *durableTopKPlan, cc *directColumnarCache) bool {
	for i := range tp.tieKeys {
		tk := &tp.tieKeys[i]
		col := cc.cols[tk.pos]
		if tk.typ == columnbatch.TypeBytes {
			switch {
			case isTemporalTypedKind(tk.kind):
				if !col.ensureTemporal(cc.colKind(tk.pos), cc.rows) {
					return false
				}
			case tk.kind == typedUUID || tk.isUUIDLo:
				if !col.ensureUUID(cc.rows) {
					return false
				}
			default:
				if !col.ensureStrViews(cc.rows) {
					return false
				}
			}
		}
		if tk.typ == columnbatch.TypeFloat64 && col.hasNaN {
			return false
		}
	}
	return true
}

func (sc *directColumnarScan) execTopKFiltered(args []any, lim, off int64) (outRows []uint32, empty, ok bool) {
	tp := sc.topK
	sel, okW := sc.evalWhere(args)
	if !okW {
		return nil, false, false
	}
	if len(sel) == 0 || off >= int64(len(sel)) {
		return nil, true, true
	}
	nKeep := int(min(lim+off, int64(len(sel))))
	tp.idxBuf = growSlice(tp.idxBuf, nKeep)
	tp.rowBuf = growSlice(tp.rowBuf, nKeep)
	useFull := tp.curOrdHasNulls || len(tp.tieKeys) > 0
	if useFull {
		tp.winNull = growSlice(tp.winNull, nKeep)
	}
	if tp.isFloat {
		tp.outF64 = growSlice(tp.outF64, nKeep)
		if useFull {
			outRows = topKSelectF64SelFull(sel, tp.curOrdF64, tp.curOrdNulls, tp.curOrdHasNulls, nKeep, tp.desc, tp.nullsFirst, tp.tieBreakFn, tp.idxBuf[:nKeep], tp.outF64[:nKeep], tp.winNull[:nKeep], tp.rowBuf[:nKeep])
		} else {
			outRows = topKSelectF64Sel(sel, tp.curOrdF64, nKeep, tp.desc, tp.idxBuf[:nKeep], tp.outF64[:nKeep], tp.rowBuf[:nKeep])
		}
	} else {
		tp.outI64 = growSlice(tp.outI64, nKeep)
		if useFull {
			outRows = topKSelectI64SelFull(sel, tp.curOrdI64, tp.curOrdNulls, tp.curOrdHasNulls, nKeep, tp.desc, tp.nullsFirst, tp.tieBreakFn, tp.idxBuf[:nKeep], tp.outI64[:nKeep], tp.winNull[:nKeep], tp.rowBuf[:nKeep])
		} else {
			outRows = topKSelectI64Sel(sel, tp.curOrdI64, nKeep, tp.desc, tp.idxBuf[:nKeep], tp.outI64[:nKeep], tp.rowBuf[:nKeep])
		}
	}
	if int(off) >= len(outRows) {
		return nil, true, true
	}
	return outRows[int(off):], false, true
}

func (sc *directColumnarScan) execTopKDynamic(args []any, lim, off int64) (outRows []uint32, empty, ok bool) {
	tp := sc.topK
	cc := &sc.cache
	nKeep := int(min(lim+off, int64(cc.rows)))
	tk, err := tp.ensureExec(nKeep)
	if err != nil {
		return nil, false, false
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	anyInputNull := false
	if tp.hasFilter || tp.isScalarOrder {
		if !prepareDurableEvalInputTyped(
			cc, tp.cols, tp.colKinds, tp.floatCols, tp.usesFloat, tp.maxPrec,
			tp.params, tp.decs, tp.temporalBinds, tp.uuidBinds, nil, tp.maxTruncUnit, 0,
			tp.strCols, tp.strTgts, tp.bounds,
			&sc.boundBuf, &sc.strTargetBuf, args, in,
		) || !bindDurableInSets(tp.probeSets, tp.bitsets, cc, args, in) ||
			!bindDurableArrayWhere(sc.table, tp.arrays, cc, args, in, &sc.arrayNeedsReplan) ||
			!bindDurableStrProbes(tp.strProbes, args, in) {
			return nil, false, false
		}
		applyDurableColRangesToProg(&tp.prog, &tp.colRanges, cc, tp.cols)
		for _, pos := range tp.cols {
			if pos >= 0 && cc.cols[pos].hasNulls {
				anyInputNull = true
				break
			}
		}
		if !anyInputNull {
			for i := range tp.arrays {
				if ab := &tp.arrays[i]; (ab.sidecar != nil && ab.sidecar.rowNulls != nil) || ab.hasNullSlot {
					anyInputNull = true
					break
				}
			}
		}
		if tp.isJSONBNumOrder && tp.ordExprCol >= 0 {
			in.F64Cols[tp.ordExprCol] = tp.curOrdF64[:cc.rows]
			in.ColNulls[tp.ordExprCol] = tp.curOrdNulls
			anyInputNull = true
		} else if tp.isJSONBStrOrder && tp.ordExprCol >= 0 {
			in.Cols[tp.ordExprCol] = tp.curOrdI64[:cc.rows]
			in.ColNulls[tp.ordExprCol] = tp.curOrdNulls
			anyInputNull = true
		}
	} else {
		in.RowCount = cc.rows
		if tp.isFloat {
			in.F64Cols[0] = tp.curOrdF64[:cc.rows]
		} else {
			in.Cols[0] = tp.curOrdI64[:cc.rows]
		}
		if tp.curOrdHasNulls {
			in.ColNulls[0] = tp.curOrdNulls
			anyInputNull = true
		}
	}
	tp.idxBuf = growSlice(tp.idxBuf, nKeep)
	var cnt int
	if tp.isFloat {
		tp.outF64 = growSlice(tp.outF64, nKeep)
		cnt, _, err = tk.EvalTopKF64(&tp.prog, in, tp.idxBuf[:nKeep], tp.outF64[:nKeep])
	} else {
		tp.outI64 = growSlice(tp.outI64, nKeep)
		cnt, _, err = tk.EvalTopKI64(&tp.prog, in, tp.idxBuf[:nKeep], tp.outI64[:nKeep])
	}
	if err != nil {
		return nil, false, false
	}
	tp.rowBuf = tp.finishWinners(tp.idxBuf, cnt, int(off), cc, in, anyInputNull)
	if len(tp.rowBuf) == 0 {
		return nil, true, true
	}
	return tp.rowBuf, false, true
}

func (sc *directColumnarScan) execTopK(
	ctx context.Context, dst []byte, colOIDs []int32, formats []int16, args []any,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	tp := sc.topK
	if len(colOIDs) != len(sc.cache.projPos) {
		return dst, 0, false, nil
	}
	lim, ok := resolveDurableIntArg(tp.s, sc.limit, args)
	if !ok || lim < 0 || lim > durableTopKMaxKeep {
		return dst, 0, false, nil
	}
	off := int64(0)
	if sc.offset != nil {
		if off, ok = resolveDurableIntArg(tp.s, sc.offset, args); !ok || off < 0 || off > durableTopKMaxKeep {
			return dst, 0, false, nil
		}
	}
	if lim+off > durableTopKMaxKeep {
		return dst, 0, false, nil
	}
	if lim == 0 {
		return dst, 0, true, nil
	}
	cc := &sc.cache
	if !cc.ensureCols(sc.table, false) {
		return dst, 0, false, nil
	}
	if cc.rows == 0 || off >= int64(cc.rows) {
		return dst, 0, true, nil
	}
	if !prepareTopKTieCols(tp, cc) || !bindDurableTopKOrderCol(tp, cc) {
		return dst, 0, false, nil
	}
	tp.tieCC = cc
	defer func() {
		tp.tieCC = nil
		tp.curOrdI64, tp.curOrdF64, tp.curOrdNulls, tp.curOrdHasNulls = nil, nil, nil, false
		tp.curOrdViews, tp.curOrdArena = nil, nil
	}()
	var outRows []uint32
	var empty bool
	if sc.whereProg.active() {
		outRows, empty, ok = sc.execTopKFiltered(args, lim, off)
	} else {
		outRows, empty, ok = sc.execTopKDynamic(args, lim, off)
	}
	if !ok {
		return dst, 0, false, nil
	}
	if empty {
		return dst, 0, true, nil
	}
	if len(sc.projs) > 0 && !sc.evalProjections(args, colOIDs, cc.rows) {
		return dst, 0, false, nil
	}
	baseLen := len(dst)
	if out, n, handled, werr := cc.streamWireBinary(ctx, dst, baseLen, len(outRows), outRows, colOIDs, formats, flush); handled || werr != nil {
		return out, n, handled, werr
	}
	out := dst[:baseLen]
	flushedAny := false
	for k, r := range outRows {
		rowStart := len(out)
		var okR bool
		if out, okR = cc.appendRow(out, int(r), colOIDs, formats); !okR {
			return rollbackPGDirect(out, baseLen, rowStart, k, flushedAny)
		}
		var stop bool
		var fErr error
		if out, _, _, stop, fErr = maybeFlushPGDirect(out, baseLen, k+1, anyFallible, &flushedAny, flush); stop {
			if fErr != nil {
				return out[:0], int64(k + 1), true, fErr
			}
			return out, 0, false, nil
		}
	}
	return out, int64(len(outRows)), true, nil
}
