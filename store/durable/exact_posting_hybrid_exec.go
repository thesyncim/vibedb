package durable

import "math/bits"

func chunkAndCount(a *ExactPostingSet, ca postingChunk, b *ExactPostingSet, cb postingChunk) uint64 {
	switch ca.kind {
	case postingKindArray:
		aa := a.chunkArray(ca)
		switch cb.kind {
		case postingKindArray:
			return arrayAndArrayCount(aa, b.chunkArray(cb))
		case postingKindBitset:
			return arrayAndBitsetCount(aa, b.chunkBitset(cb))
		case postingKindRun:
			return arrayAndRunCount(aa, b.chunkRuns(cb))
		}
	case postingKindBitset:
		ab := a.chunkBitset(ca)
		switch cb.kind {
		case postingKindArray:
			return arrayAndBitsetCount(b.chunkArray(cb), ab)
		case postingKindBitset:
			return bitsetAndBitsetCount(ab, b.chunkBitset(cb))
		case postingKindRun:
			return bitsetAndRunCount(ab, b.chunkRuns(cb))
		}
	case postingKindRun:
		ar := a.chunkRuns(ca)
		switch cb.kind {
		case postingKindArray:
			return arrayAndRunCount(b.chunkArray(cb), ar)
		case postingKindBitset:
			return bitsetAndRunCount(b.chunkBitset(cb), ar)
		case postingKindRun:
			return runAndRunCount(ar, b.chunkRuns(cb))
		}
	}
	return 0
}

func (sc *ExactPostingScratch) intersectMulti(dst *ExactPostingSet, sets []*ExactPostingSet, countOnly bool) uint64 {
	order := sc.order
	first := sets[order[0]]
	var total uint64
	lastIdx := len(order) - 1

	for fi, key := range first.keys {
		// Verify chunk key exists in every remaining set before touching any rows.
		allPresent := true
		for oi := 1; oi < len(order); oi++ {
			if _, ok := sets[order[oi]].findChunk(key); !ok {
				allPresent = false
				break
			}
		}
		if !allPresent {
			continue
		}

		// Initialize running chunk state from the smallest set's chunk.
		fc := first.chunks[fi]
		curKind := fc.kind
		var curCard uint32
		switch curKind {
		case postingKindArray:
			src := first.chunkArray(fc)
			sc.curArr = append(sc.curArr[:0], src...)
			curCard = fc.card
		case postingKindRun:
			src := first.chunkRuns(fc)
			sc.curRuns = append(sc.curRuns[:0], src...)
			curCard = fc.card
		case postingKindBitset:
			sc.curBits = *first.chunkBitset(fc)
			curCard = fc.card
		}

		// Fold sets[order[1..last-1]] in place using reusable scratch buffers.
		for oi := 1; oi < lastIdx && curCard > 0; oi++ {
			oset := sets[order[oi]]
			op, _ := oset.findChunk(key)
			oc := oset.chunks[op]
			curKind, curCard = sc.foldChunkAnd(curKind, curCard, oset, oc)
		}
		if curCard == 0 {
			continue
		}

		// Final operand: count directly if countOnly, otherwise emit straight to dst.
		lset := sets[order[lastIdx]]
		lp, _ := lset.findChunk(key)
		lc := lset.chunks[lp]
		if countOnly {
			total += sc.curChunkAndCount(curKind, lset, lc)
		} else {
			curKind, curCard = sc.foldChunkAnd(curKind, curCard, lset, lc)
			if curCard == 0 {
				continue
			}
			switch curKind {
			case postingKindArray:
				dst.pushArray(key, sc.curArr)
			case postingKindRun:
				dst.pushRuns(key, sc.curRuns, curCard)
			case postingKindBitset:
				dst.pushBitset(key, &sc.curBits, curCard)
			}
			total += uint64(curCard)
		}
	}
	return total
}

func (sc *ExactPostingScratch) curChunkAndCount(curKind postingKind, b *ExactPostingSet, cb postingChunk) uint64 {
	switch curKind {
	case postingKindArray:
		switch cb.kind {
		case postingKindArray:
			return arrayAndArrayCount(sc.curArr, b.chunkArray(cb))
		case postingKindBitset:
			return arrayAndBitsetCount(sc.curArr, b.chunkBitset(cb))
		case postingKindRun:
			return arrayAndRunCount(sc.curArr, b.chunkRuns(cb))
		}
	case postingKindBitset:
		switch cb.kind {
		case postingKindArray:
			return arrayAndBitsetCount(b.chunkArray(cb), &sc.curBits)
		case postingKindBitset:
			return bitsetAndBitsetCount(&sc.curBits, b.chunkBitset(cb))
		case postingKindRun:
			return bitsetAndRunCount(&sc.curBits, b.chunkRuns(cb))
		}
	case postingKindRun:
		switch cb.kind {
		case postingKindArray:
			return arrayAndRunCount(b.chunkArray(cb), sc.curRuns)
		case postingKindBitset:
			return bitsetAndRunCount(b.chunkBitset(cb), sc.curRuns)
		case postingKindRun:
			return runAndRunCount(sc.curRuns, b.chunkRuns(cb))
		}
	}
	return 0
}

func (sc *ExactPostingScratch) foldChunkAnd(curKind postingKind, curCard uint32, b *ExactPostingSet, cb postingChunk) (postingKind, uint32) {
	switch curKind {
	case postingKindArray:
		switch cb.kind {
		case postingKindArray:
			sc.nxtArr = arrayAndArrayAppend(sc.nxtArr[:0], sc.curArr, b.chunkArray(cb))
		case postingKindBitset:
			sc.nxtArr = arrayAndBitsetAppend(sc.nxtArr[:0], sc.curArr, b.chunkBitset(cb))
		case postingKindRun:
			sc.nxtArr = arrayAndRunAppend(sc.nxtArr[:0], sc.curArr, b.chunkRuns(cb))
		}
		sc.curArr, sc.nxtArr = sc.nxtArr, sc.curArr
		return postingKindArray, uint32(len(sc.curArr))

	case postingKindBitset:
		switch cb.kind {
		case postingKindArray:
			sc.curArr = arrayAndBitsetAppend(sc.curArr[:0], b.chunkArray(cb), &sc.curBits)
			return postingKindArray, uint32(len(sc.curArr))
		case postingKindBitset:
			card := bitsetAndBitsetInto(&sc.nxtBits, &sc.curBits, b.chunkBitset(cb))
			sc.curBits, sc.nxtBits = sc.nxtBits, sc.curBits
			return postingKindBitset, card
		case postingKindRun:
			card := bitsetAndRunInto(&sc.nxtBits, &sc.curBits, b.chunkRuns(cb))
			sc.curBits, sc.nxtBits = sc.nxtBits, sc.curBits
			return postingKindBitset, card
		}

	case postingKindRun:
		switch cb.kind {
		case postingKindArray:
			sc.curArr = arrayAndRunAppend(sc.curArr[:0], b.chunkArray(cb), sc.curRuns)
			return postingKindArray, uint32(len(sc.curArr))
		case postingKindBitset:
			card := bitsetAndRunInto(&sc.curBits, b.chunkBitset(cb), sc.curRuns)
			return postingKindBitset, card
		case postingKindRun:
			var card uint32
			sc.nxtRuns, card = runAndRunAppend(sc.nxtRuns[:0], sc.curRuns, b.chunkRuns(cb))
			sc.curRuns, sc.nxtRuns = sc.nxtRuns, sc.curRuns
			return postingKindRun, card
		}
	}
	return curKind, 0
}

// --- Low-level container kernels (all 6 container pairs) ---

func binarySearchUint16(a []uint16, target uint16) (int, bool) {
	lo, hi := 0, len(a)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		v := a[mid]
		if v < target {
			lo = mid + 1
		} else if v > target {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

func runContains(runs []postingRun, target uint16) bool {
	lo, hi := 0, len(runs)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		r := runs[mid]
		if target < r.start {
			hi = mid
		} else if target > r.end {
			lo = mid + 1
		} else {
			return true
		}
	}
	return false
}

func findRunContaining(runs []postingRun, target uint16) (int, bool) {
	lo, hi := 0, len(runs)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		r := runs[mid]
		if target < r.start {
			hi = mid
		} else if target > r.end {
			lo = mid + 1
		} else {
			return mid, true
		}
	}
	return -1, false
}

// --- Pair 1: Array x Array ---

func arrayAndArrayCount(a, b []uint16) uint64 {
	if len(a) > len(b) {
		a, b = b, a
	}
	if len(a)*8 < len(b) {
		var count uint64
		j := 0
		for _, v := range a {
			rel, ok := binarySearchUint16(b[j:], v)
			j += rel
			if ok {
				count++
				j++
			}
			if j >= len(b) {
				break
			}
		}
		return count
	}
	var count uint64
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		av, bv := a[i], b[j]
		if av < bv {
			i++
		} else if av > bv {
			j++
		} else {
			count++
			i++
			j++
		}
	}
	return count
}

func arrayAndArrayAppend(dst, a, b []uint16) []uint16 {
	if len(a) > len(b) {
		a, b = b, a
	}
	if len(a)*8 < len(b) {
		j := 0
		for _, v := range a {
			rel, ok := binarySearchUint16(b[j:], v)
			j += rel
			if ok {
				dst = append(dst, v)
				j++
			}
			if j >= len(b) {
				break
			}
		}
		return dst
	}
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		av, bv := a[i], b[j]
		if av < bv {
			i++
		} else if av > bv {
			j++
		} else {
			dst = append(dst, av)
			i++
			j++
		}
	}
	return dst
}

func arrayOrArrayAppend(dst, a, b []uint16) []uint16 {
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		av, bv := a[i], b[j]
		if av < bv {
			dst = append(dst, av)
			i++
		} else if av > bv {
			dst = append(dst, bv)
			j++
		} else {
			dst = append(dst, av)
			i++
			j++
		}
	}
	dst = append(dst, a[i:]...)
	return append(dst, b[j:]...)
}

func arrayAndNotArrayAppend(dst, a, b []uint16) []uint16 {
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		av, bv := a[i], b[j]
		if av < bv {
			dst = append(dst, av)
			i++
		} else if av > bv {
			j++
		} else {
			i++
			j++
		}
	}
	return append(dst, a[i:]...)
}

// --- Pair 2: Array x Bitset ---

func arrayAndBitsetCount(arr []uint16, bs *[postingBitsetWords]uint64) uint64 {
	var count uint64
	for _, v := range arr {
		count += (bs[v>>6] >> uint(v&63)) & 1
	}
	return count
}

func arrayAndBitsetAppend(dst, arr []uint16, bs *[postingBitsetWords]uint64) []uint16 {
	for _, v := range arr {
		if (bs[v>>6] & (uint64(1) << uint(v&63))) != 0 {
			dst = append(dst, v)
		}
	}
	return dst
}

func arrayAndNotBitsetAppend(dst, arr []uint16, bs *[postingBitsetWords]uint64) []uint16 {
	for _, v := range arr {
		if (bs[v>>6] & (uint64(1) << uint(v&63))) == 0 {
			dst = append(dst, v)
		}
	}
	return dst
}

func bitsetOrArray(bs *[postingBitsetWords]uint64, card uint32, arr []uint16) uint32 {
	for _, v := range arr {
		w := v >> 6
		m := uint64(1) << uint(v&63)
		if bs[w]&m == 0 {
			bs[w] |= m
			card++
		}
	}
	return card
}

func bitsetAndNotArray(bs *[postingBitsetWords]uint64, card uint32, arr []uint16) uint32 {
	for _, v := range arr {
		w := v >> 6
		m := uint64(1) << uint(v&63)
		if bs[w]&m != 0 {
			bs[w] &^= m
			card--
		}
	}
	return card
}

// --- Pair 3: Array x Run ---

func arrayAndRunCount(arr []uint16, runs []postingRun) uint64 {
	var count uint64
	j := 0
	for _, v := range arr {
		for j < len(runs) && runs[j].end < v {
			j++
		}
		if j >= len(runs) {
			break
		}
		if v >= runs[j].start {
			count++
		}
	}
	return count
}

func arrayAndRunAppend(dst, arr []uint16, runs []postingRun) []uint16 {
	j := 0
	for _, v := range arr {
		for j < len(runs) && runs[j].end < v {
			j++
		}
		if j >= len(runs) {
			break
		}
		if v >= runs[j].start {
			dst = append(dst, v)
		}
	}
	return dst
}

func arrayAndNotRunAppend(dst, arr []uint16, runs []postingRun) []uint16 {
	j := 0
	for _, v := range arr {
		for j < len(runs) && runs[j].end < v {
			j++
		}
		if j >= len(runs) || v < runs[j].start {
			dst = append(dst, v)
		}
	}
	return dst
}

// --- Pair 4: Bitset x Bitset (SWAR word-by-word) ---

func bitsetAndBitsetCount(a, b *[postingBitsetWords]uint64) uint64 {
	var count uint64
	for w := range postingBitsetWords {
		count += uint64(bits.OnesCount64(a[w] & b[w]))
	}
	return count
}

func bitsetAndBitsetInto(dst, a, b *[postingBitsetWords]uint64) uint32 {
	var card uint32
	for w := range postingBitsetWords {
		v := a[w] & b[w]
		dst[w] = v
		card += uint32(bits.OnesCount64(v))
	}
	return card
}

func bitsetOrBitsetInto(dst, a, b *[postingBitsetWords]uint64) uint32 {
	var card uint32
	for w := range postingBitsetWords {
		v := a[w] | b[w]
		dst[w] = v
		card += uint32(bits.OnesCount64(v))
	}
	return card
}

func bitsetAndNotBitsetInto(dst, a, b *[postingBitsetWords]uint64) uint32 {
	var card uint32
	for w := range postingBitsetWords {
		v := a[w] &^ b[w]
		dst[w] = v
		card += uint32(bits.OnesCount64(v))
	}
	return card
}

// --- Pair 5: Bitset x Run (word-aligned masks) ---

func bitsetAndRunCount(bs *[postingBitsetWords]uint64, runs []postingRun) uint64 {
	var count uint64
	for _, r := range runs {
		w0 := int(r.start >> 6)
		w1 := int(r.end >> 6)
		b0 := uint(r.start & 63)
		b1 := uint(r.end & 63)
		if w0 == w1 {
			count += uint64(bits.OnesCount64(bs[w0] & rangeWordMask(b0, b1)))
			continue
		}
		count += uint64(bits.OnesCount64(bs[w0] & rangeWordMask(b0, 63)))
		for w := w0 + 1; w < w1; w++ {
			count += uint64(bits.OnesCount64(bs[w]))
		}
		count += uint64(bits.OnesCount64(bs[w1] & rangeWordMask(0, b1)))
	}
	return count
}

func bitsetAndRunInto(dst, bs *[postingBitsetWords]uint64, runs []postingRun) uint32 {
	clear(dst[:])
	var card uint32
	for _, r := range runs {
		w0 := int(r.start >> 6)
		w1 := int(r.end >> 6)
		b0 := uint(r.start & 63)
		b1 := uint(r.end & 63)
		if w0 == w1 {
			v := bs[w0] & rangeWordMask(b0, b1)
			dst[w0] |= v
			continue
		}
		dst[w0] |= bs[w0] & rangeWordMask(b0, 63)
		for w := w0 + 1; w < w1; w++ {
			dst[w] = bs[w]
		}
		dst[w1] |= bs[w1] & rangeWordMask(0, b1)
	}
	for w := range postingBitsetWords {
		card += uint32(bits.OnesCount64(dst[w]))
	}
	return card
}

func bitsetAndNotRunInto(dst *[postingBitsetWords]uint64, runs []postingRun, b *[postingBitsetWords]uint64) uint32 {
	clear(dst[:])
	var card uint32
	for _, r := range runs {
		w0 := int(r.start >> 6)
		w1 := int(r.end >> 6)
		b0 := uint(r.start & 63)
		b1 := uint(r.end & 63)
		if w0 == w1 {
			dst[w0] |= rangeWordMask(b0, b1) &^ b[w0]
			continue
		}
		dst[w0] |= rangeWordMask(b0, 63) &^ b[w0]
		for w := w0 + 1; w < w1; w++ {
			dst[w] = ^b[w]
		}
		dst[w1] |= rangeWordMask(0, b1) &^ b[w1]
	}
	for w := range postingBitsetWords {
		card += uint32(bits.OnesCount64(dst[w]))
	}
	return card
}

// --- Pair 6: Run x Run ---

func runAndRunCount(a, b []postingRun) uint64 {
	var count uint64
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		ra, rb := a[i], b[j]
		s := max(ra.start, rb.start)
		e := min(ra.end, rb.end)
		if s <= e {
			count += uint64(uint32(e) - uint32(s) + 1)
		}
		if ra.end < rb.end {
			i++
		} else {
			j++
		}
	}
	return count
}

func runAndRunAppend(dst, a, b []postingRun) ([]postingRun, uint32) {
	var card uint32
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		ra, rb := a[i], b[j]
		s := max(ra.start, rb.start)
		e := min(ra.end, rb.end)
		if s <= e {
			dst = append(dst, postingRun{start: s, end: e})
			card += uint32(e) - uint32(s) + 1
		}
		if ra.end < rb.end {
			i++
		} else {
			j++
		}
	}
	return dst, card
}

func appendCoalescedRun(dst []postingRun, startLen int, r postingRun) []postingRun {
	if len(dst) > startLen && uint32(dst[len(dst)-1].end)+1 >= uint32(r.start) {
		if r.end > dst[len(dst)-1].end {
			dst[len(dst)-1].end = r.end
		}
		return dst
	}
	return append(dst, r)
}

func runOrRunAppend(dst, a, b []postingRun) ([]postingRun, uint32) {
	startLen := len(dst)
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if a[i].start <= b[j].start {
			dst = appendCoalescedRun(dst, startLen, a[i])
			i++
		} else {
			dst = appendCoalescedRun(dst, startLen, b[j])
			j++
		}
	}
	for ; i < len(a); i++ {
		dst = appendCoalescedRun(dst, startLen, a[i])
	}
	for ; j < len(b); j++ {
		dst = appendCoalescedRun(dst, startLen, b[j])
	}
	return dst, runsCardinality(dst[startLen:])
}

func runAndNotRunAppend(dst, a, b []postingRun) ([]postingRun, uint32) {
	var card uint32
	j := 0
	for _, ra := range a {
		cur := uint32(ra.start)
		raEnd := uint32(ra.end)
		for j < len(b) && uint32(b[j].end) < cur {
			j++
		}
		for j < len(b) && uint32(b[j].start) <= raEnd {
			bs, be := uint32(b[j].start), uint32(b[j].end)
			if bs > cur {
				dst = append(dst, postingRun{start: uint16(cur), end: uint16(bs - 1)})
				card += bs - cur
			}
			if be >= raEnd {
				cur = raEnd + 1
				break
			}
			cur = be + 1
			j++
		}
		if cur <= raEnd {
			dst = append(dst, postingRun{start: uint16(cur), end: uint16(raEnd)})
			card += raEnd - cur + 1
		}
	}
	return dst, card
}
