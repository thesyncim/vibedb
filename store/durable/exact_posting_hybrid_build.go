package durable

import (
	"math"
	"math/bits"
)

// Add inserts docID into s and automatically morphs the affected chunk if it
// crosses the array-to-bitset threshold.
func (s *ExactPostingSet) Add(docID uint32) {
	key := uint16(docID >> postingChunkShift)
	low := uint16(docID)
	pos, ok := s.findChunk(key)
	if !ok {
		off := uint32(len(s.arrPool))
		s.arrPool = append(s.arrPool, low)
		s.insertChunkSlot(pos, key, postingChunk{
			kind: postingKindArray,
			card: 1,
			off:  off,
			n:    1,
		})
		s.totalCard++
		return
	}
	c := &s.chunks[pos]
	switch c.kind {
	case postingKindArray:
		arr := s.arrPool[c.off : c.off+c.n]
		ins, exists := binarySearchUint16(arr, low)
		if exists {
			return
		}
		if c.n == postingMaxArrayCard {
			var bs [postingBitsetWords]uint64
			for _, v := range arr {
				bs[v>>6] |= uint64(1) << uint(v&63)
			}
			bs[low>>6] |= uint64(1) << uint(low&63)
			idx := uint32(len(s.bitsets))
			s.bitsets = append(s.bitsets, bs)
			c.kind = postingKindBitset
			c.off = idx
			c.n = 0
			c.card++
			s.totalCard++
			return
		}
		newOff := uint32(len(s.arrPool))
		s.arrPool = append(s.arrPool, arr[:ins]...)
		s.arrPool = append(s.arrPool, low)
		s.arrPool = append(s.arrPool, arr[ins:]...)
		c.off = newOff
		c.n++
		c.card++
		s.totalCard++

	case postingKindRun:
		runs := s.runPool[c.off : c.off+c.n]
		if runContains(runs, low) {
			return
		}
		var tmp []postingRun
		tmp = append(tmp, runs...)
		var added uint32
		tmp, added = insertRunSingle(tmp, low)
		newOff := uint32(len(s.runPool))
		s.runPool = append(s.runPool, tmp...)
		c.off = newOff
		c.n = uint32(len(tmp))
		c.card += added
		s.totalCard += uint64(added)

	case postingKindBitset:
		w := low >> 6
		mask := uint64(1) << uint(low&63)
		if s.bitsets[c.off][w]&mask != 0 {
			return
		}
		s.bitsets[c.off][w] |= mask
		c.card++
		s.totalCard++
	}
}

// AddRange inserts every docID in the inclusive range [lo, hi].
func (s *ExactPostingSet) AddRange(lo, hi uint32) {
	if lo > hi {
		return
	}
	loKey := uint32(lo >> postingChunkShift)
	hiKey := uint32(hi >> postingChunkShift)
	for k := loKey; k <= hiKey; k++ {
		var rStart, rEnd uint16
		if k == loKey {
			rStart = uint16(lo)
		}
		if k == hiKey {
			rEnd = uint16(hi)
		} else {
			rEnd = math.MaxUint16
		}
		s.addChunkRange(uint16(k), rStart, rEnd)
	}
}

func (s *ExactPostingSet) addChunkRange(key, rStart, rEnd uint16) {
	pos, ok := s.findChunk(key)
	rangeLen := uint32(rEnd) - uint32(rStart) + 1
	if !ok {
		off := uint32(len(s.runPool))
		s.runPool = append(s.runPool, postingRun{start: rStart, end: rEnd})
		s.insertChunkSlot(pos, key, postingChunk{
			kind: postingKindRun,
			card: rangeLen,
			off:  off,
			n:    1,
		})
		s.totalCard += uint64(rangeLen)
		return
	}
	c := &s.chunks[pos]
	switch c.kind {
	case postingKindRun:
		runs := s.runPool[c.off : c.off+c.n]
		var merged []postingRun
		merged = mergeRunRangeInto(merged, runs, rStart, rEnd)
		newCard := runsCardinality(merged)
		delta := int64(newCard) - int64(c.card)
		newOff := uint32(len(s.runPool))
		s.runPool = append(s.runPool, merged...)
		c.off = newOff
		c.n = uint32(len(merged))
		c.card = newCard
		s.totalCard = uint64(int64(s.totalCard) + delta)

	case postingKindBitset:
		bs := &s.bitsets[c.off]
		added := bitsetSetRange(bs, rStart, rEnd)
		c.card += added
		s.totalCard += uint64(added)

	case postingKindArray:
		var bs [postingBitsetWords]uint64
		for _, v := range s.arrPool[c.off : c.off+c.n] {
			bs[v>>6] |= uint64(1) << uint(v&63)
		}
		added := bitsetSetRange(&bs, rStart, rEnd)
		newCard := c.card + added
		idx := uint32(len(s.bitsets))
		s.bitsets = append(s.bitsets, bs)
		c.kind = postingKindBitset
		c.off = idx
		c.n = 0
		c.card = newCard
		s.totalCard += uint64(added)
	}
}

// AddSorted appends a sorted sequence of docIDs (duplicates ignored) and
// automatically morphs each chunk to its smallest container representation.
func (s *ExactPostingSet) AddSorted(ids []uint32) {
	if len(ids) == 0 {
		return
	}
	i := 0
	for i < len(ids) {
		key := uint16(ids[i] >> postingChunkShift)
		j := i + 1
		for j < len(ids) && uint16(ids[j]>>postingChunkShift) == key {
			j++
		}
		// Fast append path when keys arrive in strictly increasing order.
		if len(s.keys) == 0 || key > s.keys[len(s.keys)-1] {
			startArr := len(s.arrPool)
			var prev uint16
			hasPrev := false
			for k := i; k < j; k++ {
				low := uint16(ids[k])
				if hasPrev && low == prev {
					continue
				}
				s.arrPool = append(s.arrPool, low)
				prev = low
				hasPrev = true
			}
			vals := s.arrPool[startArr:]
			card := uint32(len(vals))
			if card > 0 {
				runs := countArrayRuns(vals)
				switch {
				case runs*2 < card && runs < postingMaxRunCount:
					startRun := len(s.runPool)
					s.runPool = appendRunsFromArray(s.runPool, vals)
					s.arrPool = s.arrPool[:startArr]
					s.keys = append(s.keys, key)
					s.chunks = append(s.chunks, postingChunk{
						kind: postingKindRun,
						card: card,
						off:  uint32(startRun),
						n:    runs,
					})
				case card > postingMaxArrayCard:
					var bs [postingBitsetWords]uint64
					for _, v := range vals {
						bs[v>>6] |= uint64(1) << uint(v&63)
					}
					s.arrPool = s.arrPool[:startArr]
					idx := uint32(len(s.bitsets))
					s.bitsets = append(s.bitsets, bs)
					s.keys = append(s.keys, key)
					s.chunks = append(s.chunks, postingChunk{
						kind: postingKindBitset,
						card: card,
						off:  idx,
					})
				default:
					s.keys = append(s.keys, key)
					s.chunks = append(s.chunks, postingChunk{
						kind: postingKindArray,
						card: card,
						off:  uint32(startArr),
						n:    card,
					})
				}
				s.totalCard += uint64(card)
			}
		} else {
			for k := i; k < j; k++ {
				s.Add(ids[k])
			}
		}
		i = j
	}
}

// Remove deletes docID from s if present, removing empty chunks cleanly.
func (s *ExactPostingSet) Remove(docID uint32) {
	key := uint16(docID >> postingChunkShift)
	pos, ok := s.findChunk(key)
	if !ok {
		return
	}
	low := uint16(docID)
	c := &s.chunks[pos]
	switch c.kind {
	case postingKindArray:
		arr := s.arrPool[c.off : c.off+c.n]
		idx, exists := binarySearchUint16(arr, low)
		if !exists {
			return
		}
		s.totalCard--
		if c.n == 1 {
			s.removeChunkSlot(pos)
			return
		}
		copy(arr[idx:], arr[idx+1:])
		c.n--
		c.card--

	case postingKindRun:
		runs := s.runPool[c.off : c.off+c.n]
		rIdx, exists := findRunContaining(runs, low)
		if !exists {
			return
		}
		s.totalCard--
		c.card--
		r := runs[rIdx]
		if r.start == r.end {
			if len(runs) == 1 {
				s.removeChunkSlot(pos)
				return
			}
			copy(runs[rIdx:], runs[rIdx+1:])
			c.n--
			return
		}
		if low == r.start {
			runs[rIdx].start = low + 1
			return
		}
		if low == r.end {
			runs[rIdx].end = low - 1
			return
		}
		newOff := uint32(len(s.runPool))
		s.runPool = append(s.runPool, runs[:rIdx]...)
		s.runPool = append(s.runPool, postingRun{start: r.start, end: low - 1})
		s.runPool = append(s.runPool, postingRun{start: low + 1, end: r.end})
		s.runPool = append(s.runPool, runs[rIdx+1:]...)
		c.off = newOff
		c.n++

	case postingKindBitset:
		w := low >> 6
		mask := uint64(1) << uint(low&63)
		if s.bitsets[c.off][w]&mask == 0 {
			return
		}
		s.bitsets[c.off][w] &^= mask
		c.card--
		s.totalCard--
		if c.card == 0 {
			s.removeChunkSlot(pos)
		}
	}
}

// Optimize morphs every chunk in s to its strictly smallest container
// representation (Run when 2*runs < card && runs < 2048, else Array when
// card <= 4096, else Bitset) and compacts arena storage.
func (s *ExactPostingSet) Optimize() {
	if s == nil || len(s.chunks) == 0 {
		return
	}
	var out ExactPostingSet
	out.keys = make([]uint16, 0, len(s.keys))
	out.chunks = make([]postingChunk, 0, len(s.chunks))
	for i, c := range s.chunks {
		if c.card == 0 {
			continue
		}
		key := s.keys[i]
		switch c.kind {
		case postingKindArray:
			arr := s.chunkArray(c)
			runs := countArrayRuns(arr)
			if runs*2 < c.card && runs < postingMaxRunCount {
				off := uint32(len(out.runPool))
				out.runPool = appendRunsFromArray(out.runPool, arr)
				out.keys = append(out.keys, key)
				out.chunks = append(out.chunks, postingChunk{
					kind: postingKindRun,
					card: c.card,
					off:  off,
					n:    runs,
				})
				out.totalCard += uint64(c.card)
			} else {
				out.pushArray(key, arr)
			}

		case postingKindRun:
			runs := s.chunkRuns(c)
			rc := uint32(len(runs))
			if rc*2 < c.card && rc < postingMaxRunCount {
				out.pushRuns(key, runs, c.card)
			} else if c.card <= postingMaxArrayCard {
				off := uint32(len(out.arrPool))
				out.arrPool = appendArrayFromRuns(out.arrPool, runs)
				out.keys = append(out.keys, key)
				out.chunks = append(out.chunks, postingChunk{
					kind: postingKindArray,
					card: c.card,
					off:  off,
					n:    c.card,
				})
				out.totalCard += uint64(c.card)
			} else {
				var bs [postingBitsetWords]uint64
				bitsetFromRuns(&bs, runs)
				out.pushBitset(key, &bs, c.card)
			}

		case postingKindBitset:
			bs := &s.bitsets[c.off]
			runs := countBitsetRuns(bs)
			if runs*2 < c.card && runs < postingMaxRunCount {
				off := uint32(len(out.runPool))
				out.runPool = appendRunsFromBitset(out.runPool, bs)
				out.keys = append(out.keys, key)
				out.chunks = append(out.chunks, postingChunk{
					kind: postingKindRun,
					card: c.card,
					off:  off,
					n:    runs,
				})
				out.totalCard += uint64(c.card)
			} else if c.card <= postingMaxArrayCard {
				off := uint32(len(out.arrPool))
				out.arrPool = appendArrayFromBitset(out.arrPool, bs)
				out.keys = append(out.keys, key)
				out.chunks = append(out.chunks, postingChunk{
					kind: postingKindArray,
					card: c.card,
					off:  off,
					n:    c.card,
				})
				out.totalCard += uint64(c.card)
			} else {
				out.pushBitset(key, bs, c.card)
			}
		}
	}
	*s = out
}

func rangeWordMask(loBit, hiBit uint) uint64 {
	loMask := ^uint64(0) << loBit
	hiMask := ^uint64(0) >> (63 - hiBit)
	return loMask & hiMask
}

func countArrayRuns(arr []uint16) uint32 {
	if len(arr) == 0 {
		return 0
	}
	var runs uint32 = 1
	prev := uint32(arr[0])
	for i := 1; i < len(arr); i++ {
		v := uint32(arr[i])
		if v != prev+1 {
			runs++
		}
		prev = v
	}
	return runs
}

func appendRunsFromArray(dst []postingRun, arr []uint16) []postingRun {
	if len(arr) == 0 {
		return dst
	}
	start := arr[0]
	prev := arr[0]
	for i := 1; i < len(arr); i++ {
		v := arr[i]
		if uint32(v) != uint32(prev)+1 {
			dst = append(dst, postingRun{start: start, end: prev})
			start = v
		}
		prev = v
	}
	return append(dst, postingRun{start: start, end: prev})
}

func appendArrayFromRuns(dst []uint16, runs []postingRun) []uint16 {
	for _, r := range runs {
		for v := uint32(r.start); v <= uint32(r.end); v++ {
			dst = append(dst, uint16(v))
		}
	}
	return dst
}

func countBitsetRuns(bs *[postingBitsetWords]uint64) uint32 {
	var runs uint32
	var carry uint64
	for _, x := range bs {
		starts := x &^ ((x << 1) | carry)
		runs += uint32(bits.OnesCount64(starts))
		carry = x >> 63
	}
	return runs
}

func appendRunsFromBitset(dst []postingRun, bs *[postingBitsetWords]uint64) []postingRun {
	inRun := false
	var start uint16
	for w, x := range bs {
		base := uint32(w) << 6
		if x == 0 {
			if inRun {
				dst = append(dst, postingRun{start: start, end: uint16(base - 1)})
				inRun = false
			}
			continue
		}
		if x == ^uint64(0) {
			if !inRun {
				start = uint16(base)
				inRun = true
			}
			continue
		}
		for b := range uint(64) {
			set := (x & (uint64(1) << b)) != 0
			if set && !inRun {
				start = uint16(base + uint32(b))
				inRun = true
			} else if !set && inRun {
				dst = append(dst, postingRun{start: start, end: uint16(base + uint32(b) - 1)})
				inRun = false
			}
		}
	}
	if inRun {
		dst = append(dst, postingRun{start: start, end: math.MaxUint16})
	}
	return dst
}

func appendArrayFromBitset(dst []uint16, bs *[postingBitsetWords]uint64) []uint16 {
	for w, word := range bs {
		base := uint16(w << 6)
		for word != 0 {
			tz := bits.TrailingZeros64(word)
			dst = append(dst, base|uint16(tz))
			word &= word - 1
		}
	}
	return dst
}

func bitsetFromRuns(bs *[postingBitsetWords]uint64, runs []postingRun) {
	for _, r := range runs {
		bitsetSetRange(bs, r.start, r.end)
	}
}

func bitsetSetRange(bs *[postingBitsetWords]uint64, start, end uint16) uint32 {
	w0 := int(start >> 6)
	w1 := int(end >> 6)
	b0 := uint(start & 63)
	b1 := uint(end & 63)
	if w0 == w1 {
		m := rangeWordMask(b0, b1)
		old := bs[w0]
		bs[w0] = old | m
		return uint32(bits.OnesCount64(m &^ old))
	}
	var added uint32
	m0 := rangeWordMask(b0, 63)
	old0 := bs[w0]
	bs[w0] = old0 | m0
	added += uint32(bits.OnesCount64(m0 &^ old0))
	for w := w0 + 1; w < w1; w++ {
		old := bs[w]
		if old != ^uint64(0) {
			added += uint32(64 - bits.OnesCount64(old))
			bs[w] = ^uint64(0)
		}
	}
	m1 := rangeWordMask(0, b1)
	old1 := bs[w1]
	bs[w1] = old1 | m1
	added += uint32(bits.OnesCount64(m1 &^ old1))
	return added
}

func bitsetOrRuns(bs *[postingBitsetWords]uint64, runs []postingRun) uint32 {
	var added uint32
	for _, r := range runs {
		added += bitsetSetRange(bs, r.start, r.end)
	}
	return added
}

func bitsetAndNotRuns(bs *[postingBitsetWords]uint64, runs []postingRun) uint32 {
	var removed uint32
	for _, r := range runs {
		w0 := int(r.start >> 6)
		w1 := int(r.end >> 6)
		b0 := uint(r.start & 63)
		b1 := uint(r.end & 63)
		if w0 == w1 {
			m := rangeWordMask(b0, b1)
			old := bs[w0]
			bs[w0] = old &^ m
			removed += uint32(bits.OnesCount64(old & m))
			continue
		}
		m0 := rangeWordMask(b0, 63)
		old0 := bs[w0]
		bs[w0] = old0 &^ m0
		removed += uint32(bits.OnesCount64(old0 & m0))
		for w := w0 + 1; w < w1; w++ {
			if bs[w] != 0 {
				removed += uint32(bits.OnesCount64(bs[w]))
				bs[w] = 0
			}
		}
		m1 := rangeWordMask(0, b1)
		old1 := bs[w1]
		bs[w1] = old1 &^ m1
		removed += uint32(bits.OnesCount64(old1 & m1))
	}
	return removed
}

func runsCardinality(runs []postingRun) uint32 {
	var card uint32
	for _, r := range runs {
		card += uint32(r.end) - uint32(r.start) + 1
	}
	return card
}

func insertRunSingle(runs []postingRun, v uint16) ([]postingRun, uint32) {
	return mergeRunRangeInto(nil, runs, v, v), 1
}

func mergeRunRangeInto(dst, runs []postingRun, s, e uint16) []postingRun {
	i := 0
	for i < len(runs) && uint32(runs[i].end)+1 < uint32(s) {
		dst = append(dst, runs[i])
		i++
	}
	ms, me := uint32(s), uint32(e)
	for i < len(runs) && uint32(runs[i].start) <= me+1 {
		if uint32(runs[i].start) < ms {
			ms = uint32(runs[i].start)
		}
		if uint32(runs[i].end) > me {
			me = uint32(runs[i].end)
		}
		i++
	}
	dst = append(dst, postingRun{start: uint16(ms), end: uint16(me)})
	return append(dst, runs[i:]...)
}
