package durable

// Adaptive roaring-hybrid posting set for secondary indexes over 32-bit docIDs.
//
// Each 65,536-docID chunk (high 16 bits) automatically selects the smallest
// representation among three pointer-free container kinds stored in flat arena
// slices:
//   - Array:  sorted unique uint16 values (2 B/doc; valid for <= 4,096 docs)
//   - Run:    coalesced disjoint inclusive [start, end] uint16 runs (4 B/run;
//             chosen whenever 2*runs < card and 4*runs < 8,192)
//   - Bitset: dense 8 KiB [1024]uint64 bitset (chosen for dense non-run chunks)
//
// Design invariants:
//   - Zero unsafe, zero background goroutines, zero mutable hot-path maps.
//   - All 6 container pairs (Array/Run/Bitset x Array/Run/Bitset) execute
//     directly without intermediate docID slice materialization.
//   - Warm AndInto, OrInto, AndNotInto, AndCount, IntersectAllInto, and
//     IntersectAllCount allocate 0 B/op (0 allocs/op) when callers reuse
//     destination sets and ExactPostingScratch.

import (
	"math"
	"math/bits"
)

const (
	postingChunkShift   = 16
	postingChunkLowMask = 0xffff
	postingMaxArrayCard = 4096
	postingBitsetWords  = 1024
	postingBitsetBytes  = postingBitsetWords * 8
	postingMaxRunCount  = postingBitsetBytes / 4 // 2048 runs = 8192 bytes
)

type postingKind uint8

const (
	postingKindArray postingKind = iota + 1
	postingKindRun
	postingKindBitset
)

type postingRun struct {
	start uint16
	end   uint16
}

type postingChunk struct {
	kind postingKind
	card uint32
	off  uint32 // offset in arrPool, runPool, or index in bitsets
	n    uint32 // element count in arrPool or runPool (unused for bitset)
}

// ExactPostingSet stores a sorted set of unique uint32 document IDs partitioned
// into self-morphing 65,536-docID chunks. Instances are not safe for concurrent
// mutation; immutable sets are safe for concurrent reads.
type ExactPostingSet struct {
	keys      []uint16
	chunks    []postingChunk
	arrPool   []uint16
	runPool   []postingRun
	bitsets   [][postingBitsetWords]uint64
	totalCard uint64
}

// ExactPostingScratch holds reusable working buffers for multi-way
// intersections at 0 B/op, 0 allocs/op warm.
type ExactPostingScratch struct {
	order     []int
	curArr    []uint16
	nxtArr    []uint16
	curRuns   []postingRun
	nxtRuns   []postingRun
	curBits   [postingBitsetWords]uint64
	nxtBits   [postingBitsetWords]uint64
	buildRuns []postingRun
	buildArr  []uint16
}

// Reset clears s while retaining all backing arena capacities for zero-alloc reuse.
func (s *ExactPostingSet) Reset() {
	s.keys = s.keys[:0]
	s.chunks = s.chunks[:0]
	s.arrPool = s.arrPool[:0]
	s.runPool = s.runPool[:0]
	s.bitsets = s.bitsets[:0]
	s.totalCard = 0
}

// Len returns the exact number of unique docIDs in s.
func (s *ExactPostingSet) Len() uint64 {
	if s == nil {
		return 0
	}
	return s.totalCard
}

// MemoryBytes returns the exact container payload bytes used by active chunks.
func (s *ExactPostingSet) MemoryBytes() int {
	if s == nil {
		return 0
	}
	total := len(s.keys) * 2
	for _, c := range s.chunks {
		switch c.kind {
		case postingKindArray:
			total += int(c.n) * 2
		case postingKindRun:
			total += int(c.n) * 4
		case postingKindBitset:
			total += postingBitsetBytes
		}
	}
	return total
}

// ChunkStats returns the number of active Array, Run, and Bitset chunks.
func (s *ExactPostingSet) ChunkStats() (arrayChunks, runChunks, bitsetChunks int) {
	if s == nil {
		return 0, 0, 0
	}
	for _, c := range s.chunks {
		switch c.kind {
		case postingKindArray:
			arrayChunks++
		case postingKindRun:
			runChunks++
		case postingKindBitset:
			bitsetChunks++
		}
	}
	return arrayChunks, runChunks, bitsetChunks
}

func (s *ExactPostingSet) findChunk(key uint16) (int, bool) {
	lo, hi := 0, len(s.keys)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		mk := s.keys[mid]
		if mk < key {
			lo = mid + 1
		} else if mk > key {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

func (s *ExactPostingSet) chunkArray(c postingChunk) []uint16 {
	return s.arrPool[c.off : c.off+c.n]
}

func (s *ExactPostingSet) chunkRuns(c postingChunk) []postingRun {
	return s.runPool[c.off : c.off+c.n]
}

func (s *ExactPostingSet) chunkBitset(c postingChunk) *[postingBitsetWords]uint64 {
	return &s.bitsets[c.off]
}

func (s *ExactPostingSet) pushArray(key uint16, vals []uint16) {
	if len(vals) == 0 {
		return
	}
	off := uint32(len(s.arrPool))
	s.arrPool = append(s.arrPool, vals...)
	s.keys = append(s.keys, key)
	s.chunks = append(s.chunks, postingChunk{
		kind: postingKindArray,
		card: uint32(len(vals)),
		off:  off,
		n:    uint32(len(vals)),
	})
	s.totalCard += uint64(len(vals))
}

func (s *ExactPostingSet) pushRuns(key uint16, runs []postingRun, card uint32) {
	if len(runs) == 0 || card == 0 {
		return
	}
	off := uint32(len(s.runPool))
	s.runPool = append(s.runPool, runs...)
	s.keys = append(s.keys, key)
	s.chunks = append(s.chunks, postingChunk{
		kind: postingKindRun,
		card: card,
		off:  off,
		n:    uint32(len(runs)),
	})
	s.totalCard += uint64(card)
}

func (s *ExactPostingSet) pushBitset(key uint16, bs *[postingBitsetWords]uint64, card uint32) {
	if card == 0 {
		return
	}
	idx := uint32(len(s.bitsets))
	s.bitsets = append(s.bitsets, *bs)
	s.keys = append(s.keys, key)
	s.chunks = append(s.chunks, postingChunk{
		kind: postingKindBitset,
		card: card,
		off:  idx,
	})
	s.totalCard += uint64(card)
}

func (s *ExactPostingSet) insertChunkSlot(pos int, key uint16, c postingChunk) {
	s.keys = append(s.keys, 0)
	copy(s.keys[pos+1:], s.keys[pos:])
	s.keys[pos] = key
	s.chunks = append(s.chunks, postingChunk{})
	copy(s.chunks[pos+1:], s.chunks[pos:])
	s.chunks[pos] = c
}

func (s *ExactPostingSet) removeChunkSlot(pos int) {
	copy(s.keys[pos:], s.keys[pos+1:])
	s.keys = s.keys[:len(s.keys)-1]
	copy(s.chunks[pos:], s.chunks[pos+1:])
	s.chunks = s.chunks[:len(s.chunks)-1]
}

// --- Construction & mutation ---

// Contains reports whether docID is present in s.
func (s *ExactPostingSet) Contains(docID uint32) bool {
	if s == nil {
		return false
	}
	key := uint16(docID >> postingChunkShift)
	pos, ok := s.findChunk(key)
	if !ok {
		return false
	}
	low := uint16(docID)
	c := s.chunks[pos]
	switch c.kind {
	case postingKindArray:
		_, found := binarySearchUint16(s.chunkArray(c), low)
		return found
	case postingKindRun:
		return runContains(s.chunkRuns(c), low)
	case postingKindBitset:
		return (s.bitsets[c.off][low>>6] & (uint64(1) << uint(low&63))) != 0
	default:
		return false
	}
}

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

// AppendTo appends all docIDs in s in strictly ascending order to dst.
func (s *ExactPostingSet) AppendTo(dst []uint32) []uint32 {
	if s == nil {
		return dst
	}
	for i, c := range s.chunks {
		base := uint32(s.keys[i]) << postingChunkShift
		switch c.kind {
		case postingKindArray:
			for _, v := range s.chunkArray(c) {
				dst = append(dst, base|uint32(v))
			}
		case postingKindRun:
			for _, r := range s.chunkRuns(c) {
				for v := uint32(r.start); v <= uint32(r.end); v++ {
					dst = append(dst, base|v)
				}
			}
		case postingKindBitset:
			bs := &s.bitsets[c.off]
			for w, word := range bs {
				for word != 0 {
					tz := bits.TrailingZeros64(word)
					dst = append(dst, base|uint32(w<<6|tz))
					word &= word - 1
				}
			}
		}
	}
	return dst
}

// --- Zero-alloc mixed-container set algebra ---

// AndCount returns |a ∩ b| directly across all 6 container-pair combinations
// with zero heap allocations and zero intermediate docID materialization.
func AndCount(a, b *ExactPostingSet) uint64 {
	if a == nil || b == nil || a.totalCard == 0 || b.totalCard == 0 {
		return 0
	}
	var total uint64
	i, j := 0, 0
	for i < len(a.keys) && j < len(b.keys) {
		ka, kb := a.keys[i], b.keys[j]
		if ka < kb {
			i++
			continue
		}
		if ka > kb {
			j++
			continue
		}
		total += chunkAndCount(a, a.chunks[i], b, b.chunks[j])
		i++
		j++
	}
	return total
}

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

// AndInto writes (a ∩ b) into dst (reusing dst's arena storage for 0 allocs/op
// warm). dst must not alias a or b.
func AndInto(dst, a, b *ExactPostingSet) {
	dst.Reset()
	if a == nil || b == nil || a.totalCard == 0 || b.totalCard == 0 {
		return
	}
	i, j := 0, 0
	for i < len(a.keys) && j < len(b.keys) {
		ka, kb := a.keys[i], b.keys[j]
		if ka < kb {
			i++
			continue
		}
		if ka > kb {
			j++
			continue
		}
		writeChunkAnd(dst, ka, a, a.chunks[i], b, b.chunks[j])
		i++
		j++
	}
}

func writeChunkAnd(dst *ExactPostingSet, key uint16, a *ExactPostingSet, ca postingChunk, b *ExactPostingSet, cb postingChunk) {
	switch ca.kind {
	case postingKindArray:
		aa := a.chunkArray(ca)
		switch cb.kind {
		case postingKindArray:
			off := uint32(len(dst.arrPool))
			dst.arrPool = arrayAndArrayAppend(dst.arrPool, aa, b.chunkArray(cb))
			n := uint32(len(dst.arrPool)) - off
			if n > 0 {
				dst.keys = append(dst.keys, key)
				dst.chunks = append(dst.chunks, postingChunk{kind: postingKindArray, card: n, off: off, n: n})
				dst.totalCard += uint64(n)
			}
		case postingKindBitset:
			off := uint32(len(dst.arrPool))
			dst.arrPool = arrayAndBitsetAppend(dst.arrPool, aa, b.chunkBitset(cb))
			n := uint32(len(dst.arrPool)) - off
			if n > 0 {
				dst.keys = append(dst.keys, key)
				dst.chunks = append(dst.chunks, postingChunk{kind: postingKindArray, card: n, off: off, n: n})
				dst.totalCard += uint64(n)
			}
		case postingKindRun:
			off := uint32(len(dst.arrPool))
			dst.arrPool = arrayAndRunAppend(dst.arrPool, aa, b.chunkRuns(cb))
			n := uint32(len(dst.arrPool)) - off
			if n > 0 {
				dst.keys = append(dst.keys, key)
				dst.chunks = append(dst.chunks, postingChunk{kind: postingKindArray, card: n, off: off, n: n})
				dst.totalCard += uint64(n)
			}
		}

	case postingKindBitset:
		ab := a.chunkBitset(ca)
		switch cb.kind {
		case postingKindArray:
			off := uint32(len(dst.arrPool))
			dst.arrPool = arrayAndBitsetAppend(dst.arrPool, b.chunkArray(cb), ab)
			n := uint32(len(dst.arrPool)) - off
			if n > 0 {
				dst.keys = append(dst.keys, key)
				dst.chunks = append(dst.chunks, postingChunk{kind: postingKindArray, card: n, off: off, n: n})
				dst.totalCard += uint64(n)
			}
		case postingKindBitset:
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, [postingBitsetWords]uint64{})
			card := bitsetAndBitsetInto(&dst.bitsets[idx], ab, b.chunkBitset(cb))
			if card == 0 {
				dst.bitsets = dst.bitsets[:idx]
				return
			}
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		case postingKindRun:
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, [postingBitsetWords]uint64{})
			card := bitsetAndRunInto(&dst.bitsets[idx], ab, b.chunkRuns(cb))
			if card == 0 {
				dst.bitsets = dst.bitsets[:idx]
				return
			}
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		}

	case postingKindRun:
		ar := a.chunkRuns(ca)
		switch cb.kind {
		case postingKindArray:
			off := uint32(len(dst.arrPool))
			dst.arrPool = arrayAndRunAppend(dst.arrPool, b.chunkArray(cb), ar)
			n := uint32(len(dst.arrPool)) - off
			if n > 0 {
				dst.keys = append(dst.keys, key)
				dst.chunks = append(dst.chunks, postingChunk{kind: postingKindArray, card: n, off: off, n: n})
				dst.totalCard += uint64(n)
			}
		case postingKindBitset:
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, [postingBitsetWords]uint64{})
			card := bitsetAndRunInto(&dst.bitsets[idx], b.chunkBitset(cb), ar)
			if card == 0 {
				dst.bitsets = dst.bitsets[:idx]
				return
			}
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		case postingKindRun:
			off := uint32(len(dst.runPool))
			var card uint32
			dst.runPool, card = runAndRunAppend(dst.runPool, ar, b.chunkRuns(cb))
			n := uint32(len(dst.runPool)) - off
			if n > 0 {
				dst.keys = append(dst.keys, key)
				dst.chunks = append(dst.chunks, postingChunk{kind: postingKindRun, card: card, off: off, n: n})
				dst.totalCard += uint64(card)
			}
		}
	}
}

func cloneChunkInto(dst *ExactPostingSet, key uint16, src *ExactPostingSet, c postingChunk) {
	switch c.kind {
	case postingKindArray:
		dst.pushArray(key, src.chunkArray(c))
	case postingKindRun:
		dst.pushRuns(key, src.chunkRuns(c), c.card)
	case postingKindBitset:
		dst.pushBitset(key, src.chunkBitset(c), c.card)
	}
}

// OrInto writes (a ∪ b) into dst (reusing dst's arena storage for 0 allocs/op
// warm). dst must not alias a or b.
func OrInto(dst, a, b *ExactPostingSet) {
	dst.Reset()
	if a == nil || a.totalCard == 0 {
		if b != nil {
			for i, c := range b.chunks {
				cloneChunkInto(dst, b.keys[i], b, c)
			}
		}
		return
	}
	if b == nil || b.totalCard == 0 {
		for i, c := range a.chunks {
			cloneChunkInto(dst, a.keys[i], a, c)
		}
		return
	}
	i, j := 0, 0
	for i < len(a.keys) && j < len(b.keys) {
		ka, kb := a.keys[i], b.keys[j]
		if ka < kb {
			cloneChunkInto(dst, ka, a, a.chunks[i])
			i++
			continue
		}
		if ka > kb {
			cloneChunkInto(dst, kb, b, b.chunks[j])
			j++
			continue
		}
		writeChunkOr(dst, ka, a, a.chunks[i], b, b.chunks[j])
		i++
		j++
	}
	for ; i < len(a.keys); i++ {
		cloneChunkInto(dst, a.keys[i], a, a.chunks[i])
	}
	for ; j < len(b.keys); j++ {
		cloneChunkInto(dst, b.keys[j], b, b.chunks[j])
	}
}

func writeChunkOr(dst *ExactPostingSet, key uint16, a *ExactPostingSet, ca postingChunk, b *ExactPostingSet, cb postingChunk) {
	switch ca.kind {
	case postingKindArray:
		aa := a.chunkArray(ca)
		switch cb.kind {
		case postingKindArray:
			ba := b.chunkArray(cb)
			if ca.card+cb.card <= postingMaxArrayCard {
				off := uint32(len(dst.arrPool))
				dst.arrPool = arrayOrArrayAppend(dst.arrPool, aa, ba)
				n := uint32(len(dst.arrPool)) - off
				dst.keys = append(dst.keys, key)
				dst.chunks = append(dst.chunks, postingChunk{kind: postingKindArray, card: n, off: off, n: n})
				dst.totalCard += uint64(n)
				return
			}
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, [postingBitsetWords]uint64{})
			bs := &dst.bitsets[idx]
			for _, v := range aa {
				bs[v>>6] |= uint64(1) << uint(v&63)
			}
			card := ca.card
			for _, v := range ba {
				w := v >> 6
				m := uint64(1) << uint(v&63)
				if bs[w]&m == 0 {
					bs[w] |= m
					card++
				}
			}
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		case postingKindBitset:
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, *b.chunkBitset(cb))
			card := bitsetOrArray(&dst.bitsets[idx], cb.card, aa)
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		case postingKindRun:
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, [postingBitsetWords]uint64{})
			bs := &dst.bitsets[idx]
			bitsetFromRuns(bs, b.chunkRuns(cb))
			card := bitsetOrArray(bs, cb.card, aa)
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		}

	case postingKindBitset:
		ab := a.chunkBitset(ca)
		switch cb.kind {
		case postingKindArray:
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, *ab)
			card := bitsetOrArray(&dst.bitsets[idx], ca.card, b.chunkArray(cb))
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		case postingKindBitset:
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, [postingBitsetWords]uint64{})
			card := bitsetOrBitsetInto(&dst.bitsets[idx], ab, b.chunkBitset(cb))
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		case postingKindRun:
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, *ab)
			card := ca.card + bitsetOrRuns(&dst.bitsets[idx], b.chunkRuns(cb))
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		}

	case postingKindRun:
		ar := a.chunkRuns(ca)
		switch cb.kind {
		case postingKindArray:
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, [postingBitsetWords]uint64{})
			bs := &dst.bitsets[idx]
			bitsetFromRuns(bs, ar)
			card := bitsetOrArray(bs, ca.card, b.chunkArray(cb))
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		case postingKindBitset:
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, *b.chunkBitset(cb))
			card := cb.card + bitsetOrRuns(&dst.bitsets[idx], ar)
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		case postingKindRun:
			off := uint32(len(dst.runPool))
			var card uint32
			dst.runPool, card = runOrRunAppend(dst.runPool, ar, b.chunkRuns(cb))
			n := uint32(len(dst.runPool)) - off
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindRun, card: card, off: off, n: n})
			dst.totalCard += uint64(card)
		}
	}
}

// AndNotInto writes (a \ b) into dst (reusing dst's arena storage for 0 allocs/op
// warm). dst must not alias a or b.
func AndNotInto(dst, a, b *ExactPostingSet) {
	dst.Reset()
	if a == nil || a.totalCard == 0 {
		return
	}
	if b == nil || b.totalCard == 0 {
		for i, c := range a.chunks {
			cloneChunkInto(dst, a.keys[i], a, c)
		}
		return
	}
	i, j := 0, 0
	for i < len(a.keys) && j < len(b.keys) {
		ka, kb := a.keys[i], b.keys[j]
		if ka < kb {
			cloneChunkInto(dst, ka, a, a.chunks[i])
			i++
			continue
		}
		if ka > kb {
			j++
			continue
		}
		writeChunkAndNot(dst, ka, a, a.chunks[i], b, b.chunks[j])
		i++
		j++
	}
	for ; i < len(a.keys); i++ {
		cloneChunkInto(dst, a.keys[i], a, a.chunks[i])
	}
}

func writeChunkAndNot(dst *ExactPostingSet, key uint16, a *ExactPostingSet, ca postingChunk, b *ExactPostingSet, cb postingChunk) {
	switch ca.kind {
	case postingKindArray:
		aa := a.chunkArray(ca)
		off := uint32(len(dst.arrPool))
		switch cb.kind {
		case postingKindArray:
			dst.arrPool = arrayAndNotArrayAppend(dst.arrPool, aa, b.chunkArray(cb))
		case postingKindBitset:
			dst.arrPool = arrayAndNotBitsetAppend(dst.arrPool, aa, b.chunkBitset(cb))
		case postingKindRun:
			dst.arrPool = arrayAndNotRunAppend(dst.arrPool, aa, b.chunkRuns(cb))
		}
		n := uint32(len(dst.arrPool)) - off
		if n > 0 {
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindArray, card: n, off: off, n: n})
			dst.totalCard += uint64(n)
		}

	case postingKindBitset:
		ab := a.chunkBitset(ca)
		idx := uint32(len(dst.bitsets))
		dst.bitsets = append(dst.bitsets, *ab)
		bs := &dst.bitsets[idx]
		var card uint32
		switch cb.kind {
		case postingKindArray:
			card = bitsetAndNotArray(bs, ca.card, b.chunkArray(cb))
		case postingKindBitset:
			card = bitsetAndNotBitsetInto(bs, ab, b.chunkBitset(cb))
		case postingKindRun:
			card = ca.card - bitsetAndNotRuns(bs, b.chunkRuns(cb))
		}
		if card == 0 {
			dst.bitsets = dst.bitsets[:idx]
			return
		}
		dst.keys = append(dst.keys, key)
		dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
		dst.totalCard += uint64(card)

	case postingKindRun:
		ar := a.chunkRuns(ca)
		switch cb.kind {
		case postingKindArray:
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, [postingBitsetWords]uint64{})
			bs := &dst.bitsets[idx]
			bitsetFromRuns(bs, ar)
			card := bitsetAndNotArray(bs, ca.card, b.chunkArray(cb))
			if card == 0 {
				dst.bitsets = dst.bitsets[:idx]
				return
			}
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		case postingKindBitset:
			idx := uint32(len(dst.bitsets))
			dst.bitsets = append(dst.bitsets, [postingBitsetWords]uint64{})
			card := bitsetAndNotRunInto(&dst.bitsets[idx], ar, b.chunkBitset(cb))
			if card == 0 {
				dst.bitsets = dst.bitsets[:idx]
				return
			}
			dst.keys = append(dst.keys, key)
			dst.chunks = append(dst.chunks, postingChunk{kind: postingKindBitset, card: card, off: idx})
			dst.totalCard += uint64(card)
		case postingKindRun:
			off := uint32(len(dst.runPool))
			var card uint32
			dst.runPool, card = runAndNotRunAppend(dst.runPool, ar, b.chunkRuns(cb))
			n := uint32(len(dst.runPool)) - off
			if n > 0 {
				dst.keys = append(dst.keys, key)
				dst.chunks = append(dst.chunks, postingChunk{kind: postingKindRun, card: card, off: off, n: n})
				dst.totalCard += uint64(card)
			}
		}
	}
}

// --- Multi-way chunk-by-chunk intersection (ascending cardinality order) ---

func (sc *ExactPostingScratch) sortByCard(sets []*ExactPostingSet) bool {
	n := len(sets)
	if cap(sc.order) < n {
		sc.order = make([]int, n)
	} else {
		sc.order = sc.order[:n]
	}
	for i, s := range sets {
		if s == nil || s.totalCard == 0 {
			return false
		}
		sc.order[i] = i
	}
	// Insertion sort on ascending cardinality (tiny slice, zero allocs).
	for i := 1; i < n; i++ {
		idx := sc.order[i]
		card := sets[idx].totalCard
		j := i - 1
		for j >= 0 && sets[sc.order[j]].totalCard > card {
			sc.order[j+1] = sc.order[j]
			j--
		}
		sc.order[j+1] = idx
	}
	return true
}

// IntersectAllInto computes the intersection of all sets in ascending
// cardinality order, writing surviving chunks directly into dst with zero
// intermediate docID list materialization and 0 allocs/op warm.
// dst must not alias any input set.
func (sc *ExactPostingScratch) IntersectAllInto(dst *ExactPostingSet, sets []*ExactPostingSet) uint64 {
	dst.Reset()
	if len(sets) == 0 || !sc.sortByCard(sets) {
		return 0
	}
	if len(sets) == 1 {
		s0 := sets[sc.order[0]]
		for i, c := range s0.chunks {
			cloneChunkInto(dst, s0.keys[i], s0, c)
		}
		return dst.totalCard
	}
	if len(sets) == 2 {
		AndInto(dst, sets[sc.order[0]], sets[sc.order[1]])
		return dst.totalCard
	}
	return sc.intersectMulti(dst, sets, false)
}

// IntersectAllCount returns the cardinality of the intersection of all sets
// without allocating or writing any destination posting set.
func (sc *ExactPostingScratch) IntersectAllCount(sets []*ExactPostingSet) uint64 {
	if len(sets) == 0 || !sc.sortByCard(sets) {
		return 0
	}
	if len(sets) == 1 {
		return sets[sc.order[0]].totalCard
	}
	if len(sets) == 2 {
		return AndCount(sets[sc.order[0]], sets[sc.order[1]])
	}
	return sc.intersectMulti(nil, sets, true)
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
