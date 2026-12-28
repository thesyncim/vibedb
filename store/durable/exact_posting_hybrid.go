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

import "math/bits"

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
	order   []int
	curArr  []uint16
	nxtArr  []uint16
	curRuns []postingRun
	nxtRuns []postingRun
	curBits [postingBitsetWords]uint64
	nxtBits [postingBitsetWords]uint64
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
