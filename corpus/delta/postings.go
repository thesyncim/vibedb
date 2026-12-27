package delta

import (
	"encoding/binary"
	"math"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
)

// postingCursor tracks a single validated list while its segment is pinned.
// Ordinal gaps are relative to the preceding ordinal plus one. Starting at
// MaxUint32 makes that base zero for the first posting.
type postingCursor struct {
	pos     int
	ord, tf uint32
}

func newPostingCursor() postingCursor { return postingCursor{ord: math.MaxUint32} }

func (p *postingCursor) nextSmall(raw []byte) bool {
	b := raw[p.pos:]
	if len(b) < 2 || b[0]|b[1] >= 0x80 {
		return false
	}
	p.ord += uint32(b[0]) + 1
	p.tf = uint32(b[1]) + 1
	p.pos += 2
	return true
}

func (p *postingCursor) nextLarge(raw []byte) bool {
	gap, n := binary.Uvarint(raw[p.pos:])
	if n <= 0 {
		return false
	}
	tf, m := binary.Uvarint(raw[p.pos+n:])
	if m <= 0 {
		return false
	}
	p.ord += uint32(gap) + 1
	p.tf = uint32(tf) + 1
	p.pos += n + m
	return true
}

// TermDF returns the document frequency of term in this delta segment (0 if
// absent or closed). Runs in O(log TermCount) with 0 allocs/op.
func (s *Segment) TermDF(term string) uint32 {
	if s == nil || s.region == nil || s.termCount == 0 || term == "" {
		return 0
	}
	if !s.region.Pin() {
		return 0
	}
	defer s.region.Unpin()
	return s.termDFPinned([]byte(term))
}

func (s *Segment) findTermIdxPinned(term []byte) (uint32, bool) {
	return corpusio.LookupTerm(s.termDictBytes, s.termBlobBytes, term, s.termCount, termDictEntrySize)
}

func (s *Segment) termDFPinned(term []byte) uint32 {
	idx, ok := s.findTermIdxPinned(term)
	if !ok {
		return 0
	}
	off := int(idx) * int(termDictEntrySize)
	return binary.LittleEndian.Uint32(s.termDictBytes[off+8 : off+12])
}

func (s *Segment) postingSlicePinned(term string) (raw []byte, df uint32, found bool) {
	idx, ok := s.findTermIdxPinned([]byte(term))
	if !ok {
		return nil, 0, false
	}
	return s.postingSliceByIdxPinned(idx)
}

func (s *Segment) postingSliceByIdxPinned(idx uint32) (raw []byte, df uint32, found bool) {
	off := int(idx) * int(termDictEntrySize)
	df = binary.LittleEndian.Uint32(s.termDictBytes[off+8 : off+12])
	pLen := int(binary.LittleEndian.Uint32(s.termDictBytes[off+12 : off+16]))
	pOff := int(binary.LittleEndian.Uint64(s.termDictBytes[off+16 : off+24]))
	pEnd := pOff + pLen
	return s.postBlobBytes[pOff:pEnd:pEnd], df, true
}

// TermEntry returns the idx-th sorted term (as a read-only 3-index subslice)
// and its DF in this delta segment. Zero allocations.
func (s *Segment) TermEntry(idx uint32) (term []byte, df uint32, ok bool) {
	if s == nil || s.region == nil || idx >= s.termCount {
		return nil, 0, false
	}
	if !s.region.Pin() {
		return nil, 0, false
	}
	defer s.region.Unpin()
	term, df = s.termEntryPinned(idx)
	return term, df, true
}

func (s *Segment) termEntryPinned(idx uint32) ([]byte, uint32) {
	off := int(idx) * int(termDictEntrySize)
	tOff := int(binary.LittleEndian.Uint32(s.termDictBytes[off : off+4]))
	tLen := int(binary.LittleEndian.Uint32(s.termDictBytes[off+4 : off+8]))
	df := binary.LittleEndian.Uint32(s.termDictBytes[off+8 : off+12])
	tEnd := tOff + tLen
	return s.termBlobBytes[tOff:tEnd:tEnd], df
}

// ForEachTerm iterates all terms in lexicographic order until exhausted or fn
// returns false. Callers must not retain the term slice after fn returns and
// must not invoke Close synchronously inside fn (deadlock hazard).
// Zero allocations.
func (s *Segment) ForEachTerm(fn func(term []byte, df uint32) bool) {
	if fn == nil || s == nil || s.region == nil || s.termCount == 0 {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	for i := uint32(0); i < s.termCount; i++ {
		term, df := s.termEntryPinned(i)
		if !fn(term, df) {
			return
		}
	}
}

// ForEachPosting decodes and iterates all (localOrd, tf) postings for term in
// strictly increasing localOrd order until exhausted or fn returns false.
// Callers must not invoke Close synchronously inside fn (doing so deadlocks
// waiting for the active reader pin to drain). Zero allocations.
func (s *Segment) ForEachPosting(term string, fn func(localOrd uint32, tf uint32) bool) {
	if fn == nil || s == nil || s.region == nil || s.termCount == 0 || term == "" {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	raw, df, found := s.postingSlicePinned(term)
	if !found {
		return
	}
	p := newPostingCursor()
	for range df {
		if !p.nextSmall(raw) && !p.nextLarge(raw) {
			return
		}
		if !fn(p.ord, p.tf) {
			return
		}
	}
}

// ForEachTermPosting iterates every (term, localOrd, tf) posting in Section 3
// in ascending (term, localOrd) order with O(terms + postings) time and zero
// binary searches. Callers must not retain term or invoke Close synchronously
// inside fn (deadlock hazard). Zero allocations.
func (s *Segment) ForEachTermPosting(fn func(term []byte, localOrd uint32, tf uint32) bool) {
	if fn == nil || s == nil || s.region == nil || s.termCount == 0 {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	for idx := uint32(0); idx < s.termCount; idx++ {
		term, df := s.termEntryPinned(idx)
		raw, _, _ := s.postingSliceByIdxPinned(idx)
		p := newPostingCursor()
		for range df {
			if !p.nextSmall(raw) && !p.nextLarge(raw) {
				break
			}
			if !fn(term, p.ord, p.tf) {
				return
			}
		}
	}
}

// ShadowedTermDF returns the shadowed base document frequency recorded for term
// in Section 5 (0 if absent or closed). Runs in O(log ShadowedTermDFCount) with
// 0 allocs/op.
func (s *Segment) ShadowedTermDF(term string) uint32 {
	if s == nil || s.region == nil || s.shadowedDFCount == 0 || term == "" {
		return 0
	}
	if !s.region.Pin() {
		return 0
	}
	defer s.region.Unpin()
	return s.shadowedTermDFPinned([]byte(term))
}

func (s *Segment) shadowedTermDFPinned(term []byte) uint32 {
	idx, ok := corpusio.LookupTerm(s.shadowedDFTable, s.shadowedDFTerms, term, s.shadowedDFCount, shadowedDFEntrySize)
	if !ok {
		return 0
	}
	off := int(idx) * int(shadowedDFEntrySize)
	return binary.LittleEndian.Uint32(s.shadowedDFTable[off+8 : off+12])
}

// ShadowedTermDFEntry returns the idx-th sorted entry in Section 5. Zero allocations.
func (s *Segment) ShadowedTermDFEntry(idx uint32) (term []byte, shadowedDF uint32, ok bool) {
	if s == nil || s.region == nil || idx >= s.shadowedDFCount {
		return nil, 0, false
	}
	if !s.region.Pin() {
		return nil, 0, false
	}
	defer s.region.Unpin()
	off := int(idx) * int(shadowedDFEntrySize)
	tOff := int(binary.LittleEndian.Uint32(s.shadowedDFTable[off : off+4]))
	tLen := int(binary.LittleEndian.Uint32(s.shadowedDFTable[off+4 : off+8]))
	df := binary.LittleEndian.Uint32(s.shadowedDFTable[off+8 : off+12])
	tEnd := tOff + tLen
	return s.shadowedDFTerms[tOff:tEnd:tEnd], df, true
}

// ForEachShadowedTermDF iterates all Section 5 entries in lexicographic order
// until exhausted or fn returns false. Callers must not invoke Close
// synchronously inside fn (doing so deadlocks waiting for the active reader
// pin to drain). Zero allocations.
func (s *Segment) ForEachShadowedTermDF(fn func(term []byte, shadowedDF uint32) bool) {
	if fn == nil || s == nil || s.region == nil || s.shadowedDFCount == 0 {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	for i := uint32(0); i < s.shadowedDFCount; i++ {
		off := int(i) * int(shadowedDFEntrySize)
		tOff := int(binary.LittleEndian.Uint32(s.shadowedDFTable[off : off+4]))
		tLen := int(binary.LittleEndian.Uint32(s.shadowedDFTable[off+4 : off+8]))
		df := binary.LittleEndian.Uint32(s.shadowedDFTable[off+8 : off+12])
		tEnd := tOff + tLen
		if !fn(s.shadowedDFTerms[tOff:tEnd:tEnd], df) {
			return
		}
	}
}
