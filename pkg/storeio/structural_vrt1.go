package storeio

import "github.com/thesyncim/vibecodec/structural"

// tryEncodeStructuralVRT1 delegates VRT1 byte-plane transposition encoding to
// github.com/thesyncim/vibecodec/structural.TryEncodeVRT1.
func (s *compactStreamScratch) tryEncodeStructuralVRT1(values [][]byte, limit int) (compactStreamEncoding, bool) {
	if s.structural == nil {
		s.structural = new(StructuralScratch)
	}
	dst, rows, ok := structural.TryEncodeVRT1(
		s.structuralBuf[:0], values, limit, s.skipFSST, &s.structural.inner, s.structuralRows,
	)
	s.structuralBuf = dst
	s.structuralRows = rows
	if !ok {
		return compactStreamEncoding{}, false
	}
	return compactStreamEncoding{
		kind:  compactStreamStructural,
		count: len(values),
		data:  dst,
	}, true
}
