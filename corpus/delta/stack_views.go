package delta

import "encoding/binary"

// SegmentView provides non-closable, read-only access to one immutable delta
// segment owned by a DeltaStack. Segment lifecycle is controlled exclusively by
// the owning DeltaStack so callers cannot close an individual segment out from
// under an active stack.
type SegmentView struct {
	seg *Segment
}

// Valid reports whether v references a non-nil open segment.
func (v SegmentView) Valid() bool { return v.seg != nil && !v.seg.Closed() }

// Header returns a copy of the segment's validated VDELTA01 header.
func (v SegmentView) Header() Header { return v.seg.Header() }

// BaseGen returns the segment's base generation.
func (v SegmentView) BaseGen() uint64 { return v.seg.BaseGen() }

// DeltaSeq returns the segment's delta sequence number.
func (v SegmentView) DeltaSeq() uint64 { return v.seg.DeltaSeq() }

// SourceTag returns the segment's logical source tag.
func (v SegmentView) SourceTag() string { return v.seg.SourceTag() }

// MinOrdinal returns the segment's minimum global ordinal.
func (v SegmentView) MinOrdinal() uint32 { return v.seg.MinOrdinal() }

// DocCount returns the number of documents in Section 2.
func (v SegmentView) DocCount() uint32 { return v.seg.DocCount() }

// TombstoneCount returns the total tombstone count in Section 1.
func (v SegmentView) TombstoneCount() uint32 { return v.seg.TombstoneCount() }

// ShadowedBaseCount returns the shadowed base ordinal count in Section 1.
func (v SegmentView) ShadowedBaseCount() uint32 { return v.seg.ShadowedBaseCount() }

// TombstonedExternalIDCount returns the tombstoned ExternalID count in Section 1.
func (v SegmentView) TombstonedExternalIDCount() uint32 { return v.seg.TombstonedExternalIDCount() }

// TotalTokens returns the sum of TokenCount across Section 2 documents.
func (v SegmentView) TotalTokens() uint64 { return v.seg.TotalTokens() }

// TermCount returns the number of unique terms in Section 3.
func (v SegmentView) TermCount() uint32 { return v.seg.TermCount() }

// ShadowedTermDFCount returns the number of unique terms in Section 5.
func (v SegmentView) ShadowedTermDFCount() uint32 { return v.seg.ShadowedTermDFCount() }

// VectorCount returns the number of vectors in Section 4.
func (v SegmentView) VectorCount() uint32 { return v.seg.VectorCount() }

// VectorBlockInfo returns Section 4's vector geometry and quantization header.
func (v SegmentView) VectorBlockInfo() VectorBlockInfo { return v.seg.VectorBlockInfo() }

// VerifyIntegrity recomputes HeaderXXH64 and BodyXXH64 under fault protection.
func (v SegmentView) VerifyIntegrity() error { return v.seg.VerifyIntegrity() }

// WithFaultGuard runs fn under a region-scoped SetPanicOnFault guard for this
// segment. Callers must not invoke Close on the owning DeltaStack synchronously
// inside fn (deadlock hazard).
func (v SegmentView) WithFaultGuard(fn func() error) error { return v.seg.WithFaultGuard(fn) }

// IsShadowed reports whether baseOrdinal is shadowed in Section 1. Zero allocations.
func (v SegmentView) IsShadowed(baseOrdinal uint32) bool { return v.seg.IsShadowed(baseOrdinal) }

// IsExternalIDShadowed reports whether extHash is tombstoned in Section 1. Zero allocations.
func (v SegmentView) IsExternalIDShadowed(extHash uint64) bool {
	return v.seg.IsExternalIDShadowed(extHash)
}

// ShadowedBaseOrdinalAt returns the idx-th sorted shadowed base ordinal in
// Section 1. Zero allocations.
func (v SegmentView) ShadowedBaseOrdinalAt(idx uint32) (uint32, bool) {
	return v.seg.ShadowedBaseOrdinalAt(idx)
}

// TombstonedExternalIDAt returns the idx-th sorted tombstoned external ID in
// Section 1. Zero allocations.
func (v SegmentView) TombstonedExternalIDAt(idx uint32) (uint64, bool) {
	return v.seg.TombstonedExternalIDAt(idx)
}

// ForEachShadowedBaseOrdinal iterates all shadowed base ordinals in strictly
// increasing order until exhausted or fn returns false. Callers must not invoke
// Close on the owning DeltaStack synchronously inside fn (deadlock hazard).
// Zero allocations.
func (v SegmentView) ForEachShadowedBaseOrdinal(fn func(baseOrd uint32) bool) {
	v.seg.ForEachShadowedBaseOrdinal(fn)
}

// ForEachTombstonedExternalID iterates all tombstoned external IDs in strictly
// increasing order until exhausted or fn returns false. Callers must not invoke
// Close on the owning DeltaStack synchronously inside fn (deadlock hazard).
// Zero allocations.
func (v SegmentView) ForEachTombstonedExternalID(fn func(extHash uint64) bool) {
	v.seg.ForEachTombstonedExternalID(fn)
}

// Doc returns the DeltaDoc record at localOrd. Zero allocations.
func (v SegmentView) Doc(localOrd uint32) (DeltaDoc, bool) { return v.seg.Doc(localOrd) }

// LookupExternalID resolves extHash within this segment. Zero allocations.
func (v SegmentView) LookupExternalID(extHash uint64) (uint32, bool) {
	return v.seg.LookupExternalID(extHash)
}

// DocPayloadInto copies localOrd's payload into dst. Zero allocations when cap(dst) suffices.
func (v SegmentView) DocPayloadInto(localOrd uint32, dst []byte) ([]byte, bool) {
	return v.seg.DocPayloadInto(localOrd, dst)
}

// DocPayloadSlice returns a zero-copy 3-index read-only slice of localOrd's payload.
func (v SegmentView) DocPayloadSlice(localOrd uint32) ([]byte, bool) {
	return v.seg.DocPayloadSlice(localOrd)
}

// TermDF returns the document frequency of term in this segment. Zero allocations.
func (v SegmentView) TermDF(term string) uint32 { return v.seg.TermDF(term) }

// TermEntry returns the idx-th sorted term slice and its DF. Zero allocations.
func (v SegmentView) TermEntry(idx uint32) ([]byte, uint32, bool) { return v.seg.TermEntry(idx) }

// ForEachTerm iterates all terms in lexicographic order. Callers must not
// retain term or invoke Close on the owning DeltaStack synchronously inside fn
// (deadlock hazard). Zero allocations.
func (v SegmentView) ForEachTerm(fn func(term []byte, df uint32) bool) { v.seg.ForEachTerm(fn) }

// ForEachPosting iterates postings for term in ascending localOrd order.
// Callers must not invoke Close on the owning DeltaStack synchronously inside
// fn (deadlock hazard). Zero allocations.
func (v SegmentView) ForEachPosting(term string, fn func(localOrd uint32, tf uint32) bool) {
	v.seg.ForEachPosting(term, fn)
}

// ForEachTermPosting iterates every (term, localOrd, tf) posting in ascending
// (term, localOrd) order with zero binary searches. Callers must not retain
// term or invoke Close on the owning DeltaStack synchronously inside fn.
// Zero allocations.
func (v SegmentView) ForEachTermPosting(fn func(term []byte, localOrd uint32, tf uint32) bool) {
	v.seg.ForEachTermPosting(fn)
}

// VectorOwnerLocalOrd returns the localOrd owning vector vecIdx. Zero allocations.
func (v SegmentView) VectorOwnerLocalOrd(vecIdx uint32) (uint32, bool) {
	return v.seg.VectorOwnerLocalOrd(vecIdx)
}

// VectorRawBytes returns a zero-copy 3-index slice of raw vector bytes at vecIdx.
func (v SegmentView) VectorRawBytes(vecIdx uint32) ([]byte, bool) {
	return v.seg.VectorRawBytes(vecIdx)
}

// VectorSQ8 returns zero-copy SQ8 codes and affine parameters for vecIdx.
func (v SegmentView) VectorSQ8(vecIdx uint32) ([]uint8, float32, float32, bool) {
	return v.seg.VectorSQ8(vecIdx)
}

// VectorFloat32Into decodes or dequantizes vecIdx into dst. Zero allocations when cap(dst) suffices.
func (v SegmentView) VectorFloat32Into(vecIdx uint32, dst []float32) ([]float32, bool) {
	return v.seg.VectorFloat32Into(vecIdx, dst)
}

// ShadowedTermDF returns Section 5's shadowed base DF for term. Zero allocations.
func (v SegmentView) ShadowedTermDF(term string) uint32 { return v.seg.ShadowedTermDF(term) }

// ShadowedTermDFEntry returns the idx-th sorted Section 5 entry. Zero allocations.
func (v SegmentView) ShadowedTermDFEntry(idx uint32) ([]byte, uint32, bool) {
	return v.seg.ShadowedTermDFEntry(idx)
}

// ForEachShadowedTermDF iterates Section 5 entries in lexicographic order.
// Callers must not invoke Close on the owning DeltaStack synchronously inside
// fn (deadlock hazard). Zero allocations.
func (v SegmentView) ForEachShadowedTermDF(fn func(term []byte, shadowedDF uint32) bool) {
	v.seg.ForEachShadowedTermDF(fn)
}

// PinnedStack exposes lock-free, zero-pin-overhead read access to a DeltaStack
// whose stack pin and all segment region pins are already held by
// WithFaultGuardPinned. Callers must NOT retain a PinnedStack or any
// PinnedSegment beyond the enclosing WithFaultGuardPinned callback.
type PinnedStack struct {
	st *DeltaStack
}

// PinnedSegment exposes lock-free, zero-pin-overhead read access to a single
// Segment inside a WithFaultGuardPinned callback.
type PinnedSegment struct {
	seg        *Segment
	shadowMask []uint64
}

// WithFaultGuardPinned behaves identically to WithFaultGuard while passing a
// PinnedStack handle that skips redundant per-call atomic pin/unpin operations
// inside tight scan and merge loops.
func (st *DeltaStack) WithFaultGuardPinned(fn func(ps PinnedStack) error) error {
	if fn == nil {
		return st.WithFaultGuard(nil)
	}
	return st.WithFaultGuard(func() error {
		return fn(PinnedStack{st: st})
	})
}

// Len returns the number of stacked delta segments.
func (p PinnedStack) Len() int { return len(p.st.segments) }

// Segment returns a PinnedSegment for deltaIdx without atomic pinning.
func (p PinnedStack) Segment(deltaIdx int) (PinnedSegment, bool) {
	if deltaIdx < 0 || deltaIdx >= len(p.st.segments) {
		return PinnedSegment{}, false
	}
	return PinnedSegment{
		seg:        p.st.segments[deltaIdx],
		shadowMask: p.st.deltaShadowMasks[deltaIdx],
	}, true
}

// IsBaseShadowed reports whether baseOrd is shadowed without atomic pinning.
func (p PinnedStack) IsBaseShadowed(baseOrd uint32) bool {
	return p.st.isBaseShadowedUnpinned(baseOrd)
}

// IsDeltaDocShadowed reports whether (deltaIdx, localOrd) is shadowed without atomic pinning.
func (p PinnedStack) IsDeltaDocShadowed(deltaIdx int, localOrd uint32) bool {
	return p.st.isDeltaDocShadowedPinned(deltaIdx, localOrd)
}

// LookupExternalID resolves extHash without atomic pinning.
func (p PinnedStack) LookupExternalID(extHash uint64) (int, uint32, bool) {
	return p.st.lookupExternalIDPinned(extHash)
}

// IsExternalIDTombstoned reports whether extHash is tombstoned without atomic pinning.
func (p PinnedStack) IsExternalIDTombstoned(extHash uint64) bool {
	return p.st.isExternalIDTombstonedPinned(extHash)
}

// IsBaseExternalIDShadowed reports whether base extHash is shadowed without atomic pinning.
func (p PinnedStack) IsBaseExternalIDShadowed(extHash uint64) bool {
	if _, _, ok := p.st.lookupExternalIDPinned(extHash); ok {
		return true
	}
	return p.st.isExternalIDTombstonedPinned(extHash)
}

// DocCount returns the number of documents in Section 2.
func (p PinnedSegment) DocCount() uint32 { return p.seg.header.DocCount }

// VectorCount returns the number of vectors in Section 4.
func (p PinnedSegment) VectorCount() uint32 { return p.seg.header.VectorCount }

// DeltaSeq returns the segment's delta sequence number.
func (p PinnedSegment) DeltaSeq() uint64 { return p.seg.header.DeltaSeq }

// IsDocShadowed reports whether localOrd is shadowed without atomic pinning.
func (p PinnedSegment) IsDocShadowed(localOrd uint32) bool {
	if len(p.shadowMask) == 0 {
		return false
	}
	return (p.shadowMask[localOrd>>6] & (uint64(1) << (localOrd & 63))) != 0
}

// Doc returns the DeltaDoc record at localOrd without atomic pinning.
func (p PinnedSegment) Doc(localOrd uint32) (DeltaDoc, bool) {
	if localOrd >= p.seg.header.DocCount {
		return DeltaDoc{}, false
	}
	return p.seg.docPinned(localOrd), true
}

// VectorOwnerLocalOrd returns the localOrd owning vecIdx without atomic pinning.
func (p PinnedSegment) VectorOwnerLocalOrd(vecIdx uint32) (uint32, bool) {
	if vecIdx >= p.seg.vecInfo.VectorCount {
		return 0, false
	}
	off := int(vecIdx) * 4
	return binary.LittleEndian.Uint32(p.seg.vecToLocalRaw[off : off+4]), true
}

// VectorSQ8 returns zero-copy SQ8 codes and affine params for vecIdx without atomic pinning.
func (p PinnedSegment) VectorSQ8(vecIdx uint32) (codes []uint8, minVal, scale float32, ok bool) {
	return p.seg.vectorSQ8Pinned(vecIdx)
}

// VectorFloat32Into decodes or dequantizes vecIdx into dst without atomic pinning.
func (p PinnedSegment) VectorFloat32Into(vecIdx uint32, dst []float32) ([]float32, bool) {
	return p.seg.vectorFloat32IntoPinned(vecIdx, dst)
}
