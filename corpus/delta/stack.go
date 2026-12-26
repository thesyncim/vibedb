package delta

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const stackClosedBit int64 = 1 << 62

// processHashSeed is initialized once per process from crypto/rand so the
// open-addressed live ExternalID lookup table cannot be attacked with
// predictable collision chains derived from BaseGen or DeltaSeq.
var processHashSeed = initProcessHashSeed()

func initProcessHashSeed() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		if s := binary.LittleEndian.Uint64(b[:]); s != 0 {
			return s
		}
	}
	return 0x517cc1b727220a95
}

type liveExtSlot struct {
	extID         uint64
	deltaIdxPlus1 uint32
	localOrd      uint32
}

type overwrittenTermEntry struct {
	off    uint32
	length uint32
	count  uint32
}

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

// DeltaStack presents a unified, read-only stacked view over 0..N immutable
// VDELTA01 segments belonging to the same BaseGen in strictly ascending
// DeltaSeq order.
//
// Semantics:
//   - Base shadow ordinals must be disjoint across stacked deltas (shadowing
//     the same base ordinal in two deltas fails with ErrInvalidStack so
//     Section 5 shadowed-DF deltas cannot double-subtract).
//   - Latest delta wins for ExternalID resolution: a newer delta adding or
//     tombstoning an ExternalID shadows any earlier delta document carrying
//     the same ExternalID. Redundant re-tombstoning without an intervening
//     resurrection fails with ErrInvalidStack.
//   - Live delta documents have globally unique GlobalOrdinals disjoint from
//     the merged base shadow mask.
//   - Every query method runs with 0 allocs/op and pins the stack lock-free so
//     concurrent Close drains in-flight readers cleanly before closing segments.
//   - Direct unguarded query methods do not install debug.SetPanicOnFault; wrap
//     reads in DeltaStack.WithFaultGuard to convert post-open OS memory faults
//     (SIGBUS on externally truncated mappings) into ErrFault.
type DeltaStack struct {
	mu       sync.Mutex
	pinState atomic.Int64
	drainCh  chan struct{}
	closed   bool

	baseGen  uint64
	segments []*Segment

	// Merged base ordinal shadow mask.
	shadowedBaseCount uint64
	baseMaskBaseWord  uint32
	baseMaskWords     []uint64 // dense O(1) bitset when span <= maxDenseBitsetWords
	baseMaskSparse    []uint32 // sorted fallback when span > maxDenseBitsetWords

	// Per-delta shadowed local ordinal bitsets (nil for segments with 0 shadowed docs).
	deltaShadowMasks [][]uint64

	// Live ExternalID open-addressed lookup table (latest delta wins, 0 allocs/op).
	liveExtTable []liveExtSlot
	liveExtMask  uint64
	liveExtSeed  uint64
	liveDocCount uint64
	liveTokens   uint64

	// Sorted ExternalIDs currently tombstoned (not live in any delta).
	tombstonedExtIDs []uint64

	// Exact count of shadowed earlier-delta postings per term so TermDFDelta
	// stays O(N log V) and 0 allocs/op without scanning posting lists on query.
	overwrittenEntries []overwrittenTermEntry
	overwrittenBlob    []byte
}

// OpenStack opens 0..N VDELTA01 delta segment files in ascending DeltaSeq
// order, enforces matching BaseGen, strictly monotonic DeltaSeq, cross-segment
// vector schema and SourceTag consistency, disjoint base ordinal shadows, and
// builds the unified merged shadow mask and lookup indices.
//
// If opening or validation fails at any segment, all previously opened segments
// are closed before returning the error.
func OpenStack(paths []string, opts ...OpenOption) (*DeltaStack, error) {
	cfg := defaultOpenConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if len(paths) == 0 {
		var baseGen uint64
		if cfg.checkBaseGen {
			baseGen = cfg.expectedBaseGen
		}
		return newEmptyStack(baseGen), nil
	}

	segs := make([]*Segment, 0, len(paths))
	closeAll := func() {
		for _, s := range segs {
			_ = s.Close()
		}
	}

	for i, path := range paths {
		seg, err := Open(path, opts...)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("delta: open stack segment[%d] (%q): %w", i, path, err)
		}
		segs = append(segs, seg)
	}

	st, err := buildStack(segs, cfg)
	if err != nil {
		closeAll()
		return nil, err
	}
	return st, nil
}

// OpenStackBytes opens 0..N in-memory VDELTA01 delta images in ascending
// DeltaSeq order, enforcing the same invariants as OpenStack.
func OpenStackBytes(blobs [][]byte, opts ...OpenOption) (*DeltaStack, error) {
	cfg := defaultOpenConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if len(blobs) == 0 {
		var baseGen uint64
		if cfg.checkBaseGen {
			baseGen = cfg.expectedBaseGen
		}
		return newEmptyStack(baseGen), nil
	}

	segs := make([]*Segment, 0, len(blobs))
	closeAll := func() {
		for _, s := range segs {
			_ = s.Close()
		}
	}

	for i, data := range blobs {
		seg, err := OpenBytes(data, opts...)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("delta: open stack blob[%d]: %w", i, err)
		}
		segs = append(segs, seg)
	}

	st, err := buildStack(segs, cfg)
	if err != nil {
		closeAll()
		return nil, err
	}
	return st, nil
}

func newEmptyStack(baseGen uint64) *DeltaStack {
	return &DeltaStack{
		drainCh: make(chan struct{}),
		baseGen: baseGen,
	}
}

func buildStack(segs []*Segment, cfg openConfig) (*DeltaStack, error) {
	if len(segs) == 0 {
		return newEmptyStack(0), nil
	}
	if uint64(len(segs)) >= math.MaxUint32 {
		return nil, fmt.Errorf("%w: stack segment count exceeds uint32", ErrTooLarge)
	}

	baseGen := segs[0].BaseGen()
	prevSeq := segs[0].DeltaSeq()
	firstTag := segs[0].SourceTag()

	var (
		hasVecSchema  bool
		wantQuantKind QuantKind
		wantVecDim    uint16
		totalRawDocs  uint64
		sumMaxShadDF  uint64
	)

	for i, seg := range segs {
		if i > 0 {
			if seg.BaseGen() != baseGen {
				return nil, fmt.Errorf("%w: %w: segment[%d] base_gen %d != segment[0] base_gen %d",
					ErrInvalidStack, ErrBaseGenMismatch, i, seg.BaseGen(), baseGen)
			}
			curSeq := seg.DeltaSeq()
			if curSeq <= prevSeq {
				return nil, fmt.Errorf("%w: %w: segment[%d] delta_seq %d <= previous %d",
					ErrInvalidStack, ErrInvalidDeltaSeq, i, curSeq, prevSeq)
			}
			prevSeq = curSeq
			if !cfg.allowMixedSourceTags && seg.SourceTag() != firstTag {
				return nil, fmt.Errorf("%w: %w: segment[%d] source_tag %q != segment[0] source_tag %q",
					ErrInvalidStack, ErrSourceTagMismatch, i, seg.SourceTag(), firstTag)
			}
		}

		// Cross-segment vector schema consistency for segments that configure vectors.
		hdr := seg.Header()
		if hdr.QuantKind != QuantNone {
			if !hasVecSchema {
				hasVecSchema = true
				wantQuantKind = hdr.QuantKind
				wantVecDim = hdr.VectorDim
			} else {
				if hdr.VectorDim != wantVecDim {
					return nil, fmt.Errorf("%w: %w: segment[%d] vector_dim %d != %d",
						ErrInvalidStack, ErrVectorDimMismatch, i, hdr.VectorDim, wantVecDim)
				}
				if hdr.QuantKind != wantQuantKind {
					return nil, fmt.Errorf("%w: segment[%d] quant_kind %s != %s",
						ErrInvalidStack, i, hdr.QuantKind, wantQuantKind)
				}
			}
		}

		// Pre-verify TermDFDelta cannot overflow uint32 across stacked deltas.
		totalRawDocs += uint64(hdr.DocCount)
		if totalRawDocs > math.MaxUint32 {
			return nil, fmt.Errorf("%w: stacked document count %d exceeds uint32", ErrTooLarge, totalRawDocs)
		}
		if seg.ShadowedTermDFCount() > 0 {
			var segMaxDF uint32
			if err := seg.runGuarded(func() error {
				for k := uint32(0); k < seg.shadowedDFCount; k++ {
					off := int(k) * int(shadowedDFEntrySize)
					df := binary.LittleEndian.Uint32(seg.shadowedDFTable[off+8 : off+12])
					if df > segMaxDF {
						segMaxDF = df
					}
				}
				return nil
			}); err != nil {
				return nil, err
			}
			sumMaxShadDF += uint64(segMaxDF)
			if sumMaxShadDF > math.MaxUint32 {
				return nil, fmt.Errorf("%w: stacked shadowed term DF sum exceeds uint32", ErrTooLarge)
			}
		}
	}

	st := &DeltaStack{
		drainCh:          make(chan struct{}),
		baseGen:          baseGen,
		segments:         segs,
		deltaShadowMasks: make([][]uint64, len(segs)),
	}

	// 1. Build unified merged base shadow mask and reject duplicate shadowing
	// of the same base ordinal across deltas so Section 5 shadowed DF cannot
	// double-subtract base document frequencies.
	var totalBaseHint uint64
	for _, seg := range segs {
		totalBaseHint += uint64(seg.ShadowedBaseCount())
	}
	if totalBaseHint > 0 {
		if totalBaseHint > uint64(math.MaxInt)/4 {
			return nil, fmt.Errorf("%w: merged base shadow count exceeds platform limit", ErrTooLarge)
		}
		allBase := make([]uint32, 0, int(totalBaseHint))
		for _, seg := range segs {
			if err := seg.runGuarded(func() error {
				for i := uint32(0); i < seg.shadowBaseCount; i++ {
					off := int(i) * 4
					allBase = append(allBase, binary.LittleEndian.Uint32(seg.shadowOrdsBytes[off:off+4]))
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
		slices.Sort(allBase)
		for i := 1; i < len(allBase); i++ {
			if allBase[i] == allBase[i-1] {
				return nil, fmt.Errorf("%w: base ordinal %d shadowed by more than one delta", ErrInvalidStack, allBase[i])
			}
		}
		st.shadowedBaseCount = uint64(len(allBase))

		minW := allBase[0] >> 6
		maxW := allBase[len(allBase)-1] >> 6
		spanWords := uint64(maxW) - uint64(minW) + 1
		if spanWords <= maxDenseBitsetWords {
			words := make([]uint64, int(spanWords))
			for _, ord := range allBase {
				words[int((ord>>6)-minW)] |= uint64(1) << (ord & 63)
			}
			st.baseMaskBaseWord = minW
			st.baseMaskWords = words
		} else {
			st.baseMaskSparse = allBase
		}
	}

	// 2. Fold ExternalIDs oldest-to-newest: latest delta wins for both updates
	// and tombstones, shadowing superseded earlier-delta documents. Reject
	// redundant re-tombstoning without an intervening resurrection.
	type liveRef struct {
		deltaIdx      uint32
		localOrd      uint32
		globalOrdinal uint32
		tokenCount    uint32
	}
	liveMap := make(map[uint64]liveRef)
	tombstonedSet := make(map[uint64]struct{})
	var shadowedEarlierCount uint64

	markDeltaShadowed := func(deltaIdx, localOrd uint32) {
		mask := st.deltaShadowMasks[deltaIdx]
		if mask == nil {
			nWords := int((uint64(segs[deltaIdx].DocCount()) + 63) >> 6)
			mask = make([]uint64, nWords)
			st.deltaShadowMasks[deltaIdx] = mask
		}
		wIdx := int(localOrd >> 6)
		bit := uint64(1) << (localOrd & 63)
		if mask[wIdx]&bit == 0 {
			mask[wIdx] |= bit
			shadowedEarlierCount++
		}
	}

	for deltaIdx, seg := range segs {
		if err := seg.runGuarded(func() error {
			// Step A: Apply this delta's tombstoned ExternalIDs against earlier deltas.
			for i := uint32(0); i < seg.extTombstoneCount; i++ {
				off := int(i) * 8
				extID := binary.LittleEndian.Uint64(seg.extTombBytes[off : off+8])
				if _, alreadyTomb := tombstonedSet[extID]; alreadyTomb {
					return fmt.Errorf("%w: segment[%d] redundantly tombstones already-tombstoned external ID 0x%016x without intervening resurrection",
						ErrInvalidStack, deltaIdx, extID)
				}
				if prev, exists := liveMap[extID]; exists {
					markDeltaShadowed(prev.deltaIdx, prev.localOrd)
					st.liveDocCount--
					st.liveTokens -= uint64(prev.tokenCount)
					delete(liveMap, extID)
				}
				tombstonedSet[extID] = struct{}{}
			}

			// Step B: Apply this delta's documents (shadowing earlier deltas, and
			// resurrecting any previously tombstoned ExternalID).
			docCount := seg.header.DocCount
			for localOrd := uint32(0); localOrd < docCount; localOrd++ {
				d := seg.docPinned(localOrd)
				if prev, exists := liveMap[d.ExternalID]; exists {
					markDeltaShadowed(prev.deltaIdx, prev.localOrd)
					st.liveDocCount--
					st.liveTokens -= uint64(prev.tokenCount)
				}
				delete(tombstonedSet, d.ExternalID)
				liveMap[d.ExternalID] = liveRef{
					deltaIdx:      uint32(deltaIdx),
					localOrd:      localOrd,
					globalOrdinal: d.GlobalOrdinal,
					tokenCount:    d.TokenCount,
				}
				st.liveDocCount++
				newTokens, carry := bits.Add64(st.liveTokens, uint64(d.TokenCount), 0)
				if carry != 0 {
					return fmt.Errorf("%w: live token count overflows uint64", ErrTooLarge)
				}
				st.liveTokens = newTokens
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}

	// Verify GlobalOrdinal uniqueness across all live delta documents and
	// disjointness against the merged base shadow mask using a pointer-free slice.
	if len(liveMap) > 0 {
		liveGlobalOrds := make([]uint32, 0, len(liveMap))
		for _, ref := range liveMap {
			if st.isBaseShadowedUnpinned(ref.globalOrdinal) {
				return nil, fmt.Errorf("%w: live delta global ordinal %d collides with shadowed base ordinal", ErrInvalidStack, ref.globalOrdinal)
			}
			liveGlobalOrds = append(liveGlobalOrds, ref.globalOrdinal)
		}
		slices.Sort(liveGlobalOrds)
		for i := 1; i < len(liveGlobalOrds); i++ {
			if liveGlobalOrds[i] == liveGlobalOrds[i-1] {
				return nil, fmt.Errorf("%w: duplicate live global ordinal %d across stacked deltas", ErrInvalidStack, liveGlobalOrds[i])
			}
		}
	}

	// 3. Freeze flat zero-pointer open-addressed hash table for live ExternalIDs
	// seeded with a per-process cryptographic random seed.
	if len(liveMap) > 0 {
		capSlots := nextPowerOfTwo64(uint64(len(liveMap)) * 2)
		if capSlots < 8 {
			capSlots = 8
		}
		if capSlots > uint64(math.MaxInt)/16 {
			return nil, fmt.Errorf("%w: live external ID table exceeds platform limit", ErrTooLarge)
		}
		tbl := make([]liveExtSlot, int(capSlots))
		mask := capSlots - 1
		seed := processHashSeed ^ fmix64(baseGen) ^ fmix64(prevSeq^0x9e3779b97f4a7c15)
		for extID, ref := range liveMap {
			slot := fmix64(extID^seed) & mask
			for tbl[slot].deltaIdxPlus1 != 0 {
				slot = (slot + 1) & mask
			}
			tbl[slot] = liveExtSlot{
				extID:         extID,
				deltaIdxPlus1: ref.deltaIdx + 1,
				localOrd:      ref.localOrd,
			}
		}
		st.liveExtTable = tbl
		st.liveExtMask = mask
		st.liveExtSeed = seed
	}

	// 4. Freeze sorted tombstoned ExternalIDs slice.
	if len(tombstonedSet) > 0 {
		tomb := make([]uint64, 0, len(tombstonedSet))
		for id := range tombstonedSet {
			tomb = append(tomb, id)
		}
		slices.Sort(tomb)
		st.tombstonedExtIDs = tomb
	}

	// 5. If any earlier-delta documents were shadowed, precompute exact per-term
	// shadowed-delta-doc DF adjustments so TermDFDelta stays O(N log V) and 0 allocs/op.
	if shadowedEarlierCount > 0 {
		var overwritten bytemap.Table[uint64]
		for deltaIdx, seg := range segs {
			mask := st.deltaShadowMasks[deltaIdx]
			if len(mask) == 0 {
				continue
			}
			if err := seg.runGuarded(func() error {
				nTerms := seg.termCount
				for tIdx := uint32(0); tIdx < nTerms; tIdx++ {
					termBytes, _ := seg.termEntryPinned(tIdx)
					raw, df, found := seg.postingSliceByIdxPinned(tIdx)
					if !found {
						continue
					}
					var shadowedInTerm uint64
					pos := 0
					var prev uint32
					for p := uint32(0); p < df; p++ {
						var deltaOrd uint64
						if pos >= len(raw) {
							break
						}
						if b0 := raw[pos]; b0 < 0x80 {
							deltaOrd = uint64(b0)
							pos++
						} else {
							var n int
							deltaOrd, n = binary.Uvarint(raw[pos:])
							if n <= 0 {
								break
							}
							pos += n
						}
						var localOrd uint32
						if p == 0 {
							localOrd = uint32(deltaOrd)
						} else {
							localOrd = prev + 1 + uint32(deltaOrd)
						}
						prev = localOrd
						if pos >= len(raw) {
							break
						}
						if raw[pos] < 0x80 {
							pos++
						} else {
							_, n := binary.Uvarint(raw[pos:])
							if n <= 0 {
								break
							}
							pos += n
						}
						if mask[localOrd>>6]&(uint64(1)<<(localOrd&63)) != 0 {
							shadowedInTerm++
						}
					}
					if shadowedInTerm > 0 {
						if pCount, ok := overwritten.GetPtr(termBytes); ok {
							nextCount := *pCount + shadowedInTerm
							if nextCount > math.MaxUint32 {
								return fmt.Errorf("%w: overwritten term DF overflow for %q", ErrTooLarge, termBytes)
							}
							*pCount = nextCount
						} else {
							if shadowedInTerm > math.MaxUint32 {
								return fmt.Errorf("%w: overwritten term DF overflow for %q", ErrTooLarge, termBytes)
							}
							overwritten.Put(termBytes, shadowedInTerm)
						}
					}
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
		if nOver := overwritten.Len(); nOver > 0 {
			type overItem struct {
				term  []byte
				count uint32
			}
			terms := make([]overItem, 0, nOver)
			var totalBytes uint64
			overwritten.Iterate(func(term []byte, count uint64) bool {
				terms = append(terms, overItem{term: term, count: uint32(count)})
				totalBytes += uint64(len(term))
				return true
			})
			if totalBytes > math.MaxUint32 || totalBytes > uint64(math.MaxInt) {
				return nil, fmt.Errorf("%w: overwritten term table exceeds platform limit", ErrTooLarge)
			}
			slices.SortFunc(terms, func(a, b overItem) int {
				return bytes.Compare(a.term, b.term)
			})
			entries := make([]overwrittenTermEntry, len(terms))
			blob := make([]byte, 0, int(totalBytes))
			for i, it := range terms {
				entries[i] = overwrittenTermEntry{
					off:    uint32(len(blob)),
					length: uint32(len(it.term)),
					count:  it.count,
				}
				blob = append(blob, it.term...)
			}
			st.overwrittenEntries = entries
			st.overwrittenBlob = blob
		}
	}

	return st, nil
}

func (st *DeltaStack) pin() bool {
	if st == nil {
		return false
	}
	for {
		cur := st.pinState.Load()
		if cur&stackClosedBit != 0 {
			return false
		}
		if st.pinState.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (st *DeltaStack) unpin() {
	if st == nil {
		return
	}
	for {
		cur := st.pinState.Load()
		if cur&^stackClosedBit == 0 {
			panic("delta: unbalanced DeltaStack.unpin")
		}
		next := cur - 1
		if st.pinState.CompareAndSwap(cur, next) {
			if next == stackClosedBit && st.drainCh != nil {
				close(st.drainCh)
			}
			return
		}
	}
}

// WithFaultGuard pins st and nests region-scoped debug.SetPanicOnFault(true)
// guards over every segment's mapped region, converting any OS memory fault
// (such as SIGBUS on an externally truncated delta file) inside any owned
// segment mapping into ErrFault while re-panicking out-of-region faults and
// ordinary Go panics untouched.
//
// Callers must not invoke Close synchronously inside fn (deadlock hazard).
// All non-fault DeltaStack read calls executed inside fn retain 0 allocs/op,
// and WithFaultGuard itself runs at 0 allocs/op for stacks up to 4 segments
// (falling back to recursive nesting for larger stacks).
func (st *DeltaStack) WithFaultGuard(fn func() error) error {
	if !st.pin() {
		return ErrClosed
	}
	defer st.unpin()
	if fn == nil {
		return nil
	}
	segs := st.segments
	switch len(segs) {
	case 0:
		return fn()
	case 1:
		r0 := segs[0].region
		if r0 == nil {
			return ErrClosed
		}
		return mapStoreIOErr(storeio.WithPanicOnFaultRegion(r0, fn))
	case 2:
		r0, r1 := segs[0].region, segs[1].region
		if r0 == nil || r1 == nil {
			return ErrClosed
		}
		return mapStoreIOErr(storeio.WithPanicOnFaultRegion(r0, func() error {
			return storeio.WithPanicOnFaultRegion(r1, fn)
		}))
	case 3:
		r0, r1, r2 := segs[0].region, segs[1].region, segs[2].region
		if r0 == nil || r1 == nil || r2 == nil {
			return ErrClosed
		}
		return mapStoreIOErr(storeio.WithPanicOnFaultRegion(r0, func() error {
			return storeio.WithPanicOnFaultRegion(r1, func() error {
				return storeio.WithPanicOnFaultRegion(r2, fn)
			})
		}))
	case 4:
		r0, r1, r2, r3 := segs[0].region, segs[1].region, segs[2].region, segs[3].region
		if r0 == nil || r1 == nil || r2 == nil || r3 == nil {
			return ErrClosed
		}
		return mapStoreIOErr(storeio.WithPanicOnFaultRegion(r0, func() error {
			return storeio.WithPanicOnFaultRegion(r1, func() error {
				return storeio.WithPanicOnFaultRegion(r2, func() error {
					return storeio.WithPanicOnFaultRegion(r3, fn)
				})
			})
		}))
	default:
		return st.runFaultGuarded(0, fn)
	}
}

func (st *DeltaStack) runFaultGuarded(idx int, fn func() error) error {
	seg := st.segments[idx]
	if seg == nil || seg.region == nil {
		return ErrClosed
	}
	if idx+1 == len(st.segments) {
		return mapStoreIOErr(storeio.WithPanicOnFaultRegion(seg.region, fn))
	}
	return mapStoreIOErr(storeio.WithPanicOnFaultRegion(seg.region, func() error {
		return st.runFaultGuarded(idx+1, fn)
	}))
}

// Close marks st closed, waits for all in-flight pinned readers to finish, and
// closes every underlying Segment. Close is idempotent and concurrency-safe.
func (st *DeltaStack) Close() error {
	if st == nil {
		return nil
	}
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return nil
	}
	var waitDrain bool
	for {
		cur := st.pinState.Load()
		if cur&stackClosedBit != 0 {
			waitDrain = (cur &^ stackClosedBit) != 0
			break
		}
		next := cur | stackClosedBit
		if st.pinState.CompareAndSwap(cur, next) {
			waitDrain = cur != 0
			if !waitDrain && st.drainCh != nil {
				close(st.drainCh)
			}
			break
		}
	}
	st.mu.Unlock()

	if waitDrain && st.drainCh != nil {
		<-st.drainCh
	}

	st.mu.Lock()
	defer st.mu.Unlock()
	if st.closed {
		return nil
	}
	st.closed = true

	var errs []error
	for _, seg := range st.segments {
		if err := seg.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Closed reports whether st is nil or has been closed.
func (st *DeltaStack) Closed() bool {
	return st == nil || (st.pinState.Load()&stackClosedBit) != 0
}

// Len returns the number of stacked delta segments.
func (st *DeltaStack) Len() int {
	if st == nil {
		return 0
	}
	return len(st.segments)
}

// BaseGen returns the common base generation of the stack (0 if empty).
func (st *DeltaStack) BaseGen() uint64 {
	if st == nil {
		return 0
	}
	return st.baseGen
}

// Segment returns a non-closable read-only SegmentView for the deltaIdx-th
// stacked delta segment, or (SegmentView{}, false) if deltaIdx is out of
// bounds or st is closed. Zero allocations.
func (st *DeltaStack) Segment(deltaIdx int) (SegmentView, bool) {
	if st == nil || st.Closed() || deltaIdx < 0 || deltaIdx >= len(st.segments) {
		return SegmentView{}, false
	}
	return SegmentView{seg: st.segments[deltaIdx]}, true
}

// LiveDeltaDocCount returns the exact number of non-shadowed documents across
// all stacked delta segments.
func (st *DeltaStack) LiveDeltaDocCount() uint64 {
	if st == nil {
		return 0
	}
	return st.liveDocCount
}

// LiveTotalTokens returns the exact sum of TokenCount across all live
// (non-shadowed) delta documents in the stack.
func (st *DeltaStack) LiveTotalTokens() uint64 {
	if st == nil {
		return 0
	}
	return st.liveTokens
}

// ShadowedBaseCount returns the exact number of disjoint base segment ordinals
// shadowed across all stacked deltas.
func (st *DeltaStack) ShadowedBaseCount() uint64 {
	if st == nil {
		return 0
	}
	return st.shadowedBaseCount
}

// IsBaseShadowed reports whether baseOrd is shadowed by any delta in the stack.
// Runs in O(1) with 0 allocs/op using the merged base shadow bitset (or O(log K)
// 0-alloc binary search for extreme sparse spans > 67M ordinals).
func (st *DeltaStack) IsBaseShadowed(baseOrd uint32) bool {
	if !st.pin() {
		return false
	}
	defer st.unpin()
	return st.isBaseShadowedUnpinned(baseOrd)
}

func (st *DeltaStack) isBaseShadowedUnpinned(baseOrd uint32) bool {
	if st.shadowedBaseCount == 0 {
		return false
	}
	if len(st.baseMaskWords) > 0 {
		w := baseOrd >> 6
		if w < st.baseMaskBaseWord {
			return false
		}
		idx := w - st.baseMaskBaseWord
		if uint64(idx) >= uint64(len(st.baseMaskWords)) {
			return false
		}
		return (st.baseMaskWords[idx] & (uint64(1) << (baseOrd & 63))) != 0
	}
	// Sparse fallback: binary search over sorted unique uint32 ordinals.
	ords := st.baseMaskSparse
	lo, hi := 0, len(ords)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if ords[mid] < baseOrd {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(ords) && ords[lo] == baseOrd
}

// IsDeltaDocShadowed reports whether document (deltaIdx, localOrd) has been
// superseded or tombstoned by a newer delta in the stack.
// Returns false if out of bounds or closed. Runs in O(1) with 0 allocs/op.
func (st *DeltaStack) IsDeltaDocShadowed(deltaIdx int, localOrd uint32) bool {
	if !st.pin() {
		return false
	}
	defer st.unpin()
	return st.isDeltaDocShadowedPinned(deltaIdx, localOrd)
}

func (st *DeltaStack) isDeltaDocShadowedPinned(deltaIdx int, localOrd uint32) bool {
	if deltaIdx < 0 || deltaIdx >= len(st.segments) {
		return false
	}
	if localOrd >= st.segments[deltaIdx].DocCount() {
		return false
	}
	mask := st.deltaShadowMasks[deltaIdx]
	if len(mask) == 0 {
		return false
	}
	return (mask[localOrd>>6] & (uint64(1) << (localOrd & 63))) != 0
}

// LookupExternalID resolves extHash to the live (deltaIdx, localOrd) under
// latest-delta-wins semantics. Returns (0, 0, false) if extHash is absent,
// tombstoned in a newer delta, or st is closed. Runs in O(1) with 0 allocs/op.
func (st *DeltaStack) LookupExternalID(extHash uint64) (deltaIdx int, localOrd uint32, found bool) {
	if !st.pin() {
		return 0, 0, false
	}
	defer st.unpin()
	return st.lookupExternalIDPinned(extHash)
}

func (st *DeltaStack) lookupExternalIDPinned(extHash uint64) (int, uint32, bool) {
	if len(st.liveExtTable) == 0 {
		return 0, 0, false
	}
	tbl := st.liveExtTable
	mask := st.liveExtMask
	slot := fmix64(extHash^st.liveExtSeed) & mask
	for {
		entry := tbl[slot]
		if entry.deltaIdxPlus1 == 0 {
			return 0, 0, false
		}
		if entry.extID == extHash {
			return int(entry.deltaIdxPlus1 - 1), entry.localOrd, true
		}
		slot = (slot + 1) & mask
	}
}

// IsExternalIDTombstoned reports whether extHash is currently tombstoned in the
// stack (tombstoned in some delta and not resurrected by a newer delta).
// Zero allocations.
func (st *DeltaStack) IsExternalIDTombstoned(extHash uint64) bool {
	if !st.pin() {
		return false
	}
	defer st.unpin()
	return st.isExternalIDTombstonedPinned(extHash)
}

func (st *DeltaStack) isExternalIDTombstonedPinned(extHash uint64) bool {
	ids := st.tombstonedExtIDs
	if len(ids) == 0 {
		return false
	}
	lo, hi := 0, len(ids)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if ids[mid] < extHash {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(ids) && ids[lo] == extHash
}

// IsBaseExternalIDShadowed reports whether a base document carrying extHash is
// shadowed by the stack (either tombstoned or superseded by a live delta doc).
// Zero allocations.
func (st *DeltaStack) IsBaseExternalIDShadowed(extHash uint64) bool {
	if !st.pin() {
		return false
	}
	defer st.unpin()
	if _, _, ok := st.lookupExternalIDPinned(extHash); ok {
		return true
	}
	return st.isExternalIDTombstonedPinned(extHash)
}

// Doc returns the DeltaDoc record for (deltaIdx, localOrd). Zero allocations.
// Wrap in DeltaStack.WithFaultGuard to recover OS memory faults as ErrFault.
func (st *DeltaStack) Doc(deltaIdx int, localOrd uint32) (DeltaDoc, bool) {
	if !st.pin() {
		return DeltaDoc{}, false
	}
	defer st.unpin()
	if deltaIdx < 0 || deltaIdx >= len(st.segments) {
		return DeltaDoc{}, false
	}
	return st.segments[deltaIdx].Doc(localOrd)
}

// DocPayloadInto copies the opaque payload bytes of (deltaIdx, localOrd) into
// dst, reusing dst's backing array with 0 allocs/op whenever cap(dst) >= PayloadLen.
// Wrap in DeltaStack.WithFaultGuard to recover OS memory faults as ErrFault.
func (st *DeltaStack) DocPayloadInto(deltaIdx int, localOrd uint32, dst []byte) ([]byte, bool) {
	if !st.pin() {
		return nil, false
	}
	defer st.unpin()
	if deltaIdx < 0 || deltaIdx >= len(st.segments) {
		return nil, false
	}
	return st.segments[deltaIdx].DocPayloadInto(localOrd, dst)
}

// DocPayloadSlice returns a zero-copy, read-only 3-index subslice (cap == len)
// of (deltaIdx, localOrd)'s payload bytes. Valid only while st remains open.
// Zero allocations. Wrap in DeltaStack.WithFaultGuard to recover OS memory
// faults as ErrFault.
func (st *DeltaStack) DocPayloadSlice(deltaIdx int, localOrd uint32) ([]byte, bool) {
	if !st.pin() {
		return nil, false
	}
	defer st.unpin()
	if deltaIdx < 0 || deltaIdx >= len(st.segments) {
		return nil, false
	}
	return st.segments[deltaIdx].DocPayloadSlice(localOrd)
}

// ForEachLivePosting iterates all live (non-shadowed) (deltaIdx, localOrd, tf)
// postings for term across all stacked deltas in ascending (deltaIdx, localOrd)
// order until exhausted or fn returns false. Runs with 0 allocs/op.
//
// Callers must not invoke Close synchronously inside fn (doing so deadlocks
// waiting for the active reader pin to drain). Wrap in DeltaStack.WithFaultGuard
// to recover OS memory faults as ErrFault.
func (st *DeltaStack) ForEachLivePosting(term string, fn func(deltaIdx int, localOrd uint32, tf uint32) bool) {
	if fn == nil || term == "" || !st.pin() {
		return
	}
	defer st.unpin()

	for deltaIdx, seg := range st.segments {
		if !st.visitSegmentLivePostings(deltaIdx, seg, term, fn) {
			return
		}
	}
}

func (st *DeltaStack) visitSegmentLivePostings(deltaIdx int, seg *Segment, term string, fn func(deltaIdx int, localOrd uint32, tf uint32) bool) bool {
	if seg == nil || seg.region == nil || seg.termCount == 0 {
		return true
	}
	if !seg.region.Pin() {
		return true
	}
	defer seg.region.Unpin()

	raw, df, found := seg.postingSlicePinned(term)
	if !found {
		return true
	}
	mask := st.deltaShadowMasks[deltaIdx]
	pos := 0
	var prev uint32
	for i := uint32(0); i < df; i++ {
		deltaOrd, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			break
		}
		pos += n
		var localOrd uint32
		if i == 0 {
			localOrd = uint32(deltaOrd)
		} else {
			localOrd = prev + 1 + uint32(deltaOrd)
		}
		prev = localOrd

		tfMinus1, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			break
		}
		pos += n
		if len(mask) > 0 && (mask[localOrd>>6]&(uint64(1)<<(localOrd&63))) != 0 {
			continue
		}
		if !fn(deltaIdx, localOrd, uint32(tfMinus1)+1) {
			return false
		}
	}
	return true
}

// TermDFDelta returns:
//   - added: the exact count of live (non-shadowed) delta documents across the
//     stack containing term (matching the count yielded by ForEachLivePosting),
//   - shadowed: the exact sum of Section 5 newly-shadowed base DF adjustments
//     across all deltas in the stack for term.
//
// Because OpenStack enforces disjoint shadowed base ordinals, rejects
// redundant re-tombstones without intervening resurrection, and validates
// uint32 summation bounds at open time, TermDFDelta never overflows or
// silently clamps. Callers whose base handles can overlap across deltas (for
// example base ordinal in one delta and external ID in another) may also
// recompute exact shadowed base DF directly against the base segment using the
// stack's merged base shadow mask.
//
// Runs in O(N log V) with 0 allocs/op. Wrap in DeltaStack.WithFaultGuard to
// recover OS memory faults as ErrFault.
func (st *DeltaStack) TermDFDelta(term string) (added uint32, shadowed uint32) {
	if term == "" || !st.pin() {
		return 0, 0
	}
	defer st.unpin()

	var rawAdded, sumShadowed uint64
	for _, seg := range st.segments {
		a, sh := segmentTermDFPair(seg, term)
		rawAdded += uint64(a)
		sumShadowed += uint64(sh)
	}
	overwritten := uint64(st.lookupOverwrittenTermDF(term))
	if rawAdded > overwritten {
		rawAdded -= overwritten
	} else {
		rawAdded = 0
	}
	return uint32(rawAdded), uint32(sumShadowed)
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
	s := p.seg
	if s.vecInfo.QuantKind != QuantSQ8 || vecIdx >= s.vecInfo.VectorCount {
		return nil, 0, 0, false
	}
	mOff := int(vecIdx) * int(sq8MetaEntrySize)
	minVal = math.Float32frombits(binary.LittleEndian.Uint32(s.vecSQ8MetaRaw[mOff : mOff+4]))
	scale = math.Float32frombits(binary.LittleEndian.Uint32(s.vecSQ8MetaRaw[mOff+4 : mOff+8]))
	stride := int(s.vecInfo.StrideBytes)
	dOff := int(vecIdx) * stride
	dEnd := dOff + stride
	return s.vecDataRaw[dOff:dEnd:dEnd], minVal, scale, true
}

// VectorFloat32Into decodes or dequantizes vecIdx into dst without atomic pinning.
func (p PinnedSegment) VectorFloat32Into(vecIdx uint32, dst []float32) ([]float32, bool) {
	s := p.seg
	if vecIdx >= s.vecInfo.VectorCount {
		return nil, false
	}
	dim := int(s.vecInfo.VectorDim)
	var out []float32
	if cap(dst) >= dim {
		out = dst[:dim]
	} else {
		out = make([]float32, dim)
	}
	switch s.vecInfo.QuantKind {
	case QuantFloat32:
		off := int(vecIdx) * int(s.vecInfo.StrideBytes)
		raw := s.vecDataRaw[off : off+dim*4]
		for i := 0; i < dim; i++ {
			out[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[i*4 : i*4+4]))
		}
		return out, true
	case QuantSQ8:
		mOff := int(vecIdx) * int(sq8MetaEntrySize)
		min64 := float64(math.Float32frombits(binary.LittleEndian.Uint32(s.vecSQ8MetaRaw[mOff : mOff+4])))
		scale64 := float64(math.Float32frombits(binary.LittleEndian.Uint32(s.vecSQ8MetaRaw[mOff+4 : mOff+8])))
		dOff := int(vecIdx) * dim
		codes := s.vecDataRaw[dOff : dOff+dim]
		for i := 0; i < dim; i++ {
			out[i] = float32(min64 + scale64*float64(codes[i]))
		}
		return out, true
	default:
		return nil, false
	}
}

func segmentTermDFPair(seg *Segment, term string) (uint32, uint32) {
	if seg == nil || seg.region == nil || !seg.region.Pin() {
		return 0, 0
	}
	defer seg.region.Unpin()
	return seg.termDFPinned(term), seg.shadowedTermDFPinned(term)
}

func segmentTermDFPairBytes(seg *Segment, term []byte) (uint32, uint32) {
	if seg == nil || seg.region == nil || !seg.region.Pin() {
		return 0, 0
	}
	defer seg.region.Unpin()
	return seg.termDFPinnedBytes(term), seg.shadowedTermDFPinnedBytes(term)
}

// TermDFDeltaBytes is identical to TermDFDelta but accepts a []byte term slice
// so callers holding byte-slab terms incur zero string allocations.
func (st *DeltaStack) TermDFDeltaBytes(term []byte) (added uint32, shadowed uint32) {
	if len(term) == 0 || !st.pin() {
		return 0, 0
	}
	defer st.unpin()

	var rawAdded, sumShadowed uint64
	for _, seg := range st.segments {
		a, sh := segmentTermDFPairBytes(seg, term)
		rawAdded += uint64(a)
		sumShadowed += uint64(sh)
	}
	overwritten := uint64(st.lookupOverwrittenTermDFBytes(term))
	if rawAdded > overwritten {
		rawAdded -= overwritten
	} else {
		rawAdded = 0
	}
	return uint32(rawAdded), uint32(sumShadowed)
}

func (st *DeltaStack) lookupOverwrittenTermDFBytes(term []byte) uint32 {
	entries := st.overwrittenEntries
	if len(entries) == 0 {
		return 0
	}
	blob := st.overwrittenBlob
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		e := entries[mid]
		if bytes.Compare(blob[e.off:e.off+e.length], term) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(entries) {
		return 0
	}
	e := entries[lo]
	if !bytes.Equal(blob[e.off:e.off+e.length], term) {
		return 0
	}
	return e.count
}

func (st *DeltaStack) lookupOverwrittenTermDF(term string) uint32 {
	entries := st.overwrittenEntries
	if len(entries) == 0 {
		return 0
	}
	blob := st.overwrittenBlob
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		e := entries[mid]
		if compareBytesString(blob[e.off:e.off+e.length], term) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(entries) {
		return 0
	}
	e := entries[lo]
	if compareBytesString(blob[e.off:e.off+e.length], term) != 0 {
		return 0
	}
	return e.count
}

// ForEachShadowedBaseOrdinal iterates all shadowed base ordinals across the
// stack in strictly increasing order until exhausted or fn returns false.
// Callers must not invoke Close synchronously inside fn (deadlock hazard).
// Zero allocations.
func (st *DeltaStack) ForEachShadowedBaseOrdinal(fn func(baseOrd uint32) bool) {
	if fn == nil || !st.pin() {
		return
	}
	defer st.unpin()
	if st.shadowedBaseCount == 0 {
		return
	}
	if len(st.baseMaskWords) > 0 {
		baseWord := st.baseMaskBaseWord
		for i, w := range st.baseMaskWords {
			for w != 0 {
				tz := uint32(bits.TrailingZeros64(w))
				ord := ((baseWord + uint32(i)) << 6) | tz
				if !fn(ord) {
					return
				}
				w &= w - 1
			}
		}
		return
	}
	for _, ord := range st.baseMaskSparse {
		if !fn(ord) {
			return
		}
	}
}

// ForEachTombstonedExternalID iterates all currently tombstoned ExternalIDs
// across the stack (tombstoned and not resurrected by a newer delta) in strictly
// increasing order until exhausted or fn returns false. Callers must not invoke
// Close synchronously inside fn (deadlock hazard). Zero allocations.
func (st *DeltaStack) ForEachTombstonedExternalID(fn func(extHash uint64) bool) {
	if fn == nil || !st.pin() {
		return
	}
	defer st.unpin()
	for _, id := range st.tombstonedExtIDs {
		if !fn(id) {
			return
		}
	}
}

func fmix64(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

func nextPowerOfTwo64(n uint64) uint64 {
	if n <= 1 {
		return 1
	}
	if n > (uint64(1) << 63) {
		return uint64(1) << 63
	}
	return uint64(1) << bits.Len64(n-1)
}
