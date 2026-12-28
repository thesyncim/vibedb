package delta

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

// OpenStack opens 0..N VDELTA01 delta segment files in ascending DeltaSeq
// order, enforces matching BaseGen, strictly monotonic DeltaSeq, cross-segment
// vector schema and SourceTag consistency, disjoint base ordinal shadows, and
// builds the unified merged shadow mask and lookup indices.
//
// If opening or validation fails at any segment, all previously opened segments
// are closed before returning the error.
func OpenStack(paths []string, opts ...OpenOption) (*DeltaStack, error) {
	cfg := resolveOpenConfig(opts)

	segs := make([]*Segment, 0, len(paths))
	for i, path := range paths {
		seg, err := Open(path, opts...)
		if err != nil {
			closeSegments(segs)
			return nil, fmt.Errorf("delta: open stack segment[%d] (%q): %w", i, path, err)
		}
		segs = append(segs, seg)
	}

	return finishOpenStack(segs, cfg)
}

// OpenStackBytes opens 0..N in-memory VDELTA01 delta images in ascending
// DeltaSeq order, enforcing the same invariants as OpenStack.
func OpenStackBytes(blobs [][]byte, opts ...OpenOption) (*DeltaStack, error) {
	cfg := resolveOpenConfig(opts)

	segs := make([]*Segment, 0, len(blobs))
	for i, data := range blobs {
		seg, err := OpenBytes(data, opts...)
		if err != nil {
			closeSegments(segs)
			return nil, fmt.Errorf("delta: open stack blob[%d]: %w", i, err)
		}
		segs = append(segs, seg)
	}

	return finishOpenStack(segs, cfg)
}

func closeSegments(segs []*Segment) {
	for _, seg := range segs {
		_ = seg.Close()
	}
}

// finishOpenStack transfers ownership of segs to the stack only on success.
func finishOpenStack(segs []*Segment, cfg openConfig) (*DeltaStack, error) {
	st, err := buildStack(segs, cfg)
	if err != nil {
		closeSegments(segs)
	}
	return st, err
}

func newEmptyStack(baseGen uint64) *DeltaStack {
	return &DeltaStack{
		drainCh: make(chan struct{}),
		baseGen: baseGen,
	}
}

func buildStack(segs []*Segment, cfg openConfig) (*DeltaStack, error) {
	if len(segs) == 0 {
		return newEmptyStack(cfg.expectedBaseGen), nil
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
	var liveMap corpusio.U64Table[liveRef]
	var tombstonedSet corpusio.U64Set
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
				if tombstonedSet.Has(extID) {
					return fmt.Errorf("%w: segment[%d] redundantly tombstones already-tombstoned external ID 0x%016x without intervening resurrection",
						ErrInvalidStack, deltaIdx, extID)
				}
				if prev, exists := liveMap.Get(extID); exists {
					markDeltaShadowed(prev.deltaIdx, prev.localOrd)
					st.liveDocCount--
					st.liveTokens -= uint64(prev.tokenCount)
					liveMap.Delete(extID)
				}
				tombstonedSet.Add(extID)
			}

			// Step B: Apply this delta's documents (shadowing earlier deltas, and
			// resurrecting any previously tombstoned ExternalID).
			docCount := seg.header.DocCount
			for localOrd := uint32(0); localOrd < docCount; localOrd++ {
				d := seg.docPinned(localOrd)
				if prev, exists := liveMap.Get(d.ExternalID); exists {
					markDeltaShadowed(prev.deltaIdx, prev.localOrd)
					st.liveDocCount--
					st.liveTokens -= uint64(prev.tokenCount)
				}
				tombstonedSet.Delete(d.ExternalID)
				liveMap.Put(d.ExternalID, liveRef{
					deltaIdx:      uint32(deltaIdx),
					localOrd:      localOrd,
					globalOrdinal: d.GlobalOrdinal,
					tokenCount:    d.TokenCount,
				})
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
	if liveMap.Len() > 0 {
		liveGlobalOrds := make([]uint32, 0, liveMap.Len())
		var colErr error
		liveMap.Range(func(_ uint64, ref liveRef) bool {
			if st.isBaseShadowedUnpinned(ref.globalOrdinal) {
				colErr = fmt.Errorf("%w: live delta global ordinal %d collides with shadowed base ordinal", ErrInvalidStack, ref.globalOrdinal)
				return false
			}
			liveGlobalOrds = append(liveGlobalOrds, ref.globalOrdinal)
			return true
		})
		if colErr != nil {
			return nil, colErr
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
	if liveMap.Len() > 0 {
		capSlots := nextPowerOfTwo64(uint64(liveMap.Len()) * 2)
		if capSlots < 8 {
			capSlots = 8
		}
		if capSlots > uint64(math.MaxInt)/16 {
			return nil, fmt.Errorf("%w: live external ID table exceeds platform limit", ErrTooLarge)
		}
		tbl := make([]liveExtSlot, int(capSlots))
		mask := capSlots - 1
		seed := processHashSeed ^ fmix64(baseGen) ^ fmix64(prevSeq^0x9e3779b97f4a7c15)
		liveMap.Range(func(extID uint64, ref liveRef) bool {
			slot := fmix64(extID^seed) & mask
			for tbl[slot].deltaIdxPlus1 != 0 {
				slot = (slot + 1) & mask
			}
			tbl[slot] = liveExtSlot{
				extID:         extID,
				deltaIdxPlus1: ref.deltaIdx + 1,
				localOrd:      ref.localOrd,
			}
			return true
		})
		st.liveExtTable = tbl
		st.liveExtMask = mask
		st.liveExtSeed = seed
	}

	// 4. Freeze sorted tombstoned ExternalIDs slice.
	if tombstonedSet.Len() > 0 {
		tomb := tombstonedSet.AppendTo(make([]uint64, 0, tombstonedSet.Len()))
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
					p := newPostingCursor()
					for range df {
						if !p.nextSmall(raw) && !p.nextLarge(raw) {
							break
						}
						if mask[p.ord>>6]&(uint64(1)<<(p.ord&63)) != 0 {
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
