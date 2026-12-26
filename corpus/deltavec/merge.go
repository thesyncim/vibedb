package deltavec

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/corpus/delta"
)

// MergeBaseAndDeltaTopK merges candidate hits from the base vector index with
// hits from a DeltaStack search into a single owned, deduplicated,
// deterministically ranked top-K slice.
//
// Validation runs before any scratch allocation and output capacity is clamped
// to min(topK, len(baseHits)+len(deltaHits)) so large topK values (including
// math.MaxInt) never panic or OOM. For zero-allocation hot-path execution,
// retain a per-worker SearchScratch and call MergeBaseAndDeltaTopKInto instead.
func MergeBaseAndDeltaTopK(
	stack *delta.DeltaStack,
	baseHits []BaseHit,
	deltaHits []DeltaHit,
	metric Metric,
	topK int,
) ([]MergedHit, error) {
	var sc SearchScratch
	merged, err := MergeBaseAndDeltaTopKInto(stack, baseHits, deltaHits, metric, topK, &sc)
	if err != nil {
		return nil, err
	}
	if len(merged) == 0 {
		return nil, nil
	}
	out := make([]MergedHit, len(merged))
	copy(out, merged)
	return out, nil
}

// MergeBaseAndDeltaTopKInto merges candidate base hits with delta hits using
// caller-owned reusable scratch memory.
//
// Semantics:
//   - Fails closed with delta.ErrClosed if a non-nil stack is closed (checked
//     first, matching SearchInto). A nil stack is permitted for callers merging
//     without an active overlay.
//   - Fails closed with ErrInvalidQuery / ErrInvalidTopK on invalid metric or
//     topK < 1, and ErrInvalidInput on any NaN or +/-Inf input score.
//   - Executes all DeltaStack queries inside DeltaStack.WithFaultGuard so any
//     stack reads are pinned under a single consistent guard and OS memory
//     faults recover cleanly as delta.ErrFault with zero pin leaks.
//   - Drops every BaseHit whose BaseOrdinal is shadowed in stack
//     (stack.IsBaseShadowed(BaseOrdinal)).
//   - When a BaseHit carries an ExternalID (ExternalID != 0 or
//     HasExternalID == true), drops it if stack.IsBaseExternalIDShadowed
//     reports it superseded or tombstoned.
//   - Drops any DeltaHit whose ExternalID is currently tombstoned in stack, or
//     (when HasLocation is true) whose (DeltaIndex, LocalOrdinal) is shadowed
//     or superseded by a newer delta generation in stack. For hits returned by
//     Search / SearchInto against the same stack, this live definition matches
//     !stack.IsDeltaDocShadowed identically.
//   - Deduplicates by ExternalID so the newest delta generation ALWAYS wins
//     over base hits and over older delta hits (even when a stale base or older
//     delta hit had a numerically better score). Also deduplicates duplicate
//     BaseOrdinal entries even when the same BaseOrdinal is supplied both with
//     and without an ExternalID.
//   - Produces deterministic top-K ordered by (Score desc for
//     MetricCosineSimilarity/MetricDot or Score asc for
//     MetricCosine/MetricL2/MetricInnerProduct, then ExternalID asc, then
//     Ordinal asc) using O(N log K) in-place selection when N >> K.
//   - The returned slice aliases scratch.mergedOut and runs with 0 B/op,
//     0 allocs/op and MemStats.Mallocs == 0 on warm scratch (up to 4 stacked
//     segments).
func MergeBaseAndDeltaTopKInto(
	stack *delta.DeltaStack,
	baseHits []BaseHit,
	deltaHits []DeltaHit,
	metric Metric,
	topK int,
	scratch *SearchScratch,
) ([]MergedHit, error) {
	if stack != nil && stack.Closed() {
		return nil, delta.ErrClosed
	}
	if topK < 1 {
		return nil, fmt.Errorf("%w: %w: got %d", ErrInvalidQuery, ErrInvalidTopK, topK)
	}
	if !metric.Valid() {
		return nil, fmt.Errorf("%w: unsupported metric %d", ErrInvalidQuery, metric)
	}

	// Validate all input scores fail-closed before merging so NaN/Inf can never
	// corrupt ordering or hide behind shadowing.
	for i, dh := range deltaHits {
		if !isFiniteF32(dh.Score) {
			return nil, fmt.Errorf("%w: non-finite score in deltaHits[%d]", ErrInvalidInput, i)
		}
	}
	for i, bh := range baseHits {
		if !isFiniteF32(bh.Score) {
			return nil, fmt.Errorf("%w: non-finite score in baseHits[%d]", ErrInvalidInput, i)
		}
	}

	if len(baseHits) == 0 && len(deltaHits) == 0 {
		if scratch != nil {
			scratch.mergedOut = scratch.mergedOut[:0]
			return scratch.mergedOut, nil
		}
		return nil, nil
	}

	// Overflow-safe total candidate & dedup-slot budget check (handles 386).
	// Each BaseHit with an ExternalID can insert up to two dedupTable entries:
	// one keyed by ExternalID and one keyed by BaseOrdinal to deduplicate
	// mixed ID/no-ID duplicates of the same BaseOrdinal.
	if len(baseHits) > math.MaxInt/4 || len(deltaHits) > math.MaxInt/4-2*len(baseHits) {
		return nil, fmt.Errorf("%w: merge candidate count exceeds platform limit", delta.ErrTooLarge)
	}
	totalRaw := len(baseHits) + len(deltaHits)
	maxTableEntries := len(deltaHits) + 2*len(baseHits)

	if scratch == nil {
		scratch = &SearchScratch{}
	}
	scratch.mergedOut = scratch.mergedOut[:0]
	scratch.mergeBuf = scratch.mergeBuf[:0]

	if !scratch.ensureMergeTable(maxTableEntries) {
		return nil, fmt.Errorf("%w: merge candidate count %d exceeds platform limit", delta.ErrTooLarge, totalRaw)
	}
	if cap(scratch.mergeBuf) < totalRaw {
		scratch.mergeBuf = make([]mergeEntry, 0, totalRaw)
	}

	higherIsBetter := metric.HigherIsBetter()
	if stack != nil {
		if err := stack.WithFaultGuardPinned(func(ps delta.PinnedStack) error {
			mergeIntoScratch(ps, true, baseHits, deltaHits, higherIsBetter, scratch)
			return nil
		}); err != nil {
			scratch.mergedOut = scratch.mergedOut[:0]
			return nil, err
		}
	} else {
		mergeIntoScratch(delta.PinnedStack{}, false, baseHits, deltaHits, higherIsBetter, scratch)
	}

	buf := scratch.mergeBuf
	if len(buf) == 0 {
		return scratch.mergedOut, nil
	}

	effTopK := topK
	if effTopK > len(buf) {
		effTopK = len(buf)
	}
	outN := selectTopKMergeEntries(buf, effTopK, higherIsBetter)
	if cap(scratch.mergedOut) < outN {
		scratch.mergedOut = make([]MergedHit, outN)
	} else {
		scratch.mergedOut = scratch.mergedOut[:outN]
	}
	for i := 0; i < outN; i++ {
		scratch.mergedOut[i] = buf[i].hit
	}
	return scratch.mergedOut, nil
}

func mergeIntoScratch(
	ps delta.PinnedStack,
	hasStack bool,
	baseHits []BaseHit,
	deltaHits []DeltaHit,
	higherIsBetter bool,
	scratch *SearchScratch,
) {
	const baseOnlySalt uint64 = 0x517cc1b727220a95

	table := scratch.dedupTable
	mask := uint64(len(table) - 1)
	gen := scratch.mergeGen
	seed := processDedupSeed
	buf := scratch.mergeBuf[:0]

	// Helper to record a BaseOrdinal -> entryIdx (or -1 tombstone) mapping in
	// the base-only keyspace so a subsequent BaseHit with omitted ExternalID
	// carrying the same BaseOrdinal never creates a duplicate or resurrects a
	// shadowed/superseded base ordinal.
	markBaseOrd := func(baseOrd uint32, entryIdx int) {
		key := uint64(baseOrd)
		slot := fmix64(key^(seed^baseOnlySalt)) & mask
		for {
			cur := &table[slot]
			if cur.gen != gen {
				cur.gen = gen
				cur.isBaseOnly = true
				cur.key = key
				cur.entryIdx = entryIdx
				return
			}
			if cur.isBaseOnly && cur.key == key {
				if entryIdx < 0 || cur.entryIdx < 0 {
					cur.entryIdx = -1
				} else if mergedHitBetter(buf[entryIdx].hit, buf[cur.entryIdx].hit, higherIsBetter) {
					cur.entryIdx = entryIdx
				}
				return
			}
			slot = (slot + 1) & mask
		}
	}

	// 1. Insert surviving delta hits first. Newest delta generation always wins
	// on duplicate ExternalID within deltaHits.
	for _, dh := range deltaHits {
		if hasStack {
			if ps.IsExternalIDTombstoned(dh.ExternalID) {
				continue
			}
			if dh.HasLocation {
				if ps.IsDeltaDocShadowed(dh.DeltaIndex, dh.LocalOrdinal) {
					continue
				}
				liveIdx, liveLocal, ok := ps.LookupExternalID(dh.ExternalID)
				if !ok || liveIdx != dh.DeltaIndex || liveLocal != dh.LocalOrdinal {
					continue
				}
			}
		}

		cand := mergeEntry{
			hit: MergedHit{
				Ordinal:    dh.GlobalOrdinal,
				ExternalID: dh.ExternalID,
				Score:      normalizeF32Zero(dh.Score),
				FromDelta:  true,
				DeltaIndex: dh.DeltaIndex,
				LocalOrd:   dh.LocalOrdinal,
			},
			deltaSeq: dh.DeltaSeq,
			hasLoc:   dh.HasLocation,
		}

		slot := fmix64(dh.ExternalID^seed) & mask
		for {
			cur := &table[slot]
			if cur.gen != gen {
				cur.gen = gen
				cur.isBaseOnly = false
				cur.key = dh.ExternalID
				cur.entryIdx = len(buf)
				buf = append(buf, cand)
				break
			}
			if !cur.isBaseOnly && cur.key == dh.ExternalID {
				if deltaEntrySupersedes(cand, buf[cur.entryIdx], higherIsBetter) {
					buf[cur.entryIdx] = cand
				}
				break
			}
			slot = (slot + 1) & mask
		}
	}

	// 2a. Process BaseHits that carry an ExternalID first, dropping shadowed or
	// delta-superseded entries and recording their BaseOrdinal in the base-only
	// keyspace so Pass 2b deduplicates any ID-less duplicate of the same BaseOrdinal.
	sawNoExt := false
	for _, bh := range baseHits {
		hasExt := bh.HasExternalID || bh.ExternalID != 0
		if !hasExt {
			sawNoExt = true
			continue
		}
		if hasStack && (ps.IsBaseShadowed(bh.BaseOrdinal) || ps.IsBaseExternalIDShadowed(bh.ExternalID)) {
			markBaseOrd(bh.BaseOrdinal, -1)
			continue
		}

		cand := mergeEntry{
			hit: MergedHit{
				Ordinal:    bh.BaseOrdinal,
				ExternalID: bh.ExternalID,
				Score:      normalizeF32Zero(bh.Score),
				FromDelta:  false,
				DeltaIndex: -1,
				LocalOrd:   0,
			},
		}

		slot := fmix64(bh.ExternalID^seed) & mask
		for {
			cur := &table[slot]
			if cur.gen != gen {
				idx := len(buf)
				cur.gen = gen
				cur.isBaseOnly = false
				cur.key = bh.ExternalID
				cur.entryIdx = idx
				buf = append(buf, cand)
				markBaseOrd(bh.BaseOrdinal, idx)
				break
			}
			if !cur.isBaseOnly && cur.key == bh.ExternalID {
				prev := &buf[cur.entryIdx]
				if prev.hit.FromDelta {
					// Delta ALWAYS wins over base for matching ExternalID; also
					// tombstone this BaseOrdinal so an ID-less duplicate cannot survive.
					markBaseOrd(bh.BaseOrdinal, -1)
					break
				}
				if mergedHitBetter(cand.hit, prev.hit, higherIsBetter) {
					*prev = cand
				}
				markBaseOrd(bh.BaseOrdinal, cur.entryIdx)
				break
			}
			slot = (slot + 1) & mask
		}
	}

	// 2b. Process BaseHits with omitted ExternalID (ExternalID == 0 && !HasExternalID).
	if sawNoExt {
		for _, bh := range baseHits {
			if bh.HasExternalID || bh.ExternalID != 0 {
				continue
			}
			if hasStack && ps.IsBaseShadowed(bh.BaseOrdinal) {
				continue
			}

			cand := mergeEntry{
				hit: MergedHit{
					Ordinal:    bh.BaseOrdinal,
					ExternalID: 0,
					Score:      normalizeF32Zero(bh.Score),
					FromDelta:  false,
					DeltaIndex: -1,
					LocalOrd:   0,
				},
			}

			key := uint64(bh.BaseOrdinal)
			slot := fmix64(key^(seed^baseOnlySalt)) & mask
			for {
				cur := &table[slot]
				if cur.gen != gen {
					cur.gen = gen
					cur.isBaseOnly = true
					cur.key = key
					cur.entryIdx = len(buf)
					buf = append(buf, cand)
					break
				}
				if cur.isBaseOnly && cur.key == key {
					if cur.entryIdx < 0 {
						// Shadowed or superseded by a delta hit via Pass 2a.
						break
					}
					prev := &buf[cur.entryIdx]
					// Keep the better score while preserving any ExternalID known from Pass 2a.
					mergedCand := cand
					mergedCand.hit.ExternalID = prev.hit.ExternalID
					if mergedHitBetter(mergedCand.hit, prev.hit, higherIsBetter) {
						*prev = mergedCand
					}
					break
				}
				slot = (slot + 1) & mask
			}
		}
	}

	scratch.mergeBuf = buf
}

func deltaEntrySupersedes(cand, prev mergeEntry, higherIsBetter bool) bool {
	if cand.hasLoc != prev.hasLoc {
		return cand.hasLoc
	}
	if cand.deltaSeq != prev.deltaSeq {
		return cand.deltaSeq > prev.deltaSeq
	}
	if cand.hit.DeltaIndex != prev.hit.DeltaIndex {
		return cand.hit.DeltaIndex > prev.hit.DeltaIndex
	}
	if cand.hit.Ordinal != prev.hit.Ordinal {
		return cand.hit.Ordinal > prev.hit.Ordinal
	}
	if cand.hit.Score != prev.hit.Score {
		if higherIsBetter {
			return cand.hit.Score > prev.hit.Score
		}
		return cand.hit.Score < prev.hit.Score
	}
	return false
}
