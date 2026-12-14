package deltavec

import (
	"fmt"

	"github.com/thesyncim/vibedb/corpus/delta"
)

// MergeBaseAndDeltaTopK merges candidate hits from the base vector index with
// hits from a DeltaStack search into a single owned, deduplicated,
// deterministically ranked top-K slice.
//
// For zero-allocation hot-path execution, retain a per-worker SearchScratch
// and call MergeBaseAndDeltaTopKInto instead.
func MergeBaseAndDeltaTopK(
	stack *delta.DeltaStack,
	baseHits []BaseHit,
	deltaHits []DeltaHit,
	metric Metric,
	topK int,
) ([]MergedHit, error) {
	sc := NewSearchScratch(0, topK)
	merged, err := MergeBaseAndDeltaTopKInto(stack, baseHits, deltaHits, metric, topK, sc)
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
//   - Drops every BaseHit whose BaseOrdinal is shadowed in stack
//     (stack.IsBaseShadowed(BaseOrdinal)).
//   - When a BaseHit carries an ExternalID (ExternalID != 0 or
//     HasExternalID == true), drops it if stack.IsBaseExternalIDShadowed
//     reports it superseded or tombstoned.
//   - Drops any DeltaHit whose ExternalID is currently tombstoned in stack, or
//     (when HasLocation is true) whose (DeltaIndex, LocalOrdinal) is shadowed
//     or superseded by a newer delta generation in stack.
//   - Deduplicates by ExternalID so the newest delta generation ALWAYS wins
//     over base hits and over older delta hits (even when a stale base or older
//     delta hit had a numerically better score).
//   - Produces deterministic top-K ordered by (Score desc for
//     MetricCosineSimilarity/MetricDot or Score asc for
//     MetricCosine/MetricL2/MetricInnerProduct, then ExternalID asc, then
//     Ordinal asc).
//   - Fails closed with ErrInvalidInput on any NaN or +/-Inf input score,
//     ErrInvalidQuery / ErrInvalidTopK on invalid metric or topK < 1, and
//     delta.ErrClosed if a non-nil stack is closed. A nil stack is permitted
//     for callers merging without an active overlay.
//   - The returned slice aliases scratch.mergedOut and runs with 0 B/op,
//     0 allocs/op and MemStats.Mallocs == 0 on warm scratch.
func MergeBaseAndDeltaTopKInto(
	stack *delta.DeltaStack,
	baseHits []BaseHit,
	deltaHits []DeltaHit,
	metric Metric,
	topK int,
	scratch *SearchScratch,
) ([]MergedHit, error) {
	if topK < 1 {
		return nil, fmt.Errorf("%w: %w: got %d", ErrInvalidQuery, ErrInvalidTopK, topK)
	}
	if !metric.Valid() {
		return nil, fmt.Errorf("%w: unsupported metric %d", ErrInvalidQuery, metric)
	}
	if stack != nil && stack.Closed() {
		return nil, delta.ErrClosed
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

	if scratch == nil {
		scratch = NewSearchScratch(0, topK)
	}
	scratch.mergedOut = scratch.mergedOut[:0]
	scratch.mergeBuf = scratch.mergeBuf[:0]

	totalRaw := len(baseHits) + len(deltaHits)
	if totalRaw == 0 {
		return scratch.mergedOut, nil
	}
	if !scratch.ensureMergeTable(totalRaw) {
		return nil, fmt.Errorf("%w: merge candidate count %d exceeds platform limit", delta.ErrTooLarge, totalRaw)
	}
	if cap(scratch.mergeBuf) < totalRaw {
		scratch.mergeBuf = make([]mergeEntry, 0, totalRaw)
	}

	table := scratch.dedupTable
	mask := uint64(len(table) - 1)
	gen := scratch.mergeGen
	seed := processDedupSeed
	higherIsBetter := metric.HigherIsBetter()
	buf := scratch.mergeBuf[:0]

	// 1. Insert surviving delta hits first. Newest delta generation always wins
	// on duplicate ExternalID within deltaHits.
	for _, dh := range deltaHits {
		if stack != nil {
			if stack.IsExternalIDTombstoned(dh.ExternalID) {
				continue
			}
			if dh.HasLocation {
				if stack.IsDeltaDocShadowed(dh.DeltaIndex, dh.LocalOrdinal) {
					continue
				}
				liveIdx, liveLocal, ok := stack.LookupExternalID(dh.ExternalID)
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
				cur.entryIdx = int32(len(buf))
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

	// 2. Insert surviving base hits, dropping any shadowed/tombstoned base
	// ordinals or ExternalIDs, and letting any delta hit with the same
	// ExternalID win unconditionally.
	const baseOnlySalt uint64 = 0x517cc1b727220a95
	for _, bh := range baseHits {
		if stack != nil && stack.IsBaseShadowed(bh.BaseOrdinal) {
			continue
		}
		hasExt := bh.HasExternalID || bh.ExternalID != 0
		if hasExt && stack != nil && stack.IsBaseExternalIDShadowed(bh.ExternalID) {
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

		var key uint64
		var isBaseOnly bool
		var slot uint64
		if hasExt {
			key = bh.ExternalID
			isBaseOnly = false
			slot = fmix64(key^seed) & mask
		} else {
			key = uint64(bh.BaseOrdinal)
			isBaseOnly = true
			slot = fmix64(key^(seed^baseOnlySalt)) & mask
		}

		for {
			cur := &table[slot]
			if cur.gen != gen {
				cur.gen = gen
				cur.isBaseOnly = isBaseOnly
				cur.key = key
				cur.entryIdx = int32(len(buf))
				buf = append(buf, cand)
				break
			}
			if cur.isBaseOnly == isBaseOnly && cur.key == key {
				prev := &buf[cur.entryIdx]
				if prev.hit.FromDelta {
					// Delta ALWAYS wins over base for matching ExternalID.
					break
				}
				if mergedHitBetter(cand.hit, prev.hit, higherIsBetter) {
					*prev = cand
				}
				break
			}
			slot = (slot + 1) & mask
		}
	}

	scratch.mergeBuf = buf
	if len(buf) == 0 {
		return scratch.mergedOut, nil
	}

	sortMergeEntries(buf, higherIsBetter)
	outN := len(buf)
	if outN > topK {
		outN = topK
	}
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
