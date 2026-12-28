package durable

import (
	"bytes"
	"math/bits"

	vibejson "github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// AppendIndexPrefixCandidateMasks probes an ordered exact index using a
// 1..N-component equality prefix. Returned masks are a candidate superset; a
// false bound result leaves dst unchanged and requests a scan.
func (s *Snapshot) AppendIndexPrefixCandidateMasks(
	dst []store.Mask,
	name string,
	prefix ...vibejson.Index,
) ([]store.Mask, bool, error) {
	var workspace IndexWorkspace
	return s.AppendIndexPrefixCandidateMasksInto(dst, &workspace, name, prefix...)
}

// AppendIndexPrefixCandidateMasksInto is the reusable-workspace form of
// AppendIndexPrefixCandidateMasks.
func (s *Snapshot) AppendIndexPrefixCandidateMasksInto(
	dst []store.Mask,
	workspace *IndexWorkspace,
	name string,
	prefix ...vibejson.Index,
) ([]store.Mask, bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return dst, false, ErrClosed
	}
	if workspace == nil {
		var local IndexWorkspace
		workspace = &local
	}
	return s.appendPrimaryExactPrefixRangeMasks(
		dst, workspace, name, prefix, store.IndexRange{},
	)
}

// AppendIndexPrefixRangeCandidateMasks probes an ordered exact index using an
// optional equality prefix (0..N-1 components) plus an optional scalar range on
// the next column. Returned masks are a candidate superset; a false bound
// result leaves dst unchanged and requests a scan.
func (s *Snapshot) AppendIndexPrefixRangeCandidateMasks(
	dst []store.Mask,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	var workspace IndexWorkspace
	return s.AppendIndexPrefixRangeCandidateMasksInto(
		dst, &workspace, name, prefix, span,
	)
}

// AppendIndexPrefixRangeCandidateMasksInto is the reusable-workspace form of
// AppendIndexPrefixRangeCandidateMasks.
func (s *Snapshot) AppendIndexPrefixRangeCandidateMasksInto(
	dst []store.Mask,
	workspace *IndexWorkspace,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return dst, false, ErrClosed
	}
	if workspace == nil {
		var local IndexWorkspace
		workspace = &local
	}
	return s.appendPrimaryExactPrefixRangeMasks(
		dst, workspace, name, prefix, span,
	)
}

// AppendIndexPrefixCandidateMasks unions the ordered exact terms matching a
// 1..N-component equality prefix with retained private scratch.
func (s *IndexSession) AppendIndexPrefixCandidateMasks(
	dst []store.Mask,
	name string,
	prefix ...vibejson.Index,
) ([]store.Mask, bool, error) {
	if s == nil || s.snapshot == nil {
		return dst, false, ErrClosed
	}
	out, bounded, err := s.snapshot.AppendIndexPrefixCandidateMasksInto(
		dst, &s.workspace, name, prefix...,
	)
	s.accumulate()
	return out, bounded, err
}

// AppendIndexPrefixRangeCandidateMasks unions the ordered exact terms matching
// an optional equality prefix plus trailing scalar range with retained private
// scratch.
func (s *IndexSession) AppendIndexPrefixRangeCandidateMasks(
	dst []store.Mask,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	if s == nil || s.snapshot == nil {
		return dst, false, ErrClosed
	}
	out, bounded, err := s.snapshot.AppendIndexPrefixRangeCandidateMasksInto(
		dst, &s.workspace, name, prefix, span,
	)
	s.accumulate()
	return out, bounded, err
}

// appendPrimaryExactRangeMasks walks only canonical terms in [lower, upper) on
// the leading column of a single-column or compound ordered exact index.
func (s *Snapshot) appendPrimaryExactRangeMasks(
	dst []store.Mask,
	workspace *IndexWorkspace,
	name string,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	return s.appendPrimaryExactPrefixRangeMasks(dst, workspace, name, nil, span)
}

// appendPrimaryExactPrefixRangeMasks walks only canonical terms matching an
// optional equality prefix (0..N-1 components) and optional trailing scalar
// range [lower, upper) on the next component, resolves every term through the
// same snapshot-generation overlay rule as an equality probe, and unions its
// ordered posting masks. The resident exact leaves already persist
// prefix-compressed ordered keys, so this adds no second index copy or leaf
// grammar.
func (s *Snapshot) appendPrimaryExactPrefixRangeMasks(
	dst []store.Mask,
	workspace *IndexWorkspace,
	name string,
	prefix []vibejson.Index,
	span store.IndexRange,
) ([]store.Mask, bool, error) {
	workspace.lastProbe = IndexProbeStats{}
	hasRange := span.HasLower || span.HasUpper
	if len(prefix) == 0 && !hasRange {
		return dst, false, nil
	}
	indexID, ok := lookupIndexNameID(s.indexNameIDs, name)
	if !ok {
		return dst, false, store.ErrIndexNotFound
	}
	if int(indexID) >= len(s.indexes) || s.indexes[indexID].N == 0 {
		return dst, false, store.ErrIndexArity
	}
	exact := s.indexes[indexID]
	prefixLen := len(prefix)
	if hasRange {
		if prefixLen >= int(exact.N) {
			return dst, false, store.ErrIndexArity
		}
	} else if prefixLen > int(exact.N) {
		return dst, false, store.ErrIndexArity
	}

	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	for i := range prefix {
		component, ok := primaryExactComponent(prefix[i].Root().Raw())
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		components[i] = component
	}

	// Full-arity pure prefix equality resolves directly to one exact term lookup.
	if !hasRange && prefixLen == int(exact.N) {
		key, ok := storeio.AppendIndexTermKey(
			workspace.needle[:0], components[:prefixLen],
		)
		if cap(key) > cap(workspace.needle) {
			workspace.needle = key
		}
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		out, err := s.appendPrimaryExactMasksKey(dst, workspace, indexID, key)
		if err != nil {
			return dst, false, err
		}
		return out, true, nil
	}

	var lower, upper []byte
	if span.HasLower {
		component, ok := primaryExactComponent(span.Lower.Root().Raw())
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		components[prefixLen] = component
		var key []byte
		if span.LowerInclusive {
			key, ok = storeio.AppendIndexTermPrefixLower(
				workspace.rangeLower[:0], components[:prefixLen+1],
			)
		} else {
			key, ok = storeio.AppendIndexTermPrefixUpper(
				workspace.rangeLower[:0], components[:prefixLen+1],
			)
		}
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		workspace.rangeLower = key
		lower = key
	} else if prefixLen > 0 {
		key, ok := storeio.AppendIndexTermPrefixLower(
			workspace.rangeLower[:0], components[:prefixLen],
		)
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		workspace.rangeLower = key
		lower = key
	}

	if span.HasUpper {
		component, ok := primaryExactComponent(span.Upper.Root().Raw())
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		components[prefixLen] = component
		var key []byte
		if span.UpperInclusive {
			key, ok = storeio.AppendIndexTermPrefixUpper(
				workspace.rangeUpper[:0], components[:prefixLen+1],
			)
		} else {
			key, ok = storeio.AppendIndexTermPrefixLower(
				workspace.rangeUpper[:0], components[:prefixLen+1],
			)
		}
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		workspace.rangeUpper = key
		upper = key
	} else if prefixLen > 0 {
		key, ok := storeio.AppendIndexTermPrefixUpper(
			workspace.rangeUpper[:0], components[:prefixLen],
		)
		if !ok {
			return dst, false, store.ErrIndexScalar
		}
		workspace.rangeUpper = key
		upper = key
	}

	if len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return dst, true, nil
	}

	epoch := s.epoch
	if epoch == nil {
		return dst, true, nil
	}
	if !epoch.hydrated.Load() {
		if err := epoch.ensureHydrated(s.collection); err != nil {
			return dst, false, err
		}
	}
	if int(indexID) >= len(epoch.exact) {
		return dst, true, nil
	}
	resident := &epoch.exact[indexID]
	acc := workspace.rangeAcc[:0]
	merge := workspace.rangeMerge[:0]
	probe := workspace.rangeProbe[:0]
	last := workspace.rangeLast[:0]
	terms := 0
	mergeWork := 0
	postingPages := 0

	// Start at the predecessor leaf because it may contain lower after a first
	// term smaller than lower. Upper terminates the leaf walk before any later
	// prefix-compressed key is reconstructed.
	start := 0
	if len(lower) != 0 && len(resident.leaves) != 0 {
		start = primaryExactLeafAt(resident.leaves, lower, 0)
		if start < 0 {
			start = 0
		}
	}

	if workspace.estimating {
		covered := 0
		for at := start; at < len(resident.leaves); at++ {
			leaf := &resident.leaves[at]
			if len(upper) != 0 && bytes.Compare(leaf.firstKey, upper) >= 0 {
				break
			}
			terms := leaf.view.Range(lower, upper)
			covered += terms.Len()
		}
		if covered > primaryExactCountedTerms {
			workspace.terms = covered
			return dst, false, nil
		}
	}

	// O(T + C) flat chunk-bitset accumulator avoids O(T * C) repeated
	// unionPrimaryExactRangeMasks merges across many distinct index terms.
	bs, bsSlot := acquireExactRangeBitset()
	useBitset := true
	releaseBS := func() {
		bs.releaseRangeBitset(bsSlot)
	}

	flushBitset := func() {
		if !useBitset {
			return
		}
		acc, _ = bs.drain(acc[:0])
		useBitset = false
	}

	noOverlay := epoch.termRecordCount.Load() == 0 && epoch.tileRecordCount.Load() == 0
	if noOverlay {
		// Post-fold fast path: visit masks directly across [startIdx, endIdx)
		// without reconstructing interior keys or copying the 460-byte
		// IndexTermLeafAggregateIterator per term. Concurrent overlay
		// publications strictly carry gen > atGen and remain invisible here.
		fallbackAt := -1
		for at := start; at < len(resident.leaves); at++ {
			leaf := &resident.leaves[at]
			if len(upper) != 0 && bytes.Compare(leaf.firstKey, upper) >= 0 {
				break
			}
			if !useBitset {
				fallbackAt = at
				break
			}
			startIdx, endIdx := leaf.view.RangeBounds(lower, upper)
			if endIdx <= startIdx {
				continue
			}
			prevTerms := terms
			newTerms := endIdx - startIdx
			if startIdx == 0 && len(last) != 0 && bytes.Equal(last, leaf.firstKey) {
				newTerms--
			}
			if newTerms > primaryExactRangeMaxTerms-terms {
				workspace.rangeProbe = probe
				workspace.rangeAcc = acc
				workspace.rangeMerge = merge
				workspace.rangeLast = last
				workspace.lastProbe = IndexProbeStats{}
				releaseBS()
				return dst, false, nil
			}
			terms += newTerms
			var (
				corrupt    bool
				workLimit  bool
				bitsetFull bool
			)
			leaf.view.VisitRangeMasks(startIdx, endIdx, func(tileID uint32, chunk uint8, bits uint64) bool {
				if chunk != 0 || bits == 0 || bits&^epoch.live.word(tileID) != 0 {
					corrupt = true
					return false
				}
				if mergeWork >= primaryExactRangeMaxMaskMergeWork {
					workLimit = true
					return false
				}
				mergeWork++
				if !bs.add(tileID, bits) {
					bitsetFull = true
					return false
				}
				return true
			})
			if corrupt {
				releaseBS()
				return dst, false, storeio.ErrPrimaryExactIndexCorrupt
			}
			if workLimit {
				workspace.rangeProbe = probe
				workspace.rangeAcc = acc
				workspace.rangeMerge = merge
				workspace.rangeLast = last
				workspace.lastProbe = IndexProbeStats{}
				releaseBS()
				return dst, false, nil
			}
			if bitsetFull {
				terms = prevTerms
				flushBitset()
				fallbackAt = at
				break
			}
			// Only reconstruct the leaf's trailing key when another leaf in
			// range could repeat it (spanned giant term split across leaves).
			if at+1 < len(resident.leaves) &&
				(len(upper) == 0 || bytes.Compare(resident.leaves[at+1].firstKey, upper) < 0) {
				last, _ = leaf.view.AppendKeyAt(endIdx-1, last[:0])
			} else {
				last = last[:0]
			}
			postingPages++
		}
		if fallbackAt >= 0 {
			for at := fallbackAt; at < len(resident.leaves); at++ {
				leaf := &resident.leaves[at]
				if len(upper) != 0 && bytes.Compare(leaf.firstKey, upper) >= 0 {
					break
				}
				iterator := leaf.view.Range(lower, upper)
				leafHit := false
				firstInLeaf := true
				var lastInLeaf []byte
				for {
					key, match, next := iterator.Next()
					if !next {
						break
					}
					leafHit = true
					lastInLeaf = key
					if !firstInLeaf || !bytes.Equal(last, key) {
						if terms == primaryExactRangeMaxTerms {
							workspace.rangeProbe = probe
							workspace.rangeAcc = acc
							workspace.rangeMerge = merge
							workspace.rangeLast = last
							workspace.lastProbe = IndexProbeStats{}
							releaseBS()
							return dst, false, nil
						}
						terms++
					}
					firstInLeaf = false
					maskIt := match.MaskIterator()
					probe = probe[:0]
					for {
						tileID, mask, ok := maskIt.Next()
						if !ok {
							break
						}
						if mask.Chunk != 0 || mask.Bits == 0 ||
							mask.Bits&^epoch.live.word(tileID) != 0 {
							releaseBS()
							return dst, false, storeio.ErrPrimaryExactIndexCorrupt
						}
						probe = append(probe, store.Mask{Chunk: tileID, Bits: mask.Bits})
					}
					if len(probe) == 0 {
						continue
					}
					remainingWork := primaryExactRangeMaxMaskMergeWork - mergeWork
					if len(acc) > remainingWork || len(probe) > remainingWork-len(acc) {
						workspace.rangeProbe = probe
						workspace.rangeAcc = acc
						workspace.rangeMerge = merge
						workspace.rangeLast = last
						workspace.lastProbe = IndexProbeStats{}
						releaseBS()
						return dst, false, nil
					}
					mergeWork += len(acc) + len(probe)
					if len(acc) == 0 {
						acc, probe = probe, acc[:0]
					} else {
						merge = unionPrimaryExactRangeMasks(merge[:0], acc, probe)
						acc, merge = merge, acc[:0]
					}
				}
				if leafHit {
					last = append(last[:0], lastInLeaf...)
					postingPages++
				}
			}
		}
	} else {
		appendTerm := func(key []byte) (bool, error) {
			if bytes.Equal(last, key) {
				return true, nil
			}
			if terms == primaryExactRangeMaxTerms {
				return false, nil
			}
			last = append(last[:0], key...)
			workspace.lastProbe = IndexProbeStats{}
			var err error
			probe, err = s.appendPrimaryExactMasksKey(
				probe[:0], workspace, indexID, key,
			)
			if err != nil {
				return false, err
			}
			postingPages += workspace.lastProbe.PostingPages
			if useBitset {
				for _, m := range probe {
					if mergeWork >= primaryExactRangeMaxMaskMergeWork {
						return false, nil
					}
					mergeWork++
					if !bs.add(m.Chunk, m.Bits) {
						flushBitset()
						remainingWork := primaryExactRangeMaxMaskMergeWork - mergeWork
						if len(acc) > remainingWork || len(probe) > remainingWork-len(acc) {
							return false, nil
						}
						mergeWork += len(acc) + len(probe)
						if len(acc) == 0 {
							acc, probe = probe, acc[:0]
						} else {
							merge = unionPrimaryExactRangeMasks(merge[:0], acc, probe)
							acc, merge = merge, acc[:0]
						}
						break
					}
				}
				terms++
				return true, nil
			}
			remainingWork := primaryExactRangeMaxMaskMergeWork - mergeWork
			if len(acc) > remainingWork || len(probe) > remainingWork-len(acc) {
				return false, nil
			}
			stepWork := len(acc) + len(probe)
			mergeWork += stepWork
			if len(acc) == 0 {
				acc, probe = probe, acc[:0]
			} else {
				merge = unionPrimaryExactRangeMasks(merge[:0], acc, probe)
				acc, merge = merge, acc[:0]
			}
			terms++
			return true, nil
		}

		for at := start; at < len(resident.leaves); at++ {
			leaf := &resident.leaves[at]
			if len(upper) != 0 && bytes.Compare(leaf.firstKey, upper) >= 0 {
				break
			}
			iterator := leaf.view.Range(lower, upper)
			for {
				key, _, next := iterator.Next()
				if !next {
					break
				}
				bounded, err := appendTerm(key)
				if err != nil {
					releaseBS()
					return dst, false, err
				}
				if !bounded {
					workspace.rangeProbe = probe
					workspace.rangeAcc = acc
					workspace.rangeMerge = merge
					workspace.rangeLast = last
					workspace.lastProbe = IndexProbeStats{}
					return dst, false, nil
				}
			}
		}

		// A term created after the fold base is absent from the resident leaf
		// walk, and the window keeps its terms in order. Base-backed entries were already resolved
		// above and are skipped to avoid duplicate physical work.
		if epoch.termRecordCount.Load() != 0 {
			for id := epoch.firstTerm(indexID, lower); id != primaryExactNilIdx; id = epoch.nextTerm(id) {
				entry := epoch.termEntries.at(id)
				key := epoch.termBytesFor(entry)
				if len(upper) != 0 && bytes.Compare(key, upper) >= 0 {
					break
				}
				if resident.hasTerm(s.collection.storeID, key) ||
					!epoch.entryVisible(entry, s.state.root.Generation) {
					continue
				}
				bounded, err := appendTerm(key)
				if err != nil {
					releaseBS()
					return dst, false, err
				}
				if !bounded {
					workspace.rangeProbe = probe
					workspace.rangeAcc = acc
					workspace.rangeMerge = merge
					workspace.rangeLast = last
					workspace.lastProbe = IndexProbeStats{}
					return dst, false, nil
				}
			}
		}
	}

	// Open-upper-bound soundness on compound prefix+range (e.g. a = ? AND b > ?):
	// JSON containers (arrays/objects) sort above all scalars under evalCmp, so
	// documents with matching leading scalar prefix components[:prefixLen] and a
	// container at column prefixLen are stored at the truncated prefix key
	// [ver][c_0]...[c_{prefixLen-1}][0x00] which sorts strictly before lower.
	// Union that single exact term so container values are never dropped.
	if prefixLen > 0 && span.HasLower && !span.HasUpper {
		truncKey, truncOK := storeio.AppendIndexTermKey(
			workspace.needle[:0], components[:prefixLen],
		)
		if cap(truncKey) > cap(workspace.needle) {
			workspace.needle = truncKey
		}
		if truncOK {
			workspace.lastProbe = IndexProbeStats{}
			var err error
			probe, err = s.appendPrimaryExactMasksKey(
				probe[:0], workspace, indexID, truncKey,
			)
			if err != nil {
				releaseBS()
				return dst, false, err
			}
			if len(probe) != 0 {
				if terms == primaryExactRangeMaxTerms {
					workspace.rangeProbe = probe
					workspace.rangeAcc = acc
					workspace.rangeMerge = merge
					workspace.rangeLast = last
					workspace.lastProbe = IndexProbeStats{}
					return dst, false, nil
				}
				postingPages += workspace.lastProbe.PostingPages
				if useBitset {
					for _, m := range probe {
						if mergeWork >= primaryExactRangeMaxMaskMergeWork {
							workspace.rangeProbe = probe
							workspace.rangeAcc = acc
							workspace.rangeMerge = merge
							workspace.rangeLast = last
							workspace.lastProbe = IndexProbeStats{}
							return dst, false, nil
						}
						mergeWork++
						if !bs.add(m.Chunk, m.Bits) {
							flushBitset()
							remainingWork := primaryExactRangeMaxMaskMergeWork - mergeWork
							if len(acc) > remainingWork || len(probe) > remainingWork-len(acc) {
								workspace.rangeProbe = probe
								workspace.rangeAcc = acc
								workspace.rangeMerge = merge
								workspace.rangeLast = last
								workspace.lastProbe = IndexProbeStats{}
								return dst, false, nil
							}
							mergeWork += len(acc) + len(probe)
							if len(acc) == 0 {
								acc, probe = probe, acc[:0]
							} else {
								merge = unionPrimaryExactRangeMasks(merge[:0], acc, probe)
								acc, merge = merge, acc[:0]
							}
							break
						}
					}
				} else {
					remainingWork := primaryExactRangeMaxMaskMergeWork - mergeWork
					if len(acc) > remainingWork || len(probe) > remainingWork-len(acc) {
						workspace.rangeProbe = probe
						workspace.rangeAcc = acc
						workspace.rangeMerge = merge
						workspace.rangeLast = last
						workspace.lastProbe = IndexProbeStats{}
						releaseBS()
						return dst, false, nil
					}
					mergeWork += len(acc) + len(probe)
					if len(acc) == 0 {
						acc, probe = probe, acc[:0]
					} else {
						merge = unionPrimaryExactRangeMasks(merge[:0], acc, probe)
						acc, merge = merge, acc[:0]
					}
				}
				terms++
			}
		}
	}

	workspace.rangeProbe = probe
	workspace.rangeAcc = acc
	workspace.rangeMerge = merge
	workspace.rangeLast = last
	if useBitset {
		out, stats := bs.drain(dst)
		stats.PostingPages = postingPages
		workspace.lastProbe = stats
		releaseBS()
		return out, true, nil
	}
	stats := IndexProbeStats{PostingPages: postingPages}
	for _, mask := range acc {
		if mask.Bits == 0 {
			continue
		}
		stats.CandidateRows += uint64(bits.OnesCount64(mask.Bits))
		stats.CandidateChunks++
	}
	workspace.lastProbe = stats
	releaseBS()
	return append(dst, acc...), true, nil
}

func (r *primaryExactResident) hasTerm(
	storeID [16]byte,
	key []byte,
) bool {
	if r == nil || len(r.leaves) == 0 {
		return false
	}
	at := primaryExactLeafAt(r.leaves, key, 0)
	if at < 0 {
		at = 0
	}
	record := storeio.IndexTermKeyRecord{
		Canonical: key,
		RouteHash: storeio.IndexTermRouteHash(storeID, key),
	}
	for ; at < len(r.leaves); at++ {
		leaf := &r.leaves[at]
		if bytes.Compare(leaf.firstKey, key) > 0 {
			break
		}
		if _, ok := leaf.view.LookupRecord(record); ok {
			return true
		}
	}
	return false
}

func unionPrimaryExactRangeMasks(
	dst, left, right []store.Mask,
) []store.Mask {
	i, j := 0, 0
	for i < len(left) && j < len(right) {
		switch {
		case left[i].Chunk < right[j].Chunk:
			dst = append(dst, left[i])
			i++
		case left[i].Chunk > right[j].Chunk:
			dst = append(dst, right[j])
			j++
		default:
			dst = append(dst, store.Mask{
				Chunk: left[i].Chunk,
				Bits:  left[i].Bits | right[j].Bits,
			})
			i++
			j++
		}
	}
	dst = append(dst, left[i:]...)
	return append(dst, right[j:]...)
}
