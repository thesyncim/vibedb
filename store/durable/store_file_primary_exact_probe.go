package durable

import (
	"bytes"
	"math/bits"

	vibejson "github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// appendPrimaryExactMasks is the exact-match read path for an ordered-primary
// index: it canonicalizes the needle term and resolves it through the pinned
// index epoch's read rule at the snapshot's generation G — the newest overlay
// term record ≤ G per tile,
// else the fold base unless a rebase ≤ G voided it — and appends one
// (tile, mask) per live posting in ascending tile order. The base is spanned
// across bounded leaves: the probe binary-searches the resident leaf router once, opens the
// admitted view it lands on, and streams; while the following leaves continue
// the same term (stripe pieces of a giant term) it advances and repeats —
// sequential leaf views, no per-leaf search, zero allocations. Every posting
// bit is rechecked against the resolved liveness so a stale or grafted
// posting fails closed. Post-fold (both overlay counters zero) this is the
// pre-overlay probe plus one router binary search.
func (s *Snapshot) appendPrimaryExactMasks(
	dst []store.Mask, workspace *IndexWorkspace,
	name string, values []vibejson.Index,
) ([]store.Mask, error) {
	// LastProbeStats describes this call even when validation fails before any
	// posting work. Clear it before every early return so a caller never
	// mistakes the preceding successful probe's counters for the failed one.
	if workspace != nil {
		workspace.lastProbe = IndexProbeStats{}
	}
	indexID, ok := lookupIndexNameID(s.indexNameIDs, name)
	if !ok {
		return dst, store.ErrIndexNotFound
	}
	exact := s.indexes[indexID]
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	// The needle canonicalization scratch comes from the workspace: a stack
	// array of IndexTermMaxKeyBytes would be re-zeroed on every probe (a
	// measured ~2% of the mid-window gate), and the workspace already exists
	// to retain exactly this kind of high-water storage.
	needle := []byte(nil)
	if workspace != nil {
		needle = workspace.needle[:0]
	}
	key, err := appendPrimaryExactNeedleTerm(
		needle, components[:], exact, values,
	)
	if workspace != nil && cap(key) > cap(workspace.needle) {
		workspace.needle = key
	}
	if err != nil {
		return dst, err
	}
	return s.appendPrimaryExactMasksKey(dst, workspace, indexID, key)
}

// appendPrimaryExactMasksKey is the canonical-term core shared by equality
// and ordered range probes. key is already a validated single- or compound-
// index term owned by the caller for this call.
func (s *Snapshot) appendPrimaryExactMasksKey(
	dst []store.Mask,
	workspace *IndexWorkspace,
	indexID uint32,
	key []byte,
) ([]store.Mask, error) {
	epoch := s.epoch
	if epoch == nil {
		return dst, nil
	}
	if !epoch.hydrated.Load() {
		if err := epoch.ensureHydrated(s.collection); err != nil {
			return dst, err
		}
	}
	if int(indexID) >= len(epoch.exact) {
		return dst, nil
	}
	atGen := s.state.root.Generation
	keyRecord := storeio.IndexTermKeyRecord{
		RouteHash: storeio.IndexTermRouteHash(s.collection.storeID, key),
		Canonical: key,
	}
	var entryIdx uint32
	if epoch.termRecordCount.Load() != 0 {
		entryIdx = epoch.lookupTermEntry(
			primaryExactTermChainHash(keyRecord.RouteHash, uint32(indexID)),
			uint32(indexID), key,
		)
	}
	overlayTiles := epoch.tileRecordCount.Load() != 0
	resident := &epoch.exact[indexID]
	leaves := resident.leaves
	// Route to the first leaf that can hold the term. The predecessor search
	// on (term, 0) lands one leaf early when the term's own first leaf starts
	// at a non-zero tile — a stripe piece, or a packed leaf whose first term
	// is the needle — so a miss on the routed leaf falls through to the next
	// leaf exactly when that leaf's first term IS the needle.
	leafAt := -1
	if len(leaves) != 0 {
		leafAt = primaryExactLeafAt(leaves, key, 0)
		if leafAt < 0 && !bytes.Equal(leaves[0].firstKey, key) {
			leafAt = len(leaves) // sorts before every leaf: absent
		}
		if leafAt < 0 {
			leafAt = 0
		}
	} else {
		leafAt = 0
	}

	if entryIdx == primaryExactNilIdx && !overlayTiles {
		// Post-fold fast path: no record can affect this probe, so the base
		// is the whole answer and the only overlay cost was the two counter
		// loads and one empty table probe above.
		pages := 0
		for at := leafAt; at < len(leaves); at++ {
			leaf := &leaves[at]
			if at != leafAt && !bytes.Equal(leaf.firstKey, key) {
				break // the term's stripe pieces, if any, are consecutive
			}
			match, found := leaf.view.LookupRecord(keyRecord)
			if !found {
				if at == leafAt && at+1 < len(leaves) &&
					bytes.Equal(leaves[at+1].firstKey, key) {
					continue // the term begins at the next leaf
				}
				break
			}
			pages++
			iterator := match.MaskIterator()
			for {
				tileID, mask, next := iterator.Next()
				if !next {
					break
				}
				if mask.Chunk != 0 || mask.Bits == 0 ||
					mask.Bits&^epoch.live.word(tileID) != 0 {
					return dst, storeio.ErrPrimaryExactIndexCorrupt
				}
				dst = append(dst, store.Mask{Chunk: tileID, Bits: mask.Bits})
				if workspace != nil {
					rows := uint64(bits.OnesCount64(mask.Bits))
					workspace.lastProbe.CandidateRows += rows
					workspace.lastProbe.CertificateRows += rows
					workspace.lastProbe.MatchedRows += rows
					workspace.lastProbe.CandidateChunks++
				}
			}
		}
		if workspace != nil {
			workspace.lastProbe.PostingPages = pages
		}
		return dst, nil
	}

	// Stable-slot writes update liveness without invalidating older
	// postings. Avoid walking every tile chain twice in that case.
	checkRebase := overlayTiles && epoch.mayHaveRebase.Load()
	// Mid-window merged path. Overlay contributions collect into workspace
	// scratch, one for each posting of the term: the newest record ≤ G wins, and
	// a record older than the tile's newest rebase ≤ G contributes "no bits". The
	// sorted set then merges with the
	// base's ascending mask stream so the output tile order matches the
	// post-fold path exactly.
	var overlay []primaryExactProbeTile
	if workspace != nil {
		overlay = workspace.overlayTiles[:0]
	}
	if entryIdx != primaryExactNilIdx {
		for id := epoch.termEntries.at(entryIdx).newest.Load(); id != primaryExactNilIdx; {
			posting := epoch.postings.at(id)
			id = posting.next
			record := epoch.recordAt(posting.head.Load(), atGen)
			if record == nil {
				continue
			}
			recordBits := record.bits
			if checkRebase &&
				record.gen < epoch.rebaseFloor(posting.tileID, atGen) {
				recordBits = 0 // pre-rebase record: superseded slot assignment
			}
			overlay = append(overlay, primaryExactProbeTile{
				tileID: posting.tileID, bits: recordBits,
			})
		}
		sortProbeTiles(overlay)
	}
	// Decode the base postings into the second workspace scratch, applying
	// the rebase-void rule, so the emission below is one fused two-array
	// merge with a single inlined emission site and register-local stats —
	// the shape that keeps the 64-mutation worst case inside the mid-window
	// gate. The spanned base streams pieces in leaf order, so tiles stay
	// ascending.
	var base []primaryExactProbeTile
	if workspace != nil {
		base = workspace.baseTiles[:0]
	}
	{
		for at := leafAt; at < len(leaves); at++ {
			leaf := &leaves[at]
			if at != leafAt && !bytes.Equal(leaf.firstKey, key) {
				break
			}
			match, found := leaf.view.LookupRecord(keyRecord)
			if !found {
				if at == leafAt && at+1 < len(leaves) &&
					bytes.Equal(leaves[at+1].firstKey, key) {
					continue // the term begins at the next leaf
				}
				break
			}
			iterator := match.MaskIterator()
			for {
				tileID, mask, next := iterator.Next()
				if !next {
					break
				}
				if mask.Chunk != 0 || mask.Bits == 0 {
					return dst, storeio.ErrPrimaryExactIndexCorrupt
				}
				if checkRebase && epoch.rebaseFloor(tileID, atGen) != 0 {
					// Rebased bucket: base postings void; the rebase group's
					// absolute records are the only truth for its tiles.
					continue
				}
				base = append(base, primaryExactProbeTile{
					tileID: tileID, bits: mask.Bits,
				})
			}
		}
	}
	// Sentinel-terminated two-array merge: both sides end on an impossible
	// tile id, so the hot loop carries no bounds checks, and the flat-table
	// liveness probe is inlined (hoisted slot array + mask). The scratch
	// write-back happens after the sentinels so their grown capacity is what the
	// workspace retains. BenchmarkPrimaryExactProbe owns the measured gate.
	overlay = append(overlay, primaryExactProbeTile{tileID: ^uint32(0)})
	base = append(base, primaryExactProbeTile{tileID: ^uint32(0)})
	if workspace != nil {
		workspace.overlayTiles = overlay
		workspace.baseTiles = base
	}
	liveSlots := epoch.live.slots
	liveMask := uint32(len(liveSlots) - 1)
	var candidateRows uint64
	var candidateChunks int
	at, bt := 0, 0
	for {
		tileID := overlay[at].tileID
		var maskBits uint64
		if tileID <= base[bt].tileID {
			if tileID == ^uint32(0) {
				break
			}
			// An overlay record ≤ G owns its tile absolutely; a base posting
			// for the same tile is superseded whether the record adds,
			// moves, or clears bits.
			maskBits = overlay[at].bits
			if base[bt].tileID == tileID {
				bt++
			}
			at++
			if maskBits == 0 {
				continue
			}
		} else {
			tileID, maskBits = base[bt].tileID, base[bt].bits
			bt++
		}
		var live uint64
		h := tileID
		h ^= h >> 16
		h *= 0x45d9f3b
		h ^= h >> 16
		for slot := h & liveMask; ; slot = (slot + 1) & liveMask {
			entry := &liveSlots[slot]
			if !entry.occupied {
				break
			}
			if entry.tileID == tileID {
				live = entry.word
				break
			}
		}
		if overlayTiles {
			if tileEntryIdx := epoch.lookupTileEntry(tileID); tileEntryIdx != primaryExactNilIdx {
				for recIdx := epoch.tileEntries.at(tileEntryIdx).head.Load(); recIdx != primaryExactNilIdx; {
					record := epoch.tileRecords.at(recIdx)
					recIdx = record.next
					if record.gen <= atGen {
						live = record.live
						break
					}
				}
			}
		}
		if maskBits&^live != 0 {
			return dst, storeio.ErrPrimaryExactIndexCorrupt
		}
		dst = append(dst, store.Mask{Chunk: tileID, Bits: maskBits})
		candidateRows += uint64(bits.OnesCount64(maskBits))
		candidateChunks++
	}
	if workspace != nil && candidateChunks != 0 {
		workspace.lastProbe.CandidateRows += candidateRows
		workspace.lastProbe.CertificateRows += candidateRows
		workspace.lastProbe.MatchedRows += candidateRows
		workspace.lastProbe.CandidateChunks += candidateChunks
		workspace.lastProbe.PostingPages = 1
	}
	return dst, nil
}

// primaryExactRangeMaxTerms bounds the number of distinct ordered terms a
// candidate range will union before declining to the ordinary scan. It is a
// latency guard, not a correctness limit: declining exposes no partial masks.
const (
	primaryExactRangeMaxTerms         = 4096
	primaryExactRangeMaxMaskMergeWork = 1 << 20
)

// primaryExactCountedTerms is the most terms whose rows an estimate counts.
const primaryExactCountedTerms = 16

// EstimateIndexRows returns about how many rows an ordered exact index holds
// for a prefix of its columns and a range of the next one. It counts the rows
// of a few terms, and otherwise takes each term for an average one.
func (s *Snapshot) EstimateIndexRows(
	workspace *IndexWorkspace, name string, prefix []vibejson.Index, span store.IndexRange,
) (uint64, error) {
	workspace.estimating, workspace.terms = true, 0
	masks, _, err := s.AppendIndexPrefixRangeCandidateMasksInto(workspace.estimate[:0], workspace, name, prefix, span)
	workspace.estimating, workspace.estimate = false, masks
	if err != nil {
		return 0, err
	}
	if workspace.terms == 0 {
		rows := uint64(0)
		for _, m := range masks {
			rows += uint64(bits.OnesCount64(m.Bits))
		}
		return rows, nil
	}
	total := 0
	indexID, _ := lookupIndexNameID(s.indexNameIDs, name)
	leaves := s.epoch.exact[indexID].leaves
	for i := range leaves {
		total += leaves[i].view.Len()
	}
	return uint64(float64(s.Len()) * float64(workspace.terms) / float64(max(total, workspace.terms))), nil
}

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
		releaseExactRangeBitset(bs, bsSlot)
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
				if primaryExactResidentHasTerm(
					resident, s.collection.storeID, key,
				) ||
					!primaryExactEntryVisible(epoch, entry, s.state.root.Generation) {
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

func primaryExactResidentHasTerm(
	resident *primaryExactResident,
	storeID [16]byte,
	key []byte,
) bool {
	if resident == nil || len(resident.leaves) == 0 {
		return false
	}
	at := primaryExactLeafAt(resident.leaves, key, 0)
	if at < 0 {
		at = 0
	}
	record := storeio.IndexTermKeyRecord{
		Canonical: key,
		RouteHash: storeio.IndexTermRouteHash(storeID, key),
	}
	for ; at < len(resident.leaves); at++ {
		leaf := &resident.leaves[at]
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
