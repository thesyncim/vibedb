package trgm

import (
	"math"
	"unicode"
)

const (
	accCountMask  uint32 = 0x3FFF // bits 0..13: overlap count up to 16383
	accRejected   uint32 = 0x4000 // bit 14: tombstoned, filtered out, or pruned
	accInHeap     uint32 = 0x8000 // bit 15: slot currently in Top-K lower-bound heap
	accEpochShift        = 16     // bits 16..31: generation epoch (1..65535)
)

// SearchSubstringInto returns sorted DocIDs of all live documents (passing optional
// filter) that contain every required trigram extracted from the SQL LIKE/ILIKE pattern.
//
// Guarantees 100% recall (0 false negatives) for LIKE (caseInsensitive=false) and
// ILIKE (caseInsensitive=true). Uses rarest-trigram-first ordering with BP128
// block-skipping and SIMD set intersection, running at 0 B/op, 0 allocs/op once
// scratch is warmed.
func (idx *TrigramIndex) SearchSubstringInto(
	pattern string,
	caseInsensitive bool,
	filter func(uint64) bool,
	scratch *SearchScratch,
) []uint64 {
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.docIDs = scratch.docIDs[:0]

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if idx.liveCount == 0 {
		return scratch.docIDs
	}

	// Case-sensitive index queried with ILIKE needs case-variant union expansion.
	if idx.cfg.CaseSensitive && caseInsensitive {
		return idx.searchSubstringCaseExpandedLocked(pattern, filter, scratch)
	}

	// When the index is case-insensitive (PG gin_trgm_ops default), lowercased
	// pattern trigrams are sound (zero false negatives) for both LIKE and ILIKE.
	opts := idx.cfg.extractOptions()
	scratch.queryTrgms = ExtractPatternTrigramsWithOptionsInto(scratch.queryTrgms, pattern, opts)
	if len(scratch.queryTrgms) == 0 {
		return idx.collectAllLiveDocIDsLocked(filter, scratch)
	}

	// Resolve posting lists and short-circuit immediately if any trigram is absent.
	scratch.terms = scratch.terms[:0]
	for _, t := range scratch.queryTrgms {
		listIdx, ok := idx.dict.get(t)
		if !ok {
			return scratch.docIDs
		}
		df := idx.postings[listIdx].totalDocs
		if df == 0 {
			return scratch.docIDs
		}
		scratch.terms = append(scratch.terms, termPosting{listIdx: listIdx, docFreq: df})
	}

	// Rarest-trigram-first ordering minimizes candidate work on the very first list.
	sortTermsByFreq(scratch.terms)

	first := &idx.postings[scratch.terms[0].listIdx]
	scratch.candA = idx.decodePostingLiveSlotsLocked(first, scratch.candA, &scratch.blockBuf, &scratch.tailBuf)
	if len(scratch.candA) == 0 {
		return scratch.docIDs
	}

	for i := 1; i < len(scratch.terms); i++ {
		p := &idx.postings[scratch.terms[i].listIdx]
		scratch.candB = intersectCandidatesWithPosting(scratch.candB, scratch.candA, p, &scratch.blockBuf, &scratch.tailBuf)
		scratch.candA, scratch.candB = scratch.candB, scratch.candA
		if len(scratch.candA) == 0 {
			return scratch.docIDs
		}
	}

	return idx.materializeDocIDsLocked(scratch.candA, filter, scratch)
}

func (idx *TrigramIndex) searchSubstringCaseExpandedLocked(
	pattern string,
	filter func(uint64) bool,
	scratch *SearchScratch,
) []uint64 {
	// Extract lowercased pattern trigrams to identify required 3-rune substrings.
	lowerOpts := ExtractOptions{CaseSensitive: false, Unaccent: idx.cfg.Unaccent}
	scratch.queryTrgms = ExtractPatternTrigramsWithOptionsInto(scratch.queryTrgms, pattern, lowerOpts)
	if len(scratch.queryTrgms) == 0 {
		return idx.collectAllLiveDocIDsLocked(filter, scratch)
	}

	hasCand := false
	for _, t := range scratch.queryTrgms {
		if t >= 0x01000000 {
			// Non-Latin-1 trigram may have complex Unicode case folding; fall back safely.
			return idx.collectAllLiveDocIDsLocked(filter, scratch)
		}
		r0 := rune((t >> 16) & 0xFF)
		r1 := rune((t >> 8) & 0xFF)
		r2 := rune(t & 0xFF)
		var v0 [2]rune
		var v1 [2]rune
		var v2 [2]rune
		n0 := runeCaseVariants(r0, &v0)
		n1 := runeCaseVariants(r1, &v1)
		n2 := runeCaseVariants(r2, &v2)

		scratch.unionBufA = scratch.unionBufA[:0]
		for i0 := 0; i0 < n0; i0++ {
			for i1 := 0; i1 < n1; i1++ {
				for i2 := 0; i2 < n2; i2++ {
					vt := PackTrigram(v0[i0], v1[i1], v2[i2])
					listIdx, ok := idx.dict.get(vt)
					if !ok || idx.postings[listIdx].totalDocs == 0 {
						continue
					}
					p := &idx.postings[listIdx]
					scratch.candB = idx.decodePostingLiveSlotsLocked(p, scratch.candB, &scratch.blockBuf, &scratch.tailBuf)
					if len(scratch.candB) == 0 {
						continue
					}
					if len(scratch.unionBufA) == 0 {
						scratch.unionBufA = append(scratch.unionBufA[:0], scratch.candB...)
					} else {
						scratch.unionBufB = unionSortedUint32Into(scratch.unionBufB, scratch.unionBufA, scratch.candB)
						scratch.unionBufA, scratch.unionBufB = scratch.unionBufB, scratch.unionBufA
					}
				}
			}
		}
		if len(scratch.unionBufA) == 0 {
			return scratch.docIDs
		}
		if !hasCand {
			scratch.candA = append(scratch.candA[:0], scratch.unionBufA...)
			hasCand = true
		} else {
			scratch.candB = IntersectSortedUint32Into(scratch.candB, scratch.candA, scratch.unionBufA)
			scratch.candA, scratch.candB = scratch.candB, scratch.candA
			if len(scratch.candA) == 0 {
				return scratch.docIDs
			}
		}
	}

	if !hasCand {
		return idx.collectAllLiveDocIDsLocked(filter, scratch)
	}
	return idx.materializeDocIDsLocked(scratch.candA, filter, scratch)
}

func runeCaseVariants(r rune, out *[2]rune) int {
	out[0] = r
	u := unicode.ToUpper(r)
	if u != r && u < 0x100 {
		out[1] = u
		return 2
	}
	return 1
}

func unionSortedUint32Into(dst, a, b []uint32) []uint32 {
	dst = dst[:0]
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		va, vb := a[i], b[j]
		if va < vb {
			dst = append(dst, va)
			i++
		} else if vb < va {
			dst = append(dst, vb)
			j++
		} else {
			dst = append(dst, va)
			i++
			j++
		}
	}
	if i < len(a) {
		dst = append(dst, a[i:]...)
	}
	if j < len(b) {
		dst = append(dst, b[j:]...)
	}
	return dst
}

func (idx *TrigramIndex) collectAllLiveDocIDsLocked(filter func(uint64) bool, scratch *SearchScratch) []uint64 {
	docIDs := scratch.docIDs[:0]
	n := len(idx.slotToDoc)
	if idx.deletedCount == 0 {
		if filter == nil {
			docIDs = append(docIDs, idx.slotToDoc...)
		} else {
			for i := 0; i < n; i++ {
				id := idx.slotToDoc[i]
				if filter(id) {
					docIDs = append(docIDs, id)
				}
			}
		}
	} else {
		for s := uint32(0); s < uint32(n); s++ {
			if idx.isDeletedLocked(s) {
				continue
			}
			id := idx.slotToDoc[s]
			if filter == nil || filter(id) {
				docIDs = append(docIDs, id)
			}
		}
	}
	if !idx.docIDsSorted {
		sortUint64s(docIDs)
	}
	scratch.docIDs = docIDs
	return docIDs
}

func (idx *TrigramIndex) materializeDocIDsLocked(slots []uint32, filter func(uint64) bool, scratch *SearchScratch) []uint64 {
	docIDs := scratch.docIDs[:0]
	if filter == nil {
		for _, s := range slots {
			docIDs = append(docIDs, idx.slotToDoc[s])
		}
	} else {
		for _, s := range slots {
			id := idx.slotToDoc[s]
			if filter(id) {
				docIDs = append(docIDs, id)
			}
		}
	}
	if !idx.docIDsSorted {
		sortUint64s(docIDs)
	}
	scratch.docIDs = docIDs
	return docIDs
}

// SearchSimilarInto returns all live documents (passing optional filter) with exact
// pg_trgm Jaccard similarity >= threshold, sorted by descending Similarity (tie-broken
// by ascending DocID).
//
// Uses exact length-bound pruning ([minLen, maxLen]), prefix-filtering / T-occurrence
// WAND accumulation, and block-skipping SIMD verification, running at 0 B/op, 0 allocs/op
// on warm scratch.
func (idx *TrigramIndex) SearchSimilarInto(
	query string,
	threshold float32,
	filter func(uint64) bool,
	scratch *SearchScratch,
) []Hit {
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.hits = scratch.hits[:0]

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if idx.liveCount == 0 || threshold > 1 {
		return scratch.hits
	}

	opts := idx.cfg.extractOptions()
	scratch.queryTrgms = ExtractWithOptionsInto(scratch.queryTrgms, query, opts)
	qLen := len(scratch.queryTrgms)

	// Special case: threshold <= 0 matches every live document passing filter.
	if threshold <= 0 {
		return idx.searchSimilarAllLiveLocked(qLen, filter, scratch)
	}
	if qLen == 0 {
		return scratch.hits
	}

	minLen, maxLen := lengthBoundsForThreshold(qLen, threshold)
	if idx.minNonZeroLen > 0 && int(idx.minNonZeroLen) > minLen {
		minLen = int(idx.minNonZeroLen)
	}
	if minLen > maxLen {
		return scratch.hits
	}
	tMin := minOverlapForThreshold(qLen, minLen, threshold)
	if tMin > qLen {
		return scratch.hits
	}

	scratch.terms = scratch.terms[:0]
	for _, t := range scratch.queryTrgms {
		listIdx, ok := idx.dict.get(t)
		if !ok {
			continue
		}
		df := idx.postings[listIdx].totalDocs
		if df > 0 {
			scratch.terms = append(scratch.terms, termPosting{listIdx: listIdx, docFreq: df})
		}
	}
	m := len(scratch.terms)
	if m < tMin {
		return scratch.hits
	}
	sortTermsByFreq(scratch.terms)

	numSlots := len(idx.slotToDoc)
	useCounts32 := m > int(accCountMask)
	epoch, epochPrefix := prepareAcc(scratch, numSlots, useCounts32)
	acc := scratch.acc
	counts32 := scratch.counts32
	touched := scratch.touched[:0]

	// Pigeonhole prefix: any doc with >= tMin matches MUST appear in at least one
	// of the rarest (m - tMin + 1) posting lists.
	prefixLen := m - tMin + 1
	remAfterPrefix := m - prefixLen

	touchPhase1 := func(slot uint32, remMaxDLen int) {
		v := acc[slot]
		if v>>accEpochShift != epoch {
			if idx.deletedCount > 0 && idx.isDeletedLocked(slot) {
				acc[slot] = epochPrefix | accRejected
				return
			}
			dLen := int(idx.slotTrgmLen[slot])
			if dLen < minLen || dLen > remMaxDLen {
				acc[slot] = epochPrefix | accRejected
				return
			}
			if filter != nil && !filter(idx.slotToDoc[slot]) {
				acc[slot] = epochPrefix | accRejected
				return
			}
			if useCounts32 {
				acc[slot] = epochPrefix
				counts32[slot] = 1
			} else {
				acc[slot] = epochPrefix | 1
			}
			touched = append(touched, slot)
			return
		}
		if v&accRejected != 0 {
			return
		}
		if useCounts32 {
			counts32[slot]++
		} else {
			acc[slot] = v + 1
		}
	}

	// Fast path for the common case (!useCounts32 && idx.deletedCount == 0 && filter == nil).
	slotTrgmLen := idx.slotTrgmLen
	fastPath := !useCounts32 && idx.deletedCount == 0 && filter == nil

	for ti := 0; ti < prefixLen; ti++ {
		remMaxDLen := maxDocLenForOverlap(qLen, m-ti, maxLen, threshold)
		if remMaxDLen < minLen {
			prefixLen = ti
			remAfterPrefix = m - prefixLen
			break
		}
		p := &idx.postings[scratch.terms[ti].listIdx]
		if fastPath {
			maxLenU32 := uint32(remMaxDLen)
			minLenU32 := uint32(minLen)
			for bi := range p.blocks {
				blk := p.blocks[bi]
				sz := uint32(blk.bitWidth) * 16
				decodeBP128Impl(&scratch.blockBuf, p.packed[blk.offset:blk.offset+sz], blk.firstSlot, blk.bitWidth)
				for _, s := range scratch.blockBuf {
					v := acc[s]
					if v>>accEpochShift != epoch {
						dl := slotTrgmLen[s]
						if dl < minLenU32 || dl > maxLenU32 {
							acc[s] = epochPrefix | accRejected
							continue
						}
						acc[s] = epochPrefix | 1
						touched = append(touched, s)
					} else if v&accRejected == 0 {
						acc[s] = v + 1
					}
				}
			}
			if p.tailCount > 0 {
				tail := decodeTailSlots(p, &scratch.tailBuf)
				for _, s := range tail {
					v := acc[s]
					if v>>accEpochShift != epoch {
						dl := slotTrgmLen[s]
						if dl < minLenU32 || dl > maxLenU32 {
							acc[s] = epochPrefix | accRejected
							continue
						}
						acc[s] = epochPrefix | 1
						touched = append(touched, s)
					} else if v&accRejected == 0 {
						acc[s] = v + 1
					}
				}
			}
			continue
		}
		for bi := range p.blocks {
			blk := p.blocks[bi]
			sz := uint32(blk.bitWidth) * 16
			decodeBP128Impl(&scratch.blockBuf, p.packed[blk.offset:blk.offset+sz], blk.firstSlot, blk.bitWidth)
			for _, s := range scratch.blockBuf {
				touchPhase1(s, remMaxDLen)
			}
		}
		if p.tailCount > 0 {
			tail := decodeTailSlots(p, &scratch.tailBuf)
			for _, s := range tail {
				touchPhase1(s, remMaxDLen)
			}
		}
	}
	scratch.touched = touched

	// Filter touched candidates before verifying against the longest (tMin - 1) lists.
	cands := scratch.cands[:0]
	for _, s := range touched {
		c := readAccCount(acc, counts32, s, useCounts32)
		dLen := int(idx.slotTrgmLen[s])
		cMax := c + remAfterPrefix
		if cMax > dLen {
			cMax = dLen
		}
		if simFromCounts(cMax, qLen, dLen) < threshold {
			acc[s] |= accRejected
		} else {
			cands = append(cands, s)
		}
	}
	if len(cands) == 0 {
		scratch.cands = cands
		return scratch.hits
	}

	// Phase 2: exact overlap verification on remaining longest lists via block-skipping SIMD.
	if remAfterPrefix > 0 {
		sortUint32s(cands)
		for ti := prefixLen; ti < m; ti++ {
			p := &idx.postings[scratch.terms[ti].listIdx]
			probePostingForCandidates(p, cands, epoch, useCounts32, scratch)

			remAfter := m - 1 - ti
			if remAfter > 0 {
				w := 0
				for _, s := range cands {
					c := readAccCount(acc, counts32, s, useCounts32)
					dLen := int(idx.slotTrgmLen[s])
					cMax := c + remAfter
					if cMax > dLen {
						cMax = dLen
					}
					if simFromCounts(cMax, qLen, dLen) < threshold {
						acc[s] |= accRejected
					} else {
						cands[w] = s
						w++
					}
				}
				cands = cands[:w]
				if len(cands) == 0 {
					break
				}
			}
		}
	}
	scratch.cands = cands

	hits := scratch.hits[:0]
	for _, s := range cands {
		c := readAccCount(acc, counts32, s, useCounts32)
		dLen := int(idx.slotTrgmLen[s])
		sim := simFromCounts(c, qLen, dLen)
		if sim >= threshold {
			hits = append(hits, Hit{
				DocID:      idx.slotToDoc[s],
				Similarity: sim,
				Distance:   1 - sim,
			})
		}
	}
	sortHits(hits)
	scratch.hits = hits
	return hits
}

func (idx *TrigramIndex) searchSimilarAllLiveLocked(qLen int, filter func(uint64) bool, scratch *SearchScratch) []Hit {
	numSlots := len(idx.slotToDoc)
	useCounts32 := qLen > int(accCountMask)
	epoch, epochPrefix := prepareAcc(scratch, numSlots, useCounts32)
	acc := scratch.acc
	counts32 := scratch.counts32

	if qLen > 0 {
		for _, t := range scratch.queryTrgms {
			listIdx, ok := idx.dict.get(t)
			if !ok {
				continue
			}
			p := &idx.postings[listIdx]
			for bi := range p.blocks {
				blk := p.blocks[bi]
				sz := uint32(blk.bitWidth) * 16
				decodeBP128Impl(&scratch.blockBuf, p.packed[blk.offset:blk.offset+sz], blk.firstSlot, blk.bitWidth)
				for _, s := range scratch.blockBuf {
					incRawAcc(acc, counts32, s, epoch, epochPrefix, useCounts32)
				}
			}
			if p.tailCount > 0 {
				tail := decodeTailSlots(p, &scratch.tailBuf)
				for _, s := range tail {
					incRawAcc(acc, counts32, s, epoch, epochPrefix, useCounts32)
				}
			}
		}
	}

	hits := scratch.hits[:0]
	for s := uint32(0); s < uint32(numSlots); s++ {
		if idx.deletedCount > 0 && idx.isDeletedLocked(s) {
			continue
		}
		docID := idx.slotToDoc[s]
		if filter != nil && !filter(docID) {
			continue
		}
		var sim float32
		if qLen > 0 && acc[s]>>accEpochShift == epoch {
			c := readAccCount(acc, counts32, s, useCounts32)
			sim = simFromCounts(c, qLen, int(idx.slotTrgmLen[s]))
		}
		hits = append(hits, Hit{
			DocID:      docID,
			Similarity: sim,
			Distance:   1 - sim,
		})
	}
	sortHits(hits)
	scratch.hits = hits
	return hits
}

// SearchTopKInto returns up to k live documents (passing optional filter) ordered by
// ascending trigram distance (1 - Similarity, matching PostgreSQL ORDER BY col <-> query LIMIT k),
// tie-broken by ascending DocID.
//
// Uses progressive rarest-first accumulation with dynamic lower-bound threshold tightening,
// length-bound pruning, and block-skipping SIMD verification at 0 B/op, 0 allocs/op on warm scratch.
func (idx *TrigramIndex) SearchTopKInto(
	query string,
	k int,
	filter func(uint64) bool,
	scratch *SearchScratch,
) []Hit {
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	scratch.hits = scratch.hits[:0]
	if k <= 0 {
		return scratch.hits
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if idx.liveCount == 0 {
		return scratch.hits
	}

	opts := idx.cfg.extractOptions()
	scratch.queryTrgms = ExtractWithOptionsInto(scratch.queryTrgms, query, opts)
	qLen := len(scratch.queryTrgms)

	scratch.terms = scratch.terms[:0]
	for _, t := range scratch.queryTrgms {
		listIdx, ok := idx.dict.get(t)
		if !ok {
			continue
		}
		df := idx.postings[listIdx].totalDocs
		if df > 0 {
			scratch.terms = append(scratch.terms, termPosting{listIdx: listIdx, docFreq: df})
		}
	}
	m := len(scratch.terms)
	if m == 0 {
		return idx.padZeroSimilarityTopKLocked(k, 0, nil, filter, scratch)
	}
	sortTermsByFreq(scratch.terms)

	numSlots := len(idx.slotToDoc)
	useCounts32 := m > int(accCountMask)
	epoch, epochPrefix := prepareAcc(scratch, numSlots, useCounts32)
	acc := scratch.acc
	counts32 := scratch.counts32
	touched := scratch.touched[:0]
	heap := scratch.heap[:0]

	var (
		tau    float32
		minLen = 1
		maxLen = math.MaxInt32
		tMin   = 1
		seeded bool
	)
	if idx.minNonZeroLen > 0 {
		minLen = int(idx.minNonZeroLen)
	}

	var remMaxDLen int = math.MaxInt32
	curRem := m

	setTau := func(newTau float32) {
		if newTau > tau {
			tau = newTau
			minLen, maxLen = lengthBoundsForThreshold(qLen, tau)
			if idx.minNonZeroLen > 0 && int(idx.minNonZeroLen) > minLen {
				minLen = int(idx.minNonZeroLen)
			}
			tMin = minOverlapForThreshold(qLen, minLen, tau)
			remMaxDLen = maxDocLenForOverlap(qLen, curRem, maxLen, tau)
		}
	}

	tightenTau := func() {
		if len(heap) == k && heap[0].similarity > tau {
			setTau(heap[0].similarity)
		}
	}

	updateHeap := func(slot uint32, docID uint64, lowerSim float32) {
		if acc[slot]&accInHeap == 0 {
			if len(heap) < k {
				heap = append(heap, heapEntry{slot: slot, docID: docID, similarity: lowerSim})
				heapSiftUp(heap, len(heap)-1)
				acc[slot] |= accInHeap
				tightenTau()
				return
			}
			worst := heap[0]
			if lowerSim > worst.similarity || (lowerSim == worst.similarity && docID < worst.docID) {
				acc[worst.slot] &^= accInHeap
				heap[0] = heapEntry{slot: slot, docID: docID, similarity: lowerSim}
				acc[slot] |= accInHeap
				heapSiftDown(heap, 0)
				tightenTau()
			}
			return
		}
		// Already in heap: update similarity in place and restore min-heap property.
		for hi := range heap {
			if heap[hi].slot == slot {
				heap[hi].similarity = lowerSim
				heapSiftDown(heap, hi)
				tightenTau()
				return
			}
		}
	}

	touchTopK := func(slot uint32) {
		v := acc[slot]
		if v>>accEpochShift != epoch {
			if idx.deletedCount > 0 && idx.isDeletedLocked(slot) {
				acc[slot] = epochPrefix | accRejected
				return
			}
			dLen := int(idx.slotTrgmLen[slot])
			if tau > 0 && (dLen < minLen || dLen > remMaxDLen) {
				acc[slot] = epochPrefix | accRejected
				return
			}
			docID := idx.slotToDoc[slot]
			if filter != nil && !filter(docID) {
				acc[slot] = epochPrefix | accRejected
				return
			}
			if useCounts32 {
				acc[slot] = epochPrefix
				counts32[slot] = 1
			} else {
				acc[slot] = epochPrefix | 1
			}
			touched = append(touched, slot)
			if len(heap) < k || tMin <= 1 {
				lowerSim := simFromCounts(1, qLen, dLen)
				if len(heap) < k || lowerSim > tau || (lowerSim == tau && docID < heap[0].docID) {
					updateHeap(slot, docID, lowerSim)
				}
			}
			return
		}
		if v&accRejected != 0 {
			return
		}
		var c int
		if useCounts32 {
			counts32[slot]++
			c = int(counts32[slot])
		} else {
			v++
			acc[slot] = v
			c = int(v & accCountMask)
		}
		if v&accInHeap != 0 || len(heap) < k || c >= tMin {
			dLen := int(idx.slotTrgmLen[slot])
			lowerSim := simFromCounts(c, qLen, dLen)
			if v&accInHeap != 0 || len(heap) < k || lowerSim > tau || (lowerSim == tau && idx.slotToDoc[slot] < heap[0].docID) {
				updateHeap(slot, idx.slotToDoc[slot], lowerSim)
			}
		}
	}

	// Phase 1: rarest-first discovery until dynamic threshold tau proves no unseen doc can enter Top-K.
	slotTrgmLen := idx.slotTrgmLen
	slotToDoc := idx.slotToDoc
	fastPath := !useCounts32 && idx.deletedCount == 0 && filter == nil
	stoppedAt := m
	for ti := 0; ti < m; ti++ {
		curRem = m - ti
		if tau > 0 {
			if curRem < tMin {
				stoppedAt = ti
				break
			}
			remMaxDLen = maxDocLenForOverlap(qLen, curRem, maxLen, tau)
			if remMaxDLen < minLen {
				stoppedAt = ti
				break
			}
		}
		p := &idx.postings[scratch.terms[ti].listIdx]
		if fastPath {
			for bi := range p.blocks {
				blk := p.blocks[bi]
				sz := uint32(blk.bitWidth) * 16
				decodeBP128Impl(&scratch.blockBuf, p.packed[blk.offset:blk.offset+sz], blk.firstSlot, blk.bitWidth)
				for _, s := range scratch.blockBuf {
					v := acc[s]
					if v>>accEpochShift != epoch {
						dLen := int(slotTrgmLen[s])
						if tau > 0 && (dLen < minLen || dLen > remMaxDLen) {
							acc[s] = epochPrefix | accRejected
							continue
						}
						acc[s] = epochPrefix | 1
						touched = append(touched, s)
						if len(heap) < k || tMin <= 1 {
							lowerSim := simFromCounts(1, qLen, dLen)
							docID := slotToDoc[s]
							if len(heap) < k || lowerSim > tau || (lowerSim == tau && docID < heap[0].docID) {
								updateHeap(s, docID, lowerSim)
							}
						}
						continue
					}
					if v&accRejected != 0 {
						continue
					}
					v++
					acc[s] = v
					c := int(v & accCountMask)
					if v&accInHeap != 0 || len(heap) < k || c >= tMin {
						dLen := int(slotTrgmLen[s])
						lowerSim := simFromCounts(c, qLen, dLen)
						docID := slotToDoc[s]
						if v&accInHeap != 0 || len(heap) < k || lowerSim > tau || (lowerSim == tau && docID < heap[0].docID) {
							updateHeap(s, docID, lowerSim)
						}
					}
				}
			}
			if p.tailCount > 0 {
				tail := decodeTailSlots(p, &scratch.tailBuf)
				for _, s := range tail {
					v := acc[s]
					if v>>accEpochShift != epoch {
						dLen := int(slotTrgmLen[s])
						if tau > 0 && (dLen < minLen || dLen > remMaxDLen) {
							acc[s] = epochPrefix | accRejected
							continue
						}
						acc[s] = epochPrefix | 1
						touched = append(touched, s)
						if len(heap) < k || tMin <= 1 {
							lowerSim := simFromCounts(1, qLen, dLen)
							docID := slotToDoc[s]
							if len(heap) < k || lowerSim > tau || (lowerSim == tau && docID < heap[0].docID) {
								updateHeap(s, docID, lowerSim)
							}
						}
						continue
					}
					if v&accRejected != 0 {
						continue
					}
					v++
					acc[s] = v
					c := int(v & accCountMask)
					if v&accInHeap != 0 || len(heap) < k || c >= tMin {
						dLen := int(slotTrgmLen[s])
						lowerSim := simFromCounts(c, qLen, dLen)
						docID := slotToDoc[s]
						if v&accInHeap != 0 || len(heap) < k || lowerSim > tau || (lowerSim == tau && docID < heap[0].docID) {
							updateHeap(s, docID, lowerSim)
						}
					}
				}
			}
		} else {
			for bi := range p.blocks {
				blk := p.blocks[bi]
				sz := uint32(blk.bitWidth) * 16
				decodeBP128Impl(&scratch.blockBuf, p.packed[blk.offset:blk.offset+sz], blk.firstSlot, blk.bitWidth)
				for _, s := range scratch.blockBuf {
					touchTopK(s)
				}
			}
			if p.tailCount > 0 {
				tail := decodeTailSlots(p, &scratch.tailBuf)
				for _, s := range tail {
					touchTopK(s)
				}
			}
		}

		// Exact seed-tightening: once rare lists (docFreq <= 512) are scanned and we have
		// at least k candidates, evaluate exact final similarities of up to 96 promising
		// touched candidates (without mutating acc) to tighten tau to the exact k-th best
		// similarity floor immediately before hitting high-frequency posting lists.
		if !seeded && len(heap) == k && ti+1 < m && scratch.terms[ti+1].docFreq > 512 {
			seeded = true
			seedSlots := scratch.seedSlots[:0]
			seedCap := k * 4
			if seedCap < 48 {
				seedCap = 48
			}
			if seedCap > 96 {
				seedCap = 96
			}
			// Always include current heap entries first.
			for hi := range heap {
				seedSlots = append(seedSlots, heap[hi].slot)
			}
			// Add additional high-count touched candidates up to seedCap.
			if len(touched) > len(seedSlots) && len(seedSlots) < seedCap {
				minSeedCount := readAccCount(acc, counts32, heap[0].slot, useCounts32)
				if minSeedCount > 1 {
					minSeedCount--
				}
				for _, s := range touched {
					if len(seedSlots) >= seedCap {
						break
					}
					if acc[s]&(accInHeap|accRejected) != 0 {
						continue
					}
					if readAccCount(acc, counts32, s, useCounts32) >= minSeedCount {
						seedSlots = append(seedSlots, s)
					}
				}
			}
			sortUint32s(seedSlots)
			if cap(scratch.seedCounts) < len(seedSlots) {
				scratch.seedCounts = make([]uint32, len(seedSlots))
			} else {
				scratch.seedCounts = scratch.seedCounts[:len(seedSlots)]
			}
			seedCounts := scratch.seedCounts
			for si, ss := range seedSlots {
				seedCounts[si] = uint32(readAccCount(acc, counts32, ss, useCounts32))
			}
			for rj := ti + 1; rj < m; rj++ {
				rp := &idx.postings[scratch.terms[rj].listIdx]
				scratch.candB = intersectCandidatesWithPosting(scratch.candB, seedSlots, rp, &scratch.blockBuf, &scratch.tailBuf)
				si := 0
				for _, hitSlot := range scratch.candB {
					for seedSlots[si] < hitSlot {
						si++
					}
					seedCounts[si]++
					si++
				}
			}
			// Find the k-th highest exact similarity among the distinct live seed docs.
			// Use scratch.hits as zero-alloc staging to select k-th largest without touching heap.
			seedHits := scratch.hits[:0]
			for si, ss := range seedSlots {
				sim := simFromCounts(int(seedCounts[si]), qLen, int(slotTrgmLen[ss]))
				seedHits = append(seedHits, Hit{DocID: slotToDoc[ss], Similarity: sim})
			}
			sortHits(seedHits)
			scratch.hits = seedHits[:0]
			scratch.seedSlots = seedSlots
			if len(seedHits) >= k {
				setTau(seedHits[k-1].Similarity)
			}
		}
	}
	scratch.touched = touched

	// Prune touched candidates using tightened tau before Phase 2.
	remAfterPhase1 := m - stoppedAt
	cands := scratch.cands[:0]
	for _, s := range touched {
		if acc[s]&accRejected != 0 {
			continue
		}
		c := readAccCount(acc, counts32, s, useCounts32)
		dLen := int(idx.slotTrgmLen[s])
		cMax := c + remAfterPhase1
		if cMax > dLen {
			cMax = dLen
		}
		if tau > 0 && simFromCounts(cMax, qLen, dLen) < tau {
			acc[s] |= accRejected
			continue
		}
		cands = append(cands, s)
	}

	// Phase 2: exact verification of surviving candidates across remaining long posting lists.
	if stoppedAt < m && len(cands) > 0 {
		sortUint32s(cands)
		for ti := stoppedAt; ti < m; ti++ {
			p := &idx.postings[scratch.terms[ti].listIdx]
			probePostingForCandidates(p, cands, epoch, useCounts32, scratch)

			remAfter := m - 1 - ti
			for _, s := range cands {
				c := readAccCount(acc, counts32, s, useCounts32)
				dLen := int(idx.slotTrgmLen[s])
				lowerSim := simFromCounts(c, qLen, dLen)
				docID := idx.slotToDoc[s]
				if acc[s]&accInHeap != 0 || len(heap) < k || lowerSim > tau || (lowerSim == tau && docID < heap[0].docID) {
					updateHeap(s, docID, lowerSim)
				}
			}
			if remAfter > 0 && tau > 0 {
				w := 0
				for _, s := range cands {
					c := readAccCount(acc, counts32, s, useCounts32)
					dLen := int(idx.slotTrgmLen[s])
					cMax := c + remAfter
					if cMax > dLen {
						cMax = dLen
					}
					if simFromCounts(cMax, qLen, dLen) < tau {
						acc[s] |= accRejected
					} else {
						cands[w] = s
						w++
					}
				}
				cands = cands[:w]
				if len(cands) == 0 {
					break
				}
			}
		}
	}
	scratch.cands = cands

	// Finalize exact Top-K from surviving candidates (guaranteed superset of all positive-sim Top-K).
	heap = heap[:0]
	for _, s := range cands {
		c := readAccCount(acc, counts32, s, useCounts32)
		sim := simFromCounts(c, qLen, int(idx.slotTrgmLen[s]))
		docID := idx.slotToDoc[s]
		if len(heap) < k {
			heap = append(heap, heapEntry{slot: s, docID: docID, similarity: sim})
			heapSiftUp(heap, len(heap)-1)
		} else {
			worst := heap[0]
			if sim > worst.similarity || (sim == worst.similarity && docID < worst.docID) {
				heap[0] = heapEntry{slot: s, docID: docID, similarity: sim}
				heapSiftDown(heap, 0)
			}
		}
	}

	hits := scratch.hits[:0]
	for _, e := range heap {
		hits = append(hits, Hit{
			DocID:      e.docID,
			Similarity: e.similarity,
			Distance:   1 - e.similarity,
		})
	}
	scratch.heap = heap
	scratch.hits = hits

	if len(hits) < k {
		// Pad with smallest-DocID zero-similarity live documents to match PG ORDER BY <-> LIMIT k.
		return idx.padZeroSimilarityTopKLocked(k, epoch, acc, filter, scratch)
	}

	sortHits(hits)
	scratch.hits = hits
	return hits
}

func (idx *TrigramIndex) padZeroSimilarityTopKLocked(
	k int,
	posEpoch uint32,
	acc []uint32,
	filter func(uint64) bool,
	scratch *SearchScratch,
) []Hit {
	hits := scratch.hits
	need := k - len(hits)
	if need <= 0 {
		sortHits(hits)
		return hits
	}

	numSlots := len(idx.slotToDoc)
	if idx.docIDsSorted {
		// Slots are already in strictly ascending DocID order; take first `need` zero-sim live slots.
		for s := uint32(0); s < uint32(numSlots) && need > 0; s++ {
			if idx.deletedCount > 0 && idx.isDeletedLocked(s) {
				continue
			}
			if posEpoch != 0 && acc[s]>>accEpochShift == posEpoch && acc[s]&accRejected == 0 {
				continue
			}
			docID := idx.slotToDoc[s]
			if filter != nil && !filter(docID) {
				continue
			}
			hits = append(hits, Hit{DocID: docID, Similarity: 0, Distance: 1})
			need--
		}
		sortHits(hits)
		scratch.hits = hits
		return hits
	}

	// Unsorted DocIDs: maintain a max-DocID heap of size `need` in scratch.heap.
	zheap := scratch.heap[:0]
	for s := uint32(0); s < uint32(numSlots); s++ {
		if idx.deletedCount > 0 && idx.isDeletedLocked(s) {
			continue
		}
		if posEpoch != 0 && acc[s]>>accEpochShift == posEpoch && acc[s]&accRejected == 0 {
			continue
		}
		docID := idx.slotToDoc[s]
		if filter != nil && !filter(docID) {
			continue
		}
		if len(zheap) < need {
			zheap = append(zheap, heapEntry{slot: s, docID: docID, similarity: 0})
			heapSiftUp(zheap, len(zheap)-1)
		} else if docID < zheap[0].docID {
			zheap[0] = heapEntry{slot: s, docID: docID, similarity: 0}
			heapSiftDown(zheap, 0)
		}
	}
	for _, e := range zheap {
		hits = append(hits, Hit{DocID: e.docID, Similarity: 0, Distance: 1})
	}
	scratch.heap = zheap
	sortHits(hits)
	scratch.hits = hits
	return hits
}

// --- Posting list decoding & block-skipping SIMD intersection helpers --------

func decodeTailSlots(p *postingList, buf *[BP128BlockSize]uint32) []uint32 {
	if p.tailCount == 0 {
		return nil
	}
	if len(p.tail) > 0 {
		return p.tail
	}
	s, err := DecodePostingDeltaVarint(buf[:0], p.tailBytes, int(p.tailCount))
	if err != nil {
		panic(err)
	}
	return s
}

func (idx *TrigramIndex) decodePostingLiveSlotsLocked(
	p *postingList,
	dst []uint32,
	blockBuf, tailBuf *[BP128BlockSize]uint32,
) []uint32 {
	dst = dst[:0]
	if idx.deletedCount == 0 {
		for bi := range p.blocks {
			blk := p.blocks[bi]
			sz := uint32(blk.bitWidth) * 16
			decodeBP128Impl(blockBuf, p.packed[blk.offset:blk.offset+sz], blk.firstSlot, blk.bitWidth)
			dst = append(dst, blockBuf[:]...)
		}
		if p.tailCount > 0 {
			tail := decodeTailSlots(p, tailBuf)
			dst = append(dst, tail...)
		}
		return dst
	}

	for bi := range p.blocks {
		blk := p.blocks[bi]
		sz := uint32(blk.bitWidth) * 16
		decodeBP128Impl(blockBuf, p.packed[blk.offset:blk.offset+sz], blk.firstSlot, blk.bitWidth)
		for _, s := range blockBuf {
			if !idx.isDeletedLocked(s) {
				dst = append(dst, s)
			}
		}
	}
	if p.tailCount > 0 {
		tail := decodeTailSlots(p, tailBuf)
		for _, s := range tail {
			if !idx.isDeletedLocked(s) {
				dst = append(dst, s)
			}
		}
	}
	return dst
}

// gallopBlock finds the smallest block index >= bi whose maxSlot >= target.
func gallopBlock(blocks []bp128Block, bi int, target uint32) int {
	n := len(blocks)
	if bi >= n || blocks[bi].maxSlot >= target {
		return bi
	}
	prev := bi
	step := 1
	cur := bi + 1
	for cur < n && blocks[cur].maxSlot < target {
		prev = cur
		step <<= 1
		cur += step
	}
	hi := cur
	if hi > n {
		hi = n
	}
	lo := prev + 1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if blocks[mid].maxSlot < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// intersectCandidatesWithPosting intersects sorted candidate slots with posting list p,
// skipping entire 128-doc BP128 blocks without decompression whenever disjoint.
func intersectCandidatesWithPosting(
	dst, cands []uint32,
	p *postingList,
	blockBuf, tailBuf *[BP128BlockSize]uint32,
) []uint32 {
	dst = dst[:0]
	nc := len(cands)
	if nc == 0 || p.totalDocs == 0 {
		return dst
	}
	lastCand := cands[nc-1]
	ci := 0
	bi := 0
	nb := len(p.blocks)

	for bi < nb && ci < nc {
		target := cands[ci]
		if p.blocks[bi].maxSlot < target {
			bi = gallopBlock(p.blocks, bi, target)
			if bi >= nb {
				break
			}
		}
		blk := p.blocks[bi]
		if blk.firstSlot > lastCand {
			break
		}
		if blk.firstSlot > target {
			ci = gallopLowerBound(cands, ci, blk.firstSlot)
			if ci >= nc {
				break
			}
			if cands[ci] > blk.maxSlot {
				bi++
				continue
			}
		}
		var cj int
		if lastCand <= blk.maxSlot {
			cj = nc
		} else {
			cj = gallopLowerBound(cands, ci+1, blk.maxSlot+1)
		}
		// BitWidth 0 means every consecutive slot in [firstSlot..maxSlot] is present: no decode needed.
		if blk.bitWidth == 0 {
			dst = append(dst, cands[ci:cj]...)
			ci = cj
			bi++
			continue
		}
		// Single candidate matching an explicit skip-pointer endpoint needs no block decode.
		if cj-ci == 1 && (cands[ci] == blk.firstSlot || cands[ci] == blk.maxSlot) {
			dst = append(dst, cands[ci])
			ci = cj
			bi++
			continue
		}
		sz := uint32(blk.bitWidth) * 16
		decodeBP128Impl(blockBuf, p.packed[blk.offset:blk.offset+sz], blk.firstSlot, blk.bitWidth)
		dst = intersectAppendSortedUint32(dst, cands[ci:cj], blockBuf[:])
		ci = cj
		bi++
	}

	if ci < nc && p.tailCount > 0 && p.tailMax >= cands[ci] && p.tailFirst <= lastCand {
		tail := decodeTailSlots(p, tailBuf)
		dst = intersectAppendSortedUint32(dst, cands[ci:], tail)
	}
	return dst
}

// probePostingForCandidates increments scratch.acc counts for every slot in sorted cands
// that also appears in posting list p, automatically selecting block-skipping SIMD probe
// vs streaming scan based on candidate density.
func probePostingForCandidates(
	p *postingList,
	cands []uint32,
	epoch uint32,
	useCounts32 bool,
	scratch *SearchScratch,
) {
	acc := scratch.acc
	counts32 := scratch.counts32

	// Dense candidates relative to posting list: linear streaming avoids intersection overhead.
	if len(cands)*4 >= int(p.totalDocs) {
		for bi := range p.blocks {
			blk := p.blocks[bi]
			sz := uint32(blk.bitWidth) * 16
			decodeBP128Impl(&scratch.blockBuf, p.packed[blk.offset:blk.offset+sz], blk.firstSlot, blk.bitWidth)
			for _, s := range scratch.blockBuf {
				v := acc[s]
				if v>>accEpochShift == epoch && v&accRejected == 0 {
					if useCounts32 {
						counts32[s]++
					} else {
						acc[s] = v + 1
					}
				}
			}
		}
		if p.tailCount > 0 {
			tail := decodeTailSlots(p, &scratch.tailBuf)
			for _, s := range tail {
				v := acc[s]
				if v>>accEpochShift == epoch && v&accRejected == 0 {
					if useCounts32 {
						counts32[s]++
					} else {
						acc[s] = v + 1
					}
				}
			}
		}
		return
	}

	// Sparse candidates: block-skipping SIMD intersection touches only overlapping BP128 blocks.
	scratch.candB = intersectCandidatesWithPosting(scratch.candB, cands, p, &scratch.blockBuf, &scratch.tailBuf)
	for _, s := range scratch.candB {
		if useCounts32 {
			counts32[s]++
		} else {
			acc[s]++
		}
	}
}

// --- Exact Jaccard bounds, accumulator & min-heap helpers --------------------

func simFromCounts(overlap, qLen, dLen int) float32 {
	if overlap <= 0 || qLen <= 0 || dLen <= 0 {
		return 0
	}
	return float32(overlap) / float32(qLen+dLen-overlap)
}

func lengthBoundsForThreshold(qLen int, threshold float32) (minLen, maxLen int) {
	minLen = int(math.Floor(float64(threshold) * float64(qLen)))
	if minLen < 1 {
		minLen = 1
	}
	for minLen > 1 && float32(minLen-1)/float32(qLen) >= threshold {
		minLen--
	}
	for minLen <= qLen && float32(minLen)/float32(qLen) < threshold {
		minLen++
	}

	maxLenF := math.Ceil(float64(qLen) / float64(threshold))
	if maxLenF >= float64(math.MaxInt32) {
		maxLen = math.MaxInt32
	} else {
		maxLen = int(maxLenF)
		for maxLen < math.MaxInt32 && float32(qLen)/float32(maxLen+1) >= threshold {
			maxLen++
		}
		for maxLen > qLen && float32(qLen)/float32(maxLen) < threshold {
			maxLen--
		}
	}
	return minLen, maxLen
}

func minOverlapForThreshold(qLen, minLen int, threshold float32) int {
	for c := 1; c <= qLen; c++ {
		dLen := minLen
		if c > dLen {
			dLen = c
		}
		if float32(c)/float32(qLen+dLen-c) >= threshold {
			return c
		}
	}
	return qLen + 1
}

// maxDocLenForOverlap returns the largest integer dLen <= globalMaxLen such that
// simFromCounts(min(cMax, dLen), qLen, dLen) >= threshold (exact float32).
func maxDocLenForOverlap(qLen, cMax, globalMaxLen int, threshold float32) int {
	if cMax <= 0 || threshold <= 0 {
		return globalMaxLen
	}
	if cMax > qLen {
		cMax = qLen
	}
	if float32(cMax)/float32(qLen) < threshold {
		return 0
	}
	est := int(math.Ceil(float64(cMax)/float64(threshold))) + cMax - qLen
	if est > globalMaxLen {
		est = globalMaxLen
	}
	if est < cMax {
		est = cMax
	}
	for est < globalMaxLen && float32(cMax)/float32(qLen+est+1-cMax) >= threshold {
		est++
	}
	for est > cMax && float32(cMax)/float32(qLen+est-cMax) < threshold {
		est--
	}
	return est
}

func prepareAcc(scratch *SearchScratch, numSlots int, useCounts32 bool) (epoch, epochPrefix uint32) {
	if cap(scratch.acc) < numSlots {
		scratch.acc = make([]uint32, numSlots)
		scratch.epoch = 0
	} else if len(scratch.acc) < numSlots {
		oldLen := len(scratch.acc)
		scratch.acc = scratch.acc[:numSlots]
		clear(scratch.acc[oldLen:])
	}
	if useCounts32 {
		if cap(scratch.counts32) < numSlots {
			scratch.counts32 = make([]uint32, numSlots)
		} else if len(scratch.counts32) < numSlots {
			scratch.counts32 = scratch.counts32[:numSlots]
		}
	}
	scratch.epoch++
	if scratch.epoch > 0xFFFF || scratch.epoch == 0 {
		clear(scratch.acc)
		scratch.epoch = 1
	}
	return scratch.epoch, scratch.epoch << accEpochShift
}

func readAccCount(acc, counts32 []uint32, slot uint32, useCounts32 bool) int {
	if useCounts32 {
		return int(counts32[slot])
	}
	return int(acc[slot] & accCountMask)
}

func incRawAcc(acc, counts32 []uint32, slot, epoch, epochPrefix uint32, useCounts32 bool) {
	v := acc[slot]
	if v>>accEpochShift != epoch {
		if useCounts32 {
			acc[slot] = epochPrefix
			counts32[slot] = 1
		} else {
			acc[slot] = epochPrefix | 1
		}
		return
	}
	if useCounts32 {
		counts32[slot]++
	} else {
		acc[slot] = v + 1
	}
}

// heapEntryWorse returns true if a ranks worse than b (min-heap root is the worst of Top-K).
func heapEntryWorse(a, b heapEntry) bool {
	if a.similarity != b.similarity {
		return a.similarity < b.similarity
	}
	return a.docID > b.docID
}

func heapSiftUp(h []heapEntry, i int) {
	for i > 0 {
		p := (i - 1) >> 1
		if !heapEntryWorse(h[i], h[p]) {
			return
		}
		h[i], h[p] = h[p], h[i]
		i = p
	}
}

func heapSiftDown(h []heapEntry, i int) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		worst := l
		if r := l + 1; r < n && heapEntryWorse(h[r], h[l]) {
			worst = r
		}
		if !heapEntryWorse(h[worst], h[i]) {
			return
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}
