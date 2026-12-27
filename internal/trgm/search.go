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
		listIdx, ok := idx.dict.Get(t)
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
					listIdx, ok := idx.dict.Get(vt)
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

	m := idx.resolveQueryTermsLocked(scratch)
	if m < tMin {
		return scratch.hits
	}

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
			nb := len(p.blocks)
			for bi := 0; bi <= nb; bi++ {
				var slots []uint32
				if bi < nb {
					blk := p.blocks[bi]
					sz := uint32(blk.bitWidth) * 16
					decodeBP128Impl(&scratch.blockBuf, p.packed[blk.offset:blk.offset+sz], blk.firstSlot, blk.bitWidth)
					slots = scratch.blockBuf[:]
				} else if p.tailCount > 0 {
					slots = decodeTailSlots(p, &scratch.tailBuf)
				} else {
					break
				}
				for _, s := range slots {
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
		if !canMeetThreshold(c, remAfterPrefix, qLen, dLen, threshold) {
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
					if !canMeetThreshold(c, remAfter, qLen, dLen, threshold) {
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
			listIdx, ok := idx.dict.Get(t)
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

// --- Exact Jaccard bounds and accumulator helpers --------------------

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
