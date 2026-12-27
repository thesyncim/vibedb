package trgm

import "math"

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

	m := idx.resolveQueryTermsLocked(scratch)
	if m == 0 {
		return idx.padZeroSimilarityTopKLocked(k, 0, nil, filter, scratch)
	}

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
		if tau > 0 && !canMeetThreshold(c, remAfterPhase1, qLen, dLen, tau) {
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
					if !canMeetThreshold(c, remAfter, qLen, dLen, tau) {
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
