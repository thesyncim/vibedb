package trgm

// --- Posting list decoding & block-skipping SIMD intersection helpers --------

func (idx *TrigramIndex) resolveQueryTermsLocked(scratch *SearchScratch) int {
	scratch.terms = scratch.terms[:0]
	for _, t := range scratch.queryTrgms {
		listIdx, ok := idx.dict.Get(t)
		if !ok {
			continue
		}
		if df := idx.postings[listIdx].totalDocs; df > 0 {
			scratch.terms = append(scratch.terms, termPosting{listIdx: listIdx, docFreq: df})
		}
	}
	sortTermsByFreq(scratch.terms)
	return len(scratch.terms)
}

func canMeetThreshold(c, remAfter, qLen, dLen int, threshold float32) bool {
	cMax := c + remAfter
	if cMax > dLen {
		cMax = dLen
	}
	return simFromCounts(cMax, qLen, dLen) >= threshold
}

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
