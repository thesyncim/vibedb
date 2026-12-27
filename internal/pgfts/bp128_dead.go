package pgfts

import "math/bits"

func bp128DocIsDead(docID uint32, isDead func(uint32) bool, deadBits []uint64) bool {
	return bp128BitsetTest(deadBits, docID) || (isDead != nil && isDead(docID))
}

func bp128BitsetTest(bits []uint64, docID uint32) bool {
	w := int(docID >> 6)
	if w >= len(bits) {
		return false
	}
	return (bits[w] & (uint64(1) << (docID & 63))) != 0
}

func bp128BitsetSet(bits []uint64, docID uint32) ([]uint64, bool) {
	w := int(docID >> 6)
	if w >= len(bits) {
		grow := make([]uint64, w+1)
		copy(grow, bits)
		bits = grow
	}
	mask := uint64(1) << (docID & 63)
	if (bits[w] & mask) != 0 {
		return bits, false
	}
	bits[w] |= mask
	return bits, true
}

func (idx *BP128Index) countDeadInTerm(ti int, deadBits []uint64, deadMinDoc, deadMaxDoc uint32) int {
	if len(deadBits) == 0 || ti < 0 || ti >= len(idx.termDF) {
		return 0
	}
	bs := int(idx.termBlockOffs[ti])
	be := int(idx.termBlockOffs[ti+1])
	if bs >= be {
		return 0
	}
	var c bp128Cursor
	c.blockStart = bs
	dead := 0
	for bi := bs; bi < be; bi++ {
		firstDoc := uint32(0)
		if bi > bs {
			firstDoc = idx.blockMeta[bi-1].lastDocID + 1
		}
		lastDoc := idx.blockMeta[bi].lastDocID
		if !bp128BlockHasAnyDead(deadBits, deadMinDoc, deadMaxDoc, firstDoc, lastDoc) {
			continue
		}
		idx.loadBlockDocs(&c, bi)
		for i := range c.docCount {
			if bp128BitsetTest(deadBits, c.docs[i]) {
				dead++
			}
		}
	}
	return dead
}

func bp128DeadBitRange(bitsSlice []uint64) (minDoc, maxDoc uint32, ok bool) {
	first := -1
	last := -1
	for i, w := range bitsSlice {
		if w != 0 {
			if first < 0 {
				first = i
			}
			last = i
		}
	}
	if first < 0 {
		return 0, 0, false
	}
	minDoc = uint32(first*64 + bits.TrailingZeros64(bitsSlice[first]))
	maxDoc = uint32(last*64 + bits.Len64(bitsSlice[last]) - 1)
	return minDoc, maxDoc, true
}

func bp128BitsetAnyInRange(bitsSlice []uint64, lo, hi uint32) bool {
	if lo > hi || len(bitsSlice) == 0 {
		return false
	}
	wLo := int(lo >> 6)
	if wLo >= len(bitsSlice) {
		return false
	}
	wHi := int(hi >> 6)
	if wHi >= len(bitsSlice) {
		wHi = len(bitsSlice) - 1
		hi = uint32(wHi*64 + 63)
	}
	loMask := ^uint64(0) << (lo & 63)
	hiMask := ^uint64(0) >> (63 - (hi & 63))
	if wLo == wHi {
		return (bitsSlice[wLo] & loMask & hiMask) != 0
	}
	if (bitsSlice[wLo] & loMask) != 0 {
		return true
	}
	for w := wLo + 1; w < wHi; w++ {
		if bitsSlice[w] != 0 {
			return true
		}
	}
	return (bitsSlice[wHi] & hiMask) != 0
}

func bp128BlockHasAnyDead(deadBase []uint64, minDead, maxDead, firstDoc, lastDoc uint32) bool {
	if lastDoc < minDead || firstDoc > maxDead {
		return false
	}
	return bp128BitsetAnyInRange(deadBase, firstDoc, lastDoc)
}
