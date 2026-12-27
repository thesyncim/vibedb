package pgfts

// bmwCannotBeat reports whether a strictly conservative float64 upper bound is
// mathematically guaranteed unable to enter a full top-K heap whose worst score
// is thresholdF32 (accounting for float32 rounding and tie-breaking).
func bmwCannotBeat(upper float64, thresholdF32 float32) bool {
	// Multiply by (1 + 1e-12) to absorb any float64 summation non-associativity
	// across many query terms; float32 precision is ~1e-7 so this costs zero
	// pruning power while remaining airtight.
	return float32(upper+upper*1e-12) < thresholdF32
}

// bmwBetter reports whether candidate (docID, score) strictly beats worst hit h.
// Tie-break: higher score wins, then lower DocID wins.
func bmwBetter(docID uint32, score float32, h BM25Hit) bool {
	return score > h.Score || (score == h.Score && docID < h.DocID)
}

// bmwSiftDown restores min-heap order starting at i (heap[0] is the worst hit).
func bmwSiftDown(heap []BM25Hit, i int) {
	n := len(heap)
	for {
		left := i*2 + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && bmwBetter(heap[left].DocID, heap[left].Score, heap[right]) {
			worst = right
		}
		if !bmwBetter(heap[i].DocID, heap[i].Score, heap[worst]) {
			break
		}
		heap[i], heap[worst] = heap[worst], heap[i]
		i = worst
	}
}

// bmwMinHeapPush inserts (docID, score) into a min-heap of max capacity k where
// heap[0] is the WORST hit (lowest Score, or highest DocID on tie).
func bmwMinHeapPush(heap []BM25Hit, k int, docID uint32, score float32) []BM25Hit {
	if len(heap) < k {
		heap = append(heap, BM25Hit{DocID: docID, Score: score})
		i := len(heap) - 1
		for i > 0 {
			parent := (i - 1) >> 1
			if bmwBetter(heap[parent].DocID, heap[parent].Score, heap[i]) {
				// parent is better than child -> swap so worst rises to root.
				heap[parent], heap[i] = heap[i], heap[parent]
				i = parent
			} else {
				break
			}
		}
		return heap
	}
	if !bmwBetter(docID, score, heap[0]) {
		return heap
	}
	heap[0] = BM25Hit{DocID: docID, Score: score}
	bmwSiftDown(heap, 0)
	return heap
}

// bmwFinalizeHeap drains the min-heap into dst in descending Score, ascending
// DocID order (zero allocations).
func bmwFinalizeHeap(dst, heap []BM25Hit) []BM25Hit {
	n := len(heap)
	if n == 0 {
		return dst[:0]
	}
	if cap(dst) < n {
		dst = make([]BM25Hit, n)
	} else {
		dst = dst[:n]
	}
	for out := n - 1; out >= 0; out-- {
		dst[out] = heap[0]
		last := len(heap) - 1
		heap[0] = heap[last]
		heap = heap[:last]
		bmwSiftDown(heap, 0)
	}
	return dst
}

// findBlockAt returns the first block index bi in [start, c.blockEnd) whose
// lastDocID >= target, or c.blockEnd if none exists. Uses exponential galloping
// followed by binary search (zero block unpacking).
func (m *BP128BMWIndex) findBlockAt(c *bmwCursor, start int, target uint32) int {
	bm := m.idx.blockMeta
	end := c.blockEnd
	if start >= end {
		return end
	}
	if bm[start].lastDocID >= target {
		return start
	}
	if start+1 < end && bm[start+1].lastDocID >= target {
		return start + 1
	}
	// Gallop forward.
	lo := start
	step := 1
	hi := start + step
	for hi < end && bm[hi].lastDocID < target {
		lo = hi
		step <<= 1
		hi = lo + step
	}
	if hi >= end {
		hi = end
	} else {
		hi++
	}
	// Binary search in (lo, hi).
	l := lo + 1
	r := hi
	for l < r {
		mid := int(uint(l+r) >> 1)
		if bm[mid].lastDocID < target {
			l = mid + 1
		} else {
			r = mid
		}
	}
	return l
}

func (m *BP128BMWIndex) decodeBlock(c *bmwCursor, bi int, sc *BP128BMWScratch) {
	idx := m.idx
	blk := idx.blockMeta[bi]
	cnt := int(blk.count)
	var prev uint32
	hasPrev := bi > c.blockStart
	if hasPrev {
		prev = idx.blockMeta[bi-1].lastDocID
	}
	rawDocs, rawTFs := idx.blockStreams(blk)
	if cnt == bp128BlockDocs {
		bp128Unpack128Delta1(rawDocs, blk.docBits, hasPrev, prev, &c.docs)
		bp128Unpack128Add1(rawTFs, blk.tfBits, &c.tfs)
	} else {
		bp128UnpackBlockScalar(rawDocs, cnt, blk.docBits, c.docs[:cnt])
		bp128UnpackBlockScalar(rawTFs, cnt, blk.tfBits, c.tfs[:cnt])
		restorePostingTail(c.docs[:cnt], c.tfs[:cnt], hasPrev, prev)
	}
	c.blockIdx = bi
	c.docIdx = 0
	c.docCount = cnt
	c.blockLast = blk.lastDocID
	c.blockMax = m.BlockMaxScore(c.termIdx, bi)
	c.curDoc = c.docs[0]
	c.curTF = c.tfs[0]
	c.decoded = true
	if sc.RecordStats {
		sc.Stats.BlocksDecoded++
	}
}

// advanceSkip advances c to the first posting >= target, skipping intermediate
// 128-doc blocks via galloping/binary search without unpacking them.
func (m *BP128BMWIndex) advanceSkip(c *bmwCursor, target uint32, sc *BP128BMWScratch) {
	if c.exhausted || c.curDoc >= target {
		return
	}
	if !c.decoded || c.blockLast < target {
		start := c.blockIdx + 1
		if !c.decoded {
			start = c.blockIdx
		}
		next := m.findBlockAt(c, start, target)
		if sc.RecordStats {
			skipped := next - start
			if skipped > 0 {
				sc.Stats.BlocksSkipped += uint64(skipped)
			}
		}
		if next >= c.blockEnd {
			c.exhausted = true
			return
		}
		m.decodeBlock(c, next, sc)
	}
	// Advance within the decoded block.
	i := scanDoc(c.docs[:c.docCount], c.docIdx, target)
	if i >= c.docCount {
		next := c.blockIdx + 1
		if next >= c.blockEnd {
			c.exhausted = true
			return
		}
		m.decodeBlock(c, next, sc)
		i = scanDoc(c.docs[:c.docCount], 0, target)
		if i >= c.docCount {
			c.exhausted = true
			return
		}
	}
	c.docIdx = i
	c.curDoc = c.docs[i]
	c.curTF = c.tfs[i]
}

func binarySearchDoc(docs []uint32, lo, hi int, target uint32) int {
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if docs[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// lookupDocAt checks whether c contains target without decoding blocks that
// fail upper-bound pruning. Returns (tf, found).
func (m *BP128BMWIndex) lookupDocAt(c *bmwCursor, target uint32, scoreSoFar, remPrefix float64, heapFull bool, thresholdF32 float32, sc *BP128BMWScratch) (uint32, bool) {
	if c.exhausted {
		return 0, false
	}
	if c.decoded && c.blockLast >= target {
		if c.curDoc > target {
			return 0, false
		}
		if c.curDoc == target {
			return c.curTF, true
		}
	} else {
		start := c.blockStart
		if c.decoded {
			start = c.blockIdx + 1
		}
		bi := m.findBlockAt(c, start, target)
		if bi >= c.blockEnd {
			c.exhausted = true
			return 0, false
		}
		if heapFull && bmwCannotBeat(scoreSoFar+remPrefix+m.BlockMaxScore(c.termIdx, bi), thresholdF32) {
			return 0, false
		}
		m.decodeBlock(c, bi, sc)
	}
	pos := binarySearchDoc(c.docs[:], c.docIdx, c.docCount, target)
	if pos >= c.docCount {
		return 0, false
	}
	c.docIdx = pos
	c.curDoc = c.docs[pos]
	c.curTF = c.tfs[pos]
	if c.curDoc == target {
		return c.curTF, true
	}
	return 0, false
}

// sumCanonicalEvalScores sums evalScores in ascending termIdx order so float64
// addition matches BP128Index bit-for-bit.
func sumCanonicalEvalScores(cursors []bmwCursor, evalIdxs []int, evalScores []float64) float64 {
	if len(evalIdxs) == 1 {
		return evalScores[0]
	}
	for a := 1; a < len(evalIdxs); a++ {
		keyIdx := evalIdxs[a]
		keySc := evalScores[a]
		keyTI := cursors[keyIdx].termIdx
		b := a - 1
		for b >= 0 && cursors[evalIdxs[b]].termIdx > keyTI {
			evalIdxs[b+1] = evalIdxs[b]
			evalScores[b+1] = evalScores[b]
			b--
		}
		evalIdxs[b+1] = keyIdx
		evalScores[b+1] = keySc
	}
	var sum float64
	for _, cs := range evalScores {
		sum += cs
	}
	return sum
}

// spanBlockMax returns the tight upper-bound BM25 score for cursor c across
// all blocks overlapping [firstDoc, lastDoc], scanning up to maxScan blocks
// before falling back to the term-level max. Returns (bound, ok).
func (m *BP128BMWIndex) spanBlockMax(c *bmwCursor, start int, firstDoc, lastDoc uint32, maxScan int) (float64, bool) {
	bj := m.findBlockAt(c, start, firstDoc)
	if bj >= c.blockEnd {
		return 0, false
	}
	bm := m.idx.blockMeta
	bmax := m.BlockMaxScore(c.termIdx, bj)
	if bm[bj].lastDocID >= lastDoc {
		return bmax, true
	}
	scanned := 1
	cur := bj + 1
	for cur < c.blockEnd && scanned < maxScan {
		if sc := m.BlockMaxScore(c.termIdx, cur); sc > bmax {
			bmax = sc
		}
		if bm[cur].lastDocID >= lastDoc {
			return bmax, true
		}
		cur++
		scanned++
	}
	if cur >= c.blockEnd {
		return bmax, true
	}
	return c.termMax, true
}
