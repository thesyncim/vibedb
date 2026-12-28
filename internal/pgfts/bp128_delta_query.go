package pgfts

import "math"

// Delta cursors store only values. The overlay supplies the pools for each read.
type bp128DeltaCursor struct {
	termID    int
	idf       float64
	curNode   int32
	curDoc    uint32
	curTF     uint32
	positive  bool
	exhausted bool
}

func (d *BP128DeltaOverlay) advanceCursor(c *bp128DeltaCursor, target uint32) {
	if c.exhausted || c.curDoc >= target {
		return
	}
	pool := d.postPool
	idx := pool[c.curNode].next
	var docID, tf uint32
	for idx >= 0 {
		docID, tf = decodeBP128PostingNode(pool[idx], d.baseDocs, d.postOverflow)
		if docID >= target {
			break
		}
		idx = pool[idx].next
	}
	if idx < 0 {
		c.curNode = -1
		c.exhausted = true
		return
	}
	c.curNode = idx
	c.curDoc = docID
	c.curTF = tf
}

func (d *BP128DeltaOverlay) loadCursor(c *bp128DeltaCursor, tid int, positive bool, idf float64) {
	head := d.termPostHead[tid]
	c.termID = tid
	c.idf = idf
	c.positive = positive
	if head < 0 {
		c.curNode = -1
		c.exhausted = true
		return
	}
	c.curNode = head
	c.exhausted = false
	c.curDoc, c.curTF = decodeBP128PostingNode(d.postPool[head], d.baseDocs, d.postOverflow)
}

func (q *TSQuery) evalBP128DeltaNode(nodeIdx int32, nodeTerm []int, cursors []bp128DeltaCursor, docID uint32) bool {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		ci := nodeTerm[nodeIdx]
		if ci < 0 {
			return false
		}
		c := &cursors[ci]
		return !c.exhausted && c.curDoc == docID
	case OpNot:
		return !q.evalBP128DeltaNode(n.Left, nodeTerm, cursors, docID)
	case OpAnd:
		return q.evalBP128DeltaNode(n.Left, nodeTerm, cursors, docID) &&
			q.evalBP128DeltaNode(n.Right, nodeTerm, cursors, docID)
	case OpOr:
		return q.evalBP128DeltaNode(n.Left, nodeTerm, cursors, docID) ||
			q.evalBP128DeltaNode(n.Right, nodeTerm, cursors, docID)
	default:
		return false
	}
}

func (d *BP128DeltaOverlay) countExactInto(q *TSQuery, sc *BP128Scratch) int64 {
	if d == nil || d.LiveDeltaDocs() == 0 {
		return 0
	}
	binding := bp128Binding{delta: d}
	binding.bind(q, sc)
	cursors, nodeTerm := sc.deltaCursors, sc.deltaNodeTerm
	if !q.hasMatchableDoc(q.Root, nodeTerm) {
		return 0
	}
	var count int64
	for {
		minDoc := uint32(math.MaxUint32)
		livePos := 0
		for i := range cursors {
			c := &cursors[i]
			if c.exhausted || !c.positive {
				continue
			}
			livePos++
			if c.curDoc < minDoc {
				minDoc = c.curDoc
			}
		}
		if livePos == 0 {
			break
		}
		for i := range cursors {
			c := &cursors[i]
			if !c.positive && !c.exhausted && c.curDoc < minDoc {
				d.advanceCursor(c, minDoc)
			}
		}
		if q.evalBP128DeltaNode(q.Root, nodeTerm, cursors, minDoc) {
			if !d.IsDeltaDead(minDoc) {
				count++
			}
		}
		for i := range cursors {
			c := &cursors[i]
			if c.positive && !c.exhausted && c.curDoc == minDoc {
				d.advanceCursor(c, minDoc+1)
			}
		}
	}
	return count
}

func (q *TSQuery) supportsDeltaSearch() bool {
	return SupportsExactBP128Query(q) && q.requiresPositiveMatch(q.Root, false)
}

// CountExactWithDeltaInto returns the exact live count of documents matching q
// across the immutable base BP128Index and incremental BP128DeltaOverlay.
// Warm calls execute with 0 B/op, 0 allocs/op.
func CountExactWithDeltaInto(base *BP128Index, delta *BP128DeltaOverlay, q *TSQuery, sc *BP128Scratch) (int64, bool, error) {
	if delta == nil || delta.IsEmpty() {
		return base.CountExactInto(q, sc, nil)
	}
	if base == nil {
		return 0, false, nil
	}
	if q == nil || q.Empty() {
		return 0, true, nil
	}
	if !q.supportsDeltaSearch() {
		return 0, false, nil
	}
	return base.countWithDelta(delta, q, sc)
}

func (base *BP128Index) countWithDelta(delta *BP128DeltaOverlay, q *TSQuery, sc *BP128Scratch) (int64, bool, error) {
	if sc == nil {
		var local BP128Scratch
		sc = &local
	}
	var total int64
	if base.numDocs > 0 {
		var deadBits []uint64
		if delta.deadBaseCount > 0 {
			deadBits = delta.deadBase
		}
		bc, handled, err := base.countExactInternal(q, sc, nil, deadBits)
		if err != nil || !handled {
			return 0, handled, err
		}
		total += bc
	}
	if delta.LiveDeltaDocs() > 0 {
		total += delta.countExactInto(q, sc)
	}
	return total, true, nil
}

// SearchBM25ExactWithDeltaInto evaluates an exact boolean TSQuery across base
// and delta, computing exact live BM25 IDF and avgDocLen (excluding tombstoned
// docs) and returning the merged top-k hits. Warm calls execute with 0 B/op,
// 0 allocs/op.
func SearchBM25ExactWithDeltaInto(base *BP128Index, delta *BP128DeltaOverlay, q *TSQuery, k int, dst []BM25Hit, sc *BP128Scratch) ([]BM25Hit, bool, error) {
	if delta == nil || delta.IsEmpty() {
		return base.SearchBM25ExactInto(q, k, dst, sc)
	}
	if base == nil {
		return dst[:0], false, nil
	}
	if q == nil || q.Empty() || k <= 0 {
		return dst[:0], true, nil
	}
	if !q.supportsDeltaSearch() {
		return dst[:0], false, nil
	}
	return base.searchWithDelta(delta, q, k, dst, sc)
}

func (base *BP128Index) searchWithDelta(delta *BP128DeltaOverlay, q *TSQuery, k int, dst []BM25Hit, sc *BP128Scratch) ([]BM25Hit, bool, error) {
	liveN := base.numDocs - delta.deadBaseCount + delta.LiveDeltaDocs()
	if liveN <= 0 {
		return dst[:0], true, nil
	}
	liveTotalLen := delta.liveLength(base.totalDocLen)
	liveAvgLen := float64(liveTotalLen) / float64(liveN)

	if sc == nil {
		var local BP128Scratch
		sc = &local
	}
	if cap(dst) < k {
		dst = make([]BM25Hit, 0, k)
	} else {
		dst = dst[:0]
	}

	binding := bp128Binding{base: base, delta: delta, docs: float64(liveN), avg: liveAvgLen}
	binding.bind(q, sc)
	var deadBits []uint64
	if delta.deadBaseCount > 0 {
		deadBits = delta.deadBase
	}
	var k1BOverAvg float64
	if liveAvgLen > 0 {
		k1BOverAvg = bp128DefaultK1 * bp128DefaultB / liveAvgLen
	}
	threshold := 0.0
	baseCursors := sc.cursors
	if base.numDocs > 0 && q.hasMatchableDoc(q.Root, sc.nodeTerm) {
		for {
			minDoc := uint32(math.MaxUint32)
			totalMax := 0.0
			docBlockUpper := 0.0
			livePos := 0
			for i := range baseCursors {
				c := &baseCursors[i]
				if c.exhausted || !c.positive {
					continue
				}
				livePos++
				if c.curDoc < minDoc {
					minDoc = c.curDoc
					docBlockUpper = c.blockMax
				} else if c.curDoc == minDoc {
					docBlockUpper += c.blockMax
				}
				totalMax += c.termMax
			}
			heapFull := len(dst) == k
			thF32 := float32(threshold)
			if livePos == 0 || (heapFull && bmwCannotBeat(totalMax, thF32)) {
				break
			}
			if !bp128BitsetTest(deadBits, minDoc) && (!heapFull || !bmwCannotBeat(docBlockUpper, thF32)) {
				for i := range baseCursors {
					c := &baseCursors[i]
					if !c.positive && !c.exhausted && c.curDoc < minDoc {
						base.advanceCursor(c, minDoc, liveAvgLen)
					}
				}
				if q.evalBP128Node(q.Root, sc.nodeTerm, baseCursors, minDoc) {
					dl := base.docLens[minDoc]
					fastOK := !heapFull
					if heapFull {
						fastScore := 0.0
						for i := range baseCursors {
							c := &baseCursors[i]
							if c.positive && !c.exhausted && c.curDoc == minDoc {
								fastScore += bm25ScoreFast(c.idf*(bp128DefaultK1+1.0), c.curTF, dl, k1BOverAvg)
							}
						}
						fastOK = !bmwCannotBeat(fastScore, thF32)
					}
					if fastOK {
						docScore := 0.0
						for i := range baseCursors {
							c := &baseCursors[i]
							if c.positive && !c.exhausted && c.curDoc == minDoc {
								docScore += bm25Score(c.idf, c.curTF, dl, liveAvgLen)
							}
						}
						if !heapFull || docScore > threshold {
							dst, threshold = insertBM25Hit(dst, k, minDoc, float32(docScore))
						}
					}
				}
			}
			for i := range baseCursors {
				c := &baseCursors[i]
				if c.positive && !c.exhausted && c.curDoc == minDoc {
					base.advanceCursor(c, minDoc+1, liveAvgLen)
				}
			}
		}
	}

	deltaCursors := sc.deltaCursors
	if delta.LiveDeltaDocs() > 0 && q.hasMatchableDoc(q.Root, sc.deltaNodeTerm) {
		for {
			minDoc := uint32(math.MaxUint32)
			livePos := 0
			for i := range deltaCursors {
				c := &deltaCursors[i]
				if c.exhausted || !c.positive {
					continue
				}
				livePos++
				if c.curDoc < minDoc {
					minDoc = c.curDoc
				}
			}
			if livePos == 0 {
				break
			}
			if !delta.IsDeltaDead(minDoc) {
				for i := range deltaCursors {
					c := &deltaCursors[i]
					if !c.positive && !c.exhausted && c.curDoc < minDoc {
						delta.advanceCursor(c, minDoc)
					}
				}
				if q.evalBP128DeltaNode(q.Root, sc.deltaNodeTerm, deltaCursors, minDoc) {
					dl := delta.deltaDocLens[minDoc-delta.baseDocs]
					heapFull := len(dst) == k
					fastOK := !heapFull
					if heapFull {
						fastScore := 0.0
						for i := range deltaCursors {
							c := &deltaCursors[i]
							if c.positive && !c.exhausted && c.curDoc == minDoc {
								fastScore += bm25ScoreFast(c.idf*(bp128DefaultK1+1.0), c.curTF, dl, k1BOverAvg)
							}
						}
						fastOK = !bmwCannotBeat(fastScore, float32(threshold))
					}
					if fastOK {
						docScore := 0.0
						for i := range deltaCursors {
							c := &deltaCursors[i]
							if c.positive && !c.exhausted && c.curDoc == minDoc {
								docScore += bm25Score(c.idf, c.curTF, dl, liveAvgLen)
							}
						}
						if !heapFull || docScore > threshold {
							dst, threshold = insertBM25Hit(dst, k, minDoc, float32(docScore))
						}
					}
				}
			}
			for i := range deltaCursors {
				c := &deltaCursors[i]
				if c.positive && !c.exhausted && c.curDoc == minDoc {
					delta.advanceCursor(c, minDoc+1)
				}
			}
		}
	}
	return dst, true, nil
}
