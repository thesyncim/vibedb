package pgfts

import (
	"math"
	"slices"
)

// CountExactInto returns the exact count of documents matching a boolean
// TSQuery (OpLexeme, OpAnd, OpOr, OpNot — no phrases, prefixes, or weights)
// without unpacking term frequencies, computing BM25 scores, reading docLens,
// or materializing a hit slice. For pure conjunctive queries it drives from the
// rarest term and skip-advances whole BP128 blocks. When isDead is non-nil,
// matching documents for which isDead returns true are excluded. Returns
// handled=false for unsupported query shapes. Warm calls with isDead == nil
// execute with 0 B/op, 0 allocs/op.
func (idx *BP128Index) CountExactInto(q *TSQuery, sc *BP128Scratch, isDead func(uint32) bool) (int64, bool, error) {
	return idx.countExactInternal(q, sc, isDead, nil)
}

func (idx *BP128Index) countExactInternal(q *TSQuery, sc *BP128Scratch, isDead func(uint32) bool, deadBits []uint64) (int64, bool, error) {
	if idx == nil {
		return 0, false, nil
	}
	if q == nil || q.Empty() || idx.numDocs == 0 {
		return 0, true, nil
	}
	if !SupportsExactBP128Query(q) {
		return 0, false, nil
	}
	if sc == nil {
		var local BP128Scratch
		sc = &local
	}
	// Fast path: pure conjunctive AND / single-lexeme query with rarest-term driving.
	if pureBP128Node(q, q.Root, OpAnd) {
		sc.terms = sc.terms[:0]
		allFound := collectConjunctiveBP128Terms(idx, q, q.Root, &sc.terms)
		if !allFound {
			return 0, true, nil
		}
		if len(sc.terms) == 0 {
			return 0, false, nil
		}
		slices.Sort(sc.terms)
		sc.terms = compactTermIDs(sc.terms)
		u := len(sc.terms)
		if u == 1 && isDead == nil && len(deadBits) == 0 {
			// Builders record the exact posting count. Unmarshal checks
			// it against the block counts before publishing the index.
			return int64(idx.termDF[sc.terms[0]]), true, nil
		}
		// Order cursors by ascending term document frequency so the rarest term drives.
		for i := 1; i < u; i++ {
			ti := sc.terms[i]
			df := idx.termDF[ti]
			j := i
			for j > 0 && idx.termDF[sc.terms[j-1]] > df {
				sc.terms[j] = sc.terms[j-1]
				j--
			}
			sc.terms[j] = ti
		}
		sc.cursors = resizeCursors(sc.cursors, u)
		for i, ti := range sc.terms {
			bs := int(idx.termBlockOffs[ti])
			be := int(idx.termBlockOffs[ti+1])
			if bs >= be {
				return 0, true, nil
			}
			c := &sc.cursors[i]
			c.termIdx = ti
			c.blockStart = bs
			c.blockEnd = be
			c.positive = true
			c.exhausted = false
			idx.loadBlockDocs(c, bs)
		}
		cursors := sc.cursors[:u]
		var count int64
		if u == 1 {
			c0 := &cursors[0]
			for !c0.exhausted {
				for i := c0.docIdx; i < c0.docCount; i++ {
					id := c0.docs[i]
					if !bp128DocIsDead(id, isDead, deadBits) {
						count++
					}
				}
				next := c0.blockIdx + 1
				if next >= c0.blockEnd {
					break
				}
				idx.loadBlockDocs(c0, next)
			}
			return count, true, nil
		}
		c0 := &cursors[0]
		for !c0.exhausted {
			target := c0.curDoc
			aligned := true
			for i := 1; i < u; i++ {
				ci := &cursors[i]
				if ci.curDoc < target {
					idx.advanceCursorDocs(ci, target)
				}
				if ci.exhausted {
					return count, true, nil
				}
				if ci.curDoc > target {
					target = ci.curDoc
					aligned = false
					break
				}
			}
			if !aligned {
				idx.advanceCursorDocs(c0, target)
				continue
			}
			if !bp128DocIsDead(target, isDead, deadBits) {
				count++
			}
			idx.advanceCursorDocs(c0, target+1)
		}
		return count, true, nil
	}

	// General exact boolean count (OR / NOT / mixed) with zero TF decode or BM25 scoring.
	binding := bp128Binding{base: idx}
	binding.bind(q, sc)
	cursors := sc.cursors
	if !bp128HasMatchableDoc(q, q.Root, sc.nodeTerm) {
		return 0, true, nil
	}
	if !bp128RequiresPositiveMatch(q, q.Root, false) {
		return 0, false, nil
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
				idx.advanceCursorDocs(c, minDoc)
			}
		}
		if evalBP128Node(q, q.Root, sc.nodeTerm, cursors, minDoc) {
			if !bp128DocIsDead(minDoc, isDead, deadBits) {
				count++
			}
		}
		for i := range cursors {
			c := &cursors[i]
			if c.positive && !c.exhausted && c.curDoc == minDoc {
				idx.advanceCursorDocs(c, minDoc+1)
			}
		}
	}
	return count, true, nil
}

func collectConjunctiveBP128Terms(idx *BP128Index, q *TSQuery, nodeIdx int32, dst *[]int) bool {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		ti := idx.findTerm(q.Arena[n.LexOff : n.LexOff+n.LexLen])
		if ti < 0 {
			return false
		}
		*dst = append(*dst, ti)
		return true
	case OpAnd:
		return collectConjunctiveBP128Terms(idx, q, n.Left, dst) &&
			collectConjunctiveBP128Terms(idx, q, n.Right, dst)
	default:
		return false
	}
}
