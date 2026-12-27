package pgfts

import (
	"math"
	"slices"
)

// SearchBM25Into evaluates disjunctive Okapi BM25 top-k scoring over all
// positive non-negated terms of q using exact Block-Max WAND pruning.
// Warm calls reusing dst and scratch execute with 0 B/op, 0 allocs/op.
func (idx *BP128Index) SearchBM25Into(q *TSQuery, k int, dst []BM25Hit, sc *BP128Scratch) ([]BM25Hit, error) {
	if idx == nil || q == nil || q.Empty() || k <= 0 || idx.numDocs == 0 {
		return dst[:0], nil
	}
	if sc == nil {
		var local BP128Scratch
		sc = &local
	}
	sc.terms = sc.terms[:0]
	collectBM25Terms(idx, q, q.Root, &sc.terms)
	if len(sc.terms) == 0 {
		return dst[:0], nil
	}
	slices.Sort(sc.terms)
	sc.terms = compactTermIDs(sc.terms)
	sc.cursors = resizeCursors(sc.cursors, len(sc.terms))
	active := 0
	for _, ti := range sc.terms {
		bs := int(idx.termBlockOffs[ti])
		be := int(idx.termBlockOffs[ti+1])
		if bs >= be {
			continue
		}
		c := &sc.cursors[active]
		c.termIdx = ti
		c.idf = bm25IDF(idx.numDocs, int(idx.termDF[ti]))
		c.blockStart = bs
		c.blockEnd = be
		c.termMax = idx.termUpperBound(bs, be, c.idf, idx.avgDocLen)
		c.exhausted = false
		idx.loadBlock(c, bs, idx.avgDocLen)
		active++
	}
	cursors := sc.cursors[:active]
	if active == 0 {
		return dst[:0], nil
	}

	if cap(dst) < k {
		dst = make([]BM25Hit, 0, k)
	} else {
		dst = dst[:0]
	}
	threshold := 0.0

	// Exact Block-Max WAND loop (zero false negatives).
	for {
		// Find minimum curDoc across active cursors and sum remaining upper bounds.
		minDoc := uint32(math.MaxUint32)
		totalMax := 0.0
		live := 0
		for i := range cursors {
			c := &cursors[i]
			if c.exhausted {
				continue
			}
			live++
			if c.curDoc < minDoc {
				minDoc = c.curDoc
			}
			totalMax += c.termMax
		}
		if live == 0 || (len(dst) == k && bmwCannotBeat(totalMax, float32(threshold))) {
			break
		}
		// Compute tight block-max sum for minDoc (only cursors whose current block can contain minDoc).
		// Any cursor with curDoc == minDoc contributes its exact score; cursors ahead cannot match minDoc.
		docScore := 0.0
		dl := idx.docLens[minDoc]
		for i := range cursors {
			c := &cursors[i]
			if c.exhausted || c.curDoc != minDoc {
				continue
			}
			docScore += bm25Score(c.idf, c.curTF, dl, idx.avgDocLen)
			idx.advanceCursor(c, minDoc+1, idx.avgDocLen)
		}
		if docScore > 0 && (len(dst) < k || docScore > threshold) {
			dst, threshold = insertBM25Hit(dst, k, minDoc, float32(docScore))
		}
	}
	return dst, nil
}

// SearchBM25ExactInto evaluates an exact PostgreSQL boolean TSQuery
// (OpLexeme, OpAnd, OpOr, OpNot — no phrases, prefixes, or weights) against idx
// and returns the top-k matching documents scored by exact Okapi BM25 over
// positive matching terms. Returns handled=false for unsupported query shapes
// so callers fall back cleanly to pgfts.Match or tin.
func (idx *BP128Index) SearchBM25ExactInto(q *TSQuery, k int, dst []BM25Hit, sc *BP128Scratch) ([]BM25Hit, bool, error) {
	return idx.searchBM25ExactInternal(q, k, nil, dst, sc)
}

// SearchBM25GlobalInto evaluates an exact boolean TSQuery using exact
// cluster-wide global BM25 statistics (global.TotalDocs, global.AvgDocLen, and
// global.TermDF) with exact Block-Max WAND pruning. Returns handled=false for
// unsupported query shapes. Warm calls execute with 0 B/op, 0 allocs/op.
func (idx *BP128Index) SearchBM25GlobalInto(q *TSQuery, k int, global *BP128GlobalParams, dst []BM25Hit, sc *BP128Scratch) ([]BM25Hit, bool, error) {
	if global == nil || global.TotalDocs == 0 {
		return dst[:0], true, nil
	}
	return idx.searchBM25ExactInternal(q, k, global, dst, sc)
}

func (idx *BP128Index) searchBM25ExactInternal(q *TSQuery, k int, global *BP128GlobalParams, dst []BM25Hit, sc *BP128Scratch) ([]BM25Hit, bool, error) {
	if idx == nil {
		return dst[:0], false, nil
	}
	if q == nil || q.Empty() || k <= 0 || idx.numDocs == 0 {
		return dst[:0], true, nil
	}
	if !SupportsExactBP128Query(q) {
		return dst[:0], false, nil
	}
	// Pure disjunctive OR queries run the fastest WAND loop directly.
	if global == nil && pureBP128Node(q, q.Root, OpOr) {
		hits, err := idx.SearchBM25Into(q, k, dst, sc)
		return hits, true, err
	}
	if sc == nil {
		var local BP128Scratch
		sc = &local
	}
	binding := bp128Binding{base: idx, global: global, docs: float64(idx.numDocs), avg: idx.avgDocLen}
	if global != nil {
		binding.globalQuery = q
		binding.docs, binding.avg = float64(global.TotalDocs), global.AvgDocLen
	}
	binding.bind(q, sc)
	avgDocLen := binding.avg
	cursors := sc.cursors

	// Determine whether the query can match any document without a positive cursor
	// (e.g. `!missing`). Refuse top-K global scan if root matches empty set of cursors.
	if !bp128HasMatchableDoc(q, q.Root, sc.nodeTerm) {
		return dst[:0], true, nil
	}
	// If root can match a doc with NO positive terms (e.g. pure negation `!foo`),
	// decline cleanly to fallback so caller preserves full document set semantics.
	if !bp128RequiresPositiveMatch(q, q.Root, false) {
		return dst[:0], false, nil
	}

	if cap(dst) < k {
		dst = make([]BM25Hit, 0, k)
	} else {
		dst = dst[:0]
	}
	threshold := 0.0
	for {
		minDoc := uint32(math.MaxUint32)
		totalMax := 0.0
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
			totalMax += c.termMax
		}
		if livePos == 0 || (len(dst) == k && bmwCannotBeat(totalMax, float32(threshold))) {
			break
		}
		// Advance any negated cursors up to minDoc so exact AST eval sees their state.
		for i := range cursors {
			c := &cursors[i]
			if !c.positive && !c.exhausted && c.curDoc < minDoc {
				idx.advanceCursor(c, minDoc, avgDocLen)
			}
		}
		matched := evalBP128Node(q, q.Root, sc.nodeTerm, cursors, minDoc)
		docScore := 0.0
		if matched {
			dl := idx.docLens[minDoc]
			for i := range cursors {
				c := &cursors[i]
				if c.positive && !c.exhausted && c.curDoc == minDoc {
					docScore += bm25Score(c.idf, c.curTF, dl, avgDocLen)
				}
			}
			if len(dst) < k || docScore > threshold {
				dst, threshold = insertBM25Hit(dst, k, minDoc, float32(docScore))
			}
		}
		// Advance all positive cursors sitting on minDoc.
		for i := range cursors {
			c := &cursors[i]
			if c.positive && !c.exhausted && c.curDoc == minDoc {
				idx.advanceCursor(c, minDoc+1, avgDocLen)
			}
		}
	}
	return dst, true, nil
}

func insertBM25Hit(dst []BM25Hit, k int, docID uint32, score float32) ([]BM25Hit, float64) {
	pos := len(dst)
	for pos > 0 && bmwBetter(docID, score, dst[pos-1]) {
		pos--
	}
	if pos >= k {
		return dst, float64(dst[k-1].Score)
	}
	if len(dst) < k {
		dst = append(dst, BM25Hit{})
	}
	copy(dst[pos+1:], dst[pos:])
	dst[pos] = BM25Hit{DocID: docID, Score: score}
	if len(dst) == k {
		return dst, float64(dst[k-1].Score)
	}
	return dst, 0
}
