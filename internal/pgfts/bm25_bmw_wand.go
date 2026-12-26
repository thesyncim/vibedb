package pgfts

import (
	"math"
	"slices"
)

// BMWMode selects disjunctive (OR) or conjunctive (AND) matching for
// Block-Max WAND (BMW) top-K BM25 evaluation.
type BMWMode uint8

const (
	// BMWModeOR matches documents containing any query term (disjunctive BM25).
	BMWModeOR BMWMode = iota
	// BMWModeAND matches documents containing all query terms (conjunctive BM25).
	BMWModeAND
)

// BMWStats captures per-query block pruning counters when attached to
// BP128BMWScratch.RecordStats.
type BMWStats struct {
	BlocksTotal   uint64
	BlocksDecoded uint64
	BlocksSkipped uint64
	DocsScored    uint64
}

// BP128BMWIndex augments an immutable BP128Index with quantized uint8
// per-block upper-bound BM25 scores (1 byte per 128-doc block, 0.008 B/posting)
// and exact per-term maxScore bounds for Block-Max WAND + MaxScore DAAT top-K
// search. All backing slices are 100% pointer-free (noscan).
type BP128BMWIndex struct {
	idx       *BP128Index
	blockMaxQ []uint8   // len == len(idx.blockMeta), strictly conservative uint8 impact bound
	termMaxSc []float64 // len == len(idx.termDF), exact monotonic upper bound per term
	avgDrift  float64   // cumulative conservative upper-bound drift ratio from incremental avgDocLen updates (>= 1.0)
}

// BP128BMWScratch holds reusable, pointer-free query state so
// SearchTopKBMWInto executes with 0 B/op, 0 allocs/op on warm calls.
type BP128BMWScratch struct {
	RecordStats bool
	Stats       BMWStats

	terms      []int
	cursors    []bmwCursor
	order      []int // indices into cursors, sorted by ascending termMax
	active     []int // indices into cursors, sorted by ascending curDoc (BMW mode)
	prefixMax  []float64
	tightMax   []float64 // per-non-essential-term block-max bound for active essential block
	evalIdxs   []int     // matched cursor indices during candidate scoring
	evalScores []float64 // cached exact per-cursor scores during candidate scoring
	heap       []BM25Hit
}

type bmwCursor struct {
	termIdx    int
	idf        float64
	idfK1p1    float64
	termMax    float64
	blockStart int
	blockEnd   int
	blockIdx   int
	docIdx     int
	docCount   int
	curDoc     uint32
	curTF      uint32
	blockLast  uint32
	blockMax   float64
	decoded    bool
	exhausted  bool
	docs       [bp128BlockDocs]uint32
	tfs        [bp128BlockDocs]uint32
}

// bm25ScoreFast computes BM25 using precomputed idfK1p1 = idf*(k1+1) and
// k1BOverAvg = k1*b/avgDocLen, replacing the per-posting docLen/avgDocLen
// division with one multiply-add. Callers comparing against a threshold use
// bmwCannotBeat (which adds a 1e-12 cushion) for airtight safety.
func bm25ScoreFast(idfK1p1 float64, tf uint32, dl uint32, k1BOverAvg float64) float64 {
	tff := float64(tf)
	return (idfK1p1 * tff) / (tff + (bp128DefaultK1*(1.0-bp128DefaultB) + k1BOverAvg*float64(dl)))
}

// BuildBP128BMW computes strictly monotonic uint8 block-max BM25 impact scores
// (1 B per 128-doc block) and per-term maximum scores over idx.
// No posting score in any block ever exceeds its quantized upper bound.
func BuildBP128BMW(idx *BP128Index) *BP128BMWIndex {
	if idx == nil {
		return nil
	}
	numTerms := len(idx.termDF)
	numBlocks := len(idx.blockMeta)
	blockMaxQ := make([]uint8, numBlocks)
	termMaxSc := make([]float64, numTerms)
	if numTerms == 0 || numBlocks == 0 || idx.numDocs == 0 {
		return &BP128BMWIndex{
			idx:       idx,
			blockMaxQ: blockMaxQ,
			termMaxSc: termMaxSc,
			avgDrift:  1.0,
		}
	}

	var docs [bp128BlockDocs]uint32
	var tfs [bp128BlockDocs]uint32
	var blkTrueMax []float64
	var maxTermBlocks int
	for ti := range numTerms {
		n := int(idx.termBlockOffs[ti+1] - idx.termBlockOffs[ti])
		if n > maxTermBlocks {
			maxTermBlocks = n
		}
	}
	blkTrueMax = make([]float64, maxTermBlocks)

	for ti := range numTerms {
		bs := int(idx.termBlockOffs[ti])
		be := int(idx.termBlockOffs[ti+1])
		if bs >= be {
			continue
		}
		idf := bm25IDF(idx.numDocs, int(idx.termDF[ti]))
		if idf <= 0 {
			continue
		}
		var termTrueMax float64
		var prev uint32
		hasPrev := false
		for bi := bs; bi < be; bi++ {
			blk := idx.blockMeta[bi]
			cnt := int(blk.count)
			docBytes := bp128PackedBytes(cnt, blk.docBits)
			tfBytes := bp128PackedBytes(cnt, blk.tfBits)
			rawDocs := idx.postings[blk.dataOff : blk.dataOff+uint32(docBytes)]
			rawTFs := idx.postings[blk.dataOff+uint32(docBytes) : blk.dataOff+uint32(docBytes+tfBytes)]
			if cnt == bp128BlockDocs {
				bp128Unpack128Impl(rawDocs, blk.docBits, &docs)
				bp128Unpack128Impl(rawTFs, blk.tfBits, &tfs)
			} else {
				bp128UnpackBlockScalar(rawDocs, cnt, blk.docBits, docs[:cnt])
				bp128UnpackBlockScalar(rawTFs, cnt, blk.tfBits, tfs[:cnt])
			}
			var bmax float64
			for i := range cnt {
				if hasPrev {
					prev = prev + docs[i] + 1
				} else {
					prev = docs[i]
					hasPrev = true
				}
				sc := bm25Score(idf, tfs[i]+1, idx.docLens[prev], idx.avgDocLen)
				if sc > bmax {
					bmax = sc
				}
			}
			blkTrueMax[bi-bs] = bmax
			if bmax > termTrueMax {
				termTrueMax = bmax
			}
		}
		if termTrueMax <= 0 {
			continue
		}
		// Strictly conservative ceiling: Nextafter guarantees dequantized 255 >= termTrueMax.
		termMax := math.Nextafter(termTrueMax, math.Inf(1))
		termMaxSc[ti] = termMax
		invScale := 255.0 / termMax
		for bi := bs; bi < be; bi++ {
			bmax := blkTrueMax[bi-bs]
			if bmax <= 0 {
				blockMaxQ[bi] = 0
				continue
			}
			q := int(math.Ceil(bmax * invScale))
			if q < 1 {
				q = 1
			} else if q > 255 {
				q = 255
			}
			for q < 255 && termMax*(float64(q)/255.0) < bmax {
				q++
			}
			blockMaxQ[bi] = uint8(q)
		}
	}

	return &BP128BMWIndex{
		idx:       idx,
		blockMaxQ: blockMaxQ,
		termMaxSc: termMaxSc,
		avgDrift:  1.0,
	}
}

// Index returns the underlying BP128Index.
func (m *BP128BMWIndex) Index() *BP128Index {
	if m == nil {
		return nil
	}
	return m.idx
}

// ExtraBytes returns the metadata bytes added on top of BP128Index (blockMaxQ + termMaxSc).
func (m *BP128BMWIndex) ExtraBytes() int {
	if m == nil {
		return 0
	}
	return len(m.blockMaxQ) + len(m.termMaxSc)*8
}

// BlockMaxBytes returns the bytes used strictly by quantized uint8 block-max scores.
func (m *BP128BMWIndex) BlockMaxBytes() int {
	if m == nil {
		return 0
	}
	return len(m.blockMaxQ)
}

// ExtraBytesPerPosting returns amortized uint8 block-max bytes per posting (~0.008 B).
func (m *BP128BMWIndex) ExtraBytesPerPosting() float64 {
	if m == nil || m.idx == nil {
		return 0
	}
	tp := m.idx.TotalPostings()
	if tp == 0 {
		return 0
	}
	return float64(len(m.blockMaxQ)) / float64(tp)
}

// BlockMaxScore returns the strictly conservative dequantized upper-bound BM25
// score for block bi of term ti.
func (m *BP128BMWIndex) BlockMaxScore(ti, bi int) float64 {
	q := m.blockMaxQ[bi]
	if q == 0 {
		return 0
	}
	if q == 255 {
		return m.termMaxSc[ti]
	}
	return m.termMaxSc[ti] * (float64(q) / 255.0)
}

// TermMaxScore returns the strictly conservative upper-bound BM25 score for term ti.
func (m *BP128BMWIndex) TermMaxScore(ti int) float64 {
	if m == nil || ti < 0 || ti >= len(m.termMaxSc) {
		return 0
	}
	return m.termMaxSc[ti]
}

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
	n := len(heap)
	i := 0
	for {
		left := i*2 + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && bmwBetter(heap[left].DocID, heap[left].Score, heap[right]) {
			worst = right
		}
		if bmwBetter(heap[i].DocID, heap[i].Score, heap[worst]) {
			heap[i], heap[worst] = heap[worst], heap[i]
			i = worst
		} else {
			break
		}
	}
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
		i := 0
		for {
			left := i*2 + 1
			if left >= last {
				break
			}
			worst := left
			if right := left + 1; right < last && bmwBetter(heap[left].DocID, heap[left].Score, heap[right]) {
				worst = right
			}
			if bmwBetter(heap[i].DocID, heap[i].Score, heap[worst]) {
				heap[i], heap[worst] = heap[worst], heap[i]
				i = worst
			} else {
				break
			}
		}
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
	docBytes := bp128PackedBytes(cnt, blk.docBits)
	tfBytes := bp128PackedBytes(cnt, blk.tfBits)
	rawDocs := idx.postings[blk.dataOff : blk.dataOff+uint32(docBytes)]
	rawTFs := idx.postings[blk.dataOff+uint32(docBytes) : blk.dataOff+uint32(docBytes+tfBytes)]
	if cnt == bp128BlockDocs {
		bp128Unpack128Delta1(rawDocs, blk.docBits, hasPrev, prev, &c.docs)
		bp128Unpack128Add1(rawTFs, blk.tfBits, &c.tfs)
	} else {
		bp128UnpackBlockScalar(rawDocs, cnt, blk.docBits, c.docs[:cnt])
		bp128UnpackBlockScalar(rawTFs, cnt, blk.tfBits, c.tfs[:cnt])
		for i := range cnt {
			if hasPrev {
				prev = prev + c.docs[i] + 1
			} else {
				prev = c.docs[i]
				hasPrev = true
			}
			c.docs[i] = prev
			c.tfs[i]++
		}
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
	i := c.docIdx
	cnt := c.docCount
	for i < cnt && c.docs[i] < target {
		i++
	}
	if i >= cnt {
		next := c.blockIdx + 1
		if next >= c.blockEnd {
			c.exhausted = true
			return
		}
		m.decodeBlock(c, next, sc)
		i = 0
		cnt = c.docCount
		for i < cnt && c.docs[i] < target {
			i++
		}
		if i >= cnt {
			c.exhausted = true
			return
		}
	}
	c.docIdx = i
	c.curDoc = c.docs[i]
	c.curTF = c.tfs[i]
}

// advanceSkipBlockOnly moves c to the first block >= target with blockMax >= minBlockMax
// without decoding skipped blocks. Used by single-term BMW fast path.
func (m *BP128BMWIndex) advanceSkipSingleTerm(c *bmwCursor, k int, heap []BM25Hit, sc *BP128BMWScratch) {
	for {
		if c.exhausted {
			return
		}
		if len(heap) == k && bmwCannotBeat(c.blockMax, heap[0].Score) {
			next := c.blockIdx + 1
			for next < c.blockEnd {
				if !bmwCannotBeat(m.BlockMaxScore(c.termIdx, next), heap[0].Score) {
					break
				}
				if sc.RecordStats {
					sc.Stats.BlocksSkipped++
				}
				next++
			}
			if next >= c.blockEnd {
				c.exhausted = true
				return
			}
			m.decodeBlock(c, next, sc)
			continue
		}
		return
	}
}

// SearchTopKBMWInto evaluates exact Okapi BM25 top-K scoring over terms using
// Block-Max WAND (OR) or block-max upper-bound DAAT intersection (AND).
// Duplicate query terms are deduplicated and scored once, matching
// BP128Index.SearchBM25Into and BP128Index.SearchBM25ExactInto exactly.
// Warm calls reusing dst and sc allocate 0 B/op, 0 allocs/op.
func (m *BP128BMWIndex) SearchTopKBMWInto(
	terms [][]byte,
	mode BMWMode,
	k int,
	dst []BM25Hit,
	sc *BP128BMWScratch,
) ([]BM25Hit, error) {
	if m == nil || m.idx == nil || len(terms) == 0 || k <= 0 || m.idx.numDocs == 0 {
		if sc != nil {
			sc.Stats = BMWStats{}
		}
		return dst[:0], nil
	}
	if sc == nil {
		var local BP128BMWScratch
		sc = &local
	}
	sc.Stats = BMWStats{}
	idx := m.idx

	sc.terms = sc.terms[:0]
	for _, t := range terms {
		ti := idx.findTerm(t)
		if ti < 0 {
			if mode == BMWModeAND {
				return dst[:0], nil
			}
			continue
		}
		sc.terms = append(sc.terms, ti)
	}
	if len(sc.terms) == 0 {
		return dst[:0], nil
	}
	// Sort and deduplicate term IDs (insertion sort for tiny slices, slices.Sort otherwise).
	sortIntsInline(sc.terms)
	u := 0
	for _, ti := range sc.terms {
		if u == 0 || sc.terms[u-1] != ti {
			sc.terms[u] = ti
			u++
		}
	}
	sc.terms = sc.terms[:u]

	if cap(sc.cursors) < u {
		sc.cursors = make([]bmwCursor, u)
	} else {
		sc.cursors = sc.cursors[:u]
	}
	active := 0
	var totalBlocks uint64
	for _, ti := range sc.terms {
		bs := int(idx.termBlockOffs[ti])
		be := int(idx.termBlockOffs[ti+1])
		if bs >= be {
			if mode == BMWModeAND {
				return dst[:0], nil
			}
			continue
		}
		totalBlocks += uint64(be - bs)
		c := &sc.cursors[active]
		c.termIdx = ti
		c.idf = bm25IDF(idx.numDocs, int(idx.termDF[ti]))
		c.idfK1p1 = c.idf * (bp128DefaultK1 + 1.0)
		c.termMax = m.termMaxSc[ti]
		c.blockStart = bs
		c.blockEnd = be
		c.blockIdx = bs
		c.decoded = false
		c.exhausted = false
		c.blockLast = idx.blockMeta[bs].lastDocID
		c.blockMax = m.BlockMaxScore(ti, bs)
		active++
	}
	if sc.RecordStats {
		sc.Stats.BlocksTotal = totalBlocks
	}
	if active == 0 {
		return dst[:0], nil
	}
	cursors := sc.cursors[:active]

	heapCap := min(k, idx.numDocs)
	if cap(sc.heap) < heapCap {
		sc.heap = make([]BM25Hit, 0, heapCap)
	} else {
		sc.heap = sc.heap[:0]
	}
	if cap(sc.evalIdxs) < active {
		sc.evalIdxs = make([]int, 0, active)
	} else {
		sc.evalIdxs = sc.evalIdxs[:0]
	}
	if cap(sc.evalScores) < active {
		sc.evalScores = make([]float64, 0, active)
	} else {
		sc.evalScores = sc.evalScores[:0]
	}
	if cap(sc.order) < active {
		sc.order = make([]int, active)
	} else {
		sc.order = sc.order[:active]
	}
	if cap(sc.active) < active {
		sc.active = make([]int, 0, active)
	} else {
		sc.active = sc.active[:0]
	}
	if cap(sc.prefixMax) < active+1 {
		sc.prefixMax = make([]float64, active+1)
	} else {
		sc.prefixMax = sc.prefixMax[:active+1]
	}
	if cap(sc.tightMax) < active {
		sc.tightMax = make([]float64, active)
	} else {
		sc.tightMax = sc.tightMax[:active]
	}

	if active == 1 {
		m.searchSingleTerm(cursors, heapCap, sc)
		return bmwFinalizeHeap(dst, sc.heap), nil
	}
	if mode == BMWModeAND {
		m.searchAND(cursors, heapCap, sc)
		return bmwFinalizeHeap(dst, sc.heap), nil
	}
	m.searchOR(cursors, heapCap, sc)
	return bmwFinalizeHeap(dst, sc.heap), nil
}

// SearchTSQueryBMWInto evaluates a pure disjunctive (OR) or pure conjunctive
// (AND) unweighted non-prefix TSQuery using Block-Max WAND. Returns
// handled=false for complex boolean shapes (NOT, mixed AND/OR, phrases, prefix,
// weights) so callers can fall back to SearchBM25ExactInto.
func (m *BP128BMWIndex) SearchTSQueryBMWInto(
	q *TSQuery,
	k int,
	dst []BM25Hit,
	sc *BP128BMWScratch,
) ([]BM25Hit, bool, error) {
	if m == nil || m.idx == nil {
		return dst[:0], false, nil
	}
	if q == nil || q.Empty() || k <= 0 || m.idx.numDocs == 0 {
		return dst[:0], true, nil
	}
	if isPureDisjunctiveBP128Node(q, q.Root) {
		var stack [16][]byte
		terms := collectQueryTermsSlice(q, q.Root, stack[:0])
		hits, err := m.SearchTopKBMWInto(terms, BMWModeOR, k, dst, sc)
		return hits, true, err
	}
	if isPureConjunctiveBP128Node(q, q.Root) {
		var stack [16][]byte
		terms := collectQueryTermsSlice(q, q.Root, stack[:0])
		hits, err := m.SearchTopKBMWInto(terms, BMWModeAND, k, dst, sc)
		return hits, true, err
	}
	return dst[:0], false, nil
}

func isPureConjunctiveBP128Node(q *TSQuery, nodeIdx int32) bool {
	if nodeIdx < 0 || int(nodeIdx) >= len(q.Nodes) {
		return false
	}
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		return !n.Prefix && n.WeightMask == 0
	case OpAnd:
		return isPureConjunctiveBP128Node(q, n.Left) && isPureConjunctiveBP128Node(q, n.Right)
	default:
		return false
	}
}

func collectQueryTermsSlice(q *TSQuery, nodeIdx int32, out [][]byte) [][]byte {
	n := q.Nodes[nodeIdx]
	switch n.Op {
	case OpLexeme:
		return append(out, q.Arena[n.LexOff:n.LexOff+n.LexLen])
	case OpAnd, OpOr:
		out = collectQueryTermsSlice(q, n.Left, out)
		return collectQueryTermsSlice(q, n.Right, out)
	default:
		return out
	}
}

func (m *BP128BMWIndex) searchSingleTerm(cursors []bmwCursor, k int, sc *BP128BMWScratch) {
	c := &cursors[0]
	idx := m.idx
	heap := sc.heap
	docLens := idx.docLens
	avgDocLen := idx.avgDocLen
	var k1BOverAvg float64
	if avgDocLen > 0 {
		k1BOverAvg = bp128DefaultK1 * bp128DefaultB / avgDocLen
	}
	idfK1p1 := c.idfK1p1
	for bi := c.blockStart; bi < c.blockEnd; bi++ {
		bmax := m.BlockMaxScore(c.termIdx, bi)
		if bmax <= 0 || (len(heap) == k && bmwCannotBeat(bmax, heap[0].Score)) {
			if sc.RecordStats {
				sc.Stats.BlocksSkipped++
			}
			continue
		}
		m.decodeBlock(c, bi, sc)
		cnt := c.docCount
		if len(heap) < k {
			for i := range cnt {
				docID := c.docs[i]
				score := bm25Score(c.idf, c.tfs[i], docLens[docID], avgDocLen)
				if sc.RecordStats {
					sc.Stats.DocsScored++
				}
				if score > 0 {
					heap = bmwMinHeapPush(heap, k, docID, float32(score))
				}
			}
			continue
		}
		th := heap[0].Score
		for i := range cnt {
			docID := c.docs[i]
			dl := docLens[docID]
			fast := bm25ScoreFast(idfK1p1, c.tfs[i], dl, k1BOverAvg)
			if bmwCannotBeat(fast, th) {
				continue
			}
			score := bm25Score(c.idf, c.tfs[i], dl, avgDocLen)
			if sc.RecordStats {
				sc.Stats.DocsScored++
			}
			if score > 0 {
				heap = bmwMinHeapPush(heap, k, docID, float32(score))
				th = heap[0].Score
			}
		}
	}
	sc.heap = heap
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
	pos := binarySearchDoc(c.docs[:], 0, c.docCount, target)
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

// spanBlockMax returns the tight upper-bound BM25 score for cursor c across
// all blocks overlapping [firstDoc, lastDoc], scanning up to maxScan blocks
// before falling back to the term-level max. Returns (bound, firstBlock, ok).
func (m *BP128BMWIndex) spanBlockMax(c *bmwCursor, start int, firstDoc, lastDoc uint32, maxScan int) (float64, int, bool) {
	bj := m.findBlockAt(c, start, firstDoc)
	if bj >= c.blockEnd {
		return 0, bj, false
	}
	bm := m.idx.blockMeta
	bmax := m.BlockMaxScore(c.termIdx, bj)
	if bm[bj].lastDocID >= lastDoc {
		return bmax, bj, true
	}
	scanned := 1
	cur := bj + 1
	for cur < c.blockEnd && scanned < maxScan {
		if sc := m.BlockMaxScore(c.termIdx, cur); sc > bmax {
			bmax = sc
		}
		if bm[cur].lastDocID >= lastDoc {
			return bmax, bj, true
		}
		cur++
		scanned++
	}
	if cur >= c.blockEnd {
		return bmax, bj, true
	}
	return c.termMax, bj, true
}

func (m *BP128BMWIndex) searchOR(cursors []bmwCursor, k int, sc *BP128BMWScratch) {
	idx := m.idx
	heap := sc.heap
	order := sc.order
	active := sc.active[:0]
	prefixMax := sc.prefixMax
	tightMax := sc.tightMax
	evalIdxs := sc.evalIdxs
	evalScores := sc.evalScores
	docLens := idx.docLens
	avgDocLen := idx.avgDocLen
	var k1BOverAvg float64
	if avgDocLen > 0 {
		k1BOverAvg = bp128DefaultK1 * bp128DefaultB / avgDocLen
	}
	n := len(cursors)

	// Sort order by ascending termMax so non-essential low-IDF terms sit at [0..split-1]
	// and essential high-IDF terms sit at [split..n-1].
	for i := range n {
		order[i] = i
	}
	for i := 1; i < n; i++ {
		key := order[i]
		keyMax := cursors[key].termMax
		j := i - 1
		for j >= 0 && cursors[order[j]].termMax > keyMax {
			order[j+1] = order[j]
			j--
		}
		order[j+1] = key
	}
	prefixMax[0] = 0
	for i := range n {
		prefixMax[i+1] = prefixMax[i] + cursors[order[i]].termMax
	}

	// Warm up cursors once for Block-Max WAND.
	for i := range n {
		c := &cursors[i]
		m.decodeBlock(c, c.blockStart, sc)
		if !c.exhausted {
			active = append(active, i)
		}
	}

	split := 0
	updateSplit := func() {
		if len(heap) < k {
			return
		}
		th := heap[0].Score
		for split < n && bmwCannotBeat(prefixMax[split+1], th) {
			split++
		}
	}

	// Block-Max WAND loop while multiple terms remain essential (or heap is filling).
	for len(active) > 0 {
		if len(heap) == k {
			updateSplit()
			if split >= n {
				break
			}
			if split == n-1 {
				// Switch to ultra-tight single-essential-term block scanner with
				// non-essential block-max pre-checks before decoding ess blocks.
				ess := &cursors[order[n-1]]
				if ess.exhausted {
					break
				}
				startBI := ess.blockIdx
				startDocIdx := ess.docIdx
				nonEssMax := prefixMax[n-1]
				// Subtract any non-essential terms already exhausted.
				for j := range n - 1 {
					if cursors[order[j]].exhausted {
						nonEssMax -= cursors[order[j]].termMax
					}
				}
				for bi := startBI; bi < ess.blockEnd; bi++ {
					th := heap[0].Score
					essBMax := m.BlockMaxScore(ess.termIdx, bi)
					if bmwCannotBeat(nonEssMax+essBMax, th) {
						continue
					}
					// Tighten non-essential upper bound using block-max metadata
					// covering ess block [essFirst, essLast] (zero block unpacking!).
					essLast := idx.blockMeta[bi].lastDocID
					essFirst := uint32(0)
					if bi > ess.blockStart {
						essFirst = idx.blockMeta[bi-1].lastDocID + 1
					}
					tightNonEss := 0.0
					for j := range n - 1 {
						cj := &cursors[order[j]]
						if cj.exhausted {
							tightMax[j] = 0
							continue
						}
						st := cj.blockIdx
						if cj.decoded && cj.blockLast < essFirst {
							st = cj.blockIdx + 1
						}
						bound, _, ok := m.spanBlockMax(cj, st, essFirst, essLast, 4)
						if !ok {
							cj.exhausted = true
							nonEssMax -= cj.termMax
							tightMax[j] = 0
							continue
						}
						tightMax[j] = bound
						tightNonEss += bound
					}
					if bmwCannotBeat(tightNonEss+essBMax, th) {
						continue
					}
					if bi != ess.blockIdx || !ess.decoded {
						m.decodeBlock(ess, bi, sc)
						startDocIdx = 0
					}
					cnt := ess.docCount
					essIDFK1p1 := ess.idfK1p1
					for di := startDocIdx; di < cnt; di++ {
						docID := ess.docs[di]
						dl := docLens[docID]
						essFast := bm25ScoreFast(essIDFK1p1, ess.tfs[di], dl, k1BOverAvg)
						th = heap[0].Score
						if bmwCannotBeat(essFast+tightNonEss, th) {
							continue
						}
						essScore := bm25Score(ess.idf, ess.tfs[di], dl, avgDocLen)
						if bmwCannotBeat(essScore+tightNonEss, th) {
							continue
						}
						evalIdxs = evalIdxs[:0]
						evalScores = evalScores[:0]
						evalIdxs = append(evalIdxs, order[n-1])
						evalScores = append(evalScores, essScore)
						ess.curDoc = docID
						ess.curTF = ess.tfs[di]
						running := essScore
						remMax := tightNonEss
						alive := true
						for j := n - 2; j >= 0; j-- {
							if bmwCannotBeat(running+remMax, th) {
								alive = false
								break
							}
							cj := &cursors[order[j]]
							if cj.exhausted {
								continue
							}
							remMax -= tightMax[j]
							tf, found := m.lookupDocAt(cj, docID, running, remMax, true, th, sc)
							if found {
								cs := bm25Score(cj.idf, tf, dl, avgDocLen)
								running += cs
								evalIdxs = append(evalIdxs, order[j])
								evalScores = append(evalScores, cs)
							}
						}
						if !alive || running <= 0 {
							continue
						}
						var exactScore float64
						if len(evalIdxs) == 1 {
							exactScore = essScore
						} else {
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
							for _, cs := range evalScores {
								exactScore += cs
							}
						}
						if sc.RecordStats {
							sc.Stats.DocsScored++
						}
						if exactScore > 0 {
							heap = bmwMinHeapPush(heap, k, docID, float32(exactScore))
							if bmwCannotBeat(prefixMax[n], heap[0].Score) {
								sc.heap = heap
								sc.evalIdxs = evalIdxs
								sc.evalScores = evalScores
								sc.active = active
								if sc.RecordStats {
									sc.Stats.BlocksSkipped = sc.Stats.BlocksTotal - sc.Stats.BlocksDecoded
								}
								return
							}
						}
					}
					startDocIdx = 0
				}
				break
			}
		}

		// Sort active cursors by ascending curDoc.
		mActive := len(active)
		if mActive == 2 {
			if cursors[active[1]].curDoc < cursors[active[0]].curDoc {
				active[0], active[1] = active[1], active[0]
			}
		} else {
			for i := 1; i < mActive; i++ {
				key := active[i]
				keyDoc := cursors[key].curDoc
				j := i - 1
				for j >= 0 && cursors[active[j]].curDoc > keyDoc {
					active[j+1] = active[j]
					j--
				}
				active[j+1] = key
			}
		}

		if len(heap) < k {
			// Heap not full yet: score minDoc directly (DAAT).
			minDoc := cursors[active[0]].curDoc
			dl := docLens[minDoc]
			evalIdxs = evalIdxs[:0]
			evalScores = evalScores[:0]
			endP := 0
			for endP < mActive && cursors[active[endP]].curDoc == minDoc {
				ci := active[endP]
				evalIdxs = append(evalIdxs, ci)
				evalScores = append(evalScores, bm25Score(cursors[ci].idf, cursors[ci].curTF, dl, avgDocLen))
				endP++
			}
			var exactScore float64
			if len(evalIdxs) == 1 {
				exactScore = evalScores[0]
			} else {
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
				for _, cs := range evalScores {
					exactScore += cs
				}
			}
			if sc.RecordStats {
				sc.Stats.DocsScored++
			}
			if exactScore > 0 {
				heap = bmwMinHeapPush(heap, k, minDoc, float32(exactScore))
			}
			// Advance all cursors at minDoc.
			write := 0
			for i := range mActive {
				ci := active[i]
				c := &cursors[ci]
				if i < endP {
					m.advanceSkip(c, minDoc+1, sc)
				}
				if !c.exhausted {
					active[write] = ci
					write++
				}
			}
			active = active[:write]
			continue
		}

		// Heap is full: true Block-Max WAND pivot selection.
		th := heap[0].Score
		var upper float64
		pivot := -1
		for i := range mActive {
			upper += cursors[active[i]].termMax
			if !bmwCannotBeat(upper, th) {
				pivot = i
				break
			}
		}
		if pivot < 0 {
			break
		}
		pivotDoc := cursors[active[pivot]].curDoc
		for pivot+1 < mActive && cursors[active[pivot+1]].curDoc == pivotDoc {
			pivot++
		}

		// Compute tight block-max upper bound over active[0..pivot] at pivotDoc
		// without unpacking any intermediate blocks.
		var bSum float64
		minBlockLast := uint32(math.MaxUint32)
		for i := 0; i <= pivot; i++ {
			c := &cursors[active[i]]
			if c.blockLast >= pivotDoc {
				bSum += c.blockMax
				if c.blockLast < minBlockLast {
					minBlockLast = c.blockLast
				}
			} else {
				bi := m.findBlockAt(c, c.blockIdx+1, pivotDoc)
				if bi >= c.blockEnd {
					continue
				}
				bSum += m.BlockMaxScore(c.termIdx, bi)
				if last := idx.blockMeta[bi].lastDocID; last < minBlockLast {
					minBlockLast = last
				}
			}
		}

		if bmwCannotBeat(bSum, th) {
			// Safe block-max skip: no doc in [pivotDoc .. nextDoc-1] can beat th.
			nextDoc := minBlockLast
			if nextDoc < math.MaxUint32 {
				nextDoc++
			}
			if pivot+1 < mActive && cursors[active[pivot+1]].curDoc < nextDoc {
				nextDoc = cursors[active[pivot+1]].curDoc
			}
			// Advance the highest-termMax cursor in [0..pivot].
			advPos := 0
			bestMax := cursors[active[0]].termMax
			for i := 1; i <= pivot; i++ {
				if tm := cursors[active[i]].termMax; tm > bestMax {
					bestMax = tm
					advPos = i
				}
			}
			c := &cursors[active[advPos]]
			m.advanceSkip(c, nextDoc, sc)
			if c.exhausted {
				active = append(active[:advPos], active[advPos+1:]...)
			}
			continue
		}

		if cursors[active[0]].curDoc == pivotDoc {
			// All cursors in [0..pivot] align on pivotDoc; score exact!
			dl := docLens[pivotDoc]
			evalIdxs = evalIdxs[:0]
			evalScores = evalScores[:0]
			for i := 0; i <= pivot; i++ {
				ci := active[i]
				evalIdxs = append(evalIdxs, ci)
				evalScores = append(evalScores, bm25Score(cursors[ci].idf, cursors[ci].curTF, dl, avgDocLen))
			}
			var exactScore float64
			if len(evalIdxs) == 1 {
				exactScore = evalScores[0]
			} else {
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
				for _, cs := range evalScores {
					exactScore += cs
				}
			}
			if sc.RecordStats {
				sc.Stats.DocsScored++
			}
			if exactScore > 0 {
				heap = bmwMinHeapPush(heap, k, pivotDoc, float32(exactScore))
			}
			write := 0
			for i := range mActive {
				ci := active[i]
				c := &cursors[ci]
				if i <= pivot {
					m.advanceSkip(c, pivotDoc+1, sc)
				}
				if !c.exhausted {
					active[write] = ci
					write++
				}
			}
			active = active[:write]
			continue
		}

		// Align the highest-termMax cursor preceding pivotDoc to pivotDoc.
		advPos := 0
		bestMax := cursors[active[0]].termMax
		for i := 1; i < pivot; i++ {
			if cursors[active[i]].curDoc < pivotDoc {
				if tm := cursors[active[i]].termMax; tm > bestMax {
					bestMax = tm
					advPos = i
				}
			}
		}
		c := &cursors[active[advPos]]
		m.advanceSkip(c, pivotDoc, sc)
		if c.exhausted {
			active = append(active[:advPos], active[advPos+1:]...)
		}
	}

	sc.heap = heap
	sc.evalIdxs = evalIdxs
	sc.evalScores = evalScores
	sc.active = active
	if sc.RecordStats {
		sc.Stats.BlocksSkipped = sc.Stats.BlocksTotal - sc.Stats.BlocksDecoded
	}
}

func (m *BP128BMWIndex) searchAND(cursors []bmwCursor, k int, sc *BP128BMWScratch) {
	idx := m.idx
	heap := sc.heap
	order := sc.order
	n := len(cursors)

	// Order by ascending DF so the rarest term drives intersection.
	for i := range n {
		order[i] = i
	}
	for i := 1; i < n; i++ {
		key := order[i]
		keyDF := idx.termDF[cursors[key].termIdx]
		j := i - 1
		for j >= 0 && idx.termDF[cursors[order[j]].termIdx] > keyDF {
			order[j+1] = order[j]
			j--
		}
		order[j+1] = key
	}

	// Quick term-level upper-bound check only applies when heap fills.
	// Initialize driver's first block lazily inside the loop so we can skip
	// low-scoring blocks before decoding!
	docLens := idx.docLens
	avgDocLen := idx.avgDocLen
	var k1BOverAvg float64
	if avgDocLen > 0 {
		k1BOverAvg = bp128DefaultK1 * bp128DefaultB / avgDocLen
	}
	driver := &cursors[order[0]]
	driverIDFK1p1 := driver.idfK1p1
	driverBlock := driver.blockStart
	for driverBlock < driver.blockEnd {
		heapFull := len(heap) == k
		var thresholdF32 float32
		if heapFull {
			thresholdF32 = heap[0].Score
		}

		// Compute upper bound across all terms covering driverBlock without
		// unpacking any block!
		driverLast := idx.blockMeta[driverBlock].lastDocID
		driverFirst := uint32(0)
		if driverBlock > driver.blockStart {
			driverFirst = idx.blockMeta[driverBlock-1].lastDocID + 1
		}
		if heapFull {
			blockSum := m.BlockMaxScore(driver.termIdx, driverBlock)
			for i := 1; i < n; i++ {
				ci := &cursors[order[i]]
				start := ci.blockStart
				if ci.decoded {
					if ci.blockLast >= driverFirst {
						start = ci.blockIdx
					} else {
						start = ci.blockIdx + 1
					}
				}
				bound, _, ok := m.spanBlockMax(ci, start, driverFirst, driverLast, 4)
				if !ok {
					if sc.RecordStats {
						sc.Stats.BlocksSkipped += uint64(driver.blockEnd - driverBlock)
					}
					sc.heap = heap
					return
				}
				blockSum += bound
			}
			if bmwCannotBeat(blockSum, thresholdF32) {
				if sc.RecordStats {
					sc.Stats.BlocksSkipped++
				}
				driverBlock++
				continue
			}
		}

		// Decode driver block and intersect against followers.
		m.decodeBlock(driver, driverBlock, sc)
		cnt := driver.docCount
		for di := range cnt {
			docID := driver.docs[di]
			tf0 := driver.tfs[di]

			// If heap is full, check block-max upper bound for this exact docID
			// before unpacking followers (using exact driver score + current blockMax).
			heapFull = len(heap) == k
			var driverFast float64
			if heapFull {
				thresholdF32 = heap[0].Score
				driverFast = bm25ScoreFast(driverIDFK1p1, tf0, docLens[docID], k1BOverAvg)
			}

			matched := true
			for i := 1; i < n; i++ {
				ci := &cursors[order[i]]
				if ci.exhausted {
					sc.heap = heap
					return
				}
				if !ci.decoded || ci.blockLast < docID {
					start := ci.blockStart
					if ci.decoded {
						start = ci.blockIdx + 1
					}
					next := m.findBlockAt(ci, start, docID)
					if sc.RecordStats && next > start {
						sc.Stats.BlocksSkipped += uint64(next - start)
					}
					if next >= ci.blockEnd {
						ci.exhausted = true
						sc.heap = heap
						return
					}
					if heapFull {
						// Check block-max upper bound with driver's fast score and
						// ci's exact target block before unpacking!
						upper := driverFast + m.BlockMaxScore(ci.termIdx, next)
						for j := 1; j < n; j++ {
							if j == i {
								continue
							}
							cj := &cursors[order[j]]
							if j < i {
								upper += bm25ScoreFast(cj.idfK1p1, cj.curTF, docLens[docID], k1BOverAvg)
							} else if cj.decoded && cj.blockLast >= docID {
								upper += cj.blockMax
							} else {
								upper += cj.termMax
							}
						}
						if bmwCannotBeat(upper, thresholdF32) {
							matched = false
							break
						}
					}
					m.decodeBlock(ci, next, sc)
				}
				// Advance inside decoded block to docID via binary search.
				pos := binarySearchDoc(ci.docs[:], ci.docIdx, ci.docCount, docID)
				if pos >= ci.docCount {
					// Could still be in the next block — use advanceSkip.
					m.advanceSkip(ci, docID, sc)
					if ci.exhausted {
						sc.heap = heap
						return
					}
				} else {
					ci.docIdx = pos
					ci.curDoc = ci.docs[pos]
					ci.curTF = ci.tfs[pos]
				}
				if ci.curDoc != docID {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}

			// Exact BM25 score summed in ascending termIdx order (cursors[] is
			// already sorted by termIdx!) for bit-exact parity with BP128.
			dl := idx.docLens[docID]
			var docScore float64
			for ci := range n {
				c := &cursors[ci]
				var tf uint32
				if ci == order[0] {
					tf = tf0
				} else {
					tf = c.curTF
				}
				docScore += bm25Score(c.idf, tf, dl, idx.avgDocLen)
			}
			if sc.RecordStats {
				sc.Stats.DocsScored++
			}
			if docScore > 0 {
				heap = bmwMinHeapPush(heap, k, docID, float32(docScore))
			}
		}
		driverBlock++
	}
	sc.heap = heap
}

func sortIntsInline(a []int) {
	if len(a) <= 16 {
		for i := 1; i < len(a); i++ {
			v := a[i]
			j := i - 1
			for j >= 0 && a[j] > v {
				a[j+1] = a[j]
				j--
			}
			a[j+1] = v
		}
		return
	}
	slices.Sort(a)
}
