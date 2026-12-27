package pgfts

import "math"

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
			rawDocs, rawTFs := idx.blockStreams(blk)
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
			blockMaxQ[bi] = quantizeBlockMax(blkTrueMax[bi-bs], termMax, invScale)
		}
	}

	return &BP128BMWIndex{
		idx:       idx,
		blockMaxQ: blockMaxQ,
		termMaxSc: termMaxSc,
		avgDrift:  1.0,
	}
}

// Round up and check the dequantized value in the same arithmetic used
// by BlockMaxScore. Both initial builds and delta merges must be conservative.
func quantizeBlockMax(bound, peak, scale float64) uint8 {
	if bound <= 0 {
		return 0
	}
	q := min(255, max(1, int(math.Ceil(bound*scale))))
	for q < 255 && peak*(float64(q)/255) < bound {
		q++
	}
	return uint8(q)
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
	sc.terms = compactTermIDs(sc.terms)
	u := len(sc.terms)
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
	mode := BMWModeOR
	if !pureBP128Node(q, q.Root, OpOr) {
		if !pureBP128Node(q, q.Root, OpAnd) {
			return dst[:0], false, nil
		}
		mode = BMWModeAND
	}
	var stack [16][]byte
	terms := collectQueryTermsSlice(q, q.Root, stack[:0])
	hits, err := m.SearchTopKBMWInto(terms, mode, k, dst, sc)
	return hits, true, err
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
