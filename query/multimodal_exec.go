//go:build !noext

package query

import (
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/hybrid"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/vgraph"
)

// MultiModalQuery configures one unified 4-modality execution request.
type MultiModalQuery struct {
	Dense     []float32
	IVFNProbe int
	BM25Query *pgfts.TSQuery
	TopK      int

	// Relational BSI1 / Roaring filter.
	Filter hybrid.DocFilter
	// Optional pre-measured exact cardinality from BSI1.Count / RoaringView.Count.
	// When zero and Filter.Roaring != nil, ExecuteInto measures Filter.Roaring.Count() in O(1).
	ExactRelCount uint64
	HasExactRel   bool

	// Graph CSR expansion constraint.
	GraphSeeds     []uint32
	GraphMaxHops   int
	GraphDir       vgraph.Direction
	GraphFilter    vgraph.EdgeFilter
	GraphAvgDegree float32

	// Fusion settings when MMPlanHybridBP128RaBitQFusion is selected.
	Fusion           hybrid.FusionMode
	ScoreNorm        hybrid.ScoreNorm
	KRRf             float32
	DenseWeight      float32
	BM25Weight       float32
	BM25FilterFetchK int
}

// MultiModalExecutor dispatches unified 4-modality queries across VibeDB's real
// RaBitQ-ex, IVFRaBitQEx, BP128 BM25, FilteredFusionEngine (#1481), and
// vgraph.Reader CSR engines with 0 B/op, 0 allocs/op warm.
type MultiModalExecutor struct {
	RaBitQ     *hnsw.RaBitQExStore
	IVF        *hnsw.IVFRaBitQEx
	VVR1       *hnsw.VamanaRaBitQ
	VVR1DocIDs []uint64 // optional ordinal -> docID map (nil == identity)
	VVR1Ef     int
	BM25       *pgfts.BP128Index
	Graph      *vgraph.Reader
	Fusion     *hybrid.FilteredFusionEngine
	Params     MultiModalCostParams
}

// MultiModalScratch holds caller-owned reusable working buffers so warm calls
// to ExecuteInto and ExecuteForcedInto execute with 0 B/op, 0 allocs/op across
// all four physical strategies.
type MultiModalScratch struct {
	rbqQuery      hnsw.RaBitQExQuery
	rbqDists      []float32
	topIDs        []int
	topDists      []float32
	ivfScratch    hnsw.IVFRaBitQExScratch
	ivfOut        []hnsw.SearchResult
	vvr1Scratch   hnsw.VamanaRaBitQScratch
	vvr1IDs       []uint32
	vvr1Dists     []float32
	fusionSc      *hybrid.FilteredFusionScratch
	graphSc       vgraph.TraverseScratch
	graphNodes    []uint32
	graphFiltered []uint32
	roaringIDs    []uint32
	filterWords   []uint64
	activeWords   []uint64
	hasFastW      bool
	bm25Scratch   pgfts.BP128Scratch
	bm25Hits      []pgfts.BM25Hit
	out           []hybrid.Hit

	activeFilter hybrid.DocFilter
	filterFn     func(docID uint64) bool

	LastPlan MultiModalPlanChoice
}

// NewMultiModalScratch allocates a reusable MultiModalScratch sized for zero
// warm heap allocations across all 4 physical strategies.
func NewMultiModalScratch() *MultiModalScratch {
	sc := &MultiModalScratch{
		rbqDists:      make([]float32, 0, 1024),
		topIDs:        make([]int, 0, 128),
		topDists:      make([]float32, 0, 128),
		ivfOut:        make([]hnsw.SearchResult, 0, 128),
		graphNodes:    make([]uint32, 0, 256),
		graphFiltered: make([]uint32, 0, 256),
		roaringIDs:    make([]uint32, 0, 512),
		filterWords:   make([]uint64, 0, 256),
		bm25Hits:      make([]pgfts.BM25Hit, 0, 256),
		out:           make([]hybrid.Hit, 0, 128),
	}
	sc.filterFn = sc.allowActive
	return sc
}

var multiModalScratchPool = memlife.NewPool(NewMultiModalScratch, (*MultiModalScratch).resetForPool)

// AcquireMultiModalScratch borrows a reusable scratch from the pool.
func AcquireMultiModalScratch() *MultiModalScratch {
	return multiModalScratchPool.Get()
}

// Release invalidates all returned hits and releases borrowed filter references.
func (sc *MultiModalScratch) Release() {
	multiModalScratchPool.Put(sc)
}

// Without caller scratch the returned hits must survive the next pool Get.
func (sc *MultiModalScratch) releaseWithOutput() {
	sc.out = nil
	sc.Release()
}

func (sc *MultiModalScratch) resetForPool() bool {
	const maxEntries = 64 << 10
	sc.activeFilter = hybrid.DocFilter{}
	sc.activeWords = nil
	sc.hasFastW = false
	sc.LastPlan = MultiModalPlanChoice{}
	sc.rbqDists = memlife.ReuseCap(sc.rbqDists, maxEntries)
	sc.topIDs = memlife.ReuseCap(sc.topIDs, maxEntries)
	sc.topDists = memlife.ReuseCap(sc.topDists, maxEntries)
	sc.ivfOut = memlife.ReuseCap(sc.ivfOut, maxEntries)
	sc.vvr1IDs = memlife.ReuseCap(sc.vvr1IDs, maxEntries)
	sc.vvr1Dists = memlife.ReuseCap(sc.vvr1Dists, maxEntries)
	sc.graphNodes = memlife.ReuseCap(sc.graphNodes, maxEntries)
	sc.graphFiltered = memlife.ReuseCap(sc.graphFiltered, maxEntries)
	sc.roaringIDs = memlife.ReuseCap(sc.roaringIDs, maxEntries)
	sc.filterWords = memlife.ReuseCap(sc.filterWords, mmFlatFilterMaxWords)
	sc.bm25Hits = memlife.ReuseCap(sc.bm25Hits, maxEntries)
	sc.out = memlife.ReuseCap(sc.out, maxEntries)
	// These private engine buffers have no capacity or reset API. Retain
	// them only while the caller owns the scratch across executions.
	sc.rbqQuery = hnsw.RaBitQExQuery{}
	sc.ivfScratch = hnsw.IVFRaBitQExScratch{}
	sc.vvr1Scratch = hnsw.VamanaRaBitQScratch{}
	sc.graphSc = vgraph.TraverseScratch{}
	sc.bm25Scratch = pgfts.BP128Scratch{}
	sc.fusionSc = nil
	return true
}

func (sc *MultiModalScratch) allowActive(docID uint64) bool {
	if sc.hasFastW {
		wi := docID >> 6
		if wi >= uint64(len(sc.activeWords)) {
			return false
		}
		return sc.activeWords[wi]&(uint64(1)<<uint(docID&63)) != 0
	}
	return sc.activeFilter.Allows(docID)
}

const mmFlatFilterMaxWords = 4096 // 32 KiB -> up to 262,144 docs

func (sc *MultiModalScratch) prepareFilter(f hybrid.DocFilter, needBitset bool) (empty bool) {
	sc.activeFilter = f
	sc.activeWords = nil
	sc.hasFastW = false
	if !f.HasAny() {
		return false
	}
	if f.Roaring != nil {
		ids := f.Roaring.AppendIDsInto(sc.roaringIDs[:0])
		sc.roaringIDs = ids
		if len(ids) == 0 {
			return true
		}
		if !needBitset && f.DocBitset == nil && f.FilterSet == nil {
			// Pure Roaring path feeds sorted roaringIDs directly into
			// RaBitQExStore.TopKSubsetInto without scattering into filterWords.
			return false
		}
		maxID := uint64(ids[len(ids)-1])
		if maxID < uint64(mmFlatFilterMaxWords)<<6 {
			nWords := int(maxID>>6) + 1
			if cap(sc.filterWords) < nWords {
				sc.filterWords = make([]uint64, nWords)
			} else {
				sc.filterWords = sc.filterWords[:nWords]
				clear(sc.filterWords)
			}
			for _, id := range ids {
				sc.filterWords[id>>6] |= uint64(1) << uint(id&63)
			}
			if f.DocBitset != nil {
				for i := range nWords {
					if i < len(f.DocBitset) {
						sc.filterWords[i] &= f.DocBitset[i]
					} else {
						sc.filterWords[i] = 0
					}
				}
			}
			if f.FilterSet != nil {
				fsW := f.FilterSet.Words()
				for i := range nWords {
					if i < len(fsW) {
						sc.filterWords[i] &= fsW[i]
					} else {
						sc.filterWords[i] = 0
					}
				}
				if rem := f.FilterSet.MaxOrd() & 63; rem != 0 {
					lastW := int(f.FilterSet.MaxOrd() >> 6)
					if lastW < nWords {
						sc.filterWords[lastW] &= (uint64(1) << rem) - 1
						clear(sc.filterWords[lastW+1:])
					}
				} else if maxW := int(f.FilterSet.MaxOrd() >> 6); maxW < nWords {
					clear(sc.filterWords[maxW:])
				}
			}
			var any uint64
			for _, w := range sc.filterWords {
				any |= w
			}
			if any == 0 {
				return true
			}
			sc.activeWords = sc.filterWords
			sc.hasFastW = true
		}
		return false
	}
	if f.DocBitset != nil && f.FilterSet == nil {
		sc.activeWords = f.DocBitset
		sc.hasFastW = true
		return false
	}
	if f.FilterSet != nil && f.DocBitset == nil {
		fsW := f.FilterSet.Words()
		maxOrd := uint64(f.FilterSet.MaxOrd())
		nWords := len(fsW)
		if maxOrd == 0 {
			return true
		}
		needW := int((maxOrd + 63) >> 6)
		if needW < nWords {
			nWords = needW
		}
		if cap(sc.filterWords) < nWords {
			sc.filterWords = make([]uint64, nWords)
		} else {
			sc.filterWords = sc.filterWords[:nWords]
		}
		copy(sc.filterWords, fsW[:nWords])
		if rem := maxOrd & 63; rem != 0 && uint64(nWords)<<6 > maxOrd {
			sc.filterWords[nWords-1] &= (uint64(1) << rem) - 1
		}
		var any uint64
		for _, w := range sc.filterWords {
			any |= w
		}
		if any == 0 {
			return true
		}
		sc.activeWords = sc.filterWords
		sc.hasFastW = true
		return false
	}
	if f.FilterSet != nil && f.DocBitset != nil {
		fsW := f.FilterSet.Words()
		maxOrd := uint64(f.FilterSet.MaxOrd())
		nWords := len(fsW)
		if maxW := int((maxOrd + 63) >> 6); maxW < nWords {
			nWords = maxW
		}
		if len(f.DocBitset) < nWords {
			nWords = len(f.DocBitset)
		}
		if nWords == 0 {
			return true
		}
		if cap(sc.filterWords) < nWords {
			sc.filterWords = make([]uint64, nWords)
		} else {
			sc.filterWords = sc.filterWords[:nWords]
		}
		var any uint64
		for i := range nWords {
			w := fsW[i] & f.DocBitset[i]
			sc.filterWords[i] = w
			any |= w
		}
		if rem := maxOrd & 63; rem != 0 && uint64(nWords)<<6 > maxOrd {
			sc.filterWords[nWords-1] &= (uint64(1) << rem) - 1
			if nWords == 1 && sc.filterWords[0] == 0 {
				return true
			}
		}
		if any == 0 {
			return true
		}
		sc.activeWords = sc.filterWords
		sc.hasFastW = true
		return false
	}
	return false
}

func (e *MultiModalExecutor) corpusRows() uint64 {
	if e.RaBitQ != nil && e.RaBitQ.Len() > 0 {
		return uint64(e.RaBitQ.Len())
	}
	if e.IVF != nil && e.IVF.Len() > 0 {
		return uint64(e.IVF.Len())
	}
	if e.VVR1 != nil && e.VVR1.Len() > 0 {
		return uint64(e.VVR1.Len())
	}
	if e.BM25 != nil && e.BM25.NumDocs() > 0 {
		return uint64(e.BM25.NumDocs())
	}
	if e.Graph != nil {
		return uint64(e.Graph.NodeCount())
	}
	return 0
}

func (e *MultiModalExecutor) buildSpec(q *MultiModalQuery) MultiModalQuerySpec {
	rows := e.corpusRows()
	spec := MultiModalQuerySpec{
		CorpusRows: rows,
		TopK:       uint32(max(q.TopK, 1)),
	}
	if q.Filter.HasAny() {
		spec.HasRelFilter = true
		switch {
		case q.HasExactRel:
			spec.RelExactCount = q.ExactRelCount
		case q.Filter.Roaring != nil:
			spec.RelExactCount, _ = MeasureRoaringSelectivity(q.Filter.Roaring, rows)
		case q.Filter.DocBitset != nil:
			var cnt uint64
			for _, w := range q.Filter.DocBitset {
				cnt += uint64(bits.OnesCount64(w))
			}
			spec.RelExactCount = cnt
		case q.Filter.FilterSet != nil:
			var cnt uint64
			for _, w := range q.Filter.FilterSet.Words() {
				cnt += uint64(bits.OnesCount64(w))
			}
			spec.RelExactCount = cnt
		}
	}
	if len(q.Dense) > 0 && (e.RaBitQ != nil || e.IVF != nil || e.VVR1 != nil || (e.Fusion != nil && (e.Fusion.RaBitQ != nil || e.Fusion.IVFRaBitQ != nil))) {
		spec.HasVector = true
		spec.VectorDim = uint32(len(q.Dense))
		if e.IVF != nil && e.IVF.Lists() > 0 {
			spec.HasIVF = true
			spec.IVFLists = uint32(e.IVF.Lists())
			if q.IVFNProbe > 0 {
				spec.IVFNProbe = uint32(q.IVFNProbe)
			} else {
				spec.IVFNProbe = uint32(e.IVF.Lists())
			}
		}
		if e.VVR1 != nil && e.VVR1.Len() > 0 {
			spec.HasVVR1 = true
			spec.VVR1MaxDegree = uint16(min(e.VVR1.MaxDegree(), math.MaxUint16))
			ef := e.VVR1Ef
			if ef <= 0 {
				ef = max(q.TopK*4, 64)
			}
			spec.VVR1Ef = uint32(ef)
			if e.RaBitQ == nil {
				spec.NoLinearRaBitQ = true
			}
		}
	}
	if q.BM25Query != nil && e.BM25 != nil && e.BM25.NumDocs() > 0 {
		spec.HasFTS = true
		spec.FTSTermCount = uint16(len(q.BM25Query.Nodes))
		// Estimate postings from exact BP128 TermDF when simple lexeme query.
		var unionDF uint64
		var minDF uint64 = math.MaxUint64
		for i := range q.BM25Query.Nodes {
			node := &q.BM25Query.Nodes[i]
			if node.Op == pgfts.OpLexeme && node.LexLen > 0 {
				end := uint64(node.LexOff) + uint64(node.LexLen)
				if end > uint64(len(q.BM25Query.Arena)) {
					continue
				}
				df := uint64(e.BM25.TermDF(q.BM25Query.Arena[node.LexOff:end]))
				unionDF += df
				if df < minDF {
					minDF = df
				}
			}
		}
		if minDF != math.MaxUint64 {
			spec.FTSMinDF = minDF
		}
		spec.FTSUnionDF = unionDF
	}
	if len(q.GraphSeeds) > 0 && e.Graph != nil {
		spec.HasGraph = true
		spec.GraphSeedCount = uint32(len(q.GraphSeeds))
		if q.GraphMaxHops > 0 {
			spec.GraphMaxHops = uint8(min(q.GraphMaxHops, 255))
		} else {
			spec.GraphMaxHops = 1
		}
		spec.GraphAvgDegree = q.GraphAvgDegree
		if spec.GraphAvgDegree <= 0 {
			nc := e.Graph.NodeCount()
			if nc > 0 {
				spec.GraphAvgDegree = float32(e.Graph.EdgeCount()) / float32(nc)
			}
			if spec.GraphAvgDegree < 1 {
				spec.GraphAvgDegree = 1
			}
		}
		spec.GraphNodeCount = uint64(e.Graph.NodeCount())
	}
	return spec
}

// ExecuteInto plans the query using < 1 µs exact BSI1/Roaring/BP128 selectivity
// and executes the chosen physical strategy with 0 B/op, 0 allocs/op warm.
func (e *MultiModalExecutor) ExecuteInto(q *MultiModalQuery, sc *MultiModalScratch) ([]hybrid.Hit, MultiModalPlanChoice, error) {
	if q == nil || q.TopK < 1 {
		return nil, MultiModalPlanChoice{}, hybrid.ErrInvalidTopK
	}
	if sc == nil {
		sc = AcquireMultiModalScratch()
		defer sc.releaseWithOutput()
	}
	params := e.Params
	if params.RaBitQBlockVecCost == 0 {
		params = DefaultMultiModalCostParams()
	}
	spec := e.buildSpec(q)
	plan := PlanMultiModal(spec, params)
	sc.LastPlan = plan
	hits, err := e.ExecuteForcedInto(plan.Strategy, q, sc)
	return hits, plan, err
}

// ExecuteForcedInto executes a specific physical strategy directly (used by
// ExecuteInto and by parity/latency benchmark proofs comparing all strategies).
func (e *MultiModalExecutor) ExecuteForcedInto(strategy MultiModalStrategy, q *MultiModalQuery, sc *MultiModalScratch) ([]hybrid.Hit, error) {
	if q == nil || q.TopK < 1 {
		return nil, hybrid.ErrInvalidTopK
	}
	if sc == nil {
		sc = AcquireMultiModalScratch()
		defer sc.releaseWithOutput()
	}
	sc.out = sc.out[:0]
	if q.Filter.IsEmpty() {
		return sc.out, nil
	}

	needBitset := strategy != MMPlanBSIPreFilterRaBitQ
	empty := sc.prepareFilter(q.Filter, needBitset)
	defer func() {
		sc.activeFilter = hybrid.DocFilter{}
		sc.activeWords = nil
		sc.hasFastW = false
	}()
	if empty {
		return sc.out, nil
	}

	switch strategy {
	case MMPlanBSIPreFilterRaBitQ:
		return e.execBSIPreFilterRaBitQ(q, sc)
	case MMPlanIVFRaBitQPostFilter:
		return e.execIVFPostFilter(q, sc)
	case MMPlanHybridBP128RaBitQFusion:
		return e.execHybridFusion(q, sc)
	case MMPlanGraphFirstExpand:
		return e.execGraphFirst(q, sc)
	case MMPlanVVR1Vamana:
		return e.execVVR1Vamana(q, sc)
	default:
		return nil, ErrNoMultiModalEngine
	}
}

func (e *MultiModalExecutor) writeTopKOut(sc *MultiModalScratch, topIDs []int, topDists []float32) []hybrid.Hit {
	sc.topIDs = topIDs
	sc.topDists = topDists
	n := len(topIDs)
	out := sc.out[:0]
	if cap(out) < n {
		out = make([]hybrid.Hit, n)
	} else {
		out = out[:n]
	}
	for i := range n {
		out[i] = hybrid.Hit{DocID: uint64(topIDs[i]), Score: -topDists[i]}
	}
	sc.out = out
	return out
}

func (e *MultiModalExecutor) execBSIPreFilterRaBitQ(q *MultiModalQuery, sc *MultiModalScratch) ([]hybrid.Hit, error) {
	if e.RaBitQ == nil || len(q.Dense) == 0 {
		return nil, ErrNoMultiModalEngine
	}
	if err := e.RaBitQ.PrepareQueryInto(&sc.rbqQuery, q.Dense); err != nil {
		return nil, err
	}

	// Sparse 16-vector block-skipping FastScan (#1515):
	// 1) Pure sorted Roaring ID list -> TopKSubsetInto (zero bitset scatter).
	if q.Filter.Roaring != nil && len(sc.roaringIDs) > 0 && q.Filter.FilterSet == nil && q.Filter.DocBitset == nil {
		topIDs, topDists := e.RaBitQ.TopKSubsetInto(&sc.rbqQuery, sc.roaringIDs, q.TopK, sc.topIDs[:0], sc.topDists[:0])
		return e.writeTopKOut(sc, topIDs, topDists), nil
	}
	// 2) DocBitset, FilterSet, or intersected bitmap -> TopKBitsetInto (skips empty words & blocks).
	if sc.hasFastW {
		topIDs, topDists := e.RaBitQ.TopKBitsetInto(&sc.rbqQuery, sc.activeWords, q.TopK, sc.topIDs[:0], sc.topDists[:0])
		return e.writeTopKOut(sc, topIDs, topDists), nil
	}
	// 3) Unfiltered -> native TopKInto.
	if !q.Filter.HasAny() {
		topIDs, topDists := e.RaBitQ.TopKInto(&sc.rbqQuery, q.TopK, sc.topIDs[:0], sc.topDists[:0])
		return e.writeTopKOut(sc, topIDs, topDists), nil
	}
	// 4) Fallback for oversized sparse Roaring intersected with another filter.
	dists := e.RaBitQ.BatchDistancesInto(sc.rbqDists, &sc.rbqQuery)
	sc.rbqDists = dists
	out := sc.out[:0]
	for id, d := range dists {
		if !q.Filter.Allows(uint64(id)) {
			continue
		}
		out = mmInsertTopK(out, q.TopK, hybrid.Hit{DocID: uint64(id), Score: -d})
	}
	sc.out = out
	return out, nil
}

func (e *MultiModalExecutor) execVVR1Vamana(q *MultiModalQuery, sc *MultiModalScratch) ([]hybrid.Hit, error) {
	if e.VVR1 == nil || len(q.Dense) == 0 {
		return nil, ErrNoMultiModalEngine
	}
	ef := e.VVR1Ef
	if ef <= 0 {
		ef = max(q.TopK*4, 64)
	}
	var err error
	sc.vvr1IDs, sc.vvr1Dists, err = e.VVR1.SearchInto(q.Dense, q.TopK, ef, &sc.vvr1Scratch, sc.vvr1IDs[:0], sc.vvr1Dists[:0])
	if err != nil {
		return nil, err
	}
	n := len(sc.vvr1IDs)
	out := sc.out[:0]
	if cap(out) < n {
		out = make([]hybrid.Hit, n)
	} else {
		out = out[:n]
	}
	for i := range n {
		docID := uint64(sc.vvr1IDs[i])
		if int(docID) < len(e.VVR1DocIDs) {
			docID = e.VVR1DocIDs[docID]
		}
		out[i] = hybrid.Hit{DocID: docID, Score: -sc.vvr1Dists[i]}
	}
	sc.out = out
	return out, nil
}

func (e *MultiModalExecutor) execIVFPostFilter(q *MultiModalQuery, sc *MultiModalScratch) ([]hybrid.Hit, error) {
	if e.IVF == nil || len(q.Dense) == 0 {
		return nil, ErrNoMultiModalEngine
	}
	var filterFn func(uint64) bool
	if q.Filter.HasAny() {
		filterFn = sc.filterFn
	}
	res, err := e.IVF.SearchInto(q.Dense, q.IVFNProbe, q.TopK, filterFn, &sc.ivfScratch, sc.ivfOut[:0])
	if err != nil {
		return nil, err
	}
	sc.ivfOut = res
	out := sc.out[:0]
	if cap(out) < len(res) {
		out = make([]hybrid.Hit, len(res))
	} else {
		out = out[:len(res)]
	}
	for i, r := range res {
		out[i] = hybrid.Hit{DocID: r.ID, Score: -r.Distance}
	}
	sc.out = out
	return out, nil
}

func (e *MultiModalExecutor) execHybridFusion(q *MultiModalQuery, sc *MultiModalScratch) ([]hybrid.Hit, error) {
	eng := e.Fusion
	if eng == nil {
		if (e.RaBitQ != nil || e.IVF != nil) && e.BM25 != nil {
			local := hybrid.FilteredFusionEngine{
				RaBitQ:    e.RaBitQ,
				IVFRaBitQ: e.IVF,
				BM25:      e.BM25,
			}
			eng = &local
		} else {
			return nil, ErrNoMultiModalEngine
		}
	}
	fq := hybrid.FilteredFusionQuery{
		Dense:            q.Dense,
		IVFNProbe:        q.IVFNProbe,
		BM25Query:        q.BM25Query,
		BM25FilterFetchK: q.BM25FilterFetchK,
		Filter:           q.Filter,
		TopK:             q.TopK,
		Fusion:           q.Fusion,
		ScoreNorm:        q.ScoreNorm,
		KRRf:             q.KRRf,
		DenseWeight:      q.DenseWeight,
		BM25Weight:       q.BM25Weight,
	}
	if sc.fusionSc == nil {
		sc.fusionSc = hybrid.NewFilteredFusionScratch()
	}
	hits, err := eng.SearchInto(&fq, sc.fusionSc)
	if err != nil {
		return nil, err
	}
	out := sc.out[:0]
	if cap(out) < len(hits) {
		out = make([]hybrid.Hit, len(hits))
	} else {
		out = out[:len(hits)]
	}
	copy(out, hits)
	sc.out = out
	return out, nil
}

func (e *MultiModalExecutor) execGraphFirst(q *MultiModalQuery, sc *MultiModalScratch) ([]hybrid.Hit, error) {
	if e.Graph == nil {
		return nil, ErrNoMultiModalEngine
	}
	dir := q.GraphDir
	if dir == 0 {
		dir = vgraph.DirBoth
	}
	maxHops := q.GraphMaxHops
	if maxHops <= 0 {
		maxHops = 1
	}
	nodes := e.Graph.TraverseTypedInto(q.GraphSeeds, maxHops, dir, q.GraphFilter, &sc.graphSc, sc.graphNodes[:0])
	sc.graphNodes = nodes
	if len(nodes) == 0 {
		return sc.out, nil
	}

	hasFilter := q.Filter.HasAny()
	out := sc.out[:0]

	if e.RaBitQ != nil && len(q.Dense) > 0 {
		if err := e.RaBitQ.PrepareQueryInto(&sc.rbqQuery, q.Dense); err != nil {
			return nil, err
		}
		nVec := uint32(e.RaBitQ.Len())
		filtered := sc.graphFiltered[:0]
		for _, nid := range nodes {
			if nid >= nVec {
				continue
			}
			if hasFilter && !sc.allowActive(uint64(nid)) {
				continue
			}
			filtered = append(filtered, nid)
		}
		sc.graphFiltered = filtered
		if len(filtered) == 0 {
			return sc.out, nil
		}
		// TraverseTypedInto returns BFS order; sort ascending for TopKSubsetInto.
		slices.Sort(filtered)
		topIDs, topDists := e.RaBitQ.TopKSubsetInto(&sc.rbqQuery, filtered, q.TopK, sc.topIDs[:0], sc.topDists[:0])
		return e.writeTopKOut(sc, topIDs, topDists), nil
	}

	if e.BM25 != nil && q.BM25Query != nil {
		raw, err := e.BM25.SearchBM25Into(q.BM25Query, e.BM25.NumDocs(), sc.bm25Hits[:0], &sc.bm25Scratch)
		if err != nil {
			return nil, err
		}
		sc.bm25Hits = raw
		slices.Sort(nodes)
		for _, h := range raw {
			id := uint64(h.DocID)
			if hasFilter && !sc.allowActive(id) {
				continue
			}
			if !mmContainsSortedU32(nodes, h.DocID) {
				continue
			}
			out = mmInsertTopK(out, q.TopK, hybrid.Hit{DocID: id, Score: h.Score})
		}
		sc.out = out
		return out, nil
	}

	// Graph-only fallback: emit filtered reachable nodes ordered by ascending DocID.
	for _, nid := range nodes {
		id := uint64(nid)
		if hasFilter && !sc.allowActive(id) {
			continue
		}
		out = mmInsertTopK(out, q.TopK, hybrid.Hit{DocID: id, Score: 1.0})
	}
	sc.out = out
	return out, nil
}

func mmContainsSortedU32(xs []uint32, target uint32) bool {
	lo, hi := 0, len(xs)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		v := xs[mid]
		if v < target {
			lo = mid + 1
		} else if v > target {
			hi = mid
		} else {
			return true
		}
	}
	return false
}

// mmBetterHit defines strict total order: descending Score, ascending DocID.
func mmBetterHit(a, b hybrid.Hit) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	return a.DocID < b.DocID
}

// mmInsertTopK maintains a sorted top-K slice in descending Score (ascending
// DocID on ties) with zero heap allocations once cap(dst) >= k.
func mmInsertTopK(dst []hybrid.Hit, k int, item hybrid.Hit) []hybrid.Hit {
	if k <= 0 {
		return dst[:0]
	}
	if len(dst) == k && !mmBetterHit(item, dst[k-1]) {
		return dst
	}
	pos := len(dst)
	for pos > 0 && mmBetterHit(item, dst[pos-1]) {
		pos--
	}
	if len(dst) < k {
		dst = append(dst, hybrid.Hit{})
	}
	copy(dst[pos+1:], dst[pos:])
	dst[pos] = item
	return dst
}
