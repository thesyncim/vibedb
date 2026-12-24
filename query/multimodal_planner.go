//go:build !noext

package query

import (
	"errors"
	"math"
	"math/bits"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/hybrid"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/vgraph"
)

// MultiModalStrategy identifies the physical execution operator selected by the
// unified 4-modality cost planner (Relational BSI1 + RaBitQ-ex Vector + BP128
// FTS + Graph CSR).
type MultiModalStrategy uint8

const (
	// MMPlanBSIPreFilterRaBitQ applies an exact BSI1/Roaring pre-filter and
	// scores/selects strictly over the surviving subset via RaBitQ-ex.
	MMPlanBSIPreFilterRaBitQ MultiModalStrategy = iota + 1
	// MMPlanIVFRaBitQPostFilter probes coarse IVFRaBitQEx clusters and applies
	// the Roaring/bitset predicate as a post-filter inside SearchInto.
	MMPlanIVFRaBitQPostFilter
	// MMPlanHybridBP128RaBitQFusion executes joint BP128 BM25 + RaBitQ-ex fusion
	// through internal/hybrid.FilteredFusionEngine (#1481).
	MMPlanHybridBP128RaBitQFusion
	// MMPlanGraphFirstExpand expands seed nodes through vgraph.Reader CSR edges,
	// intersects with any BSI1/Roaring filter, and scores only the reachable frontier.
	MMPlanGraphFirstExpand
	// MMPlanVVR1Vamana executes unfiltered or broad dense vector search over a
	// flat single-layer Vamana + RaBitQ-ex FastScan index (VVR1).
	MMPlanVVR1Vamana
)

// String returns the canonical physical strategy name.
func (s MultiModalStrategy) String() string {
	switch s {
	case MMPlanBSIPreFilterRaBitQ:
		return "BSIPreFilter->RaBitQEx"
	case MMPlanIVFRaBitQPostFilter:
		return "IVFRaBitQExPostFilter"
	case MMPlanHybridBP128RaBitQFusion:
		return "HybridBP128+RaBitQExFusion"
	case MMPlanGraphFirstExpand:
		return "GraphFirstCSR->Score"
	case MMPlanVVR1Vamana:
		return "VVR1Vamana+RaBitQEx"
	default:
		return "Unknown"
	}
}

// ErrNoMultiModalEngine is returned when ExecuteInto cannot run the chosen
// strategy because its required engine handle is nil.
var ErrNoMultiModalEngine = errors.New("query: required multi-modal execution engine is nil")

// MultiModalQuerySpec is a pointer-free, stack-allocatable descriptor of a
// 4-modality query passed into PlanMultiModal. Zero heap allocations.
type MultiModalQuerySpec struct {
	CorpusRows uint64
	TopK       uint32

	// Relational BSI1 / Roaring exact filter stats (< 1 µs from RoaringView.Count / BSI1.Count).
	HasRelFilter  bool
	RelExactCount uint64

	// Dense Vector (RaBitQ-ex / IVFRaBitQEx / VVR1 Vamana).
	HasVector      bool
	VectorDim      uint32
	HasIVF         bool
	IVFLists       uint32
	IVFNProbe      uint32
	HasVVR1        bool
	VVR1MaxDegree  uint16
	VVR1Ef         uint32
	NoLinearRaBitQ bool

	// Full-Text (BP128 BM25).
	HasFTS       bool
	FTSTermCount uint16
	FTSMinDF     uint64
	FTSUnionDF   uint64

	// Graph CSR (vgraph.Reader).
	HasGraph           bool
	GraphSeedCount     uint32
	GraphMaxHops       uint8
	GraphAvgDegree     float32
	GraphNodeCount     uint64
	GraphExactFrontier uint64
}

// MultiModalCostParams holds normalized hardware-calibrated cost weights for
// the unified 4-modality physical planner.
type MultiModalCostParams struct {
	// Per-row Roaring/BSI1 docID decode cost when materializing a pre-filter subset.
	BSIPreFilterRowCost float64
	// Amortized per-vector cost of contiguous 16-vec RaBitQ-ex SIMD FastScan.
	RaBitQBlockVecCost float64
	// Per-selected-doc top-K gather/heap update cost in subset scoring.
	SubsetSelectRowCost float64
	// Coarse IVF cluster routing + PrepareQueryInto overhead per probed list.
	IVFClusterProbeCost float64
	// Per-candidate post-filter callback check cost in IVFRaBitQEx.SearchInto.
	IVFPostFilterCost float64
	// Per-posting BM25 decode & scoring cost in BP128 Block-Max WAND.
	BP128PostingCost float64
	// Per-hit rank/score fusion overhead in FilteredFusionEngine.
	FusionHitCost float64
	// Per-edge CSR traversal cost in vgraph.Reader.TraverseTypedInto.
	GraphEdgeCost float64
	// Per-frontier-node relational filter intersection cost.
	GraphFilterCheckCost float64
	// Per-frontier-node dense/text scoring cost after graph expansion.
	GraphFrontierScoreCost float64
	// Optional multiplicative recall penalty when IVF nprobe < kLists on a
	// selective filter where unprobed clusters may drop matching documents.
	SelectiveIVFRiskWeight float64
	// Per-expanded-edge/candidate cost for VVR1 Vamana + RaBitQ-ex FastScan search.
	VVR1StepCost float64
}

// DefaultMultiModalCostParams returns baseline Apple-Silicon/x86-64 calibrated
// cost weights favoring exact BSI1 pre-filter on selective regimes (0.1%-5%),
// IVFRaBitQEx post-filter on broad vector regimes (50%-95%), joint
// FilteredFusionEngine whenever BP128+RaBitQ-ex co-occur, and Graph-first
// expansion when the reachable CSR frontier beats full-corpus candidate scans.
func DefaultMultiModalCostParams() MultiModalCostParams {
	return MultiModalCostParams{
		BSIPreFilterRowCost:    0.18,
		RaBitQBlockVecCost:     0.22,
		SubsetSelectRowCost:    0.14,
		IVFClusterProbeCost:    24.0,
		IVFPostFilterCost:      0.55,
		BP128PostingCost:       0.12,
		FusionHitCost:          0.35,
		GraphEdgeCost:          0.08,
		GraphFilterCheckCost:   0.06,
		GraphFrontierScoreCost: 0.30,
		SelectiveIVFRiskWeight: 18.0,
		VVR1StepCost:           0.42,
	}
}

// MultiModalPlanChoice is the pointer-free, stack-allocatable output of
// PlanMultiModal, carrying full cost breakdowns for explainability and tests.
type MultiModalPlanChoice struct {
	Strategy       MultiModalStrategy
	RelSelectivity float64
	FTSSelectivity float64
	GraphFrontier  uint64
	EstCandidates  float64
	CostBSIPre     float64
	CostIVFPost    float64
	CostHybridFuse float64
	CostGraphFirst float64
	CostVVR1       float64
	ChosenCost     float64
}

// MeasureRoaringSelectivity returns the exact matching document count and
// selectivity fraction in [0, 1] directly from RoaringView metadata (O(1), 0 B/0).
func MeasureRoaringSelectivity(mask *storeio.RoaringView, corpusRows uint64) (uint64, float64) {
	if corpusRows == 0 {
		return 0, 0
	}
	if mask == nil {
		return corpusRows, 1.0
	}
	cnt := mask.Count()
	if cnt > corpusRows {
		cnt = corpusRows
	}
	return cnt, float64(cnt) / float64(corpusRows)
}

// MeasureBSIEqSelectivity evaluates exact BSI1 equality into caller-owned dst
// and returns the exact matching cardinality and selectivity in [0, 1].
func MeasureBSIEqSelectivity(
	bsi *storeio.BSIView,
	target int64,
	mask *storeio.RoaringView,
	dst []byte,
	sc *storeio.BSIScratch,
) (exactCount uint64, sel float64, out []byte, err error) {
	if bsi == nil || bsi.Rows() == 0 {
		return 0, 0, dst[:0], nil
	}
	out, err = bsi.EqInto(dst[:0], target, mask, sc)
	if err != nil {
		return 0, 0, out, err
	}
	var view storeio.RoaringView
	if err = storeio.OpenVRP1Into(out, &view); err != nil {
		return 0, 0, out, err
	}
	cnt := view.Count()
	return cnt, float64(cnt) / float64(bsi.Rows()), out, nil
}

// MeasureBSIRangeSelectivity evaluates exact BSI1 range selectivity into
// caller-owned dst and returns the exact matching cardinality and selectivity.
func MeasureBSIRangeSelectivity(
	bsi *storeio.BSIView,
	lo, hi int64,
	loIncl, hiIncl bool,
	mask *storeio.RoaringView,
	dst []byte,
	sc *storeio.BSIScratch,
) (exactCount uint64, sel float64, out []byte, err error) {
	if bsi == nil || bsi.Rows() == 0 {
		return 0, 0, dst[:0], nil
	}
	out, err = bsi.BetweenInto(dst[:0], lo, hi, loIncl, hiIncl, mask, sc)
	if err != nil {
		return 0, 0, out, err
	}
	var view storeio.RoaringView
	if err = storeio.OpenVRP1Into(out, &view); err != nil {
		return 0, 0, out, err
	}
	cnt := view.Count()
	return cnt, float64(cnt) / float64(bsi.Rows()), out, nil
}

// MeasureBP128TermSelectivity returns the exact document frequency and
// selectivity fraction for term from a BP128Index with zero heap allocations.
func MeasureBP128TermSelectivity(idx *pgfts.BP128Index, term []byte) (uint64, float64) {
	if idx == nil || idx.NumDocs() == 0 {
		return 0, 0
	}
	df := uint64(idx.TermDF(term))
	return df, float64(df) / float64(idx.NumDocs())
}

// estimateGraphFrontier computes the expected reachable node count from spec.
func estimateGraphFrontier(spec MultiModalQuerySpec) (frontier uint64, edges float64) {
	if !spec.HasGraph || spec.GraphSeedCount == 0 {
		return 0, 0
	}
	capNodes := spec.GraphNodeCount
	if capNodes == 0 {
		capNodes = spec.CorpusRows
	}
	if spec.GraphExactFrontier > 0 {
		f := spec.GraphExactFrontier
		if capNodes > 0 && f > capNodes {
			f = capNodes
		}
		deg := float64(spec.GraphAvgDegree)
		if deg < 1 {
			deg = 1
		}
		return f, float64(f) * deg
	}
	hops := int(spec.GraphMaxHops)
	if hops <= 0 {
		hops = 1
	}
	deg := float64(spec.GraphAvgDegree)
	if deg < 1 {
		deg = 1
	}
	est := float64(spec.GraphSeedCount)
	var totalEdges float64
	for range hops {
		stepEdges := est * deg
		totalEdges += stepEdges
		est = est + stepEdges
		if capNodes > 0 && est >= float64(capNodes) {
			est = float64(capNodes)
			break
		}
	}
	if est < 1 {
		est = 1
	}
	return uint64(math.Ceil(est)), totalEdges
}

// PlanMultiModal selects the lowest-cost physical operator across all four
// modalities (BSI1/Roaring relational filter, RaBitQ-ex/IVFRaBitQEx vector,
// BP128 BM25 FTS, and vgraph CSR) with 0 B/op, 0 allocs/op.
func PlanMultiModal(spec MultiModalQuerySpec, params MultiModalCostParams) MultiModalPlanChoice {
	n := float64(spec.CorpusRows)
	if n < 1 {
		n = 1
	}
	topK := float64(spec.TopK)
	if topK < 1 {
		topK = 10
	}
	if topK > n {
		topK = n
	}

	relSel := 1.0
	relCount := n
	if spec.HasRelFilter {
		if spec.RelExactCount > spec.CorpusRows && spec.CorpusRows > 0 {
			relCount = n
		} else {
			relCount = float64(spec.RelExactCount)
		}
		relSel = clamp01(relCount / n)
	}

	ftsSel := 1.0
	ftsWork := 0.0
	if spec.HasFTS {
		df := spec.FTSUnionDF
		if df == 0 {
			df = spec.FTSMinDF
		}
		if df == 0 && spec.CorpusRows > 0 {
			df = spec.CorpusRows / 10
		}
		ftsWork = float64(df)
		if spec.CorpusRows > 0 {
			ftsSel = clamp01(float64(df) / n)
		}
	}

	frontier, graphEdges := estimateGraphFrontier(spec)

	// Cost 1: Exact BSI1/Roaring pre-filter -> RaBitQ-ex sparse block-skipping
	// FastScan (TopKSubsetInto / TopKBitsetInto, #1515). Empty 16-vector blocks
	// and empty 64-vector bitset words are skipped with zero LUT calls, so
	// selective regimes (0.1%, 1%, 5%) touch only a fraction of the corpus while
	// guaranteeing 100% filtered recall.
	costBSIPre := math.Inf(1)
	if spec.HasVector {
		numBlocks := math.Ceil(n / 16.0)
		touchedBlocks := numBlocks
		if spec.HasRelFilter && relSel < 1.0 {
			if relCount <= 0 {
				touchedBlocks = 0
			} else {
				// Exact (1 - relSel)^16 in 4 multiplications (~10x faster than math.Pow).
				p := 1.0 - relSel
				p *= p
				p *= p
				p *= p
				p *= p
				touchedBlocks = numBlocks * (1.0 - p)
				if touchedBlocks > relCount {
					touchedBlocks = relCount
				}
			}
		}
		blockCost := touchedBlocks * 16.0 * params.RaBitQBlockVecCost
		preFilterDecode := 0.0
		if spec.HasRelFilter {
			preFilterDecode = relCount * params.BSIPreFilterRowCost
		}
		subsetSelect := relCount * params.SubsetSelectRowCost
		costBSIPre = preFilterDecode + blockCost + subsetSelect
		if spec.HasFTS || spec.NoLinearRaBitQ {
			// Running BSI pre-filter alone would drop BM25 fusion or requires RaBitQExStore.
			costBSIPre = math.Inf(1)
		}
	}

	// Cost 2: IVFRaBitQEx coarse routing + Roaring/bitset post-filter.
	// Dominates broad vector-only regimes (50%, 95%) where probed clusters
	// stay densely populated after filtering and avoid scanning all N vectors.
	costIVFPost := math.Inf(1)
	if spec.HasVector && spec.HasIVF && spec.IVFLists > 0 {
		nprobe := spec.IVFNProbe
		if nprobe == 0 || nprobe > spec.IVFLists {
			nprobe = spec.IVFLists
		}
		probeFrac := float64(nprobe) / float64(spec.IVFLists)
		probedVecs := n * probeFrac
		// Expected surviving candidates passing post-filter check.
		filterChecks := probedVecs
		if !spec.HasRelFilter {
			filterChecks = 0
		}
		// Under very selective filters with partial nprobe, unprobed clusters
		// miss true top-K hits and force over-probing; model that exact penalty
		// inversely with selectivity.
		recallRisk := 0.0
		if spec.HasRelFilter && relSel < 0.20 && probeFrac < 1.0 {
			recallRisk = n * params.SelectiveIVFRiskWeight * (0.20 - relSel) * (1.0 - probeFrac)
		}
		costIVFPost = float64(nprobe)*params.IVFClusterProbeCost +
			probedVecs*params.RaBitQBlockVecCost +
			filterChecks*params.IVFPostFilterCost +
			recallRisk
		if spec.HasFTS {
			costIVFPost = math.Inf(1)
		}
	}

	// Cost 3: Joint BP128 BM25 + RaBitQ-ex FilteredFusionEngine (#1481).
	// Selected whenever FTS + vector (or standalone FTS) are active and Graph
	// does not collapse the candidate space first.
	costHybrid := math.Inf(1)
	if spec.HasFTS {
		densePart := 0.0
		if spec.HasVector {
			if spec.HasIVF && spec.IVFLists > 0 && spec.IVFNProbe > 0 && spec.IVFNProbe < spec.IVFLists {
				probeFrac := float64(spec.IVFNProbe) / float64(spec.IVFLists)
				densePart = float64(spec.IVFNProbe)*params.IVFClusterProbeCost + n*probeFrac*params.RaBitQBlockVecCost
			} else {
				densePart = n * params.RaBitQBlockVecCost
			}
		}
		bm25Part := ftsWork * params.BP128PostingCost
		if spec.HasRelFilter && relSel < 0.5 {
			// Over-fetch needed when post-filtering BP128 postings.
			bm25Part *= (1.0 + math.Min(4.0, 0.25/math.Max(relSel, 0.01)))
		}
		fusionPart := math.Max(topK*4.0, 64.0) * params.FusionHitCost
		costHybrid = densePart + bm25Part + fusionPart
	}

	// Cost 4: Graph-first CSR expansion -> filter intersection -> score frontier.
	// Dominates when the graph traversal yields a compact frontier relative to
	// scanning the corpus/IVF/FTS lists.
	costGraph := math.Inf(1)
	if spec.HasGraph && spec.GraphSeedCount > 0 {
		f := float64(frontier)
		filterChecks := 0.0
		surviving := f
		if spec.HasRelFilter {
			filterChecks = f * params.GraphFilterCheckCost
			surviving = f * relSel
			if surviving < 1 && f > 0 && relCount > 0 {
				surviving = 1
			}
		}
		scoreWork := surviving * params.GraphFrontierScoreCost
		if spec.HasFTS {
			scoreWork *= (1.0 + float64(max(spec.FTSTermCount, 1))*0.35)
		}
		costGraph = graphEdges*params.GraphEdgeCost + filterChecks + scoreWork
	}

	// Choose minimum cost deterministically.
	// Cost 5: Flat single-layer Vamana + RaBitQ-ex FastScan (VVR1).
	// Selected for unfiltered dense vector queries where sublinear graph hops
	// beat linear FastScan and IVF coarse probes with zero GC pointers.
	costVVR1 := math.Inf(1)
	if spec.HasVector && spec.HasVVR1 && !spec.HasRelFilter && !spec.HasFTS && !spec.HasGraph {
		ef := float64(spec.VVR1Ef)
		if ef < topK {
			ef = max(topK*4, 64)
		}
		deg := float64(spec.VVR1MaxDegree)
		if deg < 1 {
			deg = 32
		}
		stepCost := params.VVR1StepCost
		if stepCost <= 0 {
			stepCost = 0.42
		}
		costVVR1 = ef * deg * stepCost
	}

	out := MultiModalPlanChoice{
		Strategy:       MMPlanBSIPreFilterRaBitQ,
		RelSelectivity: relSel,
		FTSSelectivity: ftsSel,
		GraphFrontier:  frontier,
		EstCandidates:  relCount,
		CostBSIPre:     costBSIPre,
		CostIVFPost:    costIVFPost,
		CostHybridFuse: costHybrid,
		CostGraphFirst: costGraph,
		CostVVR1:       costVVR1,
		ChosenCost:     costBSIPre,
	}
	if costIVFPost < out.ChosenCost {
		out.Strategy = MMPlanIVFRaBitQPostFilter
		out.ChosenCost = costIVFPost
		if spec.HasIVF && spec.IVFLists > 0 {
			nprobe := spec.IVFNProbe
			if nprobe == 0 || nprobe > spec.IVFLists {
				nprobe = spec.IVFLists
			}
			out.EstCandidates = n * (float64(nprobe) / float64(spec.IVFLists)) * relSel
		}
	}
	if costHybrid < out.ChosenCost {
		out.Strategy = MMPlanHybridBP128RaBitQFusion
		out.ChosenCost = costHybrid
		out.EstCandidates = math.Min(relCount, math.Max(ftsWork, topK))
	}
	if costGraph < out.ChosenCost {
		out.Strategy = MMPlanGraphFirstExpand
		out.ChosenCost = costGraph
		out.EstCandidates = float64(frontier) * relSel
	}
	if costVVR1 < out.ChosenCost {
		out.Strategy = MMPlanVVR1Vamana
		out.ChosenCost = costVVR1
		ef := float64(spec.VVR1Ef)
		if ef < topK {
			ef = max(topK*4, 64)
		}
		out.EstCandidates = math.Min(n, ef)
	}
	return out
}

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
		fusionSc:      hybrid.NewFilteredFusionScratch(),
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

var multiModalScratchPool = sync.Pool{
	New: func() any { return NewMultiModalScratch() },
}

// AcquireMultiModalScratch borrows a reusable scratch from the pool.
func AcquireMultiModalScratch() *MultiModalScratch {
	return multiModalScratchPool.Get().(*MultiModalScratch)
}

// ReleaseMultiModalScratch clears borrowed filter references and returns sc to the pool.
func ReleaseMultiModalScratch(sc *MultiModalScratch) {
	if sc == nil {
		return
	}
	sc.activeFilter = hybrid.DocFilter{}
	sc.activeWords = nil
	sc.hasFastW = false
	multiModalScratchPool.Put(sc)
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
		defer ReleaseMultiModalScratch(sc)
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
		defer ReleaseMultiModalScratch(sc)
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
