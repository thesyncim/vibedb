//go:build !noext

package query

import (
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibetin/pgfts"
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
// selectivity fraction in [0, 1] directly from Roaring bitmap metadata (O(1), 0 B/0).
func MeasureRoaringSelectivity(mask interface{ Count() uint64 }, corpusRows uint64) (uint64, float64) {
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
