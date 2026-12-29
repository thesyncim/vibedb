//go:build !noext

package query

import (
	"github.com/thesyncim/vibedb-ext/multimodal"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibetin/pgfts"
)

// MultiModalStrategy identifies the physical execution operator selected by the
// unified 4-modality cost planner (Relational BSI1 + RaBitQ-ex Vector + BP128
// FTS + Graph CSR).
type MultiModalStrategy = multimodal.MultiModalStrategy

const (
	// MMPlanBSIPreFilterRaBitQ applies an exact BSI1/Roaring pre-filter and
	// scores/selects strictly over the surviving subset via RaBitQ-ex.
	MMPlanBSIPreFilterRaBitQ = multimodal.MMPlanBSIPreFilterRaBitQ
	// MMPlanIVFRaBitQPostFilter probes coarse IVFRaBitQEx clusters and applies
	// the Roaring/bitset predicate as a post-filter inside SearchInto.
	MMPlanIVFRaBitQPostFilter = multimodal.MMPlanIVFRaBitQPostFilter
	// MMPlanHybridBP128RaBitQFusion executes joint BP128 BM25 + RaBitQ-ex fusion
	// through internal/hybrid.FilteredFusionEngine (#1481).
	MMPlanHybridBP128RaBitQFusion = multimodal.MMPlanHybridBP128RaBitQFusion
	// MMPlanGraphFirstExpand expands seed nodes through vgraph.Reader CSR edges,
	// intersects with any BSI1/Roaring filter, and scores only the reachable frontier.
	MMPlanGraphFirstExpand = multimodal.MMPlanGraphFirstExpand
	// MMPlanVVR1Vamana executes unfiltered or broad dense vector search over a
	// flat single-layer Vamana + RaBitQ-ex FastScan index (VVR1).
	MMPlanVVR1Vamana = multimodal.MMPlanVVR1Vamana
)

// ErrNoMultiModalEngine is returned when ExecuteInto cannot run the chosen
// strategy because its required engine handle is nil.
var ErrNoMultiModalEngine = multimodal.ErrNoMultiModalEngine

// MultiModalQuerySpec is a pointer-free, stack-allocatable descriptor of a
// 4-modality query passed into PlanMultiModal. Zero heap allocations.
type MultiModalQuerySpec = multimodal.MultiModalQuerySpec

// MultiModalCostParams holds normalized hardware-calibrated cost weights for
// the unified 4-modality physical planner.
type MultiModalCostParams = multimodal.MultiModalCostParams

// MultiModalPlanChoice is the pointer-free, stack-allocatable output of
// PlanMultiModal, carrying full cost breakdowns for explainability and tests.
type MultiModalPlanChoice = multimodal.MultiModalPlanChoice

// DefaultMultiModalCostParams returns baseline Apple-Silicon/x86-64 calibrated
// cost weights.
func DefaultMultiModalCostParams() MultiModalCostParams {
	return multimodal.DefaultMultiModalCostParams()
}

// MeasureRoaringSelectivity returns the exact matching document count and
// selectivity fraction in [0, 1] directly from Roaring bitmap metadata (O(1), 0 B/0).
func MeasureRoaringSelectivity(mask interface{ Count() uint64 }, corpusRows uint64) (uint64, float64) {
	return multimodal.MeasureRoaringSelectivity(mask, corpusRows)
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
	return multimodal.MeasureBP128TermSelectivity(idx, term)
}

// PlanMultiModal selects the lowest-cost physical operator across all four
// modalities (BSI1/Roaring relational filter, RaBitQ-ex/IVFRaBitQEx vector,
// BP128 BM25 FTS, and vgraph CSR) with 0 B/op, 0 allocs/op.
func PlanMultiModal(spec MultiModalQuerySpec, params MultiModalCostParams) MultiModalPlanChoice {
	return multimodal.PlanMultiModal(spec, params)
}
