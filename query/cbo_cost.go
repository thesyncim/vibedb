package query

import (
	"github.com/thesyncim/vibedb-ext/cbo"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// CBOPredOp identifies a single column predicate shape for selectivity costing.
type CBOPredOp = cbo.CBOPredOp

const (
	CBOPredEq         = cbo.CBOPredEq
	CBOPredNEq        = cbo.CBOPredNEq
	CBOPredLT         = cbo.CBOPredLT
	CBOPredLE         = cbo.CBOPredLE
	CBOPredGT         = cbo.CBOPredGT
	CBOPredGE         = cbo.CBOPredGE
	CBOPredBetween    = cbo.CBOPredBetween
	CBOPredIn         = cbo.CBOPredIn
	CBOPredLikePrefix = cbo.CBOPredLikePrefix
	CBOPredIsNull     = cbo.CBOPredIsNull
	CBOPredIsNotNull  = cbo.CBOPredIsNotNull
)

// CBOPredicate is a pointer-free, stack-allocatable predicate descriptor used
// by the unified CBO selectivity estimator and physical operator selector.
type CBOPredicate = cbo.CBOPredicate

// CBOCostParams holds normalized per-row / per-byte operator cost weights.
type CBOCostParams = cbo.CBOCostParams

// DefaultCBOCostParams returns baseline hardware-calibrated cost weights.
func DefaultCBOCostParams() CBOCostParams { return cbo.DefaultCBOCostParams() }

// CBOStorageCaps describes the physical access structures available for a table.
type CBOStorageCaps = cbo.CBOStorageCaps

// CBOAccessChoice is the deterministic output of ChooseAccessPath.
type CBOAccessChoice = cbo.CBOAccessChoice

// CBOJoinChoice is the deterministic output of ChooseJoinStrategy.
type CBOJoinChoice = cbo.CBOJoinChoice

// OpenCBOStatsFromVSB1 validates and opens the embedded VCS1 stats section from
// a verified VSB1 sidecar bundle with zero allocations. Returns (false, nil)
// when the bundle contains no VCS1 section.
func OpenCBOStatsFromVSB1(bundle *storeio.VSB1View, dst *storeio.VCS1StatsView) (bool, error) {
	if bundle == nil {
		return false, nil
	}
	return bundle.OpenVCS1Stats(dst)
}

// CBOSelectivity estimates the fraction of rows matching pred in [0, 1] with
// zero allocations. Missing stats fall back to standard database defaults.
func CBOSelectivity(stats *storeio.VCS1StatsView, pred CBOPredicate) float64 {
	return cbo.CBOSelectivity(stats, pred)
}

// CBOSelectivityAND estimates the combined selectivity of a conjunction of
// predicates using pairwise correlation, functional dependency, and joint NDV
// information when present in stats. Zero allocations.
func CBOSelectivityAND(stats *storeio.VCS1StatsView, preds []CBOPredicate) float64 {
	return cbo.CBOSelectivityAND(stats, preds)
}

// CBOSelectivityANDWithFD estimates the combined selectivity of a conjunction
// of predicates while honoring exact, null-safe functional dependencies in fds
// (including transitive chains A -> B -> C) as well as VCS1 correlation/FD/
// joint-NDV stats and exponential correlation damping across 3+ uncorrelated
// predicates. Zero allocations.
func CBOSelectivityANDWithFD(
	stats *storeio.VCS1StatsView,
	fds *FDGraph,
	tableID uint32,
	preds []CBOPredicate,
) float64 {
	return cbo.CBOSelectivityANDWithFD(stats, fds, tableID, preds)
}

// CBOSelectivityOR estimates the combined selectivity of a disjunction of
// predicates (summing disjoint same-column ranges and using correlation-aware
// inclusion-exclusion across columns). Zero allocations.
func CBOSelectivityOR(stats *storeio.VCS1StatsView, preds []CBOPredicate) float64 {
	return cbo.CBOSelectivityOR(stats, preds)
}

// ChooseAccessPath selects the lowest-cost physical access operator for a
// single table given its VCS1 statistics, predicates, and storage capabilities.
func ChooseAccessPath(
	stats *storeio.VCS1StatsView,
	preds []CBOPredicate,
	caps CBOStorageCaps,
	params CBOCostParams,
) CBOAccessChoice {
	return cbo.ChooseAccessPath(stats, preds, caps, params)
}

// ChooseAccessPathWithFD selects the lowest-cost physical access operator using
// FD-aware multi-predicate selectivity estimation (0 B/op, 0 allocs/op warm).
func ChooseAccessPathWithFD(
	stats *storeio.VCS1StatsView,
	fds *FDGraph,
	tableID uint32,
	preds []CBOPredicate,
	caps CBOStorageCaps,
	params CBOCostParams,
) CBOAccessChoice {
	return cbo.ChooseAccessPathWithFD(stats, fds, tableID, preds, caps, params)
}

// ChooseJoinStrategy selects the lowest-cost join strategy and build side
// (always placing the smaller payload relation on the build side).
func ChooseJoinStrategy(
	leftRows, rightRows uint64,
	leftWidth, rightWidth uint32,
	nodeCount uint16,
	equiJoin bool,
	params CBOCostParams,
) CBOJoinChoice {
	return cbo.ChooseJoinStrategy(leftRows, rightRows, leftWidth, rightWidth, nodeCount, equiJoin, params)
}
