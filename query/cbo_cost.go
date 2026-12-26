package query

import (
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// CBOPredOp identifies a single column predicate shape for selectivity costing.
type CBOPredOp uint8

const (
	CBOPredEq CBOPredOp = iota + 1
	CBOPredNEq
	CBOPredLT
	CBOPredLE
	CBOPredGT
	CBOPredGE
	CBOPredBetween
	CBOPredIn
	CBOPredLikePrefix
	CBOPredIsNull
	CBOPredIsNotNull
)

// CBOPredicate is a pointer-free, stack-allocatable predicate descriptor used
// by the unified CBO selectivity estimator and physical operator selector.
type CBOPredicate struct {
	ColID    uint32
	Op       CBOPredOp
	Kind     storeio.VCS1Kind
	Key      uint64 // order-preserving lower/equality key
	KeyHi    uint64 // order-preserving upper key (for Between)
	Hash     uint64 // exact MCV key (same as Key for numeric/bool; FNV-1a for string)
	InKeys   [8]uint64
	InHashes [8]uint64
	InLen    uint8
	Prefix   string // literal prefix for CBOPredLikePrefix
}

// CBOCostParams holds normalized per-row / per-byte operator cost weights.
type CBOCostParams struct {
	PointLookupCost   float64
	BSIBitSliceCost   float64
	VBDDictCost       float64
	VCC1FDCost        float64
	LateMatDecodeCost float64
	CWPTRowCost       float64
	CSBARowCost       float64
	RowScanCost       float64
	RowDecodeByteCost float64
	HashBuildRowCost  float64
	HashProbeRowCost  float64
	MergeSortRowCost  float64
	NestedLoopPair    float64
	NetworkByteCost   float64
	ShuffleRowCost    float64
}

// DefaultCBOCostParams returns baseline hardware-calibrated cost weights.
func DefaultCBOCostParams() CBOCostParams {
	return CBOCostParams{
		PointLookupCost:   1.5,
		BSIBitSliceCost:   0.08,
		VBDDictCost:       0.10,
		VCC1FDCost:        0.04,
		LateMatDecodeCost: 0.60,
		CWPTRowCost:       0.18,
		CSBARowCost:       0.12,
		RowScanCost:       1.00,
		RowDecodeByteCost: 0.008,
		HashBuildRowCost:  2.20,
		HashProbeRowCost:  0.85,
		MergeSortRowCost:  0.45,
		NestedLoopPair:    0.15,
		NetworkByteCost:   0.05,
		ShuffleRowCost:    1.40,
	}
}

// CBOStorageCaps describes the physical access structures available for a table.
type CBOStorageCaps struct {
	HasPKIndex   bool
	HasExactPK   bool
	HasBSI1      bool
	HasVBD1      bool
	HasVCC1FD    bool
	HasCWPT      bool
	HasCSBA      bool
	RowBytes     uint32
	ColBytes     uint32
	ProjColCount uint16
	HasLimit     bool
	Limit        uint64
	HasOrderBy   bool
}

// CBOAccessChoice is the deterministic output of ChooseAccessPath.
type CBOAccessChoice struct {
	Path          PhysicalAccessPath
	EstimatedRows float64
	Selectivity   float64
	Cost          float64
}

// CBOJoinChoice is the deterministic output of ChooseJoinStrategy.
type CBOJoinChoice struct {
	Strategy   PhysicalJoinStrategy
	BuildRight bool
	Cost       float64
}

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
	if stats == nil || !stats.Verified || stats.RowCount == 0 {
		return cboDefaultSelectivity(pred.Op)
	}
	col, ok := stats.LookupColumn(pred.ColID)
	if !ok {
		return cboDefaultSelectivity(pred.Op)
	}
	return cboColumnSelectivity(&col, pred)
}

func cboDefaultSelectivity(op CBOPredOp) float64 {
	switch op {
	case CBOPredEq:
		return 0.01
	case CBOPredNEq:
		return 0.99
	case CBOPredLT, CBOPredLE, CBOPredGT, CBOPredGE:
		return 0.30
	case CBOPredBetween:
		return 0.25
	case CBOPredIn:
		return 0.05
	case CBOPredLikePrefix:
		return 0.10
	case CBOPredIsNull:
		return 0.05
	case CBOPredIsNotNull:
		return 0.95
	default:
		return 0.25
	}
}

func cboColumnSelectivity(col *storeio.VCS1ColumnView, pred CBOPredicate) float64 {
	pNull := col.NullFraction()
	nonNullFrac := 1.0 - pNull
	if nonNullFrac < 0 {
		nonNullFrac = 0
	}
	switch pred.Op {
	case CBOPredIsNull:
		return pNull
	case CBOPredIsNotNull:
		return nonNullFrac
	case CBOPredEq:
		hash := pred.Hash
		if pred.Kind != storeio.VCS1KindString {
			hash = pred.Key
		}
		return clamp01(col.EstimateEqualFraction(hash, pred.Key))
	case CBOPredNEq:
		hash := pred.Hash
		if pred.Kind != storeio.VCS1KindString {
			hash = pred.Key
		}
		pEq := col.EstimateEqualFraction(hash, pred.Key)
		return clamp01(nonNullFrac - pEq)
	case CBOPredLT:
		return clamp01(col.EstimateRangeFraction(0, pred.Key, true, false))
	case CBOPredLE:
		return clamp01(col.EstimateRangeFraction(0, pred.Key, true, true))
	case CBOPredGT:
		return clamp01(col.EstimateRangeFraction(pred.Key, math.MaxUint64, false, true))
	case CBOPredGE:
		return clamp01(col.EstimateRangeFraction(pred.Key, math.MaxUint64, true, true))
	case CBOPredBetween:
		return clamp01(col.EstimateRangeFraction(pred.Key, pred.KeyHi, true, true))
	case CBOPredIn:
		n := int(pred.InLen)
		if n <= 0 {
			return 0
		}
		if n > len(pred.InKeys) {
			n = len(pred.InKeys)
		}
		var sum float64
		for i := 0; i < n; i++ {
			dup := false
			for j := 0; j < i; j++ {
				if pred.InKeys[j] == pred.InKeys[i] && (pred.Kind != storeio.VCS1KindString || pred.InHashes[j] == pred.InHashes[i]) {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			hash := pred.InHashes[i]
			if pred.Kind != storeio.VCS1KindString {
				hash = pred.InKeys[i]
			}
			sum += col.EstimateEqualFraction(hash, pred.InKeys[i])
		}
		if sum > nonNullFrac {
			return nonNullFrac
		}
		return clamp01(sum)
	case CBOPredLikePrefix:
		return clamp01(col.EstimatePrefixFraction(pred.Prefix))
	default:
		return cboDefaultSelectivity(pred.Op)
	}
}

// CBOSelectivityAND estimates the combined selectivity of a conjunction of
// predicates using pairwise correlation, functional dependency, and joint NDV
// information when present in stats. Zero allocations.
func CBOSelectivityAND(stats *storeio.VCS1StatsView, preds []CBOPredicate) float64 {
	return CBOSelectivityANDWithFD(stats, nil, 0, preds)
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
	if len(preds) == 0 {
		return 1.0
	}
	const maxInline = 16
	var sels [maxInline]float64
	var used [maxInline]bool
	var rem [maxInline]float64
	n := len(preds)
	if n > maxInline {
		n = maxInline
	}
	for i := 0; i < n; i++ {
		sels[i] = CBOSelectivity(stats, preds[i])
		if sels[i] == 0 {
			return 0
		}
	}

	// Pass 1: Eliminate predicates functionally determined by another predicate
	// via verified exact, null-safe FDGraph edges (X -> Y => P(X=a & Y=b) <= P(X=a)).
	if fds != nil && len(fds.Edges) > 0 {
		for i := 0; i < n; i++ {
			if used[i] {
				continue
			}
			for j := 0; j < n; j++ {
				if i == j || used[j] || preds[i].ColID == preds[j].ColID {
					continue
				}
				if ok, _, _ := fds.Determines(tableID, preds[i].ColID, preds[j].ColID); ok {
					// If both are equality predicates (e.g. city='Paris' AND country='FR'),
					// the determinant bounds the conjunction tightly: P(X=a & Y=b) <= min(P(X=a), P(Y=b)).
					if sels[j] < sels[i] {
						sels[i] = sels[j]
					}
					used[j] = true
				}
			}
		}
	}

	// Pass 2: Combine remaining predicates using VCS1 pairwise FD/jointNDV/
	// correlation statistics, collecting any uncorrelated survivors for
	// correlation-damped multiplication.
	remLen := 0
	for i := 0; i < n; i++ {
		if used[i] {
			continue
		}
		pA := sels[i]
		if stats != nil && stats.Verified {
			for j := i + 1; j < n; j++ {
				if used[j] || preds[i].ColID == preds[j].ColID {
					continue
				}
				ce, ok := stats.LookupCorr(preds[i].ColID, preds[j].ColID)
				if !ok {
					continue
				}
				pB := sels[j]
				// Exact / near-exact functional dependency: P(A & B) ~= min(P(A), P(B)).
				if ce.FDABMilli >= 950 || ce.FDBAMilli >= 950 {
					if pB < pA {
						pA = pB
					}
					used[j] = true
					continue
				}
				// Joint equality using observed jointNDV when available.
				if preds[i].Op == CBOPredEq && preds[j].Op == CBOPredEq && ce.JointNDV > 0 && stats.RowCount > 0 {
					joint := 1.0 / float64(ce.JointNDV)
					pMin := min(pA, pB)
					if joint > pMin {
						joint = pMin
					}
					indep := pA * pB
					if joint > indep {
						pA = joint
					} else {
						pA = indep
					}
					used[j] = true
					continue
				}
				// Continuous correlation blend between independence and min().
				absCorr := int(ce.CorrMilli)
				if absCorr < 0 {
					absCorr = -absCorr
				}
				if absCorr >= 300 {
					w := float64(absCorr) / 1000.0
					indep := pA * pB
					pMin := min(pA, pB)
					pA = indep*(1.0-w) + pMin*w
					used[j] = true
				}
			}
		}
		rem[remLen] = pA
		remLen++
	}

	// Sort surviving uncorrelated selectivities ascending (stack insertion sort, 0 allocs)
	// and apply exponential correlation damping starting at the 3rd term:
	//   s0 * s1 * s2^(1/2) * s3^(1/4) * ...
	// Preserves exact 2-predicate independence (s0*s1) while preventing
	// 100x-1000x collapse on multi-predicate correlated conjunctions.
	for i := 1; i < remLen; i++ {
		v := rem[i]
		j := i - 1
		for j >= 0 && rem[j] > v {
			rem[j+1] = rem[j]
			j--
		}
		rem[j+1] = v
	}
	combined := 1.0
	if remLen > 0 {
		combined = rem[0]
	}
	if remLen > 1 {
		combined *= rem[1]
	}
	exp := 0.5
	for i := 2; i < remLen; i++ {
		combined *= math.Pow(rem[i], exp)
		exp *= 0.5
	}
	// Multiply any tail predicates beyond maxInline conservatively with damping.
	for i := maxInline; i < len(preds); i++ {
		combined *= math.Pow(CBOSelectivity(stats, preds[i]), exp)
		exp *= 0.5
	}
	return clamp01(combined)
}

// CBOSelectivityOR estimates the combined selectivity of a disjunction of
// predicates (summing disjoint same-column ranges and using correlation-aware
// inclusion-exclusion across columns). Zero allocations.
func CBOSelectivityOR(stats *storeio.VCS1StatsView, preds []CBOPredicate) float64 {
	if len(preds) == 0 {
		return 0
	}
	missProb := 1.0
	for i := range preds {
		p := CBOSelectivity(stats, preds[i])
		if p >= 1.0 {
			return 1.0
		}
		if i > 0 && preds[i].ColID == preds[i-1].ColID && preds[i].Op == CBOPredEq && preds[i-1].Op == CBOPredEq {
			// Disjoint equalities on the same column add cleanly.
			curMatch := 1.0 - missProb
			curMatch += p
			if curMatch >= 1.0 {
				return 1.0
			}
			missProb = 1.0 - curMatch
			continue
		}
		missProb *= (1.0 - p)
	}
	return clamp01(1.0 - missProb)
}

// ChooseAccessPath selects the lowest-cost physical access operator for a
// single table given its VCS1 statistics, predicates, and storage capabilities.
func ChooseAccessPath(
	stats *storeio.VCS1StatsView,
	preds []CBOPredicate,
	caps CBOStorageCaps,
	params CBOCostParams,
) CBOAccessChoice {
	return ChooseAccessPathWithFD(stats, nil, 0, preds, caps, params)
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
	rows := float64(1000)
	if stats != nil && stats.Verified && stats.RowCount > 0 {
		rows = float64(stats.RowCount)
	}
	sel := CBOSelectivityANDWithFD(stats, fds, tableID, preds)
	estRows := rows * sel
	if estRows < 1 && sel > 0 {
		estRows = 1
	}
	if caps.HasLimit && float64(caps.Limit) < estRows {
		estRows = float64(caps.Limit)
	}

	rowBytes := float64(caps.RowBytes)
	if rowBytes <= 0 {
		rowBytes = 128
	}
	colBytes := float64(caps.ColBytes)
	if colBytes <= 0 {
		colBytes = rowBytes * 0.25
	}
	predCount := float64(len(preds))
	if predCount < 1 {
		predCount = 1
	}

	// Start from sequential row scan as the guaranteed fallback.
	best := CBOAccessChoice{
		Path:          AccessRowScan,
		EstimatedRows: estRows,
		Selectivity:   sel,
		Cost:          rows * (params.RowScanCost + rowBytes*params.RowDecodeByteCost*0.5),
	}
	consider := func(p PhysicalAccessPath, cost float64) {
		if cost < best.Cost {
			best.Path = p
			best.Cost = cost
		}
	}

	if caps.HasExactPK && caps.HasPKIndex {
		consider(AccessDirectPoint, params.PointLookupCost)
	}
	if caps.HasVCC1FD && len(preds) > 0 && sel <= 0.25 {
		consider(AccessVCC1FD, rows*params.VCC1FDCost+estRows*params.LateMatDecodeCost)
	}
	if caps.HasVBD1 && len(preds) > 0 && sel <= 0.35 {
		consider(AccessVBD1Dict, rows*params.VBDDictCost*predCount+estRows*params.LateMatDecodeCost)
	}
	if caps.HasBSI1 && len(preds) > 0 && sel <= 0.35 {
		consider(AccessBSI1, rows*params.BSIBitSliceCost*predCount+estRows*params.LateMatDecodeCost)
	}
	if (caps.HasBSI1 || caps.HasVBD1 || caps.HasCSBA) && len(preds) > 0 && sel <= 0.15 {
		consider(AccessLateMat, rows*params.CSBARowCost*predCount+estRows*(params.LateMatDecodeCost+colBytes*params.RowDecodeByteCost))
	}
	if caps.HasCWPT {
		cwptRows := rows
		if caps.HasLimit && !caps.HasOrderBy && sel > 0 {
			needed := float64(caps.Limit) / sel
			if needed < cwptRows {
				cwptRows = needed
			}
		}
		consider(AccessCWPT, cwptRows*(params.CWPTRowCost+colBytes*params.RowDecodeByteCost*0.15))
	}
	if caps.HasCSBA {
		consider(AccessCSBA, rows*(params.CSBARowCost+colBytes*params.RowDecodeByteCost*0.25))
	}

	return best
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
	return cboChooseJoinStrategyF64(float64(leftRows), float64(rightRows), float64(leftWidth), float64(rightWidth), nodeCount, equiJoin, params)
}

func cboChooseJoinStrategyF64(
	lr, rr, lw, rw float64,
	nodeCount uint16,
	equiJoin bool,
	params CBOCostParams,
) CBOJoinChoice {
	if lw <= 0 {
		lw = 64
	}
	if rw <= 0 {
		rw = 64
	}

	leftBytes := lr * lw
	rightBytes := rr * rw
	buildRight := rightBytes <= leftBytes
	buildRows, probeRows := lr, rr
	buildBytes := leftBytes
	if buildRight {
		buildRows, probeRows = rr, lr
		buildBytes = rightBytes
	}

	if !equiJoin {
		return CBOJoinChoice{
			Strategy:   JoinNestedLoop,
			BuildRight: buildRight,
			Cost:       lr*rr*params.NestedLoopPair + buildRows*params.HashBuildRowCost,
		}
	}

	hashBase := buildRows*params.HashBuildRowCost + probeRows*params.HashProbeRowCost
	best := CBOJoinChoice{
		Strategy:   JoinHashBroadcast,
		BuildRight: buildRight,
		Cost:       hashBase,
	}
	if nodeCount > 1 {
		fanout := float64(nodeCount - 1)
		broadcastNet := buildBytes * fanout * params.NetworkByteCost
		best.Cost = hashBase + broadcastNet

		repartCost := hashBase + (leftBytes+rightBytes)*params.NetworkByteCost + (lr+rr)*params.ShuffleRowCost
		if repartCost < best.Cost {
			best = CBOJoinChoice{
				Strategy:   JoinHashRepartition,
				BuildRight: buildRight,
				Cost:       repartCost,
			}
		}
	}

	// Merge join becomes competitive on very large inputs where hash table build
	// exceeds sequential merge + sort overhead.
	if buildRows > 100_000 {
		sortCost := lr*math.Log2(lr+1)*params.MergeSortRowCost + rr*math.Log2(rr+1)*params.MergeSortRowCost
		mergeNet := 0.0
		if nodeCount > 1 {
			mergeNet = (leftBytes+rightBytes)*params.NetworkByteCost + (lr+rr)*params.ShuffleRowCost
		}
		mergeCost := sortCost + mergeNet
		if mergeCost < best.Cost {
			best = CBOJoinChoice{
				Strategy:   JoinMerge,
				BuildRight: buildRight,
				Cost:       mergeCost,
			}
		}
	}
	return best
}

func clamp01(v float64) float64 {
	if v < 0 || math.IsNaN(v) {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}
