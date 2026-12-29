package planner

import (
	"math"
	"math/bits"
)

const (
	// FreeJoinMaxVars caps variable equivalence classes eligible for cyclic FreeJoin WCOJ.
	FreeJoinMaxVars = 8
	// FreeJoinMaxRels caps relations eligible for cyclic FreeJoin WCOJ.
	FreeJoinMaxRels = 8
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

// FDCarryMode describes how an eliminated dependent GROUP BY column obtains its value.
type FDCarryMode uint8

const (
	FDCarryNone FDCarryMode = iota
	FDCarryFirstValue
	FDCarryVFD1Map
	FDCarryFKLookup
)

// FKConstraint describes a foreign key Child.fk -> Parent.pk.
type FKConstraint struct {
	ChildTableID   uint32
	ChildFKColID   uint32
	ParentTableID  uint32
	ParentPKColID  uint32
	FKVerified     bool
	ParentPKUnique bool
	ChildFKNotNull bool
}

// DependentCarry records a column eliminated from GROUP BY because it is
// functionally determined by a surviving determinant key.
type DependentCarry struct {
	ColID    uint32
	DetColID uint32
	Mode     FDCarryMode
}

// GroupByRewriteResult holds the minimal GROUP BY keys and carried dependent columns.
type GroupByRewriteResult struct {
	Keys         []uint32
	Dropped      []DependentCarry
	ReducedCount int
}

// FDPushStatus reports the outcome of pushing WHERE B = const onto A via VFD1.
type FDPushStatus uint8

const (
	FDPushNone FDPushStatus = iota
	FDPushExact
	FDPushEmpty
	FDPushWithExceptions
)

// FKColumnRef identifies a projected or referenced column belonging to TableID.
type FKColumnRef struct {
	TableID uint32
	ColID   uint32
}

// CBOJoinNullMode identifies join null-preservation semantics for FK join elimination.
type CBOJoinNullMode uint8

const (
	CBOJoinTypeInner CBOJoinNullMode = iota
	CBOJoinTypeLeft
)

// EliminatedJoin records one redundant FK parent join removed from the plan.
type EliminatedJoin struct {
	ParentTableID     uint32
	ChildTableID      uint32
	ParentPKColID     uint32
	ChildFKColID      uint32
	InjectNotNull     bool
	ProjectedRemapped int
}

// JoinGraphEdgeDesc describes one edge for pure join-graph topology analysis.
type JoinGraphEdgeDesc struct {
	Left       uint8
	Right      uint8
	LeftColID  uint32
	RightColID uint32
	EquiJoin   bool
}

// JoinGraphSOTAInfo summarizes join-graph structural properties used to gate
// PredicateTransfer semi-join filtering and cyclic FreeJoin WCOJ plans.
type JoinGraphSOTAInfo struct {
	RelationCount        uint8
	EdgeCount            uint8
	EquiEdgeCount        uint8
	DistinctVarClasses   uint8
	ConnectedComponents  uint8
	IsConnected          bool
	HasCycle             bool
	UsePredicateTransfer bool
	UseFreeJoinWCOJ      bool
}

// AnalyzeJoinGraphSOTA inspects an equijoin graph with zero heap allocations
// using fixed stack union-find arrays.
func AnalyzeJoinGraphSOTA(edges []JoinGraphEdgeDesc, relCount int) JoinGraphSOTAInfo {
	var info JoinGraphSOTAInfo
	if relCount <= 0 || relCount > 32 {
		return info
	}
	info.RelationCount = uint8(relCount)

	var parent [32]uint8
	for i := range relCount {
		parent[i] = uint8(i)
	}
	find := func(x uint8) uint8 {
		for parent[x] != x {
			parent[x] = parent[parent[x]]
			x = parent[x]
		}
		return x
	}

	const maxVarNodes = 64
	var (
		varRel    [maxVarNodes]uint8
		varCol    [maxVarNodes]uint32
		varParent [maxVarNodes]uint8
		varLen    int
		varOver   bool
	)
	findVar := func(x uint8) uint8 {
		for varParent[x] != x {
			varParent[x] = varParent[varParent[x]]
			x = varParent[x]
		}
		return x
	}
	internVar := func(rel uint8, col uint32) (uint8, bool) {
		for i := range varLen {
			if varRel[i] == rel && varCol[i] == col {
				return uint8(i), true
			}
		}
		if varLen >= maxVarNodes {
			varOver = true
			return 0, false
		}
		idx := uint8(varLen)
		varRel[varLen] = rel
		varCol[varLen] = col
		varParent[varLen] = idx
		varLen++
		return idx, true
	}

	components := relCount
	for _, e := range edges {
		if int(e.Left) >= relCount || int(e.Right) >= relCount || e.Left == e.Right {
			continue
		}
		if info.EdgeCount < 255 {
			info.EdgeCount++
		}
		ra, rb := find(e.Left), find(e.Right)
		if ra == rb {
			if e.EquiJoin {
				info.HasCycle = true
			}
		} else {
			parent[rb] = ra
			components--
		}
		if e.EquiJoin {
			if info.EquiEdgeCount < 255 {
				info.EquiEdgeCount++
			}
			la, okL := internVar(e.Left, e.LeftColID)
			rbv, okR := internVar(e.Right, e.RightColID)
			if okL && okR {
				if va, vb := findVar(la), findVar(rbv); va != vb {
					varParent[vb] = va
				}
			}
		}
	}

	info.ConnectedComponents = uint8(components)
	info.IsConnected = components == 1
	if !varOver {
		var classes uint8
		for i := range varLen {
			if varParent[i] == uint8(i) {
				classes++
			}
		}
		info.DistinctVarClasses = classes
	}
	if info.IsConnected && relCount >= 3 && info.EquiEdgeCount >= 2 {
		info.UsePredicateTransfer = true
		if info.HasCycle && relCount <= FreeJoinMaxRels && !varOver && int(info.DistinctVarClasses) <= FreeJoinMaxVars {
			info.UseFreeJoinWCOJ = true
		}
	}
	return info
}

// CBODefaultSelectivity returns the standard fallback selectivity for op.
func CBODefaultSelectivity(op CBOPredOp) float64 {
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

// CBOApplySafeBound adjusts a naive join cardinality estimate using SafeBound
// degree-sequence upper bounds when both sides carry stats.
func CBOApplySafeBound(outRows float64, lSB, rSB *SafeBoundColStats) float64 {
	if lSB == nil || rSB == nil || lSB.L1 == 0 || rSB.L1 == 0 {
		return outRows
	}
	bound := max(1.0, float64(EstimateBinaryJoinBound(*lSB, *rSB)))
	if outRows > bound {
		return bound
	}
	lAvg := float64(lSB.L1) / float64(max(lSB.NDV, 1))
	rAvg := float64(rSB.L1) / float64(max(rSB.NDV, 1))
	if float64(lSB.MaxDeg) > 2.0*lAvg || float64(rSB.MaxDeg) > 2.0*rAvg {
		return bound
	}
	return outRows
}

// CBOJoinMaskEpoch returns the maximum table mutation epoch across set bits of mask.
func CBOJoinMaskEpoch(epochs []uint64, mask uint16) uint64 {
	var maxE uint64
	for tmp := mask; tmp != 0; tmp &= tmp - 1 {
		if idx := bits.TrailingZeros16(tmp); idx < len(epochs) && epochs[idx] > maxE {
			maxE = epochs[idx]
		}
	}
	return maxE
}

// CBODampSelectivities combines surviving uncorrelated predicate selectivities
// ascending with exponential damping starting at the 3rd term.
func CBODampSelectivities(rem []float64, combined float64, tail []float64) float64 {
	for i := 1; i < len(rem); i++ {
		v := rem[i]
		j := i - 1
		for j >= 0 && rem[j] > v {
			rem[j+1] = rem[j]
			j--
		}
		rem[j+1] = v
	}
	out := combined
	if len(rem) > 0 {
		out = rem[0]
	}
	if len(rem) > 1 {
		out *= rem[1]
	}
	exp := 0.5
	for i := 2; i < len(rem); i++ {
		out *= math.Pow(rem[i], exp)
		exp *= 0.5
	}
	for _, s := range tail {
		out *= math.Pow(s, exp)
		exp *= 0.5
	}
	return clamp01Unit(out)
}

func clamp01Unit(v float64) float64 {
	if v < 0 || math.IsNaN(v) {
		return 0
	}
	return min(v, 1.0)
}
