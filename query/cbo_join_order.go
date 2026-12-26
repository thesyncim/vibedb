package query

import (
	"math"
	"math/bits"
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/planner"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// MaxCBODPRelations is the exact bushy DPsub cutoff (2^10 = 1024 subsets).
// Larger join graphs fall back seamlessly to cost-based greedy merging.
const (
	MaxCBODPRelations = 10
	cboDPSubsets      = 1 << MaxCBODPRelations
	freeJoinMaxVars   = 8
	freeJoinMaxRels   = 8
)

// CBOMultiWayRelation describes one base relation entering multi-way join ordering.
type CBOMultiWayRelation struct {
	TableID     uint32
	Stats       *storeio.VCS1StatsView
	Preds       []CBOPredicate
	Caps        CBOStorageCaps
	Correlation *CorrelationGraph // optional VCC2 MST correlation forest; nil adds zero overhead
}

// CBOJoinEdge describes one join predicate connecting two relations in [0..n-1].
type CBOJoinEdge struct {
	Left           uint8
	Right          uint8
	LeftColID      uint32
	RightColID     uint32
	EquiJoin       bool
	Selectivity    float64            // optional explicit override; 0 derives from VCS1 NDV & nulls
	LeftSafeBound  *SafeBoundColStats // optional degree-sequence stats for skew-safe upper bounds
	RightSafeBound *SafeBoundColStats // optional degree-sequence stats for skew-safe upper bounds
}

// CBOJoinOrderInput holds the complete multi-way join graph for OptimizeJoinOrder.
type CBOJoinOrderInput struct {
	Relations         []CBOMultiWayRelation
	Edges             []CBOJoinEdge
	NodeCount         uint16
	Params            CBOCostParams
	AllowCrossProduct bool
	// Optional lock-free LEO runtime cardinality feedback ring. Nil adds zero overhead.
	LEO          *LEOFeedbackTable
	TableEpochs  []uint64 // optional per-relation mutation epoch indexed by relation index
	JoinGraphKey uint64   // optional precomputed join-graph hash for LEO join feedback keys
}

// CBODPScratch holds flat, pointer-free (noscan) DPsub working memory so warm
// multi-way join planning executes with 0 B/op, 0 allocs/op. Not safe for
// concurrent use; use AcquireCBODPScratch / ReleaseCBODPScratch for pooled access.
type CBODPScratch struct {
	cost       [cboDPSubsets]float64
	rows       [cboDPSubsets]float64
	width      [cboDPSubsets]float64
	leftSub    [cboDPSubsets]uint16
	rightSub   [cboDPSubsets]uint16
	validGen   [cboDPSubsets]uint32
	strategy   [cboDPSubsets]PhysicalJoinStrategy
	buildRight [cboDPSubsets]bool
	connected  [cboDPSubsets]bool
	gen        uint32

	relAdj  [MaxCBODPRelations]uint16
	relSel  [MaxCBODPRelations]float64
	relPath [MaxCBODPRelations]PhysicalAccessPath
	relCost [MaxCBODPRelations]float64
	relRows [MaxCBODPRelations]float64
	relW    [MaxCBODPRelations]float64
	relFlag [MaxCBODPRelations]uint8
	relTab  [MaxCBODPRelations]uint32

	// Inline edge arrays avoid heap slices on typical <= 32-edge join graphs.
	edgeSel     [32]float64
	edgeL       [32]uint8
	edgeR       [32]uint8
	edgeEqui    [32]bool
	edgeLen     int
	relEdgeMask [MaxCBODPRelations]uint32
	subEdgeMask [cboDPSubsets]uint32
}

// NewCBODPScratch allocates a reusable CBODPScratch.
func NewCBODPScratch() *CBODPScratch {
	return &CBODPScratch{}
}

var cboDPScratchPool = sync.Pool{
	New: func() any { return NewCBODPScratch() },
}

// AcquireCBODPScratch fetches a reusable CBODPScratch from the pool.
func AcquireCBODPScratch() *CBODPScratch {
	return cboDPScratchPool.Get().(*CBODPScratch)
}

// ReleaseCBODPScratch returns sc to the pool.
func ReleaseCBODPScratch(sc *CBODPScratch) {
	if sc == nil {
		return
	}
	cboDPScratchPool.Put(sc)
}

// cboEdgeSelectivity derives equijoin selectivity from VCS1 NDV and null
// fractions using the standard containment estimator:
//
//	sel = (1 - nullFracL) * (1 - nullFracR) / max(ndvL, ndvR, 1)
func cboEdgeSelectivity(
	rels []CBOMultiWayRelation,
	e CBOJoinEdge,
) float64 {
	if e.Selectivity > 0 && !math.IsNaN(e.Selectivity) && !math.IsInf(e.Selectivity, 0) {
		return clamp01(e.Selectivity)
	}
	if !e.EquiJoin {
		return 0.30
	}
	lRel := &rels[e.Left]
	rRel := &rels[e.Right]

	var (
		hasL, hasR       bool
		ndvL, ndvR       float64
		nullL, nullR     float64
		rowsL, rowsR     float64
		colL, colR       storeio.VCS1ColumnView
		colOkL, colOkR   bool
		statsOkL, statsR bool
	)
	if lRel.Stats != nil && lRel.Stats.Verified && lRel.Stats.RowCount > 0 {
		statsOkL = true
		rowsL = float64(lRel.Stats.RowCount)
		colL, colOkL = lRel.Stats.LookupColumn(e.LeftColID)
		if colOkL {
			hasL = true
			ndvL = float64(colL.NDV)
			nullL = colL.NullFraction()
		}
	}
	if rRel.Stats != nil && rRel.Stats.Verified && rRel.Stats.RowCount > 0 {
		statsR = true
		rowsR = float64(rRel.Stats.RowCount)
		colR, colOkR = rRel.Stats.LookupColumn(e.RightColID)
		if colOkR {
			hasR = true
			ndvR = float64(colR.NDV)
			nullR = colR.NullFraction()
		}
	}

	if hasL && hasR {
		if ndvL < 1 {
			ndvL = 1
		}
		if ndvR < 1 {
			ndvR = 1
		}
		denom := ndvL
		if ndvR > denom {
			denom = ndvR
		}
		sel := ((1.0 - nullL) * (1.0 - nullR)) / denom
		if sel < 1e-9 {
			return 1e-9
		}
		return clamp01(sel)
	}
	if hasL {
		if ndvL < 1 {
			ndvL = 1
		}
		return clamp01((1.0 - nullL) / ndvL)
	}
	if hasR {
		if ndvR < 1 {
			ndvR = 1
		}
		return clamp01((1.0 - nullR) / ndvR)
	}
	if statsOkL && statsR {
		denom := math.Max(rowsL, rowsR)
		if denom < 1 {
			denom = 1
		}
		return clamp01(1.0 / denom)
	}
	return 0.10
}

// RecordLEOJoinFeedback records observed join output cardinality for a DPsub
// partition (mask = sub | comp) using the exact key lookup performed inside
// optimizeJoinOrderDPSub.
func RecordLEOJoinFeedback(
	tbl *LEOFeedbackTable,
	mask, sub, comp uint16,
	joinGraphKey, epoch uint64,
	estimatedRows float64,
	actualRows uint64,
) bool {
	if tbl == nil {
		return false
	}
	return tbl.Record(MakeLEOKey(uint64(mask), uint64(sub), uint64(comp), joinGraphKey), epoch, estimatedRows, actualRows)
}

// cboApplySafeBound adjusts a naive join cardinality estimate using SafeBound
// degree-sequence upper bounds when both sides carry stats. On skewed columns
// (MaxDeg > 2x avg degree), it replaces naive independence underestimates with
// the provable SafeBound upper bound; otherwise it caps estimates at bound.
func cboApplySafeBound(outRows float64, lSB, rSB *SafeBoundColStats) float64 {
	if lSB == nil || rSB == nil || lSB.L1 == 0 || rSB.L1 == 0 {
		return outRows
	}
	bound := float64(EstimateBinaryJoinBound(*lSB, *rSB))
	if bound < 1 {
		bound = 1
	}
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

func cboJoinMaskEpoch(epochs []uint64, mask uint16) uint64 {
	var maxE uint64
	for tmp := mask; tmp != 0; tmp &= tmp - 1 {
		idx := bits.TrailingZeros16(tmp)
		if idx < len(epochs) && epochs[idx] > maxE {
			maxE = epochs[idx]
		}
	}
	return maxE
}

// cboRelationAccessChoice computes the single-table access choice for r,
// refining multi-column conjunction selectivity through r.Correlation when
// VCC2 MST metadata is attached (0 B/op, 0 allocs/op on both paths).
func cboRelationAccessChoice(r *CBOMultiWayRelation, params CBOCostParams) CBOAccessChoice {
	ac := ChooseAccessPath(r.Stats, r.Preds, r.Caps, params)
	if r.Correlation == nil || r.Correlation.EdgeCount() == 0 || len(r.Preds) < 2 {
		return ac
	}
	var cPreds [MaxCorrelationCols]CorrelationPred
	n := len(r.Preds)
	if n > MaxCorrelationCols {
		n = MaxCorrelationCols
	}
	for i := range n {
		p := r.Preds[i]
		cPreds[i] = CorrelationPred{
			Col:         int(p.ColID),
			Selectivity: CBOSelectivity(r.Stats, p),
		}
	}
	corrSel := EstimateJointSelectivity(r.Correlation, cPreds[:n])
	for i := MaxCorrelationCols; i < len(r.Preds); i++ {
		corrSel *= CBOSelectivity(r.Stats, r.Preds[i])
	}
	corrSel = clamp01(corrSel)
	rows := float64(1000)
	if r.Stats != nil && r.Stats.Verified && r.Stats.RowCount > 0 {
		rows = float64(r.Stats.RowCount)
	}
	estRows := rows * corrSel
	if estRows < 1 && corrSel > 0 {
		estRows = 1
	}
	if r.Caps.HasLimit && float64(r.Caps.Limit) < estRows {
		estRows = float64(r.Caps.Limit)
	}
	ac.Selectivity = corrSel
	ac.EstimatedRows = estRows
	return ac
}

// OptimizeJoinOrder computes a cost-optimal bushy PhysicalPlan DAG for multi-way
// joins using VCS1 statistics. For n <= MaxCBODPRelations (10) it runs exact
// bushy DPsub with zero heap allocations on warm scratch; larger join graphs
// fall back to connected-first greedy merging.
func OptimizeJoinOrder(in CBOJoinOrderInput, sc *CBODPScratch) (PhysicalPlan, bool) {
	n := len(in.Relations)
	if n == 0 {
		var p PhysicalPlan
		p.Reset()
		return p, false
	}
	params := in.Params
	if params.RowScanCost == 0 && params.HashBuildRowCost == 0 {
		params = DefaultCBOCostParams()
	}
	if n == 1 {
		r := &in.Relations[0]
		plan, ok := BuildSingleTablePlan(r.TableID, r.Stats, r.Preds, r.Caps, params)
		if ok && r.Correlation != nil && r.Correlation.EdgeCount() > 0 && len(r.Preds) >= 2 && plan.Root >= 0 {
			ac := cboRelationAccessChoice(r, params)
			plan.Nodes[plan.Root].Selectivity = ac.Selectivity
			plan.Nodes[plan.Root].EstRows = ac.EstimatedRows
		}
		return plan, ok
	}
	if n > MaxCBODPRelations {
		return optimizeJoinOrderGreedy(in, params)
	}
	if sc == nil {
		sc = AcquireCBODPScratch()
		defer ReleaseCBODPScratch(sc)
	}
	return optimizeJoinOrderDPSub(in, params, sc)
}

func optimizeJoinOrderDPSub(in CBOJoinOrderInput, params CBOCostParams, sc *CBODPScratch) (PhysicalPlan, bool) {
	var plan PhysicalPlan
	plan.Reset()

	n := len(in.Relations)
	sc.gen++
	if sc.gen == 0 {
		clear(sc.validGen[:])
		sc.gen = 1
	}
	gen := sc.gen

	for i := range n {
		sc.relAdj[i] = 0
		sc.relEdgeMask[i] = 0
		r := &in.Relations[i]
		ac := cboRelationAccessChoice(r, params)
		w := float64(r.Caps.RowBytes)
		if w <= 0 {
			w = 64
		}
		est := ac.EstimatedRows
		if in.LEO != nil {
			colMask, predShape := BuildLEOPredShape(r.Preds)
			var ep uint64
			if i < len(in.TableEpochs) {
				ep = in.TableEpochs[i]
			}
			if adj, ok := in.LEO.AdjustEstimate(MakeLEOKey(uint64(r.TableID), colMask, predShape, 0), ep, est); ok {
				est = adj
			}
		}
		if est < 1 {
			est = 1
		}
		var flags uint8
		if len(r.Preds) > 0 && ac.Path != AccessRowScan {
			flags |= PhysFlagPushFilter
		}
		sc.relTab[i] = r.TableID
		sc.relPath[i] = ac.Path
		sc.relSel[i] = ac.Selectivity
		sc.relCost[i] = ac.Cost
		sc.relRows[i] = est
		sc.relW[i] = w
		sc.relFlag[i] = flags

		bit := uint16(1) << uint(i)
		sc.cost[bit] = ac.Cost
		sc.rows[bit] = est
		sc.width[bit] = w
		sc.leftSub[bit] = 0
		sc.rightSub[bit] = 0
		sc.connected[bit] = true
		sc.validGen[bit] = gen
	}

	var edgeLSB, edgeRSB [32]*SafeBoundColStats
	eLen := 0
	allEdgesInMask := true
	hasSafeBound := false
	for _, e := range in.Edges {
		if int(e.Left) >= n || int(e.Right) >= n || e.Left == e.Right {
			continue
		}
		sc.relAdj[e.Left] |= uint16(1) << uint(e.Right)
		sc.relAdj[e.Right] |= uint16(1) << uint(e.Left)
		if eLen < len(sc.edgeSel) {
			eb := uint32(1) << uint(eLen)
			sc.relEdgeMask[e.Left] |= eb
			sc.relEdgeMask[e.Right] |= eb
			sc.edgeL[eLen] = e.Left
			sc.edgeR[eLen] = e.Right
			sc.edgeEqui[eLen] = e.EquiJoin
			sc.edgeSel[eLen] = cboEdgeSelectivity(in.Relations, e)
			edgeLSB[eLen] = e.LeftSafeBound
			edgeRSB[eLen] = e.RightSafeBound
			if e.LeftSafeBound != nil && e.RightSafeBound != nil {
				hasSafeBound = true
			}
			eLen++
		} else {
			allEdgesInMask = false
		}
	}
	sc.edgeLen = eLen
	for i := range n {
		sc.subEdgeMask[uint16(1)<<uint(i)] = sc.relEdgeMask[i]
	}

	fullMask := (uint16(1) << uint(n)) - 1
	// Iterate subsets in increasing mask order (every proper subset has a
	// strictly smaller numeric index, guaranteeing bottom-up validity).
	for mask := uint16(3); mask <= fullMask; mask++ {
		if mask&(mask-1) == 0 {
			continue // singleton
		}
		lowBit := mask & -mask
		rest := mask ^ lowBit
		if allEdgesInMask {
			sc.subEdgeMask[mask] = sc.subEdgeMask[lowBit] | sc.subEdgeMask[rest]
		}
		bestCost := math.Inf(1)
		bestConn := false
		var (
			bestL, bestR uint16
			bestRows     float64
			bestWidth    float64
			bestStrat    PhysicalJoinStrategy
			bestBuildR   bool
		)

		// Fix lowest set bit in `sub` to visit each unordered partition {sub, comp}
		// exactly once with zero skipped iterations.
		for subRest := (rest - 1) & rest; ; subRest = (subRest - 1) & rest {
			sub := lowBit | subRest
			comp := rest ^ subRest
			if sc.validGen[sub] == gen && sc.validGen[comp] == gen {
				var (
					crossEdges uint32
					hasEdge    bool
				)
				if allEdgesInMask {
					crossEdges = sc.subEdgeMask[sub] & sc.subEdgeMask[comp]
					hasEdge = crossEdges != 0
				} else {
					var subAdj uint16
					for tmp := sub; tmp != 0; tmp &= tmp - 1 {
						subAdj |= sc.relAdj[bits.TrailingZeros16(tmp)]
					}
					hasEdge = subAdj&comp != 0
				}
				bothConn := hasEdge && sc.connected[sub] && sc.connected[comp]
				// Strictly prefer cross-join-free connected trees whenever one exists.
				if bothConn || !bestConn {
					var (
						hasEqui  bool
						crossSel = 1.0
					)
					lRows := sc.rows[sub]
					rRows := sc.rows[comp]
					lW := sc.width[sub]
					rW := sc.width[comp]
					var outRows float64
					if hasEdge {
						if allEdgesInMask {
							for ce := crossEdges; ce != 0; ce &= ce - 1 {
								ei := bits.TrailingZeros32(ce)
								if sc.edgeEqui[ei] {
									hasEqui = true
								}
								crossSel *= sc.edgeSel[ei]
							}
							outRows = lRows * rRows * crossSel
							if hasSafeBound {
								for ce := crossEdges; ce != 0; ce &= ce - 1 {
									ei := bits.TrailingZeros32(ce)
									outRows = cboApplySafeBound(outRows, edgeLSB[ei], edgeRSB[ei])
								}
							}
						} else {
							for ei := range eLen {
								lb := uint16(1) << uint(sc.edgeL[ei])
								rb := uint16(1) << uint(sc.edgeR[ei])
								if (sub&lb != 0 && comp&rb != 0) || (sub&rb != 0 && comp&lb != 0) {
									if sc.edgeEqui[ei] {
										hasEqui = true
									}
									crossSel *= sc.edgeSel[ei]
								}
							}
							outRows = lRows * rRows * crossSel
							if hasSafeBound {
								for ei := range eLen {
									lb := uint16(1) << uint(sc.edgeL[ei])
									rb := uint16(1) << uint(sc.edgeR[ei])
									if (sub&lb != 0 && comp&rb != 0) || (sub&rb != 0 && comp&lb != 0) {
										outRows = cboApplySafeBound(outRows, edgeLSB[ei], edgeRSB[ei])
									}
								}
							}
						}
					} else {
						outRows = lRows * rRows
					}
					if in.LEO != nil {
						ep := cboJoinMaskEpoch(in.TableEpochs, mask)
						if adj, ok := in.LEO.AdjustEstimate(MakeLEOKey(uint64(mask), uint64(sub), uint64(comp), in.JoinGraphKey), ep, outRows); ok {
							outRows = adj
						}
					}
					if outRows < 1 {
						outRows = 1
					}

					jc := ChooseJoinStrategy(
						uint64(math.Max(1, math.Round(lRows))),
						uint64(math.Max(1, math.Round(rRows))),
						uint32(math.Max(1, math.Round(lW))),
						uint32(math.Max(1, math.Round(rW))),
						in.NodeCount,
						hasEqui,
						params,
					)
					joinCost := jc.Cost
					if !hasEdge {
						// Heavy cross-product penalty ensures connected plans strictly win.
						joinCost += lRows * rRows * (params.NestedLoopPair + 1.0)
					}
					total := sc.cost[sub] + sc.cost[comp] + joinCost

					better := false
					if bothConn && !bestConn {
						better = true
					} else if (bothConn == bestConn) && total < bestCost {
						better = true
					}
					if better {
						bestConn = bothConn
						bestCost = total
						bestL = sub
						bestR = comp
						bestRows = outRows
						bestWidth = lW + rW
						bestStrat = jc.Strategy
						bestBuildR = jc.BuildRight
					}
				}
			}
			if subRest == 0 {
				break
			}
		}

		if math.IsInf(bestCost, 1) {
			continue
		}
		sc.cost[mask] = bestCost
		sc.rows[mask] = bestRows
		sc.width[mask] = bestWidth
		sc.leftSub[mask] = bestL
		sc.rightSub[mask] = bestR
		sc.strategy[mask] = bestStrat
		sc.buildRight[mask] = bestBuildR
		sc.connected[mask] = bestConn
		sc.validGen[mask] = gen
	}

	if sc.validGen[fullMask] != gen {
		return plan, false
	}
	root, ok := emitDPPhysicalPlan(&plan, sc, fullMask)
	if !ok {
		return plan, false
	}
	plan.Root = root
	plan.TotalCost = sc.cost[fullMask]
	return plan, true
}

func emitDPPhysicalPlan(plan *PhysicalPlan, sc *CBODPScratch, mask uint16) (int16, bool) {
	if mask&(mask-1) == 0 {
		// Singleton leaf scan.
		idx := bits.TrailingZeros16(mask)
		return plan.AddNode(PhysicalNode{
			Kind:        PhysOpScan,
			Access:      sc.relPath[idx],
			Flags:       sc.relFlag[idx],
			Left:        -1,
			Right:       -1,
			TableID:     sc.relTab[idx],
			EstRows:     sc.relRows[idx],
			Cost:        sc.relCost[idx],
			Selectivity: sc.relSel[idx],
		})
	}
	lIdx, ok := emitDPPhysicalPlan(plan, sc, sc.leftSub[mask])
	if !ok {
		return -1, false
	}
	rIdx, ok := emitDPPhysicalPlan(plan, sc, sc.rightSub[mask])
	if !ok {
		return -1, false
	}
	var flags uint8
	if sc.buildRight[mask] {
		flags |= PhysFlagBuildRight
	}
	lCost := sc.cost[sc.leftSub[mask]]
	rCost := sc.cost[sc.rightSub[mask]]
	nodeCost := sc.cost[mask] - lCost - rCost
	if nodeCost < 0 {
		nodeCost = 0
	}
	return plan.AddNode(PhysicalNode{
		Kind:    PhysOpJoin,
		Join:    sc.strategy[mask],
		Flags:   flags,
		Left:    lIdx,
		Right:   rIdx,
		EstRows: sc.rows[mask],
		Cost:    nodeCost,
	})
}

func optimizeJoinOrderGreedy(in CBOJoinOrderInput, params CBOCostParams) (PhysicalPlan, bool) {
	var plan PhysicalPlan
	plan.Reset()

	type comp struct {
		nodeIdx  int16
		rows     float64
		width    float64
		cost     float64
		mask     uint64
		edgeMask uint64
		active   bool
	}
	n := len(in.Relations)
	if n > 32 {
		return plan, false // PhysicalPlan has 64 nodes max (2n-1 <= 63).
	}
	var compsBuf [32]comp
	comps := compsBuf[:n]
	for i := range n {
		r := &in.Relations[i]
		ac := cboRelationAccessChoice(r, params)
		w := float64(r.Caps.RowBytes)
		if w <= 0 {
			w = 64
		}
		est := math.Max(1, ac.EstimatedRows)
		var flags uint8
		if len(r.Preds) > 0 && ac.Path != AccessRowScan {
			flags |= PhysFlagPushFilter
		}
		idx, ok := plan.AddNode(PhysicalNode{
			Kind:        PhysOpScan,
			Access:      ac.Path,
			Flags:       flags,
			Left:        -1,
			Right:       -1,
			TableID:     r.TableID,
			EstRows:     est,
			Cost:        ac.Cost,
			Selectivity: ac.Selectivity,
		})
		if !ok {
			return plan, false
		}
		comps[i] = comp{
			nodeIdx: idx,
			rows:    est,
			width:   w,
			cost:    ac.Cost,
			mask:    uint64(1) << uint(i),
			active:  true,
		}
	}

	var edgeSelsBuf [64]float64
	var edgeSels []float64
	useEdgeMask := len(in.Edges) <= 64
	var edgeEquiMask uint64
	if len(in.Edges) <= len(edgeSelsBuf) {
		edgeSels = edgeSelsBuf[:len(in.Edges)]
	} else {
		edgeSels = make([]float64, len(in.Edges))
	}
	for i, e := range in.Edges {
		if int(e.Left) < n && int(e.Right) < n && e.Left != e.Right {
			edgeSels[i] = cboEdgeSelectivity(in.Relations, e)
			if useEdgeMask {
				eb := uint64(1) << uint(i)
				comps[e.Left].edgeMask |= eb
				comps[e.Right].edgeMask |= eb
				if e.EquiJoin {
					edgeEquiMask |= eb
				}
			}
		}
	}

	remaining := n
	for remaining > 1 {
		bestI, bestJ := -1, -1
		bestConn := false
		bestCost := math.Inf(1)
		var (
			bestRows   float64
			bestStrat  PhysicalJoinStrategy
			bestBuildR bool
			bestJoinC  float64
		)
		for i := range n {
			if !comps[i].active {
				continue
			}
			for j := i + 1; j < n; j++ {
				if !comps[j].active {
					continue
				}
				hasEdge := false
				hasEqui := false
				crossSel := 1.0
				if useEdgeMask {
					cross := comps[i].edgeMask & comps[j].edgeMask
					if cross != 0 {
						hasEdge = true
						hasEqui = cross&edgeEquiMask != 0
						for ce := cross; ce != 0; ce &= ce - 1 {
							crossSel *= edgeSels[bits.TrailingZeros64(ce)]
						}
					}
				} else {
					for ei, e := range in.Edges {
						if int(e.Left) >= n || int(e.Right) >= n || e.Left == e.Right {
							continue
						}
						lb := uint64(1) << uint(e.Left)
						rb := uint64(1) << uint(e.Right)
						if (comps[i].mask&lb != 0 && comps[j].mask&rb != 0) ||
							(comps[i].mask&rb != 0 && comps[j].mask&lb != 0) {
							hasEdge = true
							if e.EquiJoin {
								hasEqui = true
							}
							crossSel *= edgeSels[ei]
						}
					}
				}
				if !hasEdge && bestConn {
					continue
				}
				outRows := math.Max(1, comps[i].rows*comps[j].rows*crossSel)
				jc := ChooseJoinStrategy(
					uint64(math.Max(1, math.Round(comps[i].rows))),
					uint64(math.Max(1, math.Round(comps[j].rows))),
					uint32(math.Max(1, math.Round(comps[i].width))),
					uint32(math.Max(1, math.Round(comps[j].width))),
					in.NodeCount,
					hasEqui,
					params,
				)
				joinCost := jc.Cost
				if !hasEdge {
					joinCost += comps[i].rows * comps[j].rows * (params.NestedLoopPair + 1.0)
				}
				total := comps[i].cost + comps[j].cost + joinCost
				if (hasEdge && !bestConn) || (hasEdge == bestConn && total < bestCost) {
					bestConn = hasEdge
					bestCost = total
					bestI = i
					bestJ = j
					bestRows = outRows
					bestStrat = jc.Strategy
					bestBuildR = jc.BuildRight
					bestJoinC = joinCost
				}
			}
		}
		if bestI < 0 || bestJ < 0 {
			return plan, false
		}
		var flags uint8
		if bestBuildR {
			flags |= PhysFlagBuildRight
		}
		jIdx, ok := plan.AddNode(PhysicalNode{
			Kind:    PhysOpJoin,
			Join:    bestStrat,
			Flags:   flags,
			Left:    comps[bestI].nodeIdx,
			Right:   comps[bestJ].nodeIdx,
			EstRows: bestRows,
			Cost:    bestJoinC,
		})
		if !ok {
			return plan, false
		}
		comps[bestI] = comp{
			nodeIdx:  jIdx,
			rows:     bestRows,
			width:    comps[bestI].width + comps[bestJ].width,
			cost:     bestCost,
			mask:     comps[bestI].mask | comps[bestJ].mask,
			edgeMask: comps[bestI].edgeMask | comps[bestJ].edgeMask,
			active:   true,
		}
		comps[bestJ].active = false
		remaining--
	}

	for i := range n {
		if comps[i].active {
			plan.Root = comps[i].nodeIdx
			plan.TotalCost = comps[i].cost
			return plan, true
		}
	}
	return plan, false
}

// OptimizeJoinsFromVCS1 drives Statement.OptimizeJoinsWithFilterStatus directly
// from verified VCS1 sidecar statistics. colName resolves a column ID to its
// SQL column name (may be nil when only table row counts are needed).
func (s *Statement) OptimizeJoinsFromVCS1(
	resolve func(table string) (stats *storeio.VCS1StatsView, colName func(colID uint32) string, preFiltered bool, ok bool),
) error {
	if s == nil || resolve == nil {
		return nil
	}
	if jg, ok := s.analyzeStatementJoinGraph(nil); ok {
		sp := s.ensureSOTAPlan()
		sp.HasJoinGraph = true
		sp.JoinGraph = jg
	}
	return s.OptimizeJoinsWithFilterStatus(func(table string) (planner.JoinTableStats, bool, bool) {
		vs, colName, preFiltered, ok := resolve(table)
		if !ok || vs == nil || !vs.Verified || vs.RowCount == 0 {
			return planner.JoinTableStats{}, false, false
		}
		jts := planner.JoinTableStats{
			RowCount: vs.RowCount,
			Analyzed: true,
		}
		if colName != nil && vs.ColCount > 0 {
			cols := make([]planner.JoinColumnStats, 0, vs.ColCount)
			for i := range vs.ColCount {
				cv := vs.ColumnAt(i)
				name := colName(cv.ColID)
				if name == "" {
					continue
				}
				cols = append(cols, planner.JoinColumnStats{
					Name:             name,
					NullCount:        cv.NullCount,
					NonNullCount:     cv.NonNullCount,
					DistinctEstimate: cv.NDV,
				})
			}
			jts.Columns = cols
		}
		return jts, preFiltered, true
	})
}

// JoinGraphSOTAInfo summarizes S1 join-graph structural properties used to
// gate PredicateTransfer semi-join filtering and cyclic FreeJoin WCOJ plans.
// Strictly pointer-free and stack-allocatable.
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
// using fixed stack union-find arrays, detecting cycles, variable equivalence
// classes, PredicateTransfer eligibility, and cyclic FreeJoin WCOJ eligibility.
func AnalyzeJoinGraphSOTA(edges []CBOJoinEdge, relCount int) JoinGraphSOTAInfo {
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
				va, vb := findVar(la), findVar(rbv)
				if va != vb {
					varParent[vb] = va
				}
			}
		}
	}

	info.ConnectedComponents = uint8(components)
	info.IsConnected = components == 1
	if !varOver {
		classes := 0
		for i := range varLen {
			if varParent[i] == uint8(i) {
				classes++
			}
		}
		info.DistinctVarClasses = uint8(classes)
	}
	if info.IsConnected && relCount >= 3 && info.EquiEdgeCount >= 2 {
		info.UsePredicateTransfer = true
		if info.HasCycle && relCount <= freeJoinMaxRels && !varOver && int(info.DistinctVarClasses) <= freeJoinMaxVars {
			info.UseFreeJoinWCOJ = true
		}
	}
	return info
}

// SOTAJoinTableInput supplies S2 statistics, optional BSI1/Roaring bitmaps,
// local predicates, and column-name/ID resolvers for one table entering
// Statement.OptimizeJoinsFromVCS1SOTA.
type SOTAJoinTableInput struct {
	TableID     uint32
	Stats       *storeio.VCS1StatsView
	BSI         *BSITableIndex
	Preds       []CBOPredicate
	PredStrings []string
	Caps        CBOStorageCaps
	ColName     func(colID uint32) string
	ColID       func(name string) (uint32, bool)
	PreFiltered bool
}

// SOTAStatementPlan retains the latest S1/S2/S4 planning summary and reusable
// scratch on a prepared Statement so warm re-planning performs 0 B/0 allocs.
type SOTAStatementPlan struct {
	HasJoinGraph  bool
	JoinGraph     JoinGraphSOTAInfo
	HasExactCard  bool
	MaxSkewFactor float64
	ShortCircuit  bool
	Estimates     [MaxCBODPRelations]BSICardEstimate
	EstimateCount int

	HasGroupByRewrite   bool
	GroupByTableID      uint32
	GroupByReducedCount int
	GroupByKeys         [sotaMaxFDNodes]uint32
	GroupByKeyCount     int
	GroupByDropped      [sotaMaxFDNodes]DependentCarry
	GroupByDroppedCount int

	HasMultiModal bool
	MultiModal    MultiModalPlanChoice

	HasPhysicalPlan bool
	PhysicalPlan    PhysicalPlan

	scratch     SOTACBOScratch
	colStatsBuf [MaxCBODPRelations][32]planner.JoinColumnStats
}

func (s *Statement) ensureSOTAPlan() *SOTAStatementPlan {
	if s.sotaPlan == nil {
		s.sotaPlan = new(SOTAStatementPlan)
	}
	return s.sotaPlan
}

// SOTAPlanSummary returns the latest S1/S2/S4 planning summary attached to s,
// or nil if no SOTA planning pass has run on s.
func (s *Statement) SOTAPlanSummary() *SOTAStatementPlan {
	if s == nil {
		return nil
	}
	return s.sotaPlan
}

func fnv32String(s string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := range len(s) {
		h ^= uint32(s[i])
		h *= prime32
	}
	return h
}

func pathColumnKey(p *sqlast.PathExpr) (string, bool) {
	if p == nil || len(p.Segments) != 1 || p.Segments[0].IsIndex {
		return "", false
	}
	return p.Segments[0].Key, true
}

func (s *Statement) analyzeStatementJoinGraph(resolveColID func(fromIdx int, col string) uint32) (JoinGraphSOTAInfo, bool) {
	if s == nil || s.tree == nil || len(s.tree.From) < 2 {
		return JoinGraphSOTAInfo{}, false
	}
	n := len(s.tree.From)
	if n > 32 {
		return JoinGraphSOTAInfo{}, false
	}
	var edgeBuf [32]CBOJoinEdge
	eLen := 0
	for i := 1; i < n; i++ {
		ref := &s.tree.From[i]
		if ref.Join != sqlast.JoinInner || ref.On == nil || len(ref.On.Keys) == 0 {
			continue
		}
		for _, k := range ref.On.Keys {
			if k.Left == nil || k.Right == nil {
				continue
			}
			lSrc, rSrc := k.Left.Source, k.Right.Source
			if lSrc < 0 || lSrc >= n || rSrc < 0 || rSrc >= n || lSrc == rSrc {
				continue
			}
			var lCol, rCol uint32
			if name, ok := pathColumnKey(k.Left); ok {
				if resolveColID != nil {
					lCol = resolveColID(lSrc, name)
				} else {
					lCol = fnv32String(name)
				}
			}
			if name, ok := pathColumnKey(k.Right); ok {
				if resolveColID != nil {
					rCol = resolveColID(rSrc, name)
				} else {
					rCol = fnv32String(name)
				}
			}
			if eLen < len(edgeBuf) {
				edgeBuf[eLen] = CBOJoinEdge{
					Left:       uint8(lSrc),
					Right:      uint8(rSrc),
					LeftColID:  lCol,
					RightColID: rCol,
					EquiJoin:   true,
				}
				eLen++
			}
		}
	}
	if eLen == 0 {
		return JoinGraphSOTAInfo{RelationCount: uint8(n), ConnectedComponents: uint8(n)}, true
	}
	return AnalyzeJoinGraphSOTA(edgeBuf[:eLen], n), true
}

// OptimizeJoinsFromVCS1SOTA wires S2 (FDGraph GROUP BY reduction + BSI1 exact
// multi-predicate cardinality) and S1 (PredicateTransfer & cyclic FreeJoin WCOJ
// eligibility detection) directly into Statement join planning with zero heap
// allocations on warm re-planning.
func (s *Statement) OptimizeJoinsFromVCS1SOTA(
	resolve func(table string) (SOTAJoinTableInput, bool),
	fd *FDGraph,
) error {
	if s == nil || resolve == nil {
		return nil
	}
	sp := s.ensureSOTAPlan()
	sp.HasJoinGraph = false
	sp.HasExactCard = false
	sp.MaxSkewFactor = 0
	sp.ShortCircuit = false
	sp.EstimateCount = 0
	sp.HasGroupByRewrite = false
	sp.GroupByTableID = 0
	sp.GroupByReducedCount = 0
	sp.GroupByKeyCount = 0
	sp.GroupByDroppedCount = 0
	sp.HasPhysicalPlan = false

	// S2: FDGraph GROUP BY reduction on single-table base queries.
	if fd != nil && s.tree != nil && len(s.tree.GroupBy) > 0 && len(s.tree.From) >= 1 {
		var (
			gbKeys [sotaMaxFDNodes]uint32
			gbLen  int
			gbSrc  = -1
			gbOK   = true
			tblIn  SOTAJoinTableInput
		)
		for _, p := range s.tree.GroupBy {
			if p == nil || p.Source < 0 || p.Source >= len(s.tree.From) || s.tree.From[p.Source].Kind != sqlast.RelationTable {
				gbOK = false
				break
			}
			if gbSrc < 0 {
				gbSrc = p.Source
				var ok bool
				tblIn, ok = resolve(s.tree.From[gbSrc].Name)
				if !ok || tblIn.ColID == nil {
					gbOK = false
					break
				}
			} else if p.Source != gbSrc {
				gbOK = false
				break
			}
			colName, ok := pathColumnKey(p)
			if !ok {
				gbOK = false
				break
			}
			colID, ok := tblIn.ColID(colName)
			if !ok || gbLen >= len(gbKeys) {
				gbOK = false
				break
			}
			gbKeys[gbLen] = colID
			gbLen++
		}
		if gbOK && gbLen > 0 {
			res := RewriteGroupBy(fd, tblIn.TableID, gbKeys[:gbLen], &sp.scratch)
			sp.HasGroupByRewrite = true
			sp.GroupByTableID = tblIn.TableID
			sp.GroupByReducedCount = res.ReducedCount
			sp.GroupByKeyCount = min(len(res.Keys), len(sp.GroupByKeys))
			copy(sp.GroupByKeys[:sp.GroupByKeyCount], res.Keys[:sp.GroupByKeyCount])
			sp.GroupByDroppedCount = min(len(res.Dropped), len(sp.GroupByDropped))
			copy(sp.GroupByDropped[:sp.GroupByDroppedCount], res.Dropped[:sp.GroupByDroppedCount])
		}
	}

	// S1: Analyze join graph for PredicateTransfer and cyclic FreeJoin WCOJ eligibility.
	var relInputs [MaxCBODPRelations]SOTAJoinTableInput
	var relHas [MaxCBODPRelations]bool
	var relCount int
	if s.tree != nil {
		relCount = min(len(s.tree.From), MaxCBODPRelations)
		for i := range relCount {
			if s.tree.From[i].Kind == sqlast.RelationTable {
				relInputs[i], relHas[i] = resolve(s.tree.From[i].Name)
			}
		}
	}
	resolveColID := func(fromIdx int, col string) uint32 {
		if fromIdx >= 0 && fromIdx < relCount && relHas[fromIdx] && relInputs[fromIdx].ColID != nil {
			if id, ok := relInputs[fromIdx].ColID(col); ok {
				return id
			}
		}
		return fnv32String(col)
	}
	if jg, ok := s.analyzeStatementJoinGraph(resolveColID); ok {
		sp.HasJoinGraph = true
		sp.JoinGraph = jg
	}

	// S2: Compute exact BSI1/Roaring multi-predicate cardinalities once per base table.
	var (
		exactCardRows [MaxCBODPRelations]uint64
		hasExactFor   [MaxCBODPRelations]bool
	)
	for i := range relCount {
		in := relInputs[i]
		if !relHas[i] || in.BSI == nil || len(in.Preds) == 0 {
			continue
		}
		est, ok := EstimateExactCardinality(in.BSI, in.Stats, in.Preds, in.PredStrings, &sp.scratch)
		if !ok {
			continue
		}
		sp.HasExactCard = true
		sp.Estimates[i] = est
		if i+1 > sp.EstimateCount {
			sp.EstimateCount = i + 1
		}
		if est.SkewFactor > sp.MaxSkewFactor {
			sp.MaxSkewFactor = est.SkewFactor
		}
		if est.Empty {
			sp.ShortCircuit = true
		}
		exactCardRows[i] = est.ExactRows
		hasExactFor[i] = true
	}

	// Build physical DPsub plan when all FROM entries are physical tables in DP range.
	if s.tree != nil && relCount >= 2 && len(s.tree.From) <= MaxCBODPRelations && sp.HasJoinGraph && sp.JoinGraph.EquiEdgeCount > 0 {
		var relsBuf [MaxCBODPRelations]CBOMultiWayRelation
		var edgesBuf [32]CBOJoinEdge
		var predStrBuf [MaxCBODPRelations][]string
		var bsiBuf [MaxCBODPRelations]BSITableIndex
		bsiLen := 0
		allTables := true
		for i := range relCount {
			if s.tree.From[i].Kind != sqlast.RelationTable || !relHas[i] {
				allTables = false
				break
			}
			in := relInputs[i]
			relsBuf[i] = CBOMultiWayRelation{
				TableID: in.TableID,
				Stats:   in.Stats,
				Preds:   in.Preds,
				Caps:    in.Caps,
			}
			predStrBuf[i] = in.PredStrings
			if in.BSI != nil {
				dup := false
				for bi := range bsiLen {
					if bsiBuf[bi].TableID == in.BSI.TableID {
						dup = true
						break
					}
				}
				if !dup {
					bsiBuf[bsiLen] = *in.BSI
					bsiLen++
				}
			}
		}
		if allTables {
			eLen := 0
			for i := 1; i < relCount; i++ {
				ref := &s.tree.From[i]
				if ref.Join != sqlast.JoinInner || ref.On == nil {
					continue
				}
				for _, k := range ref.On.Keys {
					if k.Left == nil || k.Right == nil || eLen >= len(edgesBuf) {
						continue
					}
					lSrc, rSrc := k.Left.Source, k.Right.Source
					if lSrc < 0 || lSrc >= relCount || rSrc < 0 || rSrc >= relCount || lSrc == rSrc {
						continue
					}
					var lCol, rCol uint32
					if name, ok := pathColumnKey(k.Left); ok {
						lCol = resolveColID(lSrc, name)
					}
					if name, ok := pathColumnKey(k.Right); ok {
						rCol = resolveColID(rSrc, name)
					}
					edgesBuf[eLen] = CBOJoinEdge{
						Left:       uint8(lSrc),
						Right:      uint8(rSrc),
						LeftColID:  lCol,
						RightColID: rCol,
						EquiJoin:   true,
					}
					eLen++
				}
			}
			if eLen > 0 {
				res := OptimizeJoinOrderSOTA(
					CBOJoinOrderInput{
						Relations: relsBuf[:relCount],
						Edges:     edgesBuf[:eLen],
						Params:    DefaultCBOCostParams(),
					},
					bsiBuf[:bsiLen],
					predStrBuf[:relCount],
					JoinTypeInner,
					nil,
					0,
					nil,
					fd,
					&sp.scratch,
				)
				if res.OK {
					sp.HasPhysicalPlan = true
					sp.PhysicalPlan = res.Plan
				}
			}
		}
	}

	// Feed exact BSI1 cardinalities (avoiding double-filtering) into OptimizeJoinsWithFilterStatus.
	colSlot := 0
	return s.OptimizeJoinsWithFilterStatus(func(table string) (planner.JoinTableStats, bool, bool) {
		in, ok := resolve(table)
		if !ok || in.Stats == nil || !in.Stats.Verified || in.Stats.RowCount == 0 {
			return planner.JoinTableStats{}, false, false
		}
		rowCount := in.Stats.RowCount
		preFiltered := in.PreFiltered
		for i := range relCount {
			if relHas[i] && s.tree.From[i].Name == table && hasExactFor[i] {
				rowCount = exactCardRows[i]
				preFiltered = true
				break
			}
		}
		jts := planner.JoinTableStats{
			RowCount: rowCount,
			Analyzed: true,
		}
		if in.ColName != nil && in.Stats.ColCount > 0 {
			var cols []planner.JoinColumnStats
			if colSlot < len(sp.colStatsBuf) && in.Stats.ColCount <= len(sp.colStatsBuf[colSlot]) {
				cols = sp.colStatsBuf[colSlot][:0]
				colSlot++
			} else {
				cols = make([]planner.JoinColumnStats, 0, in.Stats.ColCount)
			}
			for i := range in.Stats.ColCount {
				cv := in.Stats.ColumnAt(i)
				name := in.ColName(cv.ColID)
				if name == "" {
					continue
				}
				cols = append(cols, planner.JoinColumnStats{
					Name:             name,
					NullCount:        cv.NullCount,
					NonNullCount:     cv.NonNullCount,
					DistinctEstimate: cv.NDV,
				})
			}
			jts.Columns = cols
		}
		return jts, preFiltered, true
	})
}

// SelectMultiModalPlan wires S4's 4-modality cost selector (BSI1 pre-filter,
// IVFRaBitQEx post-filter, BP128+RaBitQ-ex hybrid fusion, vgraph CSR-first)
// onto the prepared Statement with 0 B/0 allocs warm.
func (s *Statement) SelectMultiModalPlan(spec MultiModalQuerySpec, params MultiModalCostParams) MultiModalPlanChoice {
	if params == (MultiModalCostParams{}) {
		params = DefaultMultiModalCostParams()
	}
	choice := PlanMultiModal(spec, params)
	if s != nil {
		sp := s.ensureSOTAPlan()
		sp.HasMultiModal = true
		sp.MultiModal = choice
	}
	return choice
}

// AppendSOTAPlanSummaryInto formats the Statement's latest S1/S2/S4 planning
// decisions into dst with 0 B/0 allocs warm.
func (s *Statement) AppendSOTAPlanSummaryInto(dst []byte) []byte {
	if s == nil || s.sotaPlan == nil {
		return dst
	}
	sp := s.sotaPlan
	if sp.HasGroupByRewrite {
		dst = append(dst, "sota_fd_groupby_reduced="...)
		dst = strconv.AppendInt(dst, int64(sp.GroupByReducedCount), 10)
		dst = append(dst, " sota_fd_keys="...)
		dst = strconv.AppendInt(dst, int64(sp.GroupByKeyCount), 10)
		dst = append(dst, '\n')
	}
	if sp.HasExactCard {
		dst = append(dst, "sota_bsi_exact=1 max_skew="...)
		dst = strconv.AppendFloat(dst, sp.MaxSkewFactor, 'f', 2, 64)
		dst = append(dst, " empty="...)
		if sp.ShortCircuit {
			dst = append(dst, '1')
		} else {
			dst = append(dst, '0')
		}
		dst = append(dst, '\n')
	}
	if sp.HasJoinGraph {
		jg := sp.JoinGraph
		dst = append(dst, "sota_join_graph rels="...)
		dst = strconv.AppendUint(dst, uint64(jg.RelationCount), 10)
		dst = append(dst, " equi="...)
		dst = strconv.AppendUint(dst, uint64(jg.EquiEdgeCount), 10)
		dst = append(dst, " vars="...)
		dst = strconv.AppendUint(dst, uint64(jg.DistinctVarClasses), 10)
		dst = append(dst, " cycle="...)
		if jg.HasCycle {
			dst = append(dst, '1')
		} else {
			dst = append(dst, '0')
		}
		dst = append(dst, " pt="...)
		if jg.UsePredicateTransfer {
			dst = append(dst, '1')
		} else {
			dst = append(dst, '0')
		}
		dst = append(dst, " wcoj="...)
		if jg.UseFreeJoinWCOJ {
			dst = append(dst, '1')
		} else {
			dst = append(dst, '0')
		}
		dst = append(dst, '\n')
	}
	if sp.HasMultiModal {
		dst = append(dst, "sota_multimodal="...)
		dst = append(dst, sp.MultiModal.Strategy.String()...)
		dst = append(dst, " cost="...)
		dst = strconv.AppendFloat(dst, sp.MultiModal.ChosenCost, 'f', 2, 64)
		dst = append(dst, '\n')
	}
	return dst
}
