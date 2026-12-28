package query

import (
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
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
	TableID uint32
	Stats   *storeio.VCS1StatsView
	Preds   []CBOPredicate
	Caps    CBOStorageCaps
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
// concurrent use; use AcquireCBODPScratch / CBODPScratch.Release for pooled access.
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
	relCost [MaxCBODPRelations]float64
	relRows [MaxCBODPRelations]float64
	relW    [MaxCBODPRelations]float64
	relPath [MaxCBODPRelations]PhysicalAccessPath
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

// The scratch consists entirely of fixed-size scalar arrays.
var cboDPScratchPool = memlife.NewPool(NewCBODPScratch, nil)

// AcquireCBODPScratch fetches a reusable CBODPScratch from the pool.
func AcquireCBODPScratch() *CBODPScratch {
	return cboDPScratchPool.Get()
}

// Release returns sc to the pool.
func (sc *CBODPScratch) Release() {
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

// RecordJoinFeedback records observed join output cardinality for a DPsub
// partition (mask = sub | comp) using the exact key lookup performed inside
// optimizeJoinOrderDPSub.
func (tbl *LEOFeedbackTable) RecordJoinFeedback(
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
		return BuildSingleTablePlan(r.TableID, r.Stats, r.Preds, r.Caps, params)
	}
	if n > MaxCBODPRelations {
		return optimizeJoinOrderGreedy(in, params)
	}
	if sc == nil {
		sc = AcquireCBODPScratch()
		defer sc.Release()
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
		ac := ChooseAccessPath(r.Stats, r.Preds, r.Caps, params)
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

					jc := cboChooseJoinStrategyF64(
						math.Max(1, lRows),
						math.Max(1, rRows),
						math.Max(1, lW),
						math.Max(1, rW),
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
	root, ok := plan.emitDP(sc, fullMask)
	if !ok {
		return plan, false
	}
	plan.Root = root
	plan.TotalCost = sc.cost[fullMask]
	return plan, true
}

func (plan *PhysicalPlan) emitDP(sc *CBODPScratch, mask uint16) (int16, bool) {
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
	lIdx, ok := plan.emitDP(sc, sc.leftSub[mask])
	if !ok {
		return -1, false
	}
	rIdx, ok := plan.emitDP(sc, sc.rightSub[mask])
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
		ac := ChooseAccessPath(r.Stats, r.Preds, r.Caps, params)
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
				jc := cboChooseJoinStrategyF64(
					math.Max(1, comps[i].rows),
					math.Max(1, comps[j].rows),
					math.Max(1, comps[i].width),
					math.Max(1, comps[j].width),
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
