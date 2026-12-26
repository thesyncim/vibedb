package query

import (
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// MaxCorrelationCols bounds the fixed-size, pointer-free MST correlation graph
// so joint selectivity estimation runs in O(P) time with 0 B/op, 0 allocs/op.
const MaxCorrelationCols = 64

// CorrelationEdge models one directed MST functional/correlation dependency
// edge (ParentCol -> ChildCol) learned during VCC2 compression.
type CorrelationEdge struct {
	ParentCol    int
	ChildCol     int
	Strength     float64 // normalized dependency strength in [0, 1]
	ParentCard   float64 // optional parent distinct-value cardinality (0 if unknown)
	ChildCard    float64 // optional child distinct-value cardinality (0 if unknown)
	ResidualRate float64 // fraction of rows violating parent -> child mapping in [0, 1]
}

// CorrelationPred carries one single-column predicate's marginal selectivity
// for joint selectivity estimation.
type CorrelationPred struct {
	Col         int
	Selectivity float64
}

// CorrelationGraph stores an acyclic forest of MST correlation edges using
// flat, pointer-free arrays (zero Go maps, zero GC pointer scanning).
// Not safe for concurrent mutation.
type CorrelationGraph struct {
	colCount int
	parentOf [MaxCorrelationCols]int
	edgeSlot [MaxCorrelationCols]int
	edges    [MaxCorrelationCols]CorrelationEdge
	edgeLen  int
}

// NewCorrelationGraph allocates a CorrelationGraph populated with edges.
func NewCorrelationGraph(colCount int, edges []CorrelationEdge) *CorrelationGraph {
	g := &CorrelationGraph{}
	g.ResetFromEdges(colCount, edges)
	return g
}

// ResetFromEdges clears g and loads colCount and edges with zero allocations.
// Invalid, self-referencing, or cycle-forming edges are ignored fail-closed.
func (g *CorrelationGraph) ResetFromEdges(colCount int, edges []CorrelationEdge) {
	if colCount < 0 {
		colCount = 0
	}
	if colCount > MaxCorrelationCols {
		colCount = MaxCorrelationCols
	}
	g.colCount = colCount
	g.edgeLen = 0
	for i := range MaxCorrelationCols {
		g.parentOf[i] = -1
		g.edgeSlot[i] = -1
	}
	for _, e := range edges {
		if e.ParentCol < 0 || e.ParentCol >= colCount ||
			e.ChildCol < 0 || e.ChildCol >= colCount ||
			e.ParentCol == e.ChildCol ||
			g.edgeLen >= MaxCorrelationCols {
			continue
		}
		if g.edgeSlot[e.ChildCol] >= 0 {
			// Each node in an MST forest has at most one parent edge.
			continue
		}
		if g.isAncestor(e.ChildCol, e.ParentCol) {
			// Preserve acyclicity.
			continue
		}
		e.Strength = clampUnit(e.Strength)
		e.ResidualRate = clampUnit(e.ResidualRate)
		if e.ParentCard < 0 || math.IsNaN(e.ParentCard) || math.IsInf(e.ParentCard, 0) {
			e.ParentCard = 0
		}
		if e.ChildCard < 0 || math.IsNaN(e.ChildCard) || math.IsInf(e.ChildCard, 0) {
			e.ChildCard = 0
		}
		slot := g.edgeLen
		g.edges[slot] = e
		g.edgeLen++
		g.parentOf[e.ChildCol] = e.ParentCol
		g.edgeSlot[e.ChildCol] = slot
	}
}

func (g *CorrelationGraph) isAncestor(maybeAnc, node int) bool {
	cur := node
	for steps := 0; cur >= 0 && steps < g.colCount; steps++ {
		if cur == maybeAnc {
			return true
		}
		cur = g.parentOf[cur]
	}
	return false
}

// EdgeCount returns the number of admitted MST edges.
func (g *CorrelationGraph) EdgeCount() int {
	if g == nil {
		return 0
	}
	return g.edgeLen
}

// EdgeForChild returns the MST edge whose child is col, if any.
func (g *CorrelationGraph) EdgeForChild(col int) (CorrelationEdge, bool) {
	if g == nil || col < 0 || col >= g.colCount {
		return CorrelationEdge{}, false
	}
	slot := g.edgeSlot[col]
	if slot < 0 {
		return CorrelationEdge{}, false
	}
	return g.edges[slot], true
}

// ExtractCorrelationGraphFromMST ingests VCC2 compression MST metadata directly
// into dst (allocating dst only when nil) with zero extra ANALYZE scans.
// Optional colCards supplies per-column distinct cardinalities indexed by column ID.
func ExtractCorrelationGraphFromMST(
	plan *storeio.VCC2Plan,
	colCards []float64,
	dst *CorrelationGraph,
) *CorrelationGraph {
	if dst == nil {
		dst = &CorrelationGraph{}
	}
	if plan == nil || plan.ColCount <= 0 {
		dst.ResetFromEdges(0, nil)
		return dst
	}
	var buf [MaxCorrelationCols]CorrelationEdge
	n := 0
	for _, e := range plan.Edges {
		if e.Parent < 0 || e.Parent >= plan.ColCount || e.Col < 0 || e.Col >= plan.ColCount || n >= MaxCorrelationCols {
			continue
		}
		if e.IndepBytes <= 0 || e.SavedBytes <= 0 {
			continue
		}
		// Compression savings ratio directly reflects how strongly Parent predicts Child.
		strength := clampUnit(float64(e.SavedBytes) / float64(e.IndepBytes))
		residual := clampUnit(float64(e.ActualBytes) / float64(e.IndepBytes))
		// ResidualRate in a strong FD edge is bounded above by the exception share.
		var pCard, cCard float64
		if e.Parent < len(colCards) {
			pCard = colCards[e.Parent]
		}
		if e.Col < len(colCards) {
			cCard = colCards[e.Col]
		}
		buf[n] = CorrelationEdge{
			ParentCol:    e.Parent,
			ChildCol:     e.Col,
			Strength:     strength,
			ParentCard:   pCard,
			ChildCard:    cCard,
			ResidualRate: residual,
		}
		n++
	}
	dst.ResetFromEdges(plan.ColCount, buf[:n])
	return dst
}

// NaiveIndependenceSelectivity multiplies marginal predicate selectivities
// assuming full column independence.
func NaiveIndependenceSelectivity(preds []CorrelationPred) float64 {
	if len(preds) == 0 {
		return 1.0
	}
	joint := 1.0
	for _, p := range preds {
		s := clampUnit(p.Selectivity)
		if s == 0 {
			return 0
		}
		joint *= s
	}
	return joint
}

// EstimateJointSelectivity computes a correlation-aware joint selectivity over
// preds using the MST functional-dependency forest in graph.
//
// When a predicate on ChildCol co-occurs with a predicate on an MST ancestor
// ParentCol, the child's marginal contribution interpolates smoothly by Strength:
//
//	childFactor = (1 - effStrength)*selChild + effStrength*(1 - effResidual)
//
// so a perfect FD (Strength=1, ResidualRate=0) collapses sel(A ∧ B) to sel(A)
// rather than sel(A)*sel(B), while Strength=0 recovers exact independence.
// The result is always bounded by min(sel_i) to preserve probability monotonicity.
func EstimateJointSelectivity(graph *CorrelationGraph, preds []CorrelationPred) float64 {
	if len(preds) == 0 {
		return 1.0
	}
	if graph == nil || graph.edgeLen == 0 {
		return NaiveIndependenceSelectivity(preds)
	}

	var present uint64
	var colSel [MaxCorrelationCols]float64
	minSel := 1.0
	overflowFactor := 1.0

	for _, p := range preds {
		s := clampUnit(p.Selectivity)
		if s == 0 {
			return 0
		}
		if s < minSel {
			minSel = s
		}
		if p.Col < 0 || p.Col >= graph.colCount {
			overflowFactor *= s
			continue
		}
		bit := uint64(1) << uint(p.Col)
		if present&bit != 0 {
			// Repeated predicate on the same column: retain tighter marginal bound.
			if s < colSel[p.Col] {
				colSel[p.Col] = s
			}
			continue
		}
		present |= bit
		colSel[p.Col] = s
	}

	joint := overflowFactor
	for mask := present; mask != 0; mask &= mask - 1 {
		col := bits.TrailingZeros64(mask)
		sChild := colSel[col]

		// Walk up the MST forest looking for the nearest predicated ancestor.
		effStrength := 1.0
		effKeep := 1.0
		foundAnc := false
		cur := col
		for steps := 0; steps < graph.colCount; steps++ {
			slot := graph.edgeSlot[cur]
			if slot < 0 {
				break
			}
			e := graph.edges[slot]
			effStrength *= e.Strength
			effKeep *= 1.0 - e.ResidualRate
			if present&(uint64(1)<<uint(e.ParentCol)) != 0 {
				foundAnc = true
				break
			}
			cur = e.ParentCol
		}
		if !foundAnc {
			joint *= sChild
			continue
		}
		// Interpolate between independent (sChild) and FD-implied (1 - effResidual).
		factor := (1.0-effStrength)*sChild + effStrength*effKeep
		if factor < sChild {
			factor = sChild
		}
		if factor > 1.0 {
			factor = 1.0
		}
		joint *= factor
	}

	if joint > minSel {
		joint = minSel
	}
	return clampUnit(joint)
}

func clampUnit(v float64) float64 {
	if math.IsNaN(v) || v <= 0 {
		return 0
	}
	if v >= 1 {
		return 1
	}
	return v
}
