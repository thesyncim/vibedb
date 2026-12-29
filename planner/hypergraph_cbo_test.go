package planner

import (
	"fmt"
	"math"
	"math/bits"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

// bruteForceOptimalBinaryCost exhaustively evaluates every valid parenthesization
// of connected subsets for small graphs (n <= 8) as an exact differential oracle.
func bruteForceOptimalBinaryCost(t *testing.T, g *HyperGraph) float64 {
	t.Helper()
	n := len(g.Relations)
	total := 1 << n
	sc := NewHyperDPhypScratch(total * 2)
	// Reuse normalization logic via OptimizeHypergraph to populate sc.edges & rel stats.
	gg := *g
	gg.DisableAdaptive = true
	if _, err := OptimizeHypergraph(&gg, sc); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	dpCost := make([]float64, total)
	dpRows := make([]float64, total)
	dpUpper := make([]float64, total)
	dpValid := make([]bool, total)
	for i := range n {
		m := 1 << i
		dpCost[m] = sc.relScan[i]
		dpRows[m] = sc.relRows[i]
		dpUpper[m] = sc.relRows[i]
		dpValid[m] = true
	}
	for mask := 1; mask < total; mask++ {
		if bits.OnesCount(uint(mask)) < 2 {
			continue
		}
		best := math.Inf(1)
		bestRows, bestUpper := 0.0, 0.0
		// Enumerate all proper non-empty disjoint partitions (s1, s2).
		for s1 := (mask - 1) & mask; s1 > 0; s1 = (s1 - 1) & mask {
			s2 := mask ^ s1
			if s1 > s2 || !dpValid[s1] || !dpValid[s2] {
				continue
			}
			m1, m2 := uint64(s1), uint64(s2)
			if !sc.hasConnectingEdge(m1, m2) {
				continue
			}
			sel := 1.0
			upper := dpUpper[s1] * dpUpper[s2]
			hasSemiOrAnti := false
			for i := range sc.edges {
				e := &sc.edges[i]
				fwd, rev := sc.edgeConnects(e, m1, m2)
				if !fwd && !rev {
					continue
				}
				sel *= e.sel
				if e.kind == HyperSemi || e.kind == HyperAnti {
					hasSemiOrAnti = true
					if fwd && dpUpper[s1] < upper {
						upper = dpUpper[s1]
					} else if rev && dpUpper[s2] < upper {
						upper = dpUpper[s2]
					}
					continue
				}
				if e.equi {
					if fwd {
						if sc.fdDetermines(m1, e.rightRel, e.rightCol) && dpUpper[s1] < upper {
							upper = dpUpper[s1]
						} else if e.rightMaxD > 0 && dpUpper[s1]*e.rightMaxD < upper {
							upper = dpUpper[s1] * e.rightMaxD
						}
						if sc.fdDetermines(m2, e.leftRel, e.leftCol) && dpUpper[s2] < upper {
							upper = dpUpper[s2]
						} else if e.leftMaxD > 0 && dpUpper[s2]*e.leftMaxD < upper {
							upper = dpUpper[s2] * e.leftMaxD
						}
					} else {
						if sc.fdDetermines(m1, e.leftRel, e.leftCol) && dpUpper[s1] < upper {
							upper = dpUpper[s1]
						} else if e.leftMaxD > 0 && dpUpper[s1]*e.leftMaxD < upper {
							upper = dpUpper[s1] * e.leftMaxD
						}
						if sc.fdDetermines(m2, e.rightRel, e.rightCol) && dpUpper[s2] < upper {
							upper = dpUpper[s2]
						} else if e.rightMaxD > 0 && dpUpper[s2]*e.rightMaxD < upper {
							upper = dpUpper[s2] * e.rightMaxD
						}
					}
				}
			}
			if upper < 1 {
				upper = 1
			}
			var estRows float64
			if hasSemiOrAnti {
				estRows = dpRows[s1] * sel
			} else {
				estRows = dpRows[s1] * dpRows[s2] * sel
			}
			if estRows < 1 {
				estRows = 1
			}
			if estRows > upper {
				estRows = upper
			}
			buildRows, probeRows := dpRows[s2], dpRows[s1]
			if dpRows[s1] < dpRows[s2] && !hasSemiOrAnti {
				buildRows, probeRows = dpRows[s1], dpRows[s2]
			}
			opCost := sc.hashBuildFactor*buildRows + sc.hashProbeFactor*probeRows + 0.1*estRows
			if sc.skewRiskWeight > 0 && upper > estRows {
				opCost += sc.skewRiskWeight * math.Log2(upper/estRows) * estRows
			}
			cand := dpCost[s1] + dpCost[s2] + opCost
			if cand < best {
				best = cand
				bestRows = estRows
				bestUpper = upper
			}
		}
		if !math.IsInf(best, 1) {
			dpValid[mask] = true
			dpCost[mask] = best
			dpRows[mask] = bestRows
			dpUpper[mask] = bestUpper
		}
	}
	full := (1 << n) - 1
	if !dpValid[full] {
		t.Fatalf("brute-force oracle: graph not connected")
	}
	return dpCost[full]
}

func TestHypergraphDPhypExactOptimalityVsBruteForce(t *testing.T) {
	makeRels := func(n int) []HyperRelation {
		rels := make([]HyperRelation, n)
		sizes := []float64{120, 4500, 30, 900, 2100, 75, 1600, 400}
		for i := range n {
			rels[i] = HyperRelation{
				Name:    fmt.Sprintf("r%d", i),
				Rows:    sizes[i%len(sizes)],
				Width:   16,
				PKColID: 1,
			}
		}
		return rels
	}

	// Chains of lengths 2..8.
	for n := 2; n <= 8; n++ {
		edges := make([]HyperEdge, n-1)
		for i := range n - 1 {
			edges[i] = HyperEdge{
				LeftRel: uint8(i), RightRel: uint8(i + 1),
				LeftCol: 2, RightCol: 1, EquiJoin: true,
				Selectivity: 0.02 + 0.01*float64(i%4),
			}
		}
		g := &HyperGraph{Relations: makeRels(n), Edges: edges, DisableAdaptive: true}
		sc := NewHyperDPhypScratch(1024)
		plan, err := OptimizeHypergraph(g, sc)
		if err != nil {
			t.Fatalf("chain n=%d failed: %v", n, err)
		}
		want := bruteForceOptimalBinaryCost(t, g)
		if math.Abs(plan.TotalCost-want) > 1e-6*math.Max(1, want) {
			t.Fatalf("chain n=%d: dphyp cost %.6f != oracle %.6f", n, plan.TotalCost, want)
		}
	}

	// Stars of lengths 3..8.
	for n := 3; n <= 8; n++ {
		edges := make([]HyperEdge, n-1)
		for i := 1; i < n; i++ {
			edges[i-1] = HyperEdge{
				LeftRel: 0, RightRel: uint8(i),
				LeftCol: uint32(10 + i), RightCol: 1, EquiJoin: true,
				Selectivity: 0.005 * float64(i),
			}
		}
		g := &HyperGraph{Relations: makeRels(n), Edges: edges, DisableAdaptive: true}
		sc := NewHyperDPhypScratch(1024)
		plan, err := OptimizeHypergraph(g, sc)
		if err != nil {
			t.Fatalf("star n=%d failed: %v", n, err)
		}
		want := bruteForceOptimalBinaryCost(t, g)
		if math.Abs(plan.TotalCost-want) > 1e-6*math.Max(1, want) {
			t.Fatalf("star n=%d: dphyp cost %.6f != oracle %.6f", n, plan.TotalCost, want)
		}
	}

	// Cycles of lengths 3..7.
	for n := 3; n <= 7; n++ {
		edges := make([]HyperEdge, n)
		for i := range n {
			edges[i] = HyperEdge{
				LeftRel: uint8(i), RightRel: uint8((i + 1) % n),
				LeftCol: 2, RightCol: 2, EquiJoin: true,
				Selectivity: 0.01 + 0.005*float64(i),
			}
		}
		g := &HyperGraph{Relations: makeRels(n), Edges: edges, DisableAdaptive: true}
		sc := NewHyperDPhypScratch(1024)
		plan, err := OptimizeHypergraph(g, sc)
		if err != nil {
			t.Fatalf("cycle n=%d failed: %v", n, err)
		}
		want := bruteForceOptimalBinaryCost(t, g)
		if math.Abs(plan.TotalCost-want) > 1e-6*math.Max(1, want) {
			t.Fatalf("cycle n=%d: dphyp cost %.6f != oracle %.6f", n, plan.TotalCost, want)
		}
	}

	// Multi-relation hyperedge: ({r0, r1} ⋈ r2) ⋈ r3.
	hg := &HyperGraph{
		Relations: makeRels(4),
		Edges: []HyperEdge{
			{LeftRel: 0, RightRel: 1, LeftCol: 2, RightCol: 2, EquiJoin: true, Selectivity: 0.05},
			{LeftMask: 0b0011, RightMask: 0b0100, LeftRel: 0, RightRel: 2, LeftCol: 3, RightCol: 1, EquiJoin: true, Selectivity: 0.01},
			{LeftRel: 2, RightRel: 3, LeftCol: 4, RightCol: 1, EquiJoin: true, Selectivity: 0.02},
		},
		DisableAdaptive: true,
	}
	sc := NewHyperDPhypScratch(1024)
	plan, err := OptimizeHypergraph(hg, sc)
	if err != nil {
		t.Fatalf("hyperedge graph failed: %v", err)
	}
	want := bruteForceOptimalBinaryCost(t, hg)
	if math.Abs(plan.TotalCost-want) > 1e-6*math.Max(1, want) {
		t.Fatalf("hyperedge: dphyp cost %.6f != oracle %.6f", plan.TotalCost, want)
	}
}

func TestHypergraphTopologyAndAdaptiveStrategies(t *testing.T) {
	sc := NewHyperDPhypScratch(2048)

	// 1. Triangle -> WCOJ (Leapfrog) when intermediate blowup exceeds output bound.
	tri := &HyperGraph{
		Relations: []HyperRelation{
			{Name: "e1", Rows: 10_000, Width: 16},
			{Name: "e2", Rows: 10_000, Width: 16},
			{Name: "e3", Rows: 10_000, Width: 16},
		},
		Edges: []HyperEdge{
			{LeftRel: 0, RightRel: 1, LeftCol: 1, RightCol: 1, EquiJoin: true, Selectivity: 0.01},
			{LeftRel: 1, RightRel: 2, LeftCol: 2, RightCol: 1, EquiJoin: true, Selectivity: 0.01},
			{LeftRel: 2, RightRel: 0, LeftCol: 2, RightCol: 2, EquiJoin: true, Selectivity: 0.01},
		},
	}
	tp, err := OptimizeHypergraph(tri, sc)
	if err != nil {
		t.Fatal(err)
	}
	if tp.Topology != HyperTopoTriangle {
		t.Fatalf("triangle topology = %s, want triangle", tp.Topology)
	}
	if tp.Nodes[tp.Root].Strategy != HyperStrategyWCOJ {
		t.Fatalf("triangle strategy = %s, want wcoj_leapfrog", tp.Nodes[tp.Root].Strategy)
	}

	// 2. 4-clique -> HyperTopoClique + WCOJ.
	var cliqueEdges []HyperEdge
	for i := range 4 {
		for j := i + 1; j < 4; j++ {
			cliqueEdges = append(cliqueEdges, HyperEdge{
				LeftRel: uint8(i), RightRel: uint8(j), LeftCol: 1, RightCol: 1, EquiJoin: true, Selectivity: 0.05,
			})
		}
	}
	clique := &HyperGraph{
		Relations: []HyperRelation{
			{Name: "a", Rows: 1000}, {Name: "b", Rows: 1000}, {Name: "c", Rows: 1000}, {Name: "d", Rows: 1000},
		},
		Edges: cliqueEdges,
	}
	cp, err := OptimizeHypergraph(clique, sc)
	if err != nil {
		t.Fatal(err)
	}
	if cp.Topology != HyperTopoClique || cp.Nodes[cp.Root].Strategy != HyperStrategyWCOJ {
		t.Fatalf("clique got (%s, %s), want (clique, wcoj_leapfrog)", cp.Topology, cp.Nodes[cp.Root].Strategy)
	}

	// 3. Bowtie (5 nodes, 6 edges) -> HyperTopoBowtie + WCOJ.
	bowtie := &HyperGraph{
		Relations: []HyperRelation{
			{Name: "c", Rows: 1000}, {Name: "a1", Rows: 1000}, {Name: "a2", Rows: 1000}, {Name: "b1", Rows: 1000}, {Name: "b2", Rows: 1000},
		},
		Edges: []HyperEdge{
			{LeftRel: 0, RightRel: 1, EquiJoin: true, Selectivity: 0.05},
			{LeftRel: 1, RightRel: 2, EquiJoin: true, Selectivity: 0.05},
			{LeftRel: 2, RightRel: 0, EquiJoin: true, Selectivity: 0.05},
			{LeftRel: 0, RightRel: 3, EquiJoin: true, Selectivity: 0.05},
			{LeftRel: 3, RightRel: 4, EquiJoin: true, Selectivity: 0.05},
			{LeftRel: 4, RightRel: 0, EquiJoin: true, Selectivity: 0.05},
		},
	}
	bp, err := OptimizeHypergraph(bowtie, sc)
	if err != nil {
		t.Fatal(err)
	}
	if bp.Topology != HyperTopoBowtie {
		t.Fatalf("bowtie topology = %s, want bowtie", bp.Topology)
	}

	// 4. Snowflake -> HyperTopoSnowflake + Yannakakis when intermediate blowup is large.
	sf := &HyperGraph{
		Relations: []HyperRelation{
			{Name: "fact", Rows: 100_000},
			{Name: "d1", Rows: 100_000},
			{Name: "d2", Rows: 100_000},
			{Name: "d3", Rows: 100_000},
			{Name: "s1", Rows: 100_000},
			{Name: "s2", Rows: 100_000},
		},
		Edges: []HyperEdge{
			{LeftRel: 0, RightRel: 1, EquiJoin: true, Selectivity: 0.01},
			{LeftRel: 0, RightRel: 2, EquiJoin: true, Selectivity: 0.01},
			{LeftRel: 0, RightRel: 3, EquiJoin: true, Selectivity: 0.01},
			{LeftRel: 1, RightRel: 4, EquiJoin: true, Selectivity: 0.01},
			{LeftRel: 2, RightRel: 5, EquiJoin: true, Selectivity: 0.01},
		},
	}
	sfp, err := OptimizeHypergraph(sf, sc)
	if err != nil {
		t.Fatal(err)
	}
	if sfp.Topology != HyperTopoSnowflake {
		t.Fatalf("snowflake topology = %s, want snowflake", sfp.Topology)
	}
	if sfp.Nodes[sfp.Root].Strategy != HyperStrategyYannakakis {
		t.Fatalf("snowflake strategy = %s, want yannakakis_semijoin", sfp.Nodes[sfp.Root].Strategy)
	}
}

func TestHypergraphFDSafeBoundGuardAndErrors(t *testing.T) {
	sc := NewHyperDPhypScratch(1024)

	// FD / PK collapses SafeBound upper bound from 1e6*1e4 = 1e10 down to 1e6.
	g := &HyperGraph{
		Relations: []HyperRelation{
			{Name: "orders", Rows: 1_000_000, PKColID: 1},
			{Name: "accounts", Rows: 10_000, PKColID: 1},
		},
		Edges: []HyperEdge{
			{
				LeftRel: 0, RightRel: 1, LeftCol: 2, RightCol: 1,
				EquiJoin: true, Selectivity: 1.0, // pessimistic raw sel
			},
		},
		FDs: []HyperFD{{SrcRel: 0, SrcCol: 2, DstRel: 1, DstCol: 1}},
	}
	p, err := OptimizeHypergraph(g, sc)
	if err != nil {
		t.Fatal(err)
	}
	if p.SafeUpperBound != 1_000_000 {
		t.Fatalf("FD SafeUpperBound = %.0f, want 1000000", p.SafeUpperBound)
	}
	if p.EstRows > p.SafeUpperBound {
		t.Fatalf("EstRows %.0f exceeded SafeUpperBound %.0f", p.EstRows, p.SafeUpperBound)
	}

	// Skewed non-PK join bounded by SafeBound RightMaxDegree = 5.
	skew := &HyperGraph{
		Relations: []HyperRelation{
			{Name: "left", Rows: 1000},
			{Name: "right", Rows: 100_000},
		},
		Edges: []HyperEdge{
			{
				LeftRel: 0, RightRel: 1, LeftCol: 2, RightCol: 2,
				EquiJoin: true, Selectivity: 0.5, RightMaxDegree: 5,
			},
		},
	}
	sp, err := OptimizeHypergraph(skew, sc)
	if err != nil {
		t.Fatal(err)
	}
	if sp.SafeUpperBound != 5000 {
		t.Fatalf("RightMaxDegree SafeUpperBound = %.0f, want 5000", sp.SafeUpperBound)
	}
	if sp.EstRows > sp.SafeUpperBound {
		t.Fatalf("skew EstRows %.0f exceeded SafeUpperBound %.0f", sp.EstRows, sp.SafeUpperBound)
	}

	// Disconnected graph fails closed when cross products are disallowed.
	disc := &HyperGraph{
		Relations: []HyperRelation{{Name: "a", Rows: 10}, {Name: "b", Rows: 20}},
	}
	if _, err := OptimizeHypergraph(disc, sc); err == nil {
		t.Fatal("expected error for disconnected graph")
	}
	disc.AllowCrossProduct = true
	if dp, err := OptimizeHypergraph(disc, sc); err != nil || dp.EstRows != 200 {
		t.Fatalf("AllowCrossProduct got (%+v, %v), want EstRows=200", dp, err)
	}
}

func makeSnowflake12() *HyperGraph {
	// 12-relation snowflake: fact(0) -> d1..d5(1..5), d1->(6,7), d2->(8,9), d3->(10), d4->(11).
	rels := make([]HyperRelation, 12)
	for i := range 12 {
		rows := float64(5000 + i*1000)
		if i == 0 {
			rows = 500_000
		}
		rels[i] = HyperRelation{Name: fmt.Sprintf("t%d", i), Rows: rows, Width: 24, PKColID: 1}
	}
	edges := []HyperEdge{
		{LeftRel: 0, RightRel: 1, LeftCol: 2, RightCol: 1, EquiJoin: true, LeftNDV: 1000, RightNDV: 6000},
		{LeftRel: 0, RightRel: 2, LeftCol: 3, RightCol: 1, EquiJoin: true, LeftNDV: 2000, RightNDV: 7000},
		{LeftRel: 0, RightRel: 3, LeftCol: 4, RightCol: 1, EquiJoin: true, LeftNDV: 3000, RightNDV: 8000},
		{LeftRel: 0, RightRel: 4, LeftCol: 5, RightCol: 1, EquiJoin: true, LeftNDV: 4000, RightNDV: 9000},
		{LeftRel: 0, RightRel: 5, LeftCol: 6, RightCol: 1, EquiJoin: true, LeftNDV: 5000, RightNDV: 10000},
		{LeftRel: 1, RightRel: 6, LeftCol: 2, RightCol: 1, EquiJoin: true, LeftNDV: 500, RightNDV: 11000},
		{LeftRel: 1, RightRel: 7, LeftCol: 3, RightCol: 1, EquiJoin: true, LeftNDV: 400, RightNDV: 12000},
		{LeftRel: 2, RightRel: 8, LeftCol: 2, RightCol: 1, EquiJoin: true, LeftNDV: 300, RightNDV: 13000},
		{LeftRel: 2, RightRel: 9, LeftCol: 3, RightCol: 1, EquiJoin: true, LeftNDV: 200, RightNDV: 14000},
		{LeftRel: 3, RightRel: 10, LeftCol: 2, RightCol: 1, EquiJoin: true, LeftNDV: 150, RightNDV: 15000},
		{LeftRel: 4, RightRel: 11, LeftCol: 2, RightCol: 1, EquiJoin: true, LeftNDV: 100, RightNDV: 16000},
	}
	return &HyperGraph{Relations: rels, Edges: edges}
}

func TestHypergraphSnowflake12ZeroAllocWarm(t *testing.T) {
	g := makeSnowflake12()
	sc := NewHyperDPhypScratch(8192)
	p, err := OptimizeHypergraph(g, sc)
	if err != nil {
		t.Fatal(err)
	}
	if p.Topology != HyperTopoSnowflake || p.Truncated {
		t.Fatalf("unexpected snowflake12 plan: topo=%s truncated=%v", p.Topology, p.Truncated)
	}
	allocs := alloctest.PerRun(50, func() {
		if _, err := OptimizeHypergraph(g, sc); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("OptimizeHypergraph snowflake12 warm allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkHypergraphSnowflake12(b *testing.B) {
	g := makeSnowflake12()
	sc := NewHyperDPhypScratch(8192)
	if _, err := OptimizeHypergraph(g, sc); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := OptimizeHypergraph(g, sc); err != nil {
			b.Fatal(err)
		}
	}
}
