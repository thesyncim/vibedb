package planner

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"
)

// --- 1. Pre-replicated broadcast join +Inf/NaN cost poisoning & betterJoinTree NaN guard ---

func TestDPhypPreReplicatedBroadcastNoInfOrNaN(t *testing.T) {
	t.Run("broadcast-right-replicated", func(t *testing.T) {
		hg := JoinHypergraph{
			Relations: []JoinRelationSpec{
				{
					Name: "fact", HasStats: true,
					Stats:        JoinTableStats{RowCount: 100_000, Columns: []JoinColumnStats{{Name: "k", NonNullCount: 100_000, DistinctEstimate: 100}}},
					RowBytes:     128,
					Distribution: Distribution{Kind: DistributionHash, Partitions: 4},
					DistKeyCols:  []string{"other_k"},
				},
				{
					Name: "dim_repl", HasStats: true,
					Stats:        JoinTableStats{RowCount: 100, Columns: []JoinColumnStats{{Name: "k", NonNullCount: 100, DistinctEstimate: 100}}},
					RowBytes:     64,
					Distribution: Distribution{Kind: DistributionReplicated, Partitions: 4},
				},
			},
			Edges: []JoinHyperedge{{
				Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner,
				Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "k", RightCol: "k"}},
			}},
		}
		plan := PlanJoinTree(hg)
		if plan.Root == nil {
			t.Fatal("nil plan")
		}
		if plan.Root.Strategy != JoinStrategyBroadcastRight {
			t.Fatalf("strategy = %s, want %s (cost=%+v score=%v)", plan.Root.Strategy, JoinStrategyBroadcastRight, plan.Root.Cost, plan.Root.TotalScore)
		}
		if plan.Root.Cost.Network != 0 {
			t.Fatalf("pre-replicated broadcast network cost = %v, want 0", plan.Root.Cost.Network)
		}
		if math.IsNaN(plan.Root.Cost.Memory) || math.IsInf(plan.Root.Cost.Memory, 0) ||
			math.IsNaN(plan.Root.TotalScore) || math.IsInf(plan.Root.TotalScore, 0) {
			t.Fatalf("non-finite cost/score: cost=%+v score=%v", plan.Root.Cost, plan.Root.TotalScore)
		}
	})

	t.Run("broadcast-left-replicated", func(t *testing.T) {
		hg := JoinHypergraph{
			Relations: []JoinRelationSpec{
				{
					Name: "dim_repl", HasStats: true,
					Stats:        JoinTableStats{RowCount: 100, Columns: []JoinColumnStats{{Name: "k", NonNullCount: 100, DistinctEstimate: 100}}},
					RowBytes:     64,
					Distribution: Distribution{Kind: DistributionReplicated, Partitions: 4},
				},
				{
					Name: "fact", HasStats: true,
					Stats:        JoinTableStats{RowCount: 100_000, Columns: []JoinColumnStats{{Name: "k", NonNullCount: 100_000, DistinctEstimate: 100}}},
					RowBytes:     128,
					Distribution: Distribution{Kind: DistributionHash, Partitions: 4},
					DistKeyCols:  []string{"other_k"},
				},
			},
			Edges: []JoinHyperedge{{
				Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner,
				Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "k", RightCol: "k"}},
			}},
		}
		plan := PlanJoinTree(hg)
		if plan.Root.Strategy != JoinStrategyBroadcastLeft {
			t.Fatalf("strategy = %s, want %s (cost=%+v score=%v)", plan.Root.Strategy, JoinStrategyBroadcastLeft, plan.Root.Cost, plan.Root.TotalScore)
		}
		if plan.Root.Cost.Network != 0 {
			t.Fatalf("pre-replicated broadcast-left network cost = %v, want 0", plan.Root.Cost.Network)
		}
		if math.IsNaN(plan.Root.Cost.Memory) || math.IsInf(plan.Root.Cost.Memory, 0) ||
			math.IsNaN(plan.Root.TotalScore) || math.IsInf(plan.Root.TotalScore, 0) {
			t.Fatalf("non-finite cost/score: cost=%+v score=%v", plan.Root.Cost, plan.Root.TotalScore)
		}
	})

	t.Run("empty-replicated-no-nan-poisoning", func(t *testing.T) {
		// Empty replicated table has hashMem == 0; previously 0/0 produced NaN
		// and won betterJoinTree, poisoning all ancestor costs!
		hg := JoinHypergraph{
			Relations: []JoinRelationSpec{
				{
					Name: "fact", HasStats: true, Stats: JoinTableStats{RowCount: 10_000}, RowBytes: 128,
					Distribution: Distribution{Kind: DistributionHash, Partitions: 4}, DistKeyCols: []string{"id"},
				},
				{
					Name: "empty_repl", HasStats: true, Stats: JoinTableStats{RowCount: 0}, RowBytes: 64,
					Distribution: Distribution{Kind: DistributionReplicated, Partitions: 4},
				},
				{
					Name: "dim", HasStats: true, Stats: JoinTableStats{RowCount: 500}, RowBytes: 64,
					Distribution: Distribution{Kind: DistributionHash, Partitions: 4}, DistKeyCols: []string{"k2"},
				},
			},
			Edges: []JoinHyperedge{
				{Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "k1", RightCol: "k1"}}},
				{Left: SingletonRel(0), Right: SingletonRel(2), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 0, Right: 2, LeftCol: "k2", RightCol: "k2"}}},
			},
		}
		plan := PlanJoinTree(hg)
		if plan.Root == nil {
			t.Fatal("nil plan")
		}
		var checkFinite func(n *JoinTreeNode)
		checkFinite = func(n *JoinTreeNode) {
			if n == nil {
				return
			}
			if math.IsNaN(n.TotalScore) || math.IsInf(n.TotalScore, 0) ||
				math.IsNaN(n.Cost.Memory) || math.IsInf(n.Cost.Memory, 0) {
				t.Fatalf("non-finite node in join tree: %s (cost=%+v score=%v)", n, n.Cost, n.TotalScore)
			}
			checkFinite(n.Left)
			checkFinite(n.Right)
		}
		checkFinite(plan.Root)
	})

	t.Run("betterJoinTree-guards-nan-and-inf", func(t *testing.T) {
		valid := &JoinTreeNode{TotalScore: 1000, Cost: Cost{Network: 500}, Strategy: JoinStrategyShuffle}
		nanNode := &JoinTreeNode{TotalScore: math.NaN(), Cost: Cost{Network: 0}, Strategy: JoinStrategyBroadcastRight}
		infNode := &JoinTreeNode{TotalScore: math.Inf(1), Cost: Cost{Network: 0}, Strategy: JoinStrategyBroadcastRight}

		if betterJoinTree(nanNode, valid) {
			t.Fatal("NaN candidate must NEVER beat finite plan")
		}
		if !betterJoinTree(valid, nanNode) {
			t.Fatal("finite candidate must beat NaN plan")
		}
		if betterJoinTree(nanNode, nil) {
			t.Fatal("NaN candidate must not beat nil")
		}
		if betterJoinTree(infNode, valid) {
			t.Fatal("+Inf candidate must NEVER beat finite plan")
		}
		if !betterJoinTree(valid, infNode) {
			t.Fatal("finite candidate must beat +Inf plan")
		}
	})
}

// --- 2. Exact Selectivity & Math Fixes ---

func TestCombineSelectivitiesBackoffUsesExactSqrt(t *testing.T) {
	// At 1e-12, old 12-iteration sqrt64 returned ~2.44e-4 (244x error) instead of 1e-6.
	got := CombineSelectivitiesBackoff([]float64{1e-12, 1e-12})
	want := 1e-12 * math.Sqrt(1e-12) // 1e-18
	relErr := math.Abs(got-want) / want
	if relErr > 1e-12 {
		t.Fatalf("CombineSelectivitiesBackoff([1e-12, 1e-12]) = %e, want %e (relErr=%e)", got, want, relErr)
	}

	got3 := CombineSelectivitiesBackoff([]float64{1e-12, 1e-12, 1e-12})
	want3 := 1e-12 * math.Sqrt(1e-12) * math.Sqrt(math.Sqrt(1e-12)) // 1e-21
	if math.Abs(got3-want3)/want3 > 1e-12 {
		t.Fatalf("CombineSelectivitiesBackoff(3x 1e-12) = %e, want %e", got3, want3)
	}
}

func TestIntraBucketHistogramRangeAndNullAndUnboundSelectivity(t *testing.T) {
	cat, err := NewStatisticsCatalog(1, []TableStatistics{{
		Table: "orders", Rows: ExactEstimate(100_000), RowBytes: ExactEstimate(128),
		Columns: []ColumnStatistics{
			{
				Path: "/amount", Distinct: ExactEstimate(1000),
				Histogram: []HistogramBucket{
					{Upper: "100", Frequency: 0.25, Distinct: 250},
					{Upper: "500", Frequency: 0.50, Distinct: 500},
					{Upper: "1000", Frequency: 0.75, Distinct: 750},
					{Upper: "5000", Frequency: 1.00, Distinct: 1000},
				},
			},
			{
				Path: "/status", Distinct: ExactEstimate(5), NullFraction: 0,
				MostCommon: []ValueFrequency{{Value: `"open"`, Frequency: 0.6}},
			},
			{
				Path: "/nullable_code", Distinct: ExactEstimate(10), NullFraction: 0.2,
			},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	ordStat, _ := cat.Table("orders")

	// 1. Intra-bucket range (150..400 inside bucket (100, 500]): MUST be positive (~0.15625), NOT 0.0!
	intra := EstimateTableSelectivity(ordStat, []CatalogFilter{
		{Path: "/amount", Op: JoinFilterGte, LowerJSON: "150"},
		{Path: "/amount", Op: JoinFilterLte, UpperJSON: "400"},
	})
	if intra.Value <= 0 || intra.Value > 0.25 {
		t.Fatalf("intra-bucket [150, 400] selectivity = %+v, want in (0, 0.25]", intra)
	}
	// Linear interpolation within (100, 500] gives 0.25 * (400-150)/(500-100) = 0.15625.
	if math.Abs(intra.Value-0.15625) > 0.02 {
		t.Fatalf("intra-bucket [150, 400] selectivity = %v, want ~0.15625", intra.Value)
	}

	// 2. Intra-bucket range inside bucket 0 (no lower bucket boundary): MUST be positive, NOT 0.0!
	intraFirst := EstimateTableSelectivity(ordStat, []CatalogFilter{
		{Path: "/amount", Op: JoinFilterGte, LowerJSON: "10"},
		{Path: "/amount", Op: JoinFilterLte, UpperJSON: "80"},
	})
	if intraFirst.Value <= 0 || intraFirst.Value > 0.25 {
		t.Fatalf("intra-bucket0 [10, 80] selectivity = %+v, want in (0, 0.25]", intraFirst)
	}

	// 3. Point range [150, 150]: positive equality selectivity, NOT 0.0!
	point := EstimateTableSelectivity(ordStat, []CatalogFilter{
		{Path: "/amount", Op: JoinFilterBetween, LowerJSON: "150", UpperJSON: "150"},
	})
	if point.Value <= 0 || point.Value > 0.01 {
		t.Fatalf("point range [150, 150] selectivity = %+v, want ~0.001", point)
	}

	// 4. Empty/contradictory range must remain exact 0.
	emptyRange := EstimateTableSelectivity(ordStat, []CatalogFilter{
		{Path: "/amount", Op: JoinFilterGt, LowerJSON: "150"},
		{Path: "/amount", Op: JoinFilterLt, UpperJSON: "150"},
	})
	if emptyRange.Value != 0 {
		t.Fatalf("empty range (150, 150) selectivity = %v, want 0", emptyRange.Value)
	}

	// 5. Unbound parameterized equality (no Values / LowerJSON / UpperJSON): 1/distinct, NOT 0.0!
	unbound := EstimateTableSelectivity(ordStat, []CatalogFilter{
		{Path: "/status", Op: JoinFilterEq},
	})
	if math.Abs(unbound.Value-0.2) > 1e-9 {
		t.Fatalf("unbound Eq on /status (NDV=5) = %v, want 0.2", unbound.Value)
	}
	unboundNullable := EstimateTableSelectivity(ordStat, []CatalogFilter{
		{Path: "/nullable_code", Op: JoinFilterEq},
	})
	if math.Abs(unboundNullable.Value-0.08) > 1e-6 {
		t.Fatalf("unbound Eq on /nullable_code (NDV=10, null=0.2) = %v, want 0.08", unboundNullable.Value)
	}
	unboundMissingCol := EstimateTableSelectivity(ordStat, []CatalogFilter{
		{Path: "/unknown", Op: JoinFilterEq},
	})
	if unboundMissingCol.Value <= 0 {
		t.Fatalf("unbound Eq on unknown col = %v, want > 0", unboundMissingCol.Value)
	}

	// 6. SQL `x = NULL` MUST return exact 0.0 in EstimateTableSelectivity.
	eqNull := EstimateTableSelectivity(ordStat, []CatalogFilter{
		{Path: "/status", Op: JoinFilterEq, Values: []string{"null"}},
	})
	if eqNull.Value != 0 {
		t.Fatalf("EstimateTableSelectivity(status = NULL) = %v, want 0", eqNull.Value)
	}
	inNullOnly := EstimateTableSelectivity(ordStat, []CatalogFilter{
		{Path: "/status", Op: JoinFilterIn, Values: []string{"null"}},
	})
	if inNullOnly.Value != 0 {
		t.Fatalf("EstimateTableSelectivity(status IN (NULL)) = %v, want 0", inNullOnly.Value)
	}

	// 7. SQL `x = NULL` MUST return exact 0.0 in estimatePredListSelectivity & DeriveProperties.
	scan := &RelNode{
		Op: OpLogicalScan, Table: "orders", Columns: []ColumnID{1},
		ColNames:   map[ColumnID]string{1: "/status"},
		TableStats: ordStat, HasTableStats: true,
	}
	nullFilter := &RelNode{
		Op: OpLogicalFilter, Children: []*RelNode{scan},
		Predicate: ColEqConst(1, "null"),
	}
	eq := NewEquivClasses()
	var nn ColSet
	if sel := estimatePredListSelectivity(scan, []*Pred{ColEqConst(1, "null")}, eq, &nn); sel != 0 {
		t.Fatalf("estimatePredListSelectivity(c1 = null) = %v, want 0", sel)
	}
	props := nullFilter.DeriveProperties()
	if props.Rows.Value != 0 {
		t.Fatalf("DeriveProperties rows for c1 = NULL = %v, want 0", props.Rows.Value)
	}
}

// --- 3. DPhyp CD-C Reverse Associativity, buildLeafJoinNode, Zero-Alloc Enumeration, GOO n > 62 ---

func TestCDCReverseAssociativityUsesOpANullRejectingLeft(t *testing.T) {
	// Authored tree: R1(10) LEFT JOIN (R2(10000) LEFT JOIN R3(10000) ON p23) ON p12
	// Reverse associativity: R1 ⟕ (R2 ⟕ R3) == (R1 ⟕ R2) ⟕ R3 holds iff opA (p23)
	// rejects NULLs on R2 (opA.NullRejectingLeft), NOT opB.NullRejectingRight!
	rels := []JoinRelationSpec{
		{Name: "R1", HasStats: true, RowBytes: 64, Stats: JoinTableStats{RowCount: 10, Columns: []JoinColumnStats{{Name: "id", NonNullCount: 10, DistinctEstimate: 10}}}},
		{Name: "R2", HasStats: true, RowBytes: 64, Stats: JoinTableStats{RowCount: 10_000, Columns: []JoinColumnStats{{Name: "r1_id", NonNullCount: 10_000, DistinctEstimate: 10_000}, {Name: "k", NonNullCount: 10_000, DistinctEstimate: 10_000}}}},
		{Name: "R3", HasStats: true, RowBytes: 64, Stats: JoinTableStats{RowCount: 10_000, Columns: []JoinColumnStats{{Name: "k", NonNullCount: 10_000, DistinctEstimate: 10_000}}}},
	}

	makeTree := func(opBRejectRight, opARejectLeft bool) *JoinInputTree {
		return &JoinInputTree{
			JoinType:           JoinLeft,
			Left:               &JoinInputTree{IsLeaf: true, RelIdx: 0},
			Predicates:         []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "id", RightCol: "r1_id"}},
			NullRejectingLeft:  true,
			NullRejectingRight: opBRejectRight,
			Right: &JoinInputTree{
				JoinType:           JoinLeft,
				Left:               &JoinInputTree{IsLeaf: true, RelIdx: 1},
				Right:              &JoinInputTree{IsLeaf: true, RelIdx: 2},
				Predicates:         []JoinEdgeInput{{Left: 1, Right: 2, LeftCol: "k", RightCol: "k"}},
				NullRejectingLeft:  opARejectLeft,
				NullRejectingRight: true,
			},
		}
	}

	// Case A: opB.NullRejectingRight=true, opA.NullRejectingLeft=false -> MUST forbid (R1 ⟕ R2) ⟕ R3!
	// Root must keep R1 on left and (R2 ⟕ R3) on right!
	hgForbidden := BuildHypergraphFromTree(rels, makeTree(true, false))
	planForbidden := PlanJoinTree(hgForbidden)
	assertValidJoinTree(t, planForbidden.Root, 3)
	if !planForbidden.Root.Left.IsLeaf || planForbidden.Root.Left.RelIdx != 0 {
		t.Fatalf("illegal reverse associativity occurred when opA.NullRejectingLeft=false:\n%s", planForbidden.Root)
	}

	// Case B: opB.NullRejectingRight=false, opA.NullRejectingLeft=true -> reverse associativity IS valid!
	// Cheaper plan reorders to (R1 ⟕ R2) ⟕ R3 (avoiding 10k x 10k join before joining tiny R1)!
	hgAllowed := BuildHypergraphFromTree(rels, makeTree(false, true))
	planAllowed := PlanJoinTree(hgAllowed)
	assertValidJoinTree(t, planAllowed.Root, 3)
	if !planAllowed.Root.Right.IsLeaf || planAllowed.Root.Right.RelIdx != 2 {
		t.Fatalf("valid reverse associativity blocked when opA.NullRejectingLeft=true:\n%s", planAllowed.Root)
	}
}

func TestBuildLeafJoinNodeRespectsFiltersWithTableStatOnly(t *testing.T) {
	cat, err := NewStatisticsCatalog(1, []TableStatistics{{
		Table: "events", Rows: ExactEstimate(100_000), RowBytes: ExactEstimate(128),
		Columns: []ColumnStatistics{
			{Path: "/tenant", Distinct: ExactEstimate(100)},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	evStat, _ := cat.Table("events")

	// HasTableStat=true, HasStats=false, with selective filter -> must NOT overwrite with unfiltered 100k!
	plan := PlanJoinTree(JoinHypergraph{
		Relations: []JoinRelationSpec{{
			Name:         "events",
			HasTableStat: true,
			HasStats:     false,
			TableStat:    evStat,
			Filters:      []JoinFilterHint{{Column: "/tenant", Op: JoinFilterEq, LowerJSON: `"acme"`}},
		}},
	})
	if plan.Root == nil {
		t.Fatal("nil plan")
	}
	if plan.Root.EstimatedRows > 2000 || plan.Root.EstimatedRows < 500 {
		t.Fatalf("filtered leaf rows with HasTableStat && !HasStats = %.1f, want ~1000 (not unfiltered 100000)", plan.Root.EstimatedRows)
	}

	// Also works with unbound parameterized Eq filter!
	planUnbound := PlanJoinTree(JoinHypergraph{
		Relations: []JoinRelationSpec{{
			Name:         "events",
			HasTableStat: true,
			HasStats:     false,
			TableStat:    evStat,
			Filters:      []JoinFilterHint{{Column: "tenant", Op: JoinFilterEq}},
		}},
	})
	if planUnbound.Root.EstimatedRows > 2000 || planUnbound.Root.EstimatedRows < 500 {
		t.Fatalf("unbound filtered leaf rows = %.1f, want ~1000", planUnbound.Root.EstimatedRows)
	}
}

func TestDPhypHighDegreeStarRespectsMaxCsgCmpPairsWithoutOOM(t *testing.T) {
	// 26-table star graph: fact (0) joined to 25 dims (1..25).
	// Previously enumerateNonEmptySubsets allocated (1<<25)-1 RelMasks (~268MB)
	// before checking MaxCsgCmpPairs. With in-place zero-alloc bit-twiddling,
	// MaxCsgCmpPairs triggers almost instantly and falls back cleanly to GOO!
	const n = 26
	rels := make([]JoinRelationSpec, n)
	rels[0] = JoinRelationSpec{Name: "fact", HasStats: true, Stats: JoinTableStats{RowCount: 100_000}, RowBytes: 128}
	edges := make([]JoinHyperedge, 0, n-1)
	for i := 1; i < n; i++ {
		rels[i] = JoinRelationSpec{Name: fmt.Sprintf("dim%d", i), HasStats: true, Stats: JoinTableStats{RowCount: uint64(i * 10)}, RowBytes: 32}
		edges = append(edges, JoinHyperedge{
			Left: SingletonRel(0), Right: SingletonRel(i), JoinType: JoinInner,
			Predicates: []JoinEdgeInput{{Left: 0, Right: i, LeftCol: fmt.Sprintf("d%d", i), RightCol: "id"}},
		})
	}
	start := time.Now()
	plan := PlanJoinTree(JoinHypergraph{
		Relations:         rels,
		Edges:             edges,
		DPhypMaxRelations: 30,
		MaxCsgCmpPairs:    200,
	})
	elapsed := time.Since(start)
	if plan.Algorithm != "goo" {
		t.Fatalf("algorithm = %q, want goo fallback after MaxCsgCmpPairs", plan.Algorithm)
	}
	assertValidJoinTree(t, plan.Root, n)
	if elapsed > 2*time.Second {
		t.Fatalf("26-table star fallback took %v (expected < 50ms)", elapsed)
	}
}

func TestGOOGuardsMoreThan62And64Relations(t *testing.T) {
	t.Run("70-inner-tables-preserves-high-index-edges", func(t *testing.T) {
		const n = 70
		rels := make([]JoinRelationSpec, n)
		edges := make([]JoinHyperedge, 0, n-1)
		for i := range n {
			rels[i] = JoinRelationSpec{
				Name: fmt.Sprintf("t%d", i), HasStats: true, RowBytes: 64,
				ShardCount: 4, DistKeyCols: []string{"k"},
				Stats: JoinTableStats{RowCount: 1000, Columns: []JoinColumnStats{{Name: "k", NonNullCount: 1000, DistinctEstimate: 1000}}},
			}
			if i > 0 {
				edges = append(edges, JoinHyperedge{
					JoinType:   JoinInner,
					Predicates: []JoinEdgeInput{{Left: i - 1, Right: i, LeftCol: "k", RightCol: "k"}},
				})
			}
		}
		plan := PlanJoinTree(JoinHypergraph{Relations: rels, Edges: edges})
		if plan.Algorithm != "goo" {
			t.Fatalf("algorithm = %q, want goo", plan.Algorithm)
		}
		assertValidJoinTree(t, plan.Root, n)
		// Verify NO edge (including rels 64..69) was dropped into a JoinCross or NestedLoop!
		var verifyNoCross func(node *JoinTreeNode)
		verifyNoCross = func(node *JoinTreeNode) {
			if node == nil || node.IsLeaf {
				return
			}
			if node.JoinType == JoinCross || len(node.Edges) == 0 {
				t.Fatalf("unexpected cross join (edge dropped for rel >= 64):\n%s", node)
			}
			if node.Strategy == JoinStrategyNestedLoop {
				t.Fatalf("unexpected nested-loop fallback for colocated equijoin on rel >= 64:\n%s", node)
			}
			verifyNoCross(node.Left)
			verifyNoCross(node.Right)
		}
		verifyNoCross(plan.Root)
	})

	t.Run("68-tables-preserves-non-inner-edge-order", func(t *testing.T) {
		const n = 68
		rels := make([]JoinRelationSpec, n)
		edges := make([]JoinHyperedge, 0, n-1)
		for i := range n {
			rels[i] = JoinRelationSpec{Name: fmt.Sprintf("t%d", i), HasStats: true, RowBytes: 64, Stats: JoinTableStats{RowCount: uint64(100 + i*10)}}
			if i > 0 {
				jt := JoinInner
				if i == 66 {
					jt = JoinLeft
				}
				edges = append(edges, JoinHyperedge{
					JoinType:   jt,
					Predicates: []JoinEdgeInput{{Left: i - 1, Right: i, LeftCol: "k", RightCol: "k"}},
				})
			}
		}
		plan := PlanJoinTree(JoinHypergraph{Relations: rels, Edges: edges})
		assertValidJoinTree(t, plan.Root, n)
		// Verify JoinLeft exists with rel 66 on the right (nullable) side and rel 65 on the left!
		foundLeft := false
		var walk func(node *JoinTreeNode)
		walk = func(node *JoinTreeNode) {
			if node == nil || node.IsLeaf {
				return
			}
			if node.JoinType == JoinLeft {
				foundLeft = true
				has65Left := containsInt(node.Left.Leaves(), 65)
				has66Right := containsInt(node.Right.Leaves(), 66)
				if !has65Left || !has66Right {
					t.Fatalf("JoinLeft edge mis-oriented: left=%v right=%v", node.Left.Leaves(), node.Right.Leaves())
				}
			}
			walk(node.Left)
			walk(node.Right)
		}
		walk(plan.Root)
		if !foundLeft {
			t.Fatal("JoinLeft edge involving rel 66 was dropped!")
		}
	})
}

func containsInt(s []int, v int) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// --- 4. Cascades Rules, Logical Transforms, & FD Correctness ---

func TestJoinAssociativityRulePredicateValidationAndCrossCardinality(t *testing.T) {
	t.Run("rejects-pushing-predicate-referencing-A-into-BC", func(t *testing.T) {
		// (A JOIN B ON a.x = b.x) JOIN C ON a.y = c.y
		// Top predicate references A (col 2), NOT B! Pushing p2 into B ⋈ C is invalid.
		scanA := &RelNode{Op: OpLogicalScan, Table: "a", Columns: []ColumnID{1, 2}, EstRows: 100, RowBytes: 32}
		scanB := &RelNode{Op: OpLogicalScan, Table: "b", Columns: []ColumnID{3}, EstRows: 100, RowBytes: 32}
		scanC := &RelNode{Op: OpLogicalScan, Table: "c", Columns: []ColumnID{4}, EstRows: 100, RowBytes: 32}
		ab := &RelNode{Op: OpLogicalJoin, JoinType: JoinInner, Children: []*RelNode{scanA, scanB}, Predicate: ColEqCol(1, 3)}
		abc := &RelNode{Op: OpLogicalJoin, JoinType: JoinInner, Children: []*RelNode{ab, scanC}, Predicate: ColEqCol(2, 4)}

		memo := NewMemo(Limits{})
		cat := NewRelMemoCatalog()
		if _, err := LowerToMemo(abc, memo, cat); err != nil {
			t.Fatal(err)
		}
		if err := memo.Explore(context.Background(), StandardCascadesRules(cat)); err != nil {
			t.Fatal(err)
		}
		// Inspect every OpLogicalJoin expression in memo: its predicate columns MUST be a subset of (leftCols ∪ rightCols)!
		for id := ExprID(0); int(id) < memo.ExpressionCount(); id++ {
			_, expr, ok := memo.Expression(id)
			if !ok || expr.Op != OpLogicalJoin || len(expr.Children) != 2 {
				continue
			}
			meta, ok := cat.Get(expr.Private)
			if !ok || meta.Predicate == nil {
				continue
			}
			lLog, _ := memo.Logical(expr.Children[0])
			rLog, _ := memo.Logical(expr.Children[1])
			avail := lLog.EffectiveOutputCols().Union(rLog.EffectiveOutputCols())
			if !meta.Predicate.UsedCols().SubsetOf(avail) {
				t.Fatalf("invalid join expr %+v: pred cols %s not subset of child cols %s",
					expr, meta.Predicate.UsedCols(), avail)
			}
		}
	})

	t.Run("cross-product-BC-does-not-collapse-to-max", func(t *testing.T) {
		// (A JOIN B ON a.x = b.x) JOIN C ON TRUE (cross join on top)
		scanA := &RelNode{Op: OpLogicalScan, Table: "a", Columns: []ColumnID{1}, EstRows: 100, RowBytes: 32}
		scanB := &RelNode{Op: OpLogicalScan, Table: "b", Columns: []ColumnID{2}, EstRows: 1000, RowBytes: 32}
		scanC := &RelNode{Op: OpLogicalScan, Table: "c", Columns: []ColumnID{3}, EstRows: 1000, RowBytes: 32}
		ab := &RelNode{Op: OpLogicalJoin, JoinType: JoinInner, Children: []*RelNode{scanA, scanB}, Predicate: ColEqCol(1, 2)}
		abc := &RelNode{Op: OpLogicalJoin, JoinType: JoinInner, Children: []*RelNode{ab, scanC}, Predicate: TruePred()}

		memo := NewMemo(Limits{})
		cat := NewRelMemoCatalog()
		if _, err := LowerToMemo(abc, memo, cat); err != nil {
			t.Fatal(err)
		}
		if err := memo.Explore(context.Background(), []Rule{joinAssociativityRule{catalog: cat}}); err != nil {
			t.Fatal(err)
		}
		bcCols := NewColSet(2, 3)
		foundBC := false
		for g := GroupID(0); int(g) < memo.GroupCount(); g++ {
			log, _ := memo.Logical(g)
			if log.EffectiveOutputCols().Equal(bcCols) {
				foundBC = true
				if log.Rows.Value < 500_000 {
					t.Fatalf("cross-product B ⋈ C collapsed rows to %.1f, want ~1000000", log.Rows.Value)
				}
			}
		}
		if !foundBC {
			t.Fatal("expected B ⋈ C group to be created by joinAssociativityRule")
		}
	})
}

func TestCascadesDiscoversMultiLevelBushyJoinBCJoinAD(t *testing.T) {
	// ((A ⋈_{a1=b1} B) ⋈_{b2=c1} C) ⋈_{a2=d1} D
	// Discovering (B ⋈ C) ⋈ (A ⋈ D) requires multi-pass exploration after
	// A ⋈ (B ⋈ C) commutes to (B ⋈ C) ⋈ A inside the gABC child group!
	scanA := &RelNode{Op: OpLogicalScan, Table: "a", Columns: []ColumnID{1, 2}, EstRows: 100, RowBytes: 32}
	scanB := &RelNode{Op: OpLogicalScan, Table: "b", Columns: []ColumnID{3, 4}, EstRows: 100, RowBytes: 32}
	scanC := &RelNode{Op: OpLogicalScan, Table: "c", Columns: []ColumnID{5}, EstRows: 100, RowBytes: 32}
	scanD := &RelNode{Op: OpLogicalScan, Table: "d", Columns: []ColumnID{6}, EstRows: 100, RowBytes: 32}

	ab := &RelNode{Op: OpLogicalJoin, JoinType: JoinInner, Children: []*RelNode{scanA, scanB}, Predicate: ColEqCol(1, 3)}
	abc := &RelNode{Op: OpLogicalJoin, JoinType: JoinInner, Children: []*RelNode{ab, scanC}, Predicate: ColEqCol(4, 5)}
	abcd := &RelNode{Op: OpLogicalJoin, JoinType: JoinInner, Children: []*RelNode{abc, scanD}, Predicate: ColEqCol(2, 6)}

	memo := NewMemo(Limits{})
	cat := NewRelMemoCatalog()
	root, err := LowerToMemo(abcd, memo, cat)
	if err != nil {
		t.Fatal(err)
	}
	if err := memo.Explore(context.Background(), StandardCascadesRules(cat)); err != nil {
		t.Fatal(err)
	}

	bcCols := NewColSet(3, 4, 5)
	adCols := NewColSet(1, 2, 6)
	foundBushy := false
	for _, id := range memo.Expressions(root) {
		_, expr, ok := memo.Expression(id)
		if !ok || expr.Op != OpLogicalJoin || len(expr.Children) != 2 {
			continue
		}
		lLog, _ := memo.Logical(expr.Children[0])
		rLog, _ := memo.Logical(expr.Children[1])
		lCols := lLog.EffectiveOutputCols()
		rCols := rLog.EffectiveOutputCols()
		if (lCols.Equal(bcCols) && rCols.Equal(adCols)) || (lCols.Equal(adCols) && rCols.Equal(bcCols)) {
			foundBushy = true
			break
		}
	}
	if !foundBushy {
		t.Fatalf("expected multi-level bushy join (B ⋈ C) ⋈ (A ⋈ D) in root group %d (groups=%d, exprs=%d)",
			root, memo.GroupCount(), memo.ExpressionCount())
	}
}

func TestDistributedPlanModelBroadcastJoinAndEnforcerOrdering(t *testing.T) {
	t.Run("broadcast-join-disallows-invalid-outer-directions", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			joinType       JoinType
			wantAllowRight bool
			wantAllowLeft  bool
		}{
			{"inner", JoinInner, true, true},
			{"left", JoinLeft, true, false},
			{"right", JoinRight, false, true},
			{"full", JoinFull, false, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				scanL := &RelNode{Op: OpLogicalScan, Table: "l", Columns: []ColumnID{1}, EstRows: 1000, RowBytes: 32, Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{1}, Partitions: 4}}
				scanR := &RelNode{Op: OpLogicalScan, Table: "r", Columns: []ColumnID{2}, EstRows: 10, RowBytes: 32, Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{2}, Partitions: 4}}
				join := &RelNode{Op: OpLogicalJoin, JoinType: tc.joinType, Children: []*RelNode{scanL, scanR}, Predicate: ColEqCol(1, 2)}

				memo := NewMemo(Limits{})
				cat := NewRelMemoCatalog()
				root, err := LowerToMemo(join, memo, cat)
				if err != nil {
					t.Fatal(err)
				}
				_, rootExpr, _ := memo.Expression(memo.Expressions(root)[0])
				model := NewDistributedPlanModel(cat, DefaultCostConfig())
				alts, err := model.ChildPropertyAlternatives(memo, root, 0, Expression{
					Op: OpBroadcastJoin, Private: rootExpr.Private, Children: rootExpr.Children,
				}, PhysicalProperties{})
				if err != nil {
					t.Fatal(err)
				}
				hasRight, hasLeft := false, false
				for _, alt := range alts {
					if alt[1].Distribution.Kind == DistributionReplicated {
						hasRight = true
					}
					if alt[0].Distribution.Kind == DistributionReplicated {
						hasLeft = true
					}
				}
				if hasRight != tc.wantAllowRight || hasLeft != tc.wantAllowLeft {
					t.Fatalf("%s broadcast alts: right=%v left=%v, want right=%v left=%v",
						tc.name, hasRight, hasLeft, tc.wantAllowRight, tc.wantAllowLeft)
				}
			})
		}
	})

	t.Run("enforcers-emit-sort-above-broadcast-for-replicated-ordering", func(t *testing.T) {
		scan := &RelNode{
			Op: OpLogicalScan, Table: "small_dim", Columns: []ColumnID{1, 2},
			EstRows: 50, RowBytes: 32,
			Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{1}, Partitions: 4},
			Ordering:     []OrderingColumn{{Column: 1, Direction: Ascending, NullsFirst: true}},
		}
		memo := NewMemo(Limits{})
		cat := NewRelMemoCatalog()
		root, err := LowerToMemo(scan, memo, cat)
		if err != nil {
			t.Fatal(err)
		}
		model := NewDistributedPlanModel(cat, DefaultCostConfig())
		opt := &Optimizer{
			Memo:      memo,
			Rules:     StandardCascadesRules(cat),
			Model:     model,
			Objective: DefaultObjective(),
		}
		required := PhysicalProperties{
			Distribution: Distribution{Kind: DistributionReplicated},
			Ordering:     []OrderingColumn{{Column: 2, Direction: Descending, NullsFirst: false}},
		}
		plan, err := opt.Optimize(context.Background(), root, required)
		if err != nil {
			t.Fatalf("Optimize(Replicated + Ordering) failed: %v", err)
		}
		if !plan.Provided.Satisfies(required) {
			t.Fatalf("plan provided %s does not satisfy required %s", plan.Provided, required)
		}
		if plan.Expression.Op != OpSort || !planContainsOp(plan, OpBroadcast) {
			t.Fatalf("expected OpSort above OpBroadcast enforcer, got:\n%s", plan)
		}

		// Even when distributed shards are locally ordered on c1, broadcasting
		// multiple shards does not preserve global order on c1, so OpSort must be emitted!
		reqSameCol := PhysicalProperties{
			Distribution: Distribution{Kind: DistributionReplicated},
			Ordering:     []OrderingColumn{{Column: 1, Direction: Ascending, NullsFirst: true}},
		}
		plan2, err := opt.Optimize(context.Background(), root, reqSameCol)
		if err != nil {
			t.Fatalf("Optimize(Replicated + c1 Ordering) failed: %v", err)
		}
		if plan2.Expression.Op != OpSort || !planContainsOp(plan2, OpBroadcast) {
			t.Fatalf("expected OpSort above OpBroadcast for multi-shard input, got:\n%s", plan2)
		}
	})
}

func TestDecorrelateSubqueriesCorrectnessFixes(t *testing.T) {
	outer := &RelNode{Op: OpLogicalScan, Table: "customers", Columns: []ColumnID{1, 2}, NotNullCols: NewColSet(1), EstRows: 1000, RowBytes: 64}
	inner := &RelNode{Op: OpLogicalScan, Table: "orders", Columns: []ColumnID{3, 4}, NotNullCols: NewColSet(3), EstRows: 5000, RowBytes: 64}

	t.Run("scalar-agg-inner-apply-converts-to-left-join", func(t *testing.T) {
		latInner := &RelNode{
			Op: OpLogicalAggregate,
			Children: []*RelNode{{
				Op: OpLogicalFilter, Children: []*RelNode{inner.Clone()},
				Predicate: ColEqCol(1, 3),
			}},
			Aggs: []AggItem{{OutputCol: 10, Func: AggSum, InputCol: 4, HasInput: true}},
		}
		apply := &RelNode{
			Op: OpLogicalApply, JoinType: JoinInner, IsLateral: true,
			Children: []*RelNode{outer.Clone(), latInner},
		}
		res := DecorrelateSubqueries(apply)
		if res.Op != OpLogicalJoin || res.JoinType != JoinLeft {
			t.Fatalf("expected scalar-agg Inner Apply converted to JoinLeft, got:\n%s", res.FormatTree())
		}
	})

	t.Run("scalar-agg-count-bug-skips-unsafe-decorrelation", func(t *testing.T) {
		countInner := &RelNode{
			Op: OpLogicalAggregate,
			Children: []*RelNode{{
				Op: OpLogicalFilter, Children: []*RelNode{inner.Clone()},
				Predicate: ColEqCol(1, 3),
			}},
			Aggs: []AggItem{{OutputCol: 10, Func: AggCount}},
		}
		apply := &RelNode{
			Op: OpLogicalApply, JoinType: JoinLeft, IsLateral: true,
			Children: []*RelNode{outer.Clone(), countInner},
		}
		res := DecorrelateSubqueries(apply)
		if res.Op != OpLogicalApply {
			t.Fatalf("scalar COUNT Apply must NOT decorrelate into plain LeftJoin without COALESCE, got:\n%s", res.FormatTree())
		}
	})

	t.Run("residual-outer-refs-prevent-uncorrelated-decorrelation", func(t *testing.T) {
		// Correlated predicate buried inside a Join cannot be extracted by extractCorrelatedFilter.
		inner2 := &RelNode{Op: OpLogicalScan, Table: "items", Columns: []ColumnID{5, 6}, EstRows: 500, RowBytes: 32}
		nestedJoin := &RelNode{
			Op: OpLogicalJoin, JoinType: JoinInner,
			Children:  []*RelNode{inner.Clone(), inner2},
			Predicate: AndPred(ColEqCol(3, 5), ColEqCol(1, 6)), // col 1 is outer ref!
		}
		existsFilter := &RelNode{
			Op: OpLogicalFilter, Children: []*RelNode{outer.Clone()},
			Predicate: &Pred{Kind: PredExists, Subquery: nestedJoin},
		}
		res := DecorrelateSubqueries(existsFilter)
		if res.Op != OpLogicalFilter || res.Predicate.Kind != PredExists {
			t.Fatalf("subquery with residual OuterRefs must NOT decorrelate to SemiJoin, got:\n%s", res.FormatTree())
		}

		// Same for scalar-agg Apply with residual OuterRefs inside inner join.
		aggWithResidual := &RelNode{
			Op: OpLogicalAggregate,
			Children: []*RelNode{{
				Op: OpLogicalFilter, Children: []*RelNode{nestedJoin.Clone()},
				Predicate: ColEqCol(1, 3),
			}},
			Aggs: []AggItem{{OutputCol: 10, Func: AggSum, InputCol: 4, HasInput: true}},
		}
		apply := &RelNode{
			Op: OpLogicalApply, JoinType: JoinLeft,
			Children: []*RelNode{outer.Clone(), aggWithResidual},
		}
		resApply := DecorrelateSubqueries(apply)
		if resApply.Op != OpLogicalApply {
			t.Fatalf("Apply with residual OuterRefs must NOT decorrelate, got:\n%s", resApply.FormatTree())
		}
	})

	t.Run("correlated-nullable-not-in-not-conflated-into-mark-join", func(t *testing.T) {
		nullableInner := &RelNode{Op: OpLogicalScan, Table: "blacklist", Columns: []ColumnID{3, 4}, EstRows: 500, RowBytes: 32}
		corrSub := &RelNode{
			Op: OpLogicalFilter, Children: []*RelNode{nullableInner},
			Predicate: ColEqCol(2, 4), // outer correlation filter on grp
		}
		notInFilter := &RelNode{
			Op: OpLogicalFilter, Children: []*RelNode{outer.Clone()},
			Predicate: &Pred{Kind: PredNotInSubquery, Col: 1, InnerCol: 3, Subquery: corrSub},
		}
		res := DecorrelateSubqueries(notInFilter)
		if res.Op != OpLogicalFilter || res.Predicate == nil || res.Predicate.Kind != PredNotInSubquery {
			t.Fatalf("correlated nullable NOT IN must NOT conflate correlation & IN comparison in MarkJoin, got:\n%s", res.FormatTree())
		}
	})
}

func TestNullableUniqueKeyAndSimplifyGroupByConstantLastKey(t *testing.T) {
	// 1. Nullable UniqueKey (NotNullCols empty or missing key col) must NEVER be strict!
	nullableLP := LogicalProperties{
		Columns:    []ColumnID{1, 2},
		OutputCols: NewColSet(1, 2),
		UniqueKeys: [][]ColumnID{{1}},
		// NotNullCols deliberately empty!
	}
	if nullableLP.HasUniqueKey(NewColSet(1)) {
		t.Fatal("HasUniqueKey returned true for nullable UniqueKey (empty NotNullCols)")
	}
	if nullableLP.EffectiveFDs().ImpliesKey(NewColSet(1), NewColSet(1, 2), nullableLP.NotNullCols) {
		t.Fatal("EffectiveFDs treated nullable UniqueKey as strict key")
	}

	// DISTINCT over nullable UNIQUE key must NOT be eliminated!
	nullableScan := &RelNode{
		Op: OpLogicalScan, Table: "users", Columns: []ColumnID{1, 2},
		UniqueKeys: [][]ColumnID{{1}}, // NOT in NotNullCols!
		EstRows:    1000, RowBytes: 64,
	}
	distinct := &RelNode{Op: OpLogicalDistinct, Columns: []ColumnID{1, 2}, Children: []*RelNode{nullableScan}}
	optDist := OptimizeAggregates(distinct)
	if optDist.Op != OpLogicalDistinct {
		t.Fatalf("DISTINCT over nullable UNIQUE key was wrongly eliminated:\n%s", optDist.FormatTree())
	}

	// 2. SimplifyGroupBy must NEVER drop the last remaining grouping key even if constant!
	var fds FDSet
	fds.AddConstant(1)
	fds.AddConstant(2)
	allCols := NewColSet(1, 2, 3)

	min1, _ := fds.SimplifyGroupBy(NewColSet(1), allCols, allCols)
	if !min1.Equal(NewColSet(1)) {
		t.Fatalf("SimplifyGroupBy({c1 const}) = %s, want {c1} (must not drop last key)", min1)
	}
	min2, _ := fds.SimplifyGroupBy(NewColSet(1, 2), allCols, allCols)
	if min2.Len() != 1 {
		t.Fatalf("SimplifyGroupBy({c1 const, c2 const}) = %s, want 1 remaining key", min2)
	}
}

func TestFoldSortDistributedLimitBroadcastPredLimitedScanAndPKSelfJoin(t *testing.T) {
	t.Run("sort-over-distributed-scan-not-eliminated", func(t *testing.T) {
		distScan := &RelNode{
			Op: OpLogicalScan, Table: "items", Columns: []ColumnID{1, 2},
			UniqueKeys: [][]ColumnID{{1}}, NotNullCols: NewColSet(1),
			Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{1}, Partitions: 4},
			Ordering:     []OrderingColumn{{Column: 1, Direction: Ascending, NullsFirst: true}},
			EstRows:      1000, RowBytes: 32,
		}
		sortNode := &RelNode{
			Op: OpLogicalSort, Children: []*RelNode{distScan},
			OrderBy: []OrderingColumn{{Column: 1, Direction: Ascending, NullsFirst: true}},
		}
		res := FoldAndSimplify(sortNode)
		if res.Op != OpLogicalSort {
			t.Fatalf("OpLogicalSort over multi-shard distributed scan was wrongly eliminated:\n%s", res.FormatTree())
		}
	})

	t.Run("limit-above-broadcast-not-dropped", func(t *testing.T) {
		distScan := &RelNode{
			Op: OpLogicalScan, Table: "t", Columns: []ColumnID{1},
			Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{1}, Partitions: 4},
			EstRows:      1000, RowBytes: 32,
		}
		bcast := &RelNode{Op: OpBroadcast, Children: []*RelNode{distScan}}
		lim := &RelNode{Op: OpLogicalLimit, Children: []*RelNode{bcast}, Limit: 10, Offset: 0, HasLimit: true}
		res := PushDownLimitsAndTopN(lim)
		if res.Op != OpLogicalLimit || res.Limit != 10 || len(res.Children) != 1 || res.Children[0].Op != OpBroadcast {
			t.Fatalf("expected top Limit(10) retained above OpBroadcast, got:\n%s", res.FormatTree())
		}
	})

	t.Run("filter-not-pushed-into-limited-scan", func(t *testing.T) {
		limitedScan := &RelNode{
			Op: OpLogicalScan, Table: "t", Columns: []ColumnID{1, 2},
			HasPushedLim: true, PushedLimit: 10,
			EstRows: 1000, RowBytes: 32,
		}
		filter := &RelNode{
			Op: OpLogicalFilter, Children: []*RelNode{limitedScan},
			Predicate: ColEqConst(1, "42"),
		}
		res := PushDownPredicates(filter)
		if res.Op != OpLogicalFilter || len(limitedScan.PushedFilters) != 0 {
			t.Fatalf("filter was wrongly pushed into HasPushedLim scan (pushed=%d):\n%s",
				len(limitedScan.PushedFilters), res.FormatTree())
		}
	})

	t.Run("pk-self-join-checks-limit-and-pruned-columns", func(t *testing.T) {
		// Case 1: Mismatched HasPushedLim / PushedLimit.
		s1 := &RelNode{
			Op: OpLogicalScan, Table: "users", Columns: []ColumnID{1, 2},
			ColNames:   map[ColumnID]string{1: "id", 2: "name"},
			UniqueKeys: [][]ColumnID{{1}}, NotNullCols: NewColSet(1),
			HasPushedLim: true, PushedLimit: 10,
			EstRows: 1000, RowBytes: 64,
		}
		s2 := &RelNode{
			Op: OpLogicalScan, Table: "users", Columns: []ColumnID{3, 4},
			ColNames:   map[ColumnID]string{3: "id", 4: "name"},
			UniqueKeys: [][]ColumnID{{3}}, NotNullCols: NewColSet(3),
			EstRows: 1000, RowBytes: 64,
		}
		joinDiffLim := &RelNode{
			Op: OpLogicalJoin, JoinType: JoinInner,
			Children: []*RelNode{s1, s2}, Predicate: ColEqCol(1, 3),
		}
		if res := FoldAndSimplify(joinDiffLim); res.Op != OpLogicalJoin {
			t.Fatalf("PK self-join with mismatched PushedLimit was wrongly eliminated:\n%s", res.FormatTree())
		}

		// Case 2: Left scan had col 2 ("name") pruned out of l.Columns while r.Columns needs col 4 ("name").
		s1Pruned := &RelNode{
			Op: OpLogicalScan, Table: "users", Columns: []ColumnID{1}, // col 2 missing from Columns!
			ColNames:   map[ColumnID]string{1: "id", 2: "name"},
			UniqueKeys: [][]ColumnID{{1}}, NotNullCols: NewColSet(1),
			EstRows: 1000, RowBytes: 64,
		}
		s2Full := &RelNode{
			Op: OpLogicalScan, Table: "users", Columns: []ColumnID{3, 4},
			ColNames:   map[ColumnID]string{3: "id", 4: "name"},
			UniqueKeys: [][]ColumnID{{3}}, NotNullCols: NewColSet(3),
			EstRows: 1000, RowBytes: 64,
		}
		joinPruned := &RelNode{
			Op: OpLogicalJoin, JoinType: JoinInner,
			Children: []*RelNode{s1Pruned, s2Full}, Predicate: ColEqCol(1, 3),
		}
		if res := FoldAndSimplify(joinPruned); res.Op != OpLogicalJoin {
			t.Fatalf("PK self-join was wrongly eliminated when right column missing from left.Columns:\n%s", res.FormatTree())
		}
	})
}

// --- 5. Hot-Path Pre-Pruning Allocation Avoidance & Cascades Benchmark ---

func TestOptimizerPrePruningSkipsLosingAndInfeasiblePlanAllocations(t *testing.T) {
	memo := NewMemo(Limits{})
	root, _ := memo.NewGroup(LogicalProperties{Rows: ExactEstimate(100), RowBytes: ExactEstimate(64)})
	costs := make(map[PrivateID]testPhysical, 52)
	// First alternative is cheap (CPU 5); next 25 are expensive (CPU 5000);
	// last 25 exceed MaxMemory (Memory 200 > 100).
	_, _, _ = memo.Add(root, Expression{Op: OpTableScan, Private: 1})
	costs[1] = testPhysical{
		properties: PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}},
		cost:       Cost{CPU: 5, Memory: 10},
	}
	for i := PrivateID(2); i <= 26; i++ {
		_, _, _ = memo.Add(root, Expression{Op: OpTableScan, Private: i})
		costs[i] = testPhysical{
			properties: PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}},
			cost:       Cost{CPU: 5000, Memory: 10},
		}
	}
	for i := PrivateID(27); i <= 51; i++ {
		_, _, _ = memo.Add(root, Expression{Op: OpTableScan, Private: i})
		costs[i] = testPhysical{
			properties: PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}},
			cost:       Cost{CPU: 1, Memory: 200},
		}
	}
	opt := &Optimizer{
		Memo:      memo,
		Model:     testModel{physical: costs},
		Objective: Objective{CPUWeight: 1, MaxMemory: 100},
	}
	plan, err := opt.Optimize(context.Background(), root, PhysicalProperties{
		Distribution: Distribution{Kind: DistributionSingleton},
	})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Expression.Private != 1 {
		t.Fatalf("winner = private %d, want 1", plan.Expression.Private)
	}
	stats := opt.Statistics()
	if stats.PlanNodes != 1 {
		t.Fatalf("PlanNodes = %d, want 1 (pruned/infeasible candidates must not allocate Plan nodes)", stats.PlanNodes)
	}
	if stats.MemoryRejected != 25 {
		t.Fatalf("MemoryRejected = %d, want 25", stats.MemoryRejected)
	}
	if stats.PrunedBranches != 25 {
		t.Fatalf("PrunedBranches = %d, want 25", stats.PrunedBranches)
	}
}

func BenchmarkCascadesDistributed3WayJoin(b *testing.B) {
	scanFact := &RelNode{
		Op: OpLogicalScan, Table: "fact_orders", Columns: []ColumnID{1, 2, 3},
		Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{1}, Partitions: 4},
		EstRows:      100_000, RowBytes: 128,
	}
	scanDim1 := &RelNode{
		Op: OpLogicalScan, Table: "dim_customer", Columns: []ColumnID{4, 5},
		UniqueKeys: [][]ColumnID{{4}}, NotNullCols: NewColSet(4),
		Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{4}, Partitions: 4},
		EstRows:      500, RowBytes: 64,
	}
	scanDim2 := &RelNode{
		Op: OpLogicalScan, Table: "dim_nation", Columns: []ColumnID{6, 7},
		UniqueKeys: [][]ColumnID{{6}}, NotNullCols: NewColSet(6),
		Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{6}, Partitions: 4},
		EstRows:      25, RowBytes: 32,
	}
	j1 := &RelNode{
		Op: OpLogicalJoin, JoinType: JoinInner,
		Children:  []*RelNode{scanFact, scanDim1},
		Predicate: ColEqCol(2, 4),
	}
	j2 := &RelNode{
		Op: OpLogicalJoin, JoinType: JoinInner,
		Children:  []*RelNode{j1, scanDim2},
		Predicate: ColEqCol(5, 6),
	}
	j2.DeriveProperties()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		memo := NewMemo(Limits{})
		cat := NewRelMemoCatalog()
		root, err := LowerToMemo(j2, memo, cat)
		if err != nil {
			b.Fatal(err)
		}
		opt := &Optimizer{
			Memo:      memo,
			Rules:     StandardCascadesRules(cat),
			Model:     NewDistributedPlanModel(cat, DefaultCostConfig()),
			Objective: DefaultObjective(),
		}
		plan, err := opt.Optimize(context.Background(), root, PhysicalProperties{
			Distribution: Distribution{Kind: DistributionAny},
		})
		if err != nil || plan == nil {
			b.Fatalf("Optimize failed: %v", err)
		}
	}
}
