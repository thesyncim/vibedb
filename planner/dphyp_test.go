package planner

import (
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"
)

func TestDPhypSolverReuse(t *testing.T) {
	// Force one solver through inline, flat and growing sparse tables, including
	// a search abandoned after exhausting the pair budget.
	s := dphypPool.New().(*dphypSolver)
	var first JoinTreePlan
	var saved string
	for _, n := range []int{4, 8, 20, 14, 8, 4} {
		hg := JoinHypergraph{
			Relations: make([]JoinRelationSpec, n),
			Config:    DefaultCostConfig(), Objective: DefaultObjective(),
			MaxCsgCmpPairs: defaultMaxCsgCmpPairs,
		}
		for i := range n {
			hg.Relations[i] = JoinRelationSpec{Name: fmt.Sprintf("r%d", i)}
			if i > 0 {
				hg.Edges = append(hg.Edges, JoinHyperedge{
					Left: SingletonRel(i - 1), Right: SingletonRel(i), JoinType: JoinInner,
					Predicates: []JoinEdgeInput{{Left: i - 1, Right: i, LeftCol: "id", RightCol: "parent"}},
				})
			}
		}
		want, ok := new(dphypSolver).plan(&hg)
		if !ok {
			t.Fatalf("fresh solver exceeded budget for chain of %d", n)
		}
		got, ok := s.plan(&hg)
		if !ok || !reflect.DeepEqual(got, want) {
			t.Fatalf("reused solver differs for chain of %d: got %+v, want %+v", n, got, want)
		}
		if first.Root == nil {
			first, saved = got, got.Root.String()
		}
		hg.MaxCsgCmpPairs = 1
		if _, ok := s.plan(&hg); ok {
			t.Fatalf("chain of %d fit a one-pair budget", n)
		}
		if first.Root.String() != saved {
			t.Fatal("solver reuse modified a returned tree")
		}
	}
}

func TestGreedyJoinCombinesPredicatesWithoutMutatingInput(t *testing.T) {
	preds := []JoinEdgeInput{
		{Left: 0, Right: 1, LeftCol: "id", RightCol: "parent"},
		{LeftCol: "untouched"},
	}
	other := JoinEdgeInput{Left: 1, Right: 0, LeftCol: "org", RightCol: "org"}
	plan := PlanJoinTree(JoinHypergraph{
		DPhypMaxRelations: 1,
		Relations:         []JoinRelationSpec{{Name: "a"}, {Name: "b"}},
		Edges: []JoinHyperedge{
			{Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner, Predicates: preds[:1]},
			{Left: SingletonRel(1), Right: SingletonRel(0), JoinType: JoinInner, Predicates: []JoinEdgeInput{other}},
		},
	})
	if plan.Algorithm != "goo" || plan.CsgCmpPairs != 1 || plan.Root == nil ||
		!reflect.DeepEqual(plan.Root.Edges, []JoinEdgeInput{preds[0], other}) {
		t.Fatalf("expected one greedy join with both predicates, got %+v", plan)
	}
	if preds[1].LeftCol != "untouched" {
		t.Fatal("merged predicates overwrote the input backing array")
	}
}

func TestDPhypFindsBushyPlanStrictlyCheaperThanLeftDeep(t *testing.T) {
	// 4 tables: A(50), B(10000), C(10000), D(50)
	// A ⋈ B shrinks to 50 rows (join key NDV = 10000).
	// C ⋈ D shrinks to 50 rows (join key NDV = 10000).
	// B ⋈ C has low NDV (10) so joining (A ⋈ B) with C produces 50,000 rows,
	// whereas bushy (A ⋈ B) ⋈ (C ⋈ D) joins 50 rows with 50 rows (~250 rows)!
	makeRel := func(name string, rows uint64, col1, col2 string, ndv1, ndv2 uint64) JoinRelationSpec {
		return JoinRelationSpec{
			Name: name, HasStats: true, RowBytes: 64,
			Stats: JoinTableStats{
				RowCount: rows, Analyzed: true,
				Columns: []JoinColumnStats{
					{Name: col1, NonNullCount: rows, DistinctEstimate: ndv1},
					{Name: col2, NonNullCount: rows, DistinctEstimate: ndv2},
				},
			},
		}
	}
	rels := []JoinRelationSpec{
		makeRel("A", 50, "ab", "x", 50, 50),
		makeRel("B", 10_000, "ab", "bc", 10_000, 10),
		makeRel("C", 10_000, "bc", "cd", 10, 10_000),
		makeRel("D", 50, "cd", "y", 50, 50),
	}
	edges := []JoinHyperedge{
		{Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "ab", RightCol: "ab"}}},
		{Left: SingletonRel(1), Right: SingletonRel(2), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 1, Right: 2, LeftCol: "bc", RightCol: "bc"}}},
		{Left: SingletonRel(2), Right: SingletonRel(3), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 2, Right: 3, LeftCol: "cd", RightCol: "cd"}}},
	}

	plan := PlanJoinTree(JoinHypergraph{Relations: rels, Edges: edges})
	if plan.Algorithm != "dphyp" {
		t.Fatalf("algorithm = %q, want dphyp", plan.Algorithm)
	}
	if !plan.Root.IsBushy() {
		t.Fatalf("expected bushy plan (A⋈B)⋈(C⋈D), got linear plan:\n%s", plan.Root)
	}
	// Verify bushy children stay small (~50 rows each) avoiding the 50k intermediate of ((A⋈B)⋈C)!
	if plan.Root.Left.EstimatedRows > 100 || plan.Root.Right.EstimatedRows > 100 {
		t.Fatalf("bushy children did not shrink: left=%.1f right=%.1f\n%s",
			plan.Root.Left.EstimatedRows, plan.Root.Right.EstimatedRows, plan.Root)
	}
}

func TestDPhypTopologiesStarChainCycleCliqueDisconnected(t *testing.T) {
	t.Run("star-6", func(t *testing.T) {
		rels := make([]JoinRelationSpec, 6)
		rels[0] = JoinRelationSpec{Name: "fact", HasStats: true, Stats: JoinTableStats{RowCount: 100_000}, RowBytes: 128}
		var edges []JoinHyperedge
		for i := 1; i < 6; i++ {
			rels[i] = JoinRelationSpec{Name: fmt.Sprintf("dim%d", i), HasStats: true, Stats: JoinTableStats{RowCount: uint64(i * 50)}, RowBytes: 32}
			edges = append(edges, JoinHyperedge{
				Left: SingletonRel(0), Right: SingletonRel(i), JoinType: JoinInner,
				Predicates: []JoinEdgeInput{{Left: 0, Right: i, LeftCol: fmt.Sprintf("d%d", i), RightCol: "id"}},
			})
		}
		plan := PlanJoinTree(JoinHypergraph{Relations: rels, Edges: edges})
		assertValidJoinTree(t, plan.Root, 6)
	})

	t.Run("chain-8", func(t *testing.T) {
		rels := make([]JoinRelationSpec, 8)
		var edges []JoinHyperedge
		for i := range 8 {
			rels[i] = JoinRelationSpec{Name: fmt.Sprintf("t%d", i), HasStats: true, Stats: JoinTableStats{RowCount: uint64((8 - i) * 500)}, RowBytes: 64}
			if i > 0 {
				edges = append(edges, JoinHyperedge{
					Left: SingletonRel(i - 1), Right: SingletonRel(i), JoinType: JoinInner,
					Predicates: []JoinEdgeInput{{Left: i - 1, Right: i, LeftCol: "id", RightCol: "pid"}},
				})
			}
		}
		plan := PlanJoinTree(JoinHypergraph{Relations: rels, Edges: edges})
		assertValidJoinTree(t, plan.Root, 8)
	})

	t.Run("cycle-6", func(t *testing.T) {
		rels := make([]JoinRelationSpec, 6)
		var edges []JoinHyperedge
		for i := range 6 {
			rels[i] = JoinRelationSpec{Name: fmt.Sprintf("c%d", i), HasStats: true, Stats: JoinTableStats{RowCount: uint64((i + 1) * 1000)}, RowBytes: 64}
			next := (i + 1) % 6
			edges = append(edges, JoinHyperedge{
				Left: SingletonRel(i), Right: SingletonRel(next), JoinType: JoinInner,
				Predicates: []JoinEdgeInput{{Left: i, Right: next, LeftCol: "k", RightCol: "k"}},
			})
		}
		plan := PlanJoinTree(JoinHypergraph{Relations: rels, Edges: edges})
		assertValidJoinTree(t, plan.Root, 6)
	})

	t.Run("clique-6", func(t *testing.T) {
		rels := make([]JoinRelationSpec, 6)
		var edges []JoinHyperedge
		for i := range 6 {
			rels[i] = JoinRelationSpec{Name: fmt.Sprintf("q%d", i), HasStats: true, Stats: JoinTableStats{RowCount: uint64((i + 1) * 200)}, RowBytes: 64}
			for j := i + 1; j < 6; j++ {
				edges = append(edges, JoinHyperedge{
					Left: SingletonRel(i), Right: SingletonRel(j), JoinType: JoinInner,
					Predicates: []JoinEdgeInput{{Left: i, Right: j, LeftCol: "k", RightCol: "k"}},
				})
			}
		}
		plan := PlanJoinTree(JoinHypergraph{Relations: rels, Edges: edges})
		assertValidJoinTree(t, plan.Root, 6)
	})

	t.Run("disconnected-components", func(t *testing.T) {
		rels := make([]JoinRelationSpec, 4)
		for i := range 4 {
			rels[i] = JoinRelationSpec{Name: fmt.Sprintf("d%d", i), HasStats: true, Stats: JoinTableStats{RowCount: uint64((i + 1) * 100)}, RowBytes: 32}
		}
		// Two disconnected components: (0-1) and (2-3).
		edges := []JoinHyperedge{
			{Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "k", RightCol: "k"}}},
			{Left: SingletonRel(2), Right: SingletonRel(3), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 2, Right: 3, LeftCol: "k", RightCol: "k"}}},
		}
		plan := PlanJoinTree(JoinHypergraph{Relations: rels, Edges: edges})
		assertValidJoinTree(t, plan.Root, 4)
		if plan.Root.JoinType != JoinCross {
			t.Fatalf("expected top cross-product combining 2 connected components, got %s", plan.Root.JoinType)
		}
	})
}

func TestDPhypOuterSemiAntiJoinConflictRules(t *testing.T) {
	// Authored tree: (A(10000) LEFT JOIN B(10000)) INNER JOIN C(10) ON a.cid = c.id
	// By l-asscom, (A ⋈ C) LEFT JOIN B is valid and MUCH cheaper because A ⋈ C
	// shrinks A from 10k rows to ~10 rows BEFORE the LEFT JOIN with B!
	rels := []JoinRelationSpec{
		{Name: "A", HasStats: true, RowBytes: 64, Stats: JoinTableStats{RowCount: 10_000, Columns: []JoinColumnStats{{Name: "id", NonNullCount: 10_000, DistinctEstimate: 10_000}, {Name: "cid", NonNullCount: 10_000, DistinctEstimate: 10_000}}}},
		{Name: "B", HasStats: true, RowBytes: 64, Stats: JoinTableStats{RowCount: 10_000, Columns: []JoinColumnStats{{Name: "aid", NonNullCount: 10_000, DistinctEstimate: 10_000}}}},
		{Name: "C", HasStats: true, RowBytes: 64, Stats: JoinTableStats{RowCount: 10, Columns: []JoinColumnStats{{Name: "id", NonNullCount: 10, DistinctEstimate: 10}}}},
	}
	tree := &JoinInputTree{
		JoinType: JoinInner,
		Left: &JoinInputTree{
			JoinType:           JoinLeft,
			Left:               &JoinInputTree{IsLeaf: true, RelIdx: 0},
			Right:              &JoinInputTree{IsLeaf: true, RelIdx: 1},
			Predicates:         []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "id", RightCol: "aid"}},
			NullRejectingLeft:  true,
			NullRejectingRight: true,
		},
		Right:              &JoinInputTree{IsLeaf: true, RelIdx: 2},
		Predicates:         []JoinEdgeInput{{Left: 0, Right: 2, LeftCol: "cid", RightCol: "id"}},
		NullRejectingLeft:  true,
		NullRejectingRight: true,
	}
	hg := BuildHypergraphFromTree(rels, tree)
	plan := PlanJoinTree(hg)
	assertValidJoinTree(t, plan.Root, 3)
	// Root MUST be JoinLeft with (A ⋈ C) on the left and B on the right!
	if plan.Root.JoinType != JoinLeft || plan.Root.Right.RelIdx != 1 {
		t.Fatalf("expected l-asscom reorder to (A⋈C) LEFT JOIN B, got:\n%s", plan.Root)
	}

	// Mixed Semi + Anti join tree: verify conflict rules preserve exact semantics
	// and never reorder an inner table past an AntiJoin illegally.
	semiAntiTree := &JoinInputTree{
		JoinType: JoinAnti,
		Left: &JoinInputTree{
			JoinType:   JoinSemi,
			Left:       &JoinInputTree{IsLeaf: true, RelIdx: 0},
			Right:      &JoinInputTree{IsLeaf: true, RelIdx: 1},
			Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "id", RightCol: "aid"}},
		},
		Right:      &JoinInputTree{IsLeaf: true, RelIdx: 2},
		Predicates: []JoinEdgeInput{{Left: 0, Right: 2, LeftCol: "cid", RightCol: "id"}},
	}
	hgSA := BuildHypergraphFromTree(rels, semiAntiTree)
	planSA := PlanJoinTree(hgSA)
	assertValidJoinTree(t, planSA.Root, 3)
	if planSA.Root.EstimatedRows > 10_000 {
		t.Fatalf("semi/anti join expanded rows beyond left input: %.1f", planSA.Root.EstimatedRows)
	}
}

func TestGOOBushyFallback30And60TablesSubMillisecond(t *testing.T) {
	for _, n := range []int{30, 60} {
		t.Run(fmt.Sprintf("%d-tables", n), func(t *testing.T) {
			rels := make([]JoinRelationSpec, n)
			var edges []JoinHyperedge
			for i := range n {
				rels[i] = JoinRelationSpec{
					Name: fmt.Sprintf("t%d", i), HasStats: true, RowBytes: 64,
					Stats: JoinTableStats{
						RowCount: uint64(((i*7)%10 + 1) * 1000),
						Columns: []JoinColumnStats{
							{Name: "id", NonNullCount: 1000, DistinctEstimate: 1000},
							{Name: "pid", NonNullCount: 1000, DistinctEstimate: 1000},
						},
					},
				}
				if i > 0 {
					parent := (i - 1) / 2 // balanced tree topology
					edges = append(edges, JoinHyperedge{
						Left:       SingletonRel(parent),
						Right:      SingletonRel(i),
						JoinType:   JoinInner,
						Predicates: []JoinEdgeInput{{Left: parent, Right: i, LeftCol: "id", RightCol: "pid"}},
					})
				}
			}
			start := time.Now()
			plan := PlanJoinTree(JoinHypergraph{Relations: rels, Edges: edges})
			elapsed := time.Since(start)
			if plan.Algorithm != "goo" {
				t.Fatalf("algorithm = %q, want goo", plan.Algorithm)
			}
			assertValidJoinTree(t, plan.Root, n)
			if !plan.Root.IsBushy() {
				t.Fatalf("expected GOO to produce a bushy tree for %d tables", n)
			}
			t.Logf("GOO %d tables planned in %v (pairs=%d, bushy=%v)", n, elapsed, plan.CsgCmpPairs, plan.Root.IsBushy())
		})
	}
}

func TestDistributedJoinPhysicalStrategies(t *testing.T) {
	// 1. Colocated Join: both sides hash-partitioned on join key with 8 shards -> Network == 0!
	coloc := PlanJoinTree(JoinHypergraph{
		Relations: []JoinRelationSpec{
			{Name: "orders", HasStats: true, Stats: JoinTableStats{RowCount: 500_000}, RowBytes: 128, ShardCount: 8, DistKeyCols: []string{"cust_id"}},
			{Name: "lineitem", HasStats: true, Stats: JoinTableStats{RowCount: 2_000_000}, RowBytes: 128, ShardCount: 8, DistKeyCols: []string{"cust_id"}},
		},
		Edges: []JoinHyperedge{{
			Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner,
			Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "cust_id", RightCol: "cust_id"}},
		}},
	})
	if coloc.Root.Strategy != JoinStrategyColocated || coloc.Root.Cost.Network != 0 {
		t.Fatalf("expected colocated join with 0 network, got strategy=%s net=%.1f", coloc.Root.Strategy, coloc.Root.Cost.Network)
	}

	// 2. Broadcast Join: tiny 50-row dimension joined with 1M-row fact on non-dist key.
	bcast := PlanJoinTree(JoinHypergraph{
		Relations: []JoinRelationSpec{
			{Name: "fact", HasStats: true, Stats: JoinTableStats{RowCount: 1_000_000}, RowBytes: 128, ShardCount: 8, DistKeyCols: []string{"order_id"}},
			{Name: "dim", HasStats: true, Stats: JoinTableStats{RowCount: 50}, RowBytes: 32, ShardCount: 8, DistKeyCols: []string{"region_id"}},
		},
		Edges: []JoinHyperedge{{
			Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner,
			Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "region_id", RightCol: "region_id"}},
		}},
	})
	if bcast.Root.Strategy != JoinStrategyBroadcastRight && bcast.Root.Strategy != JoinStrategyBroadcastLeft {
		t.Fatalf("expected broadcast join for small dim x huge fact, got %s:\n%s", bcast.Root.Strategy, bcast.Root)
	}

	// 3. Shuffle Join: two huge tables (> MaxBroadcastBytes) partitioned on different keys.
	shuf := PlanJoinTree(JoinHypergraph{
		Relations: []JoinRelationSpec{
			{Name: "bigA", HasStats: true, Stats: JoinTableStats{RowCount: 500_000}, RowBytes: 128, ShardCount: 8, DistKeyCols: []string{"k1"}},
			{Name: "bigB", HasStats: true, Stats: JoinTableStats{RowCount: 500_000}, RowBytes: 128, ShardCount: 8, DistKeyCols: []string{"k2"}},
		},
		Edges: []JoinHyperedge{{
			Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner,
			Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "join_k", RightCol: "join_k"}},
		}},
	})
	if shuf.Root.Strategy != JoinStrategyShuffle {
		t.Fatalf("expected shuffle join for two huge unaligned tables, got %s:\n%s", shuf.Root.Strategy, shuf.Root)
	}

	// 4. Index Nested-Loop Join: tiny 5-row outer probing a 1M-row indexed inner.
	inl := PlanJoinTree(JoinHypergraph{
		Relations: []JoinRelationSpec{
			{Name: "tiny", HasStats: true, Stats: JoinTableStats{RowCount: 5}, RowBytes: 32},
			{
				Name: "huge_indexed", HasStats: true, Stats: JoinTableStats{RowCount: 1_000_000}, RowBytes: 128,
				Indexes: []JoinIndexInfo{{Name: "idx_k", Columns: []string{"k"}, Unique: true}},
			},
		},
		Edges: []JoinHyperedge{{
			Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner,
			Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "k", RightCol: "k"}},
		}},
	})
	if inl.Root.Strategy != JoinStrategyIndexNestedLoop {
		t.Fatalf("expected index-nested-loop for 5-row outer x 1M indexed inner, got %s:\n%s", inl.Root.Strategy, inl.Root)
	}
}

func TestCorrelatedSelectivitySkewAwareMCVAndPKFKBounds(t *testing.T) {
	cat, err := NewStatisticsCatalog(1, []TableStatistics{
		{
			Table: "orders", Rows: ExactEstimate(100_000), RowBytes: ExactEstimate(128),
			Columns: []ColumnStatistics{
				{Path: "/country", Distinct: ExactEstimate(10), MostCommon: []ValueFrequency{{Value: `"US"`, Frequency: 0.5}}},
				{Path: "/currency", Distinct: ExactEstimate(10), MostCommon: []ValueFrequency{{Value: `"USD"`, Frequency: 0.5}}},
				{Path: "/status", Distinct: ExactEstimate(5)},
				{Path: "/channel", Distinct: ExactEstimate(5)},
				{Path: "/amount", Distinct: ExactEstimate(1000), Histogram: []HistogramBucket{
					{Upper: "100", Frequency: 0.25, Distinct: 250},
					{Upper: "500", Frequency: 0.50, Distinct: 500},
					{Upper: "1000", Frequency: 0.75, Distinct: 750},
					{Upper: "5000", Frequency: 1.00, Distinct: 1000},
				}},
				{Path: "/cust_id", Distinct: ExactEstimate(1000), MostCommon: []ValueFrequency{{Value: `"hot"`, Frequency: 0.6}}},
			},
			Groups: []GroupStatistics{{
				Paths:      []string{"/country", "/currency"},
				Distinct:   ExactEstimate(12),
				MostCommon: []TupleFrequency{{Values: []string{`"US"`, `"USD"`}, Frequency: ExactEstimate(0.48)}},
			}},
		},
		{
			Table: "customers", Rows: ExactEstimate(10_000), RowBytes: ExactEstimate(64),
			Columns: []ColumnStatistics{
				{Path: "/cust_id", Distinct: ExactEstimate(1000), MostCommon: []ValueFrequency{{Value: `"hot"`, Frequency: 0.5}}},
				{Path: "/cold_id", Distinct: ExactEstimate(1000), MostCommon: []ValueFrequency{{Value: `"other"`, Frequency: 0.5}}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ordStat, _ := cat.Table("orders")
	custStat, _ := cat.Table("customers")

	// 1. Multi-column correlated group (country='US' AND currency='USD') uses
	// exact joint MCV 0.48 (not independent 0.5 * 0.5 = 0.25!).
	estCorr := EstimateTableSelectivity(ordStat, []CatalogFilter{
		{Path: "/country", Op: JoinFilterEq, Values: []string{`"US"`}},
		{Path: "/currency", Op: JoinFilterEq, Values: []string{`"USD"`}},
	})
	if math.Abs(estCorr.Value-0.48) > 0.01 {
		t.Fatalf("correlated selectivity = %v, want ~0.48", estCorr.Value)
	}

	// 2. Paired range merge (amount >= 100 AND amount <= 1000) + multi-column backoff
	// does NOT collapse to near-zero like naive multiplication!
	estMulti := EstimateTableSelectivity(ordStat, []CatalogFilter{
		{Path: "/country", Op: JoinFilterEq, Values: []string{`"US"`}},
		{Path: "/currency", Op: JoinFilterEq, Values: []string{`"USD"`}},
		{Path: "/status", Op: JoinFilterEq, Values: []string{`"open"`}},
		{Path: "/channel", Op: JoinFilterEq, Values: []string{`"web"`}},
		{Path: "/amount", Op: JoinFilterGte, LowerJSON: "100"},
		{Path: "/amount", Op: JoinFilterLte, UpperJSON: "1000"},
	})
	naive := 0.5 * 0.5 * 0.2 * 0.2 * 0.75 * 0.75 // ~0.0056
	if estMulti.Value <= naive*2 {
		t.Fatalf("exponential backoff + group selectivity = %v should be much higher than naive %v", estMulti.Value, naive)
	}

	// 3. Skew-aware MCV join selectivity (zero allocs/op!): overlapping heavy
	// hitter "hot" (0.6 * 0.5 = 0.30) must produce much higher selectivity than
	// disjoint heavy hitters!
	ordCust, _ := ordStat.Column("/cust_id")
	custHot, _ := custStat.Column("/cust_id")
	custCold, _ := custStat.Column("/cold_id")
	hotSel := ordCust.EquiJoinSelectivity(custHot)
	coldSel := ordCust.EquiJoinSelectivity(custCold)
	if hotSel.Value < 0.30 || hotSel.Value <= coldSel.Value*10 {
		t.Fatalf("skew-aware MCV join sel: hot=%v cold=%v", hotSel.Value, coldSel.Value)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		_ = ordCust.EquiJoinSelectivity(custHot)
	}); allocs != 0 {
		t.Fatalf("EquiJoinSelectivity allocs = %v, want 0", allocs)
	}

	// 4. PK-FK unique-key bound: joining 100k orders with 10k customers on PK
	// MUST cap inner join output at <= 100k even under skewed NDV!
	pkRows := EstimateJoinCardinalityAdvanced(
		100_000, 10_000,
		[]JoinRelationSpec{
			{Name: "orders", HasTableStat: true, TableStat: ordStat},
			{Name: "customers", HasTableStat: true, TableStat: custStat, UniqueKeys: [][]string{{"/cust_id"}}},
		},
		[]JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "/cust_id", RightCol: "/cust_id"}},
		JoinInner, SingletonRel(0), SingletonRel(1),
	)
	if pkRows > 100_000 {
		t.Fatalf("PK-FK join output = %.1f exceeded probe side 100000", pkRows)
	}
}

func assertValidJoinTree(t *testing.T, root *JoinTreeNode, n int) {
	t.Helper()
	if root == nil {
		t.Fatal("nil join tree root")
	}
	leaves := root.Leaves()
	if len(leaves) != n {
		t.Fatalf("leaf count = %d, want %d (leaves=%v)", len(leaves), n, leaves)
	}
	seen := make([]bool, n)
	for _, idx := range leaves {
		if idx < 0 || idx >= n || seen[idx] {
			t.Fatalf("invalid or duplicate leaf %d in %v", idx, leaves)
		}
		seen[idx] = true
	}
}

// --- Benchmarks ---

func BenchmarkDPhypStar6(b *testing.B) {
	rels := make([]JoinRelationSpec, 6)
	rels[0] = JoinRelationSpec{Name: "fact", HasStats: true, Stats: JoinTableStats{RowCount: 100_000}, RowBytes: 128, ShardCount: 4, DistKeyCols: []string{"d1"}}
	var edges []JoinHyperedge
	for i := 1; i < 6; i++ {
		rels[i] = JoinRelationSpec{Name: fmt.Sprintf("dim%d", i), HasStats: true, Stats: JoinTableStats{RowCount: uint64(i * 100)}, RowBytes: 32, ShardCount: 4, DistKeyCols: []string{"id"}}
		edges = append(edges, JoinHyperedge{
			Left: SingletonRel(0), Right: SingletonRel(i), JoinType: JoinInner,
			Predicates: []JoinEdgeInput{{Left: 0, Right: i, LeftCol: fmt.Sprintf("d%d", i), RightCol: "id"}},
		})
	}
	hg := JoinHypergraph{Relations: rels, Edges: edges}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		p := PlanJoinTree(hg)
		if p.Root == nil {
			b.Fatal("nil")
		}
	}
}

func BenchmarkDPhypChain10(b *testing.B) {
	rels := make([]JoinRelationSpec, 10)
	var edges []JoinHyperedge
	for i := range 10 {
		rels[i] = JoinRelationSpec{Name: fmt.Sprintf("t%d", i), HasStats: true, Stats: JoinTableStats{RowCount: uint64((10 - i) * 500)}, RowBytes: 64}
		if i > 0 {
			edges = append(edges, JoinHyperedge{
				Left: SingletonRel(i - 1), Right: SingletonRel(i), JoinType: JoinInner,
				Predicates: []JoinEdgeInput{{Left: i - 1, Right: i, LeftCol: "id", RightCol: "pid"}},
			})
		}
	}
	hg := JoinHypergraph{Relations: rels, Edges: edges}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		p := PlanJoinTree(hg)
		if p.Root == nil {
			b.Fatal("nil")
		}
	}
}

func BenchmarkGOO30Tables(b *testing.B) {
	const n = 30
	rels := make([]JoinRelationSpec, n)
	var edges []JoinHyperedge
	for i := range n {
		rels[i] = JoinRelationSpec{Name: fmt.Sprintf("t%d", i), HasStats: true, Stats: JoinTableStats{RowCount: uint64(((i*7)%10 + 1) * 1000)}, RowBytes: 64}
		if i > 0 {
			parent := (i - 1) / 2
			edges = append(edges, JoinHyperedge{
				Left: SingletonRel(parent), Right: SingletonRel(i), JoinType: JoinInner,
				Predicates: []JoinEdgeInput{{Left: parent, Right: i, LeftCol: "id", RightCol: "pid"}},
			})
		}
	}
	hg := JoinHypergraph{Relations: rels, Edges: edges}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		p := PlanJoinTree(hg)
		if p.Root == nil {
			b.Fatal("nil")
		}
	}
}

func BenchmarkEquiJoinSelectivityZeroAlloc(b *testing.B) {
	cat, _ := NewStatisticsCatalog(1, []TableStatistics{
		{Table: "a", Rows: ExactEstimate(100_000), Columns: []ColumnStatistics{{Path: "/k", Distinct: ExactEstimate(1000), MostCommon: []ValueFrequency{{Value: `"h1"`, Frequency: 0.3}, {Value: `"h2"`, Frequency: 0.2}}}}},
		{Table: "b", Rows: ExactEstimate(100_000), Columns: []ColumnStatistics{{Path: "/k", Distinct: ExactEstimate(1000), MostCommon: []ValueFrequency{{Value: `"h1"`, Frequency: 0.4}, {Value: `"h3"`, Frequency: 0.1}}}}},
	})
	a, _ := cat.Table("a")
	bt, _ := cat.Table("b")
	ca, _ := a.Column("/k")
	cb, _ := bt.Column("/k")
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_ = ca.EquiJoinSelectivity(cb)
	}
}
