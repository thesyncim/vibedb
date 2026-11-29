package planner

import (
	"reflect"
	"testing"
)

func TestPlanInnerJoinOrderTieBreaksAuthoredOrder(t *testing.T) {
	in := JoinOrderInput{
		Relations: []JoinRelationInput{
			{Name: "a", HasStats: false},
			{Name: "b", HasStats: false},
			{Name: "c", HasStats: false},
		},
		Edges: []JoinEdgeInput{
			{Left: 0, Right: 1, LeftCol: "id", RightCol: "a_id"},
			{Left: 1, Right: 2, LeftCol: "id", RightCol: "b_id"},
		},
	}
	plan := PlanInnerJoinOrder(in)
	want := []int{0, 1, 2}
	if !reflect.DeepEqual(plan.Order, want) {
		t.Fatalf("order = %v, want authored %v", plan.Order, want)
	}
	if plan.Reordered {
		t.Fatal("expected Reordered=false when stats are equal/absent")
	}
}

func TestPlanInnerJoinOrderTPCHQ11Chain(t *testing.T) {
	// partsupp (80000) JOIN supplier (1000) JOIN nation (25, WHERE n_name='GERMANY')
	// Optimal order joins nation + supplier first, then partsupp.
	in := JoinOrderInput{
		Relations: []JoinRelationInput{
			{
				Name:     "partsupp",
				HasStats: true,
				Stats: JoinTableStats{
					RowCount: 80000,
					Analyzed: true,
					Columns: []JoinColumnStats{
						{Name: "ps_suppkey", NonNullCount: 80000, DistinctEstimate: 1000},
					},
				},
			},
			{
				Name:     "supplier",
				HasStats: true,
				Stats: JoinTableStats{
					RowCount: 1000,
					Analyzed: true,
					Columns: []JoinColumnStats{
						{Name: "s_nationkey", NonNullCount: 1000, DistinctEstimate: 25},
						{Name: "s_suppkey", NonNullCount: 1000, DistinctEstimate: 1000},
					},
				},
			},
			{
				Name:     "nation",
				HasStats: true,
				Stats: JoinTableStats{
					RowCount: 25,
					Analyzed: true,
					Columns: []JoinColumnStats{
						{Name: "n_name", NonNullCount: 25, DistinctEstimate: 25},
						{Name: "n_nationkey", NonNullCount: 25, DistinctEstimate: 25},
					},
				},
				Filters: []JoinFilterHint{
					{Column: "n_name", Op: JoinFilterEq},
				},
			},
		},
		Edges: []JoinEdgeInput{
			{Left: 0, Right: 1, LeftCol: "ps_suppkey", RightCol: "s_suppkey"},
			{Left: 1, Right: 2, LeftCol: "s_nationkey", RightCol: "n_nationkey"},
		},
	}

	plan := PlanInnerJoinOrder(in)
	if !plan.Reordered {
		t.Fatalf("expected partsupp-first chain to be reordered, got %v", plan.Order)
	}
	// Last relation MUST be partsupp (index 0) so the 80k table is joined after
	// nation x supplier reduces to ~40 rows.
	if plan.Order[2] != 0 {
		t.Fatalf("expected partsupp (0) last, got order %v (cost=%.1f, rows=%.1f)",
			plan.Order, plan.EstimatedCost, plan.EstimatedRows)
	}
	// On the final step joining ~40 rows with 80000 rows, buildRight must be false
	// (build on the small 40-row left intermediate, probe with 80k partsupp).
	if plan.BuildRight[1] {
		t.Fatalf("expected final stage to build on small left intermediate, got BuildRight=%v", plan.BuildRight)
	}
}

func TestPlanInnerJoinOrderTwoWayBuildSide(t *testing.T) {
	// small (50) INNER JOIN big (50000): BuildRight[0] should be false
	// indicating left (small) is the smaller build side.
	smallFirst := JoinOrderInput{
		Relations: []JoinRelationInput{
			{Name: "small", HasStats: true, Stats: JoinTableStats{RowCount: 50}},
			{Name: "big", HasStats: true, Stats: JoinTableStats{RowCount: 50000}},
		},
		Edges: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "id", RightCol: "small_id"}},
	}
	p1 := PlanInnerJoinOrder(smallFirst)
	if p1.BuildRight[0] {
		t.Fatalf("small JOIN big: BuildRight[0] = true, want false (build on small)")
	}

	// big (50000) INNER JOIN small (50): BuildRight[0] should be true
	// indicating right (small) is already the smaller build side.
	bigFirst := JoinOrderInput{
		Relations: []JoinRelationInput{
			{Name: "big", HasStats: true, Stats: JoinTableStats{RowCount: 50000}},
			{Name: "small", HasStats: true, Stats: JoinTableStats{RowCount: 50}},
		},
		Edges: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "small_id", RightCol: "id"}},
	}
	p2 := PlanInnerJoinOrder(bigFirst)
	if !p2.BuildRight[0] {
		t.Fatalf("big JOIN small: BuildRight[0] = false, want true (build on small)")
	}
}

func TestPlanInnerJoinOrderTPCHQ05SixWay(t *testing.T) {
	// Authored order: customer(1500), orders(15000), lineitem(60000), supplier(100), nation(25), region(5)
	// With WHERE r_name = 'ASIA' and o_orderdate BETWEEN '1994-01-01' AND '1995-01-01'.
	in := JoinOrderInput{
		Relations: []JoinRelationInput{
			{
				Name: "customer", HasStats: true,
				Stats: JoinTableStats{
					RowCount: 1500, Analyzed: true,
					Columns: []JoinColumnStats{
						{Name: "c_custkey", NonNullCount: 1500, DistinctEstimate: 1500},
						{Name: "c_nationkey", NonNullCount: 1500, DistinctEstimate: 25},
					},
				},
			},
			{
				Name: "orders", HasStats: true,
				Stats: JoinTableStats{
					RowCount: 15000, Analyzed: true,
					Columns: []JoinColumnStats{
						{Name: "o_custkey", NonNullCount: 15000, DistinctEstimate: 1000},
						{Name: "o_orderdate", NonNullCount: 15000, DistinctEstimate: 2400, MinJSON: `"1992-01-01"`, MaxJSON: `"1998-08-02"`},
						{Name: "o_orderkey", NonNullCount: 15000, DistinctEstimate: 15000},
					},
				},
				Filters: []JoinFilterHint{
					{Column: "o_orderdate", Op: JoinFilterGte, LowerJSON: `"1994-01-01"`},
					{Column: "o_orderdate", Op: JoinFilterLt, UpperJSON: `"1995-01-01"`},
				},
			},
			{
				Name: "lineitem", HasStats: true,
				Stats: JoinTableStats{
					RowCount: 60000, Analyzed: true,
					Columns: []JoinColumnStats{
						{Name: "l_orderkey", NonNullCount: 60000, DistinctEstimate: 15000},
						{Name: "l_suppkey", NonNullCount: 60000, DistinctEstimate: 100},
					},
				},
			},
			{
				Name: "supplier", HasStats: true,
				Stats: JoinTableStats{
					RowCount: 100, Analyzed: true,
					Columns: []JoinColumnStats{
						{Name: "s_nationkey", NonNullCount: 100, DistinctEstimate: 25},
						{Name: "s_suppkey", NonNullCount: 100, DistinctEstimate: 100},
					},
				},
			},
			{
				Name: "nation", HasStats: true,
				Stats: JoinTableStats{
					RowCount: 25, Analyzed: true,
					Columns: []JoinColumnStats{
						{Name: "n_nationkey", NonNullCount: 25, DistinctEstimate: 25},
						{Name: "n_regionkey", NonNullCount: 25, DistinctEstimate: 5},
					},
				},
			},
			{
				Name: "region", HasStats: true,
				Stats: JoinTableStats{
					RowCount: 5, Analyzed: true,
					Columns: []JoinColumnStats{
						{Name: "r_name", NonNullCount: 5, DistinctEstimate: 5},
						{Name: "r_regionkey", NonNullCount: 5, DistinctEstimate: 5},
					},
				},
				Filters: []JoinFilterHint{
					{Column: "r_name", Op: JoinFilterEq},
				},
			},
		},
		Edges: []JoinEdgeInput{
			{Left: 0, Right: 1, LeftCol: "c_custkey", RightCol: "o_custkey"},
			{Left: 1, Right: 2, LeftCol: "o_orderkey", RightCol: "l_orderkey"},
			{Left: 2, Right: 3, LeftCol: "l_suppkey", RightCol: "s_suppkey"},
			{Left: 0, Right: 3, LeftCol: "c_nationkey", RightCol: "s_nationkey"},
			{Left: 3, Right: 4, LeftCol: "s_nationkey", RightCol: "n_nationkey"},
			{Left: 4, Right: 5, LeftCol: "n_regionkey", RightCol: "r_regionkey"},
		},
	}

	plan := PlanInnerJoinOrder(in)
	if !plan.Reordered {
		t.Fatalf("expected Q05 6-way join to be reordered, got %v", plan.Order)
	}
	// lineitem (index 2, 60k rows) must NOT be in the first 3 positions.
	for i := 0; i < 3; i++ {
		if plan.Order[i] == 2 {
			t.Fatalf("lineitem (60k rows) placed too early in Q05 order: %v", plan.Order)
		}
	}
	// Verify valid permutation of 0..5.
	seen := make([]bool, 6)
	for _, idx := range plan.Order {
		if idx < 0 || idx >= 6 || seen[idx] {
			t.Fatalf("invalid permutation: %v", plan.Order)
		}
		seen[idx] = true
	}
}

func TestPlanInnerJoinOrderGreedyLargeGraph(t *testing.T) {
	// 12 relations (> dpJoinOrderMaxRelations) triggers greedy path.
	n := 12
	rels := make([]JoinRelationInput, n)
	edges := make([]JoinEdgeInput, n-1)
	for i := 0; i < n; i++ {
		rels[i] = JoinRelationInput{
			Name:     "t",
			HasStats: true,
			Stats:    JoinTableStats{RowCount: uint64((n - i) * 1000)},
		}
		if i > 0 {
			edges[i-1] = JoinEdgeInput{Left: i - 1, Right: i, LeftCol: "id", RightCol: "pid"}
		}
	}
	plan := PlanInnerJoinOrder(JoinOrderInput{Relations: rels, Edges: edges})
	if len(plan.Order) != n || len(plan.BuildRight) != n-1 {
		t.Fatalf("unexpected plan shape: len(Order)=%d, len(BuildRight)=%d", len(plan.Order), len(plan.BuildRight))
	}
	// Smallest relation (index 11) should be first.
	if plan.Order[0] != n-1 {
		t.Fatalf("expected smallest relation %d first, got %v", n-1, plan.Order)
	}
}

func TestBuildJoinTableStatsFromCatalog(t *testing.T) {
	cat, err := NewStatisticsCatalog(1, []TableStatistics{
		{
			Table: "orders",
			Rows:  ExactEstimate(5000),
			Columns: []ColumnStatistics{
				{
					Path:         "o_custkey",
					Distinct:     ExactEstimate(1000),
					NullFraction: 0.1,
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ts, ok := cat.Table("orders")
	if !ok {
		t.Fatal("missing orders table in catalog")
	}
	jts := BuildJoinTableStatsFromCatalog(ts, []string{"o_custkey"})
	if jts.RowCount != 5000 || !jts.Analyzed {
		t.Fatalf("unexpected table stats: %+v", jts)
	}
	cs, ok := jts.Column("o_custkey")
	if !ok || cs.DistinctEstimate != 1000 || cs.NullCount != 500 || cs.NonNullCount != 4500 {
		t.Fatalf("unexpected column stats: %+v (ok=%v)", cs, ok)
	}
}
