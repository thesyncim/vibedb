package query

import (
	"slices"
	"testing"
)

func TestJoinOptimizePredicateTransferHook(t *testing.T) {
	_, resolve := buildJoinOptimizeTestDB(t, 200, 40, 10)

	prepare := func(q string) *Statement {
		t.Helper()
		stmt, err := PrepareStatement(q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		if err := stmt.OptimizeJoins(resolve); err != nil {
			t.Fatalf("OptimizeJoins %q: %v", q, err)
		}
		return stmt
	}

	// 2-way inner join must NOT attach a PredicateTransferPlan.
	twoWay := prepare("SELECT h.id, t.id FROM huge h INNER JOIN tiny t ON h.t_id = t.id")
	if twoWay.PredicateTransferPlan() != nil {
		t.Fatalf("expected nil PredicateTransferPlan for 2-way join")
	}

	// 3-way LEFT JOIN must NOT attach a PredicateTransferPlan.
	leftJoin := prepare("SELECT h.id, m.id, t.id FROM huge h LEFT JOIN mid m ON h.m_id = m.id LEFT JOIN tiny t ON m.t_id = t.id")
	if leftJoin.PredicateTransferPlan() != nil {
		t.Fatalf("expected nil PredicateTransferPlan for LEFT JOIN")
	}

	// 3-way inner equijoin (snowflake/chain) MUST attach a valid PredicateTransferPlan.
	threeWay := prepare("SELECT h.id, m.id, t.id FROM huge h INNER JOIN mid m ON h.m_id = m.id INNER JOIN tiny t ON m.t_id = t.id")
	pt := threeWay.PredicateTransferPlan()
	if pt == nil || pt.DAG == nil || pt.RelCount != 3 || len(pt.Edges) != 2 || !pt.Info.UsePredicateTransfer {
		t.Fatalf("unexpected 3-way PredicateTransferPlan: %+v", pt)
	}

	// Verify 0 false negatives against exact brute-force 3-way equijoin oracle.
	// Note: column indices match pt.Edges[e].LeftCol / RightCol local positions.
	maxCol := func(rel int) int {
		m := 0
		for _, e := range pt.Edges {
			if e.LeftRel == rel && e.LeftCol > m {
				m = e.LeftCol
			}
			if e.RightRel == rel && e.RightCol > m {
				m = e.RightCol
			}
		}
		return m + 1
	}
	sizes := []int{6, 5, 4}
	rels := make([][][]int64, 3)
	for r := range 3 {
		cols := make([][]int64, maxCol(r))
		for c := range cols {
			col := make([]int64, sizes[r])
			for i := range sizes[r] {
				col[i] = int64((i + r + c) % 5)
			}
			cols[c] = col
		}
		rels[r] = cols
	}
	res := pt.Apply(rels, nil)
	if res.BloomsBuilt == 0 {
		t.Fatalf("expected Bloom filters to be built: %+v", res)
	}
	for r0 := range sizes[0] {
		for r1 := range sizes[1] {
			for r2 := range sizes[2] {
				rids := [3]int{r0, r1, r2}
				match := true
				for _, e := range pt.Edges {
					if rels[e.LeftRel][e.LeftCol][rids[e.LeftRel]] != rels[e.RightRel][e.RightCol][rids[e.RightRel]] {
						match = false
						break
					}
				}
				if !match {
					continue
				}
				for r := range 3 {
					if !slices.Contains(res.LiveRows[r], int32(rids[r])) {
						t.Fatalf("false negative: rel=%d row=%d dropped for tuple=%v", r, rids[r], rids)
					}
				}
			}
		}
	}
}
