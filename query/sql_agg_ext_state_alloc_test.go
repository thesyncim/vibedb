package query

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
)

func TestExtAggGroupedStateWarmZeroAlloc(t *testing.T) {
	const groups = 512
	// Interleave groups. Even groups see two distinct values, odd groups
	// three, and SUM must include every duplicate in both cases.
	docs := make([]string, 0, 4*groups)
	for pass := range 4 {
		for g := range groups {
			delta := [...]int{0, 1, 1, 1 + g%2}[pass]
			docs = append(docs, fmt.Sprintf(`{"g":%d,"v":%d}`, g, g+delta))
		}
	}
	src := FromSegment(buildTestSegment(t, docs))
	stmt, err := PrepareStatement("SELECT g, COUNT(DISTINCT v), SUM(v) FROM t GROUP BY g ORDER BY g")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	e := Exec{Options: ExecOptions{Workers: 1}}
	defer e.Release()
	run := func() {
		cur, err := stmt.RunInto(&e, src, nil)
		if err != nil {
			t.Fatal(err)
		}
		for g := range int64(groups) {
			if !cur.Next() {
				t.Fatalf("missing group %d", g)
			}
			id, idOK := cur.Cell(0).Int64()
			n, nOK := cur.Cell(1).Int64()
			sum, sumOK := cur.Cell(2).Int64()
			if !idOK || id != g || !nOK || n != 2+g%2 || !sumOK || sum != 4*g+3+g%2 {
				t.Fatalf("group %d got id=%d count=%d sum=%d", g, id, n, sum)
			}
		}
		if cur.Next() {
			t.Fatal("unexpected extra group")
		}
	}
	run()
	if got := alloctest.PerRun(10, run); got != 0 {
		t.Errorf("warm grouped aggregates allocated %v times per run", got)
	}
	e.Options.IntermediateBytes = 512 << 10
	run()
}
