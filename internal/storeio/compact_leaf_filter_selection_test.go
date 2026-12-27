package storeio

import (
	"fmt"
	"math"
	"testing"
)

func TestLateMatSelectionScratchReuse(t *testing.T) {
	// Match across two 256-row boundaries and a short last chunk. The OR
	// terms overlap, and the same column is filtered, projected and summed.
	q := &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("absent"), Op: LeafPredEqInt, Negate: true},
			{Key: []byte("kind"), Op: LeafPredEqString, Str: []byte("evt")},
			{Key: []byte("id"), Op: LeafPredRangeInt, IntLo: 1254, IntHi: 1515},
		},
		OrPreds: []LeafPredicate{
			{Key: []byte("absent"), Op: LeafPredIsMissing, Negate: true},
			{Key: []byte("id"), Op: LeafPredRangeInt, IntLo: 1254, IntHi: 1257},
			{Key: []byte("id"), Op: LeafPredEqInt, IntLo: 1256},
			{Key: []byte("id"), Op: LeafPredEqInt, IntLo: 1512},
			{Key: []byte("id"), Op: LeafPredEqInt, IntLo: 1514},
		},
		Project: [][]byte{[]byte("kind"), []byte("id"), []byte("absent")},
	}
	specs := []LeafAggSpec{{Op: LeafAggCountStar}, {Op: LeafAggSumInt, Key: []byte("id")}}
	var sc LateMatScratch
	var gs GroupByScratch
	defer gs.Close()
	for _, first := range []int{1000, 1256, 1000} {
		records := make([]CommonPrimaryLeafRecord, 515)
		for i := range records {
			records[i].Key = fmt.Appendf(nil, "k%04d", i)
			records[i].Value.Inline = fmt.Appendf(nil, `{"f":%d,"id":%d,"kind":"evt"}`, i%2, first+i)
		}
		view := compactProjectionTestView(t, records)
		if view.hasUnion || view.shapeCount != 1 {
			t.Fatal("expected a single standard shape")
		}
		wantCount, wantSum := 4, int64(1255+1256+1512+1514)
		if first == 1256 {
			wantCount--
			wantSum -= 1255
		}
		var acc [2]LeafAggAcc
		m, ok, err := view.ExecuteLateMatAgg(q, specs, acc[:], &sc)
		if err != nil || !ok || m != wantCount || acc[0].Count != int64(m) || acc[1].IntVal != wantSum {
			t.Fatalf("first %d: aggregate matched=%d ok=%v err=%v acc=%+v", first, m, ok, err, acc)
		}
		gs.Reset(len(specs))
		m, ok, err = view.ExecuteLateMatGroupBy(q, LeafGroupKey{Key: []byte("f")}, specs, &gs)
		if err != nil || !ok || m != wantCount {
			t.Fatalf("first %d: grouped matched=%d ok=%v err=%v", first, m, ok, err)
		}
		var count, sum int64
		for _, group := range gs.Finalize() {
			count += group.Aggs[0].Count
			sum += group.Aggs[1].IntVal
		}
		if count != int64(wantCount) || sum != wantSum {
			t.Fatalf("first %d: grouped count=%d sum=%d", first, count, sum)
		}
		if n := assertLateMatMatches(t, "projection", &view, q, &sc); n != wantCount {
			t.Fatalf("first %d: projected %d rows, want %d", first, n, wantCount)
		}
		// Rebind the first predicate to another column between cache hits.
		assertLateMatMatches(t, "rebind", &view, &LeafQuery{
			Preds: []LeafPredicate{{Key: []byte("f"), Op: LeafPredEqInt, IntLo: 1}},
		}, &sc)
	}
}

func TestLateMatSelectionRollback(t *testing.T) {
	view := buildLane30DFORLeaf(t, 513, 250)
	q := &LeafQuery{Preds: []LeafPredicate{{Key: []byte("f"), Op: LeafPredEqInt, IntLo: 1}}}
	specs := []LeafAggSpec{{Op: LeafAggCountStar}, {Op: LeafAggSumInt, Key: []byte("x")}}
	// Each chunk contributes 128 values in [1000, 1250). The first fits,
	// the second overflows after COUNT has already advanced.
	before := [2]LeafAggAcc{{Count: 9}, {HasValue: true, IntVal: math.MaxInt64 - 128*1250}}
	acc := before
	var sc LateMatScratch
	m, ok, err := view.ExecuteLateMatAgg(q, specs, acc[:], &sc)
	if err != nil || ok || m != 0 || acc != before {
		t.Fatalf("expected rollback, got matched=%d ok=%v err=%v acc=%+v", m, ok, err, acc)
	}
}
