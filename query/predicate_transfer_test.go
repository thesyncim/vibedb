package query

import (
	"math"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func makeChainRelations(nFact, nDim, hotRange, coldRange int, seed int64) []PTColumnarRelation {
	rng := rand.New(rand.NewSource(seed))
	// Only keys in [0, hotRange) survive all 4 tables; cold keys are unique to
	// each table's local range so Predicate Transfer strips them before joining.
	r0 := make([]int64, nFact)
	r1L := make([]int64, nDim)
	r1R := make([]int64, nDim)
	r2L := make([]int64, nDim)
	r2R := make([]int64, nDim)
	r3 := make([]int64, nFact)

	for i := range nFact {
		if i%50 == 0 {
			r0[i] = int64(rng.Intn(hotRange))
		} else {
			r0[i] = int64(hotRange + rng.Intn(coldRange))
		}
	}
	for i := range nDim {
		if i%20 == 0 {
			r1L[i] = int64(rng.Intn(hotRange))
			r1R[i] = int64(rng.Intn(hotRange))
		} else {
			// Matches R0's cold keys (creates huge R0⋈R1 blowup!) but fails R2/R3.
			r1L[i] = int64(hotRange + rng.Intn(coldRange))
			r1R[i] = int64(hotRange + coldRange + rng.Intn(coldRange))
		}
	}
	for i := range nDim {
		if i%20 == 0 {
			r2L[i] = int64(rng.Intn(hotRange))
			r2R[i] = int64(rng.Intn(hotRange))
		} else {
			r2L[i] = int64(hotRange + 2*coldRange + rng.Intn(coldRange))
			r2R[i] = int64(hotRange + 3*coldRange + rng.Intn(coldRange))
		}
	}
	for i := range nFact {
		if i%50 == 0 {
			r3[i] = int64(rng.Intn(hotRange))
		} else {
			r3[i] = int64(hotRange + 4*coldRange + rng.Intn(coldRange))
		}
	}
	return []PTColumnarRelation{
		{Cols: [][]int64{r0}, RowCount: nFact},
		{Cols: [][]int64{r1L, r1R}, RowCount: nDim},
		{Cols: [][]int64{r2L, r2R}, RowCount: nDim},
		{Cols: [][]int64{r3}, RowCount: nFact},
	}
}

func makeStarRelations(nFact, nDim, matchKeys, missRange int, seed int64) ([]PTColumnarRelation, []PTJoinEdge) {
	rng := rand.New(rand.NewSource(seed))
	fk0 := make([]int64, nFact)
	fk1 := make([]int64, nFact)
	fk2 := make([]int64, nFact)
	for i := range nFact {
		if i%100 == 0 {
			fk0[i] = int64(rng.Intn(matchKeys))
			fk1[i] = int64(rng.Intn(matchKeys))
			fk2[i] = int64(rng.Intn(matchKeys))
		} else {
			fk0[i] = int64(rng.Intn(missRange))
			fk1[i] = int64(rng.Intn(missRange))
			fk2[i] = int64(rng.Intn(missRange))
		}
	}
	d0 := make([]int64, nDim)
	d1 := make([]int64, nDim)
	d2 := make([]int64, nDim)
	for i := range nDim {
		d0[i] = int64(i % matchKeys)
		d1[i] = int64(i % matchKeys)
		d2[i] = int64(i % matchKeys)
	}
	rels := []PTColumnarRelation{
		{Cols: [][]int64{fk0, fk1, fk2}, RowCount: nFact},
		{Cols: [][]int64{d0}, RowCount: nDim},
		{Cols: [][]int64{d1}, RowCount: nDim},
		{Cols: [][]int64{d2}, RowCount: nDim},
	}
	edges := []PTJoinEdge{
		{LeftRel: 0, LeftCol: 0, RightRel: 1, RightCol: 0},
		{LeftRel: 0, LeftCol: 1, RightRel: 2, RightCol: 0},
		{LeftRel: 0, LeftCol: 2, RightRel: 3, RightCol: 0},
	}
	return rels, edges
}

func TestPredicateTransferExactParityAndNoFalseNegatives(t *testing.T) {
	t.Run("4-way-chain-matches-naive", func(t *testing.T) {
		rels := makeChainRelations(4000, 1000, 16, 40, 42)
		var scratch PTChainJoinScratch
		mNaive, intNaive, err := ExecuteChainJoinCounts(rels, false, &scratch)
		if err != nil {
			t.Fatal(err)
		}
		mPT, intPT, err := ExecuteChainJoinCounts(rels, true, &scratch)
		if err != nil {
			t.Fatal(err)
		}
		if mPT != mNaive {
			t.Fatalf("chain join matches mismatch: PT=%d naive=%d", mPT, mNaive)
		}
		if intPT >= intNaive {
			t.Fatalf("expected PT to cut intermediate rows: PT=%d naive=%d", intPT, intNaive)
		}
		t.Logf("4-way chain: matches=%d intermediate naive=%d -> PT=%d (%.1fx reduction)",
			mPT, intNaive, intPT, float64(intNaive)/float64(max(intPT, uint64(1))))
	})

	t.Run("4-way-star-superset-guarantee", func(t *testing.T) {
		rels, edges := makeStarRelations(10000, 200, 20, 10000, 7)
		var s PredicateTransferScratch
		stats, err := PredicateTransfer(rels, edges, 0, &s)
		if err != nil {
			t.Fatal(err)
		}
		// Compute exact matching fact rows.
		d0 := make(map[int64]bool, 20)
		d1 := make(map[int64]bool, 20)
		d2 := make(map[int64]bool, 20)
		for _, v := range rels[1].Cols[0] {
			d0[v] = true
		}
		for _, v := range rels[2].Cols[0] {
			d1[v] = true
		}
		for _, v := range rels[3].Cols[0] {
			d2[v] = true
		}
		surviving := make(map[uint32]bool, len(s.ActiveRows(0)))
		for _, r := range s.ActiveRows(0) {
			surviving[r] = true
		}
		exact := 0
		for i := range rels[0].RowCount {
			if d0[rels[0].Cols[0][i]] && d1[rels[0].Cols[1][i]] && d2[rels[0].Cols[2][i]] {
				exact++
				if !surviving[uint32(i)] {
					t.Fatalf("false negative: fact row %d dropped", i)
				}
			}
		}
		if stats.FilteredRows == 0 {
			t.Fatalf("expected PredicateTransfer to filter rows: %+v", stats)
		}
		t.Logf("4-way star: input=%d surviving=%d filtered=%d exactFact=%d",
			stats.InputRows, stats.SurvivingRows, stats.FilteredRows, exact)
	})

	t.Run("empty-relation-and-boundary-keys", func(t *testing.T) {
		rels := []PTColumnarRelation{
			{Cols: [][]int64{{math.MinInt64, 0, math.MaxInt64}}, RowCount: 3},
			{Cols: [][]int64{{}}, RowCount: 0},
		}
		edges := []PTJoinEdge{{LeftRel: 0, LeftCol: 0, RightRel: 1, RightCol: 0}}
		var s PredicateTransferScratch
		stats, err := PredicateTransfer(rels, edges, 0, &s)
		if err != nil {
			t.Fatal(err)
		}
		if stats.SurvivingRows != 0 {
			t.Fatalf("expected 0 surviving rows, got %d", stats.SurvivingRows)
		}
	})

	t.Run("self-edge-and-disconnected", func(t *testing.T) {
		rels := []PTColumnarRelation{
			{Cols: [][]int64{{1, 2, 3}, {1, 9, 3}}, RowCount: 3},
			{Cols: [][]int64{{3, 99}}, RowCount: 2},
			{Cols: [][]int64{{42, 43}}, RowCount: 2},
		}
		edges := []PTJoinEdge{
			{LeftRel: 0, LeftCol: 0, RightRel: 0, RightCol: 1},
			{LeftRel: 0, LeftCol: 0, RightRel: 1, RightCol: 0},
		}
		var s PredicateTransferScratch
		if _, err := PredicateTransfer(rels, edges, 0, &s); err != nil {
			t.Fatal(err)
		}
		// Relation 2 is disconnected and must remain untouched.
		if len(s.ActiveRows(2)) != 2 {
			t.Fatalf("disconnected rel2 rows=%d want=2", len(s.ActiveRows(2)))
		}
	})
}

func TestPredicateTransferZeroAllocsWarm(t *testing.T) {
	rels := makeChainRelations(1024, 256, 16, 64, 99)
	edges := []PTJoinEdge{
		{LeftRel: 0, LeftCol: 0, RightRel: 1, RightCol: 0},
		{LeftRel: 1, LeftCol: 1, RightRel: 2, RightCol: 0},
		{LeftRel: 2, LeftCol: 1, RightRel: 3, RightCol: 0},
	}
	var ptScratch PredicateTransferScratch
	if _, err := PredicateTransfer(rels, edges, 3, &ptScratch); err != nil {
		t.Fatal(err)
	}
	if allocs := alloctest.PerRun(50, func() {
		if _, err := PredicateTransfer(rels, edges, 3, &ptScratch); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("PredicateTransfer warm allocs=%v want=0", allocs)
	}

	var chainScratch PTChainJoinScratch
	if _, _, err := ExecuteChainJoinCounts(rels, true, &chainScratch); err != nil {
		t.Fatal(err)
	}
	if allocs := alloctest.PerRun(50, func() {
		if _, _, err := ExecuteChainJoinCounts(rels, true, &chainScratch); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("ExecuteChainJoinCounts(PT) warm allocs=%v want=0", allocs)
	}
}

func BenchmarkPredicateTransferChain4Way(b *testing.B) {
	rels := makeChainRelations(16384, 4096, 16, 64, 12345)
	for _, tc := range []struct {
		name string
		pt   bool
	}{
		{"naive_binary_hash", false},
		{"predicate_transfer", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var scratch PTChainJoinScratch
			matches, intermed, err := ExecuteChainJoinCounts(rels, tc.pt, &scratch)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				m, im, err := ExecuteChainJoinCounts(rels, tc.pt, &scratch)
				if err != nil || m != matches {
					b.Fatalf("unexpected result m=%d err=%v", m, err)
				}
				intermed = im
			}
			b.ReportMetric(float64(intermed), "intermed/op")
			b.ReportMetric(float64(matches), "rows/op")
		})
	}
}

func BenchmarkPredicateTransferStar4Way(b *testing.B) {
	rels, edges := makeStarRelations(32768, 512, 32, 32768, 67890)
	var scratch PredicateTransferScratch
	stats, err := PredicateTransfer(rels, edges, 0, &scratch)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		st, err := PredicateTransfer(rels, edges, 0, &scratch)
		if err != nil {
			b.Fatal(err)
		}
		stats = st
	}
	b.ReportMetric(float64(stats.FilteredRows), "filtered/op")
	b.ReportMetric(float64(stats.SurvivingRows), "surviving/op")
}
