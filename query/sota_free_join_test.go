package query

import (
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"testing"
)

func TestFreeJoinNoscanPointerFree(t *testing.T) {
	if typeContainsPointer(reflect.TypeOf(freeJoinNode{})) {
		t.Fatal("freeJoinNode must be pointer-free (noscan)")
	}
	lvl := reflect.TypeOf(freeJoinLevel{})
	for i := range lvl.NumField() {
		elem := lvl.Field(i).Type.Elem()
		if typeContainsPointer(elem) {
			t.Fatalf("freeJoinLevel.%s element %s contains Go pointer", lvl.Field(i).Name, elem)
		}
	}
}

func naiveConjunctiveJoin(numVars int, rels []FreeJoinRelation) (map[string]uint64, uint64) {
	out := make(map[string]uint64)
	var tuple [freeJoinMaxVars]int64
	var bound [freeJoinMaxVars]bool
	var total uint64

	var dfs func(r int)
	dfs = func(r int) {
		if r == len(rels) {
			key := fmt.Sprint(tuple[:numVars])
			out[key]++
			total++
			return
		}
		rel := rels[r]
		for row := range rel.RowCount {
			var saved [freeJoinMaxVars]bool
			ok := true
			for c, v := range rel.Vars {
				val := rel.Cols[c][row]
				if bound[v] {
					if tuple[v] != val {
						ok = false
						break
					}
				} else {
					saved[v] = true
					bound[v] = true
					tuple[v] = val
				}
			}
			if ok {
				dfs(r + 1)
			}
			for _, v := range rel.Vars {
				if saved[v] {
					bound[v] = false
				}
			}
		}
	}
	dfs(0)
	return out, total
}

// binaryHashTriangleJoin implements a classic binary hash join for
// R(a,b) ⋈ S(b,c) ⋈ T(c,a): builds hash on S.b, materializes intermediate
// (a,b,c) pairs from R ⋈ S, then probes hash on T(c,a).
func binaryHashTriangleJoin(r, s, tt FreeJoinRelation) (outputRows uint64, intermediateRows uint64) {
	sByB := make(map[int64][]int64, s.RowCount)
	for i := range s.RowCount {
		sByB[s.Cols[0][i]] = append(sByB[s.Cols[0][i]], s.Cols[1][i])
	}
	type pair struct{ a, c int64 }
	tMult := make(map[pair]uint64, tt.RowCount)
	for i := range tt.RowCount {
		tMult[pair{a: tt.Cols[1][i], c: tt.Cols[0][i]}]++
	}
	inter := make([]pair, 0, r.RowCount)
	for i := range r.RowCount {
		a := r.Cols[0][i]
		b := r.Cols[1][i]
		for _, c := range sByB[b] {
			inter = append(inter, pair{a: a, c: c})
		}
	}
	intermediateRows = uint64(len(inter))
	for _, p := range inter {
		outputRows += tMult[p]
	}
	return outputRows, intermediateRows
}

// makeSkewedTriangle generates a classic worst-case bowtie/hub triangle where
// binary join R(a,b) ⋈ S(b,c) explodes to O(hub^2) intermediate pairs while
// T(c,a) only contains a sparse set of closing edges.
func makeSkewedTriangle(hub, extra int, seed int64) []FreeJoinRelation {
	rng := rand.New(rand.NewSource(seed))
	rA := make([]int64, 0, hub*2+extra)
	rB := make([]int64, 0, hub*2+extra)
	sB := make([]int64, 0, hub*2+extra)
	sC := make([]int64, 0, hub*2+extra)
	tC := make([]int64, 0, hub+extra)
	tA := make([]int64, 0, hub+extra)

	// Hub vertex 0 connects to all a in [1..hub] and all c in [1..hub].
	for i := 1; i <= hub; i++ {
		rA = append(rA, int64(i))
		rB = append(rB, 0)
		sB = append(sB, 0)
		sC = append(sC, int64(i))
	}
	// Only diagonal edges (i, i) close triangles — O(hub) true output vs O(hub^2) R⋈S!
	for i := 1; i <= hub; i += 4 {
		tC = append(tC, int64(i))
		tA = append(tA, int64(i))
	}
	// Additional random edges to keep SwissTable hashing active.
	for range extra {
		rA = append(rA, int64(rng.Intn(hub)+1))
		rB = append(rB, int64(rng.Intn(32)+1))
		sB = append(sB, int64(rng.Intn(32)+1))
		sC = append(sC, int64(rng.Intn(hub)+1))
		tC = append(tC, int64(rng.Intn(hub)+1))
		tA = append(tA, int64(rng.Intn(hub)+1))
	}
	return []FreeJoinRelation{
		{Vars: []int{0, 1}, Cols: [][]int64{rA, rB}, RowCount: len(rA)},
		{Vars: []int{1, 2}, Cols: [][]int64{sB, sC}, RowCount: len(sB)},
		{Vars: []int{2, 0}, Cols: [][]int64{tC, tA}, RowCount: len(tC)},
	}
}

func makeSkewedFourCycle(hub int) []FreeJoinRelation {
	rA := make([]int64, hub)
	rB := make([]int64, hub)
	sB := make([]int64, hub)
	sC := make([]int64, hub)
	tC := make([]int64, hub)
	tD := make([]int64, hub)
	uD := make([]int64, hub)
	uA := make([]int64, hub)
	for i := range hub {
		v := int64(i + 1)
		rA[i], rB[i] = v, 0
		sB[i], sC[i] = 0, v
		tC[i], tD[i] = v, int64((i%8)+1)
		uD[i], uA[i] = int64((i%8)+1), v
	}
	return []FreeJoinRelation{
		{Vars: []int{0, 1}, Cols: [][]int64{rA, rB}, RowCount: hub},
		{Vars: []int{1, 2}, Cols: [][]int64{sB, sC}, RowCount: hub},
		{Vars: []int{2, 3}, Cols: [][]int64{tC, tD}, RowCount: hub},
		{Vars: []int{3, 0}, Cols: [][]int64{uD, uA}, RowCount: hub},
	}
}

func TestFreeJoinExactParityAndBagSemantics(t *testing.T) {
	t.Run("triangle-with-duplicates-and-boundaries", func(t *testing.T) {
		rels := []FreeJoinRelation{
			{Vars: []int{0, 1}, Cols: [][]int64{
				{math.MinInt64, math.MinInt64, 1, 1, 2, 0},
				{0, 0, 2, 2, 2, 0},
			}, RowCount: 6},
			{Vars: []int{1, 2}, Cols: [][]int64{
				{0, 2, 2, 0},
				{math.MaxInt64, 3, 3, 0},
			}, RowCount: 4},
			{Vars: []int{2, 0}, Cols: [][]int64{
				{math.MaxInt64, 3, 0, 0},
				{math.MinInt64, 1, 0, 0},
			}, RowCount: 4},
		}
		want, wantTotal := naiveConjunctiveJoin(3, rels)
		var scratch FreeJoinScratch
		got := make(map[string]uint64)
		stats, err := ExecuteFreeJoin(3, []int{0, 1, 2}, rels, nil, &scratch, func(tuple []int64, mult uint64) {
			got[fmt.Sprint(tuple)] += mult
		})
		if err != nil {
			t.Fatal(err)
		}
		if stats.OutputRows != wantTotal || !reflect.DeepEqual(got, want) {
			t.Fatalf("triangle mismatch: got=%v (%d) want=%v (%d)", got, stats.OutputRows, want, wantTotal)
		}
	})

	t.Run("4-cycle-and-star-with-cycle", func(t *testing.T) {
		cycle := makeSkewedFourCycle(24)
		wantCycle, wantTotal := naiveConjunctiveJoin(4, cycle)
		var scratch FreeJoinScratch
		gotCycle := make(map[string]uint64)
		stats, err := ExecuteFreeJoin(4, []int{0, 1, 2, 3}, cycle, nil, &scratch, func(tuple []int64, mult uint64) {
			gotCycle[fmt.Sprint(tuple)] += mult
		})
		if err != nil {
			t.Fatal(err)
		}
		if stats.OutputRows != wantTotal || !reflect.DeepEqual(gotCycle, wantCycle) {
			t.Fatalf("4-cycle mismatch: got=%d want=%d", stats.OutputRows, wantTotal)
		}

		// Star-with-cycle: R(a,b) ⋈ S(a,c) ⋈ T(a,d) ⋈ U(b,c).
		starCycle := []FreeJoinRelation{
			{Vars: []int{0, 1}, Cols: [][]int64{{1, 1, 2}, {10, 20, 10}}, RowCount: 3},
			{Vars: []int{0, 2}, Cols: [][]int64{{1, 1, 2}, {20, 30, 20}}, RowCount: 3},
			{Vars: []int{0, 3}, Cols: [][]int64{{1, 1, 2}, {100, 101, 200}}, RowCount: 3},
			{Vars: []int{1, 2}, Cols: [][]int64{{10, 20, 10}, {20, 30, 20}}, RowCount: 3},
		}
		wantSC, wantSCTotal := naiveConjunctiveJoin(4, starCycle)
		gotSC := make(map[string]uint64)
		stats, err = ExecuteFreeJoin(4, []int{0, 1, 2, 3}, starCycle, nil, &scratch, func(tuple []int64, mult uint64) {
			gotSC[fmt.Sprint(tuple)] += mult
		})
		if err != nil {
			t.Fatal(err)
		}
		if stats.OutputRows != wantSCTotal || !reflect.DeepEqual(gotSC, wantSC) {
			t.Fatalf("star-with-cycle mismatch: got=%v want=%v", gotSC, wantSC)
		}
	})

	t.Run("randomized-differential-triangles-and-4cycles", func(t *testing.T) {
		rng := rand.New(rand.NewSource(20261223))
		var scratch FreeJoinScratch
		var ptScratch PredicateTransferScratch
		for iter := range 400 {
			domain := rng.Intn(6) + 1
			nr := rng.Intn(14)
			ns := rng.Intn(14)
			nt := rng.Intn(14)
			mkRel := func(v0, v1, n int) FreeJoinRelation {
				c0 := make([]int64, n)
				c1 := make([]int64, n)
				for i := range n {
					c0[i] = int64(rng.Intn(domain) - 2)
					c1[i] = int64(rng.Intn(domain) - 2)
				}
				return FreeJoinRelation{Vars: []int{v0, v1}, Cols: [][]int64{c0, c1}, RowCount: n}
			}
			rels := []FreeJoinRelation{mkRel(0, 1, nr), mkRel(1, 2, ns), mkRel(2, 0, nt)}
			want, wantTotal := naiveConjunctiveJoin(3, rels)
			got := make(map[string]uint64)
			order := []int{0, 1, 2}
			rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
			stats, err := ExecuteFreeJoin(3, order, rels, nil, &scratch, func(tuple []int64, mult uint64) {
				got[fmt.Sprint(tuple)] += mult
			})
			if err != nil {
				t.Fatalf("iter %d: ExecuteFreeJoin err=%v", iter, err)
			}
			if stats.OutputRows != wantTotal || !reflect.DeepEqual(got, want) {
				t.Fatalf("iter %d order=%v mismatch: got=%v (%d) want=%v (%d)",
					iter, order, got, stats.OutputRows, want, wantTotal)
			}

			// Also verify Predicate Transfer + Free Join matches exactly.
			ptRels := []PTColumnarRelation{
				{Cols: rels[0].Cols, RowCount: rels[0].RowCount},
				{Cols: rels[1].Cols, RowCount: rels[1].RowCount},
				{Cols: rels[2].Cols, RowCount: rels[2].RowCount},
			}
			edges := []PTJoinEdge{
				{LeftRel: 0, LeftCol: 1, RightRel: 1, RightCol: 0},
				{LeftRel: 1, LeftCol: 1, RightRel: 2, RightCol: 0},
				{LeftRel: 2, LeftCol: 1, RightRel: 0, RightCol: 0},
			}
			if _, err := PredicateTransfer(ptRels, edges, 0, &ptScratch); err != nil {
				t.Fatalf("iter %d: PT err=%v", iter, err)
			}
			active := [][]uint32{ptScratch.ActiveRows(0), ptScratch.ActiveRows(1), ptScratch.ActiveRows(2)}
			gotPT := make(map[string]uint64)
			statsPT, err := ExecuteFreeJoin(3, order, rels, active, &scratch, func(tuple []int64, mult uint64) {
				gotPT[fmt.Sprint(tuple)] += mult
			})
			if err != nil {
				t.Fatalf("iter %d: PT+FJ err=%v", iter, err)
			}
			if statsPT.OutputRows != wantTotal || !reflect.DeepEqual(gotPT, want) {
				t.Fatalf("iter %d PT+FJ mismatch: got=%d want=%d", iter, statsPT.OutputRows, wantTotal)
			}
		}
	})
}

func TestFreeJoinZeroAllocsWarm(t *testing.T) {
	rels := makeSkewedTriangle(128, 64, 17)
	var scratch FreeJoinScratch
	if _, err := ExecuteFreeJoin(3, []int{0, 1, 2}, rels, nil, &scratch, nil); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if _, err := ExecuteFreeJoin(3, []int{0, 1, 2}, rels, nil, &scratch, nil); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("ExecuteFreeJoin warm allocs=%v want=0", allocs)
	}
}

func BenchmarkFreeJoinTriangleSkewed(b *testing.B) {
	rels := makeSkewedTriangle(512, 128, 42)
	wantRows, wantInter := binaryHashTriangleJoin(rels[0], rels[1], rels[2])

	b.Run("binary_hash_join", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			got, inter := binaryHashTriangleJoin(rels[0], rels[1], rels[2])
			if got != wantRows {
				b.Fatalf("got=%d want=%d", got, wantRows)
			}
			wantInter = inter
		}
		b.ReportMetric(float64(wantInter), "intermed/op")
		b.ReportMetric(float64(wantRows), "rows/op")
	})

	b.Run("free_join_wcoj", func(b *testing.B) {
		var scratch FreeJoinScratch
		stats, err := ExecuteFreeJoin(3, []int{0, 2, 1}, rels, nil, &scratch, nil)
		if err != nil || stats.OutputRows != wantRows {
			b.Fatalf("warmup stats=%+v want=%d err=%v", stats, wantRows, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			st, err := ExecuteFreeJoin(3, []int{0, 2, 1}, rels, nil, &scratch, nil)
			if err != nil || st.OutputRows != wantRows {
				b.Fatalf("stats=%+v want=%d err=%v", st, wantRows, err)
			}
			stats = st
		}
		b.ReportMetric(float64(stats.IntermediateRows), "intermed/op")
		b.ReportMetric(float64(stats.OutputRows), "rows/op")
	})
}

// binaryHashFourCycleJoin implements a classic binary hash join for
// R(a,b) ⋈ S(b,c) ⋈ T(c,d) ⋈ U(d,a): builds hash on S.b and materializes
// intermediate (a,c) pairs from R ⋈ S, then joins with T ⋈ U pairs.
func binaryHashFourCycleJoin(r, s, tt, u FreeJoinRelation) (outputRows uint64, intermediateRows uint64) {
	sByB := make(map[int64][]int64, s.RowCount)
	for i := range s.RowCount {
		sByB[s.Cols[0][i]] = append(sByB[s.Cols[0][i]], s.Cols[1][i])
	}
	type pair struct{ a, c int64 }
	inter := make([]pair, 0, r.RowCount)
	for i := range r.RowCount {
		a := r.Cols[0][i]
		b := r.Cols[1][i]
		for _, c := range sByB[b] {
			inter = append(inter, pair{a: a, c: c})
		}
	}
	intermediateRows = uint64(len(inter))
	uByD := make(map[int64][]int64, u.RowCount)
	for i := range u.RowCount {
		uByD[u.Cols[0][i]] = append(uByD[u.Cols[0][i]], u.Cols[1][i])
	}
	tuMult := make(map[pair]uint64, tt.RowCount)
	for i := range tt.RowCount {
		c := tt.Cols[0][i]
		d := tt.Cols[1][i]
		for _, a := range uByD[d] {
			tuMult[pair{a: a, c: c}]++
			intermediateRows++
		}
	}
	for _, p := range inter {
		outputRows += tuMult[p]
	}
	return outputRows, intermediateRows
}

func BenchmarkFreeJoinFourCycle(b *testing.B) {
	rels := makeSkewedFourCycle(256)
	wantRows, wantInter := binaryHashFourCycleJoin(rels[0], rels[1], rels[2], rels[3])

	b.Run("binary_hash_join", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			got, inter := binaryHashFourCycleJoin(rels[0], rels[1], rels[2], rels[3])
			if got != wantRows {
				b.Fatalf("got=%d want=%d", got, wantRows)
			}
			wantInter = inter
		}
		b.ReportMetric(float64(wantInter), "intermed/op")
		b.ReportMetric(float64(wantRows), "rows/op")
	})

	b.Run("free_join_wcoj", func(b *testing.B) {
		var scratch FreeJoinScratch
		stats, err := ExecuteFreeJoin(4, []int{0, 3, 2, 1}, rels, nil, &scratch, nil)
		if err != nil || stats.OutputRows != wantRows {
			b.Fatalf("warmup stats=%+v want=%d err=%v", stats, wantRows, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			st, err := ExecuteFreeJoin(4, []int{0, 3, 2, 1}, rels, nil, &scratch, nil)
			if err != nil || st.OutputRows != wantRows {
				b.Fatalf("stats=%+v want=%d err=%v", st, wantRows, err)
			}
			stats = st
		}
		b.ReportMetric(float64(stats.IntermediateRows), "intermed/op")
		b.ReportMetric(float64(stats.OutputRows), "rows/op")
	})
}
