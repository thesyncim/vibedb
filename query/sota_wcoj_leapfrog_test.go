package query

import (
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestWCOJLeapfrogZeroUnsafe(t *testing.T) {
	data, err := os.ReadFile("sota_wcoj_leapfrog.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), `"unsafe"`) {
		t.Fatal("sota_wcoj_leapfrog.go must not import unsafe")
	}
}

// Binary hash-join reference for R(a,b) ⋈ S(b,c) ⋈ T(c,a) (exact bag semantics).
func binaryHashJoinTriangle(rEdges, sEdges, tEdges []LeapfrogWeightedEdge) WCOJAggResult {
	sBySrc := make(map[int64][]LeapfrogWeightedEdge)
	for _, e := range sEdges {
		sBySrc[e.Src] = append(sBySrc[e.Src], e)
	}
	type pair struct{ a, c int64 }
	tMap := make(map[pair]struct {
		mult uint64
		w    int64
	})
	for _, e := range tEdges {
		p := pair{a: e.Dst, c: e.Src} // T(c,a)
		cur := tMap[p]
		cur.mult++
		cur.w += e.Weight
		tMap[p] = cur
	}
	var res WCOJAggResult
	for _, re := range rEdges {
		for _, se := range sBySrc[re.Dst] {
			if te, ok := tMap[pair{a: re.Src, c: se.Dst}]; ok {
				res.Count += te.mult
				res.WeightSum += (re.Weight+se.Weight)*int64(te.mult) + te.w
			}
		}
	}
	return res
}

func makeHubGraphEdges(hubs, leaves int, seed uint64) []LeapfrogWeightedEdge {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	var edges []LeapfrogWeightedEdge
	// Dense clique among hubs.
	for i := range hubs {
		for j := i + 1; j < hubs; j++ {
			edges = append(edges, LeapfrogWeightedEdge{Src: int64(i), Dst: int64(j), Weight: int64(1 + rng.IntN(10))})
		}
	}
	// Skewed power-law star edges from every hub to many leaves (hurts binary hash-join!).
	for l := range leaves {
		lv := int64(hubs + l)
		for h := range hubs {
			if rng.IntN(3) == 0 {
				edges = append(edges, LeapfrogWeightedEdge{Src: int64(h), Dst: lv, Weight: int64(1 + rng.IntN(10))})
			}
		}
	}
	return edges
}

func TestWCOJLeapfrogParityAndEdgeCases(t *testing.T) {
	var sc LeapfrogJoinScratch

	// 1. Empty relations.
	empty := BuildLeapfrogCSR(nil)
	if res := LeapfrogTriangle(empty, empty, empty, &sc, true); res.Count != 0 || res.WeightSum != 0 {
		t.Fatalf("empty triangle got=%+v", res)
	}
	if res := LeapfrogFourClique(empty, &sc, true); res.Count != 0 || res.WeightSum != 0 {
		t.Fatalf("empty K4 got=%+v", res)
	}

	// 2. Duplicate edges with bag multiplicities and weights (cycle R(a,b) ⋈ S(b,c) ⋈ T(c,a)).
	rEdges := []LeapfrogWeightedEdge{
		{1, 2, 10}, {1, 2, 20}, // mult 2, weight sum 30
		{2, 3, 5},
	}
	sEdges := []LeapfrogWeightedEdge{
		{2, 3, 7}, {2, 3, 3}, {2, 3, 1}, // mult 3, weight sum 11
	}
	tEdges := []LeapfrogWeightedEdge{
		{3, 1, 2}, {3, 1, 4}, // mult 2, weight sum 6
	}
	r := BuildLeapfrogCSR(rEdges)
	s := BuildLeapfrogCSR(sEdges)
	tRev := BuildLeapfrogCSR(tEdges).Transpose()
	want := binaryHashJoinTriangle(rEdges, sEdges, tEdges)
	got := LeapfrogTriangle(r, s, tRev, &sc, true)
	if got != want {
		t.Fatalf("dup triangle got=%+v want=%+v", got, want)
	}
	if len(sc.OutTriples) != 1 || sc.OutTriples[0].Mult != 12 {
		t.Fatalf("unexpected emitted triangles: %+v", sc.OutTriples)
	}

	// 3. Skewed hub graph parity vs binary hash-join.
	hubEdges := makeHubGraphEdges(12, 500, 777)
	// Symmetrize for directed cycle testing.
	var sym []LeapfrogWeightedEdge
	for _, e := range hubEdges {
		sym = append(sym, e, LeapfrogWeightedEdge{Src: e.Dst, Dst: e.Src, Weight: e.Weight})
	}
	csr := BuildLeapfrogCSR(sym)
	csrT := csr.Transpose()
	wantHub := binaryHashJoinTriangle(sym, sym, sym)
	gotHub := LeapfrogTriangle(csr, csr, csrT, &sc, false)
	if gotHub != wantHub {
		t.Fatalf("hub triangle parity mismatch: got=%+v want=%+v", gotHub, wantHub)
	}

	// 4. 4-clique parity on K5 (C(5,4) = 5 cliques).
	var k5 []LeapfrogWeightedEdge
	for i := int64(0); i < 5; i++ {
		for j := i + 1; j < 5; j++ {
			k5 = append(k5, LeapfrogWeightedEdge{Src: i, Dst: j, Weight: 1})
		}
	}
	k5CSR := BuildLeapfrogCSR(k5)
	qRes := LeapfrogFourClique(k5CSR, &sc, true)
	if qRes.Count != 5 || qRes.WeightSum != 30 || len(sc.OutQuads) != 5 {
		t.Fatalf("K5 four-clique got=%+v quads=%d, want count=5 weight=30", qRes, len(sc.OutQuads))
	}

	// 5. Multi-tenant isolation.
	tEdgesMulti := []LeapfrogTenantEdge{
		{TenantID: 1, Src: 1, Dst: 2, Weight: 5},
		{TenantID: 1, Src: 2, Dst: 3, Weight: 6},
		{TenantID: 1, Src: 3, Dst: 1, Weight: 7},
		{TenantID: 2, Src: 1, Dst: 2, Weight: 100},
		{TenantID: 2, Src: 2, Dst: 3, Weight: 100},
		{TenantID: 2, Src: 3, Dst: 1, Weight: 100},
	}
	c1 := BuildTenantLeapfrogCSR(tEdgesMulti, 1)
	c2 := BuildTenantLeapfrogCSR(tEdgesMulti, 2)
	if r1 := LeapfrogTriangle(c1, c1, c1.Transpose(), &sc, false); r1.Count != 3 || r1.WeightSum != 54 {
		t.Fatalf("tenant 1 got=%+v want (3,54)", r1)
	}
	if r2 := LeapfrogTriangle(c2, c2, c2.Transpose(), &sc, false); r2.Count != 3 || r2.WeightSum != 900 {
		t.Fatalf("tenant 2 got=%+v want (3,900)", r2)
	}

	// 6. Multi-way gallop intersection.
	lists := [][]int64{
		{1, 2, 3, 4, 5, 10, 20, 30, 100, 1000},
		{2, 5, 10, 25, 100, 500, 1000},
		{5, 10, 50, 100, 999, 1000},
	}
	inter := LeapfrogIntersectMulti(lists, &sc)
	if !slices.Equal(inter, []int64{5, 10, 100, 1000}) {
		t.Fatalf("intersect got=%v want=[5 10 100 1000]", inter)
	}

	// 7. Zero-alloc warm gates.
	_ = LeapfrogTriangle(csr, csr, csrT, &sc, false)
	if allocs := testing.AllocsPerRun(50, func() {
		_ = LeapfrogTriangle(csr, csr, csrT, &sc, false)
	}); allocs != 0 {
		t.Fatalf("LeapfrogTriangle warm allocs=%.2f, want 0.00", allocs)
	}
	_ = LeapfrogFourClique(k5CSR, &sc, true)
	if allocs := testing.AllocsPerRun(100, func() {
		_ = LeapfrogFourClique(k5CSR, &sc, true)
	}); allocs != 0 {
		t.Fatalf("LeapfrogFourClique warm allocs=%.2f, want 0.00", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_ = LeapfrogIntersectMulti(lists, &sc)
	}); allocs != 0 {
		t.Fatalf("LeapfrogIntersectMulti warm allocs=%.2f, want 0.00", allocs)
	}
}

var wcojBenchSink uint64

func BenchmarkWCOJTriangleHubVsBinaryHashJoin(b *testing.B) {
	// Skewed hub graph: 8 hubs connected to 4,000 leaves (classic binary HJ blowup).
	edges := makeHubGraphEdges(8, 4000, 20261223)
	var sym []LeapfrogWeightedEdge
	for _, e := range edges {
		sym = append(sym, e, LeapfrogWeightedEdge{Src: e.Dst, Dst: e.Src, Weight: e.Weight})
	}
	csr := BuildLeapfrogCSR(sym)
	csrT := csr.Transpose()
	var sc LeapfrogJoinScratch

	b.Run("BinaryHashJoin_TriangleHub", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			res := binaryHashJoinTriangle(sym, sym, sym)
			wcojBenchSink = res.Count + uint64(res.WeightSum)
		}
	})
	// Prebuilt hash-index binary join (apples-to-apples vs prebuilt CSR).
	sBySrc := make(map[int64][]LeapfrogWeightedEdge)
	for _, e := range sym {
		sBySrc[e.Src] = append(sBySrc[e.Src], e)
	}
	type pair struct{ a, c int64 }
	tMap := make(map[pair]struct {
		mult uint64
		w    int64
	}, len(sym))
	for _, e := range sym {
		p := pair{a: e.Dst, c: e.Src}
		cur := tMap[p]
		cur.mult++
		cur.w += e.Weight
		tMap[p] = cur
	}
	b.Run("BinaryHashJoinPrebuilt_TriangleHub", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var res WCOJAggResult
			for _, re := range sym {
				for _, se := range sBySrc[re.Dst] {
					if te, ok := tMap[pair{a: re.Src, c: se.Dst}]; ok {
						res.Count += te.mult
						res.WeightSum += (re.Weight+se.Weight)*int64(te.mult) + te.w
					}
				}
			}
			wcojBenchSink = res.Count + uint64(res.WeightSum)
		}
	})
	b.Run("LeapfrogWCOJ_TriangleHub", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			res := LeapfrogTriangle(csr, csr, csrT, &sc, false)
			wcojBenchSink = res.Count + uint64(res.WeightSum)
		}
	})
	b.Run("LeapfrogWCOJ_FourClique", func(b *testing.B) {
		ordCSR := BuildLeapfrogCSR(edges)
		b.ReportAllocs()
		for range b.N {
			res := LeapfrogFourClique(ordCSR, &sc, false)
			wcojBenchSink = res.Count + uint64(res.WeightSum)
		}
	})
}
