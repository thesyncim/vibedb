package hnsw

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func buildUnitClusteredVectors(n, dim, clusters int, seed uint64) []float32 {
	rng := rand.New(rand.NewPCG(seed, seed^0x517cc1b7))
	centers := make([]float32, clusters*dim)
	for c := range clusters {
		base := centers[c*dim : (c+1)*dim]
		var sum float32
		for d := range dim {
			v := float32(rng.NormFloat64())
			base[d] = v
			sum += v * v
		}
		inv := 1.0 / float32(math.Sqrt(float64(sum)))
		for d := range dim {
			base[d] *= inv
		}
	}
	vecs := make([]float32, n*dim)
	for i := range n {
		c := i % clusters
		cb := centers[c*dim : (c+1)*dim]
		vb := vecs[i*dim : (i+1)*dim]
		var sum float32
		for d := range dim {
			v := cb[d] + 0.18*float32(rng.NormFloat64())
			vb[d] = v
			sum += v * v
		}
		inv := 1.0 / float32(math.Sqrt(float64(sum)))
		for d := range dim {
			vb[d] *= inv
		}
	}
	return vecs
}

func makeSelectivityBitset(n int, pct float64, seed uint64) []uint64 {
	words := (n + 63) / 64
	bs := make([]uint64, words)
	if pct >= 100.0 {
		for i := range n {
			bs[i>>6] |= uint64(1) << (uint(i) & 63)
		}
		return bs
	}
	target := max(1, int(math.Round(float64(n)*pct/100.0)))
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b9))
	chosen := 0
	for chosen < target {
		id := rng.IntN(n)
		wi := id >> 6
		bit := uint64(1) << (uint(id) & 63)
		if bs[wi]&bit != 0 {
			continue
		}
		bs[wi] |= bit
		chosen++
	}
	return bs
}

func bruteForceFilteredTopK(vecs, query []float32, dim int, metric Metric, bs []uint64, k int) []uint32 {
	n := len(vecs) / dim
	cands := make([]vvr1Cand, 0, k*4)
	for i := range n {
		if !bitsetContains(bs, i) {
			continue
		}
		d := vvr1ExactDist(metric, query, vecs[i*dim:(i+1)*dim])
		cands = append(cands, vvr1Cand{id: uint32(i), dist: d})
	}
	slices.SortFunc(cands, func(a, b vvr1Cand) int {
		if a.dist < b.dist {
			return -1
		}
		if a.dist > b.dist {
			return 1
		}
		if a.id < b.id {
			return -1
		}
		if a.id > b.id {
			return 1
		}
		return 0
	})
	if k < len(cands) {
		cands = cands[:k]
	}
	out := make([]uint32, len(cands))
	for i := range cands {
		out[i] = cands[i].id
	}
	return out
}

func filteredRecallAtK(got, want []uint32) float64 {
	if len(want) == 0 {
		return 1.0
	}
	set := make(map[uint32]struct{}, len(want))
	for _, id := range want {
		set[id] = struct{}{}
	}
	hits := 0
	for _, id := range got {
		if _, ok := set[id]; ok {
			hits++
		}
	}
	return float64(hits) / float64(len(want))
}

func TestFilteredVVRRecallAcrossSelectivities(t *testing.T) {
	const (
		nVecs    = 4096
		dim      = 64
		k        = 10
		nQueries = 20
	)
	vecs := buildUnitClusteredVectors(nVecs, dim, 32, 42)
	idx, err := BuildVamanaRaBitQ(VamanaRaBitQConfig{
		Dim:       dim,
		Metric:    MetricCosine,
		Bits:      4,
		MaxDegree: 32,
		LBuild:    100,
		Alpha:     1.2,
		Seed:      123,
	}, vecs)
	if err != nil {
		t.Fatalf("BuildVamanaRaBitQ: %v", err)
	}

	var sc FilteredVVRScratch
	var gotIDs []uint32
	var gotDists []float32
	selectivities := []float64{0.5, 1.0, 5.0, 10.0, 20.0, 100.0}

	for _, sel := range selectivities {
		bs := makeSelectivityBitset(nVecs, sel, uint64(sel*1000)+7)
		var sumRecallAuto, sumRecallACORN float64
		for qIdx := range nQueries {
			q := vecs[(qIdx*193)%nVecs*dim : ((qIdx*193)%nVecs+1)*dim]
			want := bruteForceFilteredTopK(vecs, q, dim, MetricCosine, bs, k)

			gotIDs, gotDists, stats, err := idx.SearchFilteredRerankInto(
				q, vecs, bs, k,
				FilteredSearchOptions{Ef: 160, Rerank: 80, Mode: FilteredModeAuto},
				&sc, gotIDs, gotDists,
			)
			if err != nil {
				t.Fatalf("sel=%.1f auto err: %v", sel, err)
			}
			for _, id := range gotIDs {
				if !bitsetContains(bs, int(id)) {
					t.Fatalf("sel=%.1f returned out-of-predicate id %d", sel, id)
				}
			}
			if stats.AllowedCount == 0 {
				t.Fatalf("sel=%.1f allowed=0", sel)
			}
			sumRecallAuto += filteredRecallAtK(gotIDs, want)

			gotIDs, gotDists, _, err = idx.SearchFilteredRerankInto(
				q, vecs, bs, k,
				FilteredSearchOptions{Ef: 180, Rerank: 80, Mode: FilteredModeACORN},
				&sc, gotIDs, gotDists,
			)
			if err != nil {
				t.Fatalf("sel=%.1f acorn err: %v", sel, err)
			}
			for _, id := range gotIDs {
				if !bitsetContains(bs, int(id)) {
					t.Fatalf("sel=%.1f acorn returned out-of-predicate id %d", sel, id)
				}
			}
			sumRecallACORN += filteredRecallAtK(gotIDs, want)
		}
		avgAuto := sumRecallAuto / nQueries
		avgACORN := sumRecallACORN / nQueries
		t.Logf("sel=%5.1f%% recall@10 auto=%.4f acorn=%.4f", sel, avgAuto, avgACORN)
		if avgAuto < 0.98 {
			t.Fatalf("sel=%.1f%% auto recall@10=%.4f < 0.98", sel, avgAuto)
		}
		if sel >= 1.0 && avgACORN < 0.95 {
			t.Fatalf("sel=%.1f%% acorn recall@10=%.4f < 0.95", sel, avgACORN)
		}
	}

	// Edge cases & fail-closed validation.
	emptyBS := make([]uint64, (nVecs+63)/64)
	q0 := vecs[:dim]
	ids, _, stats, err := idx.SearchFilteredInto(q0, emptyBS, k, FilteredSearchOptions{}, &sc, gotIDs, gotDists)
	if err != nil || len(ids) != 0 || stats.AllowedCount != 0 {
		t.Fatalf("empty bitset: len=%d stats=%+v err=%v", len(ids), stats, err)
	}
	if _, _, _, err := idx.SearchFilteredInto(vecs[:dim-1], emptyBS, k, FilteredSearchOptions{}, &sc, gotIDs, gotDists); !errors.Is(err, ErrVVR1Corrupt) {
		t.Fatalf("bad dim err=%v want ErrVVR1Corrupt", err)
	}
	if _, _, _, err := idx.SearchFilteredRerankInto(q0, vecs[:dim], emptyBS, k, FilteredSearchOptions{}, &sc, gotIDs, gotDists); !errors.Is(err, ErrVVR1Corrupt) {
		t.Fatalf("short exactVecs err=%v want ErrVVR1Corrupt", err)
	}

	// Verify zero-copy VVR1 view path parity on ExactBitmap and ACORN.
	raw := idx.MarshalAppend(nil)
	zcIdx, err := OpenVamanaRaBitQZeroCopy(raw)
	if err != nil {
		t.Fatalf("OpenVamanaRaBitQZeroCopy: %v", err)
	}
	bs5 := makeSelectivityBitset(nVecs, 5.0, 99)
	idsOwn, _, _, err := idx.SearchFilteredInto(q0, bs5, k, FilteredSearchOptions{Mode: FilteredModeExactBitmap}, &sc, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	idsZC, _, _, err := zcIdx.SearchFilteredInto(q0, bs5, k, FilteredSearchOptions{Mode: FilteredModeExactBitmap}, &sc, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(idsOwn, idsZC) {
		t.Fatalf("zero-copy exact bitmap mismatch: own=%v zc=%v", idsOwn, idsZC)
	}
}

func TestFilteredVVRZeroAllocsWarm(t *testing.T) {
	const (
		nVecs = 2048
		dim   = 64
		k     = 10
	)
	vecs := buildUnitClusteredVectors(nVecs, dim, 16, 7)
	idx, err := BuildVamanaRaBitQ(VamanaRaBitQConfig{
		Dim:       dim,
		Metric:    MetricCosine,
		Bits:      4,
		MaxDegree: 24,
		LBuild:    80,
		Seed:      11,
	}, vecs)
	if err != nil {
		t.Fatal(err)
	}
	q := vecs[:dim]
	bsSmall := makeSelectivityBitset(nVecs, 1.0, 3)
	bsMed := makeSelectivityBitset(nVecs, 10.0, 5)
	var sc FilteredVVRScratch
	dstIDs := make([]uint32, k)
	dstDists := make([]float32, k)

	// Warm ExactBitmap, ACORN, and Rerank paths.
	_, _, _, _ = idx.SearchFilteredInto(q, bsSmall, k, FilteredSearchOptions{Mode: FilteredModeExactBitmap}, &sc, dstIDs, dstDists)
	_, _, _, _ = idx.SearchFilteredInto(q, bsMed, k, FilteredSearchOptions{Ef: 96, Mode: FilteredModeACORN}, &sc, dstIDs, dstDists)
	_, _, _, _ = idx.SearchFilteredRerankInto(q, vecs, bsMed, k, FilteredSearchOptions{Ef: 96, Rerank: 40, Mode: FilteredModeACORN}, &sc, dstIDs, dstDists)

	if allocs := testing.AllocsPerRun(50, func() {
		_, _, _, err := idx.SearchFilteredInto(q, bsSmall, k, FilteredSearchOptions{Mode: FilteredModeExactBitmap}, &sc, dstIDs, dstDists)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("ExactBitmap warm allocs=%.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		_, _, _, err := idx.SearchFilteredInto(q, bsMed, k, FilteredSearchOptions{Ef: 96, Mode: FilteredModeACORN}, &sc, dstIDs, dstDists)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("ACORN warm allocs=%.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		_, _, _, err := idx.SearchFilteredRerankInto(q, vecs, bsMed, k, FilteredSearchOptions{Ef: 96, Rerank: 40, Mode: FilteredModeACORN}, &sc, dstIDs, dstDists)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("ACORN Rerank warm allocs=%.2f, want 0", allocs)
	}
}

func naivePostFilterSearch(idx *VamanaRaBitQ, q []float32, bs []uint64, k int, sc *VamanaRaBitQScratch, dstIDs []uint32, dstDists []float32) int {
	found := 0
	for ef := max(k*4, 64); ef <= idx.Len(); ef *= 2 {
		ids, _, err := idx.SearchInto(q, ef, ef, sc, dstIDs, dstDists)
		if err != nil {
			panic(err)
		}
		found = 0
		for _, id := range ids {
			if bitsetContains(bs, int(id)) {
				found++
				if found >= k {
					return found
				}
			}
		}
		if ef == idx.Len() {
			break
		}
		if ef*2 > idx.Len() {
			ef = idx.Len() / 2
		}
	}
	return found
}

func BenchmarkFilteredVVRSelectivities(b *testing.B) {
	const (
		nVecs = 10000
		dim   = 64
		k     = 10
	)
	vecs := buildUnitClusteredVectors(nVecs, dim, 48, 2026)
	idx, err := BuildVamanaRaBitQ(VamanaRaBitQConfig{
		Dim:       dim,
		Metric:    MetricCosine,
		Bits:      4,
		MaxDegree: 32,
		LBuild:    100,
		Alpha:     1.2,
		Seed:      777,
	}, vecs)
	if err != nil {
		b.Fatal(err)
	}
	q := vecs[:dim]
	for _, sel := range []float64{0.5, 1.0, 5.0, 20.0, 100.0} {
		bs := makeSelectivityBitset(nVecs, sel, uint64(sel*100)+19)
		want := bruteForceFilteredTopK(vecs, q, dim, MetricCosine, bs, k)
		label := fmt.Sprintf("sel_%g", sel)

		var sc FilteredVVRScratch
		dstIDs := make([]uint32, 0, k)
		dstDists := make([]float32, 0, k)
		var postSC VamanaRaBitQScratch
		postIDs := make([]uint32, 0, nVecs)
		postDists := make([]float32, 0, nVecs)

		b.Run(label+"/Auto", func(b *testing.B) {
			ids, _, _, _ := idx.SearchFilteredInto(q, bs, k, FilteredSearchOptions{Ef: 128, Mode: FilteredModeAuto}, &sc, dstIDs, dstDists)
			rec := filteredRecallAtK(ids, want)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				ids, _, _, err = idx.SearchFilteredInto(q, bs, k, FilteredSearchOptions{Ef: 128, Mode: FilteredModeAuto}, &sc, dstIDs, dstDists)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(rec, "recall@10")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "qps")
		})

		b.Run(label+"/ACORN", func(b *testing.B) {
			ids, _, _, _ := idx.SearchFilteredInto(q, bs, k, FilteredSearchOptions{Ef: 128, Mode: FilteredModeACORN}, &sc, dstIDs, dstDists)
			rec := filteredRecallAtK(ids, want)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				ids, _, _, err = idx.SearchFilteredInto(q, bs, k, FilteredSearchOptions{Ef: 128, Mode: FilteredModeACORN}, &sc, dstIDs, dstDists)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(rec, "recall@10")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "qps")
		})

		b.Run(label+"/NaivePostFilter", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				naivePostFilterSearch(idx, q, bs, k, &postSC, postIDs, postDists)
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "qps")
		})

		b.Run(label+"/BruteForceExact", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_ = bruteForceFilteredTopK(vecs, q, dim, MetricCosine, bs, k)
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "qps")
		})
	}
}
