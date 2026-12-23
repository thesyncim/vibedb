package hnsw

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand"
	"slices"
	"testing"
	"time"
)

func genClusteredVecs(n, dim, clusters int, seed int64) []float32 {
	rng := rand.New(rand.NewSource(seed))
	centers := make([]float32, clusters*dim)
	for c := range clusters {
		var norm float64
		for d := range dim {
			v := float32(rng.NormFloat64())
			centers[c*dim+d] = v
			norm += float64(v) * float64(v)
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for d := range dim {
			centers[c*dim+d] *= inv
		}
	}
	vecs := make([]float32, n*dim)
	for i := range n {
		c := i % clusters
		var norm float64
		for d := range dim {
			v := centers[c*dim+d] + float32(rng.NormFloat64()*0.18)
			vecs[i*dim+d] = v
			norm += float64(v) * float64(v)
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for d := range dim {
			vecs[i*dim+d] *= inv
		}
	}
	return vecs
}

func vvr1BruteForceTopK(metric Metric, vecs, q []float32, dim, k int) []uint32 {
	n := len(vecs) / dim
	cands := make([]vvr1Cand, n)
	for i := range n {
		cands[i] = vvr1Cand{id: uint32(i), dist: vvr1ExactDist(metric, q, vecs[i*dim:(i+1)*dim])}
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
		return 1
	})
	if k > n {
		k = n
	}
	out := make([]uint32, k)
	for i := range k {
		out[i] = cands[i].id
	}
	return out
}

func vvr1RecallAtK(got, want []uint32) float64 {
	if len(want) == 0 {
		return 1.0
	}
	hits := 0
	for _, g := range got {
		for _, w := range want {
			if g == w {
				hits++
				break
			}
		}
	}
	return float64(hits) / float64(len(want))
}

func TestVamanaRaBitQRecallAndMetrics(t *testing.T) {
	const (
		n        = 1000
		dim      = 128
		clusters = 16
		nQueries = 50
		k        = 10
	)
	vecs := genClusteredVecs(n, dim, clusters, 42)
	queries := genClusteredVecs(nQueries, dim, clusters, 99)

	for _, metric := range []Metric{MetricCosine, MetricL2, MetricInnerProduct} {
		t.Run(metric.String(), func(t *testing.T) {
			idx, err := BuildVamanaRaBitQ(VamanaRaBitQConfig{
				Dim:       dim,
				Metric:    metric,
				Bits:      4,
				MaxDegree: 32,
				LBuild:    100,
				Alpha:     1.2,
				Seed:      7,
			}, vecs)
			if err != nil {
				t.Fatalf("build: %v", err)
			}

			var sc VamanaRaBitQScratch
			var ids []uint32
			var dists []float32
			var sumPure, sumRerank float64
			for qi := range nQueries {
				q := queries[qi*dim : (qi+1)*dim]
				want := vvr1BruteForceTopK(metric, vecs, q, dim, k)

				ids, dists, err = idx.SearchInto(q, k, 128, &sc, ids, dists)
				if err != nil {
					t.Fatalf("SearchInto: %v", err)
				}
				if len(ids) != k || len(dists) != k {
					t.Fatalf("got %d results, want %d", len(ids), k)
				}
				sumPure += vvr1RecallAtK(ids, want)

				ids, dists, err = idx.SearchRerankInto(q, vecs, k, 128, 64, &sc, ids, dists)
				if err != nil {
					t.Fatalf("SearchRerankInto: %v", err)
				}
				sumRerank += vvr1RecallAtK(ids, want)
			}
			pureRec := sumPure / float64(nQueries)
			rerankRec := sumRerank / float64(nQueries)
			t.Logf("metric=%s pure_fastscan_recall@10=%.3f rerank64_recall@10=%.3f bytes/vec=%d", metric, pureRec, rerankRec, idx.Bytes()/n)
			if pureRec < 0.85 {
				t.Fatalf("pure FastScan recall@10=%.3f too low (want >= 0.85)", pureRec)
			}
			if rerankRec < 0.95 {
				t.Fatalf("rerank64 recall@10=%.3f too low (want >= 0.95)", rerankRec)
			}
		})
	}
}

func TestVamanaRaBitQRoundTripAndZeroCopy(t *testing.T) {
	const (
		n   = 257 // non-multiple of 16 to cover partial tail FastScan block + deg padding
		dim = 65  // odd dim to cover padding
	)
	vecs := genClusteredVecs(n, dim, 8, 123)
	idx, err := BuildVamanaRaBitQ(VamanaRaBitQConfig{
		Dim:       dim,
		Metric:    MetricCosine,
		Bits:      4,
		MaxDegree: 24,
		LBuild:    64,
		Alpha:     1.2,
		Seed:      11,
	}, vecs)
	if err != nil {
		t.Fatal(err)
	}

	raw := idx.MarshalAppend(nil)
	if len(raw) != idx.Bytes() {
		t.Fatalf("len(raw)=%d != Bytes()=%d", len(raw), idx.Bytes())
	}

	zc, err := OpenVamanaRaBitQZeroCopy(raw)
	if err != nil {
		t.Fatalf("OpenVamanaRaBitQZeroCopy: %v", err)
	}
	raw2 := zc.MarshalAppend(nil)
	if !bytes.Equal(raw, raw2) {
		t.Fatalf("round-trip byte mismatch")
	}

	// Verify bit-exact SearchInto parity between owned and zero-copy views.
	var sc1, sc2 VamanaRaBitQScratch
	var ids1, ids2 []uint32
	var d1, d2 []float32
	for qi := range 10 {
		q := vecs[qi*dim : (qi+1)*dim]
		ids1, d1, err = idx.SearchInto(q, 10, 64, &sc1, ids1, d1)
		if err != nil {
			t.Fatal(err)
		}
		ids2, d2, err = zc.SearchInto(q, 10, 64, &sc2, ids2, d2)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(ids1, ids2) || !slices.Equal(d1, d2) {
			t.Fatalf("q=%d mismatch: owned=(%v,%v) zc=(%v,%v)", qi, ids1, d1, ids2, d2)
		}
	}
}

func TestVamanaRaBitQFailClosedCorruption(t *testing.T) {
	vecs := genClusteredVecs(64, 32, 4, 7)
	idx, err := BuildVamanaRaBitQ(VamanaRaBitQConfig{
		Dim:       32,
		Metric:    MetricL2,
		MaxDegree: 16,
		LBuild:    32,
	}, vecs)
	if err != nil {
		t.Fatal(err)
	}
	valid := idx.MarshalAppend(nil)

	// Truncated at multiple offsets.
	for _, cut := range []int{0, 1, 16, 55, 56, 60, len(valid) - 1} {
		if _, err := OpenVamanaRaBitQZeroCopy(valid[:cut]); err == nil {
			t.Fatalf("expected error on truncated len=%d", cut)
		}
	}
	// Trailing byte.
	extra := append(slices.Clone(valid), 0)
	if _, err := OpenVamanaRaBitQZeroCopy(extra); err == nil {
		t.Fatalf("expected error on trailing byte")
	}
	// Single bit-flip in header AND in payload.
	for _, pos := range []int{0, 4, 5, 6, 7, 8, 20, 40, 52, 56, 80, len(valid) - 1} {
		bad := slices.Clone(valid)
		bad[pos] ^= 0x01
		if _, err := OpenVamanaRaBitQZeroCopy(bad); err == nil {
			t.Fatalf("expected error on bit-flip at offset %d", pos)
		}
	}
	// Forged CRC with out-of-bounds neighbor ID.
	forged := slices.Clone(valid)
	degPad := (idx.Len() + 3) &^ 3
	adjOff := vvr1HdrLen + degPad
	binary.LittleEndian.PutUint32(forged[adjOff:adjOff+4], uint32(idx.Len()+10))
	sum := vvr1CRC32(forged[:vvr1CRCOffset], forged[vvr1HdrLen:])
	binary.LittleEndian.PutUint32(forged[vvr1CRCOffset:vvr1HdrLen], sum)
	if _, err := OpenVamanaRaBitQZeroCopy(forged); err == nil {
		t.Fatalf("expected error on forged CRC out-of-bounds neighbor ID")
	}
	// Forged CRC with degree > maxDegree.
	forgedDeg := slices.Clone(valid)
	forgedDeg[vvr1HdrLen] = uint8(idx.MaxDegree() + 1)
	sumDeg := vvr1CRC32(forgedDeg[:vvr1CRCOffset], forgedDeg[vvr1HdrLen:])
	binary.LittleEndian.PutUint32(forgedDeg[vvr1CRCOffset:vvr1HdrLen], sumDeg)
	if _, err := OpenVamanaRaBitQZeroCopy(forgedDeg); err == nil {
		t.Fatalf("expected error on forged CRC degree > maxDegree")
	}
	// Forged CRC with overflow count.
	forgedOv := slices.Clone(valid)
	binary.LittleEndian.PutUint32(forgedOv[16:20], math.MaxUint32)
	sumOv := vvr1CRC32(forgedOv[:vvr1CRCOffset], forgedOv[vvr1HdrLen:])
	binary.LittleEndian.PutUint32(forgedOv[vvr1CRCOffset:vvr1HdrLen], sumOv)
	if _, err := OpenVamanaRaBitQZeroCopy(forgedOv); err == nil {
		t.Fatalf("expected error on forged CRC overflow count")
	}
}

func TestVamanaRaBitQEdgeCases(t *testing.T) {
	// Empty index.
	empty, err := BuildVamanaRaBitQ(VamanaRaBitQConfig{Dim: 16, Metric: MetricCosine}, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw := empty.MarshalAppend(nil)
	zc, err := OpenVamanaRaBitQZeroCopy(raw)
	if err != nil || zc.Len() != 0 {
		t.Fatalf("empty round-trip failed: err=%v", err)
	}
	var sc VamanaRaBitQScratch
	ids, dists, err := zc.SearchInto(make([]float32, 16), 5, 16, &sc, nil, nil)
	if err != nil || len(ids) != 0 || len(dists) != 0 {
		t.Fatalf("empty search failed: ids=%v err=%v", ids, err)
	}

	// Single vector.
	oneVec := make([]float32, 16)
	oneVec[0] = 1.0
	one, err := BuildVamanaRaBitQ(VamanaRaBitQConfig{Dim: 16, Metric: MetricL2, MaxDegree: 8}, oneVec)
	if err != nil {
		t.Fatal(err)
	}
	raw1 := one.MarshalAppend(nil)
	zc1, err := OpenVamanaRaBitQZeroCopy(raw1)
	if err != nil {
		t.Fatal(err)
	}
	ids, dists, err = zc1.SearchInto(oneVec, 5, 16, &sc, ids, dists)
	if err != nil || len(ids) != 1 || ids[0] != 0 {
		t.Fatalf("single search failed: ids=%v dists=%v err=%v", ids, dists, err)
	}

	// Small graph (< MaxDegree).
	smallVecs := genClusteredVecs(5, 16, 2, 5)
	small, err := BuildVamanaRaBitQ(VamanaRaBitQConfig{Dim: 16, Metric: MetricCosine, MaxDegree: 32, LBuild: 16}, smallVecs)
	if err != nil {
		t.Fatal(err)
	}
	ids, dists, err = small.SearchInto(smallVecs[:16], 3, 16, &sc, ids, dists)
	if err != nil || len(ids) != 3 || ids[0] != 0 {
		t.Fatalf("small search failed: ids=%v dists=%v err=%v", ids, dists, err)
	}
}

func TestVamanaRaBitQZeroAllocsWarm(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping exact alloc count under -race")
	}
	const (
		n   = 512
		dim = 128
	)
	vecs := genClusteredVecs(n, dim, 8, 55)
	idx, err := BuildVamanaRaBitQ(VamanaRaBitQConfig{
		Dim:       dim,
		Metric:    MetricCosine,
		MaxDegree: 32,
		LBuild:    64,
	}, vecs)
	if err != nil {
		t.Fatal(err)
	}
	raw := idx.MarshalAppend(nil)
	zc, err := OpenVamanaRaBitQZeroCopy(raw)
	if err != nil {
		t.Fatal(err)
	}
	q := vecs[:dim]
	var sc VamanaRaBitQScratch
	ids := make([]uint32, 10)
	dists := make([]float32, 10)

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"owned_search", func() {
			var err error
			ids, dists, err = idx.SearchInto(q, 10, 64, &sc, ids, dists)
			if err != nil {
				t.Fatal(err)
			}
		}},
		{"zerocopy_search", func() {
			var err error
			ids, dists, err = zc.SearchInto(q, 10, 64, &sc, ids, dists)
			if err != nil {
				t.Fatal(err)
			}
		}},
		{"rerank_search", func() {
			var err error
			ids, dists, err = zc.SearchRerankInto(q, vecs, 10, 64, 32, &sc, ids, dists)
			if err != nil {
				t.Fatal(err)
			}
		}},
	} {
		for range 5 {
			tc.fn()
		}
		if allocs := testing.AllocsPerRun(50, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkVamanaRaBitQVsHNSW(b *testing.B) {
	const (
		n   = 2000
		dim = 128
		k   = 10
	)
	vecs := genClusteredVecs(n, dim, 16, 42)
	queries := genClusteredVecs(64, dim, 16, 99)

	// Build VVR1.
	t0 := time.Now()
	vvr, err := BuildVamanaRaBitQ(VamanaRaBitQConfig{
		Dim:       dim,
		Metric:    MetricCosine,
		Bits:      4,
		MaxDegree: 32,
		LBuild:    100,
		Alpha:     1.2,
	}, vecs)
	if err != nil {
		b.Fatal(err)
	}
	vvrBuildDur := time.Since(t0)
	rawVVR := vvr.MarshalAppend(nil)
	zcVVR, err := OpenVamanaRaBitQZeroCopy(rawVVR)
	if err != nil {
		b.Fatal(err)
	}

	// Build full float32 HNSW.
	t1 := time.Now()
	h, err := New(Config{
		Dim:            dim,
		Metric:         MetricCosine,
		Quantization:   QuantNone,
		M:              16,
		EfConstruction: 100,
		EfSearch:       64,
	})
	if err != nil {
		b.Fatal(err)
	}
	for i := range n {
		if err := h.Insert(uint64(i), vecs[i*dim:(i+1)*dim]); err != nil {
			b.Fatal(err)
		}
	}
	hnswBuildDur := time.Since(t1)
	var hnswBuf bytes.Buffer
	if _, err := h.WriteTo(&hnswBuf); err != nil {
		b.Fatal(err)
	}
	hnswRaw := hnswBuf.Bytes()

	// Measure recall@10 on the 64 benchmark queries.
	var scRec VamanaRaBitQScratch
	var idsRec []uint32
	var distsRec []float32
	var hDst []SearchResult
	var recHNSW, recPure, recRerank float64
	for qi := range 64 {
		q := queries[qi*dim : (qi+1)*dim]
		want := vvr1BruteForceTopK(MetricCosine, vecs, q, dim, k)
		hDst, err = h.SearchInto(q, k, 64, hDst)
		if err != nil {
			b.Fatal(err)
		}
		hIDs := make([]uint32, len(hDst))
		for j, r := range hDst {
			hIDs[j] = uint32(r.ID)
		}
		recHNSW += vvr1RecallAtK(hIDs, want)
		idsRec, distsRec, _ = zcVVR.SearchInto(q, k, 64, &scRec, idsRec, distsRec)
		recPure += vvr1RecallAtK(idsRec, want)
		idsRec, distsRec, _ = zcVVR.SearchRerankInto(q, vecs, k, 64, 32, &scRec, idsRec, distsRec)
		recRerank += vvr1RecallAtK(idsRec, want)
	}
	b.Logf("size: VVR1=%d B/vec (%d B) vs HNSW-f32=%d B/vec (%d B) ratio=%.2fx smaller | build: VVR1=%v vs HNSW=%v | recall@10: HNSW=%.3f VVR1-pure=%.3f VVR1-rerank32=%.3f",
		len(rawVVR)/n, len(rawVVR), len(hnswRaw)/n, len(hnswRaw), float64(len(hnswRaw))/float64(len(rawVVR)),
		vvrBuildDur.Round(time.Millisecond), hnswBuildDur.Round(time.Millisecond),
		recHNSW/64, recPure/64, recRerank/64)

	b.Run("hnsw_f32_ef64", func(b *testing.B) {
		var dst []SearchResult
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			q := queries[(i&63)*dim : ((i&63)+1)*dim]
			dst, err = h.SearchInto(q, k, 64, dst)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("vvr1_fastscan_ef64", func(b *testing.B) {
		var sc VamanaRaBitQScratch
		ids := make([]uint32, k)
		dists := make([]float32, k)
		ids, dists, _ = vvr.SearchInto(queries[:dim], k, 64, &sc, ids, dists)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			q := queries[(i&63)*dim : ((i&63)+1)*dim]
			ids, dists, err = vvr.SearchInto(q, k, 64, &sc, ids, dists)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("vvr1_zerocopy_ef64", func(b *testing.B) {
		var sc VamanaRaBitQScratch
		ids := make([]uint32, k)
		dists := make([]float32, k)
		ids, dists, _ = zcVVR.SearchInto(queries[:dim], k, 64, &sc, ids, dists)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			q := queries[(i&63)*dim : ((i&63)+1)*dim]
			ids, dists, err = zcVVR.SearchInto(q, k, 64, &sc, ids, dists)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("vvr1_rerank32_ef64", func(b *testing.B) {
		var sc VamanaRaBitQScratch
		ids := make([]uint32, k)
		dists := make([]float32, k)
		ids, dists, _ = zcVVR.SearchRerankInto(queries[:dim], vecs, k, 64, 32, &sc, ids, dists)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			q := queries[(i&63)*dim : ((i&63)+1)*dim]
			ids, dists, err = zcVVR.SearchRerankInto(q, vecs, k, 64, 32, &sc, ids, dists)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
