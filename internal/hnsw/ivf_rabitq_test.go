package hnsw

import (
	"math"
	"slices"
	"testing"
)

func TestIVFRaBitQRoundTripAndCorrupt(t *testing.T) {
	const n, dim = 512, 384
	vecs, _, centers := makeClusteredGaussians(n, dim, 123, 16, nil)
	qvecs, _, _ := makeClusteredGaussians(8, dim, 456, 16, centers)
	for _, metric := range []Metric{MetricL2, MetricCosine, MetricInnerProduct} {
		idx, err := BuildIVFRaBitQ(vecs, n, dim, 16, 8, metric, 777)
		if err != nil {
			t.Fatalf("metric=%v Build: %v", metric, err)
		}
		raw := idx.MarshalAppend(nil)
		dec, err := UnmarshalIVFRaBitQ(raw)
		if err != nil {
			t.Fatalf("metric=%v Unmarshal: %v", metric, err)
		}
		var s1, s2 IVFRaBitQScratch
		var id1, id2 []uint32
		var d1, d2 []float32
		for qi := range 8 {
			qv := qvecs[qi*dim : (qi+1)*dim]
			id1, d1, err = idx.SearchInto(qv, 4, 10, 40, nil, id1, d1, &s1)
			if err != nil {
				t.Fatal(err)
			}
			id2, d2, err = dec.SearchInto(qv, 4, 10, 40, nil, id2, d2, &s2)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(id1, id2) {
				t.Fatalf("metric=%v qi=%d ids mismatch: %v vs %v", metric, qi, id1, id2)
			}
			for i := range d1 {
				if math.Float32bits(d1[i]) != math.Float32bits(d2[i]) {
					t.Fatalf("metric=%v qi=%d dist mismatch", metric, qi)
				}
			}
		}
		// Fail-closed corruption tests on first metric.
		if metric == MetricL2 {
			for cut := 0; cut < len(raw); cut += 199 {
				if _, err := UnmarshalIVFRaBitQ(raw[:cut]); err == nil {
					t.Fatalf("expected error on truncation cut=%d", cut)
				}
			}
			bad := slices.Clone(raw)
			bad[len(bad)-1] ^= 0x01
			if _, err := UnmarshalIVFRaBitQ(bad); err == nil {
				t.Fatal("expected CRC error")
			}
			bad = slices.Clone(raw)
			bad[6] = 1 << 2
			if _, err := UnmarshalIVFRaBitQ(bad); err == nil {
				t.Fatal("expected reserved byte error")
			}
		}
	}
}

func FuzzIVFRaBitQ(f *testing.F) {
	f.Add([]byte{3, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20})
	f.Add([]byte{24, 0xff, 0xaa, 0x55, 0x00, 0x13, 0x37, 0xde, 0xad, 0xbe, 0xef})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = UnmarshalIVFRaBitQ(data)
		if len(data) < 5 {
			return
		}
		words := 1 + int(data[0])%32
		codes4 := make([]uint64, 4*words)
		planes := make([]uint64, 4*words)
		pos := 1
		fill := func(dst []uint64) {
			for i := range dst {
				var v uint64
				for b := range 8 {
					v |= uint64(data[pos%len(data)]) << (b * 8)
					pos++
				}
				dst[i] = v
			}
		}
		fill(codes4)
		fill(planes)
		var got, want [4]uint32
		rabitqFastScan4Impl(codes4, planes, words, &got)
		rabitqFastScan4Scalar(codes4, planes, words, &want)
		if got != want {
			t.Fatalf("words=%d: fastscan4=%v want=%v", words, got, want)
		}
	})
}

func TestIVFRaBitQZeroAllocs(t *testing.T) {
	const n, dim = 1024, 384
	vecs, _, centers := makeClusteredGaussians(n, dim, 33, 16, nil)
	qvecs, _, _ := makeClusteredGaussians(1, dim, 44, 16, centers)
	idx, err := BuildIVFRaBitQ(vecs, n, dim, 16, 8, MetricL2, 99)
	if err != nil {
		t.Fatal(err)
	}
	var scratch IVFRaBitQScratch
	ids := make([]uint32, 0, 10)
	dists := make([]float32, 0, 10)
	qv := qvecs[:dim]

	run := func() {
		var err error
		ids, dists, err = idx.SearchInto(qv, 4, 10, 40, nil, ids, dists, &scratch)
		if err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		run()
	}
	if allocs := testing.AllocsPerRun(50, run); allocs != 0 {
		t.Fatalf("IVFRaBitQ.SearchInto: %.1f allocs/run, want 0", allocs)
	}

	runRerank := func() {
		var err error
		ids, dists, err = idx.SearchInto(qv, 4, 10, 100, vecs, ids, dists, &scratch)
		if err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		runRerank()
	}
	if allocs := testing.AllocsPerRun(50, runRerank); allocs != 0 {
		t.Fatalf("IVFRaBitQ.SearchInto(rerank): %.1f allocs/run, want 0", allocs)
	}
}

func TestIVFRaBitQClusteredMatrix(t *testing.T) {
	if testing.Short() {
		t.Skip("short")
	}
	const n = 10000
	const clusters = 32
	const queries = 50
	const k = 10
	const nprobe = 2
	t.Logf("%-6s %7s %7s %7s %7s %10s %10s %10s", "dim", "f32B", "sq8B", "ivrB/v", "vs_f32", "rawR@10", "rr40R@10", "rr100R@10")
	for _, dim := range []int{128, 384, 768, 1536} {
		vecs, _, centers := makeClusteredGaussians(n, dim, int64(dim)+1, clusters, nil)
		qvecs, _, _ := makeClusteredGaussians(queries, dim, int64(dim)+999, clusters, centers)
		idx, err := BuildIVFRaBitQ(vecs, n, dim, clusters, 10, MetricL2, 0x9e3779b97f4a7c15)
		if err != nil {
			t.Fatal(err)
		}
		var scratch IVFRaBitQScratch
		var gotIDs []uint32
		var gotD []float32
		var sumRaw, sum40, sum100 float64
		for qi := range queries {
			qv := qvecs[qi*dim : (qi+1)*dim]
			want := rabitqExactTopK(vecs, n, dim, qv, k, MetricL2)
			gotIDs, gotD, _ = idx.SearchInto(qv, nprobe, k, 0, nil, gotIDs, gotD, &scratch)
			sumRaw += rabitqRecallAtK(u32ToInts(gotIDs), want)
			gotIDs, gotD, _ = idx.SearchInto(qv, nprobe, k, 40, vecs, gotIDs, gotD, &scratch)
			sum40 += rabitqRecallAtK(u32ToInts(gotIDs), want)
			gotIDs, gotD, _ = idx.SearchInto(qv, nprobe, k, 100, vecs, gotIDs, gotD, &scratch)
			sum100 += rabitqRecallAtK(u32ToInts(gotIDs), want)
		}
		f32B := dim * 4
		sq8B := dim + sq8MetaBytes
		ivrB := idx.BytesPerVector()
		t.Logf("%-6d %7d %7d %7.1f %6.1fx %9.2f%% %9.2f%% %9.2f%%",
			dim, f32B, sq8B, ivrB, float64(f32B)/ivrB,
			100*sumRaw/queries, 100*sum40/queries, 100*sum100/queries)
	}
}

func u32ToInts(s []uint32) []int {
	out := make([]int, len(s))
	for i, v := range s {
		out[i] = int(v)
	}
	return out
}

func TestIVFRaBitQCosineRerankOrder(t *testing.T) {
	const dim = 16
	// Construct vectors spanning exact cosine distances 0, ~0.04, 1, ~1.4, and 2
	// with varying norms so cosine ordering is distinct from L2 and inner product.
	query := make([]float32, dim)
	query[0] = 1.0

	vecs := make([]float32, 8*dim)
	set := func(id int, x, y, z float32) {
		vecs[id*dim] = x
		vecs[id*dim+1] = y
		vecs[id*dim+2] = z
	}
	set(0, -10.0, 0.0, 0.0)   // antipodal, dist = 2.0
	set(1, 0.0, 5.0, 0.0)     // orthogonal, dist = 1.0
	set(2, 100.0, 0.0, 0.0)   // identical direction (huge norm), dist = 0.0
	set(3, -1.0, 1.0, 0.0)    // obtuse, dist = 1 + sqrt(0.5)
	set(4, 0.499, 0.02, 0.0)  // near-identical direction (small norm), dist ~= 0.0008
	set(5, 0.9, 0.43589, 0.0) // close, dist ~= 0.1
	set(6, 0.0, 0.0, 1.0)     // orthogonal, dist = 1.0
	set(7, 0.98, 0.199, 0.0)  // very close, dist ~= 0.02

	idx, err := BuildIVFRaBitQ(vecs, 8, dim, 2, 6, MetricCosine, 42)
	if err != nil {
		t.Fatalf("BuildIVFRaBitQ: %v", err)
	}
	var scratch IVFRaBitQScratch
	ids, dists, err := idx.SearchInto(query, 2, 4, 8, vecs, nil, nil, &scratch)
	if err != nil {
		t.Fatalf("SearchInto rerank: %v", err)
	}
	if len(ids) != 4 {
		t.Fatalf("got %d results, want 4", len(ids))
	}
	// Exact closest 4 vectors must be {2, 4, 7, 5} (with distances ~0, ~0, ~0.02, ~0.1).
	for i := range dists {
		wantD := CosineF32(vecs[int(ids[i])*dim:(int(ids[i])+1)*dim], query)
		if math.Abs(float64(dists[i]-wantD)) > 1e-6 {
			t.Fatalf("rank %d id=%d dist=%v, want exact CosineF32=%v", i, ids[i], dists[i], wantD)
		}
		if i > 0 && dists[i] < dists[i-1] {
			t.Fatalf("distances not ascending: %v", dists)
		}
	}
	if dists[0] > 1e-5 || dists[1] > 1e-2 {
		t.Fatalf("top-2 cosine distances = %v (ids=%v), want [0, ~0.0008] for {2,4}", dists, ids)
	}
	wantTop4 := rabitqExactTopK(vecs, 8, dim, query, 4, MetricCosine)
	for i, w := range wantTop4 {
		if int(ids[i]) != w {
			t.Fatalf("rank %d: got id=%d dist=%v, want exact top-4=%v (got ids=%v)", i, ids[i], dists[i], wantTop4, ids)
		}
	}

	// Short rawVecs must fail closed.
	if _, _, err := idx.SearchInto(query, 2, 4, 8, vecs[:dim], nil, nil, &scratch); err == nil {
		t.Fatal("expected error for truncated rawVecs")
	}

	// Larger clustered test: MetricCosine rerank must match exact cosine top-10 closely
	// and never invert toward the farthest vectors.
	const n, d = 512, 64
	cVecs, _, centers := makeClusteredGaussians(n, d, 9001, 8, nil)
	cQueries, _, _ := makeClusteredGaussians(16, d, 9002, 8, centers)
	cIdx, err := BuildIVFRaBitQ(cVecs, n, d, 8, 8, MetricCosine, 777)
	if err != nil {
		t.Fatal(err)
	}
	var sumRecall float64
	for qi := range 16 {
		qv := cQueries[qi*d : (qi+1)*d]
		want := rabitqExactTopK(cVecs, n, d, qv, 10, MetricCosine)
		ids, dists, err = cIdx.SearchInto(qv, 4, 10, 80, cVecs, ids, dists, &scratch)
		if err != nil {
			t.Fatal(err)
		}
		for i := 1; i < len(dists); i++ {
			if dists[i] < dists[i-1] {
				t.Fatalf("qi=%d distances not ascending: %v", qi, dists)
			}
		}
		sumRecall += rabitqRecallAtK(u32ToInts(ids), want)
	}
	if avg := sumRecall / 16.0; avg < 0.85 {
		t.Fatalf("MetricCosine rerank avg recall@10 = %.3f, want >= 0.85", avg)
	}
}

func BenchmarkIVFRaBitQ(b *testing.B) {
	const n = 10000
	const clusters = 32
	for _, dim := range []int{128, 384, 768, 1536} {
		vecs, _, centers := makeClusteredGaussians(n, dim, int64(dim)+1, clusters, nil)
		qvecs, _, _ := makeClusteredGaussians(1, dim, int64(dim)+999, clusters, centers)
		qv := qvecs[:dim]
		idx, err := BuildIVFRaBitQ(vecs, n, dim, clusters, 10, MetricL2, 0x9e3779b97f4a7c15)
		if err != nil {
			b.Fatal(err)
		}
		var scratch IVFRaBitQScratch
		ids := make([]uint32, 0, 10)
		dists := make([]float32, 0, 10)

		b.Run("dim="+itoa(dim)+"/f32_bruteforce", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				ids = ids[:0]
				dists = dists[:0]
				worst := float32(math.Inf(1))
				for i := range n {
					d := L2SqF32(vecs[i*dim:(i+1)*dim], qv)
					if len(dists) == 10 && d >= worst {
						continue
					}
					ids, dists, worst = insertTopK(ids, dists, 10, uint32(i), d)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N), "ns/q")
		})
		b.Run("dim="+itoa(dim)+"/ivf_rabitq_nprobe2_rr100", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				ids, dists, _ = idx.SearchInto(qv, 2, 10, 100, vecs, ids, dists, &scratch)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N), "ns/q")
			b.ReportMetric(idx.BytesPerVector(), "B/vec")
		})
		b.Run("dim="+itoa(dim)+"/ivf_rabitq_nprobe2_raw", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				ids, dists, _ = idx.SearchInto(qv, 2, 10, 0, nil, ids, dists, &scratch)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N), "ns/q")
			b.ReportMetric(idx.BytesPerVector(), "B/vec")
		})
	}
}
