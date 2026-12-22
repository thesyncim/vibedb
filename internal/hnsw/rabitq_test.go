package hnsw

import (
	"math"
	"math/rand"
	"slices"
	"testing"
)

func makeClusteredGaussians(n, dim int, seed int64, clusters int, reuseCenters []float32) (vecs, centroid, centers []float32) {
	rng := rand.New(rand.NewSource(seed))
	if reuseCenters != nil {
		centers = reuseCenters
	} else {
		centers = make([]float32, clusters*dim)
		for i := range centers {
			centers[i] = float32(rng.NormFloat64() * 2.0)
		}
	}
	vecs = make([]float32, n*dim)
	centroid = make([]float32, dim)
	for i := range n {
		c := (i % clusters) * dim
		off := i * dim
		for d := range dim {
			v := centers[c+d] + float32(rng.NormFloat64()*0.35)
			vecs[off+d] = v
			centroid[d] += v
		}
	}
	inv := float32(1.0 / float64(n))
	for d := range dim {
		centroid[d] *= inv
	}
	return vecs, centroid, centers
}

func rabitqExactTopK(vecs []float32, n, dim int, q []float32, k int, metric Metric) []int {
	type pair struct {
		id int
		d  float32
	}
	res := make([]pair, n)
	for i := range n {
		v := vecs[i*dim : (i+1)*dim]
		var d float32
		switch metric {
		case MetricL2:
			d = L2SqF32(v, q)
		case MetricCosine:
			d = 1 - CosineF32(v, q)
		default:
			d = -DotF32(v, q)
		}
		res[i] = pair{i, d}
	}
	slices.SortFunc(res, func(a, b pair) int {
		if a.d < b.d {
			return -1
		}
		if a.d > b.d {
			return 1
		}
		return 0
	})
	out := make([]int, k)
	for i := range k {
		out[i] = res[i].id
	}
	return out
}

func rabitqRecallAtK(got, want []int) float64 {
	hit := 0
	for _, w := range want {
		for _, g := range got {
			if g == w {
				hit++
				break
			}
		}
	}
	return float64(hit) / float64(len(want))
}

func TestRaBitQOrthogonalityAndRoundTrip(t *testing.T) {
	for _, dim := range []int{1, 17, 64, 128, 384, 768, 1536} {
		s, err := NewRaBitQStore(dim, MetricL2, 0x12345, nil)
		if err != nil {
			t.Fatalf("dim=%d: %v", dim, err)
		}
		rng := rand.New(rand.NewSource(int64(dim)))
		a := make([]float32, dim)
		b := make([]float32, dim)
		for i := range dim {
			a[i] = float32(rng.NormFloat64())
			b[i] = float32(rng.NormFloat64())
		}
		dotBefore := DotF32(a, b)
		normABefore := NormSqF32(a)
		s.rotate(a)
		s.rotate(b)
		dotAfter := DotF32(a, b)
		normAAfter := NormSqF32(a)
		if math.Abs(float64(dotBefore-dotAfter)) > 1e-3*float64(dim) ||
			math.Abs(float64(normABefore-normAAfter)) > 1e-3*float64(dim) {
			t.Fatalf("dim=%d FWHT not orthogonal: dot %.4f->%.4f norm %.4f->%.4f",
				dim, dotBefore, dotAfter, normABefore, normAAfter)
		}
	}

	// Marshal / Unmarshal + fail-closed corruption checks.
	const n, dim = 64, 384
	vecs, centroid, _ := makeClusteredGaussians(n, dim, 7, 4, nil)
	store, err := NewRaBitQStore(dim, MetricL2, 42, centroid)
	if err != nil {
		t.Fatal(err)
	}
	var scratch RaBitQScratch
	for i := range n {
		if _, err := store.Add(vecs[i*dim:(i+1)*dim], &scratch); err != nil {
			t.Fatal(err)
		}
	}
	// Verify zero vector does not panic or emit NaN.
	if _, err := store.Add(make([]float32, dim), &scratch); err != nil {
		t.Fatal(err)
	}
	raw := store.MarshalAppend(nil)
	decoded, err := UnmarshalRaBitQ(raw)
	if err != nil {
		t.Fatalf("UnmarshalRaBitQ: %v", err)
	}
	var q1, q2 RaBitQQuery
	if err := store.PrepareQueryInto(&q1, vecs[:dim]); err != nil {
		t.Fatal(err)
	}
	if err := decoded.PrepareQueryInto(&q2, vecs[:dim]); err != nil {
		t.Fatal(err)
	}
	for i := range store.Len() {
		d1 := store.Distance(&q1, i)
		d2 := decoded.Distance(&q2, i)
		if math.Float32bits(d1) != math.Float32bits(d2) || math.IsNaN(float64(d1)) {
			t.Fatalf("round-trip dist mismatch id=%d: %g vs %g", i, d1, d2)
		}
	}
	// Corruption checks.
	for cut := range len(raw) {
		if _, err := UnmarshalRaBitQ(raw[:cut]); err == nil {
			t.Fatalf("expected error on truncation cut=%d", cut)
		}
	}
	bad := slices.Clone(raw)
	bad[len(bad)-1] ^= 0x01
	if _, err := UnmarshalRaBitQ(bad); err == nil {
		t.Fatal("expected CRC failure")
	}
	bad = slices.Clone(raw)
	bad[6] = 1 << 4
	if _, err := UnmarshalRaBitQ(bad); err == nil {
		t.Fatal("expected unknown flag failure")
	}
}

func FuzzRaBitQSIMD(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20})
	f.Add([]byte{0xff, 0xaa, 0x55, 0x00, 0x13, 0x37, 0xde, 0xad, 0xbe, 0xef})
	f.Fuzz(func(t *testing.T, data []byte) {
		// Fail-closed UnmarshalRaBitQ on arbitrary bytes.
		_, _ = UnmarshalRaBitQ(data)

		// Differential parity: NEON/AVX2 rabitqDot4Impl == rabitqDot4Scalar bit-for-bit.
		if len(data) < 5 {
			return
		}
		words := 1 + int(data[0])%40
		code := make([]uint64, words)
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
		fill(code)
		fill(planes)
		if got, want := rabitqDot4Impl(code, planes, words), rabitqDot4Scalar(code, planes, words); got != want {
			t.Fatalf("words=%d: rabitqDot4Impl=%d want=%d", words, got, want)
		}
	})
}

func TestRaBitQZeroAllocs(t *testing.T) {
	const n, dim = 512, 768
	vecs, centroid, _ := makeClusteredGaussians(n, dim, 99, 8, nil)
	store, err := NewRaBitQStore(dim, MetricL2, 123, centroid)
	if err != nil {
		t.Fatal(err)
	}
	store.Reserve(n)
	var scratch RaBitQScratch
	for i := range n {
		if _, err := store.Add(vecs[i*dim:(i+1)*dim], &scratch); err != nil {
			t.Fatal(err)
		}
	}
	var q RaBitQQuery
	dists := make([]float32, n)
	topIDs := make([]int, 0, 10)
	topDists := make([]float32, 0, 10)
	queryVec := vecs[:dim]

	run := func() {
		if err := store.PrepareQueryInto(&q, queryVec); err != nil {
			t.Fatal(err)
		}
		_ = store.Distance(&q, 7)
		dists = store.BatchDistancesInto(dists, &q)
		topIDs, topDists = store.TopKInto(&q, 10, topIDs, topDists)
	}
	for range 4 {
		run()
	}
	if allocs := testing.AllocsPerRun(50, run); allocs != 0 {
		t.Fatalf("RaBitQ query+dist+batch+topK: %.1f allocs/run, want 0", allocs)
	}
	// Verify Add itself is zero allocs once reserved.
	s2, _ := NewRaBitQStore(dim, MetricL2, 123, centroid)
	s2.Reserve(64)
	addRun := func() {
		s2.count = 0
		s2.codes = s2.codes[:0]
		s2.meta = s2.meta[:0]
		_, _ = s2.Add(queryVec, &scratch)
	}
	for range 4 {
		addRun()
	}
	if allocs := testing.AllocsPerRun(50, addRun); allocs != 0 {
		t.Fatalf("RaBitQ.Add: %.1f allocs/run, want 0", allocs)
	}
}

func TestRaBitQRecallAndSpaceMatrix(t *testing.T) {
	if testing.Short() {
		t.Skip("short")
	}
	const n = 10000
	const queries = 50
	const k = 10
	t.Logf("%-6s %7s %7s %7s %7s %10s %10s %10s", "dim", "f32B", "sq8B", "rbqB", "vs_f32", "rawR@10", "rr40R@10", "rr100R@10")
	for _, dim := range []int{128, 384, 768, 1536} {
		vecs, centroid, centers := makeClusteredGaussians(n, dim, int64(dim)+1, 32, nil)
		qvecs, _, _ := makeClusteredGaussians(queries, dim, int64(dim)+999, 32, centers)
		store, err := NewRaBitQStore(dim, MetricL2, 0x9e3779b97f4a7c15, centroid)
		if err != nil {
			t.Fatal(err)
		}
		store.Reserve(n)
		var scratch RaBitQScratch
		for i := range n {
			if _, err := store.Add(vecs[i*dim:(i+1)*dim], &scratch); err != nil {
				t.Fatal(err)
			}
		}
		var q RaBitQQuery
		var candIDs []int
		var candDists []float32
		var sumRaw, sum40, sum100 float64
		for qi := range queries {
			qv := qvecs[qi*dim : (qi+1)*dim]
			want := rabitqExactTopK(vecs, n, dim, qv, k, MetricL2)
			_ = store.PrepareQueryInto(&q, qv)
			candIDs, candDists = store.TopKInto(&q, 100, candIDs, candDists)
			sumRaw += rabitqRecallAtK(candIDs[:k], want)

			// Rerank top-40 and top-100 with exact L2.
			rerank := func(m int) []int {
				type p struct {
					id int
					d  float32
				}
				buf := make([]p, m)
				for i := range m {
					id := candIDs[i]
					buf[i] = p{id, L2SqF32(vecs[id*dim:(id+1)*dim], qv)}
				}
				slices.SortFunc(buf, func(a, b p) int {
					if a.d < b.d {
						return -1
					}
					if a.d > b.d {
						return 1
					}
					return 0
				})
				out := make([]int, k)
				for i := range k {
					out[i] = buf[i].id
				}
				return out
			}
			sum40 += rabitqRecallAtK(rerank(40), want)
			sum100 += rabitqRecallAtK(rerank(100), want)
		}
		f32B := dim * 4
		sq8B := dim + sq8MetaBytes
		rbqB := store.BytesPerVector()
		t.Logf("%-6d %7d %7d %7d %6.1fx %9.2f%% %9.2f%% %9.2f%%",
			dim, f32B, sq8B, rbqB, float64(f32B)/float64(rbqB),
			100*sumRaw/queries, 100*sum40/queries, 100*sum100/queries)
	}
	// Also print per-cluster (IVF-RaBitQ residual) recall@10 and global-centered correlation.
	t.Log("--- isotropic / IVF-RaBitQ residual (1 cluster, n=1000, realistic intra-cluster residual) ---")
	t.Logf("%-6s %7s %7s %7s %7s %10s %10s %10s %8s", "dim", "f32B", "sq8B", "rbqB", "vs_f32", "rawR@10", "rr40R@10", "rr100R@10", "relErr")
	for _, dim := range []int{128, 384, 768, 1536} {
		const isoN = 1000
		vecs, centroid, centers := makeClusteredGaussians(isoN, dim, int64(dim)+77, 1, nil)
		qvecs, _, _ := makeClusteredGaussians(queries, dim, int64(dim)+888, 1, centers)
		// Slightly tighten queries toward one real vector direction to match ANN workloads.
		for qi := range queries {
			for d := range dim {
				qvecs[qi*dim+d] = 0.7*vecs[qi*dim+d] + 0.3*qvecs[qi*dim+d]
			}
		}
		store, _ := NewRaBitQStore(dim, MetricL2, 0x9e3779b97f4a7c15, centroid)
		store.Reserve(isoN)
		var scratch RaBitQScratch
		for i := range isoN {
			_, _ = store.Add(vecs[i*dim:(i+1)*dim], &scratch)
		}
		var q RaBitQQuery
		var candIDs []int
		var candDists []float32
		var sumRaw, sum40, sum100, sumRelErr float64
		for qi := range queries {
			qv := qvecs[qi*dim : (qi+1)*dim]
			want := rabitqExactTopK(vecs, isoN, dim, qv, k, MetricL2)
			_ = store.PrepareQueryInto(&q, qv)
			// Check relative L2Sq error on sample vector.
			estD := store.Distance(&q, qi)
			trueD := L2SqF32(vecs[qi*dim:(qi+1)*dim], qv)
			if trueD > 0 {
				sumRelErr += math.Abs(float64(estD-trueD)) / float64(trueD)
			}
			candIDs, candDists = store.TopKInto(&q, 100, candIDs, candDists)
			sumRaw += rabitqRecallAtK(candIDs[:k], want)
			rerank := func(m int) []int {
				type p struct {
					id int
					d  float32
				}
				buf := make([]p, m)
				for i := range m {
					id := candIDs[i]
					buf[i] = p{id, L2SqF32(vecs[id*dim:(id+1)*dim], qv)}
				}
				slices.SortFunc(buf, func(a, b p) int {
					if a.d < b.d {
						return -1
					}
					if a.d > b.d {
						return 1
					}
					return 0
				})
				out := make([]int, k)
				for i := range k {
					out[i] = buf[i].id
				}
				return out
			}
			sum40 += rabitqRecallAtK(rerank(40), want)
			sum100 += rabitqRecallAtK(rerank(100), want)
		}
		f32B := dim * 4
		sq8B := dim + sq8MetaBytes
		rbqB := store.BytesPerVector()
		t.Logf("%-6d %7d %7d %7d %6.1fx %9.2f%% %9.2f%% %9.2f%% %7.2f%%",
			dim, f32B, sq8B, rbqB, float64(f32B)/float64(rbqB),
			100*sumRaw/queries, 100*sum40/queries, 100*sum100/queries, 100*sumRelErr/queries)
	}
}

func BenchmarkRaBitQ(b *testing.B) {
	const n = 4096
	for _, dim := range []int{128, 384, 768, 1536} {
		vecs, centroid, _ := makeClusteredGaussians(n, dim, int64(dim), 16, nil)
		store, _ := NewRaBitQStore(dim, MetricL2, 12345, centroid)
		store.Reserve(n)
		var scratch RaBitQScratch
		for i := range n {
			_, _ = store.Add(vecs[i*dim:(i+1)*dim], &scratch)
		}
		var q RaBitQQuery
		qv := vecs[:dim]
		_ = store.PrepareQueryInto(&q, qv)
		dists := make([]float32, n)

		// SQ8 baseline slab.
		sqCodes := make([]byte, n*dim)
		sqMetas := make([]sq8Meta, n)
		for i := range n {
			sqMetas[i] = quantizeSQ8Signed(vecs[i*dim:(i+1)*dim], sqCodes[i*dim:(i+1)*dim])
		}
		qSQ := make([]byte, dim)
		qSQMeta := quantizeSQ8Signed(qv, qSQ)

		b.Run("dim="+itoa(dim)+"/f32_l2sq", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for i := range n {
					dists[i] = L2SqF32(vecs[i*dim:(i+1)*dim], qv)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/vec")
		})
		b.Run("dim="+itoa(dim)+"/sq8_dot", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for i := range n {
					_ = dotSQ8SignedBytes(sqCodes[i*dim:(i+1)*dim], qSQ)
					_ = sqMetas[i]
					_ = qSQMeta
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/vec")
		})
		b.Run("dim="+itoa(dim)+"/rabitq_batch", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				dists = store.BatchDistancesInto(dists, &q)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/vec")
			b.ReportMetric(float64(store.BytesPerVector()), "B/vec")
		})
	}
}

func itoa(v int) string {
	var buf [12]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
