package hnsw

import (
	"math"
	"math/rand"
	"slices"
	"testing"
)

func TestRaBitQExDifferentialAndRoundTrip(t *testing.T) {
	// 1. Differential parity for 16-vector LUT FastScan (crosses 128-group flush boundary).
	rng := rand.New(rand.NewSource(2025))
	for _, groups := range []int{1, 2, 7, 16, 127, 128, 129, 255, 256, 384, 512} {
		blk := make([]byte, groups*16)
		lut := make([]byte, groups*32)
		rng.Read(blk)
		rng.Read(lut)
		var got, want [16]uint32
		rabitqLUTScan16Impl(blk, lut, groups, &got)
		rabitqLUTScan16Scalar(blk, lut, groups, &want)
		if got != want {
			t.Fatalf("groups=%d: rabitqLUTScan16Impl=%v want=%v", groups, got, want)
		}
	}

	// 2. Differential parity for 4-vector 1-bit FastScan (crosses 15-step flush boundary).
	for _, words := range []int{1, 2, 3, 4, 15, 16, 29, 30, 31, 32, 33, 48, 64} {
		codes4 := make([]uint64, 4*words)
		planes := make([]uint64, 4*words)
		for i := range codes4 {
			codes4[i] = rng.Uint64()
		}
		for i := range planes {
			planes[i] = rng.Uint64()
		}
		var got, want [4]uint32
		rabitqFastScan4Impl(codes4, planes, words, &got)
		rabitqFastScan4Scalar(codes4, planes, words, &want)
		if got != want {
			t.Fatalf("words=%d: rabitqFastScan4Impl=%v want=%v", words, got, want)
		}
	}

	// 3. Marshal/Unmarshal round-trip + fail-closed corruption checks.
	for _, bitsPerDim := range []int{2, 4} {
		for _, dim := range []int{17, 128, 384} {
			for _, metric := range []Metric{MetricL2, MetricCosine, MetricInnerProduct} {
				const n = 53 // non-multiple of 16 to cover partial tail block
				vecs, centroid, _ := makeClusteredGaussians(n, dim, int64(dim*10+bitsPerDim), 4, nil)
				store, err := NewRaBitQExStore(dim, bitsPerDim, metric, 0xabcdef1234, centroid)
				if err != nil {
					t.Fatalf("b=%d d=%d m=%v: %v", bitsPerDim, dim, metric, err)
				}
				store.Reserve(n + 1)
				var sc RaBitQExScratch
				for i := range n {
					if _, err := store.Add(vecs[i*dim:(i+1)*dim], &sc); err != nil {
						t.Fatal(err)
					}
				}
				// Zero vector must not panic or produce NaN.
				if _, err := store.Add(make([]float32, dim), &sc); err != nil {
					t.Fatal(err)
				}
				raw := store.MarshalAppend(nil)
				dec, err := UnmarshalRaBitQEx(raw)
				if err != nil {
					t.Fatalf("b=%d d=%d m=%v Unmarshal: %v", bitsPerDim, dim, metric, err)
				}
				var q1, q2 RaBitQExQuery
				if err := store.PrepareQueryInto(&q1, vecs[:dim]); err != nil {
					t.Fatal(err)
				}
				if err := dec.PrepareQueryInto(&q2, vecs[:dim]); err != nil {
					t.Fatal(err)
				}
				d1 := store.BatchDistancesInto(nil, &q1)
				d2 := dec.BatchDistancesInto(nil, &q2)
				for i := range d1 {
					if math.Float32bits(d1[i]) != math.Float32bits(d2[i]) || math.IsNaN(float64(d1[i])) {
						t.Fatalf("b=%d d=%d m=%v id=%d mismatch: %g vs %g", bitsPerDim, dim, metric, i, d1[i], d2[i])
					}
				}
				if bitsPerDim == 4 && dim == 128 && metric == MetricL2 {
					for cut := 0; cut < len(raw); cut += 173 {
						if _, err := UnmarshalRaBitQEx(raw[:cut]); err == nil {
							t.Fatalf("expected error on truncation cut=%d", cut)
						}
					}
					bad := slices.Clone(raw)
					bad[len(bad)-1] ^= 0x01
					if _, err := UnmarshalRaBitQEx(bad); err == nil {
						t.Fatal("expected CRC failure")
					}
					bad = slices.Clone(raw)
					bad[6] = 3 // invalid bitsPerDim
					if _, err := UnmarshalRaBitQEx(bad); err == nil {
						t.Fatal("expected invalid bits failure")
					}
					bad = slices.Clone(raw)
					bad[7] = 1 << 5 // unknown flag
					if _, err := UnmarshalRaBitQEx(bad); err == nil {
						t.Fatal("expected unknown flag failure")
					}
					bad = slices.Clone(raw)
					bad[28] = 1 // non-zero reserved byte
					if _, err := UnmarshalRaBitQEx(bad); err == nil {
						t.Fatal("expected reserved byte failure")
					}
				}
			}
		}
	}
}

func TestRaBitQExZeroAllocs(t *testing.T) {
	const n, dim = 512, 768
	vecs, centroid, _ := makeClusteredGaussians(n, dim, 101, 8, nil)
	qv := vecs[:dim]
	for _, bitsPerDim := range []int{2, 4} {
		store, err := NewRaBitQExStore(dim, bitsPerDim, MetricL2, 555, centroid)
		if err != nil {
			t.Fatal(err)
		}
		store.Reserve(n)
		var sc RaBitQExScratch
		for i := range n {
			if _, err := store.Add(vecs[i*dim:(i+1)*dim], &sc); err != nil {
				t.Fatal(err)
			}
		}
		var q RaBitQExQuery
		dists := make([]float32, n)
		topIDs := make([]int, 0, 10)
		topDists := make([]float32, 0, 10)
		run := func() {
			if err := store.PrepareQueryInto(&q, qv); err != nil {
				t.Fatal(err)
			}
			dists = store.BatchDistancesInto(dists, &q)
			topIDs, topDists = store.TopKInto(&q, 10, topIDs, topDists)
		}
		for range 4 {
			run()
		}
		if allocs := testing.AllocsPerRun(50, run); allocs != 0 {
			t.Fatalf("RaBitQEx B=%d query+batch+topK: %.1f allocs/run, want 0", bitsPerDim, allocs)
		}
		s2, _ := NewRaBitQExStore(dim, bitsPerDim, MetricL2, 555, centroid)
		s2.Reserve(64)
		addRun := func() {
			s2.count = 0
			s2.blocks = s2.blocks[:0]
			s2.meta = s2.meta[:0]
			if _, err := s2.Add(qv, &sc); err != nil {
				t.Fatal(err)
			}
		}
		for range 4 {
			addRun()
		}
		if allocs := testing.AllocsPerRun(50, addRun); allocs != 0 {
			t.Fatalf("RaBitQEx B=%d Add: %.1f allocs/run, want 0", bitsPerDim, allocs)
		}
	}
}

func TestRaBitQExRecallAndSpaceMatrix(t *testing.T) {
	if testing.Short() {
		t.Skip("short")
	}
	const queries = 50
	const k = 10
	t.Log("--- RaBitQ-ex isotropic / intra-cluster residual (n=1000, zero float32 rerank!) ---")
	t.Logf("%-6s %4s %7s %7s %7s %10s %10s %10s %8s", "dim", "bits", "f32B", "rbqB", "vs_f32", "rawR@10", "rr40R@10", "rr100R@10", "relErr")
	for _, dim := range []int{128, 384, 768, 1536} {
		const n = 1000
		vecs, centroid, centers := makeClusteredGaussians(n, dim, int64(dim)+77, 1, nil)
		qvecs, _, _ := makeClusteredGaussians(queries, dim, int64(dim)+888, 1, centers)
		for qi := range queries {
			for d := range dim {
				qvecs[qi*dim+d] = 0.7*vecs[qi*dim+d] + 0.3*qvecs[qi*dim+d]
			}
		}
		for _, bitsPerDim := range []int{2, 4} {
			store, err := NewRaBitQExStore(dim, bitsPerDim, MetricL2, 0x9e3779b97f4a7c15, centroid)
			if err != nil {
				t.Fatal(err)
			}
			store.Reserve(n)
			var sc RaBitQExScratch
			for i := range n {
				if _, err := store.Add(vecs[i*dim:(i+1)*dim], &sc); err != nil {
					t.Fatal(err)
				}
			}
			var q RaBitQExQuery
			var dists []float32
			var candIDs []int
			var candDists []float32
			var sumRaw, sum40, sum100, sumRelErr float64
			for qi := range queries {
				qv := qvecs[qi*dim : (qi+1)*dim]
				want := rabitqExactTopK(vecs, n, dim, qv, k, MetricL2)
				_ = store.PrepareQueryInto(&q, qv)
				dists = store.BatchDistancesInto(dists, &q)
				trueD := L2SqF32(vecs[qi*dim:(qi+1)*dim], qv)
				if trueD > 0 {
					sumRelErr += math.Abs(float64(dists[qi]-trueD)) / float64(trueD)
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
			rbqB := store.BytesPerVector()
			t.Logf("%-6d %4d %7d %7d %6.2fx %9.2f%% %9.2f%% %9.2f%% %7.2f%%",
				dim, bitsPerDim, f32B, rbqB, float64(f32B)/float64(rbqB),
				100*sumRaw/queries, 100*sum40/queries, 100*sum100/queries, 100*sumRelErr/queries)
		}
	}

	t.Log("--- RaBitQ-ex clustered 10K (32 clusters, global centroid, zero rerank!) ---")
	t.Logf("%-6s %4s %7s %7s %7s %10s %10s %10s", "dim", "bits", "f32B", "rbqB", "vs_f32", "rawR@10", "rr40R@10", "rr100R@10")
	for _, dim := range []int{128, 384, 768, 1536} {
		const n = 10000
		vecs, centroid, centers := makeClusteredGaussians(n, dim, int64(dim)+1, 32, nil)
		qvecs, _, _ := makeClusteredGaussians(queries, dim, int64(dim)+999, 32, centers)
		for _, bitsPerDim := range []int{2, 4} {
			store, _ := NewRaBitQExStore(dim, bitsPerDim, MetricL2, 0x9e3779b97f4a7c15, centroid)
			store.Reserve(n)
			var sc RaBitQExScratch
			for i := range n {
				_, _ = store.Add(vecs[i*dim:(i+1)*dim], &sc)
			}
			var q RaBitQExQuery
			var candIDs []int
			var candDists []float32
			var sumRaw, sum40, sum100 float64
			for qi := range queries {
				qv := qvecs[qi*dim : (qi+1)*dim]
				want := rabitqExactTopK(vecs, n, dim, qv, k, MetricL2)
				_ = store.PrepareQueryInto(&q, qv)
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
			rbqB := store.BytesPerVector()
			t.Logf("%-6d %4d %7d %7d %6.2fx %9.2f%% %9.2f%% %9.2f%%",
				dim, bitsPerDim, f32B, rbqB, float64(f32B)/float64(rbqB),
				100*sumRaw/queries, 100*sum40/queries, 100*sum100/queries)
		}
	}
}

func FuzzRaBitQEx(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18})
	f.Add([]byte{129, 0xff, 0xaa, 0x55, 0x00, 0x13, 0x37, 0xde, 0xad, 0xbe, 0xef})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = UnmarshalRaBitQEx(data)
		if len(data) < 4 {
			return
		}
		groups := 1 + int(data[0])%260
		blk := make([]byte, groups*16)
		lut := make([]byte, groups*32)
		pos := 1
		for i := range blk {
			blk[i] = data[pos%len(data)]
			pos++
		}
		for i := range lut {
			lut[i] = data[pos%len(data)]
			pos++
		}
		var got, want [16]uint32
		rabitqLUTScan16Impl(blk, lut, groups, &got)
		rabitqLUTScan16Scalar(blk, lut, groups, &want)
		if got != want {
			t.Fatalf("groups=%d: got=%v want=%v", groups, got, want)
		}
	})
}

func BenchmarkRaBitQEx(b *testing.B) {
	const n = 4096
	for _, dim := range []int{128, 384, 768, 1536} {
		vecs, centroid, _ := makeClusteredGaussians(n, dim, int64(dim), 16, nil)
		qv := vecs[:dim]
		dists := make([]float32, n)
		topIDs := make([]int, 0, 10)
		topDists := make([]float32, 0, 10)

		s1, _ := NewRaBitQStore(dim, MetricL2, 12345, centroid)
		s1.Reserve(n)
		var sc1 RaBitQScratch
		for i := range n {
			_, _ = s1.Add(vecs[i*dim:(i+1)*dim], &sc1)
		}
		var q1 RaBitQQuery
		_ = s1.PrepareQueryInto(&q1, qv)

		s2, _ := NewRaBitQExStore(dim, 2, MetricL2, 12345, centroid)
		s2.Reserve(n)
		var scEx RaBitQExScratch
		for i := range n {
			_, _ = s2.Add(vecs[i*dim:(i+1)*dim], &scEx)
		}
		var q2 RaBitQExQuery
		_ = s2.PrepareQueryInto(&q2, qv)

		s4, _ := NewRaBitQExStore(dim, 4, MetricL2, 12345, centroid)
		s4.Reserve(n)
		for i := range n {
			_, _ = s4.Add(vecs[i*dim:(i+1)*dim], &scEx)
		}
		var q4 RaBitQExQuery
		_ = s4.PrepareQueryInto(&q4, qv)

		b.Run("dim="+itoa(dim)+"/f32_l2sq", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for i := range n {
					dists[i] = L2SqF32(vecs[i*dim:(i+1)*dim], qv)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/vec")
			b.ReportMetric(float64(dim*4), "B/vec")
		})
		b.Run("dim="+itoa(dim)+"/rabitq_b1_batch", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				dists = s1.BatchDistancesInto(dists, &q1)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/vec")
			b.ReportMetric(float64(s1.BytesPerVector()), "B/vec")
		})
		b.Run("dim="+itoa(dim)+"/rabitq_ex_b2_batch", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				dists = s2.BatchDistancesInto(dists, &q2)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/vec")
			b.ReportMetric(float64(s2.BytesPerVector()), "B/vec")
		})
		b.Run("dim="+itoa(dim)+"/rabitq_ex_b4_batch", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				dists = s4.BatchDistancesInto(dists, &q4)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/vec")
			b.ReportMetric(float64(s4.BytesPerVector()), "B/vec")
		})
		b.Run("dim="+itoa(dim)+"/rabitq_ex_b4_topk10", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				topIDs, topDists = s4.TopKInto(&q4, 10, topIDs, topDists)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/vec")
			b.ReportMetric(float64(s4.BytesPerVector()), "B/vec")
		})
	}
}
