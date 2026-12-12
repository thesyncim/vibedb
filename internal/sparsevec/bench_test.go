package sparsevec

import (
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func BenchmarkSparseDistance_BGEM3(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	a := makeRandomBGEM3Vec(rng, DefaultBGEM3Dim, 64)
	c := makeRandomBGEM3Vec(rng, DefaultBGEM3Dim, 64)

	b.Run("Dot_SIMD", func(b *testing.B) {
		b.ReportAllocs()
		var sink float32
		for i := 0; i < b.N; i++ {
			sink = Dot(a, c)
		}
		_ = sink
	})
	b.Run("Dot_Scalar", func(b *testing.B) {
		b.ReportAllocs()
		var sink float32
		for i := 0; i < b.N; i++ {
			sink = dotScalar(a.Indices, a.Values, c.Indices, c.Values)
		}
		_ = sink
	})
	b.Run("CosineDistance", func(b *testing.B) {
		b.ReportAllocs()
		var sink float32
		for i := 0; i < b.N; i++ {
			sink = CosineDistance(a, c)
		}
		_ = sink
	})
	b.Run("L2Distance", func(b *testing.B) {
		b.ReportAllocs()
		var sink float32
		for i := 0; i < b.N; i++ {
			sink = L2Distance(a, c)
		}
		_ = sink
	})
}

func BenchmarkSparseCodec_BGEM3(b *testing.B) {
	rng := rand.New(rand.NewSource(43))
	v := makeRandomBGEM3Vec(rng, DefaultBGEM3Dim, 64)
	txt := string(FormatAppend(nil, v))
	binF16, _ := EncodeAppend(nil, v, ValueFloat16)

	var dst SparseVec
	dst.Indices = make([]uint32, 0, 128)
	dst.Values = make([]float32, 0, 128)
	buf := make([]byte, 0, 2048)

	b.Run("ParseInto_Text", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = ParseInto(&dst, txt)
		}
	})
	b.Run("FormatAppend_Text", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			buf = FormatAppend(buf[:0], v)
		}
	})
	b.Run("EncodeAppend_FP16", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			buf, _ = EncodeAppend(buf[:0], v, ValueFloat16)
		}
	})
	b.Run("DecodeView_FP16", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = DecodeView(binF16)
		}
	})
}

// BenchmarkSparseIndex_10k_BGEM3 benchmarks Block-Max MaxScore / WAND search
// on 10,000 x 250,002-dim BGE-M3-shaped sparse vectors (LexSimplex scale),
// reporting ns/op, QPS, B/op, allocs/op, recall@10, and bytes/doc disk size.
func BenchmarkSparseIndex_10k_BGEM3(b *testing.B) {
	const (
		numDocs = 10_000
		dim     = DefaultBGEM3Dim
		k       = 10
	)
	rng := rand.New(rand.NewSource(10001))
	docs := makeBGEM3Corpus(rng, numDocs, dim, 64)
	queries := makeBGEM3Corpus(rng, 32, dim, 32)

	// Precompute exact brute-force ground truth for the 32 benchmark queries.
	truth := make([][]Hit, len(queries))
	for i, q := range queries {
		truth[i] = bruteForceTopK(docs, 1, nil, nil, q, k)
	}

	for _, quant := range []Quantization{QuantU16, QuantU8} {
		idx, err := NewIndex(Config{Dim: dim, Quantization: quant, InitialCapacity: numDocs})
		if err != nil {
			b.Fatal(err)
		}
		for i, d := range docs {
			if err := idx.Insert(uint64(i+1), d); err != nil {
				b.Fatal(err)
			}
		}
		idx.Seal()

		// Measure .vspv disk footprint per doc.
		path := filepath.Join(b.TempDir(), "bench.vspv")
		if err := idx.Save(path); err != nil {
			b.Fatal(err)
		}
		fi, err := os.Stat(path)
		if err != nil {
			b.Fatal(err)
		}
		diskBytesPerDoc := float64(fi.Size()) / float64(numDocs)

		// Compute average recall@10 across all 32 queries.
		scratch := NewSearchScratch()
		var sumExactRec, sumSeismicRec float64
		for i, q := range queries {
			h, err := idx.SearchInto(q, k, nil, scratch)
			if err != nil {
				b.Fatal(err)
			}
			sumExactRec += recallAtK(h, truth[i])

			hs, err := idx.SearchWithOptionsInto(q, k, nil, SearchOptions{
				PruningFactor: 0.92,
				QueryMassCut:  0.95,
			}, scratch)
			if err != nil {
				b.Fatal(err)
			}
			sumSeismicRec += recallAtK(hs, truth[i])
		}
		exactRecall := sumExactRec / float64(len(queries))
		seismicRecall := sumSeismicRec / float64(len(queries))

		b.Run("ExactWAND_"+quant.String(), func(b *testing.B) {
			b.ReportAllocs()
			sc := NewSearchScratch()
			_, _ = idx.SearchInto(queries[0], k, nil, sc)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _ = idx.SearchInto(queries[i%len(queries)], k, nil, sc)
			}
			b.StopTimer()
			b.ReportMetric(exactRecall, "recall@10")
			b.ReportMetric(diskBytesPerDoc, "diskB/doc")
		})

		b.Run("SeismicFast_"+quant.String(), func(b *testing.B) {
			b.ReportAllocs()
			opts := SearchOptions{PruningFactor: 0.92, QueryMassCut: 0.95}
			sc := NewSearchScratch()
			_, _ = idx.SearchWithOptionsInto(queries[0], k, nil, opts, sc)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _ = idx.SearchWithOptionsInto(queries[i%len(queries)], k, nil, opts, sc)
			}
			b.StopTimer()
			b.ReportMetric(seismicRecall, "recall@10")
			b.ReportMetric(diskBytesPerDoc, "diskB/doc")
		})
	}
}
