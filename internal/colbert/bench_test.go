package colbert

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// BenchmarkColBERT_Rerank100 benchmarks 100-candidate ColBERT MaxSim reranking
// (32 query tokens x 128 doc tokens) across both 128-dim ColBERTv2 and 1024-dim
// BGE-M3 multi-vector embeddings, reporting latency, B/op, allocs/op, diskB/doc,
// and recall@10 vs exact F32.
func BenchmarkColBERT_Rerank100(b *testing.B) {
	const (
		numCands = 100
		nQ       = 32
		nD       = 128
		k        = 10
	)

	for _, dim := range []int{DefaultColBERTDim, DefaultBGEM3Dim} {
		rng := rand.New(rand.NewSource(int64(dim) * 101))
		docs, queries := makeClusteredColBERTData(rng, numCands, 8, nQ, nD, dim)
		cands := make([]uint64, numCands)
		for i := range docs {
			cands[i] = uint64(i + 1)
		}

		// Exact F32 reference rankings.
		f32Idx, err := New(Config{Dim: dim, Quantization: QuantF32, InitialDocs: numCands, InitialTokens: numCands * nD})
		if err != nil {
			b.Fatal(err)
		}
		for i, d := range docs {
			if err := f32Idx.Insert(uint64(i+1), d); err != nil {
				b.Fatal(err)
			}
		}
		refScratch := NewSearchScratch()
		truth := make([][]Hit, len(queries))
		for qi, q := range queries {
			h, err := f32Idx.RerankInto(q, cands, k, refScratch)
			if err != nil {
				b.Fatal(err)
			}
			truth[qi] = append([]Hit(nil), h...)
		}

		modes := []Quantization{QuantSQ8, Quant2Bit, QuantBinary, QuantF32}
		for _, quant := range modes {
			idx, err := New(Config{Dim: dim, Quantization: quant, InitialDocs: numCands, InitialTokens: numCands * nD})
			if err != nil {
				b.Fatal(err)
			}
			for i, d := range docs {
				if err := idx.Insert(uint64(i+1), d); err != nil {
					b.Fatal(err)
				}
			}

			path := filepath.Join(b.TempDir(), fmt.Sprintf("d%d_%s.vcolb", dim, quant))
			if err := idx.Save(path); err != nil {
				b.Fatal(err)
			}
			fi, err := os.Stat(path)
			if err != nil {
				b.Fatal(err)
			}
			diskBytesPerDoc := float64(fi.Size()) / float64(numCands)

			var recSum float64
			for qi, q := range queries {
				h, err := idx.RerankInto(q, cands, k, refScratch)
				if err != nil {
					b.Fatal(err)
				}
				recSum += recallAtK(h, truth[qi])
			}
			avgRecall := recSum / float64(len(queries))

			b.Run(fmt.Sprintf("Dim%d_%s", dim, quant), func(b *testing.B) {
				b.ReportAllocs()
				sc := NewSearchScratch()
				_, _ = idx.RerankInto(queries[0], cands, k, sc)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					_, _ = idx.RerankInto(queries[i%len(queries)], cands, k, sc)
				}
				b.StopTimer()
				b.ReportMetric(avgRecall, "recall@10")
				b.ReportMetric(diskBytesPerDoc, "diskB/doc")
			})
		}
	}
}
