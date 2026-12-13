//go:build !race

package hnsw

import (
	"path/filepath"
	"testing"
)

func TestZeroAllocSealedV2HNSW(t *testing.T) {
	const (
		dim  = 128
		numV = 400
		k    = 10
		ef   = 48
	)
	vecs := makeClusteredVectors(numV, dim, 10, 0.25, 4242)
	query := makeClusteredVectors(1, dim, 10, 0.25, 4343)[0]

	cases := []struct {
		name string
		cfg  Config
		del  bool
	}{
		{
			name: "SQ8_Pure_Cosine",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "SQ8_Rerank_Cosine",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "SQ4_Pure_Cosine",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "F32_L2_WithTombstones",
			cfg:  Config{Dim: dim, Metric: MetricL2, Quantization: QuantNone, M: 16, EfConstruction: 64, EfSearch: ef},
			del:  true,
		},
	}

	dir := t.TempDir()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			for i, v := range vecs {
				if err := idx.Insert(uint64(i+1), v); err != nil {
					t.Fatalf("Insert: %v", err)
				}
			}
			if tc.del {
				for i := 0; i < numV; i += 5 {
					idx.Delete(uint64(i + 1))
				}
			}

			path := filepath.Join(dir, tc.name+".vhnsw2")
			if err := SealV2(path, idx); err != nil {
				t.Fatalf("SealV2: %v", err)
			}
			sealed, err := OpenSealedV2(path)
			if err != nil {
				t.Fatalf("OpenSealedV2: %v", err)
			}
			defer func() { _ = sealed.Close() }()

			dst := make([]SearchResult, 0, k)
			ordDst := make([]OrdinalResult, 0, k)
			scratch := NewSearchScratch(dim, tc.cfg.Quantization, numV)

			// Warm up pooled and caller-owned scratch.
			dst, err = sealed.SearchInto(query, k, ef, dst)
			if err != nil || len(dst) != k {
				t.Fatalf("warmup SearchInto: len=%d err=%v", len(dst), err)
			}
			allocs := testing.AllocsPerRun(100, func() {
				var e error
				dst, e = sealed.SearchInto(query, k, ef, dst)
				if e != nil {
					t.Fatalf("SearchInto: %v", e)
				}
			})
			if allocs != 0 {
				t.Fatalf("SearchInto allocated %v allocs/op, want 0", allocs)
			}

			filterFn := func(docID uint64) bool { return docID%3 == 0 }
			dst, err = sealed.SearchFilteredInto(query, k, ef, filterFn, dst)
			if err != nil || len(dst) != k {
				t.Fatalf("warmup SearchFilteredInto: len=%d err=%v", len(dst), err)
			}
			allocs = testing.AllocsPerRun(100, func() {
				var e error
				dst, e = sealed.SearchFilteredInto(query, k, ef, filterFn, dst)
				if e != nil {
					t.Fatalf("SearchFilteredInto: %v", e)
				}
			})
			if allocs != 0 {
				t.Fatalf("SearchFilteredInto allocated %v allocs/op, want 0", allocs)
			}

			ordDst, err = sealed.SearchOrdinalsInto(query, k, ef, nil, scratch, ordDst)
			if err != nil || len(ordDst) != k {
				t.Fatalf("warmup SearchOrdinalsInto: len=%d err=%v", len(ordDst), err)
			}
			allocs = testing.AllocsPerRun(100, func() {
				var e error
				ordDst, e = sealed.SearchOrdinalsInto(query, k, ef, nil, scratch, ordDst)
				if e != nil {
					t.Fatalf("SearchOrdinalsInto: %v", e)
				}
			})
			if allocs != 0 {
				t.Fatalf("SearchOrdinalsInto allocated %v allocs/op, want 0", allocs)
			}

			batchOrds := []uint32{0, 10, 50, 100, uint32(numV - 1)}
			batchDocIDs := []uint64{1, 11, 51, 101, uint64(numV)}
			outDists := make([]float32, len(batchOrds))
			outFound := make([]bool, len(batchOrds))

			if err := sealed.ScoreExactOrdinalsBatchWithScratch(query, batchOrds, scratch, outDists, outFound); err != nil {
				t.Fatalf("warmup ScoreExactOrdinalsBatchWithScratch: %v", err)
			}
			allocs = testing.AllocsPerRun(100, func() {
				if e := sealed.ScoreExactOrdinalsBatchWithScratch(query, batchOrds, scratch, outDists, outFound); e != nil {
					t.Fatalf("ScoreExactOrdinalsBatchWithScratch: %v", e)
				}
			})
			if allocs != 0 {
				t.Fatalf("ScoreExactOrdinalsBatchWithScratch allocated %v allocs/op, want 0", allocs)
			}

			if err := sealed.BuildDocIDLookup(); err != nil {
				t.Fatalf("BuildDocIDLookup: %v", err)
			}
			if err := sealed.ScoreExactBatchWithScratch(query, batchDocIDs, scratch, outDists, outFound); err != nil {
				t.Fatalf("warmup ScoreExactBatchWithScratch: %v", err)
			}
			allocs = testing.AllocsPerRun(100, func() {
				if e := sealed.ScoreExactBatchWithScratch(query, batchDocIDs, scratch, outDists, outFound); e != nil {
					t.Fatalf("ScoreExactBatchWithScratch: %v", e)
				}
			})
			if allocs != 0 {
				t.Fatalf("ScoreExactBatchWithScratch allocated %v allocs/op, want 0", allocs)
			}
		})
	}
}
