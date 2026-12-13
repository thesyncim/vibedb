//go:build !race

package sparsevec

import (
	"math/rand"
	"path/filepath"
	"testing"
)

func TestZeroAllocSealedV2SparseVec(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		del  bool
	}{
		{name: "U16_Exact", cfg: Config{Dim: 512, Quantization: QuantU16}},
		{name: "U8_Exact_Tombstones", cfg: Config{Dim: 512, Quantization: QuantU8}, del: true},
	}

	dir := t.TempDir()
	for ci, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(7100 + ci)))
			idx, err := NewIndex(tc.cfg)
			if err != nil {
				t.Fatalf("NewIndex: %v", err)
			}
			const numDocs = 400
			for i := 0; i < numDocs; i++ {
				if err := idx.Insert(uint64(i+1), makeRandomSparseVec(rng, tc.cfg.Dim, 16, false)); err != nil {
					t.Fatalf("Insert: %v", err)
				}
			}
			if tc.del {
				for i := 0; i < numDocs; i += 6 {
					idx.Delete(uint64(i + 1))
				}
			}

			path := filepath.Join(dir, tc.name+".vspv2")
			if err := SealV2(path, idx); err != nil {
				t.Fatalf("SealV2: %v", err)
			}
			sealed, err := OpenSealedV2(path)
			if err != nil {
				t.Fatalf("OpenSealedV2: %v", err)
			}
			defer func() { _ = sealed.Close() }()

			q := makeRandomSparseVec(rng, tc.cfg.Dim, 12, false)
			sc := NewSearchScratch()

			// Warm up scratch buffers.
			hits, err := sealed.SearchInto(q, 10, nil, sc)
			if err != nil || len(hits) == 0 {
				t.Fatalf("warmup SearchInto: len=%d err=%v", len(hits), err)
			}
			allocs := testing.AllocsPerRun(100, func() {
				h, e := sealed.SearchInto(q, 10, nil, sc)
				if e != nil || len(h) == 0 {
					t.Fatalf("SearchInto: len=%d err=%v", len(h), e)
				}
			})
			if allocs != 0 {
				t.Fatalf("SearchInto allocated %v allocs/op, want 0", allocs)
			}

			filterFn := func(docID uint64) bool { return docID%2 == 0 }
			hits, err = sealed.SearchInto(q, 10, filterFn, sc)
			if err != nil || len(hits) == 0 {
				t.Fatalf("warmup filtered SearchInto: len=%d err=%v", len(hits), err)
			}
			allocs = testing.AllocsPerRun(100, func() {
				h, e := sealed.SearchInto(q, 10, filterFn, sc)
				if e != nil || len(h) == 0 {
					t.Fatalf("filtered SearchInto: len=%d err=%v", len(h), e)
				}
			})
			if allocs != 0 {
				t.Fatalf("filtered SearchInto allocated %v allocs/op, want 0", allocs)
			}

			opts := SearchOptions{PruningFactor: 0.9, QueryMassCut: 0.9, MaxQueryTerms: 8}
			hits, err = sealed.SearchWithOptionsInto(q, 10, nil, opts, sc)
			if err != nil || len(hits) == 0 {
				t.Fatalf("warmup SearchWithOptionsInto: len=%d err=%v", len(hits), err)
			}
			allocs = testing.AllocsPerRun(100, func() {
				h, e := sealed.SearchWithOptionsInto(q, 10, nil, opts, sc)
				if e != nil || len(h) == 0 {
					t.Fatalf("SearchWithOptionsInto: len=%d err=%v", len(h), e)
				}
			})
			if allocs != 0 {
				t.Fatalf("SearchWithOptionsInto allocated %v allocs/op, want 0", allocs)
			}
		})
	}
}
