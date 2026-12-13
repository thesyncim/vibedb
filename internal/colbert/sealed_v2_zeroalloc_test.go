//go:build !race

package colbert

import (
	"math/rand"
	"path/filepath"
	"testing"
)

func TestZeroAllocSealedV2ColBERT(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
	}{
		{name: "Binary_128", cfg: Config{Dim: 128, Quantization: QuantBinary}},
		{name: "SQ8_128", cfg: Config{Dim: 128, Quantization: QuantSQ8}},
		{name: "SQ8_Asym_128", cfg: Config{Dim: 128, Quantization: QuantSQ8, AsymmetricQuery: true}},
		{name: "2Bit_128", cfg: Config{Dim: 128, Quantization: Quant2Bit}},
		{name: "F32_128", cfg: Config{Dim: 128, Quantization: QuantF32}},
	}

	dir := t.TempDir()
	for ci, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(5100 + ci)))
			idx, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			const numDocs = 64
			ords := make([]uint32, numDocs)
			for i := 0; i < numDocs; i++ {
				ords[i] = uint32(i)
				if err := idx.Insert(uint64(i+1), makeRandomTokens(rng, 16, tc.cfg.Dim)); err != nil {
					t.Fatalf("Insert: %v", err)
				}
			}

			path := filepath.Join(dir, tc.name+".vcolb2")
			if err := SealV2(path, idx); err != nil {
				t.Fatalf("SealV2: %v", err)
			}
			sealed, err := OpenSealedV2(path)
			if err != nil {
				t.Fatalf("OpenSealedV2: %v", err)
			}
			defer func() { _ = sealed.Close() }()

			q := makeRandomTokens(rng, 16, tc.cfg.Dim)
			sc := NewSearchScratch()

			// Warm up scratch buffers.
			if _, ok, err := sealed.ScoreOrdinal(q, 0, sc); err != nil || !ok {
				t.Fatalf("warmup ScoreOrdinal: ok=%v err=%v", ok, err)
			}
			allocs := testing.AllocsPerRun(100, func() {
				_, ok, e := sealed.ScoreOrdinal(q, numDocs-1, sc)
				if e != nil || !ok {
					t.Fatalf("ScoreOrdinal: ok=%v err=%v", ok, e)
				}
			})
			if allocs != 0 {
				t.Fatalf("ScoreOrdinal allocated %v allocs/op, want 0", allocs)
			}

			hits, err := sealed.RerankOrdinalsInto(q, ords, 10, sc)
			if err != nil || len(hits) != 10 {
				t.Fatalf("warmup RerankOrdinalsInto: len=%d err=%v", len(hits), err)
			}
			allocs = testing.AllocsPerRun(100, func() {
				h, e := sealed.RerankOrdinalsInto(q, ords, 10, sc)
				if e != nil || len(h) != 10 {
					t.Fatalf("RerankOrdinalsInto: len=%d err=%v", len(h), e)
				}
			})
			if allocs != 0 {
				t.Fatalf("RerankOrdinalsInto allocated %v allocs/op, want 0", allocs)
			}
		})
	}
}
