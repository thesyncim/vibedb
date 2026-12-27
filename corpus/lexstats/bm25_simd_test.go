package lexstats

import (
	"math"
	"testing"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
)

func TestBM25BatchExactParity(t *testing.T) {
	lengths := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 63, 64, 65, 131}
	params := []struct {
		name  string
		idf   float64
		avg   float64
		k1    float64
		b     float64
		delta float64
	}{
		{"default", IDF(123, 10000), 180.5, DefaultBM25K1, DefaultBM25B, DefaultBM25PlusDelta},
		{"b_zero", IDF(5, 1000), 42.0, 1.5, 0.0, 0.5},
		{"b_one", IDF(5, 1000), 42.0, 2.0, 1.0, 0.0},
		{"k1_zero", IDF(5, 1000), 42.0, 0.0, 0.75, 1.0},
		{"k1_huge_overflow", IDF(5, 1000), 42.0, math.MaxFloat64, 0.75, 1.0},
		{"k1_huge_b0", IDF(5, 1000), 42.0, math.MaxFloat64, 0.0, 1.0},
		{"idf_zero", 0, 10.0, DefaultBM25K1, DefaultBM25B, 1.0},
	}

	for _, tc := range params {
		t.Run(tc.name, func(t *testing.T) {
			for _, n := range lengths {
				tfs := make([]uint32, n)
				dls := make([]uint32, n)
				for i := 0; i < n; i++ {
					switch i % 7 {
					case 0:
						tfs[i] = 0
					case 5:
						tfs[i] = math.MaxUint32
					default:
						tfs[i] = uint32(1 + (i*13)%25)
					}
					switch i % 9 {
					case 0:
						dls[i] = 0
					case 6:
						dls[i] = math.MaxUint32
					default:
						dls[i] = uint32(1 + (i*37)%1000)
					}
				}
				got := make([]float64, n)
				want := make([]float64, n)
				got = BM25Batch(tfs, dls, tc.idf, tc.avg, tc.k1, tc.b, got)
				for i := 0; i < n; i++ {
					want[i] = BM25(tfs[i], dls[i], tc.idf, tc.avg, tc.k1, tc.b)
					if math.Float64bits(got[i]) != math.Float64bits(want[i]) {
						t.Fatalf("BM25Batch n=%d i=%d (tf=%d dl=%d): got %x (%g), want %x (%g)",
							n, i, tfs[i], dls[i], math.Float64bits(got[i]), got[i], math.Float64bits(want[i]), want[i])
					}
				}
				got = BM25PlusBatch(tfs, dls, tc.idf, tc.avg, tc.k1, tc.b, tc.delta, got)
				for i := 0; i < n; i++ {
					want[i] = BM25Plus(tfs[i], dls[i], tc.idf, tc.avg, tc.k1, tc.b, tc.delta)
					if math.Float64bits(got[i]) != math.Float64bits(want[i]) {
						t.Fatalf("BM25PlusBatch n=%d i=%d (tf=%d dl=%d): got %x (%g), want %x (%g)",
							n, i, tfs[i], dls[i], math.Float64bits(got[i]), got[i], math.Float64bits(want[i]), want[i])
					}
				}
			}
		})
	}
}

func TestBM25BatchAndHelpersZeroAllocs(t *testing.T) {
	const n = 256
	tfs := make([]uint32, n)
	dls := make([]uint32, n)
	dst := make([]float64, n)
	zeros := make([]byte, 4096)
	key := []byte("benchmark_compare_key")
	for i := 0; i < n; i++ {
		tfs[i] = uint32(1 + i%11)
		dls[i] = uint32(10 + i*3)
	}
	idf := IDF(17, 1000)

	if a := testing.AllocsPerRun(20, func() {
		_ = BM25Batch(tfs, dls, idf, 120.5, DefaultBM25K1, DefaultBM25B, dst)
	}); a != 0 {
		t.Fatalf("BM25Batch allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(20, func() {
		_ = BM25PlusBatch(tfs, dls, idf, 120.5, DefaultBM25K1, DefaultBM25B, DefaultBM25PlusDelta, dst)
	}); a != 0 {
		t.Fatalf("BM25PlusBatch allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(20, func() {
		_ = corpusio.IsAllZero(zeros)
	}); a != 0 {
		t.Fatalf("isAllZero allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(20, func() {
		_ = corpusio.CompareBytesString(key, "benchmark_compare_kez")
	}); a != 0 {
		t.Fatalf("compareBytesString allocs = %v, want 0", a)
	}
}
