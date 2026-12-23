package storeio

import (
	"errors"
	"math/rand"
	"slices"
	"testing"
)

func naiveBMPredOracle(rows int, cols []BMColumn, preds []BMPred) []uint32 {
	var out []uint32
	for r := range rows {
		ok := true
		for _, pr := range preds {
			c := &cols[pr.Col]
			if c.Valid != nil && (c.Valid[r>>6]&(uint64(1)<<uint(r&63))) == 0 {
				ok = false
				break
			}
			if !evalBMPred(pr, c.Vals[r]) {
				ok = false
				break
			}
		}
		if ok {
			out = append(out, uint32(r))
		}
	}
	return out
}

func makeBMFixture(n int, withNulls bool, flipRegime bool) ([]BMColumn, []BMPred, []BMPred) {
	rng := rand.New(rand.NewSource(20261223))
	cols := make([]BMColumn, 6)
	words := (n + 63) >> 6
	for c := range 6 {
		vals := make([]int64, n)
		var valid []uint64
		if withNulls {
			valid = make([]uint64, words)
		}
		for i := range n {
			if withNulls && rng.Intn(10) != 0 {
				valid[i>>6] |= 1 << uint(i&63)
			}
			switch c {
			case 0: // 99% pass in static; flips to 0.1% in second half if flipRegime
				if flipRegime && i >= n/2 {
					vals[i] = int64(rng.Intn(1000))
				} else {
					vals[i] = 1
					if rng.Intn(100) == 0 {
						vals[i] = 999
					}
				}
			case 1:
				vals[i] = int64(rng.Intn(100))
			case 2:
				vals[i] = int64(rng.Intn(64))
			case 3:
				vals[i] = int64(rng.Intn(1000))
			case 4:
				vals[i] = int64(rng.Intn(10000))
			case 5: // 0.1% pass in static/first half; flips to 99% in second half if flipRegime
				if flipRegime && i >= n/2 {
					vals[i] = 42
					if rng.Intn(100) == 0 {
						vals[i] = 777
					}
				} else {
					vals[i] = int64(rng.Intn(1000))
				}
			}
		}
		cols[c] = BMColumn{Vals: vals, Valid: valid}
	}
	// Bad static order: least selective (col 0) first, most selective (col 5) last.
	badOrder := []BMPred{
		{Col: 0, Op: BMPredEq, Lo: 1},
		{Col: 1, Op: BMPredNe, Lo: 0},
		{Col: 2, Op: BMPredInMask, Mask: ^uint64(1)},
		{Col: 3, Op: BMPredGt, Lo: 50},
		{Col: 4, Op: BMPredBetween, Lo: 100, Hi: 9800},
		{Col: 5, Op: BMPredEq, Lo: 42},
	}
	// Optimal static order: most selective (col 5) first, least selective (col 0) last.
	optOrder := []BMPred{
		badOrder[5], badOrder[4], badOrder[3], badOrder[2], badOrder[1], badOrder[0],
	}
	return cols, badOrder, optOrder
}

func TestAdaptiveBitMatrixParityAndNulls(t *testing.T) {
	var sc AdaptiveBMScratch
	for _, tc := range []struct {
		name      string
		n         int
		withNulls bool
		flip      bool
	}{
		{"empty", 0, false, false},
		{"single", 1, false, false},
		{"tail63", 63, true, false},
		{"exact64", 64, false, false},
		{"tail65", 65, true, false},
		{"multimorsel_nulls", 16385, true, false},
		{"regime_flip_nulls", 32768, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cols, badOrder, optOrder := makeBMFixture(tc.n, tc.withNulls, tc.flip)
			want := naiveBMPredOracle(tc.n, cols, badOrder)
			gotAdapt, stAdapt, err := FilterAdaptiveBitMatrix(nil, tc.n, cols, badOrder, &sc)
			if err != nil {
				t.Fatal(err)
			}
			gotOpt, _, err := FilterStaticBitMatrix(nil, tc.n, cols, optOrder)
			if err != nil {
				t.Fatal(err)
			}
			cntAdapt, _, err := CountAdaptiveBitMatrix(tc.n, cols, badOrder, &sc)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(gotAdapt, want) || !slices.Equal(gotOpt, want) || cntAdapt != int64(len(want)) {
				t.Fatalf("parity mismatch: adapt=%d opt=%d cnt=%d want=%d", len(gotAdapt), len(gotOpt), cntAdapt, len(want))
			}
			if tc.n >= 16384 && stAdapt.Reorders == 0 {
				t.Fatalf("expected mid-scan Eddy reorders on %s, got 0", tc.name)
			}
			if tc.n >= 16384 && stAdapt.WordsSkipped == 0 {
				t.Fatalf("expected zero-touch word skips on %s, got 0", tc.name)
			}
		})
	}
}

func TestAdaptiveBitMatrixFailClosed(t *testing.T) {
	var sc AdaptiveBMScratch
	cols := []BMColumn{{Vals: []int64{1, 2, 3}}}
	if _, _, err := FilterAdaptiveBitMatrix(nil, 4, cols, []BMPred{{Col: 0, Op: BMPredEq, Lo: 1}}, &sc); !errors.Is(err, ErrBMInvalid) {
		t.Fatalf("expected ErrBMInvalid for short col, got %v", err)
	}
	if _, _, err := FilterAdaptiveBitMatrix(nil, 3, cols, []BMPred{{Col: 2, Op: BMPredEq, Lo: 1}}, &sc); !errors.Is(err, ErrBMInvalid) {
		t.Fatalf("expected ErrBMInvalid for col out of range, got %v", err)
	}
	if _, _, err := FilterAdaptiveBitMatrix(nil, 3, cols, []BMPred{{Col: 0, Op: BMPredEq, Lo: 1}}, nil); !errors.Is(err, ErrBMInvalid) {
		t.Fatalf("expected ErrBMInvalid for nil scratch, got %v", err)
	}
}

func TestAdaptiveBitMatrixZeroAllocsWarm(t *testing.T) {
	cols, badOrder, _ := makeBMFixture(16384, false, true)
	dst := make([]uint32, 0, 16384)
	var sc AdaptiveBMScratch
	var err error
	dst, _, err = FilterAdaptiveBitMatrix(dst, 16384, cols, badOrder, &sc)
	if err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(50, func() {
		dst, _, err = FilterAdaptiveBitMatrix(dst, 16384, cols, badOrder, &sc)
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("FilterAdaptiveBitMatrix allocs=%.2f, want 0.00", allocs)
	}
	cntAllocs := testing.AllocsPerRun(50, func() {
		if _, _, err := CountAdaptiveBitMatrix(16384, cols, badOrder, &sc); err != nil {
			t.Fatal(err)
		}
	})
	if cntAllocs != 0 {
		t.Fatalf("CountAdaptiveBitMatrix allocs=%.2f, want 0.00", cntAllocs)
	}
}

func BenchmarkAdaptiveBitMatrix1M(b *testing.B) {
	const n = 1 << 20 // 1,048,576 rows x 6 columns
	cols, badOrder, optOrder := makeBMFixture(n, false, false)
	flipCols, flipBad, flipOpt := makeBMFixture(n, false, true)
	dst := make([]uint32, 0, 65536)
	var sc AdaptiveBMScratch

	_, stBad, _ := FilterStaticBitMatrix(dst, n, cols, badOrder)
	_, stOpt, _ := FilterStaticBitMatrix(dst, n, cols, optOrder)
	_, stAdp, _ := FilterAdaptiveBitMatrix(dst, n, cols, badOrder, &sc)
	b.Logf("static_skew rows_eval: bad=%d opt=%d adaptive=%d (skipped=%d sparse=%d reorders=%d final0=%d)",
		stBad.RowsEvaluated, stOpt.RowsEvaluated, stAdp.RowsEvaluated, stAdp.WordsSkipped, stAdp.SparseProbes, stAdp.Reorders, stAdp.FinalOrder[0])

	_, fBad, _ := FilterStaticBitMatrix(dst, n, flipCols, flipBad)
	_, fOpt, _ := FilterStaticBitMatrix(dst, n, flipCols, flipOpt)
	_, fAdp, _ := FilterAdaptiveBitMatrix(dst, n, flipCols, flipBad, &sc)
	b.Logf("regime_flip rows_eval: bad=%d opt=%d adaptive=%d (skipped=%d sparse=%d reorders=%d)",
		fBad.RowsEvaluated, fOpt.RowsEvaluated, fAdp.RowsEvaluated, fAdp.WordsSkipped, fAdp.SparseProbes, fAdp.Reorders)

	b.Run("static_bad_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(stBad.RowsEvaluated), "rows_eval/op")
		for range b.N {
			dst, _, _ = FilterStaticBitMatrix(dst, n, cols, badOrder)
		}
	})
	b.Run("static_opt_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(stOpt.RowsEvaluated), "rows_eval/op")
		for range b.N {
			dst, _, _ = FilterStaticBitMatrix(dst, n, cols, optOrder)
		}
	})
	b.Run("adaptive_from_bad_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(stAdp.RowsEvaluated), "rows_eval/op")
		for range b.N {
			dst, _, _ = FilterAdaptiveBitMatrix(dst, n, cols, badOrder, &sc)
		}
	})
	b.Run("flip_static_opt_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(fOpt.RowsEvaluated), "rows_eval/op")
		for range b.N {
			dst, _, _ = FilterStaticBitMatrix(dst, n, flipCols, flipOpt)
		}
	})
	b.Run("flip_adaptive_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(fAdp.RowsEvaluated), "rows_eval/op")
		for range b.N {
			dst, _, _ = FilterAdaptiveBitMatrix(dst, n, flipCols, flipBad, &sc)
		}
	})
}
