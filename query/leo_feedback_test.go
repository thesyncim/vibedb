package query

import (
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func qError(est, actual float64) float64 {
	if est < 1 {
		est = 1
	}
	if actual < 1 {
		actual = 1
	}
	if est >= actual {
		return est / actual
	}
	return actual / est
}

func TestLEOOneExecutionErrorCollapse(t *testing.T) {
	tbl := NewLEOFeedbackTable(DefaultLEOConfig())
	cases := []struct {
		name   string
		key    LEOKey
		est    float64
		actual uint64
	}{
		{"under_100x", MakeLEOKey(1, 0b11, 101, 0), 100, 10_000},
		{"under_1000x", MakeLEOKey(2, 0b111, 202, 11), 50, 50_000},
		{"over_100x", MakeLEOKey(3, 0b101, 303, 0), 100_000, 1_000},
		{"over_1000x", MakeLEOKey(4, 0b1101, 404, 22), 200_000, 200},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			beforeQ := qError(tc.est, float64(tc.actual))
			if beforeQ < 100 {
				t.Fatalf("expected >=100x initial error, got %.2fx", beforeQ)
			}
			if _, ok := tbl.AdjustEstimate(tc.key, 10, tc.est); ok {
				t.Fatal("expected cold miss")
			}
			if !tbl.Record(tc.key, 10, tc.est, tc.actual) {
				t.Fatal("Record returned false")
			}
			adj, ok := tbl.AdjustEstimate(tc.key, 10, tc.est)
			if !ok {
				t.Fatal("expected warm hit after 1 execution")
			}
			afterQ := qError(adj, float64(tc.actual))
			if afterQ > 1.001 {
				t.Fatalf("after 1 exec: est=%.2f actual=%d q-error=%.4f (want ~1.0, before=%.1fx)",
					adj, tc.actual, afterQ, beforeQ)
			}
			t.Logf("%s: q-error %.1fx -> %.4fx in 1 execution", tc.name, beforeQ, afterQ)
		})
	}
}

func TestLEOEpochDriftDecayAndReset(t *testing.T) {
	cfg := DefaultLEOConfig()
	cfg.EpochHalfLife = 4.0
	cfg.EpochResetThreshold = 24
	tbl := NewLEOFeedbackTable(cfg)
	key := MakeLEOKey(7, 0b11, 55, 0)

	// Record a 256x underestimate at epoch 10.
	if !tbl.Record(key, 10, 10, 2560) {
		t.Fatal("Record failed")
	}
	r0 := tbl.Lookup(key, 10)
	if !r0.Hit || math.Abs(r0.Factor-256.0) > 1e-6 {
		t.Fatalf("epoch 10: hit=%v factor=%.4f, want 256.0", r0.Hit, r0.Factor)
	}
	// After 4 mutation epochs (1 half-life), log(factor) halves: 256^(1/2) = 16.
	r4 := tbl.Lookup(key, 14)
	if !r4.Hit || math.Abs(r4.Factor-16.0) > 0.05 || r4.Confidence >= r0.Confidence {
		t.Fatalf("epoch 14: hit=%v factor=%.4f conf=%.4f, want ~16.0 with decayed conf", r4.Hit, r4.Factor, r4.Confidence)
	}
	// After 8 mutation epochs (2 half-lives), 256^(1/4) = 4.
	r8 := tbl.Lookup(key, 18)
	if !r8.Hit || math.Abs(r8.Factor-4.0) > 0.05 || r8.Confidence >= r4.Confidence {
		t.Fatalf("epoch 18: hit=%v factor=%.4f conf=%.4f, want ~4.0 with decayed conf", r8.Hit, r8.Factor, r8.Confidence)
	}
	// After EpochResetThreshold (24 epochs), stale feedback is retired cleanly.
	r24 := tbl.Lookup(key, 34)
	if r24.Hit || r24.Factor != 1.0 || r24.Confidence != 0 {
		t.Fatalf("epoch 34: expected expired miss with neutral factor 1.0, got %+v", r24)
	}
	// A new observation at epoch 34 immediately replaces the stale factor.
	if !tbl.Record(key, 34, 1000, 1200) {
		t.Fatal("Record post-reset failed")
	}
	rNew := tbl.Lookup(key, 34)
	if !rNew.Hit || math.Abs(rNew.Factor-1.2) > 1e-6 || rNew.Observations != 1 {
		t.Fatalf("post-reset: got %+v, want factor=1.2 obs=1", rNew)
	}
	if tbl.Stats().EpochResets != 1 {
		t.Fatalf("EpochResets = %d, want 1", tbl.Stats().EpochResets)
	}
}

func TestLEOMultiColumnCorrelationAutoCapture(t *testing.T) {
	tbl := NewLEOFeedbackTable(DefaultLEOConfig())
	preds := []CBOPredicate{
		{ColID: 1, Op: CBOPredEq}, // e.g., country = 'BR' (sel = 1/100)
		{ColID: 2, Op: CBOPredEq}, // e.g., city = 'SP' (sel = 1/1000)
	}
	predsReversed := []CBOPredicate{preds[1], preds[0]}
	cm1, ps1 := BuildLEOPredShape(preds)
	cm2, ps2 := BuildLEOPredShape(predsReversed)
	if cm1 != cm2 || ps1 != ps2 {
		t.Fatalf("predicate fingerprint not order-independent: (%x,%x) vs (%x,%x)", cm1, ps1, cm2, ps2)
	}
	jh1 := BuildLEOJoinGraphHash([]uint64{10, 20}, []uint64{111, 222})
	jh2 := BuildLEOJoinGraphHash([]uint64{20, 10}, []uint64{222, 111})
	if jh1 != jh2 {
		t.Fatalf("join graph hash not order-independent: %x vs %x", jh1, jh2)
	}

	key := MakeLEOKey(42, cm1, ps1, jh1)
	// Independence predicts 10 rows (1M * 1/100 * 1/1000); actual is 5,000 (500x correlation!).
	if !tbl.RecordCorrelation(key, 1, 10, 10, 5_000) {
		t.Fatal("RecordCorrelation failed")
	}
	res := tbl.Lookup(key, 1)
	if !res.Hit || !res.IsMultiColumn || !res.HasCorrelation {
		t.Fatalf("expected multi-column correlation hit, got %+v", res)
	}
	if math.Abs(res.CorrelationFactor-500.0) > 1e-3 {
		t.Fatalf("CorrelationFactor = %.4f, want 500.0", res.CorrelationFactor)
	}
	if tbl.Stats().Correlations != 1 {
		t.Fatalf("Correlations = %d, want 1", tbl.Stats().Correlations)
	}
}

func TestLEOClampingAndInvalidInputs(t *testing.T) {
	cfg := DefaultLEOConfig()
	cfg.MinFactor = 0.01
	cfg.MaxFactor = 100.0
	tbl := NewLEOFeedbackTable(cfg)
	key := MakeLEOKey(9, 1, 1, 0)

	if tbl.Record(key, 1, 0, 10) || tbl.Record(key, 1, -5, 10) || tbl.Record(key, 1, math.NaN(), 10) || tbl.Record(key, 1, math.Inf(1), 10) {
		t.Fatal("Record accepted invalid estimate")
	}
	tbl.Record(key, 1, 1, 1_000_000)
	if got := tbl.Lookup(key, 1).Factor; got != 100.0 {
		t.Fatalf("upper clamp = %v, want 100.0", got)
	}
	tbl.Reset()
	tbl.Record(key, 1, 1_000_000, 1)
	if got := tbl.Lookup(key, 1).Factor; got != 0.01 {
		t.Fatalf("lower clamp = %v, want 0.01", got)
	}
}

func TestLEOWarmZeroAllocs(t *testing.T) {
	tbl := NewLEOFeedbackTable(DefaultLEOConfig())
	preds := []CBOPredicate{{ColID: 1, Op: CBOPredEq}, {ColID: 3, Op: CBOPredBetween}}
	tIDs := []uint64{1, 2}
	eHashes := []uint64{99, 100}
	cm, ps := BuildLEOPredShape(preds)
	jh := BuildLEOJoinGraphHash(tIDs, eHashes)
	key := MakeLEOKey(1, cm, ps, jh)
	tbl.RecordCorrelation(key, 5, 100, 100, 5000)

	if allocs := alloctest.PerRun(1000, func() {
		r := tbl.Lookup(key, 5)
		if !r.Hit {
			panic("expected hit")
		}
	}); allocs != 0 {
		t.Fatalf("Lookup warm allocs = %.2f, want 0", allocs)
	}
	if allocs := alloctest.PerRun(1000, func() {
		tbl.Record(key, 5, 100, 5000)
	}); allocs != 0 {
		t.Fatalf("Record warm allocs = %.2f, want 0", allocs)
	}
	if allocs := alloctest.PerRun(1000, func() {
		tbl.RecordCorrelation(key, 5, 100, 100, 5000)
	}); allocs != 0 {
		t.Fatalf("RecordCorrelation warm allocs = %.2f, want 0", allocs)
	}
	if allocs := alloctest.PerRun(1000, func() {
		_, _ = BuildLEOPredShape(preds)
		_ = BuildLEOJoinGraphHash(tIDs, eHashes)
	}); allocs != 0 {
		t.Fatalf("fingerprint warm allocs = %.2f, want 0", allocs)
	}
}

func TestLEORace32Goroutines(t *testing.T) {
	tbl := NewLEOFeedbackTable(LEOConfig{Capacity: 128})
	const goroutines = 32
	const iters = 2000
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := range goroutines {
		go func(id int) {
			defer wg.Done()
			for i := range iters {
				k := MakeLEOKey(uint64(i%64)+1, uint64(0b11|(id&1)<<2), uint64(i%16), uint64(id%4))
				epoch := uint64(i / 100)
				if i%3 == 0 {
					tbl.RecordCorrelation(k, epoch, 50, 50, uint64((i%500)+1))
				} else {
					res := tbl.Lookup(k, epoch)
					if res.Factor <= 0 || math.IsNaN(res.Factor) || math.IsInf(res.Factor, 0) {
						panic(fmt.Sprintf("invalid factor: %+v", res))
					}
				}
			}
		}(g)
	}
	wg.Wait()
	if st := tbl.Stats(); st.Records == 0 {
		t.Fatal("expected non-zero records after concurrent stress")
	}
}

func BenchmarkLEOLookupWarm(b *testing.B) {
	tbl := NewLEOFeedbackTable(DefaultLEOConfig())
	key := MakeLEOKey(1, 0b11, 42, 7)
	tbl.Record(key, 10, 50, 5000)
	b.ReportAllocs()
	b.ResetTimer()
	var sink float64
	for range b.N {
		r := tbl.Lookup(key, 10)
		sink += r.Factor
	}
	if sink == 0 {
		b.Fatal("unreachable")
	}
}

func BenchmarkLEOLookupMiss(b *testing.B) {
	tbl := NewLEOFeedbackTable(DefaultLEOConfig())
	key := MakeLEOKey(99, 0b11, 42, 7)
	b.ReportAllocs()
	b.ResetTimer()
	var sink float64
	for range b.N {
		r := tbl.Lookup(key, 10)
		sink += r.Factor
	}
	if sink == 0 {
		b.Fatal("unreachable")
	}
}

func BenchmarkLEORecordWarm(b *testing.B) {
	tbl := NewLEOFeedbackTable(DefaultLEOConfig())
	key := MakeLEOKey(1, 0b11, 42, 7)
	tbl.Record(key, 10, 50, 5000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		tbl.Record(key, 10, 50, uint64(4800+(i&255)))
	}
}

func BenchmarkLEOLookupParallel(b *testing.B) {
	tbl := NewLEOFeedbackTable(DefaultLEOConfig())
	for i := range 64 {
		tbl.Record(MakeLEOKey(uint64(i+1), 0b11, uint64(i), 0), 10, 100, 5000)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var i uint64
		var sink float64
		for pb.Next() {
			k := MakeLEOKey((i&63)+1, 0b11, i&63, 0)
			sink += tbl.Lookup(k, 10).Factor
			i++
		}
		if i > 0 && sink == 0 {
			b.Fatal("unreachable")
		}
	})
}
