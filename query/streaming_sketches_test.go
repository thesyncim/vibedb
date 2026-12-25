package query

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func sketchRaceEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func TestHLL16KAccuracyMergeAndCodec(t *testing.T) {
	if hll := (&HLL16K{}); hll.SizeBytes() != 16384 {
		t.Fatalf("HLL16K SizeBytes=%d, want 16384", hll.SizeBytes())
	}
	for _, n := range []int{100, 10_000, 100_000, 1_000_000} {
		var mono HLL16K
		var shards [4]HLL16K
		for i := range n {
			v := uint64(i) * 0x9e3779b97f4a7c15
			mono.AddUint64(v)
			shards[i&3].AddUint64(v)
		}
		var merged HLL16K
		for s := range shards {
			merged.Merge(&shards[s])
		}
		estMono := mono.Estimate()
		estMerged := merged.Estimate()
		if estMono != estMerged {
			t.Fatalf("n=%d merge parity mismatch: mono=%d merged=%d", n, estMono, estMerged)
		}
		relErr := math.Abs(float64(estMono)-float64(n)) / float64(n)
		t.Logf("HLL16K n=%d: est=%d relErr=%.3f%%", n, estMono, relErr*100)
		// Allow generous 2.5% bound on small n=100 sample noise, strict <1.5% on >=10k.
		limit := 0.015
		if n < 1000 {
			limit = 0.03
		}
		if relErr > limit {
			t.Fatalf("HLL16K n=%d relErr=%.3f%% exceeds %.2f%%", n, relErr*100, limit*100)
		}
	}

	// AddBytes + CRC32C wire round-trip + fail-closed corruption checks.
	var h HLL16K
	for i := range 5000 {
		h.AddBytes([]byte(fmt.Sprintf("item_%d", i)))
	}
	wire := h.MarshalInto(nil)
	var h2 HLL16K
	if err := h2.UnmarshalFrom(wire); err != nil {
		t.Fatalf("UnmarshalFrom: %v", err)
	}
	if h2.Estimate() != h.Estimate() {
		t.Fatalf("wire estimate mismatch: %d vs %d", h2.Estimate(), h.Estimate())
	}
	if err := h2.UnmarshalFrom(wire[:len(wire)-1]); err == nil {
		t.Fatal("expected error on truncated HLL1 frame")
	}
	if err := h2.UnmarshalFrom(append(append([]byte(nil), wire...), 0x01)); err == nil {
		t.Fatal("expected error on trailing byte")
	}
	mut := make([]byte, len(wire))
	for _, pos := range []int{0, 4, 5, 100, len(wire) - 1} {
		copy(mut, wire)
		mut[pos] ^= 1
		if err := h2.UnmarshalFrom(mut); err == nil {
			t.Fatalf("expected error on HLL1 bit flip at %d", pos)
		}
	}
}

func TestDDSketchAccuracyNegativesMergeAndCodec(t *testing.T) {
	var check DDSketch
	if check.SizeBytes() > 2048 {
		t.Fatalf("DDSketch SizeBytes=%d exceeds 2 KiB", check.SizeBytes())
	}

	// Skewed log-normal positive latencies (1M values).
	const n = 1_000_000
	rng := rand.New(rand.NewPCG(0xDD51, 0x20261223))
	vals := make([]float64, n)
	var mono DDSketch
	var shards [4]DDSketch
	for i := range n {
		// Log-normal around 10 ms spanning ~3.5 decades.
		v := 10.0 * math.Exp(rng.NormFloat64()*0.9)
		vals[i] = v
		mono.Add(v)
		shards[i&3].Add(v)
	}
	var merged DDSketch
	for s := range shards {
		merged.Merge(&shards[s])
	}
	slices.Sort(vals)
	for _, p := range []float64{0.50, 0.95, 0.99, 0.999} {
		idx := min(int(math.Ceil(p*float64(n)))-1, n-1)
		exact := vals[idx]
		est, ok := mono.Quantile(p)
		estM, okM := merged.Quantile(p)
		if !ok || !okM {
			t.Fatalf("Quantile(%.3f) returned !ok", p)
		}
		relErr := math.Abs(est-exact) / exact
		relErrM := math.Abs(estM-exact) / exact
		t.Logf("DDSketch p=%.3f: exact=%.4f mono=%.4f (%.3f%%) merged=%.4f (%.3f%%)",
			p, exact, est, relErr*100, estM, relErrM*100)
		if relErr > 0.015 || relErrM > 0.015 {
			t.Fatalf("DDSketch p=%.3f relErr mono=%.3f%% merged=%.3f%% exceeds 1.5%%", p, relErr*100, relErrM*100)
		}
	}

	// Exact zero + negative values support.
	var mix DDSketch
	for i := -100; i <= 100; i++ {
		mix.Add(float64(i))
	}
	if q, ok := mix.Quantile(0.5); !ok || q != 0 {
		t.Fatalf("mixed median = (%v,%v), want (0,true)", q, ok)
	}
	if q, ok := mix.Quantile(0); !ok || q != -100 {
		t.Fatalf("mixed min = (%v,%v), want (-100,true)", q, ok)
	}
	if q, ok := mix.Quantile(1); !ok || q != 100 {
		t.Fatalf("mixed max = (%v,%v), want (100,true)", q, ok)
	}

	// CRC32C wire round-trip + fail-closed corruption.
	wire := mono.MarshalInto(nil)
	var d2 DDSketch
	if err := d2.UnmarshalFrom(wire); err != nil {
		t.Fatalf("DDSketch UnmarshalFrom: %v", err)
	}
	q1, _ := mono.Quantile(0.99)
	q2, _ := d2.Quantile(0.99)
	if q1 != q2 {
		t.Fatalf("DDSketch wire p99 mismatch: %v vs %v", q1, q2)
	}
	if err := d2.UnmarshalFrom(wire[:len(wire)-1]); err == nil {
		t.Fatal("expected error on truncated DDS1 frame")
	}
	mut := make([]byte, len(wire))
	for _, pos := range []int{0, 4, 5, 16, 64, len(wire) - 1} {
		copy(mut, wire)
		mut[pos] ^= 1
		if err := d2.UnmarshalFrom(mut); err == nil {
			t.Fatalf("expected error on DDS1 bit flip at %d", pos)
		}
	}
}

func TestStreamingSketchesZeroAllocsWarm(t *testing.T) {
	if sketchRaceEnabled() {
		t.Skip("alloc gates run without -race")
	}
	var h, hOther HLL16K
	hWire := make([]byte, hllWireLen)
	if a := alloctest.PerRun(200, func() {
		h.AddUint64(42)
		_ = h.Estimate()
		h.Merge(&hOther)
		hWire = h.MarshalInto(hWire[:0])
		if err := hOther.UnmarshalFrom(hWire); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("HLL16K warm allocs=%.2f, want 0", a)
	}

	var d, dOther DDSketch
	dWire := make([]byte, ddWireLen)
	if a := alloctest.PerRun(200, func() {
		d.Reset()
		d.Add(12.34)
		_, _ = d.Quantile(0.99)
		d.Merge(&dOther)
		dWire = d.MarshalInto(dWire[:0])
		if err := dOther.UnmarshalFrom(dWire); err != nil {
			t.Fatal(err)
		}
		dOther.Reset()
	}); a != 0 {
		t.Fatalf("DDSketch warm allocs=%.2f, want 0", a)
	}
}

func BenchmarkStreamingSketches1M(b *testing.B) {
	const n = 1_000_000
	rng := rand.New(rand.NewPCG(0xBEEF, 0xCAFE))
	ids := make([]uint64, n)
	lats := make([]float64, n)
	for i := range n {
		ids[i] = uint64(i) * 0x9e3779b97f4a7c15
		lats[i] = 10.0 * math.Exp(rng.NormFloat64()*0.9)
	}
	b.Run("HLL16K_Add_1M", func(b *testing.B) {
		var h HLL16K
		b.ReportAllocs()
		for range b.N {
			h.Reset()
			for _, id := range ids {
				h.AddUint64(id)
			}
			_ = h.Estimate()
		}
	})
	b.Run("ExactMap_Add_1M", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			m := make(map[uint64]struct{}, 1024)
			for _, id := range ids {
				m[id] = struct{}{}
			}
			_ = len(m)
		}
	})
	b.Run("DDSketch_Add_1M", func(b *testing.B) {
		var d DDSketch
		b.ReportAllocs()
		for range b.N {
			d.Reset()
			for _, v := range lats {
				d.Add(v)
			}
			_, _ = d.Quantile(0.99)
		}
	})
	b.Run("ExactSort_1M", func(b *testing.B) {
		cp := make([]float64, n)
		b.ReportAllocs()
		for range b.N {
			copy(cp, lats)
			slices.Sort(cp)
			_ = cp[int(0.99*float64(n))]
		}
	})
}
