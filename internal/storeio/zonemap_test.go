package storeio

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"
)

func TestLeafZoneIntAndBytesRoundTripAndZeroFalseNegatives(t *testing.T) {
	var b LeafZoneBuilder
	var buf []byte

	// Int edge values including MinInt64/MaxInt64 and null.
	b.Reset(LeafZoneInt)
	ints := []int64{math.MinInt64, -42, 0, 7, 1024, math.MaxInt64}
	for _, v := range ints {
		b.AddInt(v)
	}
	b.AddNull()
	buf, flags := b.EncodeInto(buf[:0])
	z, ok := DecodeLeafZone(buf, LeafZoneInt, flags)
	if !ok {
		t.Fatal("DecodeLeafZone failed")
	}
	if !z.MayMatchIsNull() || !z.MayMatchNotNull() {
		t.Fatalf("unexpected null flags: %+v", z)
	}
	for _, v := range ints {
		if !z.MayMatchIntEq(v) {
			t.Fatalf("false negative for %d", v)
		}
		if !z.MayMatchIntRange(v, v, true, true) {
			t.Fatalf("false negative range for %d", v)
		}
	}

	// All-null leaf.
	b.Reset(LeafZoneInt)
	b.AddNull()
	buf, flags = b.EncodeInto(buf[:0])
	z, ok = DecodeLeafZone(buf, LeafZoneInt, flags)
	if !ok || !z.MayMatchIsNull() || z.MayMatchNotNull() || z.MayMatchIntEq(0) || z.MayMatchIntRange(math.MinInt64, math.MaxInt64, true, true) {
		t.Fatalf("bad all-null zone: ok=%v z=%+v", ok, z)
	}

	// Constant leaf.
	b.Reset(LeafZoneInt)
	for range 128 {
		b.AddInt(999)
	}
	buf, flags = b.EncodeInto(buf[:0])
	z, ok = DecodeLeafZone(buf, LeafZoneInt, flags)
	if !ok || z.Flags&LeafZoneFlagConstant == 0 || !z.MayMatchIntEq(999) || z.MayMatchIntEq(998) || z.MayMatchIntEq(1000) {
		t.Fatalf("bad constant zone: ok=%v z=%+v", ok, z)
	}

	// Bytes with shared 8-byte prefix and short strings.
	b.Reset(LeafZoneBytes)
	strs := []string{"", "a", "user-0001-alpha", "user-0001-omega", "zeta"}
	for _, s := range strs {
		b.AddBytes([]byte(s))
	}
	buf, flags = b.EncodeInto(buf[:0])
	z, ok = DecodeLeafZone(buf, LeafZoneBytes, flags)
	if !ok {
		t.Fatal("DecodeLeafZone bytes failed")
	}
	for _, s := range strs {
		if !z.MayMatchBytesEq([]byte(s)) {
			t.Fatalf("false negative bytes for %q", s)
		}
		if !z.MayMatchBytesRange([]byte(s), []byte(s)) {
			t.Fatalf("false negative bytes range for %q", s)
		}
	}
	if z.MayMatchBytesRange([]byte("zzzz"), []byte("zzzzz")) {
		t.Fatal("expected out-of-range string to be pruned")
	}

	// Fail-closed checks.
	if _, ok := DecodeLeafZone(buf[:LeafZoneSize-1], LeafZoneInt, LeafZoneFlagPresent); ok {
		t.Fatal("expected truncated decode failure")
	}
	if _, ok := DecodeLeafZone(buf, LeafZoneNone, LeafZoneFlagPresent); ok {
		t.Fatal("expected invalid kind failure")
	}
	if _, ok := DecodeLeafZone(buf, LeafZoneInt, 0); ok {
		t.Fatal("expected missing present flag failure")
	}
}

func TestLeafZoneBatchFilterMatchesScalar(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for _, n := range []int{0, 1, 2, 3, 4, 5, 7, 15, 16, 17, 65, 1023, 1024} {
		mins := make([]int64, n)
		maxs := make([]int64, n)
		blooms := make([]uint64, n)
		for i := range n {
			a := rng.Int63n(10000) - 5000
			b := a + rng.Int63n(500)
			mins[i], maxs[i] = a, b
			var zb LeafZoneBuilder
			zb.Reset(LeafZoneInt)
			zb.AddInt(a)
			zb.AddInt(b)
			blooms[i] = zb.bloom
		}
		// Force the last (tail) element to always match both range and eq filters
		// so any dropped tail-offset bug immediately fails the SIMD==scalar check.
		if n > 0 {
			mins[n-1], maxs[n-1] = 200, 300
			blooms[n-1] = zoneBloomMask(zoneHashUint64(250))
		}
		gotRange := FilterLeafZonesIntRange(mins, maxs, 100, 350, nil)
		wantRange := filterLeafZonesIntRangeScalar(mins, maxs, 100, 350, nil)
		if !slices.Equal(gotRange, wantRange) {
			t.Fatalf("n=%d range mismatch: got=%v want=%v", n, gotRange, wantRange)
		}
		gotEq := FilterLeafZonesIntEq(mins, maxs, blooms, 250, nil)
		wantEq := filterLeafZonesIntEqScalar(mins, maxs, blooms, 250, zoneBloomMask(zoneHashUint64(250)), nil)
		if !slices.Equal(gotEq, wantEq) {
			t.Fatalf("n=%d eq mismatch: got=%v want=%v", n, gotEq, wantEq)
		}
	}
}

func TestLeafZoneSelectivityAndSpace(t *testing.T) {
	const leaves = 1000
	const rowsPerLeaf = 128
	mins := make([]int64, leaves)
	maxs := make([]int64, leaves)
	blooms := make([]uint64, leaves)
	var b LeafZoneBuilder
	var enc []byte

	// 1. Monotonic timestamp leaves (1ms spacing): 100-row BETWEEN should skip >= 99.7% of leaves.
	for i := range leaves {
		b.Reset(LeafZoneInt)
		base := int64(i * rowsPerLeaf)
		for r := range rowsPerLeaf {
			b.AddInt(base + int64(r))
		}
		enc, _ = b.EncodeInto(enc[:0])
		mins[i], maxs[i], blooms[i] = b.minInt, b.maxInt, b.bloom
	}
	hits := FilterLeafZonesIntRange(mins, maxs, 64000, 64099, nil)
	tsSkip := 100.0 * float64(leaves-len(hits)) / float64(leaves)
	t.Logf("timeseries BETWEEN (100/%d rows): kept %d/%d leaves (skipped %.2f%%), space=%.2f B/row (128r/leaf) / %.4f B/row (4096r/leaf)",
		leaves*rowsPerLeaf, len(hits), leaves, tsSkip, float64(LeafZoneSize)/128.0, float64(LeafZoneSize)/4096.0)
	if len(hits) > 2 {
		t.Fatalf("expected <=2 kept leaves, got %d", len(hits))
	}

	// 2. Sparse integer equality with Bloom (4 distinct IDs/leaf across 1M space): Bloom skips >95% of in-range leaves.
	rng := rand.New(rand.NewSource(7))
	keptRange := 0
	keptBloom := 0
	for i := range leaves {
		b.Reset(LeafZoneInt)
		for range 4 {
			b.AddInt(rng.Int63n(1000))
		}
		mins[i], maxs[i], blooms[i] = b.minInt, b.maxInt, b.bloom
		if mins[i] <= 500 && maxs[i] >= 500 {
			keptRange++
		}
	}
	hitsEq := FilterLeafZonesIntEq(mins, maxs, blooms, 500, nil)
	keptBloom = len(hitsEq)
	t.Logf("sparse int eq (4 vals/leaf in [0,1000)): range kept %d/%d, range+bloom kept %d/%d (skipped %.2f%%)",
		keptRange, leaves, keptBloom, leaves, 100.0*float64(leaves-keptBloom)/float64(leaves))
	if keptBloom >= keptRange {
		t.Fatalf("expected Bloom to prune in-range leaves: range=%d bloom=%d", keptRange, keptBloom)
	}
}

func TestLeafZoneZeroAllocs(t *testing.T) {
	var b LeafZoneBuilder
	buf := make([]byte, 0, LeafZoneSize)
	sample := []byte("user-00001234-event")

	const leaves = 256
	mins := make([]int64, leaves)
	maxs := make([]int64, leaves)
	blooms := make([]uint64, leaves)
	for i := range leaves {
		mins[i] = int64(i * 100)
		maxs[i] = int64(i*100 + 99)
		blooms[i] = zoneBloomMask(zoneHashUint64(uint64(i * 100)))
	}
	out := make([]uint32, 0, leaves)

	if a := testing.AllocsPerRun(200, func() {
		b.Reset(LeafZoneInt)
		b.AddInt(10)
		b.AddInt(20)
		b.AddNull()
		buf, _ = b.EncodeInto(buf[:0])
	}); a != 0 {
		t.Fatalf("int encode allocated %.2f", a)
	}
	var flags uint8
	buf, flags = b.EncodeInto(buf[:0])
	if a := testing.AllocsPerRun(200, func() {
		z, ok := DecodeLeafZone(buf, LeafZoneInt, flags)
		if !ok || !z.MayMatchIntEq(10) || !z.MayMatchIntRange(15, 25, true, true) {
			t.Fatal("decode/match failed")
		}
	}); a != 0 {
		t.Fatalf("int decode+match allocated %.2f", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		b.Reset(LeafZoneBytes)
		b.AddBytes(sample)
		buf, flags = b.EncodeInto(buf[:0])
		z, ok := DecodeLeafZone(buf, LeafZoneBytes, flags)
		if !ok || !z.MayMatchBytesEq(sample) || !z.MayMatchBytesRange(sample, sample) {
			t.Fatal("bytes round-trip failed")
		}
	}); a != 0 {
		t.Fatalf("bytes round-trip allocated %.2f", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		out = FilterLeafZonesIntRange(mins, maxs, 5000, 5200, out)
		out = FilterLeafZonesIntEq(mins, maxs, blooms, 5000, out)
	}); a != 0 {
		t.Fatalf("batch filter allocated %.2f", a)
	}
}

func FuzzLeafZoneRoundTrip(f *testing.F) {
	f.Add(int64(0), int64(100), []byte("alpha"))
	f.Add(int64(math.MinInt64), int64(math.MaxInt64), []byte{})
	f.Add(int64(-50), int64(-50), []byte("0123456789abcdef"))
	f.Fuzz(func(t *testing.T, a, c int64, s []byte) {
		var b LeafZoneBuilder
		var buf [LeafZoneSize]byte
		b.Reset(LeafZoneInt)
		b.AddInt(a)
		b.AddInt(c)
		out, flags := b.EncodeInto(buf[:0])
		z, ok := DecodeLeafZone(out, LeafZoneInt, flags)
		if !ok {
			t.Fatalf("int decode failed for (%d, %d)", a, c)
		}
		if !z.MayMatchIntEq(a) || !z.MayMatchIntEq(c) {
			t.Fatalf("int false negative for (%d, %d)", a, c)
		}
		b.Reset(LeafZoneBytes)
		b.AddBytes(s)
		out, flags = b.EncodeInto(buf[:0])
		zb, ok := DecodeLeafZone(out, LeafZoneBytes, flags)
		if !ok || !zb.MayMatchBytesEq(s) || !zb.MayMatchBytesRange(s, s) {
			t.Fatalf("bytes false negative for %q", s)
		}
		// Arbitrary truncated input must fail closed.
		if len(s) < LeafZoneSize {
			if _, ok := DecodeLeafZone(s, LeafZoneInt, LeafZoneFlagPresent); ok {
				t.Fatalf("truncated input decoded: %x", s)
			}
		}
	})
}

func BenchmarkLeafZoneFilter(b *testing.B) {
	const leaves = 4096
	mins := make([]int64, leaves)
	maxs := make([]int64, leaves)
	blooms := make([]uint64, leaves)
	for i := range leaves {
		mins[i] = int64(i * 128)
		maxs[i] = int64(i*128 + 127)
		blooms[i] = zoneBloomMask(zoneHashUint64(uint64(i * 128)))
	}
	out := make([]uint32, 0, leaves)
	b.Run("range_4096", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			out = FilterLeafZonesIntRange(mins, maxs, 200000, 200511, out)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*leaves), "ns/leaf")
	})
	b.Run("eq_bloom_4096", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			out = FilterLeafZonesIntEq(mins, maxs, blooms, 200000, out)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*leaves), "ns/leaf")
	})
	b.Run("encode_int", func(b *testing.B) {
		var zb LeafZoneBuilder
		buf := make([]byte, 0, LeafZoneSize)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			zb.Reset(LeafZoneInt)
			zb.AddInt(100)
			zb.AddInt(200)
			buf, _ = zb.EncodeInto(buf[:0])
		}
		_ = fmt.Sprint(len(buf))
	})
}
