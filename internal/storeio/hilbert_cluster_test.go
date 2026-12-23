package storeio

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestHilbert2DEncodeDecodeParityAndBijection(t *testing.T) {
	// Edge coordinates across the full 32-bit x 32-bit space.
	edges := []uint32{0, 1, 2, 3, 7, 15, 16, 255, 65535, 1 << 20, 1<<31 - 1, 1 << 31, math.MaxUint32 - 1, math.MaxUint32}
	for _, x := range edges {
		for _, y := range edges {
			got := Hilbert2DEncode(x, y)
			want := HilbertEncode2D(x, y)
			if got != want {
				t.Fatalf("Hilbert2DEncode(%d,%d) = %#x, want VZM2 %#x", x, y, got, want)
			}
			dx, dy := Hilbert2DDecode(got)
			if dx != x || dy != y {
				t.Fatalf("Hilbert2DDecode(%#x) = (%d,%d), want (%d,%d)", got, dx, dy, x, y)
			}
		}
	}

	// Exhaustive 6-bit (4096 pairs) and random 32-bit check.
	for x := uint32(0); x < 64; x++ {
		for y := uint32(0); y < 64; y++ {
			h := Hilbert2DEncode(x, y)
			if h != HilbertEncode2D(x, y) {
				t.Fatalf("mismatch at (%d,%d)", x, y)
			}
			dx, dy := Hilbert2DDecode(h)
			if dx != x || dy != y {
				t.Fatalf("roundtrip failed at (%d,%d): got (%d,%d)", x, y, dx, dy)
			}
		}
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 20000 {
		x, y := rng.Uint32(), rng.Uint32()
		h := Hilbert2DEncode(x, y)
		if h != HilbertEncode2D(x, y) {
			t.Fatalf("random mismatch at (%d,%d)", x, y)
		}
		if dx, dy := Hilbert2DDecode(h); dx != x || dy != y {
			t.Fatalf("random roundtrip failed at (%d,%d)", x, y)
		}
	}
}

func TestHilbert3DEncodeDecodeParityAndBijection(t *testing.T) {
	edges := []uint32{0, 1, 2, 3, 7, 15, 16, 1023, 1 << 20, Hilbert3DMaxCoord - 1, Hilbert3DMaxCoord}
	for _, x := range edges {
		for _, y := range edges {
			for _, z := range edges {
				got := Hilbert3DEncode(x, y, z)
				want := HilbertEncode3D(x, y, z)
				if got != want {
					t.Fatalf("Hilbert3DEncode(%d,%d,%d) = %#x, want VZM2 %#x", x, y, z, got, want)
				}
				dx, dy, dz := Hilbert3DDecode(got)
				if dx != x || dy != y || dz != z {
					t.Fatalf("Hilbert3DDecode(%#x) = (%d,%d,%d), want (%d,%d,%d)", got, dx, dy, dz, x, y, z)
				}
			}
		}
	}

	rng := rand.New(rand.NewPCG(3, 4))
	for range 20000 {
		x := rng.Uint32() & Hilbert3DMaxCoord
		y := rng.Uint32() & Hilbert3DMaxCoord
		z := rng.Uint32() & Hilbert3DMaxCoord
		h := Hilbert3DEncode(x, y, z)
		if h != HilbertEncode3D(x, y, z) {
			t.Fatalf("random 3D mismatch at (%d,%d,%d)", x, y, z)
		}
		if dx, dy, dz := Hilbert3DDecode(h); dx != x || dy != y || dz != z {
			t.Fatalf("random 3D roundtrip failed at (%d,%d,%d)", x, y, z)
		}
	}
}

func assertValidSpans(t *testing.T, spans []HilbertSpan, maxSpans int) {
	t.Helper()
	if len(spans) == 0 || len(spans) > maxSpans {
		t.Fatalf("span count %d outside [1, %d]", len(spans), maxSpans)
	}
	for i, sp := range spans {
		if sp.Lo > sp.Hi {
			t.Fatalf("inverted span %d: %+v", i, sp)
		}
		if i > 0 && sp.Lo <= spans[i-1].Hi+1 {
			t.Fatalf("non-disjoint or adjacent spans %d: %+v %+v", i, spans[i-1], sp)
		}
	}
}

func spanContains(spans []HilbertSpan, h uint64) bool {
	lo, hi := 0, len(spans)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if spans[mid].Hi < h {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(spans) && spans[lo].Lo <= h && h <= spans[lo].Hi
}

func TestHilbertBox2DZeroFalseNegativesAndBounds(t *testing.T) {
	var sc HilbertScratch
	var spans []HilbertSpan

	if _, err := HilbertBox2DIntervalsInto(nil, 10, 0, 5, 10, 8, &sc); err != ErrHilbertBounds {
		t.Fatalf("expected ErrHilbertBounds for xLo > xHi, got %v", err)
	}
	if _, err := HilbertBox2DIntervalsInto(nil, 0, 0, 10, 10, 0, &sc); err != ErrHilbertBounds {
		t.Fatalf("expected ErrHilbertBounds for maxSpans=0, got %v", err)
	}

	// Full-space and point fast paths.
	spans, err := HilbertBox2DIntervalsInto(spans[:0], 0, 0, math.MaxUint32, math.MaxUint32, 4, &sc)
	if err != nil || len(spans) != 1 || spans[0].Lo != 0 || spans[0].Hi != math.MaxUint64 {
		t.Fatalf("full-space failed: %v %+v", err, spans)
	}
	spans, err = HilbertBox2DIntervalsInto(spans[:0], 42, 99, 42, 99, 4, &sc)
	if err != nil || len(spans) != 1 || spans[0].Lo != Hilbert2DEncode(42, 99) || spans[0].Hi != spans[0].Lo {
		t.Fatalf("point failed: %v %+v", err, spans)
	}

	// Exhaustive 2D check over a 64x64 grid (every query box point must be covered).
	rng := rand.New(rand.NewPCG(11, 22))
	for range 80 {
		x0, x1 := rng.Uint32N(64), rng.Uint32N(64)
		if x0 > x1 {
			x0, x1 = x1, x0
		}
		y0, y1 := rng.Uint32N(64), rng.Uint32N(64)
		if y0 > y1 {
			y0, y1 = y1, y0
		}
		maxSpans := 1 + int(rng.Uint32N(16))
		spans, err = HilbertBox2DIntervalsInto(spans[:0], x0, y0, x1, y1, maxSpans, &sc)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertValidSpans(t, spans, maxSpans)
		for x := x0; x <= x1; x++ {
			for y := y0; y <= y1; y++ {
				if !spanContains(spans, Hilbert2DEncode(x, y)) {
					t.Fatalf("2D FALSE NEGATIVE at (%d,%d) for box [%d..%d]x[%d..%d]", x, y, x0, x1, y0, y1)
				}
			}
		}
	}
}

func TestHilbertBox3DZeroFalseNegativesAndBounds(t *testing.T) {
	var sc HilbertScratch
	var spans []HilbertSpan

	if _, err := HilbertBox3DIntervalsInto(nil, 0, 0, 0, Hilbert3DMaxCoord+1, 0, 0, 8, &sc); err != ErrHilbertBounds {
		t.Fatalf("expected ErrHilbertBounds for > Hilbert3DMaxCoord, got %v", err)
	}

	rng := rand.New(rand.NewPCG(33, 44))
	for range 60 {
		x0, x1 := rng.Uint32N(16), rng.Uint32N(16)
		if x0 > x1 {
			x0, x1 = x1, x0
		}
		y0, y1 := rng.Uint32N(16), rng.Uint32N(16)
		if y0 > y1 {
			y0, y1 = y1, y0
		}
		z0, z1 := rng.Uint32N(16), rng.Uint32N(16)
		if z0 > z1 {
			z0, z1 = z1, z0
		}
		maxSpans := 1 + int(rng.Uint32N(16))
		spans, err := HilbertBox3DIntervalsInto(spans[:0], x0, y0, z0, x1, y1, z1, maxSpans, &sc)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertValidSpans(t, spans, maxSpans)
		for x := x0; x <= x1; x++ {
			for y := y0; y <= y1; y++ {
				for z := z0; z <= z1; z++ {
					if !spanContains(spans, Hilbert3DEncode(x, y, z)) {
						t.Fatalf("3D FALSE NEGATIVE at (%d,%d,%d)", x, y, z)
					}
				}
			}
		}
	}
}

func TestHilbertVsMortonPruningAndHLC1RoundTrip(t *testing.T) {
	// Compare Hilbert vs Morton Z-order on 2D (lat, lon) / (tenant_id, created_at) style
	// clustered records across 1,024 leaves (128 rows/leaf = 131,072 rows).
	const (
		totalRows   = 131072
		rowsPerLeaf = 128
		numLeaves   = totalRows / rowsPerLeaf
	)
	type rec struct {
		x, y uint32
		h, z uint64
	}
	rng := rand.New(rand.NewPCG(77, 88))
	recs := make([]rec, totalRows)
	for i := range recs {
		x := rng.Uint32N(1 << 20)
		y := rng.Uint32N(1 << 20)
		recs[i] = rec{x: x, y: y, h: Hilbert2DEncode(x, y), z: MortonEncode2D(x, y)}
	}

	hRecs := slices.Clone(recs)
	slices.SortFunc(hRecs, func(a, b rec) int {
		if a.h < b.h {
			return -1
		}
		if a.h > b.h {
			return 1
		}
		return 0
	})
	hLeaves := make([]HilbertSpan, numLeaves)
	for l := range numLeaves {
		base := l * rowsPerLeaf
		hLeaves[l] = HilbertSpan{Lo: hRecs[base].h, Hi: hRecs[base+rowsPerLeaf-1].h}
	}

	// Verify HLC1 marshal + reopen + fail-closed corruption rejection.
	wire, err := MarshalHLC1Into(nil, 2, hLeaves)
	if err != nil {
		t.Fatalf("MarshalHLC1Into: %v", err)
	}
	reopened, dims, err := OpenHLC1View(wire, nil)
	if err != nil || dims != 2 || !slices.Equal(reopened, hLeaves) {
		t.Fatalf("OpenHLC1View mismatch: err=%v dims=%d len=%d", err, dims, len(reopened))
	}
	bad := slices.Clone(wire)
	bad[len(bad)-1] ^= 1
	if _, _, err := OpenHLC1View(bad, nil); err != ErrHilbertCorrupt {
		t.Fatalf("expected ErrHilbertCorrupt on bit flip, got %v", err)
	}
	if _, _, err := OpenHLC1View(wire[:12], nil); err != ErrHilbertCorrupt {
		t.Fatalf("expected ErrHilbertCorrupt on truncation, got %v", err)
	}

	// Build Morton leaves for comparison.
	zRecs := slices.Clone(recs)
	slices.SortFunc(zRecs, func(a, b rec) int {
		if a.z < b.z {
			return -1
		}
		if a.z > b.z {
			return 1
		}
		return 0
	})
	zLeaves := make([]HilbertSpan, numLeaves)
	for l := range numLeaves {
		base := l * rowsPerLeaf
		zLeaves[l] = HilbertSpan{Lo: zRecs[base].z, Hi: zRecs[base+rowsPerLeaf-1].z}
	}

	// Query 50 small 2D boxes (1% side length = 0.01% area selectivity) and verify
	// 0% false negatives and high leaf pruning.
	var sc HilbertScratch
	var spans []HilbertSpan
	var hit []uint32
	boxSide := uint32((1 << 20) / 100)
	hScanned := 0
	zScanned := 0
	for range 50 {
		x0 := rng.Uint32N((1 << 20) - boxSide)
		y0 := rng.Uint32N((1 << 20) - boxSide)
		x1, y1 := x0+boxSide, y0+boxSide

		spans, err = HilbertBox2DIntervalsInto(spans[:0], x0, y0, x1, y1, 32, &sc)
		if err != nil {
			t.Fatalf("HilbertBox2DIntervalsInto: %v", err)
		}
		hit = HilbertPruneLeavesInto(hit[:0], hLeaves, spans)
		hScanned += len(hit)

		// Compare naive Morton bounding interval [Morton(x0,y0), Morton(x1,y1)].
		zLo, zHi := MortonEncode2D(x0, y0), MortonEncode2D(x1, y1)
		zHit := HilbertPruneLeavesInto(nil, zLeaves, []HilbertSpan{{Lo: zLo, Hi: zHi}})
		zScanned += len(zHit)

		// Verify 0% false negatives on Hilbert pruned leaves.
		for l := range numLeaves {
			base := l * rowsPerLeaf
			hasMatch := false
			for _, r := range hRecs[base : base+rowsPerLeaf] {
				if r.x >= x0 && r.x <= x1 && r.y >= y0 && r.y <= y1 {
					hasMatch = true
					break
				}
			}
			if hasMatch && !slices.Contains(hit, uint32(l)) {
				t.Fatalf("Hilbert leaf pruner missed matching leaf %d", l)
			}
		}
	}
	hPrunedPct := 100.0 * (1.0 - float64(hScanned)/(50.0*float64(numLeaves)))
	zPrunedPct := 100.0 * (1.0 - float64(zScanned)/(50.0*float64(numLeaves)))
	t.Logf("2D 0.01%% box over %d leaves: Hilbert pruned %.2f%% (avg %.2f leaves) vs Morton range pruned %.2f%% (avg %.2f leaves)",
		numLeaves, hPrunedPct, float64(hScanned)/50.0, zPrunedPct, float64(zScanned)/50.0)
	if hPrunedPct < 90.0 {
		t.Fatalf("expected >=90%% leaf pruning, got %.2f%%", hPrunedPct)
	}
	if hScanned >= zScanned {
		t.Fatalf("expected Hilbert (%d) to scan fewer leaves than Morton range (%d)", hScanned, zScanned)
	}

	// Apples-to-apples exact quadtree span count: Hilbert vs Z-order Morton on 8x8..64x64 boxes.
	hTotalSpans, zTotalSpans := 0, 0
	for range 200 {
		w := 8 + rng.Uint32N(56)
		h := 8 + rng.Uint32N(56)
		x0 := rng.Uint32N(1024 - w)
		y0 := rng.Uint32N(1024 - h)
		hTotalSpans += exact2DSpanCount(x0, y0, x0+w-1, y0+h-1, true)
		zTotalSpans += exact2DSpanCount(x0, y0, x0+w-1, y0+h-1, false)
	}
	t.Logf("Exact 2D quadtree intervals (200 boxes): Hilbert=%d (avg %.1f) vs Morton=%d (avg %.1f) -> %.2fx fewer splits",
		hTotalSpans, float64(hTotalSpans)/200.0, zTotalSpans, float64(zTotalSpans)/200.0, float64(zTotalSpans)/float64(hTotalSpans))
	if hTotalSpans >= zTotalSpans {
		t.Fatalf("expected Hilbert exact spans (%d) < Morton exact spans (%d)", hTotalSpans, zTotalSpans)
	}
}

func exact2DSpanCount(xLo, yLo, xHi, yHi uint32, hilbert bool) int {
	var raw []HilbertSpan
	var visit func(dLo uint64, x0, y0 uint32, lvl uint8, st uint8)
	visit = func(dLo uint64, x0, y0 uint32, lvl uint8, st uint8) {
		side := uint64(1) << lvl
		x1, y1 := x0+uint32(side-1), y0+uint32(side-1)
		if x1 < xLo || x0 > xHi || y1 < yLo || y0 > yHi {
			return
		}
		area := side * side
		if x0 >= xLo && x1 <= xHi && y0 >= yLo && y1 <= yHi {
			raw = append(raw, HilbertSpan{Lo: dLo, Hi: dLo + area - 1})
			return
		}
		if lvl == 0 {
			raw = append(raw, HilbertSpan{Lo: dLo, Hi: dLo})
			return
		}
		cl := lvl - 1
		ca := (uint64(1) << cl) * (uint64(1) << cl)
		for pos := uint8(0); pos < 4; pos++ {
			var oct, nst uint8
			if hilbert {
				e := hilbert2DDec1[st&3][pos]
				oct, nst = e>>2, e&3
			} else {
				// Standard Morton order: bit0=x, bit1=y.
				oct = ((pos & 1) << 1) | ((pos >> 1) & 1)
			}
			visit(dLo+uint64(pos)*ca, x0|(uint32(oct>>1)<<cl), y0|(uint32(oct&1)<<cl), cl, nst)
		}
	}
	visit(0, 0, 0, 10, 0)
	if len(raw) == 0 {
		return 0
	}
	merged := 1
	for i := 1; i < len(raw); i++ {
		if raw[i].Lo > raw[i-1].Hi+1 {
			merged++
		}
	}
	return merged
}

func TestHilbertZeroAllocsWarm(t *testing.T) {
	var sc HilbertScratch
	spans := make([]HilbertSpan, 0, 64)
	leaves := make([]HilbertSpan, 256)
	for i := range leaves {
		lo := uint64(i) * (1 << 56)
		leaves[i] = HilbertSpan{Lo: lo, Hi: lo + (1 << 55)}
	}
	outLeaves := make([]uint32, 0, 256)

	// Warm up scratch and buffers.
	spans, _ = HilbertBox2DIntervalsInto(spans[:0], 1000, 2000, 50000, 40000, 32, &sc)
	spans3, _ := HilbertBox3DIntervalsInto(make([]HilbertSpan, 0, 64), 10, 20, 30, 5000, 4000, 3000, 32, &sc)
	outLeaves = HilbertPruneLeavesInto(outLeaves[:0], leaves, spans)
	wire, _ := MarshalHLC1Into(make([]byte, 0, hlc1HdrLen+len(leaves)*hlc1SpanLen), 2, leaves)
	reopenBuf := make([]HilbertSpan, 0, len(leaves))
	_, _, _ = OpenHLC1View(wire, reopenBuf)

	if a := testing.AllocsPerRun(100, func() {
		spans, _ = HilbertBox2DIntervalsInto(spans[:0], 1000, 2000, 50000, 40000, 32, &sc)
	}); a != 0 {
		t.Fatalf("HilbertBox2DIntervalsInto allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		spans3, _ = HilbertBox3DIntervalsInto(spans3[:0], 10, 20, 30, 5000, 4000, 3000, 32, &sc)
	}); a != 0 {
		t.Fatalf("HilbertBox3DIntervalsInto allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		outLeaves = HilbertPruneLeavesInto(outLeaves[:0], leaves, spans)
	}); a != 0 {
		t.Fatalf("HilbertPruneLeavesInto allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		_, _, _ = OpenHLC1View(wire, reopenBuf)
	}); a != 0 {
		t.Fatalf("OpenHLC1View allocs = %v, want 0", a)
	}
}

func BenchmarkHilbertCodecAndBoxPrune(b *testing.B) {
	b.Run("Encode2D_HLC1", func(b *testing.B) {
		var sink uint64
		for i := range b.N {
			sink += Hilbert2DEncode(uint32(i+1), uint32(i*37+1))
		}
		_ = sink
	})
	b.Run("Encode2D_VZM2", func(b *testing.B) {
		var sink uint64
		for i := range b.N {
			sink += HilbertEncode2D(uint32(i+1), uint32(i*37+1))
		}
		_ = sink
	})
	b.Run("Encode3D_HLC1", func(b *testing.B) {
		var sink uint64
		for i := range b.N {
			sink += Hilbert3DEncode(uint32(i+1)&Hilbert3DMaxCoord, uint32(i*17+1)&Hilbert3DMaxCoord, uint32(i*31+1)&Hilbert3DMaxCoord)
		}
		_ = sink
	})
	b.Run("Encode3D_VZM2", func(b *testing.B) {
		var sink uint64
		for i := range b.N {
			sink += HilbertEncode3D(uint32(i+1)&VZM2MaxCoord3D, uint32(i*17+1)&VZM2MaxCoord3D, uint32(i*31+1)&VZM2MaxCoord3D)
		}
		_ = sink
	})
	b.Run("Box2DIntervals_32", func(b *testing.B) {
		var sc HilbertScratch
		spans := make([]HilbertSpan, 0, 32)
		spans, _ = HilbertBox2DIntervalsInto(spans[:0], 0, 0, 1024, 1024, 32, &sc)
		b.ResetTimer()
		for i := range b.N {
			x0 := uint32((i * 4099) & 0xfffff)
			y0 := uint32((i * 8191) & 0xfffff)
			spans, _ = HilbertBox2DIntervalsInto(spans[:0], x0, y0, x0+1024, y0+1024, 32, &sc)
		}
	})
	b.Run("Box3DIntervals_32", func(b *testing.B) {
		var sc HilbertScratch
		spans := make([]HilbertSpan, 0, 32)
		spans, _ = HilbertBox3DIntervalsInto(spans[:0], 0, 0, 0, 512, 512, 512, 32, &sc)
		b.ResetTimer()
		for i := range b.N {
			x0 := uint32((i * 1021) & 0x3ffff)
			y0 := uint32((i * 2027) & 0x3ffff)
			z0 := uint32((i * 4093) & 0x3ffff)
			spans, _ = HilbertBox3DIntervalsInto(spans[:0], x0, y0, z0, x0+512, y0+512, z0+512, 32, &sc)
		}
	})
}
