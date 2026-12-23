package storeio

import (
	"math"
	"math/rand"
	"slices"
	"testing"
)

func TestVZM2CurveBijectionAndLocality(t *testing.T) {
	// 2D Morton & Hilbert bijection over 64x64 grid + unit-Manhattan adjacency for Hilbert.
	var prevX, prevY uint32
	for d := range uint64(64 * 64) {
		hx, hy := HilbertDecode2D(d)
		if got := HilbertEncode2D(hx, hy); got != d {
			t.Fatalf("Hilbert2D round-trip d=%d -> (%d,%d) -> %d", d, hx, hy, got)
		}
		if d > 0 {
			dist := int(math.Abs(float64(int64(hx)-int64(prevX))) + math.Abs(float64(int64(hy)-int64(prevY))))
			if dist != 1 {
				t.Fatalf("Hilbert2D step d=%d not adjacent: (%d,%d) -> (%d,%d) dist=%d", d, prevX, prevY, hx, hy, dist)
			}
		}
		prevX, prevY = hx, hy
	}
	// Full 32-bit random 2D Morton & Hilbert round-trip.
	rng := rand.New(rand.NewSource(2026))
	for _, pair := range [][2]uint32{
		{0, 0}, {math.MaxUint32, 0}, {0, math.MaxUint32}, {math.MaxUint32, math.MaxUint32},
		{1, 2}, {1<<31 - 1, 1 << 31},
	} {
		mx, my := MortonDecode2D(MortonEncode2D(pair[0], pair[1]))
		if mx != pair[0] || my != pair[1] {
			t.Fatalf("Morton2D(%v) -> (%d,%d)", pair, mx, my)
		}
		hx, hy := HilbertDecode2D(HilbertEncode2D(pair[0], pair[1]))
		if hx != pair[0] || hy != pair[1] {
			t.Fatalf("Hilbert2D(%v) -> (%d,%d)", pair, hx, hy)
		}
	}
	for range 10000 {
		x, y := rng.Uint32(), rng.Uint32()
		if mx, my := MortonDecode2D(MortonEncode2D(x, y)); mx != x || my != y {
			t.Fatalf("Morton2D random (%d,%d) -> (%d,%d)", x, y, mx, my)
		}
		if hx, hy := HilbertDecode2D(HilbertEncode2D(x, y)); hx != x || hy != y {
			t.Fatalf("Hilbert2D random (%d,%d) -> (%d,%d)", x, y, hx, hy)
		}
	}

	// 3D Morton & Hilbert bijection + unit-Manhattan adjacency over 8x8x8 cube.
	var px3, py3, pz3 uint32
	for d := range uint64(8 * 8 * 8) {
		hx, hy, hz := HilbertDecode3D(d)
		if got := HilbertEncode3D(hx, hy, hz); got != d {
			t.Fatalf("Hilbert3D round-trip d=%d -> (%d,%d,%d) -> %d", d, hx, hy, hz, got)
		}
		if d > 0 {
			dist := int(math.Abs(float64(int64(hx)-int64(px3))) +
				math.Abs(float64(int64(hy)-int64(py3))) +
				math.Abs(float64(int64(hz)-int64(pz3))))
			if dist != 1 {
				t.Fatalf("Hilbert3D step d=%d not adjacent: (%d,%d,%d)->(%d,%d,%d) dist=%d", d, px3, py3, pz3, hx, hy, hz, dist)
			}
		}
		px3, py3, pz3 = hx, hy, hz
	}
	for range 10000 {
		x, y, z := rng.Uint32()&VZM2MaxCoord3D, rng.Uint32()&VZM2MaxCoord3D, rng.Uint32()&VZM2MaxCoord3D
		if mx, my, mz := MortonDecode3D(MortonEncode3D(x, y, z)); mx != x || my != y || mz != z {
			t.Fatalf("Morton3D random (%d,%d,%d) -> (%d,%d,%d)", x, y, z, mx, my, mz)
		}
		if hx, hy, hz := HilbertDecode3D(HilbertEncode3D(x, y, z)); hx != x || hy != y || hz != z {
			t.Fatalf("Hilbert3D random (%d,%d,%d) -> (%d,%d,%d)", x, y, z, hx, hy, hz)
		}
	}

	// Morton box bounds monotonicity.
	lo, hi := VZM2MortonBoxBounds2D(10, 20, 50, 80)
	for x := uint32(10); x <= 50; x += 5 {
		for y := uint32(20); y <= 80; y += 5 {
			c := MortonEncode2D(x, y)
			if c < lo || c > hi {
				t.Fatalf("Morton code %d out of [%d, %d]", c, lo, hi)
			}
		}
	}
}

type vzm2Point2D struct {
	x, y int64
	key  uint64
}

type vzm2Point3D struct {
	x, y, z int64
	key     uint64
}

func buildClustered2D(n, leafRows int, mode string, seed int64) ([]vzm2Point2D, *VZM2Table) {
	rng := rand.New(rand.NewSource(seed))
	pts := make([]vzm2Point2D, n)
	const maxX, maxY = 1_000_000, 1_000_000
	for i := range n {
		x := int64(rng.Intn(maxX))
		y := int64(rng.Intn(maxY))
		var key uint64
		cx := VZM2Int64ToCoord(x, 0, maxX, math.MaxUint32)
		cy := VZM2Int64ToCoord(y, 0, maxY, math.MaxUint32)
		switch mode {
		case "morton":
			key = MortonEncode2D(cx, cy)
		case "hilbert":
			key = HilbertEncode2D(cx, cy)
		default: // single-column PK (x only)
			key = uint64(x)
		}
		pts[i] = vzm2Point2D{x: x, y: y, key: key}
	}
	slices.SortFunc(pts, func(a, b vzm2Point2D) int {
		if a.key < b.key {
			return -1
		}
		if a.key > b.key {
			return 1
		}
		return 0
	})
	curve := VZM2CurveMorton
	if mode == "hilbert" {
		curve = VZM2CurveHilbert
	}
	b, err := NewVZM2Builder(2, curve, (n+leafRows-1)/leafRows)
	if err != nil {
		panic(err)
	}
	for i := 0; i < n; i += leafRows {
		end := min(i+leafRows, n)
		b.BeginLeaf()
		for j := i; j < end; j++ {
			b.AddRow(pts[j].x, pts[j].y)
		}
		b.EndLeaf()
	}
	return pts, b.Build()
}

func buildClustered3D(n, leafRows int, mode string, seed int64) ([]vzm2Point3D, *VZM2Table) {
	rng := rand.New(rand.NewSource(seed))
	pts := make([]vzm2Point3D, n)
	const maxC = 1_000_000
	for i := range n {
		x := int64(rng.Intn(maxC))
		y := int64(rng.Intn(maxC))
		z := int64(rng.Intn(maxC))
		cx := VZM2Int64ToCoord(x, 0, maxC, VZM2MaxCoord3D)
		cy := VZM2Int64ToCoord(y, 0, maxC, VZM2MaxCoord3D)
		cz := VZM2Int64ToCoord(z, 0, maxC, VZM2MaxCoord3D)
		var key uint64
		switch mode {
		case "morton":
			key = MortonEncode3D(cx, cy, cz)
		case "hilbert":
			key = HilbertEncode3D(cx, cy, cz)
		default:
			key = uint64(x)
		}
		pts[i] = vzm2Point3D{x: x, y: y, z: z, key: key}
	}
	slices.SortFunc(pts, func(a, b vzm2Point3D) int {
		if a.key < b.key {
			return -1
		}
		if a.key > b.key {
			return 1
		}
		return 0
	})
	curve := VZM2CurveMorton
	if mode == "hilbert" {
		curve = VZM2CurveHilbert
	}
	b, err := NewVZM2Builder(3, curve, (n+leafRows-1)/leafRows)
	if err != nil {
		panic(err)
	}
	for i := 0; i < n; i += leafRows {
		end := min(i+leafRows, n)
		b.BeginLeaf()
		for j := i; j < end; j++ {
			b.AddRow(pts[j].x, pts[j].y, pts[j].z)
		}
		b.EndLeaf()
	}
	return pts, b.Build()
}

func TestVZM2ZeroFalseNegativesAndWireRoundTrip(t *testing.T) {
	const n, leafRows = 32768, 128
	for _, mode := range []string{"morton", "hilbert"} {
		pts, tbl := buildClustered2D(n, leafRows, mode, 7)
		// Wire round-trip + fail-closed corruption checks.
		raw := tbl.MarshalAppend(nil)
		dec, err := UnmarshalVZM2(raw)
		if err != nil {
			t.Fatalf("%s UnmarshalVZM2: %v", mode, err)
		}
		if dec.Dims() != tbl.Dims() || dec.Curve() != tbl.Curve() || dec.NumLeaves() != tbl.NumLeaves() {
			t.Fatalf("%s header mismatch", mode)
		}
		if _, err := UnmarshalVZM2(raw[:len(raw)-1]); err == nil {
			t.Fatalf("%s expected truncation error", mode)
		}
		bad := slices.Clone(raw)
		bad[len(bad)-1] ^= 0x01
		if _, err := UnmarshalVZM2(bad); err == nil {
			t.Fatalf("%s expected CRC error", mode)
		}
		bad = slices.Clone(raw)
		bad[4] = 99
		if _, err := UnmarshalVZM2(bad); err == nil {
			t.Fatalf("%s expected version error", mode)
		}

		// Exact zero-false-negative check across 200 random 2D boxes + point equality.
		rng := rand.New(rand.NewSource(99))
		var out []uint32
		var bitset []uint64
		for qIdx := range 200 {
			var q VZM2BoxQuery
			if qIdx%5 == 0 {
				// Exact point lookup exercising Bloom filter.
				p := pts[rng.Intn(n)]
				q = VZM2BoxQuery{
					Min:    [VZM2MaxDims]int64{p.x, p.y},
					Max:    [VZM2MaxDims]int64{p.x, p.y},
					Active: [VZM2MaxDims]bool{true, true},
				}
			} else {
				x0 := int64(rng.Intn(950_000))
				y0 := int64(rng.Intn(950_000))
				q = VZM2BoxQuery{
					Min:    [VZM2MaxDims]int64{x0, y0},
					Max:    [VZM2MaxDims]int64{x0 + 50_000, y0 + 50_000},
					Active: [VZM2MaxDims]bool{true, true},
				}
			}
			out = dec.PruneBoxInto(out, q)
			matched, bs := dec.PruneBoxBitsetInto(bitset, q)
			bitset = bs
			cnt, _ := dec.PruneBoxCount(q)
			if matched != len(out) || cnt != len(out) {
				t.Fatalf("%s count mismatch: into=%d bitset=%d count=%d", mode, len(out), matched, cnt)
			}
			kept := make([]bool, dec.NumLeaves())
			for _, lf := range out {
				kept[lf] = true
				if bitset[lf>>6]&(uint64(1)<<(lf&63)) == 0 {
					t.Fatalf("%s bitset missing leaf %d", mode, lf)
				}
			}
			for i, p := range pts {
				if p.x >= q.Min[0] && p.x <= q.Max[0] && p.y >= q.Min[1] && p.y <= q.Max[1] {
					lf := i / leafRows
					if !kept[lf] {
						t.Fatalf("%s FALSE NEGATIVE q=%+v point=%+v leaf=%d", mode, q, p, lf)
					}
				}
			}
		}
	}
}

func TestVZM2PruningEffectiveness(t *testing.T) {
	const n, leafRows = 262144, 128 // 2,048 leaves
	rng := rand.New(rand.NewSource(1234))
	// 2D 1%x1% box (0.01% area) — proves 95-99%+ pruning vs single-column PK!
	for _, mode := range []string{"pk", "morton", "hilbert"} {
		_, tbl := buildClustered2D(n, leafRows, mode, 42)
		var keptTotal, totalLeaves int
		const queries = 100
		for range queries {
			x0 := int64(rng.Intn(990_000))
			y0 := int64(rng.Intn(990_000))
			q := VZM2BoxQuery{
				Min:    [VZM2MaxDims]int64{x0, y0},
				Max:    [VZM2MaxDims]int64{x0 + 10_000, y0 + 10_000},
				Active: [VZM2MaxDims]bool{true, true},
			}
			m, tot := tbl.PruneBoxCount(q)
			keptTotal += m
			totalLeaves += tot
		}
		prunedPct := (1.0 - float64(keptTotal)/float64(totalLeaves)) * 100.0
		t.Logf("2D 1%%x1%% box %-8s: avg kept %.2f / %d leaves (%.2f%% pruned, %.2f B/row)",
			mode, float64(keptTotal)/queries, tbl.NumLeaves(), prunedPct, float64(tbl.Bytes())/float64(n))
		if mode != "pk" && prunedPct < 98.0 {
			t.Fatalf("2D %s pruned only %.2f%%, want >= 98%%", mode, prunedPct)
		}
	}
	// 2D y-only 1% slice — Hilbert/Morton prune ~90%+ vs 0% for PK(x)!
	for _, mode := range []string{"pk", "morton", "hilbert"} {
		_, tbl := buildClustered2D(n, leafRows, mode, 42)
		var keptTotal, totalLeaves int
		const queries = 100
		for range queries {
			y0 := int64(rng.Intn(990_000))
			q := VZM2BoxQuery{
				Min:    [VZM2MaxDims]int64{0, y0},
				Max:    [VZM2MaxDims]int64{0, y0 + 10_000},
				Active: [VZM2MaxDims]bool{false, true},
			}
			m, tot := tbl.PruneBoxCount(q)
			keptTotal += m
			totalLeaves += tot
		}
		prunedPct := (1.0 - float64(keptTotal)/float64(totalLeaves)) * 100.0
		t.Logf("2D y-only 1%% %-8s: avg kept %.2f / %d leaves (%.2f%% pruned)",
			mode, float64(keptTotal)/queries, tbl.NumLeaves(), prunedPct)
	}
	// 3D 5%x5%x5% cube (0.0125% volume).
	for _, mode := range []string{"pk", "morton", "hilbert"} {
		_, tbl := buildClustered3D(n, leafRows, mode, 42)
		var keptTotal, totalLeaves int
		const queries = 100
		for range queries {
			x0 := int64(rng.Intn(950_000))
			y0 := int64(rng.Intn(950_000))
			z0 := int64(rng.Intn(950_000))
			q := VZM2BoxQuery{
				Min:    [VZM2MaxDims]int64{x0, y0, z0},
				Max:    [VZM2MaxDims]int64{x0 + 50_000, y0 + 50_000, z0 + 50_000},
				Active: [VZM2MaxDims]bool{true, true, true},
			}
			m, tot := tbl.PruneBoxCount(q)
			keptTotal += m
			totalLeaves += tot
		}
		prunedPct := (1.0 - float64(keptTotal)/float64(totalLeaves)) * 100.0
		t.Logf("3D 5%% cube  %-8s: avg kept %.2f / %d leaves (%.2f%% pruned, %.2f B/row)",
			mode, float64(keptTotal)/queries, tbl.NumLeaves(), prunedPct, float64(tbl.Bytes())/float64(n))
		if mode != "pk" && prunedPct < 95.0 {
			t.Fatalf("3D %s pruned only %.2f%%, want >= 95%%", mode, prunedPct)
		}
	}
}

func TestVZM2ZeroAllocs(t *testing.T) {
	_, tbl := buildClustered2D(16384, 128, "hilbert", 7)
	q := VZM2BoxQuery{
		Min:    [VZM2MaxDims]int64{100_000, 100_000},
		Max:    [VZM2MaxDims]int64{150_000, 150_000},
		Active: [VZM2MaxDims]bool{true, true},
	}
	out := make([]uint32, 0, tbl.NumLeaves())
	bs := make([]uint64, (tbl.NumLeaves()+63)/64)
	wire := make([]byte, 0, tbl.Bytes())
	if a := testing.AllocsPerRun(200, func() {
		out = tbl.PruneBoxInto(out, q)
	}); a != 0 {
		t.Fatalf("PruneBoxInto allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		_, bs = tbl.PruneBoxBitsetInto(bs, q)
	}); a != 0 {
		t.Fatalf("PruneBoxBitsetInto allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		_, _ = tbl.PruneBoxCount(q)
	}); a != 0 {
		t.Fatalf("PruneBoxCount allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		wire = tbl.MarshalAppend(wire[:0])
	}); a != 0 {
		t.Fatalf("MarshalAppend allocs = %v, want 0", a)
	}
}

func BenchmarkVZM2PruneAndEncode(b *testing.B) {
	const n, leafRows = 262144, 128
	q2 := VZM2BoxQuery{
		Min:    [VZM2MaxDims]int64{200_000, 300_000},
		Max:    [VZM2MaxDims]int64{210_000, 310_000},
		Active: [VZM2MaxDims]bool{true, true},
	}
	for _, mode := range []string{"pk", "morton", "hilbert"} {
		_, tbl := buildClustered2D(n, leafRows, mode, 42)
		out := make([]uint32, 0, tbl.NumLeaves())
		m, tot := tbl.PruneBoxCount(q2)
		pruned := (1.0 - float64(m)/float64(tot)) * 100.0
		b.Run("Prune2D/"+mode, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				out = tbl.PruneBoxInto(out, q2)
			}
			b.ReportMetric(pruned, "pruned-%")
			b.ReportMetric(float64(len(out)), "leaves-kept")
		})
	}
	b.Run("MortonEncode2D", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint64
		for i := range b.N {
			sink += MortonEncode2D(uint32(i+1), uint32(i*37+1))
		}
		vzm2BenchSink = sink
	})
	b.Run("HilbertEncode2D", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint64
		for i := range b.N {
			sink += HilbertEncode2D(uint32(i+1), uint32(i*37+1))
		}
		vzm2BenchSink = sink
	})
	b.Run("MortonEncode3D", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint64
		for i := range b.N {
			sink += MortonEncode3D(uint32(i+1)&VZM2MaxCoord3D, uint32(i*17+1)&VZM2MaxCoord3D, uint32(i*31+1)&VZM2MaxCoord3D)
		}
		vzm2BenchSink = sink
	})
	b.Run("HilbertEncode3D", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint64
		for i := range b.N {
			sink += HilbertEncode3D(uint32(i+1)&VZM2MaxCoord3D, uint32(i*17+1)&VZM2MaxCoord3D, uint32(i*31+1)&VZM2MaxCoord3D)
		}
		vzm2BenchSink = sink
	})
}

var vzm2BenchSink uint64
