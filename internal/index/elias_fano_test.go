package index

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/rand/v2"
	"sort"
	"testing"
)

func TestSelect64ExhaustiveAndRandom(t *testing.T) {
	// Single-bit patterns.
	for b := 0; b < 64; b++ {
		w := uint64(1) << b
		if got := select64(w, 0); got != b {
			t.Fatalf("select64(1<<%d, 0) = %d, want %d", b, got, b)
		}
	}
	// All-ones pattern.
	all := ^uint64(0)
	for k := 0; k < 64; k++ {
		if got := select64(all, k); got != k {
			t.Fatalf("select64(all, %d) = %d, want %d", k, got, k)
		}
	}
	// Random patterns against scalar reference.
	rng := rand.New(rand.NewPCG(0xE11A5F, 0xFA4001))
	for iter := 0; iter < 5000; iter++ {
		w := rng.Uint64()
		if w == 0 {
			continue
		}
		k := 0
		for b := 0; b < 64; b++ {
			if (w & (uint64(1) << b)) != 0 {
				if got := select64(w, k); got != b {
					t.Fatalf("iter=%d w=%#x k=%d: got %d, want %d", iter, w, k, got, b)
				}
				k++
			}
		}
	}
}

func TestEliasFanoRoundTripAndQueries(t *testing.T) {
	rng := rand.New(rand.NewPCG(17, 42))
	cases := []struct {
		name string
		vals []uint64
	}{
		{"empty", nil},
		{"single", []uint64{42}},
		{"single_max", []uint64{math.MaxUint64}},
		{"all_equal", []uint64{7, 7, 7, 7, 7, 7}},
		{"contiguous_1024", makeSeq(1000, 1024, 1)},
		{"wide_gap_long_superblock", func() []uint64 {
			// Triggers long-superblock exact position table (span > 16384 bits).
			out := make([]uint64, 0, 600)
			for i := 0; i < 300; i++ {
				out = append(out, uint64(i))
			}
			for i := 0; i < 300; i++ {
				out = append(out, 1_000_000+uint64(i)*2)
			}
			return out
		}()},
		{"extreme_u64_bounds", []uint64{0, 1 << 62, math.MaxUint64}},
		{"duplicates_large_bucket", func() []uint64 {
			// Many items with identical hi and varying lo (hits bucket binary search).
			out := make([]uint64, 0, 1024)
			for i := 0; i < 200; i++ {
				out = append(out, uint64(i*5))
			}
			for i := 0; i < 600; i++ {
				out = append(out, 10_000+uint64(i%50))
			}
			sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
			for i := 0; i < 224; i++ {
				out = append(out, 1_000_000+uint64(i*17))
			}
			return out
		}()},
		{"random_4096_gap16", makeRandomMonotone(rng, 4096, 16, 10000)},
		{"random_4096_gap1024", makeRandomMonotone(rng, 4096, 1024, 0)},
	}

	var buf []byte
	var decoded EliasFano
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ef, err := BuildEliasFano(tc.vals)
			if err != nil {
				t.Fatalf("BuildEliasFano: %v", err)
			}
			if ef.Len() != len(tc.vals) {
				t.Fatalf("Len() = %d, want %d", ef.Len(), len(tc.vals))
			}
			for i, want := range tc.vals {
				if got := ef.At(i); got != want {
					t.Fatalf("At(%d) = %d, want %d", i, got, want)
				}
			}

			// Verify NextGEQ matches sort.Search across exact, +/-1, out-of-range, and random probes.
			probes := []uint64{0, 1, math.MaxUint64}
			for i := 0; i < len(tc.vals); i += max(1, len(tc.vals)/64) {
				v := tc.vals[i]
				if v > 0 {
					probes = append(probes, v-1)
				}
				probes = append(probes, v)
				if v < math.MaxUint64 {
					probes = append(probes, v+1)
				}
			}
			for i := 0; i < 64 && len(tc.vals) > 0; i++ {
				span := tc.vals[len(tc.vals)-1] - tc.vals[0]
				if span > 0 {
					probes = append(probes, tc.vals[0]+rng.Uint64N(span))
				}
			}
			for _, q := range probes {
				wantIdx := sort.Search(len(tc.vals), func(i int) bool { return tc.vals[i] >= q })
				gotIdx, gotVal, gotOK := ef.NextGEQ(q)
				if wantIdx == len(tc.vals) {
					if gotOK || gotIdx != len(tc.vals) {
						t.Fatalf("NextGEQ(%d) = (%d, %d, %v), want not found", q, gotIdx, gotVal, gotOK)
					}
				} else if !gotOK || gotIdx != wantIdx || gotVal != tc.vals[wantIdx] {
					t.Fatalf("NextGEQ(%d) = (%d, %d, %v), want (%d, %d, true)",
						q, gotIdx, gotVal, gotOK, wantIdx, tc.vals[wantIdx])
				}
			}

			// Verify EF01 wire round-trip.
			buf, err = ef.MarshalInto(buf)
			if err != nil {
				t.Fatalf("MarshalInto: %v", err)
			}
			if len(buf) != ef.SerializedSize() {
				t.Fatalf("len(buf) = %d, want %d", len(buf), ef.SerializedSize())
			}
			if err := decoded.UnmarshalInto(buf); err != nil {
				t.Fatalf("UnmarshalInto: %v", err)
			}
			if decoded.Len() != ef.Len() {
				t.Fatalf("decoded.Len() = %d, want %d", decoded.Len(), ef.Len())
			}
			for i, want := range tc.vals {
				if got := decoded.At(i); got != want {
					t.Fatalf("decoded.At(%d) = %d, want %d", i, got, want)
				}
			}
		})
	}
}

func TestEliasFanoFailClosed(t *testing.T) {
	if _, err := BuildEliasFano([]uint64{10, 9}); err != errEFUnsorted {
		t.Fatalf("expected errEFUnsorted, got %v", err)
	}

	vals := makeSeq(100, 1024, 5)
	ef, err := BuildEliasFano(vals)
	if err != nil {
		t.Fatalf("BuildEliasFano: %v", err)
	}
	wire, err := ef.MarshalInto(nil)
	if err != nil {
		t.Fatalf("MarshalInto: %v", err)
	}

	// Truncation.
	if _, err := UnmarshalEliasFano(wire[:efHdrLen]); err != errEFTruncated {
		t.Fatalf("truncated: got %v, want errEFTruncated", err)
	}
	// Bad magic.
	bad := append([]byte(nil), wire...)
	bad[0] = 'X'
	if _, err := UnmarshalEliasFano(bad); err != errEFMagic {
		t.Fatalf("bad magic: got %v, want errEFMagic", err)
	}
	// Bad version.
	bad = append([]byte(nil), wire...)
	bad[4] = 99
	if _, err := UnmarshalEliasFano(bad); err != errEFVersion {
		t.Fatalf("bad version: got %v, want errEFVersion", err)
	}
	// Bad CRC.
	bad = append([]byte(nil), wire...)
	bad[efHdrLen] ^= 0x01
	if _, err := UnmarshalEliasFano(bad); err != errEFChecksum {
		t.Fatalf("bad crc: got %v, want errEFChecksum", err)
	}
	// Valid CRC but corrupted upper tail bit (must fail closed).
	bad = append([]byte(nil), wire...)
	lastUpperOff := efHdrLen + len(ef.lower)*8 + (len(ef.upper)-1)*8
	lastWord := binary.LittleEndian.Uint64(bad[lastUpperOff : lastUpperOff+8])
	binary.LittleEndian.PutUint64(bad[lastUpperOff:lastUpperOff+8], lastWord|(uint64(1)<<63))
	crc := crc32.Checksum(bad[:len(bad)-4], efCRC32CTable)
	binary.LittleEndian.PutUint32(bad[len(bad)-4:], crc)
	if _, err := UnmarshalEliasFano(bad); err != errEFCorrupt {
		t.Fatalf("corrupt sentinel/tail: got %v, want errEFCorrupt", err)
	}
}

func TestEliasFanoIntersectAndZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(99, 101))
	aVals := makeUniqueSorted(rng, 4096, 8)
	bVals := makeUniqueSorted(rng, 2048, 16)
	cVals := makeUniqueSorted(rng, 512, 64)
	dVals := makeUniqueSorted(rng, 256, 128)

	a, err := BuildEliasFano(aVals)
	if err != nil {
		t.Fatal(err)
	}
	b, err := BuildEliasFano(bVals)
	if err != nil {
		t.Fatal(err)
	}
	c, err := BuildEliasFano(cVals)
	if err != nil {
		t.Fatal(err)
	}
	d, err := BuildEliasFano(dVals)
	if err != nil {
		t.Fatal(err)
	}

	// Verify 2-way, 3-way, and 4-way intersections against reference merge.
	checkIntersect := func(name string, efs []*EliasFano, raws [][]uint64) {
		t.Helper()
		want := refIntersect(raws)
		got := IntersectInto(nil, efs)
		if len(got) != len(want) {
			t.Fatalf("%s len = %d, want %d", name, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s[%d] = %d, want %d", name, i, got[i], want[i])
			}
		}
	}
	checkIntersect("2-way", []*EliasFano{a, b}, [][]uint64{aVals, bVals})
	checkIntersect("3-way", []*EliasFano{a, b, c}, [][]uint64{aVals, bVals, cVals})
	checkIntersect("4-way", []*EliasFano{a, b, c, d}, [][]uint64{aVals, bVals, cVals, dVals})

	dupA, err := BuildEliasFano([]uint64{1, 5, 5, 5, 10, 10, 20})
	if err != nil {
		t.Fatal(err)
	}
	dupB, err := BuildEliasFano([]uint64{5, 5, 7, 10, 20, 20})
	if err != nil {
		t.Fatal(err)
	}
	checkIntersect("2-way-dup", []*EliasFano{dupA, dupB}, [][]uint64{{1, 5, 5, 5, 10, 10, 20}, {5, 5, 7, 10, 20, 20}})

	// Warm zero-alloc gates.
	var sink uint64
	if allocs := testing.AllocsPerRun(200, func() {
		sink += a.At(1234)
	}); allocs != 0 {
		t.Fatalf("At allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		_, v, _ := a.NextGEQ(aVals[2000])
		sink += v
	}); allocs != 0 {
		t.Fatalf("NextGEQ allocs = %.2f, want 0", allocs)
	}
	dst := make([]uint64, 0, len(cVals))
	lists := []*EliasFano{a, b, c}
	if allocs := testing.AllocsPerRun(200, func() {
		dst = IntersectInto(dst, lists)
		sink += uint64(len(dst))
	}); allocs != 0 {
		t.Fatalf("IntersectInto allocs = %.2f, want 0", allocs)
	}
	wire, err := a.MarshalInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	var dec EliasFano
	if err := dec.UnmarshalInto(wire); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if err := dec.UnmarshalInto(wire); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("UnmarshalInto allocs = %.2f, want 0", allocs)
	}
	if sink == 0 {
		t.Fatal("unexpected zero sink")
	}
}

func makeSeq(start uint64, n int, step uint64) []uint64 {
	out := make([]uint64, n)
	for i := range out {
		out[i] = start + uint64(i)*step
	}
	return out
}

func makeRandomMonotone(rng *rand.Rand, n int, avgGap uint64, base uint64) []uint64 {
	out := make([]uint64, n)
	cur := base
	maxStep := avgGap*2 + 1
	for i := range out {
		out[i] = cur
		cur += rng.Uint64N(maxStep)
	}
	return out
}

func makeUniqueSorted(rng *rand.Rand, n int, avgGap uint64) []uint64 {
	out := make([]uint64, n)
	cur := rng.Uint64N(avgGap + 1)
	maxStep := max(uint64(1), avgGap*2-1)
	for i := range out {
		out[i] = cur
		cur += 1 + rng.Uint64N(maxStep)
	}
	return out
}

func refIntersect(raws [][]uint64) []uint64 {
	if len(raws) == 0 {
		return nil
	}
	cur := make(map[uint64]struct{}, len(raws[0]))
	for _, v := range raws[0] {
		cur[v] = struct{}{}
	}
	for i := 1; i < len(raws); i++ {
		next := make(map[uint64]struct{}, len(cur))
		for _, v := range raws[i] {
			if _, ok := cur[v]; ok {
				next[v] = struct{}{}
			}
		}
		cur = next
	}
	out := make([]uint64, 0, len(cur))
	for v := range cur {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func BenchmarkEliasFano1M(b *testing.B) {
	const N = 1 << 20 // 1,048,576 monotone keys
	rng := rand.New(rand.NewPCG(20261223, 7))
	raw := makeUniqueSorted(rng, N, 16)
	rawB := makeUniqueSorted(rng, N/4, 64)
	rawC := makeUniqueSorted(rng, N/16, 256)

	ef, err := BuildEliasFano(raw)
	if err != nil {
		b.Fatal(err)
	}
	efB, err := BuildEliasFano(rawB)
	if err != nil {
		b.Fatal(err)
	}
	efC, err := BuildEliasFano(rawC)
	if err != nil {
		b.Fatal(err)
	}

	rawBytes := len(raw) * 8
	efBytes := ef.SizeBytes()
	b.Logf("N=%d gap~16: raw=%d B (64.00 b/item), EF01=%d B (%.2f b/item, %.2fx smaller)",
		N, rawBytes, efBytes, ef.BitsPerItem(), float64(rawBytes)/float64(efBytes))
	for _, g := range []uint64{1, 2, 4, 16, 256, 1024} {
		sample := makeUniqueSorted(rand.New(rand.NewPCG(7, g)), N, g)
		sef, err := BuildEliasFano(sample)
		if err != nil {
			b.Fatal(err)
		}
		b.Logf("  density gap~%d: EF01=%d B (%.2f b/item, %.2fx smaller than []uint64)",
			g, sef.SizeBytes(), sef.BitsPerItem(), float64(rawBytes)/float64(sef.SizeBytes()))
	}

	// Precompute deterministic random queries.
	const Q = 4096
	indices := make([]int, Q)
	probes := make([]uint64, Q)
	maxVal := raw[N-1]
	for i := 0; i < Q; i++ {
		indices[i] = rng.IntN(N)
		probes[i] = rng.Uint64N(maxVal)
	}

	b.Run("At/raw", func(b *testing.B) {
		var sink uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sink += raw[indices[i&(Q-1)]]
		}
		benchSinkEF = sink
	})
	b.Run("At/ef01", func(b *testing.B) {
		var sink uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sink += ef.At(indices[i&(Q-1)])
		}
		benchSinkEF = sink
	})
	b.Run("NextGEQ/sort.Search", func(b *testing.B) {
		var sink uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			q := probes[i&(Q-1)]
			idx := sort.Search(len(raw), func(j int) bool { return raw[j] >= q })
			if idx < len(raw) {
				sink += raw[idx]
			}
		}
		benchSinkEF = sink
	})
	b.Run("NextGEQ/ef01", func(b *testing.B) {
		var sink uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, v, ok := ef.NextGEQ(probes[i&(Q-1)])
			if ok {
				sink += v
			}
		}
		benchSinkEF = sink
	})
	b.Run("Intersect3/raw_sortSearch", func(b *testing.B) {
		dst := make([]uint64, 0, len(rawC))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			dst = dst[:0]
			for _, v := range rawC {
				ib := sort.Search(len(rawB), func(j int) bool { return rawB[j] >= v })
				if ib >= len(rawB) || rawB[ib] != v {
					continue
				}
				ia := sort.Search(len(raw), func(j int) bool { return raw[j] >= v })
				if ia < len(raw) && raw[ia] == v {
					dst = append(dst, v)
				}
			}
			benchSinkEF = uint64(len(dst))
		}
	})
	b.Run("Intersect3/ef01", func(b *testing.B) {
		dst := make([]uint64, 0, len(rawC))
		lists := []*EliasFano{ef, efB, efC}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			dst = IntersectInto(dst, lists)
			benchSinkEF = uint64(len(dst))
		}
	})
}

var benchSinkEF uint64
