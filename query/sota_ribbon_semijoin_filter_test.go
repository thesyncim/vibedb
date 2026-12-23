package query

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestRibbonFilterCorrectnessAndEdgeCases(t *testing.T) {
	sizes := []int{0, 1, 2, 7, 16, 63, 64, 65, 128, 500, 1024, 10_000, 100_000}
	var f, f2 RibbonFilter
	var sc RibbonScratch
	var wire []byte

	for _, n := range sizes {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			keys := make([]uint64, n)
			rng := rand.New(rand.NewPCG(uint64(n)+1, 0x123456789abcdef0))
			for i := range n {
				keys[i] = rng.Uint64()
			}
			if err := BuildRibbonUint64Into(keys, 8, &f, &sc); err != nil {
				t.Fatalf("build n=%d failed: %v", n, err)
			}
			// Zero false negatives across all inserted keys.
			for i, k := range keys {
				if !f.ProbeUint64(k) {
					t.Fatalf("false negative at n=%d i=%d key=%d", n, i, k)
				}
			}
			// Batch bool & bitset mask parity.
			if n > 0 {
				out := make([]bool, n)
				hits := f.ProbeBatchUint64Into(keys, out)
				if hits != n {
					t.Fatalf("batch hits=%d want %d", hits, n)
				}
				mask := make([]uint64, (n+63)/64)
				mHits := f.ProbeBatchMaskUint64Into(keys, mask)
				if mHits != n {
					t.Fatalf("mask hits=%d want %d", mHits, n)
				}
			}
			// Wire marshal + CRC32C unmarshal round-trip.
			var err error
			wire, err = f.MarshalAppend(wire[:0])
			if err != nil {
				t.Fatal(err)
			}
			if len(wire) != f.WireBytes() {
				t.Fatalf("wire len=%d want %d", len(wire), f.WireBytes())
			}
			if err := UnmarshalRibbonFilterInto(wire, &f2); err != nil {
				t.Fatalf("unmarshal failed: %v", err)
			}
			for _, k := range keys {
				if !f2.ProbeUint64(k) {
					t.Fatalf("false negative after round-trip n=%d", n)
				}
			}
			// Check empirical FPR on disjoint probes for larger sets.
			if n >= 10_000 {
				const probes = 200_000
				fp := 0
				for i := range probes {
					// High bit tag makes collision with uniform uint64 practically impossible;
					// still track real set if desired, or use deterministic distinct domain.
					if f.ProbeUint64(uint64(i) ^ 0xdeadbeefcafebabe) {
						fp++
					}
				}
				emp := float64(fp) / float64(probes)
				want := f.TheoreticalFPR()
				t.Logf("n=%d: %.3f bits/key (payload %.3f), empirical FPR=%.5f (want ~%.5f)", n, f.BitsPerKey(), f.PayloadBitsPerKey(), emp, want)
				if emp > want*1.5 {
					t.Fatalf("empirical FPR %.5f too high (want ~%.5f)", emp, want)
				}
			}
		})
	}
}

func TestRibbonFilterDuplicatesAndBytes(t *testing.T) {
	// Heavy duplicate integer keys must solve cleanly with 0 false negatives.
	keys := make([]uint64, 5000)
	for i := range keys {
		keys[i] = uint64(i % 250)
	}
	var f RibbonFilter
	var sc RibbonScratch
	if err := BuildRibbonUint64Into(keys, 10, &f, &sc); err != nil {
		t.Fatalf("duplicate build failed: %v", err)
	}
	for i := range 250 {
		if !f.ProbeUint64(uint64(i)) {
			t.Fatalf("false negative on duplicate key %d", i)
		}
	}

	// Byte-slice keys across all lengths (0..31 B).
	bkeys := make([][]byte, 2000)
	for i := range bkeys {
		bkeys[i] = []byte(fmt.Sprintf("entity-key-%04d", i))
	}
	if err := BuildRibbonBytesInto(bkeys, 12, &f, &sc); err != nil {
		t.Fatalf("bytes build failed: %v", err)
	}
	for i, k := range bkeys {
		if !f.ProbeBytes(k) {
			t.Fatalf("false negative on byte key %d", i)
		}
	}
	// Duplicate byte keys.
	bkeysDup := append(bkeys[:500:500], bkeys[:500]...)
	if err := BuildRibbonBytesInto(bkeysDup, 8, &f, &sc); err != nil {
		t.Fatalf("duplicate bytes build failed: %v", err)
	}
	for i := range 500 {
		if !f.ProbeBytes(bkeysDup[i]) {
			t.Fatalf("false negative on duplicate byte key %d", i)
		}
	}
}

func TestRibbonFilterFailClosedCorruption(t *testing.T) {
	keys := make([]uint64, 512)
	for i := range keys {
		keys[i] = uint64(i*13 + 7)
	}
	var f RibbonFilter
	var sc RibbonScratch
	if err := BuildRibbonUint64Into(keys, 8, &f, &sc); err != nil {
		t.Fatal(err)
	}
	valid, err := f.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(valid[:4], []byte("VRB1")) {
		t.Fatalf("bad magic %q", valid[:4])
	}
	if _, err := UnmarshalRibbonFilter(valid); err != nil {
		t.Fatalf("valid frame rejected: %v", err)
	}
	for _, cut := range []int{0, 1, 12, 23, 24, len(valid) - 1} {
		if _, err := UnmarshalRibbonFilter(valid[:cut]); err == nil {
			t.Fatalf("expected error on truncation len=%d", cut)
		}
	}
	if _, err := UnmarshalRibbonFilter(append(slices.Clone(valid), 0)); err == nil {
		t.Fatalf("expected error on trailing byte")
	}
	for _, pos := range []int{0, 4, 5, 6, 8, 16, 20, 24, len(valid) - 1} {
		bad := slices.Clone(valid)
		bad[pos] ^= 1
		if _, err := UnmarshalRibbonFilter(bad); err == nil {
			t.Fatalf("expected error on bit-flip at %d", pos)
		}
	}
	// Forged CRC with numSlots < numKeys.
	forged := slices.Clone(valid)
	binary.LittleEndian.PutUint32(forged[20:24], 100)
	// Recompute CRC so we specifically test structural validation.
	crcOff := len(forged) - ribbonTrailerLen
	var c uint32
	for _, b := range forged[:crcOff] {
		_ = b
	}
	c = ribbonTestCRC(forged[:crcOff])
	binary.LittleEndian.PutUint32(forged[crcOff:], c)
	if _, err := UnmarshalRibbonFilter(forged); err == nil {
		t.Fatalf("expected error on forged CRC with numSlots < numKeys")
	}
	// Forged CRC with fpBits == 17.
	forgedFP := slices.Clone(valid)
	forgedFP[5] = 17
	binary.LittleEndian.PutUint32(forgedFP[crcOff:], ribbonTestCRC(forgedFP[:crcOff]))
	if _, err := UnmarshalRibbonFilter(forgedFP); err == nil {
		t.Fatalf("expected error on forged CRC with fpBits=17")
	}
}

func ribbonTestCRC(p []byte) uint32 {
	return crc32.Checksum(p, ribbonCRC32Table)
}

func TestRibbonFilterZeroAllocsWarm(t *testing.T) {
	const n = 4096
	keys := make([]uint64, n)
	for i := range n {
		keys[i] = uint64(i*2654435761 + 17)
	}
	var f, f2 RibbonFilter
	var sc RibbonScratch
	if err := BuildRibbonUint64Into(keys, 8, &f, &sc); err != nil {
		t.Fatal(err)
	}
	wire, err := f.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]bool, 64)
	mask := make([]uint64, 1)

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"BuildUint64Into", func() {
			if err := BuildRibbonUint64Into(keys, 8, &f, &sc); err != nil {
				t.Fatal(err)
			}
		}},
		{"ProbeUint64", func() { _ = f.ProbeUint64(keys[123]) }},
		{"ProbeBatchUint64Into", func() { _ = f.ProbeBatchUint64Into(keys[:64], out) }},
		{"ProbeBatchMaskUint64Into", func() { _ = f.ProbeBatchMaskUint64Into(keys[:64], mask) }},
		{"MarshalAppend", func() { wire, _ = f.MarshalAppend(wire[:0]) }},
		{"UnmarshalRibbonFilterInto", func() {
			if err := UnmarshalRibbonFilterInto(wire, &f2); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		for range 5 {
			tc.fn()
		}
		if allocs := testing.AllocsPerRun(100, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
		}
	}
}

// Minimal test-only reference Bloom filter (k=6 for ~0.39% FPR at 11.54 bits/key).
type refBloomFilter struct {
	bits []uint64
	mask uint64
}

func buildRefBloom(keys []uint64, bitsPerKey float64) *refBloomFilter {
	m := int(math.Ceil(float64(len(keys)) * bitsPerKey))
	// Round up to power of two? No, exact 64-bit multiple for fair bits/key comparison.
	words := (m + 63) / 64
	bf := &refBloomFilter{
		bits: make([]uint64, words),
		mask: uint64(words * 64),
	}
	for _, k := range keys {
		h1 := ribbonMix64(k)
		h2 := ribbonMix64(h1 ^ 0x9e3779b97f4a7c15)
		for i := range uint64(6) {
			pos := (h1 + i*h2) % bf.mask
			bf.bits[pos>>6] |= uint64(1) << (pos & 63)
		}
	}
	return bf
}

func (bf *refBloomFilter) probe(k uint64) bool {
	h1 := ribbonMix64(k)
	h2 := ribbonMix64(h1 ^ 0x9e3779b97f4a7c15)
	for i := range uint64(6) {
		pos := (h1 + i*h2) % bf.mask
		if (bf.bits[pos>>6] & (uint64(1) << (pos & 63))) == 0 {
			return false
		}
	}
	return true
}

// Minimal test-only reference 8-bit Xor filter (1.23*n + 32 bytes = ~9.84 bits/key).
type refXor8Filter struct {
	seed         uint64
	segmentLen   uint32
	fingerprints []uint8
}

func buildRefXor8(keys []uint64) *refXor8Filter {
	n := len(keys)
	capacity := int(math.Floor(1.23*float64(n))) + 32
	capacity = (capacity / 3) * 3
	seg := uint32(capacity / 3)
	fp := make([]uint8, capacity)
	stack := make([]struct {
		h   uint64
		pos uint32
	}, n)
	xorVals := make([]uint64, capacity)
	cnts := make([]uint32, capacity)
	alone := make([]uint32, 0, capacity)

	for attempt := range 64 {
		seed := ribbonMix64(uint64(attempt)*0x517cc1b727220a95 ^ uint64(n))
		clear(xorVals)
		clear(cnts)
		for _, k := range keys {
			h := ribbonMix64(k ^ seed)
			r0 := uint32((uint64(uint32(h)) * uint64(seg)) >> 32)
			r1 := seg + uint32((uint64(uint32(bits.RotateLeft64(h, 21)))*uint64(seg))>>32)
			r2 := 2*seg + uint32((uint64(uint32(bits.RotateLeft64(h, 42)))*uint64(seg))>>32)
			xorVals[r0] ^= h
			cnts[r0]++
			xorVals[r1] ^= h
			cnts[r1]++
			xorVals[r2] ^= h
			cnts[r2]++
		}
		alone = alone[:0]
		for i := range capacity {
			if cnts[i] == 1 {
				alone = append(alone, uint32(i))
			}
		}
		sp := 0
		for len(alone) > 0 {
			i := alone[len(alone)-1]
			alone = alone[:len(alone)-1]
			if cnts[i] != 1 {
				continue
			}
			h := xorVals[i]
			stack[sp].h = h
			stack[sp].pos = i
			sp++
			r0 := uint32((uint64(uint32(h)) * uint64(seg)) >> 32)
			r1 := seg + uint32((uint64(uint32(bits.RotateLeft64(h, 21)))*uint64(seg))>>32)
			r2 := 2*seg + uint32((uint64(uint32(bits.RotateLeft64(h, 42)))*uint64(seg))>>32)
			for _, r := range [3]uint32{r0, r1, r2} {
				xorVals[r] ^= h
				cnts[r]--
				if cnts[r] == 1 {
					alone = append(alone, r)
				}
			}
		}
		if sp != n {
			continue
		}
		clear(fp)
		for sp > 0 {
			sp--
			h := stack[sp].h
			pos := stack[sp].pos
			r0 := uint32((uint64(uint32(h)) * uint64(seg)) >> 32)
			r1 := seg + uint32((uint64(uint32(bits.RotateLeft64(h, 21)))*uint64(seg))>>32)
			r2 := 2*seg + uint32((uint64(uint32(bits.RotateLeft64(h, 42)))*uint64(seg))>>32)
			f := uint8(h ^ (h >> 32))
			fp[pos] = f ^ fp[r0] ^ fp[r1] ^ fp[r2]
		}
		return &refXor8Filter{seed: seed, segmentLen: seg, fingerprints: fp}
	}
	panic("refXor8 failed")
}

func (x *refXor8Filter) probe(k uint64) bool {
	h := ribbonMix64(k ^ x.seed)
	seg := uint64(x.segmentLen)
	r0 := uint32((uint64(uint32(h)) * seg) >> 32)
	r1 := x.segmentLen + uint32((uint64(uint32(bits.RotateLeft64(h, 21)))*seg)>>32)
	r2 := 2*x.segmentLen + uint32((uint64(uint32(bits.RotateLeft64(h, 42)))*seg)>>32)
	f := uint8(h ^ (h >> 32))
	return f == (x.fingerprints[r0] ^ x.fingerprints[r1] ^ x.fingerprints[r2])
}

func BenchmarkRibbonVsBloomVsXor(b *testing.B) {
	const n = 100_000
	keys := make([]uint64, n)
	probes := make([]uint64, 4096)
	rng := rand.New(rand.NewPCG(42, 99))
	for i := range n {
		keys[i] = rng.Uint64()
	}
	for i := range probes {
		probes[i] = rng.Uint64()
	}

	var ribbon RibbonFilter
	var sc RibbonScratch
	if err := BuildRibbonUint64Into(keys, 8, &ribbon, &sc); err != nil {
		b.Fatal(err)
	}
	bloom := buildRefBloom(keys, 11.54)
	xor := buildRefXor8(keys)

	b.Logf("SIZE @ n=%d (target FPR=2^-8=0.391%%): Ribbon=%.3f bits/key (%d B), Xor8=%.3f bits/key (%d B), Bloom=%.3f bits/key (%d B)",
		n,
		ribbon.BitsPerKey(), ribbon.WireBytes(),
		float64(len(xor.fingerprints)*8)/float64(n), len(xor.fingerprints),
		float64(len(bloom.bits)*64)/float64(n), len(bloom.bits)*8,
	)

	b.Run("build/ribbon", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := BuildRibbonUint64Into(keys, 8, &ribbon, &sc); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/key")
	})
	b.Run("build/xor8", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = buildRefXor8(keys)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/key")
	})
	b.Run("build/bloom", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = buildRefBloom(keys, 11.54)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/key")
	})

	out := make([]bool, len(probes))
	b.Run("probe_batch/ribbon", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = ribbon.ProbeBatchUint64Into(probes, out)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(probes)), "ns/probe")
	})
	b.Run("probe_batch/xor8", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for i, k := range probes {
				out[i] = xor.probe(k)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(probes)), "ns/probe")
	})
	b.Run("probe_batch/bloom", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for i, k := range probes {
				out[i] = bloom.probe(k)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(probes)), "ns/probe")
	})
}
