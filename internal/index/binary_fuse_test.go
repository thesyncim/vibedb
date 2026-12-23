package index

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/rand/v2"
	"testing"
)

func TestBinaryFuse8And16Correctness(t *testing.T) {
	rng := rand.New(rand.NewPCG(0xBFF1, 0x20261223))
	sizes := []int{0, 1, 2, 17, 100, 1024, 50_000}

	var buf []byte
	for _, n := range sizes {
		keys := make([]uint64, n)
		for i := range keys {
			keys[i] = uint64(i)*0x9e3779b9 + rng.Uint64N(1000)
		}
		f8, err := BuildBinaryFuse8(keys)
		if err != nil {
			t.Fatalf("n=%d BuildBinaryFuse8: %v", n, err)
		}
		f16, err := BuildBinaryFuse16(keys)
		if err != nil {
			t.Fatalf("n=%d BuildBinaryFuse16: %v", n, err)
		}
		for _, k := range keys {
			if !f8.Contains(k) {
				t.Fatalf("n=%d BinaryFuse8 false negative for %d", n, k)
			}
			if !f16.Contains(k) {
				t.Fatalf("n=%d BinaryFuse16 false negative for %d", n, k)
			}
		}

		// Wire round-trip.
		buf, err = f8.MarshalInto(buf)
		if err != nil {
			t.Fatal(err)
		}
		d8, err := OpenBinaryFuse8(buf)
		if err != nil {
			t.Fatalf("n=%d OpenBinaryFuse8: %v", n, err)
		}
		buf, err = f16.MarshalInto(buf)
		if err != nil {
			t.Fatal(err)
		}
		d16, err := OpenBinaryFuse16(buf)
		if err != nil {
			t.Fatalf("n=%d OpenBinaryFuse16: %v", n, err)
		}
		for _, k := range keys {
			if !d8.Contains(k) || !d16.Contains(k) {
				t.Fatalf("n=%d round-trip false negative for %d", n, k)
			}
		}

		if n == 50_000 {
			const probes = 200_000
			var fp8, fp16 int
			for i := 0; i < probes; i++ {
				q := 0xdeadbeef00000000 + uint64(i)*0x517cc1b7
				if f8.Contains(q) {
					fp8++
				}
				if f16.Contains(q) {
					fp16++
				}
			}
			rate8 := float64(fp8) / probes
			rate16 := float64(fp16) / probes
			t.Logf("n=%d: BFF8 %.2f b/key FPR=%.4f%%, BFF16 %.2f b/key FPR=%.5f%%",
				n, f8.BitsPerKey(), rate8*100, f16.BitsPerKey(), rate16*100)
			if rate8 > 0.006 {
				t.Fatalf("BFF8 FPR too high: %.4f%%", rate8*100)
			}
			if rate16 > 0.0002 {
				t.Fatalf("BFF16 FPR too high: %.5f%%", rate16*100)
			}
		}
	}

	// Duplicate keys must succeed automatically with 0% false negatives.
	dups := make([]uint64, 5000)
	for i := range dups {
		dups[i] = uint64(i % 777)
	}
	df8, err := BuildBinaryFuse8(dups)
	if err != nil {
		t.Fatalf("dup BuildBinaryFuse8: %v", err)
	}
	if df8.Len() != 777 {
		t.Fatalf("dup Len = %d, want 777", df8.Len())
	}
	for k := uint64(0); k < 777; k++ {
		if !df8.Contains(k) {
			t.Fatalf("dup false negative for %d", k)
		}
	}
}

func TestBinaryFuseFailClosedAndZeroAllocs(t *testing.T) {
	keys := make([]uint64, 4096)
	for i := range keys {
		keys[i] = uint64(i)*13 + 7
	}
	f8, err := BuildBinaryFuse8(keys)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := f8.MarshalInto(nil)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := OpenBinaryFuse8(wire[:bffHdrLen]); err != errBFFTruncated {
		t.Fatalf("truncated: got %v", err)
	}
	bad := append([]byte(nil), wire...)
	bad[0] = 'X'
	if _, err := OpenBinaryFuse8(bad); err != errBFFMagic {
		t.Fatalf("magic: got %v", err)
	}
	bad = append([]byte(nil), wire...)
	bad[4] = 9
	if _, err := OpenBinaryFuse8(bad); err != errBFFVersion {
		t.Fatalf("version: got %v", err)
	}
	if _, err := OpenBinaryFuse16(wire); err != errBFFWidth {
		t.Fatalf("width mismatch: got %v", err)
	}
	bad = append([]byte(nil), wire...)
	bad[bffHdrLen] ^= 1
	if _, err := OpenBinaryFuse8(bad); err != errBFFChecksum {
		t.Fatalf("checksum: got %v", err)
	}
	// Valid CRC but inconsistent arrayLen.
	bad = append([]byte(nil), wire...)
	binary.LittleEndian.PutUint32(bad[24:28], uint32(len(f8.fp)+1))
	crc := crc32.Checksum(bad[:len(bad)-4], bffCRC32CTable)
	binary.LittleEndian.PutUint32(bad[len(bad)-4:], crc)
	if _, err := OpenBinaryFuse8(bad); err != errBFFCorrupt {
		t.Fatalf("corrupt arrayLen: got %v", err)
	}

	// Warm zero-alloc gates.
	var sink bool
	if allocs := testing.AllocsPerRun(200, func() {
		sink = f8.Contains(keys[1234]) || sink
	}); allocs != 0 {
		t.Fatalf("BFF8 Contains allocs = %.2f, want 0", allocs)
	}
	f16, err := BuildBinaryFuse16(keys)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		sink = f16.Contains(keys[1234]) || sink
	}); allocs != 0 {
		t.Fatalf("BFF16 Contains allocs = %.2f, want 0", allocs)
	}
	var sc BinaryFuseScratch
	var reused BinaryFuse8
	if err := reused.BuildInto(keys, &sc); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(20, func() {
		if err := reused.BuildInto(keys, &sc); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("BFF8 BuildInto warm allocs = %.2f, want 0", allocs)
	}
	var dec BinaryFuse8
	if err := dec.UnmarshalInto(wire); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if err := dec.UnmarshalInto(wire); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("BFF8 UnmarshalInto warm allocs = %.2f, want 0", allocs)
	}
	if !sink {
		t.Fatal("unexpected false sink")
	}
}

type benchBloom struct {
	bits []uint64
	num  uint64
	k    uint64
}

func buildBenchBloom(keys []uint64, bitsPerKey float64, k uint64) *benchBloom {
	m := uint64(math.Ceil(float64(len(keys)) * bitsPerKey))
	words := (m + 63) / 64
	bf := &benchBloom{bits: make([]uint64, words), num: words * 64, k: k}
	for _, key := range keys {
		h1 := bffMix64(key)
		h2 := bffMix64(h1 ^ 0x9e3779b97f4a7c15)
		for i := uint64(0); i < k; i++ {
			pos := (h1 + i*h2) % bf.num
			bf.bits[pos>>6] |= uint64(1) << (pos & 63)
		}
	}
	return bf
}

func (bf *benchBloom) contains(key uint64) bool {
	h1 := bffMix64(key)
	h2 := bffMix64(h1 ^ 0x9e3779b97f4a7c15)
	for i := uint64(0); i < bf.k; i++ {
		pos := (h1 + i*h2) % bf.num
		if (bf.bits[pos>>6] & (uint64(1) << (pos & 63))) == 0 {
			return false
		}
	}
	return true
}

func BenchmarkBinaryFuse1M(b *testing.B) {
	const N = 1_000_000
	keys := make([]uint64, N)
	for i := range keys {
		keys[i] = uint64(i)*0x9e3779b97f4a7c15 ^ 0x517cc1b727220a95
	}
	const Q = 4096
	probesMiss := make([]uint64, Q)
	probesHit := make([]uint64, Q)
	for i := 0; i < Q; i++ {
		probesMiss[i] = 0xdeadbeef00000000 + uint64(i)*0x2545f4914f6cdd1d
		probesHit[i] = keys[(i*241)%N]
	}

	bloom8 := buildBenchBloom(keys, 11.54, 8) // ~0.39% FPR matched to BinaryFuse8
	var sc BinaryFuseScratch
	var f8 BinaryFuse8
	if err := f8.BuildInto(keys, &sc); err != nil {
		b.Fatal(err)
	}
	var f16 BinaryFuse16
	if err := f16.BuildInto(keys, &sc); err != nil {
		b.Fatal(err)
	}

	// Measure empirical FPR on 1M unseen keys.
	const fprN = 1_000_000
	var fpBloom, fp8, fp16 int
	for i := 0; i < fprN; i++ {
		q := uint64(i)*0x2545f4914f6cdd1d + 0xabcdef1234567890
		if bloom8.contains(q) {
			fpBloom++
		}
		if f8.Contains(q) {
			fp8++
		}
		if f16.Contains(q) {
			fp16++
		}
	}
	b.Logf("N=1,000,000: Bloom(k=8) %.2f b/key FPR=%.4f%% | BFF8 %.2f b/key FPR=%.4f%% | BFF16 %.2f b/key FPR=%.5f%%",
		float64(len(bloom8.bits)*64)/N, float64(fpBloom)*100/fprN,
		f8.BitsPerKey(), float64(fp8)*100/fprN,
		f16.BitsPerKey(), float64(fp16)*100/fprN)

	b.Run("Build/bff8", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := f8.BuildInto(keys, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Contains_Miss/bloom_k8", func(b *testing.B) {
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if bloom8.contains(probesMiss[i&(Q-1)]) {
				sink++
			}
		}
		bffBenchSink = sink
	})
	b.Run("Contains_Miss/bff8", func(b *testing.B) {
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if f8.Contains(probesMiss[i&(Q-1)]) {
				sink++
			}
		}
		bffBenchSink = sink
	})
	b.Run("Contains_Miss/bff16", func(b *testing.B) {
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if f16.Contains(probesMiss[i&(Q-1)]) {
				sink++
			}
		}
		bffBenchSink = sink
	})
	b.Run("Contains_Hit/bloom_k8", func(b *testing.B) {
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if bloom8.contains(probesHit[i&(Q-1)]) {
				sink++
			}
		}
		bffBenchSink = sink
	})
	b.Run("Contains_Hit/bff8", func(b *testing.B) {
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if f8.Contains(probesHit[i&(Q-1)]) {
				sink++
			}
		}
		bffBenchSink = sink
	})
	b.Run("Contains_Hit/bff16", func(b *testing.B) {
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if f16.Contains(probesHit[i&(Q-1)]) {
				sink++
			}
		}
		bffBenchSink = sink
	})
}

var bffBenchSink int
