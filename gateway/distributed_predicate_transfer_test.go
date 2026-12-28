package gateway

import (
	"errors"
	"fmt"
	"testing"
)

func TestDistBloomRoundTripAndExactRecall(t *testing.T) {
	const (
		seed      = uint32(0x5eed1234)
		buildKeys = 1000
		probeKeys = 20_000
	)
	src := NewDistBloomFilter(buildKeys, seed)
	for i := 0; i < buildKeys; i++ {
		src.InsertInt64(int64(i * 17))
	}
	src.InsertBytes([]byte("colocated-key-alpha"))

	wire, err := src.EncodeInto(nil)
	if err != nil {
		t.Fatalf("EncodeInto: %v", err)
	}
	dst := NewDistBloomFilter(buildKeys, 0)
	if err := DecodeDistBloomInto(wire, dst); err != nil {
		t.Fatalf("DecodeDistBloomInto: %v", err)
	}
	if dst.Seed() != seed || dst.BlockCount() != src.BlockCount() || dst.KeyCount() != src.KeyCount() {
		t.Fatalf("metadata mismatch: src=(%d,%d,%d) dst=(%d,%d,%d)",
			seed, src.BlockCount(), src.KeyCount(),
			dst.Seed(), dst.BlockCount(), dst.KeyCount())
	}

	// Zero false negatives.
	for i := 0; i < buildKeys; i++ {
		if !dst.ProbeInt64(int64(i * 17)) {
			t.Fatalf("false negative on key %d", i*17)
		}
	}
	if !dst.ProbeBytes([]byte("colocated-key-alpha")) {
		t.Fatal("false negative on byte key")
	}

	// False positive rate check over disjoint keys.
	fp := 0
	for i := 0; i < probeKeys; i++ {
		k := int64(1_000_000 + i)
		if dst.ProbeInt64(k) {
			fp++
		}
	}
	fpr := float64(fp) / float64(probeKeys)
	if fpr > 0.02 {
		t.Fatalf("false positive rate too high: %.4f (%d/%d)", fpr, fp, probeKeys)
	}
	t.Logf("DBLM1 wire=%d B for %d keys, FPR=%.4f%% (%d/%d)", len(wire), buildKeys, fpr*100, fp, probeKeys)
}

func TestDistBloomCorruptionFailClosed(t *testing.T) {
	f := NewDistBloomFilter(256, 42)
	for i := range 64 {
		f.InsertInt64(int64(i))
	}
	wire, err := f.EncodeInto(nil)
	if err != nil {
		t.Fatal(err)
	}

	var out DistBloomFilter
	if err := DecodeDistBloomInto(wire[:5], &out); !errors.Is(err, ErrDistBloomTruncated) {
		t.Fatalf("truncated: got %v, want ErrDistBloomTruncated", err)
	}

	badMagic := append([]byte(nil), wire...)
	badMagic[0] ^= 0xff
	if err := DecodeDistBloomInto(badMagic, &out); !errors.Is(err, ErrDistBloomBadMagic) {
		t.Fatalf("bad magic: got %v, want ErrDistBloomBadMagic", err)
	}

	badVer := append([]byte(nil), wire...)
	badVer[5] = 99
	if err := DecodeDistBloomInto(badVer, &out); !errors.Is(err, ErrDistBloomBadVersion) {
		t.Fatalf("bad version: got %v, want ErrDistBloomBadVersion", err)
	}

	badLen := append([]byte(nil), wire[:len(wire)-1]...)
	if err := DecodeDistBloomInto(badLen, &out); !errors.Is(err, ErrDistBloomBadLength) {
		t.Fatalf("bad len: got %v, want ErrDistBloomBadLength", err)
	}

	// Single bit-flip in payload must trip CRC32C.
	bitFlip := append([]byte(nil), wire...)
	bitFlip[distBloomHeaderBytes+7] ^= 0x01
	if err := DecodeDistBloomInto(bitFlip, &out); !errors.Is(err, ErrDistBloomBadChecksum) {
		t.Fatalf("bit flip: got %v, want ErrDistBloomBadChecksum", err)
	}

	// Single bit-flip in header seed must trip CRC32C.
	hdrFlip := append([]byte(nil), wire...)
	hdrFlip[17] ^= 0x08
	if err := DecodeDistBloomInto(hdrFlip, &out); !errors.Is(err, ErrDistBloomBadChecksum) {
		t.Fatalf("header flip: got %v, want ErrDistBloomBadChecksum", err)
	}
}

func TestDistBloomEmptyFullAndMerge(t *testing.T) {
	empty := NewDistBloomFilter(64, 7)
	ew, err := empty.EncodeInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(ew) != distBloomHeaderBytes {
		t.Fatalf("empty wire=%d, want %d", len(ew), distBloomHeaderBytes)
	}
	var eDec DistBloomFilter
	if err := DecodeDistBloomInto(ew, &eDec); err != nil {
		t.Fatal(err)
	}
	if eDec.ProbeInt64(1) {
		t.Fatal("empty filter must reject all keys")
	}

	full := NewDistBloomFilter(64, 7)
	full.MarkFull()
	fw, err := full.EncodeInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(fw) != distBloomHeaderBytes {
		t.Fatalf("full wire=%d, want %d", len(fw), distBloomHeaderBytes)
	}
	var fDec DistBloomFilter
	if err := DecodeDistBloomInto(fw, &fDec); err != nil {
		t.Fatal(err)
	}
	if !fDec.ProbeInt64(999_999) {
		t.Fatal("full filter must admit all keys")
	}

	a := NewDistBloomFilter(256, 99)
	b := NewDistBloomFilter(256, 99)
	a.InsertInt64(11)
	b.InsertInt64(22)
	if err := a.MergeInto(b); err != nil {
		t.Fatal(err)
	}
	if !a.ProbeInt64(11) || !a.ProbeInt64(22) {
		t.Fatal("merged filter lost keys")
	}
	diffSeed := NewDistBloomFilter(256, 100)
	diffSeed.InsertInt64(33)
	if err := a.MergeInto(diffSeed); !errors.Is(err, ErrDistBloomMergeCompat) {
		t.Fatalf("incompatible merge: got %v, want ErrDistBloomMergeCompat", err)
	}
}

func TestDistBloomZeroAllocsWarm(t *testing.T) {
	const nKeys = 4096
	keys := make([]int64, nKeys)
	for i := range keys {
		keys[i] = int64(i * 3)
	}
	build := NewDistBloomFilter(512, 0xcafebabe)
	for i := range 512 {
		build.InsertInt64(int64(i * 30))
	}
	wireBuf := make([]byte, 0, build.WireSize())
	wire, err := build.EncodeInto(wireBuf)
	if err != nil {
		t.Fatal(err)
	}
	decoded := NewDistBloomFilter(512, 0)
	selDst := make([]uint32, nKeys)

	encAllocs := testing.AllocsPerRun(200, func() {
		var e error
		wire, e = build.EncodeInto(wire[:0])
		if e != nil {
			t.Fatal(e)
		}
	})
	if encAllocs != 0 {
		t.Fatalf("EncodeInto allocs/run=%v, want 0", encAllocs)
	}

	decAllocs := testing.AllocsPerRun(200, func() {
		if e := DecodeDistBloomInto(wire, decoded); e != nil {
			t.Fatal(e)
		}
	})
	if decAllocs != 0 {
		t.Fatalf("DecodeDistBloomInto allocs/run=%v, want 0", decAllocs)
	}

	probeAllocs := testing.AllocsPerRun(200, func() {
		selDst = decoded.SelectAdmittedInt64(keys, selDst[:0])
	})
	if probeAllocs != 0 {
		t.Fatalf("SelectAdmittedInt64 allocs/run=%v, want 0", probeAllocs)
	}
}

func TestDistBloom16ShardWireSavings(t *testing.T) {
	const (
		shards       = 16
		rowsPerShard = 16_384
		rowBytes     = 128
		buildCount   = 1_000
		seed         = uint32(0x1337beef)
	)
	bf := NewDistBloomFilter(buildCount, seed)
	for i := 0; i < buildCount; i++ {
		bf.InsertInt64(int64(i * 257))
	}
	wire, err := bf.EncodeInto(nil)
	if err != nil {
		t.Fatal(err)
	}

	var decoded DistBloomFilter
	if err := DecodeDistBloomInto(wire, &decoded); err != nil {
		t.Fatal(err)
	}
	keys := make([]int64, rowsPerShard)
	sel := make([]uint32, rowsPerShard)
	totalAdmitted := 0
	for s := range shards {
		base := int64(s * rowsPerShard)
		for i := range rowsPerShard {
			keys[i] = base + int64(i)
		}
		hits := decoded.SelectAdmittedInt64(keys, sel[:0])
		totalAdmitted += len(hits)
	}
	fullGatherBytes := int64(shards * rowsPerShard * rowBytes)
	ptBytes := int64(shards*len(wire)) + int64(totalAdmitted*rowBytes)
	reduction := float64(fullGatherBytes) / float64(ptBytes)
	if reduction < 20.0 {
		t.Fatalf("expected >=20x wire reduction, got %.2fx (full=%d pt=%d admitted=%d)",
			reduction, fullGatherBytes, ptBytes, totalAdmitted)
	}
	t.Logf("16-shard Predicate Transfer: full=%d B, DBLM1=%d B (filter=%d B/shard, admitted=%d/%d), reduction=%.2fx",
		fullGatherBytes, ptBytes, len(wire), totalAdmitted, shards*rowsPerShard, reduction)
}

func BenchmarkDistBloomEncodeDecodeAndProbe16Shard(b *testing.B) {
	const (
		shards       = 16
		rowsPerShard = 16_384
		rowBytes     = 128
		buildCount   = 1_000
		seed         = uint32(0x1337beef)
	)
	bf := NewDistBloomFilter(buildCount, seed)
	for i := 0; i < buildCount; i++ {
		bf.InsertInt64(int64(i * 257))
	}
	wireBuf := make([]byte, 0, bf.WireSize())
	wire, err := bf.EncodeInto(wireBuf)
	if err != nil {
		b.Fatal(err)
	}
	decoded := NewDistBloomFilter(buildCount, 0)
	keys := make([]int64, rowsPerShard)
	for i := range rowsPerShard {
		keys[i] = int64(i)
	}
	sel := make([]uint32, rowsPerShard)

	b.Run("EncodeInto", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var e error
			wire, e = bf.EncodeInto(wire[:0])
			if e != nil {
				b.Fatal(e)
			}
		}
	})

	b.Run("DecodeInto", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if e := DecodeDistBloomInto(wire, decoded); e != nil {
				b.Fatal(e)
			}
		}
	})

	b.Run(fmt.Sprintf("ProbeShard_%drows", rowsPerShard), func(b *testing.B) {
		_ = DecodeDistBloomInto(wire, decoded)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sel = decoded.SelectAdmittedInt64(keys, sel[:0])
		}
		b.ReportMetric(float64(len(sel)), "admitted/op")
		b.ReportMetric(float64(len(wire)), "filter_B")
		b.ReportMetric(float64(shards*rowsPerShard*rowBytes)/float64(shards*len(wire)+shards*len(sel)*rowBytes), "est_x_wire")
	})

	b.Run("FullGatherMaterializeBaseline_16shards", func(b *testing.B) {
		payload := make([]byte, rowsPerShard*rowBytes)
		dst := make([]byte, 0, rowsPerShard*rowBytes)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for range shards {
				dst = append(dst[:0], payload...)
			}
		}
		b.ReportMetric(float64(shards*len(payload)), "wire_B")
	})
}

func TestDistBloomEncodeRejectsUninitializedFilter(t *testing.T) {
	var f DistBloomFilter
	if _, err := f.EncodeInto(nil); err != ErrDistBloomBadBlocks {
		t.Fatalf("uninitialized filter: %v", err)
	}
}
