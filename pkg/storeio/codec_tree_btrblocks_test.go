package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

func TestBtrAlign64Helpers(t *testing.T) {
	cases := [][2]int{
		{-5, 0}, {0, 0}, {1, 64}, {63, 64}, {64, 64}, {65, 128}, {127, 128}, {128, 128},
	}
	for _, tc := range cases {
		if got := Align64(tc[0]); got != tc[1] {
			t.Fatalf("Align64(%d) = %d, want %d", tc[0], got, tc[1])
		}
	}
	buf := AppendAligned64([]byte{1, 2, 3})
	if len(buf) != 64 || buf[0] != 1 || buf[2] != 3 {
		t.Fatalf("AppendAligned64 len=%d", len(buf))
	}
	for i := 3; i < 64; i++ {
		if buf[i] != 0 {
			t.Fatalf("pad byte %d = %d, want 0", i, buf[i])
		}
	}
	if same := AppendAligned64(buf); len(same) != 64 {
		t.Fatalf("already-aligned grew to %d", len(same))
	}
}

func assertBtrAligned(t *testing.T, raw []byte) {
	t.Helper()
	if len(raw) < btrHeaderLen || len(raw)%BtrAlign != 0 {
		t.Fatalf("container len %d not 64B-aligned", len(raw))
	}
	h, err := parseBtrHeader(raw)
	if err != nil {
		t.Fatalf("parseBtrHeader: %v", err)
	}
	if h.child0Off%BtrAlign != 0 || h.child1Off%BtrAlign != 0 {
		t.Fatalf("child offsets not 64B-aligned: c0=%d c1=%d", h.child0Off, h.child1Off)
	}
}

func assertBtrInt64RoundTrip(t *testing.T, name string, vals []int64, wantCodec BtrCodec) []byte {
	t.Helper()
	enc := EncodeBtrInt64Auto(nil, vals)
	assertBtrAligned(t, enc)
	gotCodec, err := PeekBtrCodec(enc)
	if err != nil {
		t.Fatalf("%s PeekBtrCodec: %v", name, err)
	}
	if gotCodec != wantCodec {
		t.Fatalf("%s codec = %d, want %d (len=%d)", name, gotCodec, wantCodec, len(enc))
	}
	dec, err := DecodeBtrInt64Into(enc, nil)
	if err != nil {
		t.Fatalf("%s DecodeBtrInt64Into: %v", name, err)
	}
	if !slices.Equal(dec, vals) {
		t.Fatalf("%s round-trip mismatch (got %d vals, want %d)", name, len(dec), len(vals))
	}
	if len(vals) > 0 {
		rawBytes := float64(len(vals) * 8)
		t.Logf("%s: codec=%d rows=%d raw=%.0fB enc=%dB ratio=%.2fx", name, gotCodec, len(vals), rawBytes, len(enc), rawBytes/float64(len(enc)))
	}
	return enc
}

func TestBtrInt64AutoRoundTripAndRatios(t *testing.T) {
	// Empty
	assertBtrInt64RoundTrip(t, "empty", nil, BtrCodecFORBitPack)

	// Constant (0 payload bytes)
	consts := make([]int64, 4096)
	for i := range consts {
		consts[i] = -9876543210123
	}
	cEnc := assertBtrInt64RoundTrip(t, "constant", consts, BtrCodecFORBitPack)
	ch, err := parseBtrHeader(cEnc)
	if err != nil || ch.width != 0 || ch.child0Off != 0 || ch.child0Len != 0 || len(cEnc) != 64 {
		t.Fatalf("constant encoding not 0-payload: h=%+v len=%d err=%v", ch, len(cEnc), err)
	}

	// FORBitPack across all widths {2, 4, 8, 16, 32} + odd lengths + negative/MinInt64 base
	spans := []struct {
		name string
		base int64
		span int64
		w    uint8
	}{
		{"for2", math.MinInt64, 3, 2},
		{"for4", -1000, 15, 4},
		{"for8", 1_000_000, 255, 8},
		{"for16", -50_000, 65535, 16},
		{"for32", 1 << 40, math.MaxUint32, 32},
	}
	rng := rand.New(rand.NewSource(42))
	for _, tc := range spans {
		for _, n := range []int{1, 3, 5, 7, 15, 17, 1023, 4096} {
			vals := make([]int64, n)
			vals[0] = tc.base
			if n > 1 {
				vals[n-1] = tc.base + tc.span
			}
			for i := 1; i < n-1; i++ {
				vals[i] = tc.base + rng.Int63n(tc.span+1)
			}
			if n == 4096 {
				assertBtrInt64RoundTrip(t, tc.name, vals, BtrCodecFORBitPack)
			} else {
				enc := EncodeBtrInt64Auto(nil, vals)
				assertBtrAligned(t, enc)
				dec, err := DecodeBtrInt64Into(enc, nil)
				if err != nil || !slices.Equal(dec, vals) {
					t.Fatalf("%s n=%d round-trip failed: err=%v", tc.name, n, err)
				}
			}
		}
	}

	// RLE -> FOR+BitPack (variable run lengths)
	rle := make([]int64, 0, 4096)
	for i := 0; i < 64; i++ {
		runLen := 40 + (i%7)*10
		for j := 0; j < runLen && len(rle) < 4096; j++ {
			rle = append(rle, int64(1000+i))
		}
	}
	assertBtrInt64RoundTrip(t, "rle", rle, BtrCodecRLE)

	// RLE with constant run lengths (child1 width == 0)
	rleConst := make([]int64, 4096)
	for i := range rleConst {
		rleConst[i] = int64(500 + i/128)
	}
	assertBtrInt64RoundTrip(t, "rle_const_len", rleConst, BtrCodecRLE)

	// Dict -> FOR+BitPack (wide-range low-cardinality)
	dictPalette := []int64{math.MinInt64, -1 << 50, -7, 0, 42, 1 << 48, math.MaxInt64 - 1, math.MaxInt64}
	dictVals := make([]int64, 4096)
	for i := range dictVals {
		dictVals[i] = dictPalette[rng.Intn(len(dictPalette))]
	}
	assertBtrInt64RoundTrip(t, "dict", dictVals, BtrCodecDict)

	// Dict beating FOR4 (2 wide-ish distinct values)
	twoVals := make([]int64, 1024)
	for i := range twoVals {
		if rng.Intn(2) == 0 {
			twoVals[i] = 10
		} else {
			twoVals[i] = 20
		}
	}
	assertBtrInt64RoundTrip(t, "dict_beats_for4", twoVals, BtrCodecDict)

	// RawI64 (full-range random)
	raw := make([]int64, 4096)
	for i := range raw {
		raw[i] = int64(rng.Uint64())
	}
	assertBtrInt64RoundTrip(t, "raw_i64", raw, BtrCodecRawI64)
}

func TestBtrAppendNonEmptyDstAndZeroAllocDecode(t *testing.T) {
	prefix := bytes.Repeat([]byte{0xAB}, 19)
	vals := make([]int64, 512)
	for i := range vals {
		vals[i] = int64(i % 16)
	}
	joined := EncodeBtrInt64Auto(slices.Clone(prefix), vals)
	if !bytes.Equal(joined[:len(prefix)], prefix) {
		t.Fatal("prefix clobbered")
	}
	enc := joined[len(prefix):]
	assertBtrAligned(t, enc)
	dec, err := DecodeBtrInt64Into(enc, nil)
	if err != nil || !slices.Equal(dec, vals) {
		t.Fatalf("non-empty dst decode failed: err=%v", err)
	}

	// Zero-alloc DecodeBtrInt64Into across all 4 int64 codecs.
	rng := rand.New(rand.NewSource(7))
	dictPalette := []int64{math.MinInt64, -99, 1 << 50, math.MaxInt64}
	dictVals := make([]int64, 512)
	rleVals := make([]int64, 512)
	rawVals := make([]int64, 512)
	for i := range dictVals {
		dictVals[i] = dictPalette[i&3]
		rleVals[i] = int64(i / 64)
		rawVals[i] = int64(rng.Uint64())
	}
	datasets := []struct {
		name string
		vals []int64
	}{
		{"for", vals}, {"rle", rleVals}, {"dict", dictVals}, {"raw", rawVals},
	}
	dst := make([]int64, 0, 512)
	for _, ds := range datasets {
		buf := EncodeBtrInt64Auto(nil, ds.vals)
		allocs := testing.AllocsPerRun(100, func() {
			var err error
			dst, err = DecodeBtrInt64Into(buf, dst)
			if err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s DecodeBtrInt64Into allocs = %.2f, want 0", ds.name, allocs)
		}
	}
}

func TestBtrStrView16RoundTrip(t *testing.T) {
	// Empty
	emptyEnc, err := EncodeBtrStrView16(nil, nil)
	if err != nil {
		t.Fatalf("empty encode: %v", err)
	}
	assertBtrAligned(t, emptyEnc)
	if v, a, err := DecodeBtrStrView16(emptyEnc); err != nil || len(v) != 0 || len(a) != 0 {
		t.Fatalf("empty decode: v=%d a=%d err=%v", len(v), len(a), err)
	}

	inputs := []string{
		"", "a", "ab", "abc", "abcd", "abcde", "123456789012",
		"1234567890123",
		"prefix_shared_long_string_alpha",
		"prefix_shared_long_string_beta_0123456789",
		"café_utf8_long_string_value",
		strings.Repeat("z", 1000),
	}
	enc, err := EncodeBtrStrView16(nil, inputs)
	if err != nil {
		t.Fatalf("EncodeBtrStrView16: %v", err)
	}
	assertBtrAligned(t, enc)
	views, arena, err := DecodeBtrStrView16(enc)
	if err != nil {
		t.Fatalf("DecodeBtrStrView16: %v", err)
	}
	if len(views) != len(inputs) {
		t.Fatalf("views=%d want=%d", len(views), len(inputs))
	}
	var wantOff uint64
	for i, want := range inputs {
		if got := views[i].String(arena); got != want {
			t.Fatalf("row %d: got %q, want %q", i, got, want)
		}
		if len(want) > btrStrInlineMax {
			if views[i].ArenaOffset() != wantOff {
				t.Fatalf("row %d: arenaOff=%d want=%d", i, views[i].ArenaOffset(), wantOff)
			}
			wantOff += uint64(len(want))
		}
	}

	// Inline-only (no arena)
	inlines := []string{"", "go", "vibedb", "twelve_bytes"}
	iEnc, err := EncodeBtrStrView16(nil, inlines)
	if err != nil {
		t.Fatal(err)
	}
	assertBtrAligned(t, iEnc)
	iv, ia, err := DecodeBtrStrView16(iEnc)
	if err != nil || ia != nil {
		t.Fatalf("inline-only decode: arena=%v err=%v", ia, err)
	}
	for i, want := range inlines {
		if iv[i].String(ia) != want {
			t.Fatalf("inline %d mismatch", i)
		}
	}
}

func TestBtrFailClosedCorruption(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	forVals := make([]int64, 9) // odd length for width 2 tail-bit check; FOR2 (128B) < Raw (192B)
	for i := range forVals {
		forVals[i] = int64(i % 4)
	}
	rleVals := make([]int64, 1024)
	for i := range rleVals {
		rleVals[i] = int64(100 + i/128)
	}
	dictVals := make([]int64, 256)
	palette := []int64{math.MinInt64, -1, math.MaxInt64} // 3 entries => code 3 is OOB
	for i := range dictVals {
		dictVals[i] = palette[rng.Intn(len(palette))]
	}
	rawVals := []int64{math.MinInt64, 0, math.MaxInt64}

	containers := []struct {
		name  string
		codec BtrCodec
		data  []byte
	}{
		{"for2", BtrCodecFORBitPack, EncodeBtrInt64Auto(nil, forVals)},
		{"rle", BtrCodecRLE, EncodeBtrInt64Auto(nil, rleVals)},
		{"dict", BtrCodecDict, EncodeBtrInt64Auto(nil, dictVals)},
		{"raw", BtrCodecRawI64, EncodeBtrInt64Auto(nil, rawVals)},
	}

	for _, c := range containers {
		if got, err := PeekBtrCodec(c.data); err != nil || got != c.codec {
			t.Fatalf("%s codec = %d err=%v, want %d", c.name, got, err, c.codec)
		}
		// Every truncation prefix must fail cleanly.
		for n := 0; n < len(c.data); n++ {
			if _, err := DecodeBtrInt64Into(c.data[:n], nil); err == nil {
				t.Fatalf("%s truncated to %d succeeded", c.name, n)
			}
		}
		// Trailing garbage (unaligned and 64B-aligned).
		for _, pad := range []int{1, 7, 64} {
			bad := append(slices.Clone(c.data), make([]byte, pad)...)
			if _, err := DecodeBtrInt64Into(bad, nil); err == nil {
				t.Fatalf("%s trailing %dB succeeded", c.name, pad)
			}
		}
		// Flip every header byte (except base bytes 16..23 on FORBitPack, which are data).
		for i := 0; i < btrHeaderLen; i++ {
			if c.codec == BtrCodecFORBitPack && i >= 16 && i < 24 {
				continue
			}
			bad := slices.Clone(c.data)
			bad[i] ^= 0xFF
			if _, err := DecodeBtrInt64Into(bad, nil); err == nil {
				t.Fatalf("%s header flip at %d succeeded", c.name, i)
			}
		}
	}

	// Specific structural checks:
	// 1. FOR width=2 non-zero high bits in final byte.
	forBad := slices.Clone(containers[0].data)
	forBad[btrHeaderLen+2] |= 0x04 // 9 values => byte 2 only uses bits [1:0]
	if _, err := DecodeBtrInt64Into(forBad, nil); err == nil {
		t.Fatal("FOR width=2 dirty tail bits accepted")
	}
	// 1b. Flipping FORBitPack base changes decoded values without corrupting framing.
	baseFlipped := slices.Clone(containers[0].data)
	baseFlipped[16] ^= 0x01
	if dec, err := DecodeBtrInt64Into(baseFlipped, nil); err != nil || dec[0] == forVals[0] {
		t.Fatalf("FOR base flip unexpected: err=%v dec[0]=%v", err, dec)
	}
	// 2. FOR non-zero alignment pad byte.
	forPadBad := slices.Clone(containers[0].data)
	forPadBad[len(forPadBad)-1] = 1
	if _, err := DecodeBtrInt64Into(forPadBad, nil); err == nil {
		t.Fatal("non-zero tail padding accepted")
	}
	// 3. Invalid FOR width=3.
	wBad := slices.Clone(containers[0].data)
	wBad[6] = 3
	if _, err := DecodeBtrInt64Into(wBad, nil); err == nil {
		t.Fatal("invalid FOR width=3 accepted")
	}
	// 4. Forged huge RLE rowCount (OOM guard).
	rleBad := slices.Clone(containers[1].data)
	binary.LittleEndian.PutUint64(rleBad[8:16], math.MaxUint64/2)
	if _, err := DecodeBtrInt64Into(rleBad, nil); err == nil {
		t.Fatal("forged huge RLE rowCount accepted")
	}
	// 5. Out-of-range Dict code.
	dictBad := slices.Clone(containers[2].data)
	dh, _ := parseBtrHeader(dictBad)
	dictBad[dh.child1Off+btrHeaderLen] = 0xFF
	if _, err := DecodeBtrInt64Into(dictBad, nil); err == nil {
		t.Fatal("out-of-range dict code accepted")
	}
	// 6. StrView16 corruption: truncation, inline padding, arena OOB, prefix mismatch.
	strEnc, err := EncodeBtrStrView16(nil, []string{"short", "long_string_stored_in_arena"})
	if err != nil {
		t.Fatal(err)
	}
	for n := 0; n < len(strEnc); n++ {
		if _, _, err := DecodeBtrStrView16(strEnc[:n]); err == nil {
			t.Fatalf("strview truncated to %d succeeded", n)
		}
	}
	sPad := slices.Clone(strEnc)
	sPad[btrHeaderLen+15] = 0x01 // non-zero trailing byte of inline "short"
	if _, _, err := DecodeBtrStrView16(sPad); err == nil {
		t.Fatal("strview dirty inline padding accepted")
	}
	sOOB := slices.Clone(strEnc)
	binary.LittleEndian.PutUint64(sOOB[btrHeaderLen+btrStrViewSize+8:btrHeaderLen+btrStrViewSize+16], math.MaxUint64-4)
	if _, _, err := DecodeBtrStrView16(sOOB); err == nil {
		t.Fatal("strview overflowing arenaOff accepted")
	}
	sPrefix := slices.Clone(strEnc)
	sPrefix[btrHeaderLen+btrStrViewSize+4] ^= 0x01
	if _, _, err := DecodeBtrStrView16(sPrefix); err == nil {
		t.Fatal("strview prefix mismatch accepted")
	}
	// 7. Wrong codec passed to DecodeBtrInt64Into.
	if _, err := DecodeBtrInt64Into(strEnc, nil); err == nil {
		t.Fatal("StrView16 decoded as int64 succeeded")
	}
}

func makeBenchData(n int) (consts, for8, rle, dict, raw []int64, strs []string) {
	rng := rand.New(rand.NewSource(123))
	consts = make([]int64, n)
	for8 = make([]int64, n)
	rle = make([]int64, n)
	dict = make([]int64, n)
	raw = make([]int64, n)
	strs = make([]string, n)
	palette := []int64{math.MinInt64, -1 << 50, -17, 0, 19, 1 << 40, 1 << 55, math.MaxInt64}
	for i := 0; i < n; i++ {
		consts[i] = 42
		for8[i] = 1_000_000 + int64(i&0xFF)
		rle[i] = int64(100 + i/128)
		dict[i] = palette[i&7]
		raw[i] = int64(rng.Uint64())
		if i&1 == 0 {
			strs[i] = "inline_str"
		} else {
			strs[i] = "longer_arena_backed_string_payload"
		}
	}
	return
}

func BenchmarkBtrEncodeAuto_Const(b *testing.B) {
	consts, _, _, _, _, _ := makeBenchData(65536)
	dst := make([]byte, 0, 128)
	b.SetBytes(int64(len(consts) * 8))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		dst = EncodeBtrInt64Auto(dst[:0], consts)
	}
}

func BenchmarkBtrEncodeAuto_FOR8(b *testing.B) {
	_, for8, _, _, _, _ := makeBenchData(65536)
	dst := make([]byte, 0, len(for8)*2)
	b.SetBytes(int64(len(for8) * 8))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		dst = EncodeBtrInt64Auto(dst[:0], for8)
	}
}

func BenchmarkBtrEncodeAuto_RLE(b *testing.B) {
	_, _, rle, _, _, _ := makeBenchData(65536)
	dst := make([]byte, 0, len(rle))
	b.SetBytes(int64(len(rle) * 8))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		dst = EncodeBtrInt64Auto(dst[:0], rle)
	}
}

func BenchmarkBtrEncodeAuto_Dict(b *testing.B) {
	_, _, _, dict, _, _ := makeBenchData(65536)
	dst := make([]byte, 0, len(dict))
	b.SetBytes(int64(len(dict) * 8))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		dst = EncodeBtrInt64Auto(dst[:0], dict)
	}
}

func BenchmarkBtrDecode_FOR8(b *testing.B) {
	_, for8, _, _, _, _ := makeBenchData(65536)
	enc := EncodeBtrInt64Auto(nil, for8)
	dst := make([]int64, len(for8))
	b.SetBytes(int64(len(for8) * 8))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var err error
		if dst, err = DecodeBtrInt64Into(enc, dst); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBtrDecode_RLE(b *testing.B) {
	_, _, rle, _, _, _ := makeBenchData(65536)
	enc := EncodeBtrInt64Auto(nil, rle)
	dst := make([]int64, len(rle))
	b.SetBytes(int64(len(rle) * 8))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var err error
		if dst, err = DecodeBtrInt64Into(enc, dst); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBtrDecode_Dict(b *testing.B) {
	_, _, _, dict, _, _ := makeBenchData(65536)
	enc := EncodeBtrInt64Auto(nil, dict)
	dst := make([]int64, len(dict))
	b.SetBytes(int64(len(dict) * 8))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var err error
		if dst, err = DecodeBtrInt64Into(enc, dst); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBtrDecode_RawI64(b *testing.B) {
	_, _, _, _, raw, _ := makeBenchData(65536)
	enc := EncodeBtrInt64Auto(nil, raw)
	dst := make([]int64, len(raw))
	b.SetBytes(int64(len(raw) * 8))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var err error
		if dst, err = DecodeBtrInt64Into(enc, dst); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBtrStrView16_Encode(b *testing.B) {
	_, _, _, _, _, strs := makeBenchData(16384)
	dst := make([]byte, 0, len(strs)*64)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var err error
		if dst, err = EncodeBtrStrView16(dst[:0], strs); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBtrStrView16_Decode(b *testing.B) {
	_, _, _, _, _, strs := makeBenchData(16384)
	enc, err := EncodeBtrStrView16(nil, strs)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, _, err := DecodeBtrStrView16(enc); err != nil {
			b.Fatal(err)
		}
	}
}
