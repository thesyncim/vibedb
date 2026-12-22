package colwire

import (
	"bytes"
	"hash/crc32"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

func TestSIMDCodecBitpackAndFORDelta(t *testing.T) {
	rng := rand.New(rand.NewSource(17))
	var enc []byte
	var dec []uint64
	var dec32 []uint32
	var scratch []uint64

	for _, bw := range []uint8{0, 1, 2, 3, 5, 7, 8, 9, 10, 13, 16, 17, 24, 31, 32, 33, 48, 57, 63, 64} {
		for _, n := range []int{0, 1, 2, 7, 16, 63, 64, 65, 130} {
			vals := make([]uint64, n)
			if bw > 0 {
				var mask uint64 = math.MaxUint64
				if bw < 64 {
					mask = (uint64(1) << bw) - 1
				}
				for i := range vals {
					vals[i] = rng.Uint64() & mask
				}
			}
			var ok bool
			enc, ok = BitpackEncodeU64Into(enc[:0], vals, bw)
			if !ok {
				t.Fatalf("encode u64 failed bw=%d n=%d", bw, n)
			}
			dec, ok = BitpackDecodeU64Into(dec[:0], enc, n, bw)
			if !ok || !slices.Equal(dec, vals) {
				t.Fatalf("u64 round-trip mismatch bw=%d n=%d ok=%v", bw, n, ok)
			}
			// Truncated src must fail closed.
			if len(enc) > 0 {
				if _, ok := BitpackDecodeU64Into(dec[:0], enc[:len(enc)-1], n, bw); ok {
					t.Fatalf("truncated u64 decode succeeded bw=%d n=%d", bw, n)
				}
			}
			if bw <= 32 {
				v32 := make([]uint32, n)
				for i := range vals {
					v32[i] = uint32(vals[i])
				}
				enc, ok = BitpackEncodeU32Into(enc[:0], v32, bw)
				if !ok {
					t.Fatalf("encode u32 failed bw=%d n=%d", bw, n)
				}
				dec32, ok = BitpackDecodeU32Into(dec32[:0], enc, n, bw)
				if !ok || !slices.Equal(dec32, v32) {
					t.Fatalf("u32 round-trip mismatch bw=%d n=%d ok=%v", bw, n, ok)
				}
			}
		}
	}

	// Invalid bitwidths fail closed.
	if _, ok := BitpackEncodeU64Into(nil, []uint64{1}, 65); ok {
		t.Fatal("bw=65 encode must fail")
	}
	if _, ok := BitpackDecodeU64Into(nil, make([]byte, 16), 1, 65); ok {
		t.Fatal("bw=65 decode must fail")
	}
	if _, ok := BitpackEncodeU32Into(nil, []uint32{1}, 33); ok {
		t.Fatal("u32 bw=33 encode must fail")
	}
	// Overflow value fails closed.
	if _, ok := BitpackEncodeU64Into(nil, []uint64{256}, 8); ok {
		t.Fatal("value=256 bw=8 encode must fail")
	}

	// FORDelta round-trip including signed zigzag steps and constant run.
	for _, vals := range [][]uint64{
		{},
		{42},
		{100, 100, 100, 100},
		{1000, 1005, 998, 1020, 999, 0, math.MaxUint64, math.MaxUint64 - 5},
	} {
		var ok bool
		enc, scratch, _, ok = FORDeltaEncodeU64Into(enc[:0], vals, scratch)
		if !ok {
			t.Fatalf("FORDelta encode failed for %v", vals)
		}
		dec, ok = FORDeltaDecodeU64Into(dec[:0], enc, len(vals))
		if !ok || !slices.Equal(dec, vals) {
			t.Fatalf("FORDelta mismatch got=%v want=%v ok=%v", dec, vals, ok)
		}
	}
}

func TestSIMDCodecEscapeAndBitmap(t *testing.T) {
	// Test arbitrary tails, UTF-8 multi-byte bytes (>= 0x80), quotes, backslashes, ctrl bytes.
	utf8Clean := "héllo-wörld-日本語-🚀-plain-ascii-0123456789"
	for l := 0; l <= len(utf8Clean); l++ {
		s := []byte(utf8Clean[:l])
		if got := FindJSONEscape(s); got != findJSONEscapeScalar(s) {
			t.Fatalf("len=%d got=%d want=%d", l, got, findJSONEscapeScalar(s))
		}
	}
	for _, esc := range []byte{0x00, 0x09, 0x0a, 0x1f, '"', '\\'} {
		for _, n := range []int{1, 15, 16, 17, 31, 32, 33, 64, 127} {
			for _, pos := range []int{0, n / 2, n - 1} {
				buf := bytes.Repeat([]byte("a"), n)
				buf[pos] = esc
				got := FindJSONEscape(buf)
				if got != pos {
					t.Fatalf("esc=0x%02x n=%d pos=%d got=%d", esc, n, pos, got)
				}
			}
		}
	}

	// Bitmap ops across sparse, dense, all-zero, partial last word.
	a := []uint64{0, 0x0001_0000_0000_0001, ^uint64(0), 0, 0, 0x8000_0000_0000_000f}
	b := []uint64{0, 0x0000_0000_0000_0001, 0x0f0f_0f0f_0f0f_0f0f, 0, 1, 0x0000_0000_0000_0003}
	gotAnd := BitmapAndNotInto(nil, a, b)
	wantAnd := make([]uint64, len(a))
	bitmapAndNotScalar(wantAnd, a, b)
	if !slices.Equal(gotAnd, wantAnd) {
		t.Fatalf("AndNot mismatch got=%v want=%v", gotAnd, wantAnd)
	}
	n := len(a)*64 - 5 // test partial tail clipping
	gotIdx := BitmapFilterIndicesInto(nil, gotAnd, n)
	wantIdx := bitmapFilterIndicesScalar(nil, gotAnd, n)
	if !slices.Equal(gotIdx, wantIdx) {
		t.Fatalf("FilterIndices mismatch got=%v want=%v", gotIdx, wantIdx)
	}
	if PopCountBits(gotAnd) != len(wantIdx)+1 { // bit len*64-1 clipped above
		t.Fatalf("PopCount=%d want=%d", PopCountBits(gotAnd), len(wantIdx)+1)
	}
}

func TestSIMDCodecZeroAllocs(t *testing.T) {
	const n = 256
	vals := make([]uint64, n)
	for i := range vals {
		vals[i] = uint64(i * 3)
	}
	enc := make([]byte, 0, n*9)
	dec := make([]uint64, 0, n)
	scratch := make([]uint64, 0, n)
	text := bytes.Repeat([]byte("abcdefgh"), 32)
	bmA := make([]uint64, 16)
	bmB := make([]uint64, 16)
	bmOut := make([]uint64, 16)
	for i := range bmA {
		if i%3 == 0 {
			bmA[i] = 0x1010101010101010
		}
		bmB[i] = 0x0010001000100010
	}
	idxOut := make([]uint32, 0, 1024)

	if a := testing.AllocsPerRun(200, func() {
		enc, scratch, _, _ = FORDeltaEncodeU64Into(enc[:0], vals, scratch)
	}); a != 0 {
		t.Fatalf("FORDeltaEncode allocated %.2f", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		dec, _ = FORDeltaDecodeU64Into(dec[:0], enc, n)
	}); a != 0 {
		t.Fatalf("FORDeltaDecode allocated %.2f", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		if FindJSONEscape(text) != -1 {
			t.Fatal("unexpected escape")
		}
	}); a != 0 {
		t.Fatalf("FindJSONEscape allocated %.2f", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		bmOut = BitmapAndNotInto(bmOut, bmA, bmB)
		idxOut = BitmapFilterIndicesInto(idxOut, bmOut, len(bmOut)*64)
		_ = PopCountBits(bmOut)
	}); a != 0 {
		t.Fatalf("Bitmap ops allocated %.2f", a)
	}
}

func FuzzSIMDCodec(f *testing.F) {
	f.Add([]byte("plain ascii string"), uint8(8))
	f.Add([]byte("quoted\"string\\here\n"), uint8(13))
	f.Add([]byte{0x01, 0x80, 0xc3, 0xa9, 0xff}, uint8(64))
	f.Fuzz(func(t *testing.T, data []byte, bw uint8) {
		if got, want := FindJSONEscape(data), findJSONEscapeScalar(data); got != want {
			t.Fatalf("escape mismatch got=%d want=%d", got, want)
		}
		if bw > 64 {
			if _, ok := BitpackDecodeU64Into(nil, data, 1, bw); ok {
				t.Fatalf("invalid bw=%d decoded", bw)
			}
			return
		}
		count := len(data) / 8
		if count > 64 {
			count = 64
		}
		vals := make([]uint64, count)
		var mask uint64 = math.MaxUint64
		if bw < 64 {
			mask = (uint64(1) << bw) - 1
		}
		for i := range count {
			vals[i] = uint64(data[i*8]) & mask
		}
		enc, ok := BitpackEncodeU64Into(nil, vals, bw)
		if !ok {
			t.Fatalf("encode failed bw=%d count=%d", bw, count)
		}
		dec, ok := BitpackDecodeU64Into(nil, enc, count, bw)
		if !ok || !slices.Equal(dec, vals) {
			t.Fatalf("round-trip mismatch bw=%d count=%d", bw, count)
		}
		var decS []uint64
		if bw > 0 && count > 0 {
			decS = make([]uint64, count)
			bitpackDecodeU64Scalar(decS, enc, bw)
			if !slices.Equal(dec, decS) {
				t.Fatalf("simd!=scalar bw=%d count=%d", bw, count)
			}
		}
	})
}

func BenchmarkSIMDCodec(b *testing.B) {
	const n = 4096
	vals := make([]uint64, n)
	i64 := make([]int64, n)
	for i := range n {
		vals[i] = uint64(100000 + i*7)
		i64[i] = int64(vals[i])
	}
	enc := make([]byte, 0, n*9)
	dec := make([]uint64, 0, n)
	scratch := make([]uint64, 0, n)
	enc, scratch, _, _ = FORDeltaEncodeU64Into(enc[:0], vals, scratch)

	b.Run("fordelta_encode_4096", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			enc, scratch, _, _ = FORDeltaEncodeU64Into(enc[:0], vals, scratch)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		b.ReportMetric(float64(len(enc))/float64(n), "B/row")
	})
	b.Run("fordelta_decode_4096", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dec, _ = FORDeltaDecodeU64Into(dec[:0], enc, n)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	cbPacked := columnbatch.PackFORInt64(nil, i64, 100000, 15)
	cbOut := make([]int64, n)
	b.Run("columnbatch_unpack_for15_4096", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			columnbatch.UnpackFORInt64(cbOut, cbPacked, 100000, 15)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		b.ReportMetric(float64(len(cbPacked))/float64(n), "B/row")
	})

	text := bytes.Repeat([]byte("https://example.com/api/v1/items/123456?a=b&c=d;"), 85) // ~4 KiB
	b.Run("escape_scan_4KiB", func(b *testing.B) {
		b.SetBytes(int64(len(text)))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			_ = FindJSONEscape(text)
		}
	})

	bmA := make([]uint64, 64) // 4,096 rows
	bmB := make([]uint64, 64)
	bmOut := make([]uint64, 64)
	for i := range bmA {
		if i%8 == 0 {
			bmA[i] = 0x0101010101010101
		}
		bmB[i] = 0x0001000100010001
	}
	idxOut := make([]uint32, 0, n)
	b.Run("bitmap_andnot_filter_sparse_4096", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			bmOut = BitmapAndNotInto(bmOut, bmA, bmB)
			idxOut = BitmapFilterIndicesInto(idxOut, bmOut, n)
		}
	})
	b.Run("popcount_4096", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			_ = PopCountBits(bmA)
		}
	})
	b.Run("crc32c_castagnoli_4KiB", func(b *testing.B) {
		b.SetBytes(int64(len(text)))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			_ = crc32.Checksum(text, castagnoli)
		}
	})
}
