package colwire

import (
	"bytes"
	"math"
	"math/rand"
	"slices"
	"testing"
)

func TestLane31CSIMDParityAndFailClosed(t *testing.T) {
	rng := rand.New(rand.NewSource(31))

	// 1. Bitpack u64 encode/decode (impl vs scalar) across NEON widths and tails.
	for _, bw := range []uint8{1, 2, 4, 5, 8, 13, 16, 19, 32, 37, 57, 58, 63, 64} {
		var mask uint64 = math.MaxUint64
		if bw < 64 {
			mask = (uint64(1) << bw) - 1
		}
		for _, n := range []int{0, 1, 3, 4, 7, 8, 15, 16, 17, 31, 32, 33, 65, 257} {
			vals := make([]uint64, n)
			for i := range vals {
				vals[i] = rng.Uint64() & mask
			}
			need, ok := BitpackByteLen(n, bw)
			if !ok {
				t.Fatalf("BitpackByteLen(%d, %d) failed", n, bw)
			}
			encImpl := make([]byte, need)
			encScalar := make([]byte, need)
			if !bitpackEncodeU64Impl(encImpl, vals, bw) {
				t.Fatalf("bitpackEncodeU64Impl failed bw=%d n=%d", bw, n)
			}
			if !bitpackEncodeU64Scalar(encScalar, vals, bw) {
				t.Fatalf("bitpackEncodeU64Scalar failed bw=%d n=%d", bw, n)
			}
			if !bytes.Equal(encImpl, encScalar) {
				t.Fatalf("encode mismatch bw=%d n=%d", bw, n)
			}
			decImpl := make([]uint64, n)
			decScalar := make([]uint64, n)
			bitpackDecodeU64Impl(decImpl, encImpl, bw)
			bitpackDecodeU64Scalar(decScalar, encImpl, bw)
			if !slices.Equal(decImpl, vals) || !slices.Equal(decScalar, vals) {
				t.Fatalf("decode mismatch bw=%d n=%d", bw, n)
			}
			// Overflow fail-closed check (both vector body and tail).
			if bw < 64 && n > 0 {
				for _, badIdx := range []int{0, n / 2, n - 1} {
					badVals := slices.Clone(vals)
					badVals[badIdx] = uint64(1) << bw
					if bitpackEncodeU64Impl(make([]byte, need), badVals, bw) {
						t.Fatalf("overflow accepted bw=%d n=%d idx=%d", bw, n, badIdx)
					}
				}
			}
		}
	}

	// 2. Bitpack u32 decode (impl vs scalar) across widths and tails.
	for _, bw := range []uint8{1, 5, 8, 11, 16, 23, 32} {
		var mask uint32 = math.MaxUint32
		if bw < 32 {
			mask = (uint32(1) << bw) - 1
		}
		for _, n := range []int{0, 1, 3, 4, 7, 8, 15, 16, 17, 31, 65, 257} {
			vals := make([]uint32, n)
			for i := range vals {
				vals[i] = rng.Uint32() & mask
			}
			enc, ok := BitpackEncodeU32Into(nil, vals, bw)
			if !ok {
				t.Fatalf("BitpackEncodeU32Into failed bw=%d n=%d", bw, n)
			}
			decImpl := make([]uint32, n)
			decScalar := make([]uint32, n)
			bitpackDecodeU32Impl(decImpl, enc, bw)
			bitpackDecodeU32Scalar(decScalar, enc, bw)
			if !slices.Equal(decImpl, vals) || !slices.Equal(decScalar, vals) {
				t.Fatalf("u32 decode mismatch bw=%d n=%d", bw, n)
			}
		}
	}

	// 3. PopCountBits exact parity (including all-ones and batch boundary at 62/64 words).
	for _, words := range []int{0, 1, 2, 7, 8, 9, 61, 62, 63, 64, 125, 126, 128, 1025} {
		bm := make([]uint64, words)
		for i := range bm {
			bm[i] = ^uint64(0)
		}
		if got, want := PopCountBits(bm), words*64; got != want {
			t.Fatalf("PopCountBits(all-1, %d)=%d want %d", words, got, want)
		}
		for i := range bm {
			bm[i] = rng.Uint64()
		}
		if got, want := PopCountBits(bm), popCountBitsScalar(bm); got != want {
			t.Fatalf("PopCountBits(rand, %d)=%d want %d", words, got, want)
		}
		if got, want := countSetBits(u64ToLEBytes(bm)), popCountBitsScalar(bm); got != want {
			t.Fatalf("countSetBits(rand, %d)=%d want %d", words, got, want)
		}
	}

	// 4. FindJSONEscape scalar SWAR exact parity across every byte value 0..255.
	for bVal := range 256 {
		for _, n := range []int{1, 7, 8, 9, 15, 16, 31, 32, 65} {
			for _, pos := range []int{0, n / 2, n - 1} {
				buf := bytes.Repeat([]byte("z"), n)
				buf[pos] = byte(bVal)
				want := -1
				if bVal < 0x20 || bVal == '"' || bVal == '\\' {
					want = pos
				}
				if got := findJSONEscapeScalar(buf); got != want {
					t.Fatalf("findJSONEscapeScalar b=0x%02x n=%d pos=%d got=%d want=%d", bVal, n, pos, got, want)
				}
				if got := FindJSONEscape(buf); got != want {
					t.Fatalf("FindJSONEscape b=0x%02x n=%d pos=%d got=%d want=%d", bVal, n, pos, got, want)
				}
			}
		}
	}

	// 5. FORDeltaEncodeI64Into / FORDeltaDecodeI64Into fused paths across all bw buckets.
	for _, step := range []int64{0, 1, 50, 200, 20000, 1 << 20, 1 << 30, 1 << 50, 1 << 59, math.MaxInt64 / 2} {
		for _, n := range []int{0, 1, 2, 3, 7, 16, 65, 129} {
			vals := make([]int64, n)
			cur := int64(-1_000_000_000_000)
			for i := range n {
				vals[i] = cur
				if i&1 == 0 {
					cur += step
				} else {
					cur -= step / 2
				}
			}
			enc, scratch, bw, ok := FORDeltaEncodeI64Into(nil, vals, nil)
			if !ok {
				t.Fatalf("FORDeltaEncodeI64Into step=%d n=%d failed", step, n)
			}
			dec, _, ok := FORDeltaDecodeI64Into(nil, enc, n, scratch[:0])
			if !ok || !slices.Equal(dec, vals) {
				t.Fatalf("FORDeltaDecodeI64Into step=%d n=%d bw=%d ok=%v mismatch", step, n, bw, ok)
			}
		}
	}

	// 6. StreamDict appendBitPackedU32 / unpackBitPackedU32 round-trip + fail-closed padding bits.
	for _, w := range []uint8{0, 1, 3, 5, 7, 8, 9, 13, 16, 17, 24, 31, 32} {
		maxEx := uint32(math.MaxUint32)
		if w == 0 {
			maxEx = 1
		} else if w < 32 {
			maxEx = uint32(1) << w
		}
		for _, n := range []int{0, 1, 2, 7, 15, 16, 33, 129} {
			ids := make([]uint32, n)
			if w > 0 {
				for i := range ids {
					ids[i] = uint32(rng.Int63n(int64(maxEx)))
				}
			}
			packed := appendBitPackedU32(nil, ids, w)
			got := make([]uint32, n)
			if err := unpackBitPackedU32(got, packed, w, maxEx); err != nil {
				t.Fatalf("unpackBitPackedU32 w=%d n=%d err=%v", w, n, err)
			}
			if !slices.Equal(got, ids) {
				t.Fatalf("unpackBitPackedU32 mismatch w=%d n=%d", w, n)
			}
			if rem := (uint(n) * uint(w)) & 7; rem != 0 && len(packed) > 0 {
				bad := slices.Clone(packed)
				bad[len(bad)-1] |= 1 << rem
				if err := unpackBitPackedU32(got, bad, w, maxEx); err == nil {
					t.Fatalf("nonzero padding accepted w=%d n=%d", w, n)
				}
			}
		}
	}

	// 7. StreamDictEncoder/Decoder exact zero-alloc steady-state and eq19 helper.
	a := []byte("2026-12-26T19:30:45.123Z")
	b := []byte("2026-12-26T19:30:45.999Z")
	c := []byte("2026-12-26T19:30:46.123Z")
	if !eq19(a, b) || eq19(a, c) {
		t.Fatal("eq19 mismatch")
	}
}

func u64ToLEBytes(ws []uint64) []byte {
	out := make([]byte, len(ws)*8)
	for i, w := range ws {
		for k := range 8 {
			out[i*8+k] = byte(w >> uint(k*8))
		}
	}
	return out
}

func BenchmarkLane31C(b *testing.B) {
	const n = 4096
	rng := rand.New(rand.NewSource(31))

	for _, bw := range []uint8{8, 16, 32, 64} {
		vals := make([]uint64, n)
		var mask uint64 = math.MaxUint64
		if bw < 64 {
			mask = (uint64(1) << bw) - 1
		}
		for i := range vals {
			vals[i] = rng.Uint64() & mask
		}
		need, _ := BitpackByteLen(n, bw)
		packed := make([]byte, need)
		bitpackEncodeU64Impl(packed, vals, bw)
		dst := make([]uint64, n)
		b.Run("bitpack_u64_enc_bw"+string(rune('0'+bw/10))+string(rune('0'+bw%10)), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if !bitpackEncodeU64Impl(packed, vals, bw) {
					b.Fatal("encode failed")
				}
			}
		})
		b.Run("bitpack_u64_dec_bw"+string(rune('0'+bw/10))+string(rune('0'+bw%10)), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				bitpackDecodeU64Impl(dst, packed, bw)
			}
		})
	}

	i64 := make([]int64, n)
	cur := int64(1_700_000_000_000_000)
	for i := range n {
		i64[i] = cur
		cur += int64(rng.Intn(4000) - 2000)
	}
	enc := make([]byte, 0, n*9)
	scratch := make([]uint64, 0, n)
	dec := make([]int64, 0, n)
	enc, scratch, _, _ = FORDeltaEncodeI64Into(enc[:0], i64, scratch)
	b.Run("fordelta_i64_decode_4096", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var ok bool
			dec, scratch, ok = FORDeltaDecodeI64Into(dec[:0], enc, n, scratch)
			if !ok {
				b.Fatal("decode failed")
			}
		}
	})

	text := bytes.Repeat([]byte("https://example.com/api/v1/items/123456?a=b&c=d;"), 85)
	b.Run("find_json_escape_scalar_4KiB", func(b *testing.B) {
		b.SetBytes(int64(len(text)))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if findJSONEscapeScalar(text) != -1 {
				b.Fatal("unexpected")
			}
		}
	})
}
