//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import (
	"simd/archsimd"
	"testing"
)

func compactScanAlphabetSIMD1x(dst, data []byte, bit, width, cardinality int, base byte) (int, bool) {
	if width < 1 || width > 6 || len(dst) < 32 || bit < 0 {
		return 0, true
	}
	p := &compactAlphabetShuffles[width][bit&7]
	lo := archsimd.LoadUint8x16Array(&p.lo)
	hi := archsimd.LoadUint8x16Array(&p.hi)
	right := archsimd.LoadInt8x16Array(&p.right)
	left := archsimd.LoadInt8x16Array(&p.left)
	mask := archsimd.BroadcastUint8x16(byte(1<<width - 1))
	first := archsimd.BroadcastUint8x16(base)
	char, at := 0, bit/8
	for len(dst)-char >= 16 && len(data)-at >= 16 {
		packed := archsimd.LoadUint8x16Array((*[16]byte)(data[at:]))
		codes := packed.LookupOrZero(lo).Shift(right).Or(packed.LookupOrZero(hi).Shift(left)).And(mask)
		if int(codes.ReduceMax()) >= cardinality {
			return char, false
		}
		codes.Add(first).StoreArray((*[16]byte)(dst[char:]))
		char += 16
		at += 2 * width
	}
	return char, true
}

func BenchmarkCompactAlphabetSIMDCompare(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{{"256B", 256}, {"1024B", 1024}, {"4096B", 4096}} {
		data := make([]byte, (3+tc.size*5+7)/8+16)
		for i := range tc.size {
			compactPutBits(data, 3+i*5, 5, uint64(i%26))
		}
		dst := make([]byte, tc.size)
		b.Run("1x_"+tc.name, func(b *testing.B) {
			b.SetBytes(int64(tc.size))
			b.ReportAllocs()
			for b.Loop() {
				if n, ok := compactScanAlphabetSIMD1x(dst, data, 3, 5, 26, 'a'); !ok || n < 0 {
					b.Fatal("1x failed")
				}
			}
		})
		b.Run("2x_"+tc.name, func(b *testing.B) {
			b.SetBytes(int64(tc.size))
			b.ReportAllocs()
			for b.Loop() {
				if n, ok := compactScanAlphabetSIMD(dst, data, 3, 5, 26, 'a'); !ok || n < 0 {
					b.Fatal("2x failed")
				}
			}
		})
	}
}
