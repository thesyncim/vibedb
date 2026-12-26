//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package colwire

import (
	"math/bits"
	"simd/archsimd"
)

var (
	findJSONEscapeImpl      = findJSONEscapeScalar
	bitmapAndNotImpl        = bitmapAndNotScalar
	bitmapFilterIndicesImpl = bitmapFilterIndicesScalar
)

func bitpackEncodeU64Impl(out []byte, vals []uint64, bw uint8) bool {
	return bitpackEncodeU64Scalar(out, vals, bw)
}
func bitpackDecodeU64Impl(dst []uint64, src []byte, bw uint8) {
	bitpackDecodeU64Scalar(dst, src, bw)
}
func bitpackDecodeU32Impl(dst []uint32, src []byte, bw uint8) {
	bitpackDecodeU32Scalar(dst, src, bw)
}
func popCountBitsImpl(bm []uint64) int { return popCountBitsScalar(bm) }

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	findJSONEscapeImpl = findJSONEscapeAVX2
	bitmapAndNotImpl = bitmapAndNotAVX2
	bitmapFilterIndicesImpl = bitmapFilterIndicesAVX2
}

func findJSONEscapeAVX2(b []byte) int {
	n := len(b)
	if n < 32 {
		return findJSONEscapeScalar(b)
	}
	vCtrl := archsimd.BroadcastUint8x32(0x20)
	vQuote := archsimd.BroadcastUint8x32('"')
	vBack := archsimd.BroadcastUint8x32('\\')
	i := 0
	for n-i >= 32 {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(b[i:]))
		m := v.Less(vCtrl).Or(v.Equal(vQuote)).Or(v.Equal(vBack)).ToBits()
		if m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	if tail := findJSONEscapeScalar(b[i:]); tail >= 0 {
		archsimd.ClearAVXUpperBits()
		return i + tail
	}
	archsimd.ClearAVXUpperBits()
	return -1
}

func bitmapAndNotAVX2(dst, a, b []uint64) {
	n := len(dst)
	i := 0
	for n-i >= 4 {
		va := archsimd.LoadUint64x4Array((*[4]uint64)(a[i:]))
		vb := archsimd.LoadUint64x4Array((*[4]uint64)(b[i:]))
		va.AndNot(vb).Store(dst[i:])
		i += 4
	}
	bitmapAndNotScalar(dst[i:], a[i:], b[i:])
	archsimd.ClearAVXUpperBits()
}

func bitmapFilterIndicesAVX2(out []uint32, bm []uint64, n int) []uint32 {
	words := len(bm)
	i := 0
	vZero := archsimd.BroadcastUint64x4(0)
	for words-i >= 4 {
		v := archsimd.LoadUint64x4Array((*[4]uint64)(bm[i:]))
		if v.Equal(vZero).ToBits() == 0xF {
			i += 4
			continue
		}
		for k := range 4 {
			w := bm[i+k]
			if w == 0 {
				continue
			}
			base := (i + k) << 6
			if base+64 > n {
				w &= (uint64(1) << uint(n-base)) - 1
			}
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				out = append(out, uint32(base+tz))
				w &= w - 1
			}
		}
		i += 4
	}
	for wi := i; wi < words; wi++ {
		w := bm[wi]
		if w == 0 {
			continue
		}
		base := wi << 6
		if base+64 > n {
			w &= (uint64(1) << uint(n-base)) - 1
		}
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			out = append(out, uint32(base+tz))
			w &= w - 1
		}
	}
	archsimd.ClearAVXUpperBits()
	return out
}
