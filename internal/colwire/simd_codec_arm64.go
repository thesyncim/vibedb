//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package colwire

import (
	"math/bits"
	"simd/archsimd"
)

var (
	bitpackEncodeU64Impl    = bitpackEncodeU64Scalar
	bitpackDecodeU64Impl    = bitpackDecodeU64NEON
	bitpackDecodeU32Impl    = bitpackDecodeU32NEON
	findJSONEscapeImpl      = findJSONEscapeNEON
	bitmapAndNotImpl        = bitmapAndNotNEON
	bitmapFilterIndicesImpl = bitmapFilterIndicesNEON
)

func findJSONEscapeNEON(b []byte) int {
	n := len(b)
	if n < 16 {
		return findJSONEscapeScalar(b)
	}
	vCtrl := archsimd.BroadcastUint8x16(0x20)
	vQuote := archsimd.BroadcastUint8x16('"')
	vBack := archsimd.BroadcastUint8x16('\\')
	i := 0
	for n-i >= 64 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+16:]))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+32:]))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(b[i+48:]))
		m0 := v0.Less(vCtrl).Or(v0.Equal(vQuote)).Or(v0.Equal(vBack))
		m1 := v1.Less(vCtrl).Or(v1.Equal(vQuote)).Or(v1.Equal(vBack))
		m2 := v2.Less(vCtrl).Or(v2.Equal(vQuote)).Or(v2.Equal(vBack))
		m3 := v3.Less(vCtrl).Or(v3.Equal(vQuote)).Or(v3.Equal(vBack))
		if m0.Or(m1).Or(m2).Or(m3).ToInt8x16().ToBits().ReduceMax() != 0 {
			if pos := maskFirstByte(m0); pos >= 0 {
				return i + pos
			}
			if pos := maskFirstByte(m1); pos >= 0 {
				return i + 16 + pos
			}
			if pos := maskFirstByte(m2); pos >= 0 {
				return i + 32 + pos
			}
			return i + 48 + maskFirstByte(m3)
		}
		i += 64
	}
	for n-i >= 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))
		m := v.Less(vCtrl).Or(v.Equal(vQuote)).Or(v.Equal(vBack))
		if pos := maskFirstByte(m); pos >= 0 {
			return i + pos
		}
		i += 16
	}
	if tail := findJSONEscapeScalar(b[i:]); tail >= 0 {
		return i + tail
	}
	return -1
}

func maskFirstByte(m archsimd.Mask8x16) int {
	w := m.ToInt8x16().ToBits().ReshapeToUint64s()
	if lo := w.GetElem(0); lo != 0 {
		return bits.TrailingZeros64(lo) >> 3
	}
	if hi := w.GetElem(1); hi != 0 {
		return 8 + (bits.TrailingZeros64(hi) >> 3)
	}
	return -1
}

func bitmapAndNotNEON(dst, a, b []uint64) {
	n := len(dst)
	i := 0
	for n-i >= 2 {
		va := archsimd.LoadUint64x2Array((*[2]uint64)(a[i:]))
		vb := archsimd.LoadUint64x2Array((*[2]uint64)(b[i:]))
		va.AndNot(vb).Store(dst[i:])
		i += 2
	}
	bitmapAndNotScalar(dst[i:], a[i:], b[i:])
}

func bitmapFilterIndicesNEON(out []uint32, bm []uint64, n int) []uint32 {
	words := len(bm)
	i := 0
	vZero := archsimd.BroadcastUint64x2(0)
	for words-i >= 2 {
		v := archsimd.LoadUint64x2Array((*[2]uint64)(bm[i:]))
		nz := v.Equal(vZero).ToInt64x2()
		if nz.GetElem(0) != 0 && nz.GetElem(1) != 0 {
			i += 2
			continue
		}
		for k := range 2 {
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
		i += 2
	}
	if i < words {
		return bitmapFilterIndicesScalarTail(out, bm[i:], i<<6, n)
	}
	return out
}

func bitmapFilterIndicesScalarTail(out []uint32, bm []uint64, baseOffset, n int) []uint32 {
	for wi, w := range bm {
		if w == 0 {
			continue
		}
		base := baseOffset + wi<<6
		if base+64 > n {
			w &= (uint64(1) << uint(n-base)) - 1
		}
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			out = append(out, uint32(base+tz))
			w &= w - 1
		}
	}
	return out
}

func bitpackDecodeU64NEON(dst []uint64, src []byte, bw uint8) {
	if bw == 8 {
		n := len(dst)
		i := 0
		for n-i >= 8 {
			// Zero-extend 8 bytes cleanly via 16-bit/32-bit/64-bit widening.
			dst[i] = uint64(src[i])
			dst[i+1] = uint64(src[i+1])
			dst[i+2] = uint64(src[i+2])
			dst[i+3] = uint64(src[i+3])
			dst[i+4] = uint64(src[i+4])
			dst[i+5] = uint64(src[i+5])
			dst[i+6] = uint64(src[i+6])
			dst[i+7] = uint64(src[i+7])
			i += 8
		}
		bitpackDecodeU64Scalar(dst[i:], src[i:], bw)
		return
	}
	bitpackDecodeU64Scalar(dst, src, bw)
}

func bitpackDecodeU32NEON(dst []uint32, src []byte, bw uint8) {
	if bw == 8 {
		n := len(dst)
		i := 0
		for n-i >= 8 {
			dst[i] = uint32(src[i])
			dst[i+1] = uint32(src[i+1])
			dst[i+2] = uint32(src[i+2])
			dst[i+3] = uint32(src[i+3])
			dst[i+4] = uint32(src[i+4])
			dst[i+5] = uint32(src[i+5])
			dst[i+6] = uint32(src[i+6])
			dst[i+7] = uint32(src[i+7])
			i += 8
		}
		bitpackDecodeU32Scalar(dst[i:], src[i:], bw)
		return
	}
	bitpackDecodeU32Scalar(dst, src, bw)
}
