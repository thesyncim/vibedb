//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package colwire

import (
	"math/bits"
	"simd/archsimd"
)

func bitpackEncodeU64Impl(out []byte, vals []uint64, bw uint8) bool {
	return bitpackEncodeU64NEON(out, vals, bw)
}
func bitpackDecodeU64Impl(dst []uint64, src []byte, bw uint8) {
	bitpackDecodeU64NEON(dst, src, bw)
}
func bitpackDecodeU32Impl(dst []uint32, src []byte, bw uint8) {
	bitpackDecodeU32NEON(dst, src, bw)
}
func findJSONEscapeImpl(b []byte) int     { return findJSONEscapeNEON(b) }
func bitmapAndNotImpl(dst, a, b []uint64) { bitmapAndNotNEON(dst, a, b) }
func bitmapFilterIndicesImpl(out []uint32, bm []uint64, n int) []uint32 {
	return bitmapFilterIndicesNEON(out, bm, n)
}
func popCountBitsImpl(bm []uint64) int { return popCountBitsNEON(bm) }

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
	for n-i >= 8 {
		va0 := archsimd.LoadUint64x2Array((*[2]uint64)(a[i:]))
		vb0 := archsimd.LoadUint64x2Array((*[2]uint64)(b[i:]))
		va1 := archsimd.LoadUint64x2Array((*[2]uint64)(a[i+2:]))
		vb1 := archsimd.LoadUint64x2Array((*[2]uint64)(b[i+2:]))
		va2 := archsimd.LoadUint64x2Array((*[2]uint64)(a[i+4:]))
		vb2 := archsimd.LoadUint64x2Array((*[2]uint64)(b[i+4:]))
		va3 := archsimd.LoadUint64x2Array((*[2]uint64)(a[i+6:]))
		vb3 := archsimd.LoadUint64x2Array((*[2]uint64)(b[i+6:]))
		va0.AndNot(vb0).Store(dst[i:])
		va1.AndNot(vb1).Store(dst[i+2:])
		va2.AndNot(vb2).Store(dst[i+4:])
		va3.AndNot(vb3).Store(dst[i+6:])
		i += 8
	}
	for n-i >= 2 {
		va := archsimd.LoadUint64x2Array((*[2]uint64)(a[i:]))
		vb := archsimd.LoadUint64x2Array((*[2]uint64)(b[i:]))
		va.AndNot(vb).Store(dst[i:])
		i += 2
	}
	bitmapAndNotScalar(dst[i:], a[i:], b[i:])
}

func popCountBitsNEON(bm []uint64) int {
	n := len(bm)
	if n < 256 {
		return popCountBitsScalar(bm)
	}
	var sum32 archsimd.Uint32x4
	vZero8 := archsimd.BroadcastUint8x16(0)
	vZero16 := archsimd.BroadcastUint16x8(0)
	i := 0
	for n-i >= 2 {
		var acc8 archsimd.Uint8x16
		batchEnd := min(n, i+62) // up to 31 vectors * 8 bits/byte = 248 <= 255
		for batchEnd-i >= 2 {
			v := archsimd.LoadUint64x2Array((*[2]uint64)(bm[i:])).ReshapeToUint8s()
			acc8 = acc8.Add(v.OnesCount())
			i += 2
		}
		sum16 := acc8.InterleaveLo(vZero8).ReshapeToUint16s().Add(
			acc8.InterleaveHi(vZero8).ReshapeToUint16s(),
		)
		sum32 = sum32.Add(sum16.InterleaveLo(vZero16).ReshapeToUint32s()).Add(
			sum16.InterleaveHi(vZero16).ReshapeToUint32s(),
		)
	}
	total := int(uint64(sum32.GetElem(0)) + uint64(sum32.GetElem(1)) +
		uint64(sum32.GetElem(2)) + uint64(sum32.GetElem(3)))
	for ; i < n; i++ {
		total += bits.OnesCount64(bm[i])
	}
	return total
}

func bitmapFilterIndicesNEON(out []uint32, bm []uint64, n int) []uint32 {
	// Scalar 4-word OR skips zero words in 1 ALU cycle vs NEON GPR transfer.
	return bitmapFilterIndicesScalar(out, bm, n)
}

func bitpackEncodeU64NEON(out []byte, vals []uint64, bw uint8) bool {
	n := len(vals)
	switch bw {
	case 8:
		var orAll archsimd.Uint64x2
		i := 0
		for n-i >= 16 {
			v0 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i:]))
			v1 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+2:]))
			v2 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+4:]))
			v3 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+6:]))
			v4 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+8:]))
			v5 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+10:]))
			v6 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+12:]))
			v7 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+14:]))
			orAll = orAll.Or(v0.Or(v1).Or(v2.Or(v3))).Or(v4.Or(v5).Or(v6.Or(v7)))
			w0 := v0.TruncToUint32().ReshapeToUint64s().InterleaveLo(v1.TruncToUint32().ReshapeToUint64s()).ReshapeToUint32s().TruncToUint16().ReshapeToUint64s()
			w1 := v2.TruncToUint32().ReshapeToUint64s().InterleaveLo(v3.TruncToUint32().ReshapeToUint64s()).ReshapeToUint32s().TruncToUint16().ReshapeToUint64s()
			w2 := v4.TruncToUint32().ReshapeToUint64s().InterleaveLo(v5.TruncToUint32().ReshapeToUint64s()).ReshapeToUint32s().TruncToUint16().ReshapeToUint64s()
			w3 := v6.TruncToUint32().ReshapeToUint64s().InterleaveLo(v7.TruncToUint32().ReshapeToUint64s()).ReshapeToUint32s().TruncToUint16().ReshapeToUint64s()
			b0 := w0.InterleaveLo(w1).ReshapeToUint16s().TruncToUint8().ReshapeToUint64s()
			b1 := w2.InterleaveLo(w3).ReshapeToUint16s().TruncToUint8().ReshapeToUint64s()
			b0.InterleaveLo(b1).ReshapeToUint8s().Store(out[i:])
			i += 16
		}
		if orAll.GetElem(0)|orAll.GetElem(1) >= (1 << 8) {
			return false
		}
		return bitpackEncodeU64Scalar(out[i:], vals[i:], bw)
	case 16:
		var orAll archsimd.Uint64x2
		i := 0
		for n-i >= 8 {
			v0 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i:]))
			v1 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+2:]))
			v2 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+4:]))
			v3 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+6:]))
			orAll = orAll.Or(v0.Or(v1)).Or(v2.Or(v3))
			w0 := v0.TruncToUint32().ReshapeToUint64s().InterleaveLo(v1.TruncToUint32().ReshapeToUint64s()).ReshapeToUint32s().TruncToUint16().ReshapeToUint64s()
			w1 := v2.TruncToUint32().ReshapeToUint64s().InterleaveLo(v3.TruncToUint32().ReshapeToUint64s()).ReshapeToUint32s().TruncToUint16().ReshapeToUint64s()
			w0.InterleaveLo(w1).ReshapeToUint8s().Store(out[i*2:])
			i += 8
		}
		if orAll.GetElem(0)|orAll.GetElem(1) >= (1 << 16) {
			return false
		}
		return bitpackEncodeU64Scalar(out[i*2:], vals[i:], bw)
	case 32:
		var orAll archsimd.Uint64x2
		i := 0
		for n-i >= 4 {
			v0 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i:]))
			v1 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+2:]))
			orAll = orAll.Or(v0.Or(v1))
			w0 := v0.TruncToUint32().ReshapeToUint64s()
			w1 := v1.TruncToUint32().ReshapeToUint64s()
			w0.InterleaveLo(w1).ReshapeToUint8s().Store(out[i*4:])
			i += 4
		}
		if orAll.GetElem(0)|orAll.GetElem(1) >= (1 << 32) {
			return false
		}
		return bitpackEncodeU64Scalar(out[i*4:], vals[i:], bw)
	case 64:
		i := 0
		for n-i >= 8 {
			v0 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i:]))
			v1 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+2:]))
			v2 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+4:]))
			v3 := archsimd.LoadUint64x2Array((*[2]uint64)(vals[i+6:]))
			v0.ReshapeToUint8s().Store(out[i*8:])
			v1.ReshapeToUint8s().Store(out[i*8+16:])
			v2.ReshapeToUint8s().Store(out[i*8+32:])
			v3.ReshapeToUint8s().Store(out[i*8+48:])
			i += 8
		}
		for n-i >= 2 {
			archsimd.LoadUint64x2Array((*[2]uint64)(vals[i:])).ReshapeToUint8s().Store(out[i*8:])
			i += 2
		}
		return bitpackEncodeU64Scalar(out[i*8:], vals[i:], bw)
	}
	return bitpackEncodeU64Scalar(out, vals, bw)
}

func bitpackDecodeU64NEON(dst []uint64, src []byte, bw uint8) {
	n := len(dst)
	switch bw {
	case 8:
		vZero8 := archsimd.BroadcastUint8x16(0)
		vZero16 := archsimd.BroadcastUint16x8(0)
		vZero32 := archsimd.BroadcastUint32x4(0)
		i := 0
		for n-i >= 16 {
			b := archsimd.LoadUint8x16Array((*[16]uint8)(src[i:]))
			lo16 := b.InterleaveLo(vZero8).ReshapeToUint16s()
			hi16 := b.InterleaveHi(vZero8).ReshapeToUint16s()
			l0 := lo16.InterleaveLo(vZero16).ReshapeToUint32s()
			l1 := lo16.InterleaveHi(vZero16).ReshapeToUint32s()
			h0 := hi16.InterleaveLo(vZero16).ReshapeToUint32s()
			h1 := hi16.InterleaveHi(vZero16).ReshapeToUint32s()
			l0.InterleaveLo(vZero32).ReshapeToUint64s().Store(dst[i:])
			l0.InterleaveHi(vZero32).ReshapeToUint64s().Store(dst[i+2:])
			l1.InterleaveLo(vZero32).ReshapeToUint64s().Store(dst[i+4:])
			l1.InterleaveHi(vZero32).ReshapeToUint64s().Store(dst[i+6:])
			h0.InterleaveLo(vZero32).ReshapeToUint64s().Store(dst[i+8:])
			h0.InterleaveHi(vZero32).ReshapeToUint64s().Store(dst[i+10:])
			h1.InterleaveLo(vZero32).ReshapeToUint64s().Store(dst[i+12:])
			h1.InterleaveHi(vZero32).ReshapeToUint64s().Store(dst[i+14:])
			i += 16
		}
		bitpackDecodeU64Scalar(dst[i:], src[i:], bw)
		return
	case 16:
		vZero16 := archsimd.BroadcastUint16x8(0)
		vZero32 := archsimd.BroadcastUint32x4(0)
		i := 0
		for n-i >= 8 {
			w := archsimd.LoadUint8x16Array((*[16]uint8)(src[i*2:])).ReshapeToUint16s()
			lo32 := w.InterleaveLo(vZero16).ReshapeToUint32s()
			hi32 := w.InterleaveHi(vZero16).ReshapeToUint32s()
			lo32.InterleaveLo(vZero32).ReshapeToUint64s().Store(dst[i:])
			lo32.InterleaveHi(vZero32).ReshapeToUint64s().Store(dst[i+2:])
			hi32.InterleaveLo(vZero32).ReshapeToUint64s().Store(dst[i+4:])
			hi32.InterleaveHi(vZero32).ReshapeToUint64s().Store(dst[i+6:])
			i += 8
		}
		bitpackDecodeU64Scalar(dst[i:], src[i*2:], bw)
		return
	case 32:
		vZero32 := archsimd.BroadcastUint32x4(0)
		i := 0
		for n-i >= 4 {
			w := archsimd.LoadUint8x16Array((*[16]uint8)(src[i*4:])).ReshapeToUint32s()
			w.InterleaveLo(vZero32).ReshapeToUint64s().Store(dst[i:])
			w.InterleaveHi(vZero32).ReshapeToUint64s().Store(dst[i+2:])
			i += 4
		}
		bitpackDecodeU64Scalar(dst[i:], src[i*4:], bw)
		return
	case 64:
		i := 0
		for n-i >= 2 {
			archsimd.LoadUint8x16Array((*[16]uint8)(src[i*8:])).ReshapeToUint64s().Store(dst[i:])
			i += 2
		}
		bitpackDecodeU64Scalar(dst[i:], src[i*8:], bw)
		return
	}
	bitpackDecodeU64Scalar(dst, src, bw)
}

func bitpackDecodeU32NEON(dst []uint32, src []byte, bw uint8) {
	n := len(dst)
	switch bw {
	case 8:
		vZero8 := archsimd.BroadcastUint8x16(0)
		vZero16 := archsimd.BroadcastUint16x8(0)
		i := 0
		for n-i >= 16 {
			b := archsimd.LoadUint8x16Array((*[16]uint8)(src[i:]))
			lo16 := b.InterleaveLo(vZero8).ReshapeToUint16s()
			hi16 := b.InterleaveHi(vZero8).ReshapeToUint16s()
			lo16.InterleaveLo(vZero16).ReshapeToUint32s().Store(dst[i:])
			lo16.InterleaveHi(vZero16).ReshapeToUint32s().Store(dst[i+4:])
			hi16.InterleaveLo(vZero16).ReshapeToUint32s().Store(dst[i+8:])
			hi16.InterleaveHi(vZero16).ReshapeToUint32s().Store(dst[i+12:])
			i += 16
		}
		bitpackDecodeU32Scalar(dst[i:], src[i:], bw)
		return
	case 16:
		vZero16 := archsimd.BroadcastUint16x8(0)
		i := 0
		for n-i >= 8 {
			w := archsimd.LoadUint8x16Array((*[16]uint8)(src[i*2:])).ReshapeToUint16s()
			w.InterleaveLo(vZero16).ReshapeToUint32s().Store(dst[i:])
			w.InterleaveHi(vZero16).ReshapeToUint32s().Store(dst[i+4:])
			i += 8
		}
		bitpackDecodeU32Scalar(dst[i:], src[i*2:], bw)
		return
	case 32:
		i := 0
		for n-i >= 4 {
			archsimd.LoadUint8x16Array((*[16]uint8)(src[i*4:])).ReshapeToUint32s().Store(dst[i:])
			i += 4
		}
		bitpackDecodeU32Scalar(dst[i:], src[i*4:], bw)
		return
	}
	bitpackDecodeU32Scalar(dst, src, bw)
}
