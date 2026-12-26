//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import (
	"encoding/binary"
	"math/bits"
	"simd/archsimd"
)

var (
	countStructuralRangeU32Impl = countStructuralRangeU32NEON
	fsstNextEscapeImpl          = fsstNextEscapeNEON
)

func fsstNextEscapeScalar(src []byte) int {
	for i, b := range src {
		if b == fsstEscapeCode {
			return i
		}
	}
	return len(src)
}

func fsstNextEscapeNEON(src []byte) int {
	n := len(src)
	if n < 16 {
		return fsstNextEscapeScalar(src)
	}
	needle := archsimd.BroadcastUint8x16(fsstEscapeCode)
	i := 0
	for n-i >= 32 {
		eq0 := archsimd.LoadUint8x16Array((*[16]uint8)(src[i:])).Equal(needle)
		eq1 := archsimd.LoadUint8x16Array((*[16]uint8)(src[i+16:])).Equal(needle)
		anyW := eq0.Or(eq1).ToInt8x16().ToBits().ReshapeToUint64s()
		if anyW.GetElem(0)|anyW.GetElem(1) != 0 {
			w0 := eq0.ToInt8x16().ToBits().ReshapeToUint64s()
			if lo := w0.GetElem(0); lo != 0 {
				return i + bits.TrailingZeros64(lo)/8
			}
			if hi := w0.GetElem(1); hi != 0 {
				return i + 8 + bits.TrailingZeros64(hi)/8
			}
			w1 := eq1.ToInt8x16().ToBits().ReshapeToUint64s()
			if lo := w1.GetElem(0); lo != 0 {
				return i + 16 + bits.TrailingZeros64(lo)/8
			}
			return i + 24 + bits.TrailingZeros64(w1.GetElem(1))/8
		}
		i += 32
	}
	for n-i >= 16 {
		eq := archsimd.LoadUint8x16Array((*[16]uint8)(src[i:])).Equal(needle)
		w := eq.ToInt8x16().ToBits().ReshapeToUint64s()
		if lo := w.GetElem(0); lo != 0 {
			return i + bits.TrailingZeros64(lo)/8
		}
		if hi := w.GetElem(1); hi != 0 {
			return i + 8 + bits.TrailingZeros64(hi)/8
		}
		i += 16
	}
	return i + fsstNextEscapeScalar(src[i:])
}

// countStructuralRangeU32NEON counts uint32 lanes in [lo, hi] using unsigned
// wrap-around subtract: (v - lo) <= (hi - lo). Complete 4-lane vectors only;
// tail uses scalar code.
func countStructuralRangeU32NEON(data []byte, rows int, lo, hi uint32) int {
	if rows < 16 {
		return countStructuralRangeU32Scalar(data, rows, lo, hi)
	}
	span := hi - lo
	loVec := archsimd.BroadcastUint32x4(lo)
	spanVec := archsimd.BroadcastUint32x4(span)
	var sum0, sum1 archsimd.Uint32x4
	i := 0
	for ; i+8 <= rows && (i+8)*4 <= len(data); i += 8 {
		t0 := bytesAsU32Array4(data[i*4:])
		t1 := bytesAsU32Array4(data[(i+4)*4:])
		v0 := archsimd.LoadUint32x4Array(&t0)
		v1 := archsimd.LoadUint32x4Array(&t1)
		m0 := v0.Sub(loVec).LessEqual(spanVec)
		m1 := v1.Sub(loVec).LessEqual(spanVec)
		sum0 = sum0.Sub(m0.ToInt32x4().ToBits())
		sum1 = sum1.Sub(m1.ToInt32x4().ToBits())
	}
	matched := int(sum0.Add(sum1).ReduceSum())
	for ; i < rows; i++ {
		if binary.LittleEndian.Uint32(data[i*4:])-lo <= span {
			matched++
		}
	}
	return matched
}

func bytesAsU32Array4(b []byte) [4]uint32 {
	return [4]uint32{
		binary.LittleEndian.Uint32(b[0:4]),
		binary.LittleEndian.Uint32(b[4:8]),
		binary.LittleEndian.Uint32(b[8:12]),
		binary.LittleEndian.Uint32(b[12:16]),
	}
}
