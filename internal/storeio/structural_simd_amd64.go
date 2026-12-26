//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import (
	"encoding/binary"
	"math/bits"
	"simd/archsimd"
)

var (
	countStructuralRangeU32Impl = countStructuralRangeU32Scalar
	fsstNextEscapeImpl          = fsstNextEscapeScalar
)

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	countStructuralRangeU32Impl = countStructuralRangeU32AVX2
	fsstNextEscapeImpl = fsstNextEscapeAVX2
}

func fsstNextEscapeScalar(src []byte) int {
	for i, b := range src {
		if b == fsstEscapeCode {
			return i
		}
	}
	return len(src)
}

func fsstNextEscapeAVX2(src []byte) int {
	n := len(src)
	if n < 32 {
		return fsstNextEscapeScalar(src)
	}
	needle := archsimd.BroadcastUint8x32(fsstEscapeCode)
	i := 0
	for n-i >= 32 {
		m := archsimd.LoadUint8x32Array((*[32]uint8)(src[i:])).Equal(needle).ToBits()
		if m != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros32(m)
		}
		i += 32
	}
	archsimd.ClearAVXUpperBits()
	return i + fsstNextEscapeScalar(src[i:])
}

func countStructuralRangeU32AVX2(data []byte, rows int, lo, hi uint32) int {
	if rows < 16 {
		return countStructuralRangeU32Scalar(data, rows, lo, hi)
	}
	span := hi - lo
	loVec := archsimd.BroadcastUint32x8(lo)
	spanVec := archsimd.BroadcastUint32x8(span)
	var sum archsimd.Uint32x8
	i := 0
	for ; i+8 <= rows && (i+8)*4 <= len(data); i += 8 {
		var tmp [8]uint32
		for k := range 8 {
			tmp[k] = binary.LittleEndian.Uint32(data[(i+k)*4:])
		}
		v := archsimd.LoadUint32x8Array(&tmp)
		m := v.Sub(loVec).LessEqual(spanVec)
		sum = sum.Sub(m.ToInt32x8().ToBits())
	}
	var out [8]uint32
	sum.Store(out[:])
	matched := 0
	for _, v := range out {
		matched += int(v)
	}
	for ; i < rows; i++ {
		if binary.LittleEndian.Uint32(data[i*4:])-lo <= span {
			matched++
		}
	}
	archsimd.ClearAVXUpperBits()
	return matched
}
