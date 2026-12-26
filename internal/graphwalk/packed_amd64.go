//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package graphwalk

import "simd/archsimd"

func containsWide(ids []byte, target uint32) bool {
	if !archsimd.X86.AVX2() {
		return containsScalar(ids, target)
	}
	v := archsimd.BroadcastUint32x8(target)
	i := 0
	for i+64 <= len(ids) {
		b := (*[64]byte)(ids[i : i+64])
		a := v.Equal(archsimd.LoadUint8x32Array((*[32]uint8)(b[0:32])).ReshapeToUint32s())
		c := v.Equal(archsimd.LoadUint8x32Array((*[32]uint8)(b[32:64])).ReshapeToUint32s())
		if a.Or(c).ToBits() != 0 {
			archsimd.ClearAVXUpperBits()
			return true
		}
		i += 64
	}
	if i+32 <= len(ids) {
		if v.Equal(archsimd.LoadUint8x32Array((*[32]uint8)(ids[i:i+32])).ReshapeToUint32s()).ToBits() != 0 {
			archsimd.ClearAVXUpperBits()
			return true
		}
		i += 32
	}
	if i+16 <= len(ids) {
		v4 := archsimd.BroadcastUint32x4(target)
		if v4.Equal(archsimd.LoadUint8x16Array((*[16]uint8)(ids[i:i+16])).ReshapeToUint32s()).ToBits() != 0 {
			archsimd.ClearAVXUpperBits()
			return true
		}
		i += 16
	}
	archsimd.ClearAVXUpperBits()
	return containsScalar(ids[i:], target)
}

func skipWeights(data []byte, bound int64, stride int) int {
	if !archsimd.X86.AVX2() {
		return skipWeightsScalar(data, bound, stride)
	}
	if stride < 64 || stride > len(data) {
		return 0
	}
	v := archsimd.BroadcastInt64x4(bound)
	i := 0
	for len(data)-i >= stride {
		b := (*[64]byte)(data[i : i+64])
		a := archsimd.LoadUint8x32Array((*[32]uint8)(b[0:32])).AsInt64x4().LessEqual(v)
		c := archsimd.LoadUint8x32Array((*[32]uint8)(b[32:64])).AsInt64x4().LessEqual(v)
		if a.Or(c).ToBits() != 0 {
			break
		}
		i += stride
	}
	archsimd.ClearAVXUpperBits()
	return i
}
