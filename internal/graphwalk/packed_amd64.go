//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package graphwalk

import "simd/archsimd"

func containsWide(ids []byte, target uint32) bool {
	if !archsimd.X86.AVX2() {
		return containsScalar(ids, target)
	}
	v := archsimd.BroadcastUint32x8(target)
	for len(ids) >= 64 {
		a := v.Equal(archsimd.LoadUint8x32(ids[:32]).ReshapeToUint32s())
		b := v.Equal(archsimd.LoadUint8x32(ids[32:64]).ReshapeToUint32s())
		if a.Or(b).ToBits() != 0 {
			return true
		}
		ids = ids[64:]
	}
	return containsScalar(ids, target)
}

func skipWeights(data []byte, bound int64, stride int) int {
	if !archsimd.X86.AVX2() {
		return skipWeightsScalar(data, bound, stride)
	}
	v := archsimd.BroadcastInt64x4(bound)
	i := 0
	for len(data)-i >= stride {
		b := data[i : i+64]
		a := archsimd.LoadUint8x32(b[:32]).AsInt64x4().LessEqual(v)
		c := archsimd.LoadUint8x32(b[32:]).AsInt64x4().LessEqual(v)
		if a.Or(c).ToBits() != 0 {
			break
		}
		i += stride
	}
	return i
}
