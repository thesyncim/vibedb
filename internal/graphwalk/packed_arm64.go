//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package graphwalk

import "simd/archsimd"

func containsWide(ids []byte, target uint32) bool {
	v := archsimd.BroadcastUint32x4(target)
	i := 0
	for i+64 <= len(ids) {
		b := (*[64]byte)(ids[i : i+64])
		a := v.Equal(archsimd.LoadUint8x16Array((*[16]uint8)(b[0:16])).ReshapeToUint32s())
		c := v.Equal(archsimd.LoadUint8x16Array((*[16]uint8)(b[16:32])).ReshapeToUint32s())
		d := v.Equal(archsimd.LoadUint8x16Array((*[16]uint8)(b[32:48])).ReshapeToUint32s())
		e := v.Equal(archsimd.LoadUint8x16Array((*[16]uint8)(b[48:64])).ReshapeToUint32s())
		if a.Or(c).Or(d.Or(e)).ToInt32x4().ToBits().ReduceMax() != 0 {
			return true
		}
		i += 64
	}
	for i+16 <= len(ids) {
		if v.Equal(archsimd.LoadUint8x16Array((*[16]uint8)(ids[i:i+16])).ReshapeToUint32s()).ToInt32x4().ToBits().ReduceMax() != 0 {
			return true
		}
		i += 16
	}
	return containsScalar(ids[i:], target)
}

func weightPair(b []byte) archsimd.Int64x2 {
	return archsimd.LoadUint8x16Array((*[16]uint8)(b[:16])).ReshapeToUint64s().BitsToInt64()
}

func weightMatches(b []byte, v archsimd.Int64x2) archsimd.Mask64x2 {
	w := (*[64]byte)(b[:64])
	a := archsimd.LoadUint8x16Array((*[16]uint8)(w[0:16])).ReshapeToUint64s().BitsToInt64().LessEqual(v)
	c := archsimd.LoadUint8x16Array((*[16]uint8)(w[16:32])).ReshapeToUint64s().BitsToInt64().LessEqual(v)
	d := archsimd.LoadUint8x16Array((*[16]uint8)(w[32:48])).ReshapeToUint64s().BitsToInt64().LessEqual(v)
	e := archsimd.LoadUint8x16Array((*[16]uint8)(w[48:64])).ReshapeToUint64s().BitsToInt64().LessEqual(v)
	return a.Or(c).Or(d.Or(e))
}

func mask64Any(m archsimd.Mask64x2) bool {
	return m.ToInt64x2().ToBits().ReshapeToUint32s().ReduceMax() != 0
}

func skipWeights(data []byte, bound int64, stride int) int {
	if stride < 64 || stride > len(data) {
		return 0
	}
	v := archsimd.BroadcastInt64x2(bound)
	i := 0
	n := len(data)
	for n-i >= 2*stride {
		a := weightMatches(data[i:i+64], v)
		b := weightMatches(data[i+stride:i+stride+64], v)
		if mask64Any(a.Or(b)) {
			if !mask64Any(a) {
				return i + stride
			}
			return i
		}
		i += 2 * stride
	}
	if n-i >= stride && !mask64Any(weightMatches(data[i:i+64], v)) {
		i += stride
	}
	return i
}
