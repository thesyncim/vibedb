//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package graphwalk

import "simd/archsimd"

func containsWide(ids []byte, target uint32) bool {
	v := archsimd.BroadcastUint32x4(target)
	i := 0
	for i+64 <= len(ids) {
		b := ids[i : i+64 : i+64]
		a := v.Equal(archsimd.LoadUint8x16(b[:16]).ReshapeToUint32s())
		c := v.Equal(archsimd.LoadUint8x16(b[16:32]).ReshapeToUint32s())
		d := v.Equal(archsimd.LoadUint8x16(b[32:48]).ReshapeToUint32s())
		e := v.Equal(archsimd.LoadUint8x16(b[48:64]).ReshapeToUint32s())
		if a.Or(c).Or(d.Or(e)).ToInt32x4().ToBits().ReduceMax() != 0 {
			return true
		}
		i += 64
	}
	for i+16 <= len(ids) {
		if v.Equal(archsimd.LoadUint8x16(ids[i:i+16]).ReshapeToUint32s()).ToInt32x4().ToBits().ReduceMax() != 0 {
			return true
		}
		i += 16
	}
	return containsScalar(ids[i:], target)
}

func weightPair(b []byte) archsimd.Int64x2 {
	return archsimd.LoadUint8x16(b[:16]).ReshapeToUint64s().BitsToInt64()
}

func weightMatches(b []byte, v archsimd.Int64x2) archsimd.Mask64x2 {
	_ = b[63]
	a := weightPair(b).LessEqual(v)
	c := weightPair(b[16:]).LessEqual(v)
	d := weightPair(b[32:]).LessEqual(v)
	e := weightPair(b[48:]).LessEqual(v)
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
