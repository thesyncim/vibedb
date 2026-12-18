//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package graphwalk

import "simd/archsimd"

func containsWide(ids []byte, target uint32) bool {
	v := archsimd.BroadcastUint32x4(target)
	ones := archsimd.BroadcastUint32x4(1)
	for len(ids) >= 64 {
		a := v.Equal(archsimd.LoadUint8x16(ids[:16]).ReshapeToUint32s())
		b := v.Equal(archsimd.LoadUint8x16(ids[16:32]).ReshapeToUint32s())
		c := v.Equal(archsimd.LoadUint8x16(ids[32:48]).ReshapeToUint32s())
		d := v.Equal(archsimd.LoadUint8x16(ids[48:64]).ReshapeToUint32s())
		if ones.Masked(a.Or(b).Or(c.Or(d))).ReduceMax() != 0 {
			return true
		}
		ids = ids[64:]
	}
	return containsScalar(ids, target)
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

func skipWeights(data []byte, bound int64, stride int) int {
	v := archsimd.BroadcastInt64x2(bound)
	i := 0
	for len(data)-i >= 2*stride {
		a := weightMatches(data[i:], v)
		b := weightMatches(data[i+stride:], v)
		if a.Or(b).ToInt64x2().ToBits().ReshapeToUint32s().ReduceMax() != 0 {
			break
		}
		i += 2 * stride
	}
	return i + skipWeightsScalar(data[i:], bound, stride)
}
