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
