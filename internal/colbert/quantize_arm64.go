//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package colbert

import "simd/archsimd"

func packSigns(src []float32, dst []byte) {
	// Disjoint weights turn two comparison masks into a byte with one horizontal sum.
	lo := archsimd.LoadInt32x4Array(&[4]int32{1, 2, 4, 8})
	hi := archsimd.LoadInt32x4Array(&[4]int32{16, 32, 64, 128})
	var zero archsimd.Float32x4
	for i := 0; i+8 <= len(src); i += 8 {
		a := archsimd.LoadFloat32x4Array((*[4]float32)(src[i : i+4]))
		b := archsimd.LoadFloat32x4Array((*[4]float32)(src[i+4 : i+8]))
		l := a.GreaterEqual(zero).ToInt32x4().And(lo)
		h := b.GreaterEqual(zero).ToInt32x4().And(hi)
		dst[i/8] = byte(l.Or(h).ReduceSum())
	}
}

func tokenRange(src []float32) (float32, float32, bool) {
	// FMIN and FMAX propagate NaNs, so both extrema must be finite.
	a, b := archsimd.BroadcastFloat32x4(src[0]), archsimd.BroadcastFloat32x4(src[0])
	c, d := a, b
	i := 0
	for ; i+8 <= len(src); i += 8 {
		x := archsimd.LoadFloat32x4Array((*[4]float32)(src[i : i+4]))
		y := archsimd.LoadFloat32x4Array((*[4]float32)(src[i+4 : i+8]))
		a, b = a.Min(x), b.Max(x)
		c, d = c.Min(y), d.Max(y)
	}
	return extendRange(src[i:], a.Min(c).ReduceMin(), b.Max(d).ReduceMax())
}
