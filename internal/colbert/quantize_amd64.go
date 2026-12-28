//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package colbert

import "simd/archsimd"

func packSigns(src []float32, dst []byte) {
	if !archsimd.X86.AVX2() {
		packSignsScalar(src, dst)
		return
	}
	var zero archsimd.Float32x8
	for i := 0; i+8 <= len(src); i += 8 {
		v := archsimd.LoadFloat32x8Array((*[8]float32)(src[i : i+8]))
		dst[i/8] = v.GreaterEqual(zero).ToBits()
	}
	archsimd.ClearAVXUpperBits()
}

func tokenRange(src []float32) (float32, float32, bool) {
	if !archsimd.X86.AVX2() || len(src) < 32 {
		return extendRange(src, src[0], src[0])
	}
	lo := archsimd.BroadcastFloat32x8(src[0])
	hi := lo
	// MINPS and MAXPS can discard NaNs. Track unordered lanes separately.
	valid := lo.Equal(lo)
	i := 0
	for ; i+8 <= len(src); i += 8 {
		v := archsimd.LoadFloat32x8Array((*[8]float32)(src[i : i+8]))
		valid = valid.And(v.Equal(v))
		lo, hi = lo.Min(v), hi.Max(v)
	}
	if valid.ToBits() != 255 {
		archsimd.ClearAVXUpperBits()
		return 0, 0, false
	}
	var lanes [16]float32
	lo.StoreArray((*[8]float32)(lanes[:8]))
	hi.StoreArray((*[8]float32)(lanes[8:]))
	archsimd.ClearAVXUpperBits()
	l, h, ok := extendRange(lanes[:], src[0], src[0])
	if !ok {
		return 0, 0, false
	}
	return extendRange(src[i:], l, h)
}
