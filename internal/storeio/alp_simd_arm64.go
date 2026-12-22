//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import "simd/archsimd"

var alpInt64ToFloat64Impl = alpInt64ToFloat64NEON

// alpInt64ToFloat64NEON converts scaled int64 mantissas to IEEE-754 float64
// using NEON 2-lane vectors, matching alpInt64ToFloat64Scalar bit-for-bit.
func alpInt64ToFloat64NEON(dst []float64, src []int64, exp, fac uint8) {
	n := len(src)
	if n < 8 {
		alpInt64ToFloat64Scalar(dst, src, exp, fac)
		return
	}
	i := 0
	switch {
	case exp == 0 && fac == 0:
		for ; i+4 <= n; i += 4 {
			v0 := archsimd.LoadInt64x2(src[i : i+2]).ConvertToFloat64()
			v1 := archsimd.LoadInt64x2(src[i+2 : i+4]).ConvertToFloat64()
			v0.Store(dst[i : i+2])
			v1.Store(dst[i+2 : i+4])
		}
	case fac == 0:
		dVec := archsimd.BroadcastFloat64x2(alpPow10[exp])
		for ; i+4 <= n; i += 4 {
			v0 := archsimd.LoadInt64x2(src[i : i+2]).ConvertToFloat64().Div(dVec)
			v1 := archsimd.LoadInt64x2(src[i+2 : i+4]).ConvertToFloat64().Div(dVec)
			v0.Store(dst[i : i+2])
			v1.Store(dst[i+2 : i+4])
		}
	case exp == 0:
		mVec := archsimd.BroadcastFloat64x2(alpPow10[fac])
		for ; i+4 <= n; i += 4 {
			v0 := archsimd.LoadInt64x2(src[i : i+2]).ConvertToFloat64().Mul(mVec)
			v1 := archsimd.LoadInt64x2(src[i+2 : i+4]).ConvertToFloat64().Mul(mVec)
			v0.Store(dst[i : i+2])
			v1.Store(dst[i+2 : i+4])
		}
	default:
		mVec := archsimd.BroadcastFloat64x2(alpPow10[fac])
		dVec := archsimd.BroadcastFloat64x2(alpPow10[exp])
		for ; i+4 <= n; i += 4 {
			v0 := archsimd.LoadInt64x2(src[i : i+2]).ConvertToFloat64().Mul(mVec).Div(dVec)
			v1 := archsimd.LoadInt64x2(src[i+2 : i+4]).ConvertToFloat64().Mul(mVec).Div(dVec)
			v0.Store(dst[i : i+2])
			v1.Store(dst[i+2 : i+4])
		}
	}
	if i < n {
		alpInt64ToFloat64Scalar(dst[i:], src[i:], exp, fac)
	}
}
