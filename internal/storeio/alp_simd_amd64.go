//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import "simd/archsimd"

var alpInt64ToFloat64Impl = alpInt64ToFloat64Scalar

func init() {
	if !archsimd.X86.AVX512() {
		return
	}
	alpInt64ToFloat64Impl = alpInt64ToFloat64AVX512
}

// alpInt64ToFloat64AVX512 converts scaled int64 mantissas to IEEE-754 float64
// using 4-lane vectors when AVX-512 is available, matching scalar bit-for-bit.
func alpInt64ToFloat64AVX512(dst []float64, src []int64, exp, fac uint8) {
	n := len(src)
	if n < 8 {
		alpInt64ToFloat64Scalar(dst, src, exp, fac)
		return
	}
	i := 0
	switch {
	case exp == 0 && fac == 0:
		for ; i+4 <= n; i += 4 {
			archsimd.LoadInt64x4(src[i : i+4]).ConvertToFloat64().Store(dst[i : i+4])
		}
	case fac == 0:
		dVec := archsimd.BroadcastFloat64x4(alpPow10[exp])
		for ; i+4 <= n; i += 4 {
			archsimd.LoadInt64x4(src[i : i+4]).ConvertToFloat64().Div(dVec).Store(dst[i : i+4])
		}
	case exp == 0:
		mVec := archsimd.BroadcastFloat64x4(alpPow10[fac])
		for ; i+4 <= n; i += 4 {
			archsimd.LoadInt64x4(src[i : i+4]).ConvertToFloat64().Mul(mVec).Store(dst[i : i+4])
		}
	default:
		mVec := archsimd.BroadcastFloat64x4(alpPow10[fac])
		dVec := archsimd.BroadcastFloat64x4(alpPow10[exp])
		for ; i+4 <= n; i += 4 {
			archsimd.LoadInt64x4(src[i : i+4]).ConvertToFloat64().Mul(mVec).Div(dVec).Store(dst[i : i+4])
		}
	}
	if i < n {
		alpInt64ToFloat64Scalar(dst[i:], src[i:], exp, fac)
	}
}
