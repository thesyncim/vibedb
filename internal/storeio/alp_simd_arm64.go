//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import "simd/archsimd"

var alpInt64ToFloat64Impl = alpInt64ToFloat64NEON

// alpInt64ToFloat64NEON converts scaled int64 mantissas to IEEE-754 float64
// using 4x unrolled NEON 2-lane vectors, hiding FDIV latency while matching
// alpInt64ToFloat64Scalar bit-for-bit.
func alpInt64ToFloat64NEON(dst []float64, src []int64, exp, fac uint8) {
	n := len(src)
	if n < 8 {
		alpInt64ToFloat64Scalar(dst, src, exp, fac)
		return
	}
	dst = dst[:n]
	src = src[:n]
	i := 0
	switch {
	case exp == 0 && fac == 0:
		for ; i+8 <= n; i += 8 {
			s := (*[8]int64)(src[i : i+8])
			d := (*[8]float64)(dst[i : i+8])
			v0 := archsimd.LoadInt64x2Array((*[2]int64)(s[0:2])).ConvertToFloat64()
			v1 := archsimd.LoadInt64x2Array((*[2]int64)(s[2:4])).ConvertToFloat64()
			v2 := archsimd.LoadInt64x2Array((*[2]int64)(s[4:6])).ConvertToFloat64()
			v3 := archsimd.LoadInt64x2Array((*[2]int64)(s[6:8])).ConvertToFloat64()
			v0.StoreArray((*[2]float64)(d[0:2]))
			v1.StoreArray((*[2]float64)(d[2:4]))
			v2.StoreArray((*[2]float64)(d[4:6]))
			v3.StoreArray((*[2]float64)(d[6:8]))
		}
	case fac == 0:
		dVec := archsimd.BroadcastFloat64x2(alpPow10[exp])
		for ; i+8 <= n; i += 8 {
			s := (*[8]int64)(src[i : i+8])
			d := (*[8]float64)(dst[i : i+8])
			v0 := archsimd.LoadInt64x2Array((*[2]int64)(s[0:2])).ConvertToFloat64().Div(dVec)
			v1 := archsimd.LoadInt64x2Array((*[2]int64)(s[2:4])).ConvertToFloat64().Div(dVec)
			v2 := archsimd.LoadInt64x2Array((*[2]int64)(s[4:6])).ConvertToFloat64().Div(dVec)
			v3 := archsimd.LoadInt64x2Array((*[2]int64)(s[6:8])).ConvertToFloat64().Div(dVec)
			v0.StoreArray((*[2]float64)(d[0:2]))
			v1.StoreArray((*[2]float64)(d[2:4]))
			v2.StoreArray((*[2]float64)(d[4:6]))
			v3.StoreArray((*[2]float64)(d[6:8]))
		}
	case exp == 0:
		mVec := archsimd.BroadcastFloat64x2(alpPow10[fac])
		for ; i+8 <= n; i += 8 {
			s := (*[8]int64)(src[i : i+8])
			d := (*[8]float64)(dst[i : i+8])
			v0 := archsimd.LoadInt64x2Array((*[2]int64)(s[0:2])).ConvertToFloat64().Mul(mVec)
			v1 := archsimd.LoadInt64x2Array((*[2]int64)(s[2:4])).ConvertToFloat64().Mul(mVec)
			v2 := archsimd.LoadInt64x2Array((*[2]int64)(s[4:6])).ConvertToFloat64().Mul(mVec)
			v3 := archsimd.LoadInt64x2Array((*[2]int64)(s[6:8])).ConvertToFloat64().Mul(mVec)
			v0.StoreArray((*[2]float64)(d[0:2]))
			v1.StoreArray((*[2]float64)(d[2:4]))
			v2.StoreArray((*[2]float64)(d[4:6]))
			v3.StoreArray((*[2]float64)(d[6:8]))
		}
	default:
		mVec := archsimd.BroadcastFloat64x2(alpPow10[fac])
		dVec := archsimd.BroadcastFloat64x2(alpPow10[exp])
		for ; i+8 <= n; i += 8 {
			s := (*[8]int64)(src[i : i+8])
			d := (*[8]float64)(dst[i : i+8])
			v0 := archsimd.LoadInt64x2Array((*[2]int64)(s[0:2])).ConvertToFloat64().Mul(mVec).Div(dVec)
			v1 := archsimd.LoadInt64x2Array((*[2]int64)(s[2:4])).ConvertToFloat64().Mul(mVec).Div(dVec)
			v2 := archsimd.LoadInt64x2Array((*[2]int64)(s[4:6])).ConvertToFloat64().Mul(mVec).Div(dVec)
			v3 := archsimd.LoadInt64x2Array((*[2]int64)(s[6:8])).ConvertToFloat64().Mul(mVec).Div(dVec)
			v0.StoreArray((*[2]float64)(d[0:2]))
			v1.StoreArray((*[2]float64)(d[2:4]))
			v2.StoreArray((*[2]float64)(d[4:6]))
			v3.StoreArray((*[2]float64)(d[6:8]))
		}
	}
	if i < n {
		alpInt64ToFloat64Scalar(dst[i:], src[i:], exp, fac)
	}
}

// alpCountRangeInt64SIMD counts elements satisfying uint64(x)-loU <= span
// using 4x unrolled NEON unsigned 64-bit comparisons (zero branches).
func alpCountRangeInt64SIMD(src []int64, loU, span uint64) int {
	n := len(src)
	if n < 8 {
		return alpCountRangeInt64Scalar(src, loU, span)
	}
	loV := archsimd.BroadcastUint64x2(loU)
	spanV := archsimd.BroadcastUint64x2(span)
	var acc0, acc1 archsimd.Uint64x2
	i := 0
	for ; i+8 <= n; i += 8 {
		s := (*[8]int64)(src[i : i+8])
		v0 := archsimd.LoadInt64x2Array((*[2]int64)(s[0:2])).ConvertToUint64()
		v1 := archsimd.LoadInt64x2Array((*[2]int64)(s[2:4])).ConvertToUint64()
		v2 := archsimd.LoadInt64x2Array((*[2]int64)(s[4:6])).ConvertToUint64()
		v3 := archsimd.LoadInt64x2Array((*[2]int64)(s[6:8])).ConvertToUint64()
		// Comparison masks are 0xffffffffffffffff (-1) on match, so Sub adds 1.
		m0 := v0.Sub(loV).LessEqual(spanV).ToInt64x2().ConvertToUint64()
		m1 := v1.Sub(loV).LessEqual(spanV).ToInt64x2().ConvertToUint64()
		m2 := v2.Sub(loV).LessEqual(spanV).ToInt64x2().ConvertToUint64()
		m3 := v3.Sub(loV).LessEqual(spanV).ToInt64x2().ConvertToUint64()
		acc0 = acc0.Sub(m0).Sub(m2)
		acc1 = acc1.Sub(m1).Sub(m3)
	}
	matched := int(acc0.GetElem(0) + acc0.GetElem(1) + acc1.GetElem(0) + acc1.GetElem(1))
	for ; i < n; i++ {
		if uint64(src[i])-loU <= span {
			matched++
		}
	}
	return matched
}
