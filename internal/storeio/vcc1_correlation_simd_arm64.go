//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import "simd/archsimd"

var (
	vccAddConstImpl = vccAddConstNEON
	vccAddDeltaImpl = vccAddDeltaNEON
)

// vccAddConstNEON computes dst[i] = colA[i] + offset using BCE-free NEON
// Int64x2.Add, matching vccAddConstScalar bit-for-bit (exact wraparound).
func vccAddConstNEON(dst, colA []int64, offset int64) {
	n := len(colA)
	if n < 8 {
		vccAddConstScalar(dst, colA, offset)
		return
	}
	dst = dst[:n]
	colA = colA[:n]
	oVec := archsimd.BroadcastInt64x2(offset)
	i := 0
	for ; i+8 <= n; i += 8 {
		a := (*[8]int64)(colA[i : i+8])
		d := (*[8]int64)(dst[i : i+8])
		v0 := archsimd.LoadInt64x2Array((*[2]int64)(a[0:2])).Add(oVec)
		v1 := archsimd.LoadInt64x2Array((*[2]int64)(a[2:4])).Add(oVec)
		v2 := archsimd.LoadInt64x2Array((*[2]int64)(a[4:6])).Add(oVec)
		v3 := archsimd.LoadInt64x2Array((*[2]int64)(a[6:8])).Add(oVec)
		v0.StoreArray((*[2]int64)(d[0:2]))
		v1.StoreArray((*[2]int64)(d[2:4]))
		v2.StoreArray((*[2]int64)(d[4:6]))
		v3.StoreArray((*[2]int64)(d[6:8]))
	}
	for ; i+4 <= n; i += 4 {
		a := (*[4]int64)(colA[i : i+4])
		d := (*[4]int64)(dst[i : i+4])
		v0 := archsimd.LoadInt64x2Array((*[2]int64)(a[0:2])).Add(oVec)
		v1 := archsimd.LoadInt64x2Array((*[2]int64)(a[2:4])).Add(oVec)
		v0.StoreArray((*[2]int64)(d[0:2]))
		v1.StoreArray((*[2]int64)(d[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = colA[i] + offset
	}
}

// vccAddDeltaNEON computes dst[i] = colA[i] + delta[i] + minDelta using
// BCE-free NEON Int64x2.Add, matching vccAddDeltaScalar bit-for-bit.
func vccAddDeltaNEON(dst, colA, delta []int64, minDelta int64) {
	n := len(colA)
	if n < 8 {
		vccAddDeltaScalar(dst, colA, delta, minDelta)
		return
	}
	dst = dst[:n]
	colA = colA[:n]
	delta = delta[:n]
	mVec := archsimd.BroadcastInt64x2(minDelta)
	i := 0
	for ; i+8 <= n; i += 8 {
		a := (*[8]int64)(colA[i : i+8])
		dl := (*[8]int64)(delta[i : i+8])
		d := (*[8]int64)(dst[i : i+8])
		v0 := archsimd.LoadInt64x2Array((*[2]int64)(a[0:2])).Add(archsimd.LoadInt64x2Array((*[2]int64)(dl[0:2]))).Add(mVec)
		v1 := archsimd.LoadInt64x2Array((*[2]int64)(a[2:4])).Add(archsimd.LoadInt64x2Array((*[2]int64)(dl[2:4]))).Add(mVec)
		v2 := archsimd.LoadInt64x2Array((*[2]int64)(a[4:6])).Add(archsimd.LoadInt64x2Array((*[2]int64)(dl[4:6]))).Add(mVec)
		v3 := archsimd.LoadInt64x2Array((*[2]int64)(a[6:8])).Add(archsimd.LoadInt64x2Array((*[2]int64)(dl[6:8]))).Add(mVec)
		v0.StoreArray((*[2]int64)(d[0:2]))
		v1.StoreArray((*[2]int64)(d[2:4]))
		v2.StoreArray((*[2]int64)(d[4:6]))
		v3.StoreArray((*[2]int64)(d[6:8]))
	}
	for ; i+4 <= n; i += 4 {
		a := (*[4]int64)(colA[i : i+4])
		dl := (*[4]int64)(delta[i : i+4])
		d := (*[4]int64)(dst[i : i+4])
		v0 := archsimd.LoadInt64x2Array((*[2]int64)(a[0:2])).Add(archsimd.LoadInt64x2Array((*[2]int64)(dl[0:2]))).Add(mVec)
		v1 := archsimd.LoadInt64x2Array((*[2]int64)(a[2:4])).Add(archsimd.LoadInt64x2Array((*[2]int64)(dl[2:4]))).Add(mVec)
		v0.StoreArray((*[2]int64)(d[0:2]))
		v1.StoreArray((*[2]int64)(d[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = colA[i] + delta[i] + minDelta
	}
}
