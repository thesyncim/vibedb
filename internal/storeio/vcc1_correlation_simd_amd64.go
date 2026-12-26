//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import "simd/archsimd"

var (
	vccAddConstImpl = vccAddConstScalar
	vccAddDeltaImpl = vccAddDeltaScalar
)

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	vccAddConstImpl = vccAddConstAVX2
	vccAddDeltaImpl = vccAddDeltaAVX2
}

// vccAddConstAVX2 computes dst[i] = colA[i] + offset using BCE-free AVX2 Int64x4.Add.
func vccAddConstAVX2(dst, colA []int64, offset int64) {
	n := len(colA)
	if n < 8 {
		vccAddConstScalar(dst, colA, offset)
		return
	}
	dst = dst[:n]
	colA = colA[:n]
	oVec := archsimd.BroadcastInt64x4(offset)
	i := 0
	for ; i+4 <= n; i += 4 {
		archsimd.LoadInt64x4Array((*[4]int64)(colA[i : i+4])).Add(oVec).StoreArray((*[4]int64)(dst[i : i+4]))
	}
	for ; i < n; i++ {
		dst[i] = colA[i] + offset
	}
	archsimd.ClearAVXUpperBits()
}

// vccAddDeltaAVX2 computes dst[i] = colA[i] + delta[i] + minDelta using BCE-free AVX2 Int64x4.Add.
func vccAddDeltaAVX2(dst, colA, delta []int64, minDelta int64) {
	n := len(colA)
	if n < 8 {
		vccAddDeltaScalar(dst, colA, delta, minDelta)
		return
	}
	dst = dst[:n]
	colA = colA[:n]
	delta = delta[:n]
	mVec := archsimd.BroadcastInt64x4(minDelta)
	i := 0
	for ; i+4 <= n; i += 4 {
		a := archsimd.LoadInt64x4Array((*[4]int64)(colA[i : i+4]))
		dl := archsimd.LoadInt64x4Array((*[4]int64)(delta[i : i+4]))
		a.Add(dl).Add(mVec).StoreArray((*[4]int64)(dst[i : i+4]))
	}
	for ; i < n; i++ {
		dst[i] = colA[i] + delta[i] + minDelta
	}
	archsimd.ClearAVXUpperBits()
}
