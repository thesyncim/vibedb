//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import (
	"math/bits"
	"simd/archsimd"
)

var vli1UseAVX2 = archsimd.X86.AVX2()

// vli1UpperBound scans small bounded VLI1 verification windows four uint64
// lanes at a time using AVX2 when available, falling back to binary search for
// wider ranges.
func vli1UpperBound(keys []uint64, lo, hi int, window uint64) int {
	n := hi - lo + 1
	if !vli1UseAVX2 || n > 18 || n < 4 {
		return vli1UpperBoundScalar(keys, lo, hi, window)
	}
	win := archsimd.BroadcastUint64x4(window)
	i := lo
	for ; i+3 <= hi; i += 4 {
		if mask := archsimd.LoadUint64x4(keys[i:]).Greater(win).ToBits(); mask != 0 {
			archsimd.ClearAVXUpperBits()
			return i + bits.TrailingZeros8(mask)
		}
	}
	for ; i <= hi; i++ {
		if keys[i] > window {
			archsimd.ClearAVXUpperBits()
			return i
		}
	}
	archsimd.ClearAVXUpperBits()
	return hi + 1
}
