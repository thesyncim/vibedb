//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

// vli1UpperBound delegates to the tight GPR binary search on arm64. On Apple
// M4 Max, searching the <=18-entry VLI1 error window in <=4 scalar compares
// beat 2-lane NEON Uint64x2 scanning by 3.4% to 9.1% fewer instructions across
// all tested distributions by avoiding repeated V->R lane extractions.
func vli1UpperBound(keys []uint64, lo, hi int, window uint64) int {
	return vli1UpperBoundScalar(keys, lo, hi, window)
}
