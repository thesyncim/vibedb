//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package storeio

func vli1UpperBound(keys []uint64, lo, hi int, window uint64) int {
	return vli1UpperBoundScalar(keys, lo, hi, window)
}
