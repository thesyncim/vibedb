//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package graphwalk

func containsWide(ids []byte, target uint32) bool { return containsScalar(ids, target) }
func skipWeights(data []byte, bound int64, stride int) int {
	return skipWeightsScalar(data, bound, stride)
}
