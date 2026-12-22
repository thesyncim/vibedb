//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package hnsw

func rabitqDot4Impl(code, planes []uint64, words int) uint32 {
	return rabitqDot4Scalar(code, planes, words)
}
