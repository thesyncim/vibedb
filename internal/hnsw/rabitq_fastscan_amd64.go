//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package hnsw

func rabitqFastScan4Impl(codes4, planes []uint64, words int, out *[4]uint32) {
	rabitqFastScan4Scalar(codes4, planes, words, out)
}
