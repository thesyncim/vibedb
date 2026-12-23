//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package hnsw

func rabitqFastScan4Impl(codes4, planes []uint64, words int, out *[4]uint32) {
	rabitqFastScan4Scalar(codes4, planes, words, out)
}

func rabitqLUTScan16Impl(blk, lut []byte, byteGroups int, out *[16]uint32) {
	rabitqLUTScan16Scalar(blk, lut, byteGroups, out)
}
