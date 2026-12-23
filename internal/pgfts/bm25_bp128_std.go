//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package pgfts

func bp128Unpack128Impl(src []byte, bw uint8, dst *[bp128BlockDocs]uint32) {
	bp128Unpack128Scalar(src, bw, dst)
}
