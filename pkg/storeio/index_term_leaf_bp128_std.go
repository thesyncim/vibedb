//go:build !goexperiment.simd || (!arm64 && !amd64)

package storeio

func bp128Unpack8Impl(src []byte, dst []uint32) {
	bp128Unpack8Scalar(src, dst)
}

func bp128Unpack16Impl(src []byte, dst []uint32) {
	bp128Unpack16Scalar(src, dst)
}

func bp128Unpack32Impl(src []byte, dst []uint32) {
	bp128Unpack32Scalar(src, dst)
}
