//go:build !(go1.27 && !go1.28 && goexperiment.simd && arm64)

package storeio

func vcc2WidenU8ToU16Impl(dst []uint16, src []byte) {
	vcc2WidenU8ToU16Scalar(dst, src)
}

func vcc2CopyU16LEImpl(dst []uint16, src []byte) {
	vcc2CopyU16LEScalar(dst, src)
}
