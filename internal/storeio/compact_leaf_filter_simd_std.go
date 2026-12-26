//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package storeio

func sumMinMaxPacked8SIMD(data []byte, count int) (sum uint64, mn, mx uint64) {
	return sumMinMaxPacked8Scalar(data, count)
}

func sumMinMaxPacked16SIMD(data []byte, count int) (sum uint64, mn, mx uint64) {
	return sumMinMaxPacked16Scalar(data, count)
}

func sumMinMaxPacked32SIMD(data []byte, count int) (sum uint64, mn, mx uint64) {
	return sumMinMaxPacked32Scalar(data, count)
}

func popcountBytesSIMD(data []byte) uint64 {
	return popcountBytesScalar(data)
}
