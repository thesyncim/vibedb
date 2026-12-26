//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package colwire

var (
	bitpackEncodeU64Impl    = bitpackEncodeU64Scalar
	bitpackDecodeU64Impl    = bitpackDecodeU64Scalar
	bitpackDecodeU32Impl    = bitpackDecodeU32Scalar
	findJSONEscapeImpl      = findJSONEscapeScalar
	bitmapAndNotImpl        = bitmapAndNotScalar
	bitmapFilterIndicesImpl = bitmapFilterIndicesScalar
	popCountBitsImpl        = popCountBitsScalar
)
