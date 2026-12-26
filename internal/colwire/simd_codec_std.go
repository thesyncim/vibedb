//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package colwire

func bitpackEncodeU64Impl(out []byte, vals []uint64, bw uint8) bool {
	return bitpackEncodeU64Scalar(out, vals, bw)
}
func bitpackDecodeU64Impl(dst []uint64, src []byte, bw uint8) {
	bitpackDecodeU64Scalar(dst, src, bw)
}
func bitpackDecodeU32Impl(dst []uint32, src []byte, bw uint8) {
	bitpackDecodeU32Scalar(dst, src, bw)
}
func findJSONEscapeImpl(b []byte) int     { return findJSONEscapeScalar(b) }
func bitmapAndNotImpl(dst, a, b []uint64) { bitmapAndNotScalar(dst, a, b) }
func bitmapFilterIndicesImpl(out []uint32, bm []uint64, n int) []uint32 {
	return bitmapFilterIndicesScalar(out, bm, n)
}
func popCountBitsImpl(bm []uint64) int { return popCountBitsScalar(bm) }
