//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package trgm

func intersectCountImpl(a, b []uint32) int {
	return intersectSortedUint32CountScalar(a, b)
}

func intersectIntoImpl(dst, a, b []uint32) []uint32 {
	return intersectSortedUint32IntoScalar(dst, a, b)
}

func intersectIntoAppendImpl(dst, a, b []uint32) []uint32 {
	return intersectSortedUint32AppendScalar(dst, a, b)
}

func encodeBP128Impl(dst []byte, slots *[BP128BlockSize]uint32) (uint8, []byte) {
	return encodeBP128BlockScalar(dst, slots)
}

func decodeBP128Impl(dst *[BP128BlockSize]uint32, src []byte, firstSlot uint32, bitWidth uint8) {
	decodeBP128BlockScalar(dst, src, firstSlot, bitWidth)
}
