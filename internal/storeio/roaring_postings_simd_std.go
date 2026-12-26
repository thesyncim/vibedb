//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package storeio

func rpBitmapPopCount(b []byte) int           { return rpBitmapPopCountScalar(b) }
func rpBitmapAndCount(a, b []byte) int        { return rpBitmapAndCountScalar(a, b) }
func rpBitmapAndInto(dst, a, b []byte) int    { return rpBitmapAndIntoScalar(dst, a, b) }
func rpBitmapOrInto(dst, a, b []byte) int     { return rpBitmapOrIntoScalar(dst, a, b) }
func rpBitmapAndNotInto(dst, a, b []byte) int { return rpBitmapAndNotIntoScalar(dst, a, b) }
func rpArrayContainsU16(data []byte, n int, x uint16) bool {
	return rpArrayContainsBinaryU16(data, n, x)
}
func rpArrayAndCountU16(a []byte, nA int, b []byte, nB int) int {
	return rpArrayAndCountScalar(a, nA, b, nB)
}
func rpArrayAndU16Into(dst []uint16, a []byte, nA int, b []byte, nB int) []uint16 {
	return rpArrayAndU16IntoScalar(dst, a, nA, b, nB)
}
func rpBitmapAndAndNotInto(dstAnd, dstAndNot, a, b []byte) (int, int) {
	return rpBitmapAndAndNotIntoScalar(dstAnd, dstAndNot, a, b)
}
