//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package storeio

func bwv1CountDispatch(banks *[8][]byte, firstDiff, count int, op BWV1Op, loB, hiB [8]byte) (int, int) {
	return bwv1CountScalar(banks, firstDiff, count, op, loB, hiB)
}

func bwv1FilterDispatch(dst []uint32, banks *[8][]byte, firstDiff, count int, op BWV1Op, loB, hiB [8]byte) ([]uint32, int) {
	return bwv1FilterScalar(dst, banks, firstDiff, count, op, loB, hiB)
}
