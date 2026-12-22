//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package query

func swissMatchH2(ctrl *[16]byte, h2 byte) uint16 {
	return swissMatchH2SWAR(ctrl, h2)
}

func swissMatchEmpty(ctrl *[16]byte) uint16 {
	return swissMatchEmptySWAR(ctrl)
}
