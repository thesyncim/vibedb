//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package sql

// simdLexEnabled reports whether vectorized scanning is compiled in.
const simdLexEnabled = false

func skipSpaceSIMD(src string, i int) int {
	for i < len(src) && byteClass[src[i]] == spaceByte {
		i++
	}
	return i
}

func scanIdentSIMD(src string, i int) int {
	for i < len(src) && isIdentPart(src[i]) {
		i++
	}
	return i
}

func scanDigitsSIMD(src string, i int) int {
	for i < len(src) && isDigit(src[i]) {
		i++
	}
	return i
}
