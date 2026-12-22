//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package storeio

var (
	countStructuralRangeU32Impl = countStructuralRangeU32Scalar
	fsstNextEscapeImpl          = fsstNextEscapeScalar
)

func fsstNextEscapeScalar(src []byte) int {
	for i, b := range src {
		if b == fsstEscapeCode {
			return i
		}
	}
	return len(src)
}
