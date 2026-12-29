//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package jsonb

func scanStringPlainLong(s []byte, i int) int { return scanStringPlainScalar(s, i) }
func scanEscapeLong(s []byte, i int) int      { return scanEscapeScalar(s, i) }
func validStringLong(s []byte) bool           { return validStringScalar(s) }
func skipSpaceLong(s []byte, i int) int       { return skipSpaceScalar(s, i) }
