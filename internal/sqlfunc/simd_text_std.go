//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package sqlfunc

func findJSONEscape(b []byte) int   { return findJSONEscapeScalar(b) }
func findQuoteOrSlash(b []byte) int { return findQuoteOrSlashScalar(b) }
func findNonASCII(b []byte) int     { return findNonASCIIScalar(b) }
