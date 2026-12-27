//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package textscan

func FindJSONEscape(b []byte) int                 { return findJSONEscapeScalar(b) }
func FindEither(b []byte, first, second byte) int { return FindEitherScalar(b, first, second) }
func FindNonASCII(b []byte) int                   { return findNonASCIIScalar(b) }
