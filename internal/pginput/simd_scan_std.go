//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package pginput

var (
	allBits01Impl               = allBits01Scalar
	allHexASCIIImpl             = allHexASCIIScalar
	findQuoteOrSlashImpl        = findQuoteOrSlashScalar
	findJSONBOutsideSpecialImpl = findJSONBOutsideSpecialScalar
)
