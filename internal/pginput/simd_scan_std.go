//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package pginput

func allBits01(s string) bool              { return allBits01Scalar(s) }
func allHexASCII(s string) bool            { return allHexASCIIScalar(s) }
func findQuoteOrSlash(s string) int        { return findQuoteOrSlashScalar(s) }
func findJSONBOutsideSpecial(s string) int { return findJSONBOutsideSpecialScalar(s) }
