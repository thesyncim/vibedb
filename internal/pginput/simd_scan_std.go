//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package pginput

import "github.com/thesyncim/vibedb/internal/textscan"

func allBits01(s string) bool              { return allBits01Scalar(s) }
func allHexASCII(s string) bool            { return allHexASCIIScalar(s) }
func findQuoteOrSlash(s string) int        { return textscan.FindEither([]byte(s), '"', '\\') }
func findJSONBOutsideSpecial(s string) int { return findJSONBOutsideSpecialScalar(s) }

func foldHex(out []byte, s string) bool   { return foldHexScalar(out, s) }
func expandHex([]byte, string) (int, int) { return 0, 0 }
