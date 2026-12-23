package pginput

import "math/bits"

const (
	swarOnes  uint64 = 0x0101010101010101
	swarHighs uint64 = 0x8080808080808080
)

func swarHasByte(w, pattern uint64) uint64 {
	x := w ^ pattern
	return (x - swarOnes) &^ x & swarHighs
}

func loadU64LE(s string, i int) uint64 {
	return uint64(s[i]) | uint64(s[i+1])<<8 | uint64(s[i+2])<<16 | uint64(s[i+3])<<24 |
		uint64(s[i+4])<<32 | uint64(s[i+5])<<40 | uint64(s[i+6])<<48 | uint64(s[i+7])<<56
}

func allBits01Scalar(s string) bool {
	n := len(s)
	i := 0
	for n-i >= 8 {
		if (loadU64LE(s, i) & 0xfefefefefefefefe) != 0x3030303030303030 {
			return false
		}
		i += 8
	}
	for ; i < n; i++ {
		if s[i]-'0' > 1 {
			return false
		}
	}
	return true
}

func allHexASCIIScalar(s string) bool {
	for i := 0; i < len(s); i++ {
		if hexValue[s[i]] == 0 {
			return false
		}
	}
	return true
}

func findQuoteOrSlashScalar(s string) int {
	n := len(s)
	i := 0
	const (
		quotes  uint64 = 0x2222222222222222
		slashes uint64 = 0x5c5c5c5c5c5c5c5c
	)
	for n-i >= 8 {
		w := loadU64LE(s, i)
		if m := swarHasByte(w, quotes) | swarHasByte(w, slashes); m != 0 {
			return i + (bits.TrailingZeros64(m) >> 3)
		}
		i += 8
	}
	for ; i < n; i++ {
		if c := s[i]; c == '"' || c == '\\' {
			return i
		}
	}
	return -1
}

func findJSONBOutsideSpecialScalar(s string) int {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c == '"' || c == '-' || c-'0' <= 9 {
			return i
		}
	}
	return -1
}

func allBits01(s string) bool              { return allBits01Impl(s) }
func allHexASCII(s string) bool            { return allHexASCIIImpl(s) }
func findQuoteOrSlash(s string) int        { return findQuoteOrSlashImpl(s) }
func findJSONBOutsideSpecial(s string) int { return findJSONBOutsideSpecialImpl(s) }
