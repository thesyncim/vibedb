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

func loadU32LE(s string, i int) uint32 {
	return uint32(s[i]) | uint32(s[i+1])<<8 | uint32(s[i+2])<<16 | uint32(s[i+3])<<24
}

func loadU64LE(s string, i int) uint64 {
	return uint64(s[i]) | uint64(s[i+1])<<8 | uint64(s[i+2])<<16 | uint64(s[i+3])<<24 |
		uint64(s[i+4])<<32 | uint64(s[i+5])<<40 | uint64(s[i+6])<<48 | uint64(s[i+7])<<56
}

// swarDigitMask sets bit 7 of each byte lane that is an ASCII digit ('0'..'9').
// Masking to 0x7f prevents cross-lane carries for bytes >= 0x80.
func swarDigitMask(w uint64) uint64 {
	lo := w & 0x7f7f7f7f7f7f7f7f
	return (lo + 0x5050505050505050) &^ (lo + 0x4646464646464646) &^ w & swarHighs
}

// swarAllDigits8 reports whether all 8 bytes of w are ASCII digits '0'..'9'.
// Exact for all byte values 0..255 because &^ w forces bit 7 to 0 for any byte >= 0x80.
func swarAllDigits8(w uint64) bool {
	d := ((w + 0x5050505050505050) &^ (w + 0x4646464646464646)) &^ w
	return d&swarHighs == swarHighs
}

// swarParse8Digits parses 8 little-endian ASCII digits into [0, 99999999].
func swarParse8Digits(w uint64) (uint64, bool) {
	if !swarAllDigits8(w) {
		return 0, false
	}
	v := w - 0x3030303030303030
	v = (v*10 + (v >> 8)) & 0x00ff00ff00ff00ff
	v = (v*100 + (v >> 16)) & 0x0000ffff0000ffff
	v = (v*10000 + (v >> 32)) & 0x00000000ffffffff
	return v, true
}

// swarParse4Digits parses 4 little-endian ASCII digits into [0, 9999].
func swarParse4Digits(w uint32) (int, bool) {
	d := ((w + 0x50505050) &^ (w + 0x46464646)) &^ w
	if d&0x80808080 != 0x80808080 {
		return -1, false
	}
	v := w - 0x30303030
	v = (v*10 + (v >> 8)) & 0x00ff00ff
	v = (v*100 + (v >> 16)) & 0x0000ffff
	return int(v), true
}

// swarHexValidMask has bit 7 set in every byte lane that is an ASCII hex digit.
// Exact when AND-reduced across words and tested against swarHighs because &^ w
// forces bit 7 to 0 for any byte >= 0x80, preventing false passes from carries.
func swarHexValidMask(w uint64) uint64 {
	d := (w + 0x5050505050505050) &^ (w + 0x4646464646464646)
	u := w | 0x2020202020202020
	a := (u + 0x1f1f1f1f1f1f1f1f) &^ (u + 0x1919191919191919)
	return (d | a) &^ w
}

func allBits01Scalar(s string) bool {
	n := len(s)
	i := 0
	for n-i >= 32 {
		m := ((loadU64LE(s, i) & 0xfefefefefefefefe) ^ 0x3030303030303030) |
			((loadU64LE(s, i+8) & 0xfefefefefefefefe) ^ 0x3030303030303030) |
			((loadU64LE(s, i+16) & 0xfefefefefefefefe) ^ 0x3030303030303030) |
			((loadU64LE(s, i+24) & 0xfefefefefefefefe) ^ 0x3030303030303030)
		if m != 0 {
			return false
		}
		i += 32
	}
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
	n := len(s)
	i := 0
	for n-i >= 32 {
		m := swarHexValidMask(loadU64LE(s, i)) &
			swarHexValidMask(loadU64LE(s, i+8)) &
			swarHexValidMask(loadU64LE(s, i+16)) &
			swarHexValidMask(loadU64LE(s, i+24))
		if m&swarHighs != swarHighs {
			return false
		}
		i += 32
	}
	for n-i >= 8 {
		if swarHexValidMask(loadU64LE(s, i))&swarHighs != swarHighs {
			return false
		}
		i += 8
	}
	for ; i < n; i++ {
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
	for n-i >= 32 {
		w0 := loadU64LE(s, i)
		w1 := loadU64LE(s, i+8)
		w2 := loadU64LE(s, i+16)
		w3 := loadU64LE(s, i+24)
		m0 := swarHasByte(w0, quotes) | swarHasByte(w0, slashes)
		m1 := swarHasByte(w1, quotes) | swarHasByte(w1, slashes)
		m2 := swarHasByte(w2, quotes) | swarHasByte(w2, slashes)
		m3 := swarHasByte(w3, quotes) | swarHasByte(w3, slashes)
		if m0|m1|m2|m3 != 0 {
			if m0 != 0 {
				return i + (bits.TrailingZeros64(m0) >> 3)
			}
			if m1 != 0 {
				return i + 8 + (bits.TrailingZeros64(m1) >> 3)
			}
			if m2 != 0 {
				return i + 16 + (bits.TrailingZeros64(m2) >> 3)
			}
			return i + 24 + (bits.TrailingZeros64(m3) >> 3)
		}
		i += 32
	}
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
	n := len(s)
	i := 0
	const (
		quotes uint64 = 0x2222222222222222
		dashes uint64 = 0x2d2d2d2d2d2d2d2d
	)
	for n-i >= 32 {
		w0 := loadU64LE(s, i)
		w1 := loadU64LE(s, i+8)
		w2 := loadU64LE(s, i+16)
		w3 := loadU64LE(s, i+24)
		m0 := swarHasByte(w0, quotes) | swarHasByte(w0, dashes) | swarDigitMask(w0)
		m1 := swarHasByte(w1, quotes) | swarHasByte(w1, dashes) | swarDigitMask(w1)
		m2 := swarHasByte(w2, quotes) | swarHasByte(w2, dashes) | swarDigitMask(w2)
		m3 := swarHasByte(w3, quotes) | swarHasByte(w3, dashes) | swarDigitMask(w3)
		if m0|m1|m2|m3 != 0 {
			if m0 != 0 {
				return i + (bits.TrailingZeros64(m0) >> 3)
			}
			if m1 != 0 {
				return i + 8 + (bits.TrailingZeros64(m1) >> 3)
			}
			if m2 != 0 {
				return i + 16 + (bits.TrailingZeros64(m2) >> 3)
			}
			return i + 24 + (bits.TrailingZeros64(m3) >> 3)
		}
		i += 32
	}
	for n-i >= 8 {
		w := loadU64LE(s, i)
		if m := swarHasByte(w, quotes) | swarHasByte(w, dashes) | swarDigitMask(w); m != 0 {
			return i + (bits.TrailingZeros64(m) >> 3)
		}
		i += 8
	}
	for ; i < n; i++ {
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
