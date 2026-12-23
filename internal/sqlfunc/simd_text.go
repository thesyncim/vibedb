package sqlfunc

import "math/bits"

const (
	swarOnes  uint64 = 0x0101010101010101
	swarHighs uint64 = 0x8080808080808080
)

func loadU64LE(b []byte, i int) uint64 {
	return uint64(b[i]) | uint64(b[i+1])<<8 | uint64(b[i+2])<<16 | uint64(b[i+3])<<24 |
		uint64(b[i+4])<<32 | uint64(b[i+5])<<40 | uint64(b[i+6])<<48 | uint64(b[i+7])<<56
}

func swarHasByte(w, pattern uint64) uint64 {
	x := w ^ pattern
	return (x - swarOnes) &^ x & swarHighs
}

func findJSONEscapeScalar(b []byte) int {
	n := len(b)
	i := 0
	const (
		quotes  uint64 = 0x2222222222222222
		slashes uint64 = 0x5c5c5c5c5c5c5c5c
		ctrls   uint64 = 0x2020202020202020
	)
	for n-i >= 8 {
		w := loadU64LE(b, i)
		hasCtrl := (w - ctrls) &^ w & swarHighs
		if m := hasCtrl | swarHasByte(w, quotes) | swarHasByte(w, slashes); m != 0 {
			pos := i + (bits.TrailingZeros64(m) >> 3)
			if c := b[pos]; c < 0x20 || c == '"' || c == '\\' {
				return pos
			}
			limit := min(i+8, n)
			for j := pos + 1; j < limit; j++ {
				if c := b[j]; c < 0x20 || c == '"' || c == '\\' {
					return j
				}
			}
		}
		i += 8
	}
	for ; i < n; i++ {
		if c := b[i]; c < 0x20 || c == '"' || c == '\\' {
			return i
		}
	}
	return -1
}

func findQuoteOrSlashScalar(b []byte) int {
	n := len(b)
	i := 0
	const (
		quotes  uint64 = 0x2222222222222222
		slashes uint64 = 0x5c5c5c5c5c5c5c5c
	)
	for n-i >= 8 {
		w := loadU64LE(b, i)
		if m := swarHasByte(w, quotes) | swarHasByte(w, slashes); m != 0 {
			return i + (bits.TrailingZeros64(m) >> 3)
		}
		i += 8
	}
	for ; i < n; i++ {
		if c := b[i]; c == '"' || c == '\\' {
			return i
		}
	}
	return -1
}

func findNonASCIIScalar(b []byte) int {
	n := len(b)
	i := 0
	for n-i >= 8 {
		if m := loadU64LE(b, i) & swarHighs; m != 0 {
			return i + (bits.TrailingZeros64(m) >> 3)
		}
		i += 8
	}
	for ; i < n; i++ {
		if b[i] >= 0x80 {
			return i
		}
	}
	return -1
}

func findJSONEscape(b []byte) int   { return findJSONEscapeImpl(b) }
func findQuoteOrSlash(b []byte) int { return findQuoteOrSlashImpl(b) }
func findNonASCII(b []byte) int     { return findNonASCIIImpl(b) }
