package pgdump

import (
	"encoding/binary"
	"math/bits"
)

const (
	swarOnes  uint64 = 0x0101010101010101
	swarHighs uint64 = 0x8080808080808080
)

func swarHasByte(w, pattern uint64) uint64 {
	x := w ^ pattern
	return (x - swarOnes) &^ x & swarHighs
}

func findTabOrSlashScalar(b []byte) (int, bool) {
	n := len(b)
	i := 0
	const (
		tabs    uint64 = 0x0909090909090909
		slashes uint64 = 0x5c5c5c5c5c5c5c5c
	)
	for n-i >= 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		if m := swarHasByte(w, tabs) | swarHasByte(w, slashes); m != 0 {
			pos := i + (bits.TrailingZeros64(m) >> 3)
			return pos, b[pos] == '\\'
		}
		i += 8
	}
	for ; i < n; i++ {
		c := b[i]
		if c == '\t' {
			return i, false
		}
		if c == '\\' {
			return i, true
		}
	}
	return -1, false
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
		w := binary.LittleEndian.Uint64(b[i:])
		hasCtrl := (w - ctrls) &^ w & swarHighs
		if m := hasCtrl | swarHasByte(w, quotes) | swarHasByte(w, slashes); m != 0 {
			pos := i + (bits.TrailingZeros64(m) >> 3)
			if c := b[pos]; c < 0x20 || c == '"' || c == '\\' {
				return pos
			}
			// False positive from high-bit byte borrow; fall back to exact byte check in this word.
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
		quotes  uint64 = 0x2727272727272727
		slashes uint64 = 0x5c5c5c5c5c5c5c5c
	)
	for n-i >= 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		if m := swarHasByte(w, quotes) | swarHasByte(w, slashes); m != 0 {
			return i + (bits.TrailingZeros64(m) >> 3)
		}
		i += 8
	}
	for ; i < n; i++ {
		if c := b[i]; c == '\'' || c == '\\' {
			return i
		}
	}
	return -1
}

func findCommentSpecialScalar(b []byte) int {
	n := len(b)
	i := 0
	const (
		slashes uint64 = 0x2f2f2f2f2f2f2f2f
		stars   uint64 = 0x2a2a2a2a2a2a2a2a
	)
	for n-i >= 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		if m := swarHasByte(w, slashes) | swarHasByte(w, stars); m != 0 {
			return i + (bits.TrailingZeros64(m) >> 3)
		}
		i += 8
	}
	for ; i < n; i++ {
		if c := b[i]; c == '/' || c == '*' {
			return i
		}
	}
	return -1
}

func isSQLNormalSpecial(c byte) bool {
	return c <= ' ' || c == ';' || c == '-' || c == '/' || c == '\'' || c == '"' || c == '$' || (c|0x20) == 'e'
}

func findSQLNormalSpecialScalar(b []byte) int {
	for i, c := range b {
		if isSQLNormalSpecial(c) {
			return i
		}
	}
	return -1
}

func findTabOrSlash(b []byte) (int, bool) { return findTabOrSlashImpl(b) }
func findJSONEscape(b []byte) int         { return findJSONEscapeImpl(b) }
func findQuoteOrSlash(b []byte) int       { return findQuoteOrSlashImpl(b) }
func findCommentSpecial(b []byte) int     { return findCommentSpecialImpl(b) }
func findSQLNormalSpecial(b []byte) int   { return findSQLNormalSpecialImpl(b) }
