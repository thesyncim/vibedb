//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package sql

import "math/bits"

// simdLexEnabled reports whether vectorized/SWAR scanning is compiled in.
const simdLexEnabled = true

const (
	swarLo64 uint64 = 0x0101010101010101
	swarHi64 uint64 = 0x8080808080808080
	swar7F64 uint64 = 0x7f7f7f7f7f7f7f7f
)

func loadU64LE(src string, i int) uint64 {
	b := src[i : i+8]
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
		uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56
}

func skipSpaceSIMD(src string, i int) int {
	n := len(src)
	for n-i >= 8 {
		w := loadU64LE(src, i)
		m := w & swar7F64
		xw := w ^ (' ' * swarLo64)
		isSpace := ^(((xw & swar7F64) + swar7F64) | xw)
		inCtrl := (m + (128-0x09)*swarLo64) &^ (m + (127-0x0d)*swarLo64) &^ w
		nonSpace := ^(isSpace | inCtrl) & swarHi64
		if nonSpace != 0 {
			return i + bits.TrailingZeros64(nonSpace)/8
		}
		i += 8
	}
	for i < n && byteClass[src[i]] == spaceByte {
		i++
	}
	return i
}

func scanIdentSIMD(src string, i int) int {
	n := len(src)
	for n-i >= 8 {
		w := loadU64LE(src, i)
		m := w & swar7F64
		lower := m | 0x2020202020202020
		isAlpha := (lower + (128-'a')*swarLo64) &^ (lower + (127-'z')*swarLo64)
		isDig := (m + (128-'0')*swarLo64) &^ (m + (127-'9')*swarLo64)
		xu := m ^ ('_' * swarLo64)
		isUnder := ^((xu + swar7F64) | xu)
		nonID := ^(isAlpha | isDig | isUnder | w) & swarHi64
		if nonID != 0 {
			return i + bits.TrailingZeros64(nonID)/8
		}
		i += 8
	}
	for i < n && isIdentPart(src[i]) {
		i++
	}
	return i
}

func scanDigitsSIMD(src string, i int) int {
	n := len(src)
	for n-i >= 8 {
		w := loadU64LE(src, i)
		m := w & swar7F64
		isDig := (m + (128-'0')*swarLo64) &^ (m + (127-'9')*swarLo64) &^ w
		nonDig := ^isDig & swarHi64
		if nonDig != 0 {
			return i + bits.TrailingZeros64(nonDig)/8
		}
		i += 8
	}
	for i < n && isDigit(src[i]) {
		i++
	}
	return i
}
