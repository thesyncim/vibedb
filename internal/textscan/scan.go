// Package textscan provides read-only byte scanners and ASCII primitives for
// SQL, COPY and JSON parsing. Scanners return the first matching offset or -1.
package textscan

import (
	"encoding/binary"
	"math/bits"
)

const (
	swarOnes  uint64 = 0x0101010101010101
	swarHighs uint64 = 0x8080808080808080
)

// HasByteMask flags bytes equal to the corresponding pattern byte. The
// lowest matching lane is exact. A borrow may also flag later lanes.
func HasByteMask(w, pattern uint64) uint64 {
	x := w ^ pattern
	return (x - swarOnes) &^ x & swarHighs
}

// For ASCII delimiters XOR leaves the high bit of each lane unchanged.
// Both comparisons can therefore share the same high-bit filter.
func eitherASCIIMask(w, a, b uint64) uint64 {
	return (((w ^ a) - swarOnes) | ((w ^ b) - swarOnes)) &^ w & swarHighs
}

func findJSONEscapeScalar(b []byte) int {
	const (
		quotes  uint64 = 0x2222222222222222
		slashes uint64 = 0x5c5c5c5c5c5c5c5c
		ctrls   uint64 = 0x2020202020202020
	)
	n := len(b)
	for len(b) >= 8 {
		w := binary.LittleEndian.Uint64(b)
		// The first borrow can only come from a control byte, so the
		// lowest matching lane is exact even when later lanes borrow.
		hasCtrl := (w - ctrls) &^ w & swarHighs
		if m := hasCtrl | eitherASCIIMask(w, quotes, slashes); m != 0 {
			return n - len(b) + (bits.TrailingZeros64(m) >> 3)
		}
		b = b[8:]
	}
	for i, c := range b {
		if c < 0x20 || c == '"' || c == '\\' {
			return n - len(b) + i
		}
	}
	return -1
}

// FindEitherScalar finds the first occurrence of first or second using word loads.
// String-backed SIMD scanners also use it for their short tails.
func FindEitherScalar(b []byte, first, second byte) int {
	n := len(b)
	if first|second < 0x80 {
		maskA := uint64(first) * swarOnes
		maskB := uint64(second) * swarOnes
		for len(b) >= 32 {
			w0 := binary.LittleEndian.Uint64(b)
			w1 := binary.LittleEndian.Uint64(b[8:])
			w2 := binary.LittleEndian.Uint64(b[16:])
			w3 := binary.LittleEndian.Uint64(b[24:])
			m0 := eitherASCIIMask(w0, maskA, maskB)
			m1 := eitherASCIIMask(w1, maskA, maskB)
			m2 := eitherASCIIMask(w2, maskA, maskB)
			m3 := eitherASCIIMask(w3, maskA, maskB)
			if m0|m1|m2|m3 != 0 {
				if m0 != 0 {
					return n - len(b) + (bits.TrailingZeros64(m0) >> 3)
				}
				if m1 != 0 {
					return n - len(b) + 8 + (bits.TrailingZeros64(m1) >> 3)
				}
				if m2 != 0 {
					return n - len(b) + 16 + (bits.TrailingZeros64(m2) >> 3)
				}
				return n - len(b) + 24 + (bits.TrailingZeros64(m3) >> 3)
			}
			b = b[32:]
		}
		for len(b) >= 8 {
			w := binary.LittleEndian.Uint64(b)
			if m := eitherASCIIMask(w, maskA, maskB); m != 0 {
				return n - len(b) + (bits.TrailingZeros64(m) >> 3)
			}
			b = b[8:]
		}
	}
	for i, c := range b {
		if c == first || c == second {
			return n - len(b) + i
		}
	}
	return -1
}

func findNonASCIIScalar(b []byte) int {
	n := len(b)
	for len(b) >= 8 {
		if m := binary.LittleEndian.Uint64(b) & swarHighs; m != 0 {
			return n - len(b) + (bits.TrailingZeros64(m) >> 3)
		}
		b = b[8:]
	}
	for i, c := range b {
		if c >= 0x80 {
			return n - len(b) + i
		}
	}
	return -1
}
