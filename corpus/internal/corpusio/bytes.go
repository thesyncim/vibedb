// Package corpusio implements shared operations on immutable corpus files.
package corpusio

import (
	"bytes"
	"encoding/binary"
	"math/bits"
)

// CompareBytesString compares a borrowed key with a string in byte order.
func CompareBytesString(b []byte, s string) int {
	if string(b) < s {
		return -1
	}
	if string(b) > s {
		return 1
	}
	return 0
}

// IsAllZero checks reserved fields and alignment padding without allocating.
func IsAllZero(b []byte) bool {
	for len(b) >= 32 {
		if binary.LittleEndian.Uint64(b)|binary.LittleEndian.Uint64(b[8:])|
			binary.LittleEndian.Uint64(b[16:])|binary.LittleEndian.Uint64(b[24:]) != 0 {
			return false
		}
		b = b[32:]
	}
	for len(b) >= 8 {
		if binary.LittleEndian.Uint64(b) != 0 {
			return false
		}
		b = b[8:]
	}
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// CheckedMulAdd64 computes base + a*b in uint64, reporting false on overflow.
func CheckedMulAdd64(base, a, b uint64) (uint64, bool) {
	hi, prod := bits.Mul64(a, b)
	if hi != 0 {
		return 0, false
	}
	sum, carry := bits.Add64(base, prod, 0)
	if carry != 0 {
		return 0, false
	}
	return sum, true
}

// LookupTerm searches a validated dictionary of fixed-width entries. The
// first eight bytes of each entry are a little-endian offset and length in
// blob. Callers hold the mapping pinned for the duration of the search.
func LookupTerm(dict, blob, term []byte, count, stride uint32) (uint32, bool) {
	if len(term) == 0 {
		return 0, false
	}
	lo, hi := uint32(0), count
	for lo < hi {
		mid := lo + (hi-lo)/2
		if string(termAt(dict, blob, mid, stride)) < string(term) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == count || !bytes.Equal(termAt(dict, blob, lo, stride), term) {
		return 0, false
	}
	return lo, true
}

func termAt(dict, blob []byte, idx, stride uint32) []byte {
	entry := dict[int(idx)*int(stride):]
	off := int(binary.LittleEndian.Uint32(entry[:4]))
	size := int(binary.LittleEndian.Uint32(entry[4:8]))
	return blob[off : off+size]
}
