package storeio

import (
	"github.com/thesyncim/vibedb/internal/crc32c"
	"math/bits"
)

// Castagnoli reflected CRC32C generator polynomial (x^32 + ... + 1).
const crc32cCastagnoliPoly uint32 = 0x82F63B78

// crc32cShiftMat[k] is the 32x32 GF(2) matrix representing appending 2^k zero
// bytes to an un-inverted Castagnoli CRC32C state (k = 0..31 covers up to 2^32-1
// trailing zero bytes). Stored column-major: col j holds M * (1 << j).
// Total static footprint is 4 KiB (fits in L1 data cache).
var crc32cShiftMat [32][32]uint32

var crc32cCastagnoliTable = crc32c.Table

func init() {
	// Build base matrix for appending 1 zero byte (8 zero-bit shifts).
	var base [32]uint32
	for j := range 32 {
		r := uint32(1) << uint(j)
		for range 8 {
			if r&1 != 0 {
				r = (r >> 1) ^ crc32cCastagnoliPoly
			} else {
				r >>= 1
			}
		}
		base[j] = r
	}
	crc32cShiftMat[0] = base
	for k := 1; k < len(crc32cShiftMat); k++ {
		crc32cShiftMat[k] = gf2MatSquare(crc32cShiftMat[k-1])
	}
}

func gf2MatVec(mat [32]uint32, v uint32) uint32 {
	var out uint32
	for v != 0 {
		out ^= mat[bits.TrailingZeros32(v)]
		v &= v - 1
	}
	return out
}

func gf2MatSquare(mat [32]uint32) [32]uint32 {
	var sq [32]uint32
	for j := range 32 {
		sq[j] = gf2MatVec(mat, mat[j])
	}
	return sq
}

// CRC32CPatchBytes returns the updated Castagnoli CRC32C checksum when a
// contiguous span oldSlice inside a message is replaced with same-length
// newSlice, with tailZeroBytes bytes following the end of the span.
//
// Exploits GF(2) linearity of CRC32C: the initial/final 0xFFFFFFFF inversions
// cancel out in oldCRC ^ newCRC, so only len(oldSlice) bytes plus O(log tail)
// matrix-vector steps are evaluated. Performs 0 B/op and 0 allocs/op.
//
// Panics if len(oldSlice) != len(newSlice) or tailZeroBytes < 0.
func CRC32CPatchBytes(oldCRC uint32, oldSlice, newSlice []byte, tailZeroBytes int) uint32 {
	if len(oldSlice) != len(newSlice) || tailZeroBytes < 0 {
		panic("storeio: CRC32CPatchBytes length mismatch or negative tail")
	}
	if len(oldSlice) == 0 {
		return oldCRC
	}
	// Compute raw un-inverted CRC32C of (oldSlice ^ newSlice) starting from state 0
	// directly via the Castagnoli table (no stack slice, zero escape, zero allocs).
	var diff uint32
	for i := range len(oldSlice) {
		b := oldSlice[i] ^ newSlice[i]
		diff = (diff >> 8) ^ crc32cCastagnoliTable[byte(diff)^b]
	}
	if diff == 0 {
		return oldCRC
	}
	tail := uint64(tailZeroBytes)
	for tail != 0 {
		k := bits.TrailingZeros64(tail)
		if k >= len(crc32cShiftMat) {
			break
		}
		diff = gf2MatVec(crc32cShiftMat[k], diff)
		tail &= tail - 1
	}
	return oldCRC ^ diff
}
