package query

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math/bits"
)

// colLoadBE64 loads up to 8 bytes starting at off packed into a big-endian uint64,
// zero-padded past the end of b. Keeping the 8-byte fast path separate lets
// callers inline it while delegating short tails to colLoadBE64Tail.
func colLoadBE64(b []byte, off int) uint64 {
	if off <= len(b)-8 {
		return binary.BigEndian.Uint64(b[off:])
	}
	return colLoadBE64Tail(b, off)
}

func colLoadBE64Tail(b []byte, off int) uint64 {
	if off >= len(b) {
		return 0
	}
	rem := b[off:]
	switch len(rem) {
	case 7:
		return uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40 | uint64(rem[3])<<32 |
			uint64(rem[4])<<24 | uint64(rem[5])<<16 | uint64(rem[6])<<8
	case 6:
		return uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40 | uint64(rem[3])<<32 |
			uint64(rem[4])<<24 | uint64(rem[5])<<16
	case 5:
		return uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40 | uint64(rem[3])<<32 |
			uint64(rem[4])<<24
	case 4:
		return uint64(binary.BigEndian.Uint32(rem)) << 32
	case 3:
		return uint64(rem[0])<<56 | uint64(rem[1])<<48 | uint64(rem[2])<<40
	case 2:
		return uint64(binary.BigEndian.Uint16(rem)) << 48
	case 1:
		return uint64(rem[0]) << 56
	default:
		return 0
	}
}

// colNextPow2 returns the smallest power of two greater than or equal to n
// (returning 1 for n <= 1).
func colNextPow2(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}

// colFastBytesHash64 computes a fast, pure-Go 64-bit hash (wyhash-style
// mixing with bits.Mul64, zero unsafe) for single-query in-memory hash tables.
func colFastBytesHash64(b []byte) uint64 {
	const (
		s0 = 0xa0761d6478bd642f
		s1 = 0xe7037ed1a0b428db
		s2 = 0x8ebc6af09c88c6e3
		s3 = 0x589965cc75374cc3
	)
	n := len(b)
	seed := uint64(n) ^ s0
	var a, c uint64
	if n <= 16 {
		if n >= 4 {
			a = (uint64(binary.LittleEndian.Uint32(b)) << 32) | uint64(binary.LittleEndian.Uint32(b[(n>>3)<<2:]))
			c = (uint64(binary.LittleEndian.Uint32(b[n-4:])) << 32) | uint64(binary.LittleEndian.Uint32(b[n-4-((n>>3)<<2):]))
		} else if n > 0 {
			a = (uint64(b[0]) << 16) | (uint64(b[n>>1]) << 8) | uint64(b[n-1])
		}
	} else {
		p := b
		if len(p) > 48 {
			see1, see2 := seed, seed
			for len(p) > 48 {
				hi0, lo0 := bits.Mul64(binary.LittleEndian.Uint64(p)^s1, binary.LittleEndian.Uint64(p[8:])^seed)
				seed = hi0 ^ lo0
				hi1, lo1 := bits.Mul64(binary.LittleEndian.Uint64(p[16:])^s2, binary.LittleEndian.Uint64(p[24:])^see1)
				see1 = hi1 ^ lo1
				hi2, lo2 := bits.Mul64(binary.LittleEndian.Uint64(p[32:])^s3, binary.LittleEndian.Uint64(p[40:])^see2)
				see2 = hi2 ^ lo2
				p = p[48:]
			}
			seed ^= see1 ^ see2
		}
		for len(p) > 16 {
			hi, lo := bits.Mul64(binary.LittleEndian.Uint64(p)^s1, binary.LittleEndian.Uint64(p[8:])^seed)
			seed = hi ^ lo
			p = p[16:]
		}
		a = binary.LittleEndian.Uint64(b[n-16:])
		c = binary.LittleEndian.Uint64(b[n-8:])
	}
	hi, lo := bits.Mul64(a^s1, c^seed)
	hi, lo = bits.Mul64(lo^s0^uint64(n), hi^s1)
	return hi ^ lo
}

// colCmpBytesFrom compares a and b starting at byte offset off, scanning 8 bytes
// at a time in big-endian order before falling back to bytes.Compare for the tail.
func colCmpBytesFrom(a, b []byte, off int) int {
	la, lb := len(a), len(b)
	if off >= la || off >= lb {
		return cmp.Compare(la, lb)
	}
	n := min(la, lb)
	i := off
	for i <= n-8 {
		wa := binary.BigEndian.Uint64(a[i:])
		wb := binary.BigEndian.Uint64(b[i:])
		if wa != wb {
			if wa < wb {
				return -1
			}
			return 1
		}
		i += 8
	}
	return bytes.Compare(a[i:], b[i:])
}

// colCmpBytesAtWord compares a and b starting at byte offset off assuming the
// 8-byte word at off already matched when both slices have length >= off+8.
func colCmpBytesAtWord(a, b []byte, off int) int {
	if off <= len(a)-8 && off <= len(b)-8 {
		return colCmpBytesFrom(a, b, off+8)
	}
	if off >= len(a) || off >= len(b) {
		return cmp.Compare(len(a), len(b))
	}
	return bytes.Compare(a[off:], b[off:])
}
