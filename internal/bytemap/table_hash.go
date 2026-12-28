package bytemap

import (
	"encoding/binary"
	"math/bits"
)

func wymix(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

// hashBytes hashes b in pure Go without unsafe or allocations using a single
// 64x64->128 multiply for keys up to 16 bytes, parallel multi-lane ILP
// multiplies for 17..64 bytes, and a 4-lane 64-byte-stride loop (wyhash/rapidhash
// style) for longer keys so independent multiplies overlap on superscalar CPUs.
func hashBytes(b []byte) uint64 {
	n := len(b)
	if n >= 16 {
		if n == 16 {
			_ = b[15]
			return wymix(binary.LittleEndian.Uint64(b)^hashSeed0, binary.LittleEndian.Uint64(b[8:])^(hashSeed1^16))
		}
		if n <= 32 {
			_ = b[15]
			s0 := wymix(binary.LittleEndian.Uint64(b)^hashSeed0, binary.LittleEndian.Uint64(b[8:])^(hashSeed1^uint64(n)))
			s1 := wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed2, binary.LittleEndian.Uint64(b[n-8:])^hashSeed3)
			return s0 ^ s1
		}
		if n <= 48 {
			_ = b[31]
			s0 := wymix(binary.LittleEndian.Uint64(b)^hashSeed0, binary.LittleEndian.Uint64(b[8:])^(hashSeed1^uint64(n)))
			s1 := wymix(binary.LittleEndian.Uint64(b[16:])^hashSeed2, binary.LittleEndian.Uint64(b[24:])^hashSeed3)
			s2 := wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed4, binary.LittleEndian.Uint64(b[n-8:])^hashSeed0)
			return s0 ^ s1 ^ s2
		}
		if n <= 64 {
			_ = b[47]
			s0 := wymix(binary.LittleEndian.Uint64(b)^hashSeed0, binary.LittleEndian.Uint64(b[8:])^(hashSeed1^uint64(n)))
			s1 := wymix(binary.LittleEndian.Uint64(b[16:])^hashSeed2, binary.LittleEndian.Uint64(b[24:])^hashSeed3)
			s2 := wymix(binary.LittleEndian.Uint64(b[32:])^hashSeed4, binary.LittleEndian.Uint64(b[40:])^hashSeed0)
			s3 := wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed1, binary.LittleEndian.Uint64(b[n-8:])^hashSeed2)
			return (s0 ^ s1) ^ (s2 ^ s3)
		}
		s0 := hashSeed0 ^ uint64(n)
		s1 := hashSeed1 ^ uint64(n)
		s2 := hashSeed2 ^ uint64(n)
		s3 := hashSeed3 ^ uint64(n)
		p := b
		for len(p) >= 64 {
			_ = p[63]
			s0 = wymix(binary.LittleEndian.Uint64(p[0:])^hashSeed0, binary.LittleEndian.Uint64(p[8:])^s0)
			s1 = wymix(binary.LittleEndian.Uint64(p[16:])^hashSeed1, binary.LittleEndian.Uint64(p[24:])^s1)
			s2 = wymix(binary.LittleEndian.Uint64(p[32:])^hashSeed2, binary.LittleEndian.Uint64(p[40:])^s2)
			s3 = wymix(binary.LittleEndian.Uint64(p[48:])^hashSeed3, binary.LittleEndian.Uint64(p[56:])^s3)
			p = p[64:]
		}
		if len(p) > 48 {
			_ = p[47]
			s0 = wymix(binary.LittleEndian.Uint64(p[0:])^hashSeed0, binary.LittleEndian.Uint64(p[8:])^s0)
			s1 = wymix(binary.LittleEndian.Uint64(p[16:])^hashSeed1, binary.LittleEndian.Uint64(p[24:])^s1)
			s2 = wymix(binary.LittleEndian.Uint64(p[32:])^hashSeed2, binary.LittleEndian.Uint64(p[40:])^s2)
			s3 = wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed3, binary.LittleEndian.Uint64(b[n-8:])^s3)
		} else if len(p) > 32 {
			_ = p[31]
			s0 = wymix(binary.LittleEndian.Uint64(p[0:])^hashSeed0, binary.LittleEndian.Uint64(p[8:])^s0)
			s1 = wymix(binary.LittleEndian.Uint64(p[16:])^hashSeed1, binary.LittleEndian.Uint64(p[24:])^s1)
			s2 = wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed2, binary.LittleEndian.Uint64(b[n-8:])^s2)
		} else if len(p) > 16 {
			_ = p[15]
			s0 = wymix(binary.LittleEndian.Uint64(p[0:])^hashSeed0, binary.LittleEndian.Uint64(p[8:])^s0)
			s1 = wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed1, binary.LittleEndian.Uint64(b[n-8:])^s1)
		} else if len(p) > 0 {
			s0 = wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed0, binary.LittleEndian.Uint64(b[n-8:])^s0)
		}
		return wymix(s0^s2, s1^s3^hashSeed4)
	}
	if n >= 8 {
		return wymix(binary.LittleEndian.Uint64(b)^hashSeed0, binary.LittleEndian.Uint64(b[n-8:])^(hashSeed1^uint64(n)))
	}
	if n >= 4 {
		return wymix(uint64(binary.LittleEndian.Uint32(b))^hashSeed0, uint64(binary.LittleEndian.Uint32(b[n-4:]))^(hashSeed1^uint64(n)))
	}
	if n == 0 {
		return hashSeed2
	}
	return wymix((uint64(b[0])<<16|uint64(b[n>>1])<<8|uint64(b[n-1]))^hashSeed0, hashSeed1^uint64(n))
}

func leUint64StringAt(s string, off int) uint64 {
	w := s[off : off+8]
	return uint64(w[0]) | uint64(w[1])<<8 | uint64(w[2])<<16 | uint64(w[3])<<24 |
		uint64(w[4])<<32 | uint64(w[5])<<40 | uint64(w[6])<<48 | uint64(w[7])<<56
}

func leUint32StringAt(s string, off int) uint32 {
	w := s[off : off+4]
	return uint32(w[0]) | uint32(w[1])<<8 | uint32(w[2])<<16 | uint32(w[3])<<24
}

// hashString computes the exact same hash as hashBytes([]byte(s)) with zero
// allocation and zero unsafe usage.
func hashString(s string) uint64 {
	n := len(s)
	if n >= 16 {
		if n == 16 {
			_ = s[15]
			return wymix(leUint64StringAt(s, 0)^hashSeed0, leUint64StringAt(s, 8)^(hashSeed1^16))
		}
		if n <= 32 {
			_ = s[15]
			s0 := wymix(leUint64StringAt(s, 0)^hashSeed0, leUint64StringAt(s, 8)^(hashSeed1^uint64(n)))
			s1 := wymix(leUint64StringAt(s, n-16)^hashSeed2, leUint64StringAt(s, n-8)^hashSeed3)
			return s0 ^ s1
		}
		if n <= 48 {
			_ = s[31]
			s0 := wymix(leUint64StringAt(s, 0)^hashSeed0, leUint64StringAt(s, 8)^(hashSeed1^uint64(n)))
			s1 := wymix(leUint64StringAt(s, 16)^hashSeed2, leUint64StringAt(s, 24)^hashSeed3)
			s2 := wymix(leUint64StringAt(s, n-16)^hashSeed4, leUint64StringAt(s, n-8)^hashSeed0)
			return s0 ^ s1 ^ s2
		}
		if n <= 64 {
			_ = s[47]
			s0 := wymix(leUint64StringAt(s, 0)^hashSeed0, leUint64StringAt(s, 8)^(hashSeed1^uint64(n)))
			s1 := wymix(leUint64StringAt(s, 16)^hashSeed2, leUint64StringAt(s, 24)^hashSeed3)
			s2 := wymix(leUint64StringAt(s, 32)^hashSeed4, leUint64StringAt(s, 40)^hashSeed0)
			s3 := wymix(leUint64StringAt(s, n-16)^hashSeed1, leUint64StringAt(s, n-8)^hashSeed2)
			return (s0 ^ s1) ^ (s2 ^ s3)
		}
		s0 := hashSeed0 ^ uint64(n)
		s1 := hashSeed1 ^ uint64(n)
		s2 := hashSeed2 ^ uint64(n)
		s3 := hashSeed3 ^ uint64(n)
		i := 0
		for i+64 <= n {
			p := s[i : i+64]
			s0 = wymix(leUint64StringAt(p, 0)^hashSeed0, leUint64StringAt(p, 8)^s0)
			s1 = wymix(leUint64StringAt(p, 16)^hashSeed1, leUint64StringAt(p, 24)^s1)
			s2 = wymix(leUint64StringAt(p, 32)^hashSeed2, leUint64StringAt(p, 40)^s2)
			s3 = wymix(leUint64StringAt(p, 48)^hashSeed3, leUint64StringAt(p, 56)^s3)
			i += 64
		}
		rem := n - i
		if rem > 48 {
			p := s[i : i+48]
			s0 = wymix(leUint64StringAt(p, 0)^hashSeed0, leUint64StringAt(p, 8)^s0)
			s1 = wymix(leUint64StringAt(p, 16)^hashSeed1, leUint64StringAt(p, 24)^s1)
			s2 = wymix(leUint64StringAt(p, 32)^hashSeed2, leUint64StringAt(p, 40)^s2)
			s3 = wymix(leUint64StringAt(s, n-16)^hashSeed3, leUint64StringAt(s, n-8)^s3)
		} else if rem > 32 {
			p := s[i : i+32]
			s0 = wymix(leUint64StringAt(p, 0)^hashSeed0, leUint64StringAt(p, 8)^s0)
			s1 = wymix(leUint64StringAt(p, 16)^hashSeed1, leUint64StringAt(p, 24)^s1)
			s2 = wymix(leUint64StringAt(s, n-16)^hashSeed2, leUint64StringAt(s, n-8)^s2)
		} else if rem > 16 {
			p := s[i : i+16]
			s0 = wymix(leUint64StringAt(p, 0)^hashSeed0, leUint64StringAt(p, 8)^s0)
			s1 = wymix(leUint64StringAt(s, n-16)^hashSeed1, leUint64StringAt(s, n-8)^s1)
		} else if rem > 0 {
			s0 = wymix(leUint64StringAt(s, n-16)^hashSeed0, leUint64StringAt(s, n-8)^s0)
		}
		return wymix(s0^s2, s1^s3^hashSeed4)
	}
	if n >= 8 {
		return wymix(leUint64StringAt(s, 0)^hashSeed0, leUint64StringAt(s, n-8)^(hashSeed1^uint64(n)))
	}
	if n >= 4 {
		return wymix(uint64(leUint32StringAt(s, 0))^hashSeed0, uint64(leUint32StringAt(s, n-4))^(hashSeed1^uint64(n)))
	}
	if n == 0 {
		return hashSeed2
	}
	return wymix((uint64(s[0])<<16|uint64(s[n>>1])<<8|uint64(s[n-1]))^hashSeed0, hashSeed1^uint64(n))
}

// eqArenaBytes compares arena[off:off+len(key)] against key using inline word
// comparisons for short keys (<=24B) to avoid calling runtime.memequal.
// Callers must verify int(e.len) == len(key) first.
func eqArenaBytes(arena []byte, off uint32, key []byte) bool {
	klen := len(key)
	a := arena[int(off) : int(off)+klen]
	if klen <= 16 {
		if klen >= 8 {
			return binary.LittleEndian.Uint64(a) == binary.LittleEndian.Uint64(key) &&
				binary.LittleEndian.Uint64(a[klen-8:]) == binary.LittleEndian.Uint64(key[klen-8:])
		}
		if klen >= 4 {
			return binary.LittleEndian.Uint32(a) == binary.LittleEndian.Uint32(key) &&
				binary.LittleEndian.Uint32(a[klen-4:]) == binary.LittleEndian.Uint32(key[klen-4:])
		}
		return klen == 0 || (a[0] == key[0] && a[klen>>1] == key[klen>>1] && a[klen-1] == key[klen-1])
	}
	if klen <= 24 {
		return binary.LittleEndian.Uint64(a) == binary.LittleEndian.Uint64(key) &&
			binary.LittleEndian.Uint64(a[8:]) == binary.LittleEndian.Uint64(key[8:]) &&
			binary.LittleEndian.Uint64(a[klen-8:]) == binary.LittleEndian.Uint64(key[klen-8:])
	}
	return string(a) == string(key)
}

// eqArenaString compares arena[off:off+len(key)] against string key using inline
// word comparisons for short keys (<=24B) to avoid calling runtime.memequal.
// Callers must verify int(e.len) == len(key) first.
func eqArenaString(arena []byte, off uint32, key string) bool {
	klen := len(key)
	a := arena[int(off) : int(off)+klen]
	if klen <= 16 {
		if klen >= 8 {
			return binary.LittleEndian.Uint64(a) == leUint64StringAt(key, 0) &&
				binary.LittleEndian.Uint64(a[klen-8:]) == leUint64StringAt(key, klen-8)
		}
		if klen >= 4 {
			return binary.LittleEndian.Uint32(a) == leUint32StringAt(key, 0) &&
				binary.LittleEndian.Uint32(a[klen-4:]) == leUint32StringAt(key, klen-4)
		}
		return klen == 0 || (a[0] == key[0] && a[klen>>1] == key[klen>>1] && a[klen-1] == key[klen-1])
	}
	if klen <= 24 {
		return binary.LittleEndian.Uint64(a) == leUint64StringAt(key, 0) &&
			binary.LittleEndian.Uint64(a[8:]) == leUint64StringAt(key, 8) &&
			binary.LittleEndian.Uint64(a[klen-8:]) == leUint64StringAt(key, klen-8)
	}
	return string(a) == key
}

func h2Tag(h uint64) uint8 {
	return uint8(h >> 57) // 0x00..0x7F
}

// matchH2 returns a word with bit 7 set in every byte lane equal to tag.
// Setting bit 7 via (x | hiBits) before subtracting loBits prevents any
// inter-byte borrow, keeping the check exact for all 2^64 inputs while reusing
// the hiBits constant register shared by matchEmpty and matchEmptyOrDeleted.
func matchH2(g uint64, tag uint8) uint64 {
	x := g ^ (uint64(tag) * loBits)
	return ^(((x | hiBits) - loBits) | x) & hiBits
}

// matchEmpty returns a word with bit 7 set in every lane equal to ctrlEmpty (0x80).
func matchEmpty(g uint64) uint64 {
	return g & ^(g << 1) & hiBits
}

// matchEmptyOrDeleted returns a word with bit 7 set in every empty or deleted lane.
func matchEmptyOrDeleted(g uint64) uint64 {
	return g & hiBits
}
