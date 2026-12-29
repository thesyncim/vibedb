package storeio

import (
	"encoding/binary"
	"math/bits"
)

// KeyHashBytes returns the deterministic 64-bit keyed hash of a document key.
// It is SipHash-1-3 with its 128-bit key derived from StoreID. Hashes only
// prune; leaves still verify complete key bytes. It is the shared key-hash the
// ordered primary graph — leaves, anchors, tablet routers, and the exact-index
// codec — all route with, so it lives on its own rather than beside any one
// consumer. It takes []byte because batch writers retain keys in byte arenas,
// and hashing them must not allocate.
func KeyHashBytes(storeID [16]byte, key []byte) uint64 {
	k0 := binary.LittleEndian.Uint64(storeID[0:8])
	k1 := binary.LittleEndian.Uint64(storeID[8:16])
	v0 := k0 ^ 0x736f6d6570736575
	v1 := k1 ^ 0x646f72616e646f6d
	v2 := k0 ^ 0x6c7967656e657261
	v3 := k1 ^ 0x7465646279746573

	n := len(key)
	i := 0
	for ; i+8 <= n; i += 8 {
		m := binary.LittleEndian.Uint64(key[i:])
		v3 ^= m
		v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
		v0 ^= m
	}
	b := uint64(n) << 56
	tail := key[i:]
	switch len(tail) {
	case 7:
		b |= uint64(tail[6]) << 48
		fallthrough
	case 6:
		b |= uint64(tail[5]) << 40
		fallthrough
	case 5:
		b |= uint64(tail[4]) << 32
		fallthrough
	case 4:
		b |= uint64(binary.LittleEndian.Uint32(tail))
	case 3:
		b |= uint64(tail[2]) << 16
		fallthrough
	case 2:
		b |= uint64(binary.LittleEndian.Uint16(tail))
	case 1:
		b |= uint64(tail[0])
	}
	v3 ^= b
	v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	v0 ^= b
	v2 ^= 0xff
	v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	return v0 ^ v1 ^ v2 ^ v3
}

// sipRound passes state by value so the compiler keeps the whole permutation
// in registers and inlines it. The former pointer-parameter spelling exceeded
// the inlining budget: every round paid a call plus four spilled words each
// way, which the point-read profile identified as the largest warm-read cost.
// Machine-specific numbers live in docs/performance.md.
func sipRound(v0, v1, v2, v3 uint64) (uint64, uint64, uint64, uint64) {
	v0 += v1
	v1 = bits.RotateLeft64(v1, 13)
	v1 ^= v0
	v0 = bits.RotateLeft64(v0, 32)
	v2 += v3
	v3 = bits.RotateLeft64(v3, 16)
	v3 ^= v2
	v0 += v3
	v3 = bits.RotateLeft64(v3, 21)
	v3 ^= v0
	v2 += v1
	v1 = bits.RotateLeft64(v1, 17)
	v1 ^= v2
	v2 = bits.RotateLeft64(v2, 32)
	return v0, v1, v2, v3
}
