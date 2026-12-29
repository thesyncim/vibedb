package storeio

import (
	"encoding/binary"
	"math/bits"
)

const (
	stripeBloomWords        = 13
	stripeBloomTotalBits    = stripeBloomWords * 64 // 832 bits
	stripeBloomMaxBloomKeys = 256

	stripeBloomFlagValid     uint8 = 1 << 0
	stripeBloomFlagSaturated uint8 = 1 << 1
)

// stripeBloomFilter is a compact, pointer-free, 128-byte (2 cache lines)
// RAM-only Bloom filter paired with exact big-endian 8-byte key prefix bounds.
// Size: 128 bytes exact, zero Go pointers, zero on-disk format changes.
type stripeBloomFilter struct {
	words        [stripeBloomWords]uint64 // 104 bytes: 832-bit filter bitmap
	minKey       uint64                   //   8 bytes: min 8-byte BE prefix
	maxKey       uint64                   //   8 bytes: max 8-byte BE prefix
	keyCount     uint32                   //   4 bytes: number of keys inserted
	commonPrefix uint16                   //   2 bytes: longest common key prefix length
	numProbes    uint8                    //   1 byte:  Kirsch-Mitzenmacher probe count (0 = bounds-only)
	flags        uint8                    //   1 byte:  stripeBloomFlag*
}

func (f *stripeBloomFilter) valid() bool {
	return f != nil && f.flags&stripeBloomFlagValid != 0
}

func stripeBloomProbeCount(keyCount int) uint8 {
	if keyCount <= 0 || keyCount > stripeBloomMaxBloomKeys {
		return 0
	}
	// Optimal k = (m / n) * ln(2), with m = 832 bits (832 * 0.693 ≈ 577).
	k := (stripeBloomTotalBits*693/1000 + keyCount/2) / keyCount
	if k < 2 {
		k = 2
	}
	if k > 8 {
		k = 8
	}
	return uint8(k)
}

func splitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func stripeBloomHash(key []byte) (h1, h2 uint64) {
	const prime = 0x9e3779b97f4a7c15
	h := uint64(len(key))*prime ^ 0x517cc1b727220a95
	i := 0
	for i+8 <= len(key) {
		h ^= binary.LittleEndian.Uint64(key[i:])
		h = bits.RotateLeft64(h, 31) * prime
		i += 8
	}
	if i < len(key) {
		var tail uint64
		for j := i; j < len(key); j++ {
			tail = (tail << 8) | uint64(key[j])
		}
		h ^= tail
		h = bits.RotateLeft64(h, 31) * prime
	}
	h1 = splitMix64(h)
	h2 = splitMix64(h1^0xbf58476d1ce4e5b9) | 1
	return h1, h2
}

func (f *stripeBloomFilter) insertHash(h1, h2 uint64) {
	for i := uint8(0); i < f.numProbes; i++ {
		g := h1 + uint64(i)*h2
		wordIdx := (uint64(uint32(g)) * stripeBloomWords) >> 32
		f.words[wordIdx] |= uint64(1) << ((g >> 32) & 63)
	}
}

func (f *stripeBloomFilter) initBounds(minPK, maxPK uint64, commonPrefix, keyCount int) {
	f.minKey = minPK
	f.maxKey = maxPK
	if commonPrefix > int(^uint16(0)) {
		commonPrefix = int(^uint16(0))
	}
	f.commonPrefix = uint16(commonPrefix)
	if keyCount > int(^uint32(0)) {
		keyCount = int(^uint32(0))
	}
	f.keyCount = uint32(keyCount)
	f.numProbes = stripeBloomProbeCount(keyCount)
	f.flags = stripeBloomFlagValid
	if f.numProbes == 0 {
		f.flags |= stripeBloomFlagSaturated
	}
}

// buildStripeBloomFilter constructs a 128-byte RAM-only Bloom filter with exact
// 8-byte BE prefix bounds over keys. Keys may be in any order.
func buildStripeBloomFilter(keys [][]byte) stripeBloomFilter {
	if len(keys) == 0 {
		return stripeBloomFilter{}
	}
	first := keys[0]
	minPK := learnedProjectKey(first, 0)
	maxPK := minPK
	lcp := len(first)
	for _, k := range keys[1:] {
		pk := learnedProjectKey(k, 0)
		if pk < minPK {
			minPK = pk
		}
		if pk > maxPK {
			maxPK = pk
		}
		if c := learnedCommonPrefixLen(first[:lcp], k); c < lcp {
			lcp = c
		}
	}
	var f stripeBloomFilter
	f.initBounds(minPK, maxPK, lcp, len(keys))
	if f.numProbes == 0 {
		return f
	}
	for _, k := range keys {
		h1, h2 := stripeBloomHash(k)
		f.insertHash(h1, h2)
	}
	return f
}

// buildStripeBloomFromStripe builds a 128-byte RAM-only Bloom filter directly
// from a CompactPrimaryStripeView's sorted keys using zero-allocation sequential
// decoding.
func buildStripeBloomFromStripe(v *CompactPrimaryStripeView) (stripeBloomFilter, bool) {
	if v == nil || v.rows <= 0 {
		return stripeBloomFilter{}, false
	}
	var minBuf [CommonPrimaryLeafMaxKeyBytes]byte
	var maxBuf [CommonPrimaryLeafMaxKeyBytes]byte
	minKey, ok := v.key.appendValue(minBuf[:0], 0)
	if !ok {
		return stripeBloomFilter{}, false
	}
	maxKey, ok := v.key.appendValue(maxBuf[:0], v.rows-1)
	if !ok {
		return stripeBloomFilter{}, false
	}
	minPK := learnedProjectKey(minKey, 0)
	maxPK := learnedProjectKey(maxKey, 0)
	lcp := learnedCommonPrefixLen(minKey, maxKey)

	var f stripeBloomFilter
	f.initBounds(minPK, maxPK, lcp, v.rows)
	if f.numProbes == 0 {
		return f, true
	}

	h1, h2 := stripeBloomHash(minKey)
	f.insertHash(h1, h2)
	if v.rows == 1 {
		return f, true
	}
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	state := compactStreamSequentialState{next: -1}
	state.seek(&v.key, 1)
	for row := 1; row < v.rows-1; row++ {
		k, ok := state.appendValue(scratch[:0], &v.key, row)
		if !ok {
			return stripeBloomFilter{}, false
		}
		h1, h2 = stripeBloomHash(k)
		f.insertHash(h1, h2)
	}
	h1, h2 = stripeBloomHash(maxKey)
	f.insertHash(h1, h2)
	return f, true
}

// MayContainKey reports whether key may belong to the indexed stripe. It never
// returns a false negative for any inserted key. An uninitialized filter fails
// open and returns true.
func (f *stripeBloomFilter) MayContainKey(key []byte) bool {
	if f == nil || f.flags&stripeBloomFlagValid == 0 {
		return true
	}
	pk := learnedProjectKey(key, 0)
	if pk < f.minKey || pk > f.maxKey {
		return false
	}
	if f.numProbes == 0 {
		return true
	}
	h1, h2 := stripeBloomHash(key)
	for i := uint8(0); i < f.numProbes; i++ {
		g := h1 + uint64(i)*h2
		wordIdx := (uint64(uint32(g)) * stripeBloomWords) >> 32
		if f.words[wordIdx]&(uint64(1)<<((g>>32)&63)) == 0 {
			return false
		}
	}
	return true
}
