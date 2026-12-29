package storeio

import "github.com/thesyncim/vibecodec/bloom"

const (
	// DenseDomainFilterMax bounds the zero-hash O(1) direct-array perfect-hash
	// bitset domain (65,536 keys = 1,024 uint64 words = 8 KiB L1-resident).
	DenseDomainFilterMax = bloom.DenseDomainFilterMax
)

// SplitBlockBloom64Block is one 64-byte L1 cache-line split-block Bloom filter
// block: 8 x uint64 words (512 bits total), one bit tested per word.
type SplitBlockBloom64Block = bloom.SplitBlockBloom64Block

// SplitBlockBloom64 is a pure-Go, zero-unsafe, read-after-build-safe L1
// cache-line split-block Bloom filter. Zero value is inactive (admits all).
type SplitBlockBloom64 = bloom.SplitBlockBloom64

// DenseDomainFilter is an exact, zero-hash O(1) direct-array bitset for
// integer domains with span <= DenseDomainFilterMax (65,536 -> <= 8 KiB).
type DenseDomainFilter = bloom.DenseDomainFilter

// JoinKeyFilter is a pushdown membership filter built during a join's build
// phase and pushed directly into compressed leaf scans and reverse top-K
// index traversals to reject non-matching rows before decoding payload columns.
type JoinKeyFilter = bloom.JoinKeyFilter

// SplitBlockHashUint64 returns a well-mixed deterministic 64-bit hash for x.
func SplitBlockHashUint64(x uint64) uint64 {
	return bloom.SplitBlockHashUint64(x)
}

// SplitBlockHashBytes returns a fast deterministic 64-bit hash for b.
func SplitBlockHashBytes(b []byte) uint64 {
	return bloom.SplitBlockHashBytes(b)
}
