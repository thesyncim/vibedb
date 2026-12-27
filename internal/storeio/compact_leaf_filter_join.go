package storeio

import (
	"encoding/binary"
	"math"
	"math/bits"
)

const (
	// DenseDomainFilterMax bounds the zero-hash O(1) direct-array perfect-hash
	// bitset domain (65,536 keys = 1,024 uint64 words = 8 KiB L1-resident).
	DenseDomainFilterMax = 1 << 16
	// splitBlockBloom64MaxBytes caps SplitBlockBloom64 at 1 MiB.
	splitBlockBloom64MaxBytes = 1 << 20
	// splitBlockBloom64KeysPerBlock sizes 16 bits/key across 512-bit (64B) blocks.
	splitBlockBloom64KeysPerBlock = 512 / 16
)

// splitBlockBloom64Salt contains eight odd 32-bit multipliers so multiplying
// any uint32 hash produces independent bijection bit positions in [0, 63].
var splitBlockBloom64Salt = [8]uint32{
	0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d,
	0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
}

// SplitBlockBloom64Block is one 64-byte L1 cache-line split-block Bloom filter
// block: 8 x uint64 words (512 bits total), one bit tested per word.
// Every probe touches exactly one cache line and exits on the first zero word.
type SplitBlockBloom64Block [8]uint64

// SplitBlockBloom64 is a pure-Go, zero-unsafe, read-after-build-safe L1
// cache-line split-block Bloom filter. Zero value is inactive (admits all).
type SplitBlockBloom64 struct {
	blocks []SplitBlockBloom64Block
	mask   uint32
	active bool
}

// SplitBlockHashUint64 returns a well-mixed deterministic 64-bit hash for x.
func SplitBlockHashUint64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// SplitBlockHashBytes returns a fast deterministic 64-bit hash for b.
func SplitBlockHashBytes(b []byte) uint64 {
	h := uint64(0xcbf29ce484222325)
	i := 0
	for ; i+8 <= len(b); i += 8 {
		w := binary.LittleEndian.Uint64(b[i : i+8])
		h = (h ^ w) * 0x100000001b3
	}
	for ; i < len(b); i++ {
		h = (h ^ uint64(b[i])) * 0x100000001b3
	}
	return SplitBlockHashUint64(h ^ uint64(len(b)))
}

func splitBlockBloom64Count(expectedKeys, maxBytes int) int {
	if expectedKeys < 1 {
		expectedKeys = 1
	}
	if maxBytes < 64 {
		maxBytes = 64
	}
	maxBlocks := maxBytes / 64
	if maxBlocks < 1 {
		maxBlocks = 1
	}
	if expectedKeys > math.MaxInt-splitBlockBloom64KeysPerBlock+1 {
		return maxBlocks
	}
	blocks := (expectedKeys + splitBlockBloom64KeysPerBlock - 1) / splitBlockBloom64KeysPerBlock
	if blocks > maxBlocks {
		return maxBlocks
	}
	if blocks < 1 {
		return 1
	}
	return 1 << uint(bits.Len(uint(blocks-1)))
}

// Reset sizes and clears f for expectedKeys, reusing its backing slice for
// 0 B/op, 0 allocs/op warm builds.
func (f *SplitBlockBloom64) Reset(expectedKeys int) {
	f.ResetWithMaxBytes(expectedKeys, splitBlockBloom64MaxBytes)
}

// ResetWithMaxBytes sizes and clears f for expectedKeys capped at maxBytes.
func (f *SplitBlockBloom64) ResetWithMaxBytes(expectedKeys, maxBytes int) {
	n := splitBlockBloom64Count(expectedKeys, maxBytes)
	if cap(f.blocks) < n {
		f.blocks = make([]SplitBlockBloom64Block, n)
	} else {
		f.blocks = f.blocks[:n]
		clear(f.blocks)
	}
	f.mask = uint32(n - 1)
	f.active = true
}

// Disable deactivates f without freeing its backing storage.
func (f *SplitBlockBloom64) Disable() {
	f.active = false
}

// Active reports whether f holds inserted keys and may reject non-matches.
func (f *SplitBlockBloom64) Active() bool {
	return f != nil && f.active && len(f.blocks) != 0
}

// LenBlocks returns the number of 64-byte blocks currently active.
func (f *SplitBlockBloom64) LenBlocks() int {
	if !f.Active() {
		return 0
	}
	return len(f.blocks)
}

// ByteSize returns the active filter size in bytes.
func (f *SplitBlockBloom64) ByteSize() int {
	return f.LenBlocks() * 64
}

// InsertHash inserts a pre-mixed 64-bit hash into one 64-byte cache-line block.
func (f *SplitBlockBloom64) InsertHash(h uint64) {
	blocks := f.blocks
	if len(blocks) == 0 {
		return
	}
	blk := &blocks[uint32(h>>32)&uint32(len(blocks)-1)]
	low := uint32(h)
	blk[0] |= uint64(1) << ((low * splitBlockBloom64Salt[0]) >> 26)
	blk[1] |= uint64(1) << ((low * splitBlockBloom64Salt[1]) >> 26)
	blk[2] |= uint64(1) << ((low * splitBlockBloom64Salt[2]) >> 26)
	blk[3] |= uint64(1) << ((low * splitBlockBloom64Salt[3]) >> 26)
	blk[4] |= uint64(1) << ((low * splitBlockBloom64Salt[4]) >> 26)
	blk[5] |= uint64(1) << ((low * splitBlockBloom64Salt[5]) >> 26)
	blk[6] |= uint64(1) << ((low * splitBlockBloom64Salt[6]) >> 26)
	blk[7] |= uint64(1) << ((low * splitBlockBloom64Salt[7]) >> 26)
}

// InsertUint64 hashes and inserts k.
func (f *SplitBlockBloom64) InsertUint64(k uint64) {
	f.InsertHash(SplitBlockHashUint64(k))
}

// InsertBytes hashes and inserts b.
func (f *SplitBlockBloom64) InsertBytes(b []byte) {
	f.InsertHash(SplitBlockHashBytes(b))
}

// MayContainHash checks whether pre-mixed hash h may be present using a single
// 64-byte cache-line touch with early exit on the first zero word.
func (f *SplitBlockBloom64) MayContainHash(h uint64) bool {
	blocks := f.blocks
	if len(blocks) == 0 {
		return true
	}
	blk := &blocks[uint32(h>>32)&uint32(len(blocks)-1)]
	low := uint32(h)
	if blk[0]&(uint64(1)<<((low*splitBlockBloom64Salt[0])>>26)) == 0 {
		return false
	}
	if blk[1]&(uint64(1)<<((low*splitBlockBloom64Salt[1])>>26)) == 0 {
		return false
	}
	if blk[2]&(uint64(1)<<((low*splitBlockBloom64Salt[2])>>26)) == 0 {
		return false
	}
	if blk[3]&(uint64(1)<<((low*splitBlockBloom64Salt[3])>>26)) == 0 {
		return false
	}
	if blk[4]&(uint64(1)<<((low*splitBlockBloom64Salt[4])>>26)) == 0 {
		return false
	}
	if blk[5]&(uint64(1)<<((low*splitBlockBloom64Salt[5])>>26)) == 0 {
		return false
	}
	if blk[6]&(uint64(1)<<((low*splitBlockBloom64Salt[6])>>26)) == 0 {
		return false
	}
	return blk[7]&(uint64(1)<<((low*splitBlockBloom64Salt[7])>>26)) != 0
}

// MayContainHashesMask probes up to 64 pre-mixed hashes and returns a bitmask
// where bit i is 1 iff hashes[i] may be present. Keeps blocks and mask in
// registers with bounds checks eliminated for high-MLP batch probing.
func (f *SplitBlockBloom64) MayContainHashesMask(hashes []uint64) uint64 {
	blocks := f.blocks
	n := len(hashes)
	if len(blocks) == 0 || n == 0 {
		if n >= 64 {
			return ^uint64(0)
		}
		return (uint64(1) << uint(n)) - 1
	}
	mask := uint32(len(blocks) - 1)
	var hits uint64
	for i, h := range hashes {
		blk := &blocks[uint32(h>>32)&mask]
		low := uint32(h)
		if blk[0]&(uint64(1)<<((low*splitBlockBloom64Salt[0])>>26)) == 0 {
			continue
		}
		if blk[1]&(uint64(1)<<((low*splitBlockBloom64Salt[1])>>26)) == 0 {
			continue
		}
		if blk[2]&(uint64(1)<<((low*splitBlockBloom64Salt[2])>>26)) == 0 {
			continue
		}
		if blk[3]&(uint64(1)<<((low*splitBlockBloom64Salt[3])>>26)) == 0 {
			continue
		}
		if blk[4]&(uint64(1)<<((low*splitBlockBloom64Salt[4])>>26)) == 0 {
			continue
		}
		if blk[5]&(uint64(1)<<((low*splitBlockBloom64Salt[5])>>26)) == 0 {
			continue
		}
		if blk[6]&(uint64(1)<<((low*splitBlockBloom64Salt[6])>>26)) == 0 {
			continue
		}
		if blk[7]&(uint64(1)<<((low*splitBlockBloom64Salt[7])>>26)) != 0 {
			hits |= uint64(1) << uint(i)
		}
	}
	return hits
}

// MayContainUint64 hashes and tests k with one cache-line touch.
func (f *SplitBlockBloom64) MayContainUint64(k uint64) bool {
	return f.MayContainHash(SplitBlockHashUint64(k))
}

// MayContainBytes hashes and tests b with one cache-line touch.
func (f *SplitBlockBloom64) MayContainBytes(b []byte) bool {
	return f.MayContainHash(SplitBlockHashBytes(b))
}

// DenseDomainFilter is an exact, zero-hash O(1) direct-array bitset for
// integer domains with span <= DenseDomainFilterMax (65,536 -> <= 8 KiB).
type DenseDomainFilter struct {
	min    uint64
	max    int64
	minI64 int64
	span   uint64
	bits   []uint64
	active bool
}

// Reset configures d for [minKey, maxKey]. Returns false (and disables d) when
// the span exceeds DenseDomainFilterMax.
func (d *DenseDomainFilter) Reset(minKey, maxKey int64) bool {
	if maxKey < minKey {
		d.active = false
		return false
	}
	spanU := uint64(maxKey) - uint64(minKey)
	if spanU >= DenseDomainFilterMax {
		d.active = false
		return false
	}
	span := spanU + 1
	words := int((span + 63) >> 6)
	if cap(d.bits) < words {
		d.bits = make([]uint64, words)
	} else {
		d.bits = d.bits[:words]
		clear(d.bits)
	}
	d.min = uint64(minKey)
	d.minI64 = minKey
	d.max = maxKey
	d.span = span
	d.active = true
	return true
}

// Disable turns d off without freeing its backing slice.
func (d *DenseDomainFilter) Disable() {
	d.active = false
}

// Active reports whether d is initialized and exact.
func (d *DenseDomainFilter) Active() bool {
	return d != nil && d.active
}

// InsertInt64 marks k present in d. Out-of-range keys are ignored by callers
// that sized d from the full min..max range.
func (d *DenseDomainFilter) InsertInt64(k int64) {
	off := uint64(k) - d.min
	if off < d.span {
		d.bits[off>>6] |= uint64(1) << (off & 63)
	}
}

// MayContainInt64 performs an exact zero-hash O(1) lookup.
func (d *DenseDomainFilter) MayContainInt64(k int64) bool {
	off := uint64(k) - d.min
	return off < d.span && (d.bits[off>>6]>>(off&63))&1 != 0
}

// MayContainUint64 performs an exact zero-hash O(1) lookup on a raw uint64 offset/key.
func (d *DenseDomainFilter) MayContainUint64(k uint64) bool {
	off := k - d.min
	return off < d.span && (d.bits[off>>6]>>(off&63))&1 != 0
}

// OverlapsRange reports whether [lo, hi] overlaps d's populated [min, max] span.
func (d *DenseDomainFilter) OverlapsRange(lo, hi int64) bool {
	if hi < lo {
		return false
	}
	return hi >= d.minI64 && lo <= d.max
}

// JoinKeyFilter is a pushdown membership filter built during a join's build
// phase and pushed directly into compressed leaf scans and reverse top-K
// index traversals to reject non-matching rows before decoding payload columns.
//
// For integer domains with span <= DenseDomainFilterMax (65,536), it uses an
// exact zero-hash O(1) DenseDomainFilter (<= 8 KiB). For wider integer domains
// and byte/string domains, it uses an L1 Cache-Line SplitBlockBloom64.
type JoinKeyFilter struct {
	Dense     DenseDomainFilter
	IntBloom  SplitBlockBloom64
	ByteBloom SplitBlockBloom64
	minI64    int64
	maxI64    int64
	hasRange  bool
	empty     bool
	active    bool
}

// Reset disables f while preserving all reusable backing slices.
func (f *JoinKeyFilter) Reset() {
	f.Dense.Disable()
	f.IntBloom.Disable()
	f.ByteBloom.Disable()
	f.hasRange = false
	f.empty = false
	f.active = false
}

// Active reports whether f can prune non-matching keys.
func (f *JoinKeyFilter) Active() bool {
	return f != nil && f.active
}

// BuildInt64 populates f from integer build keys (0 B/op, 0 allocs/op warm).
func (f *JoinKeyFilter) BuildInt64(keys []int64) {
	f.Reset()
	f.active = true
	if len(keys) == 0 {
		f.empty = true
		return
	}
	mn, mx := keys[0], keys[0]
	for _, k := range keys[1:] {
		if k < mn {
			mn = k
		} else if k > mx {
			mx = k
		}
	}
	f.minI64 = mn
	f.maxI64 = mx
	f.hasRange = true
	if f.Dense.Reset(mn, mx) {
		for _, k := range keys {
			f.Dense.InsertInt64(k)
		}
		return
	}
	f.IntBloom.Reset(len(keys))
	for _, k := range keys {
		f.IntBloom.InsertUint64(uint64(k))
	}
}

// BeginBytes initializes f for streaming byte/string build keys (0 B/op,
// 0 allocs/op warm). Call AddBytes for each key, or leave empty for empty set.
func (f *JoinKeyFilter) BeginBytes(expectedKeys int) {
	f.Reset()
	f.active = true
	if expectedKeys <= 0 {
		f.empty = true
		return
	}
	f.ByteBloom.Reset(expectedKeys)
}

// AddBytes inserts one raw byte/string key into a filter initialized by BeginBytes.
func (f *JoinKeyFilter) AddBytes(b []byte) {
	f.empty = false
	f.ByteBloom.InsertBytes(b)
}

// BuildBytes populates f from raw byte/string build keys (0 B/op, 0 allocs/op warm).
func (f *JoinKeyFilter) BuildBytes(keys [][]byte) {
	f.Reset()
	f.active = true
	if len(keys) == 0 {
		f.empty = true
		return
	}
	f.ByteBloom.Reset(len(keys))
	for _, k := range keys {
		f.ByteBloom.InsertBytes(k)
	}
}

// BuildJSONStrings populates f from unquoted string build keys, matching the
// JSON-quoted dictionary entries stored in compact leaves (e.g. "tenant_01").
func (f *JoinKeyFilter) BuildJSONStrings(keys []string) {
	f.Reset()
	f.active = true
	if len(keys) == 0 {
		f.empty = true
		return
	}
	f.ByteBloom.Reset(len(keys))
	var buf [256]byte
	for _, k := range keys {
		if len(k)+2 <= len(buf) {
			buf[0] = '"'
			copy(buf[1:], k)
			buf[1+len(k)] = '"'
			f.ByteBloom.InsertBytes(buf[:len(k)+2])
		} else {
			q := make([]byte, len(k)+2)
			q[0] = '"'
			copy(q[1:], k)
			q[len(q)-1] = '"'
			f.ByteBloom.InsertBytes(q)
		}
	}
}

// MayContainInt64 reports whether k may be present (false is guaranteed absent).
func (f *JoinKeyFilter) MayContainInt64(k int64) bool {
	if !f.Active() {
		return true
	}
	if f.empty {
		return false
	}
	if f.hasRange && (k < f.minI64 || k > f.maxI64) {
		return false
	}
	if f.Dense.Active() {
		return f.Dense.MayContainInt64(k)
	}
	if f.IntBloom.Active() {
		return f.IntBloom.MayContainUint64(uint64(k))
	}
	return true
}

// MayContainBytes reports whether b may be present (false is guaranteed absent).
func (f *JoinKeyFilter) MayContainBytes(b []byte) bool {
	if !f.Active() {
		return true
	}
	if f.empty {
		return false
	}
	if f.ByteBloom.Active() {
		return f.ByteBloom.MayContainBytes(b)
	}
	return true
}

// MayOverlapInt64Range reports whether [lo, hi] may contain any key in f.
func (f *JoinKeyFilter) MayOverlapInt64Range(lo, hi int64) bool {
	if !f.Active() {
		return true
	}
	if f.empty {
		return false
	}
	if hi < lo {
		return false
	}
	if f.hasRange {
		return hi >= f.minI64 && lo <= f.maxI64
	}
	return true
}
