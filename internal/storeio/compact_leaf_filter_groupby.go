package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
)

const (
	// MaxLateMatGroupCardinality bounds the flat hash-free per-leaf array.
	MaxLateMatGroupCardinality = 4096
	// MaxLateMatGroupAggs bounds inline pointer-free accumulators per group.
	MaxLateMatGroupAggs = 8
	// groupGlobalTableSlots is a power-of-two open-addressed pointer-free table
	// (50% load supports up to 4096 active global groups with zero Go maps).
	groupGlobalTableSlots = 8192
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

// sumMinMaxPacked8Scalar computes exact unsigned sum, min, max over count 8-bit values.
func sumMinMaxPacked8Scalar(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count <= 0 || len(data) < count {
		return 0, 0, 0
	}
	mn = uint64(data[0])
	mx = mn
	for i := range count {
		v := uint64(data[i])
		sum += v
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return sum, mn, mx
}

// sumMinMaxPacked16Scalar computes exact unsigned sum, min, max over count LE uint16 values.
func sumMinMaxPacked16Scalar(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count <= 0 || count > math.MaxInt/2 || len(data) < count*2 {
		return 0, 0, 0
	}
	mn = uint64(binary.LittleEndian.Uint16(data[0:2]))
	mx = mn
	for i := range count {
		v := uint64(binary.LittleEndian.Uint16(data[i*2 : i*2+2]))
		sum += v
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return sum, mn, mx
}

func popcountBytesScalar(data []byte) uint64 {
	var total uint64
	i := 0
	for ; i+8 <= len(data); i += 8 {
		total += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(data[i : i+8])))
	}
	for ; i < len(data); i++ {
		total += uint64(bits.OnesCount8(data[i]))
	}
	return total
}

// LeafGroupKey describes the single GROUP BY column for ExecuteLateMatGroupBy.
type LeafGroupKey struct {
	Key     []byte
	MaxCard int // 0 defaults to MaxLateMatGroupCardinality (4096)
}

// LeafGroupRow holds one aggregated group produced by ExecuteLateMatGroupBy.
// For dictionary/string keys, KeyRaw holds the exact JSON spelling bytes (or is
// nil when IsNull is true). For integer FOR/PrefixInt keys, IsIntKey is true
// and KeyInt holds the exact signed int64 value.
type LeafGroupRow struct {
	IsNull   bool
	IsIntKey bool
	KeyInt   int64
	KeyRaw   []byte
	KeyOff   int32
	KeyLen   int32
	Matched  int64
	Aggs     [MaxLateMatGroupAggs]LeafAggAcc
}

type leafGroupLocalSlot struct {
	stamp   uint32
	matched int64
	aggs    [MaxLateMatGroupAggs]LeafAggAcc
}

// GroupByScratch holds reusable caller-owned, pointer-free flat arrays so
// hash-free compressed GROUP BY performs zero heap allocations when warm and
// zero Go map / GC overhead.
type GroupByScratch struct {
	// Per-leaf flat code-indexed array (reset in O(1) via localGen++!).
	localGen    uint32
	local       []leafGroupLocalSlot
	activeCodes [MaxLateMatGroupCardinality]uint32
	activeCount int
	// Global cross-leaf open-addressed tables (zero Go maps!):
	// integer keys use the flat L1 table; byte/string keys use pointer-free
	// 8-way carry-free SWAR bytemap.Table[int32] (Wyhash-style hashing).
	table     [groupGlobalTableSlots]int32 // 0 = empty, else 1-based index into Groups
	usedSlots [MaxLateMatGroupCardinality]uint16
	usedCount int
	byteTable bytemap.Table[int32]
	Groups    []LeafGroupRow
	keyBuf    []byte
	nullIdx   int32 // -1 if no NULL group yet
	LateMat   LateMatScratch
	aggCount  int
	keyRawBuf []byte
}

// Reset clears accumulated groups for a new query while retaining slice capacity.
func (g *GroupByScratch) Reset(aggCount int) {
	if g == nil {
		return
	}
	// Clear ONLY occupied open-addressed table slots in O(active groups) instead of 32 KB memclr!
	for i := range g.usedCount {
		g.table[g.usedSlots[i]] = 0
	}
	g.usedCount = 0
	g.byteTable.Reset()
	g.Groups = g.Groups[:0]
	g.keyBuf = g.keyBuf[:0]
	g.nullIdx = -1
	g.aggCount = aggCount
}

// Close releases the internal bytemap table and detaches all scratch slices.
// Safe to call multiple times.
func (g *GroupByScratch) Close() error {
	if g == nil {
		return nil
	}
	for i := range g.usedCount {
		g.table[g.usedSlots[i]] = 0
	}
	g.usedCount = 0
	g.activeCount = 0
	g.localGen = 0
	g.local = nil
	g.Groups = nil
	g.keyBuf = nil
	g.keyRawBuf = nil
	g.nullIdx = -1
	g.aggCount = 0
	return g.byteTable.Close()
}

// Finalize populates Group.KeyRaw slices from g.keyBuf after all leaves are
// merged (safe across keyBuf growth during accumulation).
func (g *GroupByScratch) Finalize() []LeafGroupRow {
	for i := range g.Groups {
		r := &g.Groups[i]
		if !r.IsNull && !r.IsIntKey && r.KeyLen > 0 {
			r.KeyRaw = g.keyBuf[r.KeyOff : r.KeyOff+r.KeyLen]
		} else {
			r.KeyRaw = nil
		}
	}
	return g.Groups
}

func (g *GroupByScratch) nextLocalGen() uint32 {
	g.localGen++
	if g.localGen == 0 {
		clear(g.local)
		g.localGen = 1
	}
	g.activeCount = 0
	return g.localGen
}

func (g *GroupByScratch) growLocal(need int) {
	target := 256
	if need >= target {
		target = 1024
	}
	if need >= target {
		target = MaxLateMatGroupCardinality
	}
	if target > MaxLateMatGroupCardinality {
		target = MaxLateMatGroupCardinality
	}
	next := make([]leafGroupLocalSlot, target)
	copy(next, g.local)
	g.local = next
}

func (g *GroupByScratch) touchLocal(code uint32, gen uint32) *leafGroupLocalSlot {
	if int(code) >= len(g.local) {
		g.growLocal(int(code))
	}
	sl := &g.local[code]
	if sl.stamp != gen {
		sl.stamp = gen
		sl.matched = 0
		for a := range g.aggCount {
			sl.aggs[a] = LeafAggAcc{}
		}
		g.activeCodes[g.activeCount] = code
		g.activeCount++
	}
	return sl
}

func groupKeyHash(isNull, isInt bool, keyInt int64, keyRaw []byte) uint64 {
	if isNull {
		return 0x9e3779b97f4a7c15
	}
	if isInt {
		x := uint64(keyInt)
		x ^= x >> 30
		x *= 0xbf58476d1ce4e5b9
		x ^= x >> 27
		x *= 0x94d049bb133111eb
		return x ^ (x >> 31)
	}
	var h uint64 = 14695981039346656037
	for _, b := range keyRaw {
		h = (h ^ uint64(b)) * 1099511628211
	}
	return h
}

func (g *GroupByScratch) mergeGroup(
	isNull, isInt bool,
	keyInt int64,
	keyRaw []byte,
	matched int64,
	aggs *[MaxLateMatGroupAggs]LeafAggAcc,
	specs []LeafAggSpec,
	maxCard int,
) bool {
	if isNull {
		if g.nullIdx >= 0 {
			dst := &g.Groups[g.nullIdx]
			dst.Matched += matched
			return mergeGroupAggs(&dst.Aggs, aggs, specs)
		}
		if len(g.Groups) >= maxCard {
			return false
		}
		g.nullIdx = int32(len(g.Groups))
		g.Groups = append(g.Groups, LeafGroupRow{IsNull: true, Matched: matched, Aggs: *aggs})
		return true
	}
	if !isInt {
		if idx, ok := g.byteTable.Get(keyRaw); ok {
			dst := &g.Groups[idx]
			dst.Matched += matched
			return mergeGroupAggs(&dst.Aggs, aggs, specs)
		}
		if len(g.Groups) >= maxCard {
			return false
		}
		idx := int32(len(g.Groups))
		row := LeafGroupRow{
			KeyOff:  int32(len(g.keyBuf)),
			KeyLen:  int32(len(keyRaw)),
			Matched: matched,
			Aggs:    *aggs,
		}
		g.keyBuf = append(g.keyBuf, keyRaw...)
		g.Groups = append(g.Groups, row)
		g.byteTable.Put(keyRaw, idx)
		return true
	}
	h := groupKeyHash(false, true, keyInt, nil)
	slot := int(h & (groupGlobalTableSlots - 1))
	for {
		entry := g.table[slot]
		if entry == 0 {
			if len(g.Groups) >= maxCard {
				return false
			}
			g.Groups = append(g.Groups, LeafGroupRow{
				IsIntKey: true,
				KeyInt:   keyInt,
				Matched:  matched,
				Aggs:     *aggs,
			})
			g.table[slot] = int32(len(g.Groups))
			g.usedSlots[g.usedCount] = uint16(slot)
			g.usedCount++
			return true
		}
		idx := entry - 1
		dst := &g.Groups[idx]
		if !dst.IsNull && dst.IsIntKey && dst.KeyInt == keyInt {
			dst.Matched += matched
			return mergeGroupAggs(&dst.Aggs, aggs, specs)
		}
		slot = (slot + 1) & (groupGlobalTableSlots - 1)
	}
}

func mergeGroupAggs(dst, src *[MaxLateMatGroupAggs]LeafAggAcc, specs []LeafAggSpec) bool {
	for a := range specs {
		switch specs[a].Op {
		case LeafAggCountStar, LeafAggCount:
			dst[a].Count += src[a].Count
		case LeafAggSumInt, LeafAggSumDecimal:
			if !src[a].HasValue {
				continue
			}
			dst[a].Scale = src[a].Scale
			if !dst[a].HasValue {
				dst[a].HasValue = true
				dst[a].IntVal = src[a].IntVal
				continue
			}
			s, ok := checkedAddInt64(dst[a].IntVal, src[a].IntVal)
			if !ok {
				return false
			}
			dst[a].IntVal = s
		case LeafAggMinInt, LeafAggMinDecimal:
			if !src[a].HasValue {
				continue
			}
			dst[a].Scale = src[a].Scale
			if !dst[a].HasValue || src[a].IntVal < dst[a].IntVal {
				dst[a].HasValue = true
				dst[a].IntVal = src[a].IntVal
			}
		case LeafAggMaxInt, LeafAggMaxDecimal:
			if !src[a].HasValue {
				continue
			}
			dst[a].Scale = src[a].Scale
			if !dst[a].HasValue || src[a].IntVal > dst[a].IntVal {
				dst[a].HasValue = true
				dst[a].IntVal = src[a].IntVal
			}
		default:
			return false
		}
	}
	return true
}

// ExecuteLateMatGroupBy runs a zero-decode hash-free GROUP BY directly over one
// CompactPrimaryStripeView into gs, decoding group key bytes ONLY ONCE per
// active group at the very end of the leaf.
//
// Supported grouping encodings:
//   - compactStreamDictionary (dictCount <= maxCard)
//   - compactStreamFOR (unsigned delta domain 1<<width <= maxCard)
//   - compactStreamPrefixInt (bare linear domain (n) <= maxCard)
//   - absent key (all matching rows placed in the SQL NULL group)
//
// Returns (matched, supported, err). Fails closed (supported=false) on overflow
// rows, >MaxLateMatGroupAggs, cardinality > maxCard, int64 sum overflow, or
// unsupported value encodings.
func (v *CompactPrimaryStripeView) ExecuteLateMatGroupBy(
	query *LeafQuery,
	group LeafGroupKey,
	specs []LeafAggSpec,
	gs *GroupByScratch,
) (matched int, supported bool, err error) {
	return v.executeLateMatGroupBy(query, group, specs, nil, gs)
}

// ExecuteLateMatGroupByWithJoinFilter is ExecuteLateMatGroupBy with a pushed-down
// JoinKeyFilter (DenseDomainFilter or L1 SplitBlockBloom64) evaluated directly
// on encoded dictionary entries, FOR integers, or PrefixInt keys before any
// aggregate/payload columns are decoded.
func (v *CompactPrimaryStripeView) ExecuteLateMatGroupByWithJoinFilter(
	query *LeafQuery,
	group LeafGroupKey,
	specs []LeafAggSpec,
	filter *JoinKeyFilter,
	gs *GroupByScratch,
) (matched int, supported bool, err error) {
	return v.executeLateMatGroupBy(query, group, specs, filter, gs)
}

func (v *CompactPrimaryStripeView) executeLateMatGroupBy(
	query *LeafQuery,
	group LeafGroupKey,
	specs []LeafAggSpec,
	filter *JoinKeyFilter,
	gs *GroupByScratch,
) (matched int, supported bool, err error) {
	if v == nil || gs == nil || len(specs) > MaxLateMatGroupAggs {
		return 0, false, nil
	}
	sc := &gs.LateMat
	sc.SkippedByTemplate = false
	sc.ShortCircuited = false
	sc.vccRefValid = false
	sc.vccRefCount = 0
	if query != nil && (len(query.Preds) > len(sc.predCols) || len(query.OrPreds) > len(sc.orCols)) {
		return 0, false, nil
	}
	if v.rows == 0 {
		return 0, true, nil
	}
	if len(v.overflow) != 0 {
		return 0, false, nil
	}
	// Currently specialized on single-shape standard leaves (zero JSON parse via hole cache).
	if v.hasUnion || v.shapeCount != 1 {
		return 0, false, nil
	}
	maxCard := group.MaxCard
	if maxCard <= 0 || maxCard > MaxLateMatGroupCardinality {
		maxCard = MaxLateMatGroupCardinality
	}
	var preds, orPreds []LeafPredicate
	if query != nil {
		preds = query.Preds
		orPreds = query.OrPreds
	}
	for i := range preds {
		p := &preds[i]
		if !p.Negate && p.Op.requiresPresence() && !leafStaticMayHaveKey(v, p.Key) {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}
	if len(orPreds) > 0 {
		anyPossible := false
		for i := range orPreds {
			p := &orPreds[i]
			if p.Negate || !p.Op.requiresPresence() || leafStaticMayHaveKey(v, p.Key) {
				anyPossible = true
				break
			}
		}
		if !anyPossible {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}

	entry, ok := v.shapeEntry(0)
	if !ok {
		return 0, false, nil
	}
	if vcc1HasFlag(v) {
		if !loadVCC1RefStreams(entry, v.rows, &sc.vccRefs, &sc.vccRefCount) {
			return 0, false, nil
		}
		sc.vccRefValid = true
	}
	// Append group.Key as pseudo-agg slot len(specs) to reuse the exact same
	// cross-leaf template-hole cache with zero duplicate parsing!
	var extSpecs [MaxLateMatGroupAggs + 1]LeafAggSpec
	copy(extSpecs[:len(specs)], specs)
	extSpecs[len(specs)] = LeafAggSpec{Op: LeafAggCount, Key: group.Key}
	if !resolveStandardAggHolesCached(entry, preds, orPreds, extSpecs[:len(specs)+1], sc) {
		return 0, false, nil
	}
	for i := range preds {
		p := &preds[i]
		if !p.Negate && p.Op.requiresPresence() && sc.tplPredHoles[i] == -1 {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}
	costOrderPreds(preds, sc.order[:len(preds)])

	grpHole := sc.tplAggHoles[len(specs)]
	gs.aggCount = len(specs)

	// Fast absent group key -> single SQL NULL group!
	if grpHole == -1 {
		if filter != nil && filter.Active() {
			// SQL NULL never matches an equijoin build filter.
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
		var nullAggs [MaxLateMatGroupAggs]LeafAggAcc
		m, ok, err := v.ExecuteLateMatAgg(query, specs, nullAggs[:len(specs)], sc)
		if err != nil || !ok || m == 0 {
			return m, ok, err
		}
		if !gs.mergeGroup(true, false, 0, nil, int64(m), &nullAggs, specs, maxCard) {
			return 0, false, nil
		}
		return m, true, nil
	}
	// Constant group key -> single constant group!
	if grpHole == -2 {
		off, ln := sc.tplConstOff[len(specs)], sc.tplConstLen[len(specs)]
		rawConst := sc.tplConstBuf[off : off+ln]
		isNull := bytes.Equal(rawConst, []byte("null"))
		isInt := false
		var keyInt int64
		if !isNull {
			if iv, iOK := CanonicalIntValue(rawConst); iOK {
				isInt, keyInt = true, iv
			}
		}
		if filter != nil && filter.Active() {
			if isNull {
				sc.SkippedByTemplate = true
				return 0, true, nil
			}
			if isInt && !filter.MayContainInt64(keyInt) {
				sc.SkippedByTemplate = true
				return 0, true, nil
			}
			if !isInt && !filter.MayContainBytes(rawConst) {
				sc.SkippedByTemplate = true
				return 0, true, nil
			}
		}
		var cAggs [MaxLateMatGroupAggs]LeafAggAcc
		m, ok, err := v.ExecuteLateMatAgg(query, specs, cAggs[:len(specs)], sc)
		if err != nil || !ok || m == 0 {
			return m, ok, err
		}
		if !gs.mergeGroup(isNull, isInt, keyInt, rawConst, int64(m), &cAggs, specs, maxCard) {
			return 0, false, nil
		}
		return m, true, nil
	}

	grpStream, ok := compactProjectionStreamAt(entry, grpHole, entry.rows)
	if !ok {
		return 0, false, nil
	}
	// Determine hash-free flat-array indexing mode.
	var isDictGrp, isCrossFDGrp, isForGrp, isPrefixGrp bool
	var forBase int64
	var pFirst, pStep int64
	switch grpStream.kind {
	case compactStreamDictionary:
		if grpStream.dictCount <= 0 || grpStream.dictCount > maxCard {
			return 0, false, nil
		}
		isDictGrp = true
	case compactStreamCrossFD:
		if !sc.vccRefValid || grpStream.dictCount <= 0 || grpStream.dictCount > maxCard || len(grpStream.data) < vccCrossFDHdrBytes {
			return 0, false, nil
		}
		isCrossFDGrp = true
	case compactStreamFOR:
		if grpStream.dictCount != 0 || len(grpStream.dictDir) != 0 || len(grpStream.dictData) != 0 ||
			!grpStream.validIntegerFORData() || grpStream.width > 12 {
			return 0, false, nil
		}
		if (1 << grpStream.width) > maxCard {
			return 0, false, nil
		}
		forBase = int64(binary.LittleEndian.Uint64(grpStream.data))
		if grpStream.width > 0 {
			maxDelta := (uint64(1) << grpStream.width) - 1
			if forBase >= 0 && maxDelta > uint64(math.MaxInt64)-uint64(forBase) {
				return 0, false, nil
			}
		}
		isForGrp = true
	case compactStreamPrefixInt:
		f, s, pOK := grpStream.barePrefixIntegerArithmetic()
		if !pOK || s < 0 || v.rows > maxCard {
			return 0, false, nil
		}
		pFirst, pStep = f, s
		isPrefixGrp = true
	default:
		return 0, false, nil
	}

	// Push down JoinKeyFilter directly onto encoded group codes/domains before
	// scanning rows or decoding any predicate/aggregate payload columns.
	useJoinFilter := filter != nil && filter.Active()
	var allowedCodes [MaxLateMatGroupCardinality / 64]uint64
	if useJoinFilter {
		if filter.empty {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
		anyAllowed := false
		switch {
		case isDictGrp, isCrossFDGrp:
			for id := range grpStream.dictCount {
				raw, dOK := grpStream.dictionaryEntry(id)
				if !dOK {
					return 0, false, nil
				}
				if bytes.Equal(raw, []byte("null")) {
					continue
				}
				var keep bool
				if iv, iOK := CanonicalIntValue(raw); iOK {
					keep = filter.MayContainInt64(iv)
				} else {
					keep = filter.MayContainBytes(raw)
				}
				if keep {
					allowedCodes[id>>6] |= uint64(1) << (uint(id) & 63)
					anyAllowed = true
				}
			}
		case isForGrp:
			domain := 1 << grpStream.width
			forMax := forBase + int64(domain-1)
			if !filter.MayOverlapInt64Range(forBase, forMax) {
				sc.SkippedByTemplate = true
				return 0, true, nil
			}
			for id := range domain {
				if filter.MayContainInt64(forBase + int64(id)) {
					allowedCodes[id>>6] |= uint64(1) << (uint(id) & 63)
					anyAllowed = true
				}
			}
		case isPrefixGrp:
			if pStep == 0 || (v.rows > 1 && pFirst >= 0 && int64(v.rows-1) <= (math.MaxInt64-pFirst)/pStep) {
				lastVal := pFirst + int64(v.rows-1)*pStep
				if !filter.MayOverlapInt64Range(pFirst, lastVal) {
					sc.SkippedByTemplate = true
					return 0, true, nil
				}
			}
			for id := range v.rows {
				if filter.MayContainInt64(pFirst + int64(id)*pStep) {
					allowedCodes[id>>6] |= uint64(1) << (uint(id) & 63)
					anyAllowed = true
				}
			}
		}
		if !anyAllowed {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}

	// Pre-grow local slot array once per leaf to eliminate per-row bounds checks.
	needLocal := v.rows
	switch {
	case isDictGrp, isCrossFDGrp:
		needLocal = grpStream.dictCount
	case isForGrp:
		needLocal = 1 << grpStream.width
	}
	if needLocal > len(gs.local) {
		gs.growLocal(needLocal - 1)
	}

	gen := gs.nextLocalGen()
	var predOpened uint32
	var orOpened uint32
	var aggOpened uint32
	var aggStreams [MaxLateMatGroupAggs]compactStreamView

	// Lazy helper to open agg streams only when at least one row survives.
	ensureAggStream := func(a int) bool {
		hole := sc.tplAggHoles[a]
		if hole < 0 {
			return true
		}
		bit := uint32(1) << uint(a)
		if aggOpened&bit == 0 {
			s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
			if !ok {
				return false
			}
			aggStreams[a] = s
			aggOpened |= bit
		}
		return true
	}

	for base := 0; base < v.rows; base += 256 {
		chunkRows := min(256, v.rows-base)
		var mask leafSelMask
		mask.setAll(chunkRows)
		for _, pi := range sc.order[:len(preds)] {
			p := &preds[pi]
			hole := sc.tplPredHoles[pi]
			if hole == -1 {
				var pm leafSelMask
				evalMissingPredicate(p, chunkRows, &pm)
				mask.andWith(&pm)
			} else if hole == -2 {
				off, ln := sc.tplConstOff[64+pi], sc.tplConstLen[64+pi]
				if !evalPredicateOnValue(p, sc.tplConstBuf[off:off+ln], true) {
					mask.clear(chunkRows)
				}
			} else {
				bit := uint32(1) << uint(pi)
				if predOpened&bit == 0 {
					s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
					if !ok {
						return 0, false, nil
					}
					sc.predStream[pi] = s
					predOpened |= bit
				}
				v.evalStreamPredicateOnChunk(&sc.predStream[pi], p, base, chunkRows, &mask, sc)
			}
			if mask.isZero() {
				sc.ShortCircuited = true
				break
			}
		}
		if mask.isZero() {
			continue
		}
		if len(orPreds) > 0 {
			var orMask leafSelMask
			orMask.clear(chunkRows)
			for oi := range orPreds {
				p := &orPreds[oi]
				rem := mask
				rem.words[0] &^= orMask.words[0]
				rem.words[1] &^= orMask.words[1]
				rem.words[2] &^= orMask.words[2]
				rem.words[3] &^= orMask.words[3]
				if rem.isZero() {
					break
				}
				hole := sc.tplOrHoles[oi]
				if hole == -1 {
					var pm leafSelMask
					evalMissingPredicate(p, chunkRows, &pm)
					rem.andWith(&pm)
				} else if hole == -2 {
					off, ln := sc.tplConstOff[96+oi], sc.tplConstLen[96+oi]
					if !evalPredicateOnValue(p, sc.tplConstBuf[off:off+ln], true) {
						rem.clear(chunkRows)
					}
				} else {
					bit := uint32(1) << uint(oi)
					if orOpened&bit == 0 {
						s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
						if !ok {
							return 0, false, nil
						}
						sc.orStream[oi] = s
						orOpened |= bit
					}
					v.evalStreamPredicateOnChunk(&sc.orStream[oi], p, base, chunkRows, &rem, sc)
				}
				orMask.orWith(&rem)
			}
			mask.andWith(&orMask)
			if mask.isZero() {
				sc.ShortCircuited = true
				continue
			}
		}

		if useJoinFilter {
			// Reject non-matching rows directly on encoded group codes before
			// decoding any aggregate/payload columns.
			wBits := int(grpStream.width)
			aw := mask.activeWords()
			for wi := range aw {
				w := mask.words[wi]
				kept := uint64(0)
				for w != 0 {
					bit := bits.TrailingZeros64(w)
					w &= w - 1
					row := base + wi*64 + bit
					var code uint32
					switch {
					case isDictGrp:
						if wBits == 8 {
							code = uint32(grpStream.data[row])
						} else if wBits == 0 {
							code = 0
						} else {
							code = uint32(compactReadBits(grpStream.data, row*wBits, wBits))
						}
					case isCrossFDGrp:
						bID, bOK := decodeCrossFDValueIDAt(&grpStream, &sc.vccRefs, sc.vccRefCount, row)
						if !bOK {
							return 0, false, nil
						}
						code = uint32(bID)
					case isForGrp:
						if wBits == 0 {
							code = 0
						} else if wBits == 8 {
							code = uint32(grpStream.data[8+row])
						} else {
							code = uint32(compactReadBits(grpStream.data[8:], row*wBits, wBits))
						}
					case isPrefixGrp:
						code = uint32(row)
					}
					if (allowedCodes[code>>6]>>(uint(code)&63))&1 != 0 {
						kept |= uint64(1) << uint(bit)
					}
				}
				mask.words[wi] = kept
			}
			if mask.isZero() {
				sc.ShortCircuited = true
				continue
			}
		}

		surv := mask.count()
		matched += surv
		fullChunk := surv == chunkRows

		// Open referenced aggregate streams once.
		for a := range specs {
			if specs[a].Op != LeafAggCountStar && !ensureAggStream(a) {
				return 0, false, nil
			}
		}

		// Tight branchless column-at-a-time full-chunk path:
		// 1. Decode group codes[0..chunkRows-1] once (zero hash, zero string decode!).
		// 2. Run one specialized tight loop per aggregate column (no inner switches,
		//    no formatBase10/CanonicalIntValue, no per-row dictionaryEntry!).
		if fullChunk && (isDictGrp || isForGrp || isCrossFDGrp) {
			var codes [256]uint32
			wBits := int(grpStream.width)
			if isCrossFDGrp {
				refHole := int(binary.LittleEndian.Uint16(grpStream.data[0:]))
				refDictCount := int(binary.LittleEndian.Uint16(grpStream.data[2:]))
				excCount := int(binary.LittleEndian.Uint16(grpStream.data[4:]))
				mapWidth := int(grpStream.data[6])
				mapLen := refDictCount * mapWidth
				mapData := grpStream.data[vccCrossFDHdrBytes : vccCrossFDHdrBytes+mapLen]
				excData := grpStream.data[vccCrossFDHdrBytes+mapLen:]
				stride := 2 + mapWidth
				excIdx := 0
				ref := &sc.vccRefs[refHole]
				directRef := ref.kind == compactStreamDictionary
				rw := int(ref.width)
				rData := ref.data
				for i := range chunkRows {
					row := base + i
					var c uint32
					if excCount != 0 {
						if bID, hit := vcc1CrossFDExcSeek(excData, excCount, stride, row, &excIdx); hit {
							if bID >= grpStream.dictCount {
								return 0, false, nil
							}
							c = uint32(bID)
							codes[i] = c
							gs.touchLocal(c, gen).matched++
							continue
						}
					}
					var aID uint32
					if directRef {
						aID = uint32(compactReadBits(rData, row*rw, rw))
					} else {
						var ok bool
						aID, ok = resolveVCC1DictIDAt(&sc.vccRefs, sc.vccRefCount, refHole, row)
						if !ok {
							return 0, false, nil
						}
					}
					if int(aID) >= refDictCount {
						return 0, false, nil
					}
					if mapWidth == 1 {
						c = uint32(mapData[aID])
					} else {
						c = uint32(binary.LittleEndian.Uint16(mapData[int(aID)*2:]))
					}
					if int(c) >= grpStream.dictCount {
						return 0, false, nil
					}
					codes[i] = c
					gs.touchLocal(c, gen).matched++
				}
			} else if isDictGrp {
				gData := grpStream.data
				switch wBits {
				case 8:
					for i := range chunkRows {
						c := uint32(gData[base+i])
						codes[i] = c
						gs.touchLocal(c, gen).matched++
					}
				case 0:
					sl := gs.touchLocal(0, gen)
					sl.matched += int64(chunkRows)
					for i := range chunkRows {
						codes[i] = 0
					}
				default:
					for i := range chunkRows {
						c := uint32(compactReadBits(gData, (base+i)*wBits, wBits))
						codes[i] = c
						gs.touchLocal(c, gen).matched++
					}
				}
			} else {
				gData := grpStream.data[8:]
				switch wBits {
				case 8:
					for i := range chunkRows {
						c := uint32(gData[base+i])
						codes[i] = c
						gs.touchLocal(c, gen).matched++
					}
				case 0:
					sl := gs.touchLocal(0, gen)
					sl.matched += int64(chunkRows)
					for i := range chunkRows {
						codes[i] = 0
					}
				default:
					for i := range chunkRows {
						c := uint32(compactReadBits(gData, (base+i)*wBits, wBits))
						codes[i] = c
						gs.touchLocal(c, gen).matched++
					}
				}
			}

			for a := range specs {
				sp := &specs[a]
				if sp.Op == LeafAggCountStar {
					for i := range gs.activeCount {
						code := gs.activeCodes[i]
						gs.local[code].aggs[a].Count = gs.local[code].matched
					}
					continue
				}
				hole := sc.tplAggHoles[a]
				if hole == -1 {
					continue
				}
				if hole == -2 {
					off, ln := sc.tplConstOff[a], sc.tplConstLen[a]
					rawConst := sc.tplConstBuf[off : off+ln]
					for i := range gs.activeCount {
						code := gs.activeCodes[i]
						if !aggConstantValue(sp, rawConst, int(gs.local[code].matched), &gs.local[code].aggs[a]) {
							return 0, false, nil
						}
					}
					continue
				}
				st := &aggStreams[a]
				// Specialized tight loop 1: linear PrefixInt (1 ADD per row!).
				if (sp.Op == LeafAggCount || sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt) &&
					st.kind == compactStreamPrefixInt {
					if first, step, ok := st.barePrefixIntegerArithmetic(); ok {
						if sp.Op == LeafAggCount {
							for i := range gs.activeCount {
								code := gs.activeCodes[i]
								gs.local[code].aggs[a].Count = gs.local[code].matched
							}
							continue
						}
						iv := first + int64(base)*step
						for i := range chunkRows {
							if !aggAddInt(&gs.local[codes[i]].aggs[a], iv, sp.Op) {
								return 0, false, nil
							}
							iv += step
						}
						continue
					}
				}
				// Specialized tight loop 2: FOR integer (zero framing!).
				if (sp.Op == LeafAggCount || sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt) &&
					st.kind == compactStreamFOR && st.dictCount == 0 && len(st.dictDir) == 0 && len(st.dictData) == 0 && len(st.data) >= 8 {
					if sp.Op == LeafAggCount {
						for i := range gs.activeCount {
							code := gs.activeCodes[i]
							gs.local[code].aggs[a].Count = gs.local[code].matched
						}
						continue
					}
					fBase := int64(binary.LittleEndian.Uint64(st.data))
					vw := int(st.width)
					packed := st.data[8:]
					for i := range chunkRows {
						var iv int64
						if vw == 0 {
							iv = fBase
						} else {
							iv = int64(uint64(fBase) + compactReadBits(packed, (base+i)*vw, vw))
						}
						if !aggAddInt(&gs.local[codes[i]].aggs[a], iv, sp.Op) {
							return 0, false, nil
						}
					}
					continue
				}
				// Specialized tight loop 3: Dictionary COUNT/INT/DEC (pre-parsed <=256 entries once!).
				if st.kind == compactStreamDictionary && st.dictCount <= 256 {
					var nonNull [256]bool
					var dVals [256]int64
					parsed := true
					for id := range st.dictCount {
						de, dOK := st.dictionaryEntry(id)
						if !dOK {
							parsed = false
							break
						}
						if bytes.Equal(de, []byte("null")) {
							continue
						}
						nonNull[id] = true
						switch sp.Op {
						case LeafAggCount:
						case LeafAggSumInt, LeafAggMinInt, LeafAggMaxInt:
							iv, iOK := CanonicalIntValue(de)
							if !iOK {
								parsed = false
							}
							dVals[id] = iv
						case LeafAggSumDecimal, LeafAggMinDecimal, LeafAggMaxDecimal:
							dv, dOK2 := parseDecimalAtScale(de, sp.Scale)
							if !dOK2 {
								parsed = false
							}
							dVals[id] = dv
						default:
							parsed = false
						}
					}
					if parsed {
						vw := int(st.width)
						dData := st.data
						if sp.Op == LeafAggCount {
							for i := range chunkRows {
								id := int(compactReadBits(dData, (base+i)*vw, vw))
								if nonNull[id] {
									gs.local[codes[i]].aggs[a].Count++
								}
							}
						} else {
							for i := range chunkRows {
								id := int(compactReadBits(dData, (base+i)*vw, vw))
								if nonNull[id] {
									acc := &gs.local[codes[i]].aggs[a]
									if sp.Op == LeafAggSumDecimal || sp.Op == LeafAggMinDecimal || sp.Op == LeafAggMaxDecimal {
										acc.Scale = sp.Scale
									}
									if !aggAddInt(acc, dVals[id], sp.Op) {
										return 0, false, nil
									}
								}
							}
						}
						continue
					}
				}
				// Generic column loop fallback (e.g. ALP1, Delta).
				for i := range chunkRows {
					if !aggGroupRow(st, sp, base+i, &gs.local[codes[i]].aggs[a], sc) {
						return 0, false, nil
					}
				}
			}
			continue
		}

		// Masked sparse path (or integer FOR / PrefixInt group keys).
		aw := mask.activeWords()
		wBits := int(grpStream.width)
		for wi := range aw {
			w := mask.words[wi]
			for w != 0 {
				bit := bits.TrailingZeros64(w)
				w &= w - 1
				row := base + wi*64 + bit
				var code uint32
				switch {
				case isDictGrp:
					if wBits == 8 {
						code = uint32(grpStream.data[row])
					} else {
						code = uint32(compactReadBits(grpStream.data, row*wBits, wBits))
					}
				case isCrossFDGrp:
					bID, bOK := decodeCrossFDValueIDAt(&grpStream, &sc.vccRefs, sc.vccRefCount, row)
					if !bOK {
						return 0, false, nil
					}
					code = uint32(bID)
				case isForGrp:
					if wBits == 0 {
						code = 0
					} else {
						code = uint32(compactReadBits(grpStream.data[8:], row*wBits, wBits))
					}
				case isPrefixGrp:
					code = uint32(row)
				}
				sl := gs.touchLocal(code, gen)
				sl.matched++
				for a := range specs {
					sp := &specs[a]
					if sp.Op == LeafAggCountStar {
						sl.aggs[a].Count++
						continue
					}
					hole := sc.tplAggHoles[a]
					if hole == -1 {
						continue
					}
					if hole == -2 {
						off, ln := sc.tplConstOff[a], sc.tplConstLen[a]
						if !aggRawValue(sp, sc.tplConstBuf[off:off+ln], &sl.aggs[a]) {
							return 0, false, nil
						}
						continue
					}
					if !aggGroupRow(&aggStreams[a], sp, row, &sl.aggs[a], sc) {
						return 0, false, nil
					}
				}
			}
		}
	}

	// Decode group key bytes ONLY ONCE per active group at the very end!
	for i := range gs.activeCount {
		code := gs.activeCodes[i]
		sl := &gs.local[code]
		switch {
		case isDictGrp, isCrossFDGrp:
			raw, ok := grpStream.dictionaryEntry(int(code))
			if !ok {
				return 0, false, nil
			}
			isNull := bytes.Equal(raw, []byte("null"))
			isInt := false
			var keyInt int64
			if !isNull {
				if iv, iOK := CanonicalIntValue(raw); iOK {
					isInt, keyInt = true, iv
				}
			}
			if !gs.mergeGroup(isNull, isInt, keyInt, raw, sl.matched, &sl.aggs, specs, maxCard) {
				return 0, false, nil
			}
		case isForGrp:
			if !gs.mergeGroup(false, true, forBase+int64(code), nil, sl.matched, &sl.aggs, specs, maxCard) {
				return 0, false, nil
			}
		case isPrefixGrp:
			val := pFirst + int64(code)*pStep
			if !gs.mergeGroup(false, true, val, nil, sl.matched, &sl.aggs, specs, maxCard) {
				return 0, false, nil
			}
		}
	}
	return matched, true, nil
}

func aggGroupRow(st *compactStreamView, sp *LeafAggSpec, row int, acc *LeafAggAcc, sc *LateMatScratch) bool {
	if st.kind == compactStreamCrossDelta || st.kind == compactStreamCrossFD {
		return vcc1AggStreamRow(st, sp, row, acc, sc)
	}
	if sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt {
		if st.kind == compactStreamPrefixInt {
			if first, step, ok := st.barePrefixIntegerArithmetic(); ok {
				return aggAddInt(acc, first+int64(row)*step, sp.Op)
			}
		}
		if iv, ok := compactStreamIntegerValue(st, row); ok {
			return aggAddInt(acc, iv, sp.Op)
		}
	}
	if sp.Op == LeafAggCount {
		switch st.kind {
		case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack, compactStreamPrefixInt, compactStreamRankAffine:
			acc.Count++
			return true
		case compactStreamDictionary:
			id := int(compactReadBits(st.data, row*int(st.width), int(st.width)))
			raw, ok := st.dictionaryEntry(id)
			if !ok {
				return false
			}
			if !bytes.Equal(raw, []byte("null")) {
				acc.Count++
			}
			return true
		}
	}
	if (sp.Op == LeafAggSumDecimal || sp.Op == LeafAggMinDecimal || sp.Op == LeafAggMaxDecimal) &&
		st.kind == compactStreamStructural && openStructuralColumnInto(&sc.colCache, st.data, false) == nil &&
		sc.colCache.kind == StructuralALP {
		alp := &sc.colCache.alp
		if alp.mode == ALPModeDecimalFOR && alp.scale <= sp.Scale && (alp.excCount == 0 || alp.findExcIndex(uint32(row)) < 0) {
			factor, ok := pow10Int64(int(sp.Scale - alp.scale))
			if !ok {
				return false
			}
			wBits := int(alp.width)
			at := (row / 8) * wBits
			skip := row & 7
			var tmp [8]int64
			bn := columnbatch.PackedByteLen(skip+1, wBits)
			columnbatch.UnpackFORInt64(tmp[:skip+1], alp.packed[at:at+bn], alp.base, wBits)
			scaled, ok := checkedScaleInt64(tmp[skip], factor)
			if !ok {
				return false
			}
			acc.Scale = sp.Scale
			return aggAddInt(acc, scaled, sp.Op)
		}
	}
	return aggStreamRow(st, sp, row, acc, sc)
}
