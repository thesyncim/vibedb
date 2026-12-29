package query

import (
	"bytes"
	"errors"
	"hash/maphash"
)

// DefaultPinnedDimCacheMaxEntries bounds the default number of immutable
// snapshot-pinned dimension hash tables retained concurrently by a
// PinnedDimJoinCache.
const DefaultPinnedDimCacheMaxEntries = 64

// pinnedKeyFlagIsInt marks a pinnedDimKeyMeta entry as a canonical exact int64
// stored directly in ival with zero bytes referenced in keyBytes.
const pinnedKeyFlagIsInt uint8 = 1 << 0

// ErrPinnedDimInputMismatch is returned when keys and rows slice lengths differ.
var ErrPinnedDimInputMismatch = errors.New("query: pinned dim cache keys/rows length mismatch")

// PinnedDimCacheKey uniquely stamps an immutable cached dimension hash table to
// a specific table ID, visible MVCC/snapshot generation, and join-key column mask.
type PinnedDimCacheKey struct {
	TableID    uint64
	VisibleGen uint64
	KeyColMask uint64
}

// pinnedDimKeyMeta is a compact, 100% pointer-free (noscan) 24-byte key record
// addressing optional variable-length canonical bytes inside PinnedDimTable.keyBytes.
type pinnedDimKeyMeta struct {
	ival   int64
	offset uint32
	length uint32
	kind   uint8
	flags  uint8
	_      uint16
}

// PinnedDimTable is an immutable, concurrent-read-safe, 100% pointer-free
// (noscan) dimension hash table paired with a blocked SIMD Bloom filter
// (reusing joinBloom AVX2/NEON/scalar kernels).
//
// Once constructed and published into a PinnedDimJoinCache, every field and
// backing slice is strictly read-only. Concurrent readers holding a pointer
// remain safe even after cache invalidation removes the entry from future lookups.
type PinnedDimTable struct {
	key      PinnedDimCacheKey
	seed     maphash.Seed
	mask     uint32
	allInt64 bool
	bloomOn  bool

	// Parallel 100% noscan arrays (zero Go pointers in any element type).
	buckets  []int32
	next     []int32
	rows     []uint64
	intKeys  []int64
	keyMeta  []pinnedDimKeyMeta
	keyBytes []byte

	// Read-only blocked SIMD Bloom filter populated using the exact canonical
	// hashes stored in buckets. Safe for concurrent probes across goroutines.
	bloom joinBloom
}

// Key returns the snapshot-pinned identity stamp of this immutable dimension table.
func (t *PinnedDimTable) Key() PinnedDimCacheKey { return t.key }

// Len returns the number of dimension entries stored in t.
func (t *PinnedDimTable) Len() int { return len(t.rows) }

// AllInt64 reports whether t uses the canonical int64 fast path.
func (t *PinnedDimTable) AllInt64() bool { return t.allInt64 }

// BloomActive reports whether the SIMD blocked Bloom filter is enabled on t.
func (t *PinnedDimTable) BloomActive() bool { return t.bloom.active }

// BloomInserted returns the number of keys inserted into t's Bloom filter.
func (t *PinnedDimTable) BloomInserted() uint64 { return t.bloom.inserted }

// ApproxBytes returns the total payload footprint of t's flat noscan buffers.
func (t *PinnedDimTable) ApproxBytes() int {
	if t == nil {
		return 0
	}
	return len(t.buckets)*4 +
		len(t.next)*4 +
		len(t.rows)*8 +
		len(t.intKeys)*8 +
		len(t.keyMeta)*24 +
		len(t.keyBytes) +
		len(t.bloom.blocks)*32
}

// PinnedDimProbeScratch holds caller-owned reusable flat buffers so batch Bloom
// + exact probe execution runs with 0 B/op, 0 allocs/op warm.
type PinnedDimProbeScratch struct {
	hashes   []uint64
	admitted []uint32
	outRows  []uint64
	outFound []bool
}

// Prepare ensures scratch capacity for batches of up to batchLen probe keys.
func (s *PinnedDimProbeScratch) Prepare(batchLen int) {
	if cap(s.hashes) < batchLen {
		s.hashes = make([]uint64, batchLen)
	}
	if cap(s.admitted) < batchLen {
		s.admitted = make([]uint32, batchLen)
	}
	if cap(s.outRows) < batchLen {
		s.outRows = make([]uint64, batchLen)
	}
	if cap(s.outFound) < batchLen {
		s.outFound = make([]bool, batchLen)
	}
}

func newPinnedDimTable(key PinnedDimCacheKey, buckets int, rows []uint64, allInt64 bool) *PinnedDimTable {
	t := &PinnedDimTable{
		key:      key,
		seed:     maphash.MakeSeed(),
		mask:     uint32(buckets - 1),
		allInt64: allInt64,
		buckets:  make([]int32, buckets),
		next:     make([]int32, len(rows)),
		rows:     make([]uint64, len(rows)),
	}
	fillSlice(t.buckets, joinBuildEmpty)
	copy(t.rows, rows)
	return t
}

func (t *PinnedDimTable) finalizeBloom(bloomHashes []uint64) {
	if len(bloomHashes) > 0 {
		t.bloom.reset(len(bloomHashes))
		t.bloom.insertBatch(bloomHashes)
		t.bloomOn = true
	}
}

func (t *PinnedDimTable) linkInt64Entries(keys []int64, bloomEnabled bool) {
	n := len(keys)
	useBloom := bloomEnabled && n >= joinBuildBloomMinEntries
	var bloomHashes []uint64
	if useBloom {
		bloomHashes = make([]uint64, 0, n)
	}
	// Link back-to-front so forward chain traversal yields ascending entry order.
	for i := n - 1; i >= 0; i-- {
		h := hashExactJoinInt64(t.seed, keys[i])
		if useBloom {
			bloomHashes = append(bloomHashes, h)
		}
		slot := uint32(h) & t.mask
		t.next[i] = t.buckets[slot]
		t.buckets[slot] = int32(i)
	}
	t.finalizeBloom(bloomHashes)
}

func (t *PinnedDimTable) linkMetaEntries(bloomEnabled bool) {
	n := len(t.keyMeta)
	useBloom := bloomEnabled && n >= joinBuildBloomMinEntries
	var bloomHashes []uint64
	if useBloom {
		bloomHashes = make([]uint64, 0, n)
	}
	// Link back-to-front so forward chain traversal yields ascending entry order.
	for i := n - 1; i >= 0; i-- {
		m := t.keyMeta[i]
		if scalarKind(m.kind) == kindNull {
			t.next[i] = joinBuildEmpty
			continue
		}
		h := t.hashMeta(m)
		if useBloom {
			bloomHashes = append(bloomHashes, h)
		}
		slot := uint32(h) & t.mask
		t.next[i] = t.buckets[slot]
		t.buckets[slot] = int32(i)
	}
	t.finalizeBloom(bloomHashes)
}

// BuildPinnedDimTableFromInt64 constructs an immutable noscan dimension hash
// table and optional blocked SIMD Bloom filter over canonical int64 keys.
// Bucket chains are linked back-to-front so probes emit matching rows in
// ascending input order.
func BuildPinnedDimTableFromInt64(
	key PinnedDimCacheKey,
	keys []int64,
	rows []uint64,
	bloomEnabled bool,
) (*PinnedDimTable, error) {
	if len(keys) != len(rows) {
		return nil, ErrPinnedDimInputMismatch
	}
	n := len(keys)
	buckets, err := joinBuildBuckets(n)
	if err != nil {
		return nil, err
	}
	t := newPinnedDimTable(key, buckets, rows, true)
	t.intKeys = make([]int64, n)
	copy(t.intKeys, keys)
	t.linkInt64Entries(keys, bloomEnabled)
	return t, nil
}

// BuildPinnedDimTableFromScalars constructs an immutable noscan dimension hash
// table and optional blocked SIMD Bloom filter over general typed scalars.
// Numbers normalize exact int64 spellings (e.g. 1, 1.0, 10e-1) to a single
// canonical hash; NULL keys are retained as unmatchable entries matching SQL
// equality semantics.
func BuildPinnedDimTableFromScalars(
	key PinnedDimCacheKey,
	cells []scalar,
	rows []uint64,
	bloomEnabled bool,
) (*PinnedDimTable, error) {
	if len(cells) != len(rows) {
		return nil, ErrPinnedDimInputMismatch
	}
	n := len(cells)
	buckets, err := joinBuildBuckets(n)
	if err != nil {
		return nil, err
	}

	// Detect if every non-empty row is a canonical exact int64 so we can take
	// the leanest noscan representation with zero keyMeta/keyBytes overhead.
	if n > 0 {
		allInt := true
		for i := range cells {
			if cells[i].kind != kindNumber || !cells[i].isInt {
				allInt = false
				break
			}
		}
		if allInt {
			intKeys := make([]int64, n)
			for i := range cells {
				intKeys[i] = cells[i].ival
			}
			return BuildPinnedDimTableFromInt64(key, intKeys, rows, bloomEnabled)
		}
	}

	var totalBytes int
	for i := range cells {
		c := cells[i]
		switch c.kind {
		case kindString:
			totalBytes += len(c.sval)
		case kindNumber:
			if _, ok := scalarExactInt64(c); !ok {
				totalBytes += len(c.num)
			}
		case kindNull, kindBool:
		default:
			totalBytes += len(c.raw)
		}
	}

	t := newPinnedDimTable(key, buckets, rows, false)
	t.keyMeta = make([]pinnedDimKeyMeta, n)
	t.keyBytes = make([]byte, 0, totalBytes)

	for i := range cells {
		c := cells[i]
		m := pinnedDimKeyMeta{kind: uint8(c.kind)}
		switch c.kind {
		case kindNull:
		case kindBool:
			if c.bval {
				m.ival = 1
			}
		case kindNumber:
			if iv, ok := scalarExactInt64(c); ok {
				m.ival = iv
				m.flags = pinnedKeyFlagIsInt
			} else {
				m.offset = uint32(len(t.keyBytes))
				m.length = uint32(len(c.num))
				t.keyBytes = append(t.keyBytes, c.num...)
			}
		case kindString:
			m.offset = uint32(len(t.keyBytes))
			m.length = uint32(len(c.sval))
			t.keyBytes = append(t.keyBytes, c.sval...)
		default:
			m.offset = uint32(len(t.keyBytes))
			m.length = uint32(len(c.raw))
			t.keyBytes = append(t.keyBytes, c.raw...)
		}
		t.keyMeta[i] = m
	}

	t.linkMetaEntries(bloomEnabled)
	return t, nil
}

func (t *PinnedDimTable) hashMeta(m pinnedDimKeyMeta) uint64 {
	switch scalarKind(m.kind) {
	case kindBool:
		if m.ival != 0 {
			return joinHashTrue
		}
		return joinHashFalse
	case kindNumber:
		if m.flags&pinnedKeyFlagIsInt != 0 {
			return hashExactJoinInt64(t.seed, m.ival)
		}
		return hashExactJoinNumber(t.seed, t.keyBytes[m.offset:m.offset+m.length])
	case kindString:
		return maphash.Bytes(t.seed, t.keyBytes[m.offset:m.offset+m.length])
	default:
		return maphash.Bytes(t.seed, t.keyBytes[m.offset:m.offset+m.length])
	}
}

func (t *PinnedDimTable) matchEntryInt64(i int, key int64) bool {
	if t.allInt64 {
		return t.intKeys[i] == key
	}
	m := t.keyMeta[i]
	return scalarKind(m.kind) == kindNumber && m.flags&pinnedKeyFlagIsInt != 0 && m.ival == key
}

func (t *PinnedDimTable) bloomAdmits(h uint64) bool {
	if !t.bloomOn {
		return true
	}
	return t.bloom.blocks[uint32(h>>32)&t.bloom.mask].test(uint32(h))
}

func (t *PinnedDimTable) probeInt64Bucket(key int64) (int32, bool) {
	if t == nil || len(t.rows) == 0 {
		return joinBuildEmpty, false
	}
	h := hashExactJoinInt64(t.seed, key)
	if !t.bloomAdmits(h) {
		return joinBuildEmpty, false
	}
	return t.buckets[uint32(h)&t.mask], true
}

func (t *PinnedDimTable) probeScalarBucket(cell scalar) (int32, bool) {
	h := hashJoinValue(t.seed, cell)
	if !t.bloomAdmits(h) {
		return joinBuildEmpty, false
	}
	return t.buckets[uint32(h)&t.mask], true
}

func (t *PinnedDimTable) metaMatchesScalar(m pinnedDimKeyMeta, cell scalar) bool {
	k := scalarKind(m.kind)
	if k == kindNull || cell.kind == kindNull || k != cell.kind {
		return false
	}
	switch k {
	case kindBool:
		return (m.ival != 0) == cell.bval
	case kindNumber:
		if m.flags&pinnedKeyFlagIsInt != 0 {
			iv, ok := scalarExactInt64(cell)
			return ok && m.ival == iv
		}
		return compareScalar(scalar{kind: kindNumber, num: t.keyBytes[m.offset : m.offset+m.length]}, cell) == 0
	case kindString:
		return string(t.keyBytes[m.offset:m.offset+m.length]) == cell.sval
	default:
		return bytes.Equal(t.keyBytes[m.offset:m.offset+m.length], cell.raw)
	}
}

// HasInt64 reports whether key matches at least one row in t.
// Zero heap allocations; read-only and safe for concurrent calls.
func (t *PinnedDimTable) HasInt64(key int64) bool {
	_, ok := t.ProbeInt64(key)
	return ok
}

// ProbeInt64 returns the first matching row (in ascending input order) for key.
// Zero heap allocations; read-only and safe for concurrent calls.
func (t *PinnedDimTable) ProbeInt64(key int64) (uint64, bool) {
	head, ok := t.probeInt64Bucket(key)
	if !ok {
		return 0, false
	}
	for i := head; i != joinBuildEmpty; i = t.next[i] {
		if t.matchEntryInt64(int(i), key) {
			return t.rows[i], true
		}
	}
	return 0, false
}

// AppendMatchesInt64 appends every matching dimension row for key in ascending
// input order. Zero heap allocations once dst has sufficient capacity.
func (t *PinnedDimTable) AppendMatchesInt64(dst []uint64, key int64) []uint64 {
	head, ok := t.probeInt64Bucket(key)
	if !ok {
		return dst
	}
	for i := head; i != joinBuildEmpty; i = t.next[i] {
		if t.matchEntryInt64(int(i), key) {
			dst = append(dst, t.rows[i])
		}
	}
	return dst
}

func (t *PinnedDimTable) probeInt64At(idx int, key int64, hash uint64, outRows []uint64, outFound []bool) int {
	for i := t.buckets[uint32(hash)&t.mask]; i != joinBuildEmpty; i = t.next[i] {
		if t.matchEntryInt64(int(i), key) {
			outRows[idx], outFound[idx] = t.rows[i], true
			return 1
		}
	}
	return 0
}

// ProbeInt64Batch runs a SIMD blocked-Bloom pre-filter followed by exact bucket
// chain probes ONLY for Bloom-admitted keys. Writes per-position match status
// into sc.outFound[:len(keys)] and first matched row into sc.outRows[:len(keys)].
// Returns the exact count of matched probe keys. Zero heap allocations warm.
func (t *PinnedDimTable) ProbeInt64Batch(keys []int64, sc *PinnedDimProbeScratch) int {
	n := len(keys)
	if t == nil || n == 0 {
		return 0
	}
	sc.Prepare(n)
	hashes, outRows, outFound := sc.hashes[:n], sc.outRows[:n], sc.outFound[:n]
	clear(outFound)
	if len(t.rows) == 0 {
		return 0
	}
	hashInt64Chunk(t.seed, keys, hashes)
	matched := 0
	if t.bloomOn {
		for _, idx := range t.bloom.selectAdmitted(hashes, sc.admitted[:n], nil) {
			matched += t.probeInt64At(int(idx), keys[idx], hashes[idx], outRows, outFound)
		}
		return matched
	}
	for idx, k := range keys {
		matched += t.probeInt64At(idx, k, hashes[idx], outRows, outFound)
	}
	return matched
}

// HasInt64Batch returns the number of keys matching at least one dimension row,
// recording per-key results in sc.outFound[:len(keys)]. Zero heap allocations warm.
func (t *PinnedDimTable) HasInt64Batch(keys []int64, sc *PinnedDimProbeScratch) int {
	return t.ProbeInt64Batch(keys, sc)
}

// HasScalar reports whether cell matches at least one row in t.
// NULL never matches. Zero heap allocations; read-only and safe for concurrent calls.
func (t *PinnedDimTable) HasScalar(cell scalar) bool {
	_, ok := t.ProbeScalar(cell)
	return ok
}

// AppendMatchesScalar appends every matching dimension row for cell in ascending
// input order. NULL never matches. Zero heap allocations once dst has capacity.
func (t *PinnedDimTable) AppendMatchesScalar(dst []uint64, cell scalar) []uint64 {
	if t == nil || len(t.rows) == 0 || cell.kind == kindNull {
		return dst
	}
	if t.allInt64 {
		if iv, ok := scalarExactInt64(cell); ok {
			return t.AppendMatchesInt64(dst, iv)
		}
		return dst
	}
	head, ok := t.probeScalarBucket(cell)
	if !ok {
		return dst
	}
	for i := head; i != joinBuildEmpty; i = t.next[i] {
		if t.metaMatchesScalar(t.keyMeta[i], cell) {
			dst = append(dst, t.rows[i])
		}
	}
	return dst
}

// ProbeScalar returns the first matching row (ascending input order) for cell.
func (t *PinnedDimTable) ProbeScalar(cell scalar) (uint64, bool) {
	if t == nil || len(t.rows) == 0 || cell.kind == kindNull {
		return 0, false
	}
	if t.allInt64 {
		iv, ok := scalarExactInt64(cell)
		if !ok {
			return 0, false
		}
		return t.ProbeInt64(iv)
	}
	head, ok := t.probeScalarBucket(cell)
	if !ok {
		return 0, false
	}
	for i := head; i != joinBuildEmpty; i = t.next[i] {
		if t.metaMatchesScalar(t.keyMeta[i], cell) {
			return t.rows[i], true
		}
	}
	return 0, false
}
