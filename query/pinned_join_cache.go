package query

import (
	"bytes"
	"errors"
	"hash/maphash"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/filterterm"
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

	seed := maphash.MakeSeed()
	t := &PinnedDimTable{
		key:      key,
		seed:     seed,
		mask:     uint32(buckets - 1),
		allInt64: true,
		buckets:  make([]int32, buckets),
		next:     make([]int32, n),
		rows:     make([]uint64, n),
		intKeys:  make([]int64, n),
	}
	for i := range t.buckets {
		t.buckets[i] = joinBuildEmpty
	}
	copy(t.rows, rows)
	copy(t.intKeys, keys)

	useBloom := bloomEnabled && n >= joinBuildBloomMinEntries
	var bloomHashes []uint64
	if useBloom {
		bloomHashes = make([]uint64, n)
	}

	// Link back-to-front so forward chain traversal yields ascending entry order.
	for i := n - 1; i >= 0; i-- {
		h := hashExactJoinInt64(seed, keys[i])
		if useBloom {
			bloomHashes[i] = h
		}
		slot := uint32(h) & t.mask
		t.next[i] = t.buckets[slot]
		t.buckets[slot] = int32(i)
	}
	if useBloom {
		t.bloom.reset(n)
		t.bloom.insertBatch(bloomHashes)
		t.bloomOn = true
	}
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

	seed := maphash.MakeSeed()
	var totalBytes int
	for i := range cells {
		c := cells[i]
		switch c.kind {
		case kindString:
			totalBytes += len(c.sval)
		case kindNumber:
			if !c.isInt {
				if _, ok := parseExactInt64JSON(c.num); !ok {
					d := filterterm.ParseDecimal(c.num)
					if _, ok := decimalToExactInt64(&d); !ok {
						totalBytes += len(c.num)
					}
				}
			}
		case kindNull, kindBool:
		default:
			totalBytes += len(c.raw)
		}
	}

	t := &PinnedDimTable{
		key:      key,
		seed:     seed,
		mask:     uint32(buckets - 1),
		allInt64: false,
		buckets:  make([]int32, buckets),
		next:     make([]int32, n),
		rows:     make([]uint64, n),
		keyMeta:  make([]pinnedDimKeyMeta, n),
		keyBytes: make([]byte, 0, totalBytes),
	}
	for i := range t.buckets {
		t.buckets[i] = joinBuildEmpty
	}
	copy(t.rows, rows)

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
			if c.isInt {
				m.ival = c.ival
				m.flags = pinnedKeyFlagIsInt
			} else if iv, ok := parseExactInt64JSON(c.num); ok {
				m.ival = iv
				m.flags = pinnedKeyFlagIsInt
			} else {
				d := filterterm.ParseDecimal(c.num)
				if iv, ok := decimalToExactInt64(&d); ok {
					m.ival = iv
					m.flags = pinnedKeyFlagIsInt
				} else {
					m.offset = uint32(len(t.keyBytes))
					m.length = uint32(len(c.num))
					t.keyBytes = append(t.keyBytes, c.num...)
				}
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

	useBloom := bloomEnabled && n >= joinBuildBloomMinEntries
	var bloomHashes []uint64
	if useBloom {
		bloomHashes = make([]uint64, 0, n)
	}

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
	if useBloom && len(bloomHashes) > 0 {
		t.bloom.reset(len(bloomHashes))
		t.bloom.insertBatch(bloomHashes)
		t.bloomOn = true
	}
	return t, nil
}

func (t *PinnedDimTable) hashMeta(m pinnedDimKeyMeta) uint64 {
	switch scalarKind(m.kind) {
	case kindBool:
		if m.ival != 0 {
			return 0x9e3779b97f4a7c15
		}
		return 0xbf58476d1ce4e5b9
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

func (t *PinnedDimTable) metaMatchesScalar(m pinnedDimKeyMeta, cell scalar) bool {
	k := scalarKind(m.kind)
	if k == kindNull || cell.kind == kindNull {
		return false
	}
	if k != cell.kind {
		return false
	}
	switch k {
	case kindBool:
		return (m.ival != 0) == cell.bval
	case kindNumber:
		if m.flags&pinnedKeyFlagIsInt != 0 {
			if cell.isInt {
				return m.ival == cell.ival
			}
			if iv, ok := parseExactInt64JSON(cell.num); ok {
				return m.ival == iv
			}
			d := filterterm.ParseDecimal(cell.num)
			if iv, ok := decimalToExactInt64(&d); ok {
				return m.ival == iv
			}
			return false
		}
		b := t.keyBytes[m.offset : m.offset+m.length]
		return compareScalar(scalar{kind: kindNumber, num: b}, cell) == 0
	case kindString:
		return string(t.keyBytes[m.offset:m.offset+m.length]) == cell.sval
	default:
		return bytes.Equal(t.keyBytes[m.offset:m.offset+m.length], cell.raw)
	}
}

// HasInt64 reports whether key matches at least one row in t.
// Zero heap allocations; read-only and safe for concurrent calls.
func (t *PinnedDimTable) HasInt64(key int64) bool {
	if t == nil || len(t.rows) == 0 {
		return false
	}
	h := hashExactJoinInt64(t.seed, key)
	if t.bloomOn {
		blk := &t.bloom.blocks[uint32(h>>32)&t.bloom.mask]
		if !joinBloomTestBlock(blk, uint32(h)) {
			return false
		}
	}
	slot := uint32(h) & t.mask
	if t.allInt64 {
		for i := t.buckets[slot]; i != joinBuildEmpty; i = t.next[i] {
			if t.intKeys[i] == key {
				return true
			}
		}
		return false
	}
	for i := t.buckets[slot]; i != joinBuildEmpty; i = t.next[i] {
		m := t.keyMeta[i]
		if scalarKind(m.kind) == kindNumber && m.flags&pinnedKeyFlagIsInt != 0 && m.ival == key {
			return true
		}
	}
	return false
}

// ProbeInt64 returns the first matching row (in ascending input order) for key.
// Zero heap allocations; read-only and safe for concurrent calls.
func (t *PinnedDimTable) ProbeInt64(key int64) (uint64, bool) {
	if t == nil || len(t.rows) == 0 {
		return 0, false
	}
	h := hashExactJoinInt64(t.seed, key)
	if t.bloomOn {
		blk := &t.bloom.blocks[uint32(h>>32)&t.bloom.mask]
		if !joinBloomTestBlock(blk, uint32(h)) {
			return 0, false
		}
	}
	slot := uint32(h) & t.mask
	if t.allInt64 {
		for i := t.buckets[slot]; i != joinBuildEmpty; i = t.next[i] {
			if t.intKeys[i] == key {
				return t.rows[i], true
			}
		}
		return 0, false
	}
	for i := t.buckets[slot]; i != joinBuildEmpty; i = t.next[i] {
		m := t.keyMeta[i]
		if scalarKind(m.kind) == kindNumber && m.flags&pinnedKeyFlagIsInt != 0 && m.ival == key {
			return t.rows[i], true
		}
	}
	return 0, false
}

// AppendMatchesInt64 appends every matching dimension row for key in ascending
// input order. Zero heap allocations once dst has sufficient capacity.
func (t *PinnedDimTable) AppendMatchesInt64(dst []uint64, key int64) []uint64 {
	if t == nil || len(t.rows) == 0 {
		return dst
	}
	h := hashExactJoinInt64(t.seed, key)
	if t.bloomOn {
		blk := &t.bloom.blocks[uint32(h>>32)&t.bloom.mask]
		if !joinBloomTestBlock(blk, uint32(h)) {
			return dst
		}
	}
	slot := uint32(h) & t.mask
	if t.allInt64 {
		for i := t.buckets[slot]; i != joinBuildEmpty; i = t.next[i] {
			if t.intKeys[i] == key {
				dst = append(dst, t.rows[i])
			}
		}
		return dst
	}
	for i := t.buckets[slot]; i != joinBuildEmpty; i = t.next[i] {
		m := t.keyMeta[i]
		if scalarKind(m.kind) == kindNumber && m.flags&pinnedKeyFlagIsInt != 0 && m.ival == key {
			dst = append(dst, t.rows[i])
		}
	}
	return dst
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
	hashes := sc.hashes[:n]
	outRows := sc.outRows[:n]
	outFound := sc.outFound[:n]
	clear(outFound)

	if len(t.rows) == 0 {
		return 0
	}
	seed := t.seed
	for i, k := range keys {
		hashes[i] = hashExactJoinInt64(seed, k)
	}

	matched := 0
	mask := t.mask
	if t.bloomOn {
		admitted := t.bloom.selectAdmitted(hashes, sc.admitted[:n], nil)
		if t.allInt64 {
			for _, idx := range admitted {
				k := keys[idx]
				for i := t.buckets[uint32(hashes[idx])&mask]; i != joinBuildEmpty; i = t.next[i] {
					if t.intKeys[i] == k {
						outRows[idx] = t.rows[i]
						outFound[idx] = true
						matched++
						break
					}
				}
			}
		} else {
			for _, idx := range admitted {
				k := keys[idx]
				for i := t.buckets[uint32(hashes[idx])&mask]; i != joinBuildEmpty; i = t.next[i] {
					m := t.keyMeta[i]
					if scalarKind(m.kind) == kindNumber && m.flags&pinnedKeyFlagIsInt != 0 && m.ival == k {
						outRows[idx] = t.rows[i]
						outFound[idx] = true
						matched++
						break
					}
				}
			}
		}
		return matched
	}

	if t.allInt64 {
		for idx, k := range keys {
			for i := t.buckets[uint32(hashes[idx])&mask]; i != joinBuildEmpty; i = t.next[i] {
				if t.intKeys[i] == k {
					outRows[idx] = t.rows[i]
					outFound[idx] = true
					matched++
					break
				}
			}
		}
	} else {
		for idx, k := range keys {
			for i := t.buckets[uint32(hashes[idx])&mask]; i != joinBuildEmpty; i = t.next[i] {
				m := t.keyMeta[i]
				if scalarKind(m.kind) == kindNumber && m.flags&pinnedKeyFlagIsInt != 0 && m.ival == k {
					outRows[idx] = t.rows[i]
					outFound[idx] = true
					matched++
					break
				}
			}
		}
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
	if t == nil || len(t.rows) == 0 || cell.kind == kindNull {
		return false
	}
	if t.allInt64 {
		if cell.kind != kindNumber {
			return false
		}
		if cell.isInt {
			return t.HasInt64(cell.ival)
		}
		if iv, ok := parseExactInt64JSON(cell.num); ok {
			return t.HasInt64(iv)
		}
		d := filterterm.ParseDecimal(cell.num)
		if iv, ok := decimalToExactInt64(&d); ok {
			return t.HasInt64(iv)
		}
		return false
	}
	h := hashJoinValue(t.seed, cell)
	if t.bloomOn {
		blk := &t.bloom.blocks[uint32(h>>32)&t.bloom.mask]
		if !joinBloomTestBlock(blk, uint32(h)) {
			return false
		}
	}
	for i := t.buckets[uint32(h)&t.mask]; i != joinBuildEmpty; i = t.next[i] {
		if t.metaMatchesScalar(t.keyMeta[i], cell) {
			return true
		}
	}
	return false
}

// AppendMatchesScalar appends every matching dimension row for cell in ascending
// input order. NULL never matches. Zero heap allocations once dst has capacity.
func (t *PinnedDimTable) AppendMatchesScalar(dst []uint64, cell scalar) []uint64 {
	if t == nil || len(t.rows) == 0 || cell.kind == kindNull {
		return dst
	}
	if t.allInt64 {
		if cell.kind != kindNumber {
			return dst
		}
		if cell.isInt {
			return t.AppendMatchesInt64(dst, cell.ival)
		}
		if iv, ok := parseExactInt64JSON(cell.num); ok {
			return t.AppendMatchesInt64(dst, iv)
		}
		d := filterterm.ParseDecimal(cell.num)
		if iv, ok := decimalToExactInt64(&d); ok {
			return t.AppendMatchesInt64(dst, iv)
		}
		return dst
	}
	h := hashJoinValue(t.seed, cell)
	if t.bloomOn {
		blk := &t.bloom.blocks[uint32(h>>32)&t.bloom.mask]
		if !joinBloomTestBlock(blk, uint32(h)) {
			return dst
		}
	}
	for i := t.buckets[uint32(h)&t.mask]; i != joinBuildEmpty; i = t.next[i] {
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
		if cell.kind != kindNumber {
			return 0, false
		}
		if cell.isInt {
			return t.ProbeInt64(cell.ival)
		}
		if iv, ok := parseExactInt64JSON(cell.num); ok {
			return t.ProbeInt64(iv)
		}
		d := filterterm.ParseDecimal(cell.num)
		if iv, ok := decimalToExactInt64(&d); ok {
			return t.ProbeInt64(iv)
		}
		return 0, false
	}
	h := hashJoinValue(t.seed, cell)
	if t.bloomOn {
		blk := &t.bloom.blocks[uint32(h>>32)&t.bloom.mask]
		if !joinBloomTestBlock(blk, uint32(h)) {
			return 0, false
		}
	}
	for i := t.buckets[uint32(h)&t.mask]; i != joinBuildEmpty; i = t.next[i] {
		if t.metaMatchesScalar(t.keyMeta[i], cell) {
			return t.rows[i], true
		}
	}
	return 0, false
}

// pinnedDimSlot is one entry inside the immutable open-addressed directory.
type pinnedDimSlot struct {
	key   PinnedDimCacheKey
	table *PinnedDimTable
	seq   uint64
}

// pinnedDimDir is an immutable copy-on-write snapshot of the cache directory.
type pinnedDimDir struct {
	slots []pinnedDimSlot
	mask  uint64
	count int
}

func hashPinnedDimKey(k PinnedDimCacheKey) uint64 {
	x := k.TableID*0x9e3779b97f4a7c15 ^ k.VisibleGen*0xbf58476d1ce4e5b9 ^ k.KeyColMask*0x94d049bb133111eb
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func newPinnedDimDir(capacity int) *pinnedDimDir {
	size := 8
	for size < capacity*2 {
		size <<= 1
	}
	return &pinnedDimDir{
		slots: make([]pinnedDimSlot, size),
		mask:  uint64(size - 1),
	}
}

func (d *pinnedDimDir) get(key PinnedDimCacheKey) *PinnedDimTable {
	if d == nil || d.count == 0 {
		return nil
	}
	idx := hashPinnedDimKey(key) & d.mask
	for {
		s := &d.slots[idx]
		if s.table == nil {
			return nil
		}
		if s.key == key {
			return s.table
		}
		idx = (idx + 1) & d.mask
	}
}

func (d *pinnedDimDir) put(slot pinnedDimSlot) {
	idx := hashPinnedDimKey(slot.key) & d.mask
	for {
		cur := &d.slots[idx]
		if cur.table == nil {
			*cur = slot
			d.count++
			return
		}
		if cur.key == slot.key {
			*cur = slot
			return
		}
		idx = (idx + 1) & d.mask
	}
}

// PinnedDimJoinCache is a lock-free atomic.Pointer generation-stamped cache
// mapping (tableID, visibleGen, keyColMask) -> immutable noscan *PinnedDimTable.
//
// Readers NEVER acquire a mutex and NEVER write to shared cache lines (0 B/0
// allocs, linear multi-core scaling). Writers serialize through mu, publish a
// copy-on-write immutable directory via atomic.Pointer.Store, and invalidate
// mutated tables atomically without blocking in-flight readers.
type PinnedDimJoinCache struct {
	// L0 fast pointer for the dominant single-dimension star-schema hot path.
	hot atomic.Pointer[PinnedDimTable]
	// Immutable O(1) open-addressed directory swapped atomically on mutation.
	dir atomic.Pointer[pinnedDimDir]

	maxEntries int
	mu         sync.Mutex
	seq        uint64
	builds     atomic.Uint64
	evictions  atomic.Uint64
	invals     atomic.Uint64
}

// NewPinnedDimJoinCache creates a PinnedDimJoinCache retaining up to maxEntries
// immutable snapshot-pinned dimension hash tables.
func NewPinnedDimJoinCache(maxEntries int) *PinnedDimJoinCache {
	if maxEntries <= 0 {
		maxEntries = DefaultPinnedDimCacheMaxEntries
	}
	return &PinnedDimJoinCache{
		maxEntries: maxEntries,
	}
}

// Lookup returns the cached immutable *PinnedDimTable for key, or nil on miss.
// Strictly wait-free, zero locks, zero shared writes, 0 B/0 allocs.
func (c *PinnedDimJoinCache) Lookup(key PinnedDimCacheKey) *PinnedDimTable {
	if c == nil {
		return nil
	}
	if hot := c.hot.Load(); hot != nil && hot.key == key {
		return hot
	}
	return c.dir.Load().get(key)
}

// Len returns the current number of cached dimension tables.
func (c *PinnedDimJoinCache) Len() int {
	if c == nil {
		return 0
	}
	d := c.dir.Load()
	if d == nil {
		return 0
	}
	return d.count
}

// BuildCount returns the total number of cold table builds executed through GetOrBuild*.
func (c *PinnedDimJoinCache) BuildCount() uint64 { return c.builds.Load() }

// EvictionCount returns the total number of entries evicted due to maxEntries.
func (c *PinnedDimJoinCache) EvictionCount() uint64 { return c.evictions.Load() }

// InvalidationCount returns the total number of entries removed by Invalidate*.
func (c *PinnedDimJoinCache) InvalidationCount() uint64 { return c.invals.Load() }

// Publish atomically inserts or replaces t in the cache.
func (c *PinnedDimJoinCache) Publish(t *PinnedDimTable) {
	if c == nil || t == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.publishLocked(t)
}

func (c *PinnedDimJoinCache) publishLocked(t *PinnedDimTable) {
	c.seq++
	cur := c.dir.Load()
	replacing := cur != nil && cur.get(t.key) != nil

	targetCount := 1
	if cur != nil {
		targetCount = cur.count
		if !replacing {
			targetCount++
		}
	}
	evictOldest := !replacing && targetCount > c.maxEntries
	if evictOldest {
		targetCount = c.maxEntries
	}

	var oldestIdx = -1
	if evictOldest && cur != nil {
		var minSeq uint64 = ^uint64(0)
		for i := range cur.slots {
			if cur.slots[i].table != nil && cur.slots[i].seq < minSeq {
				minSeq = cur.slots[i].seq
				oldestIdx = i
			}
		}
	}

	next := newPinnedDimDir(targetCount)
	if cur != nil {
		for i := range cur.slots {
			s := cur.slots[i]
			if s.table == nil || i == oldestIdx || s.key == t.key {
				continue
			}
			next.put(s)
		}
	}
	next.put(pinnedDimSlot{key: t.key, table: t, seq: c.seq})
	if oldestIdx >= 0 {
		c.evictions.Add(1)
	}
	// Store dir first, then hot: once Publish returns, both agree and readers
	// hitting hot get the 1-load fast path while directory readers never miss.
	c.dir.Store(next)
	c.hot.Store(t)
}

// GetOrBuildInt64 returns the cached table for key in 0 ns build / 0 B/0 allocs
// on hit. On miss, it builds and publishes a new immutable noscan table with a
// blocked SIMD Bloom filter and returns hit=false.
func (c *PinnedDimJoinCache) GetOrBuildInt64(
	key PinnedDimCacheKey,
	keys []int64,
	rows []uint64,
) (*PinnedDimTable, bool, error) {
	if t := c.Lookup(key); t != nil {
		return t, true, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if t := c.dir.Load().get(key); t != nil {
		return t, true, nil
	}
	t, err := BuildPinnedDimTableFromInt64(key, keys, rows, true)
	if err != nil {
		return nil, false, err
	}
	c.builds.Add(1)
	c.publishLocked(t)
	return t, false, nil
}

// GetOrBuildScalars returns the cached table for key on hit, or builds and
// publishes a new immutable noscan table for general typed scalars on miss.
func (c *PinnedDimJoinCache) GetOrBuildScalars(
	key PinnedDimCacheKey,
	cells []scalar,
	rows []uint64,
) (*PinnedDimTable, bool, error) {
	if t := c.Lookup(key); t != nil {
		return t, true, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if t := c.dir.Load().get(key); t != nil {
		return t, true, nil
	}
	t, err := BuildPinnedDimTableFromScalars(key, cells, rows, true)
	if err != nil {
		return nil, false, err
	}
	c.builds.Add(1)
	c.publishLocked(t)
	return t, false, nil
}

// InvalidateTable atomically removes every cached entry belonging to tableID.
// Clears hot before swapping dir so once InvalidateTable returns no subsequent
// Lookup can observe any stale generation for tableID.
func (c *PinnedDimJoinCache) InvalidateTable(tableID uint64) int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if h := c.hot.Load(); h != nil && h.key.TableID == tableID {
		c.hot.Store(nil)
	}
	cur := c.dir.Load()
	if cur == nil || cur.count == 0 {
		return 0
	}
	keep := 0
	for i := range cur.slots {
		if cur.slots[i].table != nil && cur.slots[i].key.TableID != tableID {
			keep++
		}
	}
	removed := cur.count - keep
	if removed == 0 {
		return 0
	}
	if keep == 0 {
		c.dir.Store(nil)
	} else {
		next := newPinnedDimDir(keep)
		for i := range cur.slots {
			s := cur.slots[i]
			if s.table != nil && s.key.TableID != tableID {
				next.put(s)
			}
		}
		c.dir.Store(next)
	}
	c.invals.Add(uint64(removed))
	return removed
}

// InvalidateTableBefore atomically removes cached entries for tableID with
// VisibleGen strictly less than minValidGen, preserving newer pinned snapshots.
func (c *PinnedDimJoinCache) InvalidateTableBefore(tableID, minValidGen uint64) int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if h := c.hot.Load(); h != nil && h.key.TableID == tableID && h.key.VisibleGen < minValidGen {
		c.hot.Store(nil)
	}
	cur := c.dir.Load()
	if cur == nil || cur.count == 0 {
		return 0
	}
	keep := 0
	for i := range cur.slots {
		s := cur.slots[i]
		if s.table != nil && !(s.key.TableID == tableID && s.key.VisibleGen < minValidGen) {
			keep++
		}
	}
	removed := cur.count - keep
	if removed == 0 {
		return 0
	}
	if keep == 0 {
		c.dir.Store(nil)
	} else {
		next := newPinnedDimDir(keep)
		for i := range cur.slots {
			s := cur.slots[i]
			if s.table != nil && !(s.key.TableID == tableID && s.key.VisibleGen < minValidGen) {
				next.put(s)
			}
		}
		c.dir.Store(next)
	}
	c.invals.Add(uint64(removed))
	return removed
}

// InvalidateKey atomically removes a single (tableID, visibleGen, keyColMask) entry.
func (c *PinnedDimJoinCache) InvalidateKey(key PinnedDimCacheKey) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if h := c.hot.Load(); h != nil && h.key == key {
		c.hot.Store(nil)
	}
	cur := c.dir.Load()
	if cur == nil || cur.get(key) == nil {
		return false
	}
	if cur.count == 1 {
		c.dir.Store(nil)
	} else {
		next := newPinnedDimDir(cur.count - 1)
		for i := range cur.slots {
			s := cur.slots[i]
			if s.table != nil && s.key != key {
				next.put(s)
			}
		}
		c.dir.Store(next)
	}
	c.invals.Add(1)
	return true
}

// InvalidateAll atomically drops every cached dimension table.
func (c *PinnedDimJoinCache) InvalidateAll() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	c.hot.Store(nil)
	cur := c.dir.Load()
	if cur == nil || cur.count == 0 {
		return 0
	}
	removed := cur.count
	c.dir.Store(nil)
	c.invals.Add(uint64(removed))
	return removed
}
