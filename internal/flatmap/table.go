// Package flatmap provides pure-Go, zero-unsafe, open-addressed hash tables
// and sets keyed by integer types.
//
// Table and Set store keys and values in flat parallel slices so Go's GC scans
// zero pointers whenever the value type is pointer-free. Deletion uses
// tombstone-free backward-shift compaction to keep probe chains short under
// insert/delete churn.
package flatmap

import (
	"math"
	"math/bits"
	"slices"
)

// IntKey matches built-in and defined integer key types supported by flatmap.
type IntKey interface {
	~uint32 | ~uint64 | ~int32 | ~int64 | ~uint | ~int
}

const (
	minCap  = 8
	hashMul = 0x9e3779b97f4a7c15
)

// hashKey mixes any integer key into a well-distributed 64-bit hash using a
// single 128-bit multiply-fold (fast on arm64 and amd64, zero-branch, good
// avalanche for sequential, strided, and negative keys).
func hashKey[K IntKey](k K) uint64 {
	x := uint64(k)
	x ^= x >> 32
	hi, lo := bits.Mul64(x, hashMul)
	return hi ^ lo
}

func maxLoad(capacity int) int {
	return (capacity * 3) >> 2
}

func capForHint(hint int) int {
	if hint <= 0 {
		return 0
	}
	const maxHint = (math.MaxInt / 4) * 3
	if hint > maxHint {
		panic("flatmap: hint overflows table capacity")
	}
	// Smallest power of two >= minCap with (cap*3)/4 >= hint.
	need := (uint64(hint)*4 + 2) / 3
	if need < minCap {
		need = minCap
	}
	c := uint64(1) << bits.Len64(need-1)
	if c > uint64(math.MaxInt) {
		panic("flatmap: hint overflows table capacity")
	}
	return int(c)
}

type tableEntry[K IntKey, V any] struct {
	key K
	val V
}

// Table is a power-of-two open-addressed hash table with a flat interleaved
// entry slice, an occupancy bitset, and tombstone-free backward-shift
// deletion. When V contains no pointers, Go allocates zero scannable heap
// pointers for the table storage.
//
// Zero value is an empty table ready for use. Not safe for concurrent use.
type Table[K IntKey, V any] struct {
	entries []tableEntry[K, V]
	used    []uint64
	mask    uint64
	len     int
	maxLoad int
}

// NewTable returns a Table pre-sized to hold hint entries without rehashing.
// A hint <= 0 defers allocation until the first insert.
func NewTable[K IntKey, V any](hint int) *Table[K, V] {
	t := &Table[K, V]{}
	if hint > 0 {
		t.grow(capForHint(hint))
	}
	return t
}

// Len returns the number of live entries in the table.
func (t *Table[K, V]) Len() int { return t.len }

// Cap returns the current slot capacity of the backing arrays (always 0 or a
// power of two).
func (t *Table[K, V]) Cap() int { return len(t.entries) }

// Has reports whether k is present in the table.
func (t *Table[K, V]) Has(k K) bool {
	if len(t.entries) == 0 {
		return false
	}
	mask := t.mask
	idx := hashKey(k) & mask
	for {
		if t.used[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
			return false
		}
		if t.entries[idx].key == k {
			return true
		}
		idx = (idx + 1) & mask
	}
}

// Get returns the value associated with k and whether k was present.
func (t *Table[K, V]) Get(k K) (V, bool) {
	if len(t.entries) == 0 {
		var zero V
		return zero, false
	}
	mask := t.mask
	idx := hashKey(k) & mask
	for {
		if t.used[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
			var zero V
			return zero, false
		}
		if e := &t.entries[idx]; e.key == k {
			return e.val, true
		}
		idx = (idx + 1) & mask
	}
}

// GetPtr returns a pointer to the stored value slot for k, or nil if absent.
// The pointer is invalidated by any mutating call that grows, deletes, resets,
// or clears the table.
func (t *Table[K, V]) GetPtr(k K) *V {
	if len(t.entries) == 0 {
		return nil
	}
	mask := t.mask
	idx := hashKey(k) & mask
	for {
		if t.used[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
			return nil
		}
		if e := &t.entries[idx]; e.key == k {
			return &e.val
		}
		idx = (idx + 1) & mask
	}
}

// Put inserts or replaces the value for k, returning the previous value and
// whether k was already present.
func (t *Table[K, V]) Put(k K, v V) (prev V, replaced bool) {
	if len(t.entries) == 0 {
		t.grow(minCap)
	}
	mask := t.mask
	idx := hashKey(k) & mask
	for {
		word := idx >> 6
		bit := uint64(1) << (idx & 63)
		if t.used[word]&bit == 0 {
			if t.len >= t.maxLoad {
				t.grow(len(t.entries) << 1)
				t.insertUnique(k, v)
				return prev, false
			}
			t.used[word] |= bit
			t.entries[idx] = tableEntry[K, V]{key: k, val: v}
			t.len++
			return prev, false
		}
		if e := &t.entries[idx]; e.key == k {
			prev = e.val
			e.val = v
			return prev, true
		}
		idx = (idx + 1) & mask
	}
}

// Set inserts or replaces the value for k.
func (t *Table[K, V]) Set(k K, v V) {
	_, _ = t.Put(k, v)
}

// PutIfAbsent inserts (k, v) if k is not present and returns (v, true).
// If k is already present, it leaves the table unchanged and returns
// (existing, false).
func (t *Table[K, V]) PutIfAbsent(k K, v V) (V, bool) {
	if len(t.entries) == 0 {
		t.grow(minCap)
	}
	mask := t.mask
	idx := hashKey(k) & mask
	for {
		word := idx >> 6
		bit := uint64(1) << (idx & 63)
		if t.used[word]&bit == 0 {
			if t.len >= t.maxLoad {
				t.grow(len(t.entries) << 1)
				t.insertUnique(k, v)
				return v, true
			}
			t.used[word] |= bit
			t.entries[idx] = tableEntry[K, V]{key: k, val: v}
			t.len++
			return v, true
		}
		if e := &t.entries[idx]; e.key == k {
			return e.val, false
		}
		idx = (idx + 1) & mask
	}
}

// DeleteGet removes k using tombstone-free backward-shift deletion and returns
// its previous value and whether k was present.
func (t *Table[K, V]) DeleteGet(k K) (prev V, deleted bool) {
	if t.len == 0 {
		return prev, false
	}
	mask := t.mask
	idx := hashKey(k) & mask
	for {
		if t.used[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
			return prev, false
		}
		if e := &t.entries[idx]; e.key == k {
			prev = e.val
			break
		}
		idx = (idx + 1) & mask
	}

	hole := idx
	j := (idx + 1) & mask
	for t.used[j>>6]&(uint64(1)<<(j&63)) != 0 {
		cand := t.entries[j]
		home := hashKey(cand.key) & mask
		// Shift cand back into hole iff moving it does not cross its home slot.
		if (hole-home)&mask < (j-home)&mask {
			t.entries[hole] = cand
			hole = j
		}
		j = (j + 1) & mask
	}

	t.used[hole>>6] &^= uint64(1) << (hole & 63)
	var zero tableEntry[K, V]
	t.entries[hole] = zero
	t.len--
	return prev, true
}

// Delete removes k using tombstone-free backward-shift deletion and reports
// whether k was present.
func (t *Table[K, V]) Delete(k K) bool {
	_, deleted := t.DeleteGet(k)
	return deleted
}

// Clone returns an independent copy of t. Sparse tables are compacted to match
// the live entry count.
func (t *Table[K, V]) Clone() Table[K, V] {
	if t.len == 0 {
		return Table[K, V]{}
	}
	if t.len*4 < len(t.entries) && len(t.entries) > minCap {
		var cp Table[K, V]
		cp.grow(capForHint(t.len))
		for wi, w := range t.used {
			base := wi << 6
			for w != 0 {
				idx := base + bits.TrailingZeros64(w)
				e := t.entries[idx]
				cp.insertUnique(e.key, e.val)
				w &= w - 1
			}
		}
		return cp
	}
	return Table[K, V]{
		entries: slices.Clone(t.entries),
		used:    slices.Clone(t.used),
		mask:    t.mask,
		len:     t.len,
		maxLoad: t.maxLoad,
	}
}

// SlotAt returns the key and value at raw slot index i if occupied, covering
// all slots in [0, Cap()) including key 0.
func (t *Table[K, V]) SlotAt(i int) (K, V, bool) {
	if i < 0 || i >= len(t.entries) || t.used[uint(i)>>6]&(uint64(1)<<(uint(i)&63)) == 0 {
		var zk K
		var zv V
		return zk, zv, false
	}
	e := t.entries[i]
	return e.key, e.val, true
}

// Reset removes all entries while retaining backing slice capacity for
// zero-allocation reuse.
func (t *Table[K, V]) Reset() {
	if t.len == 0 {
		return
	}
	clear(t.used)
	clear(t.entries)
	t.len = 0
}

// Clear removes all entries and releases all backing slices.
func (t *Table[K, V]) Clear() {
	*t = Table[K, V]{}
}

// Reserve ensures the table can store at least n entries without rehashing.
func (t *Table[K, V]) Reserve(n int) {
	if n <= 0 {
		return
	}
	want := capForHint(n)
	if want > len(t.entries) {
		t.grow(want)
	}
}

// Range calls fn for each live entry until fn returns false.
// Uses bitset skipping so sparse tables skip 64 empty slots at a time.
func (t *Table[K, V]) Range(fn func(K, V) bool) {
	if t.len == 0 {
		return
	}
	for wi, w := range t.used {
		base := wi << 6
		for w != 0 {
			idx := base + bits.TrailingZeros64(w)
			e := t.entries[idx]
			if !fn(e.key, e.val) {
				return
			}
			w &= w - 1
		}
	}
}

func (t *Table[K, V]) insertUnique(k K, v V) {
	mask := t.mask
	idx := hashKey(k) & mask
	for t.used[idx>>6]&(uint64(1)<<(idx&63)) != 0 {
		idx = (idx + 1) & mask
	}
	t.used[idx>>6] |= uint64(1) << (idx & 63)
	t.entries[idx] = tableEntry[K, V]{key: k, val: v}
	t.len++
}

func (t *Table[K, V]) grow(newCap int) {
	if newCap < minCap {
		newCap = minCap
	}
	if newCap > math.MaxInt/2 && len(t.entries) >= newCap {
		panic("flatmap: table capacity overflow")
	}
	oldEntries := t.entries
	oldUsed := t.used
	oldLen := t.len

	t.entries = make([]tableEntry[K, V], newCap)
	t.used = make([]uint64, (newCap+63)>>6)
	t.mask = uint64(newCap - 1)
	t.len = 0
	t.maxLoad = maxLoad(newCap)

	if oldLen == 0 {
		return
	}
	for wi, w := range oldUsed {
		base := wi << 6
		for w != 0 {
			idx := base + bits.TrailingZeros64(w)
			e := oldEntries[idx]
			t.insertUnique(e.key, e.val)
			w &= w - 1
		}
	}
}
