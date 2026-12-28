package tin

import "github.com/thesyncim/vibedb/internal/flatmap"

// u64Map is a pointer-free (when V is pointer-free) open-addressed table
// mapping uint64 keys to V values backed by flatmap.Table.
// Not safe for concurrent use.
type u64Map[V any] struct {
	tbl flatmap.Table[uint64, V]
}

// Len returns the number of live entries.
func (m *u64Map[V]) Len() int { return m.tbl.Len() }

// Reserve ensures the table can hold at least hint live entries without rehashing.
func (m *u64Map[V]) Reserve(hint int) { m.tbl.Reserve(hint) }

// Reset clears all entries while keeping backing memory for zero-allocation reuse.
func (m *u64Map[V]) Reset() { m.tbl.Reset() }

// Clone returns an independent copy of m.
func (m *u64Map[V]) Clone() u64Map[V] { return u64Map[V]{tbl: m.tbl.Clone()} }

// Get looks up key and returns (value, true) if present.
func (m *u64Map[V]) Get(key uint64) (V, bool) { return m.tbl.Get(key) }

// GetPtr returns a pointer to key's stored value slot, or nil if absent.
func (m *u64Map[V]) GetPtr(key uint64) *V { return m.tbl.GetPtr(key) }

// Has reports whether key is present.
func (m *u64Map[V]) Has(key uint64) bool { return m.tbl.Has(key) }

// Set inserts or updates key with val and returns true if key was newly inserted.
func (m *u64Map[V]) Set(key uint64, val V) bool {
	_, replaced := m.tbl.Put(key, val)
	return !replaced
}

// Delete removes key from the map and returns true if it was present.
func (m *u64Map[V]) Delete(key uint64) bool { return m.tbl.Delete(key) }

// ForEach invokes fn for every live (key, value) pair in m.
func (m *u64Map[V]) ForEach(fn func(key uint64, val V)) {
	m.tbl.Range(func(k uint64, v V) bool {
		fn(k, v)
		return true
	})
}

// Range invokes fn for every live (key, value) pair until fn returns false.
func (m *u64Map[V]) Range(fn func(key uint64, val V) bool) {
	m.tbl.Range(fn)
}
