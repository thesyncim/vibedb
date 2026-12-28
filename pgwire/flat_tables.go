package pgwire

import (
	"math/bits"

	"github.com/thesyncim/vibedb/internal/flatmap"
)

func pgMix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x ^= x >> 31
	return x
}

func pgMixString(h uint64, s string) uint64 {
	const prime = 1099511628211
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime
	}
	return h
}

func pgNextPow2(n int) int {
	if n <= 8 {
		return 8
	}
	return 1 << bits.Len(uint(n-1))
}

// pgIntMap is a compact open-addressed hash table keyed by int backed by flatmap.Table.
type pgIntMap[V any] struct {
	tbl flatmap.Table[int, V]
}

func (m *pgIntMap[V]) len() int              { return m.tbl.Len() }
func (m *pgIntMap[V]) get(key int) (V, bool) { return m.tbl.Get(key) }
func (m *pgIntMap[V]) set(key int, val V) bool {
	_, replaced := m.tbl.Put(key, val)
	return !replaced
}
func (m *pgIntMap[V]) delete(key int) bool          { return m.tbl.Delete(key) }
func (m *pgIntMap[V]) reset()                       { m.tbl.Reset() }
func (m *pgIntMap[V]) forEach(fn func(int, V) bool) { m.tbl.Range(fn) }

// pgUint64Map is a compact open-addressed hash table keyed by uint64 backed by flatmap.Table.
type pgUint64Map[V any] struct {
	tbl flatmap.Table[uint64, V]
}

func (m *pgUint64Map[V]) len() int                 { return m.tbl.Len() }
func (m *pgUint64Map[V]) get(key uint64) (V, bool) { return m.tbl.Get(key) }
func (m *pgUint64Map[V]) set(key uint64, val V) bool {
	_, replaced := m.tbl.Put(key, val)
	return !replaced
}
func (m *pgUint64Map[V]) delete(key uint64) bool          { return m.tbl.Delete(key) }
func (m *pgUint64Map[V]) forEach(fn func(uint64, V) bool) { m.tbl.Range(fn) }

// pidSessionTable is a compact open-addressed table mapping positive backend
// PIDs to *session backed by flatmap.Table.
type pidSessionTable struct {
	tbl flatmap.Table[int32, *session]
}

func (t *pidSessionTable) len() int { return t.tbl.Len() }

func (t *pidSessionTable) get(pid int32) *session {
	if pid <= 0 {
		return nil
	}
	s, _ := t.tbl.Get(pid)
	return s
}

func (t *pidSessionTable) set(pid int32, sess *session) {
	t.tbl.Set(pid, sess)
}

func (t *pidSessionTable) delete(pid int32) {
	if pid <= 0 {
		return
	}
	t.tbl.Delete(pid)
}

func (t *pidSessionTable) forEach(fn func(*session) bool) {
	t.tbl.Range(func(_ int32, s *session) bool {
		return fn(s)
	})
}
