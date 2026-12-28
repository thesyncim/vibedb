package driver

import (
	"math/bits"

	"github.com/thesyncim/vibedb/internal/flatmap"
)

func driverMix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x ^= x >> 31
	return x
}

func driverNextPow2(n int) int {
	if n <= 8 {
		return 8
	}
	return 1 << bits.Len(uint(n-1))
}

// uint64Set is a pointer-free open-addressed hash set of uint64 values backed by flatmap.Set.
type uint64Set struct {
	set flatmap.Set[uint64]
}

func newUint64Set(hint int) uint64Set {
	var s uint64Set
	s.set.Reserve(hint)
	return s
}

func (s *uint64Set) len() int             { return s.set.Len() }
func (s *uint64Set) reset()               { s.set.Reset() }
func (s *uint64Set) reserve(hint int)     { s.set.Reserve(hint) }
func (s *uint64Set) add(k uint64) bool    { return s.set.Add(k) }
func (s *uint64Set) has(k uint64) bool    { return s.set.Has(k) }
func (s *uint64Set) delete(k uint64) bool { return s.set.Delete(k) }

func (s *uint64Set) single() uint64 {
	var out uint64
	s.set.Range(func(k uint64) bool {
		out = k
		return false
	})
	return out
}

type pairUint64Slot struct {
	a    uint64
	b    uint64
	used bool
}

// pairUint64Set is a pointer-free open-addressed hash set of [2]uint64 pairs.
// Kept specialized because flatmap.Set only supports single scalar IntKey types.
type pairUint64Set struct {
	slots []pairUint64Slot
	count int
}

func newPairUint64Set(hint int) pairUint64Set {
	var s pairUint64Set
	if hint > 0 {
		s.slots = make([]pairUint64Slot, driverNextPow2(hint*2))
	}
	return s
}

func (s *pairUint64Set) len() int { return s.count }

func (s *pairUint64Set) reset() {
	if len(s.slots) > 0 {
		clear(s.slots)
	}
	s.count = 0
}

func (s *pairUint64Set) hash(a, b uint64) uint64 {
	return driverMix64(a ^ driverMix64(b+0x9e3779b97f4a7c15))
}

func (s *pairUint64Set) addNoGrow(a, b uint64) bool {
	mask := len(s.slots) - 1
	idx := int(s.hash(a, b)) & mask
	for {
		cur := &s.slots[idx]
		if !cur.used {
			cur.a = a
			cur.b = b
			cur.used = true
			s.count++
			return true
		}
		if cur.a == a && cur.b == b {
			return false
		}
		idx = (idx + 1) & mask
	}
}

func (s *pairUint64Set) add(a, b uint64) bool {
	if len(s.slots) == 0 || (s.count+1)*4 >= len(s.slots)*3 {
		newCap := 8
		if len(s.slots) > 0 {
			newCap = len(s.slots) * 2
		}
		old := s.slots
		s.slots = make([]pairUint64Slot, newCap)
		s.count = 0
		for i := range old {
			if old[i].used {
				s.addNoGrow(old[i].a, old[i].b)
			}
		}
	}
	return s.addNoGrow(a, b)
}

// intIntMap is a pointer-free open-addressed hash table mapping int -> int backed by flatmap.Table.
type intIntMap struct {
	tbl flatmap.Table[int, int]
}

func newIntIntMap(hint int) intIntMap {
	var m intIntMap
	m.tbl.Reserve(hint)
	return m
}

func (m *intIntMap) len() int { return m.tbl.Len() }

func (m *intIntMap) get(key int) (int, bool) {
	if m == nil {
		return 0, false
	}
	return m.tbl.Get(key)
}

func (m *intIntMap) set(key, val int) bool {
	_, replaced := m.tbl.Put(key, val)
	return !replaced
}

// uint64Map is a compact open-addressed hash table keyed by uint64 backed by flatmap.Table.
type uint64Map[V any] struct {
	tbl flatmap.Table[uint64, V]
}

func newUint64Map[V any](hint int) uint64Map[V] {
	var m uint64Map[V]
	m.tbl.Reserve(hint)
	return m
}

func (m *uint64Map[V]) get(key uint64) (V, bool) { return m.tbl.Get(key) }

func (m *uint64Map[V]) set(key uint64, val V) bool {
	_, replaced := m.tbl.Put(key, val)
	return !replaced
}

func (m *uint64Map[V]) forEach(fn func(uint64, V) bool) { m.tbl.Range(fn) }
