package driver

import "math/bits"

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

// uint64Set is a pointer-free open-addressed hash set of uint64 values.
type uint64Set struct {
	slots   []uint64
	count   int
	hasZero bool
}

func newUint64Set(hint int) uint64Set {
	var s uint64Set
	if hint > 0 {
		s.slots = make([]uint64, driverNextPow2(hint*2))
	}
	return s
}

func (s *uint64Set) len() int {
	if s.hasZero {
		return s.count + 1
	}
	return s.count
}

func (s *uint64Set) reset() {
	if len(s.slots) > 0 {
		clear(s.slots)
	}
	s.count = 0
	s.hasZero = false
}

func (s *uint64Set) reserve(hint int) {
	need := driverNextPow2(hint * 2)
	if len(s.slots) >= need {
		return
	}
	old := s.slots
	s.slots = make([]uint64, need)
	s.count = 0
	for _, k := range old {
		if k != 0 {
			s.addNonZeroNoGrow(k)
		}
	}
}

func (s *uint64Set) addNonZeroNoGrow(k uint64) bool {
	mask := len(s.slots) - 1
	idx := int(driverMix64(k)) & mask
	for {
		cur := s.slots[idx]
		if cur == 0 {
			s.slots[idx] = k
			s.count++
			return true
		}
		if cur == k {
			return false
		}
		idx = (idx + 1) & mask
	}
}

func (s *uint64Set) add(k uint64) bool {
	if k == 0 {
		if s.hasZero {
			return false
		}
		s.hasZero = true
		return true
	}
	if len(s.slots) == 0 || (s.count+1)*4 >= len(s.slots)*3 {
		newCap := 8
		if len(s.slots) > 0 {
			newCap = len(s.slots) * 2
		}
		old := s.slots
		s.slots = make([]uint64, newCap)
		s.count = 0
		for _, ok := range old {
			if ok != 0 {
				s.addNonZeroNoGrow(ok)
			}
		}
	}
	return s.addNonZeroNoGrow(k)
}

func (s *uint64Set) has(k uint64) bool {
	if k == 0 {
		return s.hasZero
	}
	if s.count == 0 {
		return false
	}
	mask := len(s.slots) - 1
	idx := int(driverMix64(k)) & mask
	for {
		cur := s.slots[idx]
		if cur == 0 {
			return false
		}
		if cur == k {
			return true
		}
		idx = (idx + 1) & mask
	}
}

func (s *uint64Set) delete(k uint64) bool {
	if k == 0 {
		if !s.hasZero {
			return false
		}
		s.hasZero = false
		return true
	}
	if s.count == 0 {
		return false
	}
	mask := len(s.slots) - 1
	idx := int(driverMix64(k)) & mask
	for {
		cur := s.slots[idx]
		if cur == 0 {
			return false
		}
		if cur == k {
			s.count--
			hole := idx
			next := (hole + 1) & mask
			for s.slots[next] != 0 {
				home := int(driverMix64(s.slots[next])) & mask
				if (next-hole)&mask <= (next-home)&mask {
					s.slots[hole] = s.slots[next]
					hole = next
				}
				next = (next + 1) & mask
			}
			s.slots[hole] = 0
			return true
		}
		idx = (idx + 1) & mask
	}
}

func (s *uint64Set) single() uint64 {
	if s.hasZero {
		return 0
	}
	for _, k := range s.slots {
		if k != 0 {
			return k
		}
	}
	return 0
}

type pairUint64Slot struct {
	a    uint64
	b    uint64
	used bool
}

// pairUint64Set is a pointer-free open-addressed hash set of [2]uint64 pairs.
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

type intIntSlot struct {
	key  int
	val  int
	used bool
}

// intIntMap is a pointer-free open-addressed hash table mapping int -> int.
type intIntMap struct {
	slots []intIntSlot
	count int
}

func newIntIntMap(hint int) intIntMap {
	var m intIntMap
	if hint > 0 {
		m.slots = make([]intIntSlot, driverNextPow2(hint*2))
	}
	return m
}

func (m *intIntMap) len() int { return m.count }

func (m *intIntMap) get(key int) (int, bool) {
	if m == nil || m.count == 0 {
		return 0, false
	}
	mask := len(m.slots) - 1
	idx := int(driverMix64(uint64(key))) & mask
	for {
		s := &m.slots[idx]
		if !s.used {
			return 0, false
		}
		if s.key == key {
			return s.val, true
		}
		idx = (idx + 1) & mask
	}
}

func (m *intIntMap) setNoGrow(key, val int) bool {
	mask := len(m.slots) - 1
	idx := int(driverMix64(uint64(key))) & mask
	for {
		s := &m.slots[idx]
		if !s.used {
			s.key = key
			s.val = val
			s.used = true
			m.count++
			return true
		}
		if s.key == key {
			s.val = val
			return false
		}
		idx = (idx + 1) & mask
	}
}

func (m *intIntMap) set(key, val int) bool {
	if len(m.slots) == 0 || (m.count+1)*4 >= len(m.slots)*3 {
		newCap := 8
		if len(m.slots) > 0 {
			newCap = len(m.slots) * 2
		}
		old := m.slots
		m.slots = make([]intIntSlot, newCap)
		m.count = 0
		for i := range old {
			if old[i].used {
				m.setNoGrow(old[i].key, old[i].val)
			}
		}
	}
	return m.setNoGrow(key, val)
}

type uint64MapSlot[V any] struct {
	key  uint64
	val  V
	used bool
}

// uint64Map is a compact open-addressed hash table keyed by uint64.
type uint64Map[V any] struct {
	slots []uint64MapSlot[V]
	count int
}

func newUint64Map[V any](hint int) uint64Map[V] {
	var m uint64Map[V]
	if hint > 0 {
		m.slots = make([]uint64MapSlot[V], driverNextPow2(hint*2))
	}
	return m
}

func (m *uint64Map[V]) get(key uint64) (V, bool) {
	if m.count == 0 {
		var zero V
		return zero, false
	}
	mask := len(m.slots) - 1
	idx := int(driverMix64(key)) & mask
	for {
		s := &m.slots[idx]
		if !s.used {
			var zero V
			return zero, false
		}
		if s.key == key {
			return s.val, true
		}
		idx = (idx + 1) & mask
	}
}

func (m *uint64Map[V]) setNoGrow(key uint64, val V) bool {
	mask := len(m.slots) - 1
	idx := int(driverMix64(key)) & mask
	for {
		s := &m.slots[idx]
		if !s.used {
			s.key = key
			s.val = val
			s.used = true
			m.count++
			return true
		}
		if s.key == key {
			s.val = val
			return false
		}
		idx = (idx + 1) & mask
	}
}

func (m *uint64Map[V]) set(key uint64, val V) bool {
	if len(m.slots) == 0 || (m.count+1)*4 >= len(m.slots)*3 {
		newCap := 8
		if len(m.slots) > 0 {
			newCap = len(m.slots) * 2
		}
		old := m.slots
		m.slots = make([]uint64MapSlot[V], newCap)
		m.count = 0
		for i := range old {
			if old[i].used {
				m.setNoGrow(old[i].key, old[i].val)
			}
		}
	}
	return m.setNoGrow(key, val)
}
