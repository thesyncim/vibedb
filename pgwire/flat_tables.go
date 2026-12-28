package pgwire

import "math/bits"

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

// pgIntSlot stores one entry of pgIntMap. Empty slots have used == false.
type pgIntSlot[V any] struct {
	key  int
	val  V
	used bool
}

// pgIntMap is a compact open-addressed hash table keyed by int with
// backward-shift deletion (zero tombstones, zero Go map overhead). When V is
// pointer-free, the backing slice contains zero GC pointers.
type pgIntMap[V any] struct {
	slots []pgIntSlot[V]
	count int
}

func (m *pgIntMap[V]) len() int { return m.count }

func (m *pgIntMap[V]) get(key int) (V, bool) {
	if m.count == 0 {
		var zero V
		return zero, false
	}
	mask := len(m.slots) - 1
	idx := int(pgMix64(uint64(key))) & mask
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

func (m *pgIntMap[V]) set(key int, val V) bool {
	if len(m.slots) == 0 || (m.count+1)*4 >= len(m.slots)*3 {
		m.grow()
	}
	mask := len(m.slots) - 1
	idx := int(pgMix64(uint64(key))) & mask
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

func (m *pgIntMap[V]) delete(key int) bool {
	if m.count == 0 {
		return false
	}
	mask := len(m.slots) - 1
	idx := int(pgMix64(uint64(key))) & mask
	for {
		s := &m.slots[idx]
		if !s.used {
			return false
		}
		if s.key == key {
			m.count--
			hole := idx
			cur := (hole + 1) & mask
			for m.slots[cur].used {
				home := int(pgMix64(uint64(m.slots[cur].key))) & mask
				if (cur-hole)&mask <= (cur-home)&mask {
					m.slots[hole] = m.slots[cur]
					hole = cur
				}
				cur = (cur + 1) & mask
			}
			var zero pgIntSlot[V]
			m.slots[hole] = zero
			return true
		}
		idx = (idx + 1) & mask
	}
}

func (m *pgIntMap[V]) grow() {
	newCap := 8
	if len(m.slots) > 0 {
		newCap = len(m.slots) * 2
	}
	old := m.slots
	m.slots = make([]pgIntSlot[V], newCap)
	m.count = 0
	for i := range old {
		if old[i].used {
			m.set(old[i].key, old[i].val)
		}
	}
}

// pgUint64Slot stores one entry of pgUint64Map. Key 0 is reserved as empty.
type pgUint64Slot[V any] struct {
	key uint64
	val V
}

// pgUint64Map is a compact open-addressed hash table keyed by nonzero uint64
// with backward-shift deletion.
type pgUint64Map[V any] struct {
	slots []pgUint64Slot[V]
	count int
}

func (m *pgUint64Map[V]) len() int { return m.count }

func (m *pgUint64Map[V]) get(key uint64) (V, bool) {
	if key == 0 || m.count == 0 {
		var zero V
		return zero, false
	}
	mask := len(m.slots) - 1
	idx := int(pgMix64(key)) & mask
	for {
		s := &m.slots[idx]
		if s.key == 0 {
			var zero V
			return zero, false
		}
		if s.key == key {
			return s.val, true
		}
		idx = (idx + 1) & mask
	}
}

func (m *pgUint64Map[V]) set(key uint64, val V) bool {
	if len(m.slots) == 0 || (m.count+1)*4 >= len(m.slots)*3 {
		m.grow()
	}
	mask := len(m.slots) - 1
	idx := int(pgMix64(key)) & mask
	for {
		s := &m.slots[idx]
		if s.key == 0 {
			s.key = key
			s.val = val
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

func (m *pgUint64Map[V]) delete(key uint64) bool {
	if key == 0 || m.count == 0 {
		return false
	}
	mask := len(m.slots) - 1
	idx := int(pgMix64(key)) & mask
	for {
		s := &m.slots[idx]
		if s.key == 0 {
			return false
		}
		if s.key == key {
			m.count--
			hole := idx
			cur := (hole + 1) & mask
			for m.slots[cur].key != 0 {
				home := int(pgMix64(m.slots[cur].key)) & mask
				if (cur-hole)&mask <= (cur-home)&mask {
					m.slots[hole] = m.slots[cur]
					hole = cur
				}
				cur = (cur + 1) & mask
			}
			var zero pgUint64Slot[V]
			m.slots[hole] = zero
			return true
		}
		idx = (idx + 1) & mask
	}
}

func (m *pgUint64Map[V]) grow() {
	newCap := 8
	if len(m.slots) > 0 {
		newCap = len(m.slots) * 2
	}
	old := m.slots
	m.slots = make([]pgUint64Slot[V], newCap)
	m.count = 0
	for i := range old {
		if old[i].key != 0 {
			m.set(old[i].key, old[i].val)
		}
	}
}

// pidSessionSlot stores one entry of pidSessionTable. pid == 0 is empty.
type pidSessionSlot struct {
	pid  int32
	sess *session
}

// pidSessionTable is a compact open-addressed table mapping positive backend
// PIDs to *session with backward-shift deletion.
type pidSessionTable struct {
	slots []pidSessionSlot
	count int
}

func (t *pidSessionTable) len() int { return t.count }

func (t *pidSessionTable) get(pid int32) *session {
	if pid <= 0 || t.count == 0 {
		return nil
	}
	mask := len(t.slots) - 1
	idx := int(pgMix64(uint64(uint32(pid)))) & mask
	for {
		s := &t.slots[idx]
		if s.pid == 0 {
			return nil
		}
		if s.pid == pid {
			return s.sess
		}
		idx = (idx + 1) & mask
	}
}

func (t *pidSessionTable) set(pid int32, sess *session) {
	if len(t.slots) == 0 || (t.count+1)*4 >= len(t.slots)*3 {
		t.grow()
	}
	mask := len(t.slots) - 1
	idx := int(pgMix64(uint64(uint32(pid)))) & mask
	for {
		s := &t.slots[idx]
		if s.pid == 0 {
			s.pid = pid
			s.sess = sess
			t.count++
			return
		}
		if s.pid == pid {
			s.sess = sess
			return
		}
		idx = (idx + 1) & mask
	}
}

func (t *pidSessionTable) delete(pid int32) {
	if pid <= 0 || t.count == 0 {
		return
	}
	mask := len(t.slots) - 1
	idx := int(pgMix64(uint64(uint32(pid)))) & mask
	for {
		s := &t.slots[idx]
		if s.pid == 0 {
			return
		}
		if s.pid == pid {
			t.count--
			hole := idx
			cur := (hole + 1) & mask
			for m := t.slots[cur]; m.pid != 0; m = t.slots[cur] {
				home := int(pgMix64(uint64(uint32(m.pid)))) & mask
				if (cur-hole)&mask <= (cur-home)&mask {
					t.slots[hole] = m
					hole = cur
				}
				cur = (cur + 1) & mask
			}
			t.slots[hole] = pidSessionSlot{}
			return
		}
		idx = (idx + 1) & mask
	}
}

func (t *pidSessionTable) grow() {
	newCap := 8
	if len(t.slots) > 0 {
		newCap = len(t.slots) * 2
	}
	old := t.slots
	t.slots = make([]pidSessionSlot, newCap)
	t.count = 0
	for i := range old {
		if old[i].pid != 0 {
			t.set(old[i].pid, old[i].sess)
		}
	}
}

func (t *pidSessionTable) forEach(fn func(*session) bool) {
	if t.count == 0 {
		return
	}
	for i := range t.slots {
		if t.slots[i].pid != 0 && !fn(t.slots[i].sess) {
			return
		}
	}
}
