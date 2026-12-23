package trgm

func flatMapCap(count int) int {
	if count <= 0 {
		return 0
	}
	// Keep load factor <= 80% (power-of-two sized, strictly lower RAM than Go maps).
	want := count + (count >> 2) + 4
	capN := 16
	for capN < want {
		capN <<= 1
	}
	return capN
}

func mixU32(k uint32) uint32 {
	k ^= k >> 16
	k *= 0x7feb352d
	k ^= k >> 15
	k *= 0x846ca68b
	k ^= k >> 16
	return k
}

func mixU64(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

// u32Map is a pointer-free open-addressing map[uint32]uint32 (8 B/slot, noscan).
// Empty slots have valPlus1 == 0, so both key 0 and value 0 are valid entries.
type u32MapEntry struct {
	key      uint32
	valPlus1 uint32
}

type u32Map struct {
	entries []u32MapEntry
	mask    uint32
	count   int
}

func newU32Map(capHint int) u32Map {
	n := flatMapCap(capHint)
	if n == 0 {
		return u32Map{}
	}
	return u32Map{
		entries: make([]u32MapEntry, n),
		mask:    uint32(n - 1),
	}
}

func (m *u32Map) len() int { return m.count }

func (m *u32Map) get(key uint32) (uint32, bool) {
	if len(m.entries) == 0 {
		return 0, false
	}
	mask := m.mask
	i := mixU32(key) & mask
	for {
		e := m.entries[i]
		if e.valPlus1 == 0 {
			return 0, false
		}
		if e.key == key {
			return e.valPlus1 - 1, true
		}
		i = (i + 1) & mask
	}
}

func (m *u32Map) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := m.entries
	m.entries = make([]u32MapEntry, newCap)
	m.mask = uint32(newCap - 1)
	mask := m.mask
	for _, e := range old {
		if e.valPlus1 == 0 {
			continue
		}
		i := mixU32(e.key) & mask
		for m.entries[i].valPlus1 != 0 {
			i = (i + 1) & mask
		}
		m.entries[i] = e
	}
}

func (m *u32Map) set(key, val uint32) {
	if len(m.entries) == 0 {
		m.grow(16)
	} else if (m.count+1)*5 > len(m.entries)*4 {
		m.grow(len(m.entries) << 1)
	}
	mask := m.mask
	i := mixU32(key) & mask
	for {
		e := m.entries[i]
		if e.valPlus1 == 0 {
			m.entries[i] = u32MapEntry{key: key, valPlus1: val + 1}
			m.count++
			return
		}
		if e.key == key {
			m.entries[i].valPlus1 = val + 1
			return
		}
		i = (i + 1) & mask
	}
}

// u64Map is a pointer-free open-addressing map[uint64]uint32 (16 B/slot, noscan)
// with backward-shift deletion (no tombstones).
type u64MapEntry struct {
	key      uint64
	valPlus1 uint32
	_        uint32
}

type u64Map struct {
	entries []u64MapEntry
	mask    uint64
	count   int
}

func newU64Map(capHint int) u64Map {
	n := flatMapCap(capHint)
	if n == 0 {
		return u64Map{}
	}
	return u64Map{
		entries: make([]u64MapEntry, n),
		mask:    uint64(n - 1),
	}
}

func (m *u64Map) len() int { return m.count }

func (m *u64Map) get(key uint64) (uint32, bool) {
	if len(m.entries) == 0 {
		return 0, false
	}
	mask := m.mask
	i := mixU64(key) & mask
	for {
		e := m.entries[i]
		if e.valPlus1 == 0 {
			return 0, false
		}
		if e.key == key {
			return e.valPlus1 - 1, true
		}
		i = (i + 1) & mask
	}
}

func (m *u64Map) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := m.entries
	m.entries = make([]u64MapEntry, newCap)
	m.mask = uint64(newCap - 1)
	mask := m.mask
	for _, e := range old {
		if e.valPlus1 == 0 {
			continue
		}
		i := mixU64(e.key) & mask
		for m.entries[i].valPlus1 != 0 {
			i = (i + 1) & mask
		}
		m.entries[i] = e
	}
}

func (m *u64Map) set(key uint64, val uint32) {
	if len(m.entries) == 0 {
		m.grow(16)
	} else if (m.count+1)*5 > len(m.entries)*4 {
		m.grow(len(m.entries) << 1)
	}
	mask := m.mask
	i := mixU64(key) & mask
	for {
		e := m.entries[i]
		if e.valPlus1 == 0 {
			m.entries[i] = u64MapEntry{key: key, valPlus1: val + 1}
			m.count++
			return
		}
		if e.key == key {
			m.entries[i].valPlus1 = val + 1
			return
		}
		i = (i + 1) & mask
	}
}

func (m *u64Map) del(key uint64) {
	if len(m.entries) == 0 {
		return
	}
	mask := m.mask
	i := mixU64(key) & mask
	for {
		e := m.entries[i]
		if e.valPlus1 == 0 {
			return
		}
		if e.key == key {
			break
		}
		i = (i + 1) & mask
	}
	m.count--
	hole := i
	cur := (i + 1) & mask
	for {
		e := m.entries[cur]
		if e.valPlus1 == 0 {
			m.entries[hole] = u64MapEntry{}
			return
		}
		ideal := mixU64(e.key) & mask
		// Shift e back to hole if hole lies cyclically between ideal (inclusive) and cur (exclusive).
		if (hole-ideal)&mask < (cur-ideal)&mask {
			m.entries[hole] = e
			hole = cur
		}
		cur = (cur + 1) & mask
	}
}
