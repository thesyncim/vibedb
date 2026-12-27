package idxutil

func Mix32(k uint32) uint32 {
	k ^= k >> 16
	k *= 0x7feb352d
	k ^= k >> 15
	k *= 0x846ca68b
	return k ^ (k >> 16)
}

type termSlot struct {
	key          uint32
	indexPlusOne uint32
}

// TermMap maps term IDs to posting list indices in 8 bytes per slot.
// Index zero is valid. MaxUint32 is reserved for the empty sentinel.
type TermMap struct {
	slots []termSlot
	mask  uint32
	count int
}

func NewTermMap(n int) TermMap {
	if n <= 0 {
		return TermMap{}
	}
	size := FlatCapacity(n)
	return TermMap{slots: make([]termSlot, size), mask: uint32(size - 1)}
}

func (m *TermMap) Get(key uint32) (uint32, bool) {
	if m.count != 0 {
		mask := m.mask
		for i := Mix32(key) & mask; m.slots[i].indexPlusOne != 0; i = (i + 1) & mask {
			if m.slots[i].key == key {
				return m.slots[i].indexPlusOne - 1, true
			}
		}
	}
	return 0, false
}

func (m *TermMap) emptySlot(key uint32) uint32 {
	i := Mix32(key) & m.mask
	for m.slots[i].indexPlusOne != 0 {
		i = (i + 1) & m.mask
	}
	return i
}

func (m *TermMap) grow() {
	old := m.slots
	m.slots = make([]termSlot, max(16, len(old)*2))
	m.mask = uint32(len(m.slots) - 1)
	for _, s := range old {
		if s.indexPlusOne != 0 {
			m.slots[m.emptySlot(s.key)] = s
		}
	}
}

func (m *TermMap) Set(key, index uint32) {
	if len(m.slots) == 0 {
		m.grow()
	}
	mask := m.mask
	i := Mix32(key) & mask
	for m.slots[i].indexPlusOne != 0 {
		if m.slots[i].key == key {
			m.slots[i].indexPlusOne = index + 1
			return
		}
		i = (i + 1) & mask
	}
	if m.count >= len(m.slots)*4/5 {
		m.grow()
		i = m.emptySlot(key)
	}
	m.slots[i] = termSlot{key: key, indexPlusOne: index + 1}
	m.count++
}
