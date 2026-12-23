package graph

func mixU64(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

// u64NodeEntry is a 16-byte pointer-free (noscan) open-addressing hash entry.
// Empty slots have valPlus1 == 0, supporting NodeID(0) and all uint64 keys.
type u64NodeEntry struct {
	key      uint64
	valPlus1 uint32
	_        uint32
}

type u64NodeMap struct {
	entries []u64NodeEntry
	mask    uint64
	count   int
}

func (m *u64NodeMap) len() int { return m.count }

func (m *u64NodeMap) get(key uint64) (NodeID, bool) {
	if len(m.entries) == 0 {
		return InvalidNodeID, false
	}
	mask := m.mask
	i := mixU64(key) & mask
	for {
		e := m.entries[i]
		if e.valPlus1 == 0 {
			return InvalidNodeID, false
		}
		if e.key == key {
			return NodeID(e.valPlus1 - 1), true
		}
		i = (i + 1) & mask
	}
}

func (m *u64NodeMap) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := m.entries
	m.entries = make([]u64NodeEntry, newCap)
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

func (m *u64NodeMap) set(key uint64, val NodeID) {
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
			m.entries[i] = u64NodeEntry{key: key, valPlus1: uint32(val) + 1}
			m.count++
			return
		}
		if e.key == key {
			m.entries[i].valPlus1 = uint32(val) + 1
			return
		}
		i = (i + 1) & mask
	}
}
