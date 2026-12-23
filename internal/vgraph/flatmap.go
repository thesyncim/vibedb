package vgraph

func flatMapCap(count int) int {
	if count <= 0 {
		return 0
	}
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

// u64U32Map is a pointer-free open-addressing map[uint64]uint32 (16 B/slot, noscan).
type u64U32Entry struct {
	key      uint64
	valPlus1 uint32
	_        uint32
}

type u64U32Map struct {
	entries []u64U32Entry
	mask    uint64
	count   int
}

func (m *u64U32Map) len() int { return m.count }

func (m *u64U32Map) get(key uint64) (uint32, bool) {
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

func (m *u64U32Map) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := m.entries
	m.entries = make([]u64U32Entry, newCap)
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

func (m *u64U32Map) set(key uint64, val uint32) {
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
			m.entries[i] = u64U32Entry{key: key, valPlus1: val + 1}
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

// u32U64Map is a pointer-free open-addressing map[uint32]uint64 (16 B/slot, noscan).
// Empty slots have occupied == 0, supporting all uint32 keys and all uint64 values.
type u32U64Entry struct {
	key      uint32
	occupied uint32
	val      uint64
}

type u32U64Map struct {
	entries []u32U64Entry
	mask    uint32
	count   int
}

func newU32U64Map(capHint int) u32U64Map {
	n := flatMapCap(capHint)
	if n == 0 {
		return u32U64Map{}
	}
	return u32U64Map{
		entries: make([]u32U64Entry, n),
		mask:    uint32(n - 1),
	}
}

func (m *u32U64Map) len() int { return m.count }

func (m *u32U64Map) get(key uint32) uint64 {
	if len(m.entries) == 0 {
		return 0
	}
	mask := m.mask
	i := mixU32(key) & mask
	for {
		e := m.entries[i]
		if e.occupied == 0 {
			return 0
		}
		if e.key == key {
			return e.val
		}
		i = (i + 1) & mask
	}
}

func (m *u32U64Map) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := m.entries
	m.entries = make([]u32U64Entry, newCap)
	m.mask = uint32(newCap - 1)
	mask := m.mask
	for _, e := range old {
		if e.occupied == 0 {
			continue
		}
		i := mixU32(e.key) & mask
		for m.entries[i].occupied != 0 {
			i = (i + 1) & mask
		}
		m.entries[i] = e
	}
}

func (m *u32U64Map) set(key uint32, val uint64) {
	if len(m.entries) == 0 {
		m.grow(16)
	} else if (m.count+1)*5 > len(m.entries)*4 {
		m.grow(len(m.entries) << 1)
	}
	mask := m.mask
	i := mixU32(key) & mask
	for {
		e := m.entries[i]
		if e.occupied == 0 {
			m.entries[i] = u32U64Entry{key: key, occupied: 1, val: val}
			m.count++
			return
		}
		if e.key == key {
			m.entries[i].val = val
			return
		}
		i = (i + 1) & mask
	}
}

func (m *u32U64Map) inc(key uint32) {
	if len(m.entries) == 0 {
		m.grow(16)
	} else if (m.count+1)*5 > len(m.entries)*4 {
		m.grow(len(m.entries) << 1)
	}
	mask := m.mask
	i := mixU32(key) & mask
	for {
		e := m.entries[i]
		if e.occupied == 0 {
			m.entries[i] = u32U64Entry{key: key, occupied: 1, val: 1}
			m.count++
			return
		}
		if e.key == key {
			m.entries[i].val++
			return
		}
		i = (i + 1) & mask
	}
}

func (m *u32U64Map) forEach(fn func(key uint32, val uint64)) {
	for _, e := range m.entries {
		if e.occupied != 0 {
			fn(e.key, e.val)
		}
	}
}
