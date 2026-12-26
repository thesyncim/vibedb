package sparsevec

func flatMapCap(count int) int {
	if count <= 0 {
		return 0
	}
	maxInt := uint64(^uint(0) >> 1)
	if uint64(count) > maxInt/4 {
		return int(uint64(1) << (62 - (maxInt >> 63) + (maxInt >> 63)))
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

// u32Int32Map is a pointer-free open-addressing map[uint32]int32 (8 B/slot, noscan)
// for non-negative active-list indices. Empty slots have valPlus1 == 0.
type u32Int32Entry struct {
	key      uint32
	valPlus1 uint32
}

type u32Int32Map struct {
	entries []u32Int32Entry
	mask    uint32
	count   int
}

func (m *u32Int32Map) init(capHint int) {
	n := flatMapCap(capHint)
	if n == 0 {
		n = 16
	}
	m.entries = make([]u32Int32Entry, n)
	m.mask = uint32(n - 1)
	m.count = 0
}

func (m *u32Int32Map) get(key uint32) (int32, bool) {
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
			return int32(e.valPlus1 - 1), true
		}
		i = (i + 1) & mask
	}
}

func (m *u32Int32Map) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := m.entries
	m.entries = make([]u32Int32Entry, newCap)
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

func (m *u32Int32Map) set(key uint32, val int32) {
	if len(m.entries) == 0 {
		m.grow(16)
	} else if m.count >= (len(m.entries)/5)*4 {
		m.grow(len(m.entries) << 1)
	}
	mask := m.mask
	i := mixU32(key) & mask
	for {
		e := m.entries[i]
		if e.valPlus1 == 0 {
			m.entries[i] = u32Int32Entry{key: key, valPlus1: uint32(val) + 1}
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

// u64U32Map is a pointer-free open-addressing map[uint64]uint32 (16 B/slot, noscan)
// with backward-shift deletion. Empty slots have valPlus1 == 0.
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

func newU64U32Map(capHint int) u64U32Map {
	n := flatMapCap(capHint)
	if n == 0 {
		return u64U32Map{}
	}
	return u64U32Map{
		entries: make([]u64U32Entry, n),
		mask:    uint64(n - 1),
	}
}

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
	} else if m.count >= (len(m.entries)/5)*4 {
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

func (m *u64U32Map) del(key uint64) {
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
			m.entries[hole] = u64U32Entry{}
			return
		}
		ideal := mixU64(e.key) & mask
		if (hole-ideal)&mask < (cur-ideal)&mask {
			m.entries[hole] = e
			hole = cur
		}
		cur = (cur + 1) & mask
	}
}
