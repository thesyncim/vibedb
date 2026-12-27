package vgraph

import "github.com/thesyncim/vibedb/internal/idxutil"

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
	n := idxutil.FlatCapacity(capHint)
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
	i := idxutil.Mix32(key) & mask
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
		i := idxutil.Mix32(e.key) & mask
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
	i := idxutil.Mix32(key) & mask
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
	i := idxutil.Mix32(key) & mask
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
