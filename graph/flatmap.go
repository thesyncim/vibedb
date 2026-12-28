package graph

import "math/bits"

func mixU64(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

func mixU32(k uint32) uint32 {
	k ^= k >> 16
	k *= 0x7feb352d
	k ^= k >> 15
	k *= 0x846ca68b
	k ^= k >> 16
	return k
}

func flatCap(n int) int {
	if n <= 0 {
		return 0
	}
	return 1 << bits.Len(uint(max(16, n+n/4+4)-1))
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

// u32HyperEntry is an open-addressing entry used while MemoryBuilder collects
// hyperedges grouped by Context NodeID.
type u32HyperEntry struct {
	key      uint32
	occupied uint32
	val      []HyperTuple
}

type u32HyperMap struct {
	entries []u32HyperEntry
	mask    uint32
	count   int
}

func (m *u32HyperMap) get(key uint32) []HyperTuple {
	if m.count == 0 {
		return nil
	}
	mask := m.mask
	i := mixU32(key) & mask
	for {
		e := m.entries[i]
		if e.occupied == 0 {
			return nil
		}
		if e.key == key {
			return e.val
		}
		i = (i + 1) & mask
	}
}

func (m *u32HyperMap) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := m.entries
	m.entries = make([]u32HyperEntry, newCap)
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

func (m *u32HyperMap) appendTuple(h HyperTuple) {
	key := uint32(h.Context)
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
			m.entries[i] = u32HyperEntry{key: key, occupied: 1, val: []HyperTuple{h}}
			m.count++
			return
		}
		if e.key == key {
			m.entries[i].val = append(e.val, h)
			return
		}
		i = (i + 1) & mask
	}
}

func (m *u32HyperMap) forEach(fn func(ctx NodeID, tuples []HyperTuple)) {
	for _, e := range m.entries {
		if e.occupied != 0 {
			fn(NodeID(e.key), e.val)
		}
	}
}

// hyperCSR stores immutable hyperedges in a contiguous pointer-free (noscan)
// slab indexed by a pointer-free open-addressing range table.
type hyperRangeEntry struct {
	key      uint32
	len      uint32
	off      uint32
	occupied uint32
}

type hyperCSR struct {
	idx  []hyperRangeEntry
	mask uint32
	data []HyperTuple
}

func (m *u32HyperMap) freeze(total uint64) hyperCSR {
	if m.count == 0 || total == 0 {
		return hyperCSR{}
	}
	capN := flatCap(m.count)
	idx := make([]hyperRangeEntry, capN)
	mask := uint32(capN - 1)
	data := make([]HyperTuple, 0, total)
	for _, e := range m.entries {
		if e.occupied == 0 || len(e.val) == 0 {
			continue
		}
		off := uint32(len(data))
		data = append(data, e.val...)
		i := mixU32(e.key) & mask
		for idx[i].occupied != 0 {
			i = (i + 1) & mask
		}
		idx[i] = hyperRangeEntry{
			key:      e.key,
			len:      uint32(len(e.val)),
			off:      off,
			occupied: 1,
		}
	}
	return hyperCSR{idx: idx, mask: mask, data: data}
}

func (h *hyperCSR) get(ctx NodeID) []HyperTuple {
	if len(h.idx) == 0 {
		return nil
	}
	key := uint32(ctx)
	mask := h.mask
	i := mixU32(key) & mask
	for {
		e := h.idx[i]
		if e.occupied == 0 {
			return nil
		}
		if e.key == key {
			end := uint64(e.off) + uint64(e.len)
			return h.data[e.off:end:end]
		}
		i = (i + 1) & mask
	}
}
