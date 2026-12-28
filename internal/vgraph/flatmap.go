package vgraph

import "github.com/thesyncim/vibedb/internal/idxutil"

// u32U64Map is a pointer-free open-addressing uint32 -> uint64 table (16 B/slot, noscan).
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

// u32U32Map is a pointer-free open-addressing uint32 -> uint32 table (12 B/slot, noscan).
// Supports all uint32 keys and values plus backward-shift deletion without tombstones.
type u32U32Entry struct {
	key      uint32
	val      uint32
	occupied uint32
}

type u32U32Map struct {
	entries []u32U32Entry
	mask    uint32
	count   int
}

func newU32U32Map(capHint int) u32U32Map {
	n := idxutil.FlatCapacity(capHint)
	if n == 0 {
		return u32U32Map{}
	}
	return u32U32Map{
		entries: make([]u32U32Entry, n),
		mask:    uint32(n - 1),
	}
}

func (m *u32U32Map) len() int { return m.count }

func (m *u32U32Map) get(key uint32) (uint32, bool) {
	if m.count == 0 {
		return 0, false
	}
	mask := m.mask
	i := idxutil.Mix32(key) & mask
	for {
		e := m.entries[i]
		if e.occupied == 0 {
			return 0, false
		}
		if e.key == key {
			return e.val, true
		}
		i = (i + 1) & mask
	}
}

func (m *u32U32Map) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := m.entries
	m.entries = make([]u32U32Entry, newCap)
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

func (m *u32U32Map) set(key, val uint32) {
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
			m.entries[i] = u32U32Entry{key: key, val: val, occupied: 1}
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

func (m *u32U32Map) del(key uint32) bool {
	if m.count == 0 {
		return false
	}
	mask := m.mask
	hole := idxutil.Mix32(key) & mask
	for {
		e := m.entries[hole]
		if e.occupied == 0 {
			return false
		}
		if e.key == key {
			break
		}
		hole = (hole + 1) & mask
	}
	m.count--
	i := hole
	for {
		i = (i + 1) & mask
		e := m.entries[i]
		if e.occupied == 0 {
			m.entries[hole] = u32U32Entry{}
			return true
		}
		home := idxutil.Mix32(e.key) & mask
		if (i-home)&mask >= (i-hole)&mask {
			m.entries[hole] = e
			hole = i
		}
	}
}

func (m *u32U32Map) forEach(fn func(key, val uint32)) {
	for _, e := range m.entries {
		if e.occupied != 0 {
			fn(e.key, e.val)
		}
	}
}

// u64U32Map is a pointer-free open-addressing uint64 -> uint32 table (16 B/slot, noscan).
// Supports all uint64 keys and all uint32 values (including InvalidNodeID tombstones).
type u64U32Entry struct {
	key      uint64
	val      uint32
	occupied uint32
}

type u64U32Map struct {
	entries []u64U32Entry
	mask    uint64
	count   int
}

func newU64U32Map(capHint int) u64U32Map {
	n := idxutil.FlatCapacity(capHint)
	if n == 0 {
		return u64U32Map{}
	}
	return u64U32Map{
		entries: make([]u64U32Entry, n),
		mask:    uint64(n - 1),
	}
}

func (m *u64U32Map) len() int { return m.count }

func (m *u64U32Map) get(key uint64) (uint32, bool) {
	if m.count == 0 {
		return 0, false
	}
	mask := m.mask
	i := idxutil.Mix64(key) & mask
	for {
		e := m.entries[i]
		if e.occupied == 0 {
			return 0, false
		}
		if e.key == key {
			return e.val, true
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
		if e.occupied == 0 {
			continue
		}
		i := idxutil.Mix64(e.key) & mask
		for m.entries[i].occupied != 0 {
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
	i := idxutil.Mix64(key) & mask
	for {
		e := m.entries[i]
		if e.occupied == 0 {
			m.entries[i] = u64U32Entry{key: key, val: val, occupied: 1}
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

func (m *u64U32Map) forEach(fn func(key uint64, val uint32)) {
	for _, e := range m.entries {
		if e.occupied != 0 {
			fn(e.key, e.val)
		}
	}
}

// u32NodeMetaMap is a pointer-free open-addressing uint32 -> NodeMeta table (noscan).
type u32NodeMetaEntry struct {
	key      uint32
	occupied uint32
	val      NodeMeta
}

type u32NodeMetaMap struct {
	entries []u32NodeMetaEntry
	mask    uint32
	count   int
}

func newU32NodeMetaMap(capHint int) u32NodeMetaMap {
	n := idxutil.FlatCapacity(capHint)
	if n == 0 {
		return u32NodeMetaMap{}
	}
	return u32NodeMetaMap{
		entries: make([]u32NodeMetaEntry, n),
		mask:    uint32(n - 1),
	}
}

func (m *u32NodeMetaMap) len() int { return m.count }

func (m *u32NodeMetaMap) get(key uint32) (NodeMeta, bool) {
	if m.count == 0 {
		return NodeMeta{}, false
	}
	mask := m.mask
	i := idxutil.Mix32(key) & mask
	for {
		e := m.entries[i]
		if e.occupied == 0 {
			return NodeMeta{}, false
		}
		if e.key == key {
			return e.val, true
		}
		i = (i + 1) & mask
	}
}

func (m *u32NodeMetaMap) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := m.entries
	m.entries = make([]u32NodeMetaEntry, newCap)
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

func (m *u32NodeMetaMap) set(key uint32, val NodeMeta) {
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
			m.entries[i] = u32NodeMetaEntry{key: key, occupied: 1, val: val}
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

func (m *u32NodeMetaMap) forEach(fn func(key uint32, val NodeMeta)) {
	for _, e := range m.entries {
		if e.occupied != 0 {
			fn(e.key, e.val)
		}
	}
}

// u32Set is a pointer-free open-addressing set of valid NodeIDs (< InvalidNodeID).
// Slots store key+1 (4 B/slot, noscan); 0 denotes an empty slot.
type u32Set struct {
	entries []uint32
	mask    uint32
	count   int
}

func (s *u32Set) len() int { return s.count }

func (s *u32Set) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := s.entries
	s.entries = make([]uint32, newCap)
	s.mask = uint32(newCap - 1)
	mask := s.mask
	for _, v := range old {
		if v == 0 {
			continue
		}
		i := idxutil.Mix32(v-1) & mask
		for s.entries[i] != 0 {
			i = (i + 1) & mask
		}
		s.entries[i] = v
	}
}

func (s *u32Set) add(key uint32) {
	if key == InvalidNodeID {
		return
	}
	if len(s.entries) == 0 {
		s.grow(16)
	} else if (s.count+1)*5 > len(s.entries)*4 {
		s.grow(len(s.entries) << 1)
	}
	v := key + 1
	mask := s.mask
	i := idxutil.Mix32(key) & mask
	for {
		cur := s.entries[i]
		if cur == 0 {
			s.entries[i] = v
			s.count++
			return
		}
		if cur == v {
			return
		}
		i = (i + 1) & mask
	}
}

func (s *u32Set) forEach(fn func(key uint32)) {
	for _, v := range s.entries {
		if v != 0 {
			fn(v - 1)
		}
	}
}

// rangeOccupied marks a populated u32RangeEntry slot in off's MSB so empty
// ranges (len == 0, e.g. cleared cold overrides) remain distinguishable from
// absent keys inside a 16-byte pointer-free slot.
const rangeOccupied uint64 = 1 << 63

type u32RangeEntry struct {
	off uint64
	key uint32
	len uint32
}

// u32RangeMap is a pointer-free open-addressing map from NodeID to a slice
// range (off, len) inside a contiguous CSR data slab (16 B/slot, noscan).
type u32RangeMap struct {
	entries []u32RangeEntry
	mask    uint32
	count   int
}

func newU32RangeMap(capHint int) u32RangeMap {
	n := idxutil.FlatCapacity(capHint)
	if n == 0 {
		return u32RangeMap{}
	}
	return u32RangeMap{
		entries: make([]u32RangeEntry, n),
		mask:    uint32(n - 1),
	}
}

func (m *u32RangeMap) get(key uint32) (uint64, uint32, bool) {
	if m.count == 0 {
		return 0, 0, false
	}
	mask := m.mask
	i := idxutil.Mix32(key) & mask
	for {
		e := m.entries[i]
		if e.off == 0 {
			return 0, 0, false
		}
		if e.key == key {
			return e.off &^ rangeOccupied, e.len, true
		}
		i = (i + 1) & mask
	}
}

func (m *u32RangeMap) set(key uint32, off uint64, ln uint32) {
	if len(m.entries) == 0 {
		n := 16
		m.entries = make([]u32RangeEntry, n)
		m.mask = uint32(n - 1)
	} else if (m.count+1)*5 > len(m.entries)*4 {
		old := m.entries
		newCap := len(old) << 1
		m.entries = make([]u32RangeEntry, newCap)
		m.mask = uint32(newCap - 1)
		mask := m.mask
		for _, e := range old {
			if e.off == 0 {
				continue
			}
			i := idxutil.Mix32(e.key) & mask
			for m.entries[i].off != 0 {
				i = (i + 1) & mask
			}
			m.entries[i] = e
		}
	}
	tagged := off | rangeOccupied
	mask := m.mask
	i := idxutil.Mix32(key) & mask
	for {
		e := m.entries[i]
		if e.off == 0 {
			m.entries[i] = u32RangeEntry{off: tagged, key: key, len: ln}
			m.count++
			return
		}
		if e.key == key {
			m.entries[i].off = tagged
			m.entries[i].len = ln
			return
		}
		i = (i + 1) & mask
	}
}

func (m *u32RangeMap) forEach(fn func(key uint32, off uint64, ln uint32)) {
	for _, e := range m.entries {
		if e.off != 0 {
			fn(e.key, e.off&^rangeOccupied, e.len)
		}
	}
}

// u32SliceMap is a flat open-addressing table mapping uint32 NodeIDs to slices
// during DeltaBuilder construction. Immutable DeltaOverlay flattens entries
// into contiguous CSR slabs indexed by pointer-free u32RangeMap.
type u32SliceEntry[T any] struct {
	key      uint32
	occupied uint32
	val      []T
}

type u32SliceMap[T any] struct {
	entries []u32SliceEntry[T]
	mask    uint32
	count   int
}

func newU32SliceMap[T any](capHint int) u32SliceMap[T] {
	n := idxutil.FlatCapacity(capHint)
	if n == 0 {
		return u32SliceMap[T]{}
	}
	return u32SliceMap[T]{
		entries: make([]u32SliceEntry[T], n),
		mask:    uint32(n - 1),
	}
}

func (m *u32SliceMap[T]) len() int { return m.count }

func (m *u32SliceMap[T]) get(key uint32) []T {
	if m.count == 0 {
		return nil
	}
	mask := m.mask
	i := idxutil.Mix32(key) & mask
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

func (m *u32SliceMap[T]) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := m.entries
	m.entries = make([]u32SliceEntry[T], newCap)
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

func (m *u32SliceMap[T]) set(key uint32, val []T) {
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
			m.entries[i] = u32SliceEntry[T]{key: key, occupied: 1, val: val}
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

func (m *u32SliceMap[T]) del(key uint32) bool {
	if m.count == 0 {
		return false
	}
	mask := m.mask
	hole := idxutil.Mix32(key) & mask
	for {
		e := m.entries[hole]
		if e.occupied == 0 {
			return false
		}
		if e.key == key {
			break
		}
		hole = (hole + 1) & mask
	}
	m.count--
	i := hole
	for {
		i = (i + 1) & mask
		e := m.entries[i]
		if e.occupied == 0 {
			m.entries[hole] = u32SliceEntry[T]{}
			return true
		}
		home := idxutil.Mix32(e.key) & mask
		if (i-home)&mask >= (i-hole)&mask {
			m.entries[hole] = e
			hole = i
		}
	}
}

func (m *u32SliceMap[T]) forEach(fn func(key uint32, val []T)) {
	for _, e := range m.entries {
		if e.occupied != 0 {
			fn(e.key, e.val)
		}
	}
}

func flattenSliceMap[T any](m *u32SliceMap[T]) (u32RangeMap, []T) {
	if m.len() == 0 {
		return u32RangeMap{}, nil
	}
	total := 0
	m.forEach(func(_ uint32, s []T) {
		total += len(s)
	})
	idx := newU32RangeMap(m.len())
	var data []T
	if total > 0 {
		data = make([]T, 0, total)
	}
	m.forEach(func(k uint32, s []T) {
		off := uint64(len(data))
		data = append(data, s...)
		idx.set(k, off, uint32(len(s)))
	})
	return idx, data
}
