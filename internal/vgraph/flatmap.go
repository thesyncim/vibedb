package vgraph

import "github.com/thesyncim/vibedb/internal/flatmap"

// u32U64Map is a pointer-free open-addressing uint32 -> uint64 table backed by flatmap.Table.
type u32U64Map struct {
	tbl flatmap.Table[uint32, uint64]
}

func newU32U64Map(capHint int) u32U64Map {
	var m u32U64Map
	m.tbl.Reserve(capHint)
	return m
}

func (m *u32U64Map) len() int { return m.tbl.Len() }

func (m *u32U64Map) get(key uint32) uint64 {
	v, _ := m.tbl.Get(key)
	return v
}

func (m *u32U64Map) set(key uint32, val uint64) { m.tbl.Set(key, val) }

func (m *u32U64Map) inc(key uint32) {
	if p := m.tbl.GetPtr(key); p != nil {
		*p++
		return
	}
	m.tbl.Set(key, 1)
}

func (m *u32U64Map) forEach(fn func(key uint32, val uint64)) {
	m.tbl.Range(func(k uint32, v uint64) bool {
		fn(k, v)
		return true
	})
}

// u32U32Map is a pointer-free open-addressing uint32 -> uint32 table backed by flatmap.Table.
type u32U32Map struct {
	tbl flatmap.Table[uint32, uint32]
}

func newU32U32Map(capHint int) u32U32Map {
	var m u32U32Map
	m.tbl.Reserve(capHint)
	return m
}

func (m *u32U32Map) len() int                      { return m.tbl.Len() }
func (m *u32U32Map) get(key uint32) (uint32, bool) { return m.tbl.Get(key) }
func (m *u32U32Map) set(key, val uint32)           { m.tbl.Set(key, val) }
func (m *u32U32Map) del(key uint32) bool           { return m.tbl.Delete(key) }

func (m *u32U32Map) forEach(fn func(key, val uint32)) {
	m.tbl.Range(func(k, v uint32) bool {
		fn(k, v)
		return true
	})
}

// u64U32Map is a pointer-free open-addressing uint64 -> uint32 table backed by flatmap.Table.
type u64U32Map struct {
	tbl flatmap.Table[uint64, uint32]
}

func newU64U32Map(capHint int) u64U32Map {
	var m u64U32Map
	m.tbl.Reserve(capHint)
	return m
}

func (m *u64U32Map) len() int                      { return m.tbl.Len() }
func (m *u64U32Map) get(key uint64) (uint32, bool) { return m.tbl.Get(key) }
func (m *u64U32Map) set(key uint64, val uint32)    { m.tbl.Set(key, val) }

func (m *u64U32Map) forEach(fn func(key uint64, val uint32)) {
	m.tbl.Range(func(k uint64, v uint32) bool {
		fn(k, v)
		return true
	})
}

// u32NodeMetaMap is a pointer-free open-addressing uint32 -> NodeMeta table backed by flatmap.Table.
type u32NodeMetaMap struct {
	tbl flatmap.Table[uint32, NodeMeta]
}

func newU32NodeMetaMap(capHint int) u32NodeMetaMap {
	var m u32NodeMetaMap
	m.tbl.Reserve(capHint)
	return m
}

func (m *u32NodeMetaMap) len() int                        { return m.tbl.Len() }
func (m *u32NodeMetaMap) get(key uint32) (NodeMeta, bool) { return m.tbl.Get(key) }
func (m *u32NodeMetaMap) set(key uint32, val NodeMeta)    { m.tbl.Set(key, val) }

func (m *u32NodeMetaMap) forEach(fn func(key uint32, val NodeMeta)) {
	m.tbl.Range(func(k uint32, v NodeMeta) bool {
		fn(k, v)
		return true
	})
}

// u32Set is a pointer-free open-addressing set of valid NodeIDs (< InvalidNodeID)
// backed by flatmap.Set.
type u32Set struct {
	set flatmap.Set[uint32]
}

func (s *u32Set) len() int { return s.set.Len() }

func (s *u32Set) add(key uint32) {
	if key == InvalidNodeID {
		return
	}
	s.set.Add(key)
}

func (s *u32Set) forEach(fn func(key uint32)) {
	s.set.Range(func(k uint32) bool {
		fn(k)
		return true
	})
}

type rangeSpan struct {
	off uint64
	ln  uint32
}

// u32RangeMap is a pointer-free open-addressing map from NodeID to a slice
// range (off, len) inside a contiguous CSR data slab backed by flatmap.Table.
type u32RangeMap struct {
	tbl flatmap.Table[uint32, rangeSpan]
}

func newU32RangeMap(capHint int) u32RangeMap {
	var m u32RangeMap
	m.tbl.Reserve(capHint)
	return m
}

func (m *u32RangeMap) len() int { return m.tbl.Len() }

func (m *u32RangeMap) get(key uint32) (uint64, uint32, bool) {
	sp, ok := m.tbl.Get(key)
	if !ok {
		return 0, 0, false
	}
	return sp.off, sp.ln, true
}

func (m *u32RangeMap) set(key uint32, off uint64, ln uint32) {
	m.tbl.Set(key, rangeSpan{off: off, ln: ln})
}

func (m *u32RangeMap) forEach(fn func(key uint32, off uint64, ln uint32)) {
	m.tbl.Range(func(k uint32, sp rangeSpan) bool {
		fn(k, sp.off, sp.ln)
		return true
	})
}

// u32SliceMap is a flat open-addressing table mapping uint32 NodeIDs to slices
// during DeltaBuilder construction, backed by flatmap.Table.
type u32SliceMap[T any] struct {
	tbl flatmap.Table[uint32, []T]
}

func newU32SliceMap[T any](capHint int) u32SliceMap[T] {
	var m u32SliceMap[T]
	m.tbl.Reserve(capHint)
	return m
}

func (m *u32SliceMap[T]) len() int { return m.tbl.Len() }

func (m *u32SliceMap[T]) get(key uint32) []T {
	v, _ := m.tbl.Get(key)
	return v
}

func (m *u32SliceMap[T]) set(key uint32, val []T) { m.tbl.Set(key, val) }
func (m *u32SliceMap[T]) del(key uint32) bool     { return m.tbl.Delete(key) }

func (m *u32SliceMap[T]) forEach(fn func(key uint32, val []T)) {
	m.tbl.Range(func(k uint32, v []T) bool {
		fn(k, v)
		return true
	})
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
