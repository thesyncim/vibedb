package rangeidx

import "github.com/thesyncim/vibedb/internal/flatmap"

// u64U64Map is a pointer-free open-addressing map[uint64]uint64 backed by flatmap.Table.
type u64U64Map struct {
	tbl flatmap.Table[uint64, uint64]
}

func newU64U64Map(capHint int) u64U64Map {
	var m u64U64Map
	m.tbl.Reserve(capHint)
	return m
}

func (m *u64U64Map) len() int                      { return m.tbl.Len() }
func (m *u64U64Map) get(key uint64) (uint64, bool) { return m.tbl.Get(key) }
func (m *u64U64Map) set(key, val uint64)           { m.tbl.Set(key, val) }
func (m *u64U64Map) del(key uint64)                { m.tbl.Delete(key) }

// u64Set is a pointer-free open-addressing set of uint64 backed by flatmap.Set.
type u64Set struct {
	set   flatmap.Set[uint64]
	ready bool
}

func newU64Set(capHint int) u64Set {
	var s u64Set
	if capHint < 16 {
		capHint = 16
	}
	s.set.Reserve(capHint)
	s.ready = true
	return s
}

func (s *u64Set) active() bool        { return s.ready }
func (s *u64Set) has(key uint64) bool { return s.set.Has(key) }
func (s *u64Set) add(key uint64)      { s.set.Add(key) }
func (s *u64Set) del(key uint64)      { s.set.Delete(key) }
