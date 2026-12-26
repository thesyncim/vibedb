package bytemap

import "github.com/thesyncim/vibedb/internal/memlife"

// Set is a pointer-free []byte hash set backed by Table[struct{}].
// Each entry descriptor is 8 bytes (off uint32, len uint32) with zero value
// padding and zero Go pointers scanned by the GC.
// Not safe for concurrent use.
type Set struct {
	tbl Table[struct{}]
}

// NewSet returns a Set pre-sized for hint members.
func NewSet(hint int) *Set {
	s := &Set{}
	if hint > 0 {
		s.tbl.init(groupsForHint(hint), arenaCapForHint(hint))
	}
	return s
}

// NewSetWithBackend returns a Set whose key byte arena is allocated through
// backend (charged to memlife.TagByteMap) and released deterministically by Close.
func NewSetWithBackend(hint int, b memlife.Backend) *Set {
	s := &Set{tbl: Table[struct{}]{backend: b}}
	if hint > 0 {
		s.tbl.init(groupsForHint(hint), arenaCapForHint(hint))
	}
	return s
}

// Add inserts key into the set and returns true if key was not already present.
func (s *Set) Add(key []byte) bool {
	_, replaced := s.tbl.Put(key, struct{}{})
	return !replaced
}

// AddString inserts string key into the set without allocating a []byte(key)
// copy and returns true if key was not already present.
func (s *Set) AddString(key string) bool {
	_, replaced := s.tbl.PutString(key, struct{}{})
	return !replaced
}

// PutString inserts string key into the set without allocating a []byte(key)
// copy and returns true if key was not already present.
func (s *Set) PutString(key string) bool {
	_, replaced := s.tbl.PutString(key, struct{}{})
	return !replaced
}

// Has reports whether key is present in the set.
func (s *Set) Has(key []byte) bool {
	return s.tbl.Has(key)
}

// HasString reports whether string key is present in the set without
// allocating a []byte(key) copy.
func (s *Set) HasString(key string) bool {
	return s.tbl.HasString(key)
}

// Delete removes key from the set and returns true if it existed.
func (s *Set) Delete(key []byte) bool {
	_, deleted := s.tbl.Delete(key)
	return deleted
}

// DeleteString removes string key from the set without allocating a
// []byte(key) copy and returns true if it existed.
func (s *Set) DeleteString(key string) bool {
	_, deleted := s.tbl.DeleteString(key)
	return deleted
}

// Len returns the number of live members in the set.
func (s *Set) Len() int { return s.tbl.Len() }

// Reserve ensures the set can hold at least n members without rehashing.
func (s *Set) Reserve(n int) { s.tbl.Reserve(n) }

// Reset clears all members while keeping backing memory for zero-alloc reuse.
func (s *Set) Reset() { s.tbl.Reset() }

// Close releases any backend-managed arena region and detaches all backing
// slices immediately. Safe to call multiple times.
func (s *Set) Close() error { return s.tbl.Close() }

// Iterate invokes fn for each member until fn returns false. The key slice
// aliases the internal arena and must not be retained across mutating calls.
func (s *Set) Iterate(fn func(key []byte) bool) {
	s.tbl.Iterate(func(key []byte, _ struct{}) bool {
		return fn(key)
	})
}

// KeyAt returns the member key stored at raw slot idx if occupied, or nil.
func (s *Set) KeyAt(idx int) []byte { return s.tbl.KeyAt(idx) }
