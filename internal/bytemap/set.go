package bytemap

// Set is a pointer-free []byte hash set backed by Table[struct{}].
// Each entry descriptor is 16 bytes (hash uint64, off uint32, len uint32) with
// zero value padding and zero Go pointers scanned by the GC.
// Not safe for concurrent use.
type Set struct {
	tbl Table[struct{}]
}

// NewSet returns a Set pre-sized for hint members.
func NewSet(hint int) *Set {
	s := &Set{}
	if hint > 0 {
		s.tbl.init(groupsForHint(hint), hint*16)
	}
	return s
}

// Add inserts key into the set and returns true if key was not already present.
func (s *Set) Add(key []byte) bool {
	_, replaced := s.tbl.Put(key, struct{}{})
	return !replaced
}

// Has reports whether key is present in the set.
func (s *Set) Has(key []byte) bool {
	return s.tbl.Has(key)
}

// Delete removes key from the set and returns true if it existed.
func (s *Set) Delete(key []byte) bool {
	_, deleted := s.tbl.Delete(key)
	return deleted
}

// Len returns the number of live members in the set.
func (s *Set) Len() int { return s.tbl.Len() }

// Reserve ensures the set can hold at least n members without rehashing.
func (s *Set) Reserve(n int) { s.tbl.Reserve(n) }

// Reset clears all members while keeping backing memory for zero-alloc reuse.
func (s *Set) Reset() { s.tbl.Reset() }

// Iterate invokes fn for each member until fn returns false. The key slice
// aliases the internal arena and must not be retained across mutating calls.
func (s *Set) Iterate(fn func(key []byte) bool) {
	s.tbl.Iterate(func(key []byte, _ struct{}) bool {
		return fn(key)
	})
}

// KeyAt returns the member key stored at raw slot idx if occupied, or nil.
func (s *Set) KeyAt(idx int) []byte { return s.tbl.KeyAt(idx) }
