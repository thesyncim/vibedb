package flatmap

// Set is a pointer-free, power-of-two open-addressed integer set backed by a
// single flat slice with zero-sentinel probing and tombstone-free
// backward-shift deletion. Key 0 is tracked via hasZero.
//
// Zero value is an empty set ready for use. Not safe for concurrent use.
type Set[K IntKey] struct {
	keys    []K
	mask    uint64
	len     int
	maxLoad int
	hasZero bool
}

// NewSet returns a Set pre-sized to hold hint elements without rehashing.
// A hint <= 0 defers allocation until the first Add.
func NewSet[K IntKey](hint int) *Set[K] {
	s := &Set[K]{}
	if hint > 0 {
		s.grow(capForHint(hint))
	}
	return s
}

// Len returns the number of live elements in the set.
func (s *Set[K]) Len() int { return s.len }

// Has reports whether k is present in the set.
func (s *Set[K]) Has(k K) bool {
	if k == 0 {
		return s.hasZero
	}
	if len(s.keys) == 0 {
		return false
	}
	mask := s.mask
	idx := hashKey(k) & mask
	for {
		cur := s.keys[idx]
		if cur == k {
			return true
		}
		if cur == 0 {
			return false
		}
		idx = (idx + 1) & mask
	}
}

// Add inserts k into the set and returns true if k was not already present.
func (s *Set[K]) Add(k K) bool {
	if k == 0 {
		if s.hasZero {
			return false
		}
		s.hasZero = true
		s.len++
		return true
	}
	if len(s.keys) == 0 {
		s.grow(minCap)
	}
	mask := s.mask
	idx := hashKey(k) & mask
	for {
		cur := s.keys[idx]
		if cur == k {
			return false
		}
		if cur == 0 {
			nonZero := s.len
			if s.hasZero {
				nonZero--
			}
			if nonZero >= s.maxLoad {
				s.grow(len(s.keys) << 1)
				s.insertUnique(k)
				return true
			}
			s.keys[idx] = k
			s.len++
			return true
		}
		idx = (idx + 1) & mask
	}
}

// Delete removes k from the set using tombstone-free backward-shift deletion
// and returns true if k was present.
func (s *Set[K]) Delete(k K) bool {
	if k == 0 {
		if !s.hasZero {
			return false
		}
		s.hasZero = false
		s.len--
		return true
	}
	if s.len == 0 || len(s.keys) == 0 {
		return false
	}
	mask := s.mask
	idx := hashKey(k) & mask
	for {
		cur := s.keys[idx]
		if cur == k {
			break
		}
		if cur == 0 {
			return false
		}
		idx = (idx + 1) & mask
	}

	hole := idx
	j := (idx + 1) & mask
	for {
		cand := s.keys[j]
		if cand == 0 {
			break
		}
		home := hashKey(cand) & mask
		if (hole-home)&mask < (j-home)&mask {
			s.keys[hole] = cand
			hole = j
		}
		j = (j + 1) & mask
	}
	s.keys[hole] = 0
	s.len--
	return true
}

// Reset removes all elements while retaining backing slice capacity for
// zero-allocation reuse.
func (s *Set[K]) Reset() {
	if s.len == 0 {
		return
	}
	clear(s.keys)
	s.hasZero = false
	s.len = 0
}

// Clear removes all elements and releases the backing slice.
func (s *Set[K]) Clear() {
	*s = Set[K]{}
}

// Reserve ensures the set can hold at least n non-zero elements without
// rehashing.
func (s *Set[K]) Reserve(n int) {
	if n <= 0 {
		return
	}
	want := capForHint(n)
	if want > len(s.keys) {
		s.grow(want)
	}
}

// Range calls fn for each live element until fn returns false.
// Iteration order is unspecified.
func (s *Set[K]) Range(fn func(K) bool) {
	if s.len == 0 {
		return
	}
	if s.hasZero && !fn(0) {
		return
	}
	for _, k := range s.keys {
		if k != 0 && !fn(k) {
			return
		}
	}
}

// AppendTo appends all elements in the set to dst and returns the extended
// slice. Iteration order is unspecified.
func (s *Set[K]) AppendTo(dst []K) []K {
	if s.len == 0 {
		return dst
	}
	if s.hasZero {
		dst = append(dst, 0)
	}
	for _, k := range s.keys {
		if k != 0 {
			dst = append(dst, k)
		}
	}
	return dst
}

func (s *Set[K]) insertUnique(k K) {
	mask := s.mask
	idx := hashKey(k) & mask
	for s.keys[idx] != 0 {
		idx = (idx + 1) & mask
	}
	s.keys[idx] = k
	s.len++
}

func (s *Set[K]) grow(newCap int) {
	if newCap < minCap {
		newCap = minCap
	}
	oldKeys := s.keys
	hasZero := s.hasZero

	s.keys = make([]K, newCap)
	s.mask = uint64(newCap - 1)
	s.maxLoad = maxLoad(newCap)
	s.len = 0
	s.hasZero = hasZero
	if hasZero {
		s.len = 1
	}

	for _, k := range oldKeys {
		if k != 0 {
			s.insertUnique(k)
		}
	}
}
