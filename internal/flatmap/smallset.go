package flatmap

const smallSetInlineCap = 8

// SmallSet stores up to 8 integer elements inline with zero heap allocations
// and transparently spills to Set[K] once a 9th distinct element is inserted.
//
// Zero value is an empty set ready for use. Not safe for concurrent use.
type SmallSet[K IntKey] struct {
	inline  [smallSetInlineCap]K
	n       uint8
	spilled bool
	big     Set[K]
}

// Len returns the number of live elements in the set.
func (s *SmallSet[K]) Len() int {
	if s.spilled {
		return s.big.Len()
	}
	return int(s.n)
}

// Has reports whether k is present in the set.
func (s *SmallSet[K]) Has(k K) bool {
	if s.spilled {
		return s.big.Has(k)
	}
	for i := range int(s.n) {
		if s.inline[i] == k {
			return true
		}
	}
	return false
}

// Add inserts k and returns true if k was not already present.
func (s *SmallSet[K]) Add(k K) bool {
	if s.spilled {
		return s.big.Add(k)
	}
	n := int(s.n)
	for i := range n {
		if s.inline[i] == k {
			return false
		}
	}
	if n < smallSetInlineCap {
		s.inline[n] = k
		s.n++
		return true
	}
	s.big.Reserve(smallSetInlineCap * 2)
	for i := range smallSetInlineCap {
		s.big.Add(s.inline[i])
	}
	s.spilled = true
	s.n = 0
	return s.big.Add(k)
}

// Delete removes k and returns true if k was present.
func (s *SmallSet[K]) Delete(k K) bool {
	if s.spilled {
		return s.big.Delete(k)
	}
	n := int(s.n)
	for i := range n {
		if s.inline[i] == k {
			last := n - 1
			s.inline[i] = s.inline[last]
			s.inline[last] = 0
			s.n--
			return true
		}
	}
	return false
}

// Reset removes all elements and returns to the inline fast path while
// retaining any spilled Set capacity for zero-allocation future spills.
func (s *SmallSet[K]) Reset() {
	s.n = 0
	if s.spilled {
		s.big.Reset()
		s.spilled = false
	}
}

// AppendTo appends all elements in the set to dst and returns the extended
// slice. Iteration order is unspecified.
func (s *SmallSet[K]) AppendTo(dst []K) []K {
	if s.spilled {
		return s.big.AppendTo(dst)
	}
	return append(dst, s.inline[:s.n]...)
}
