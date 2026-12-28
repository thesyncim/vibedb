package corpusio

const (
	minFlatCap = 16
)

func nextPow2(n int) int {
	if n <= minFlatCap {
		return minFlatCap
	}
	n--
	n |= n >> 1
	n |= n >> 2
	n |= n >> 4
	n |= n >> 8
	n |= n >> 16
	n |= n >> 32
	return n + 1
}

func hashU32(k uint32) uint32 {
	k ^= k >> 16
	k *= 0x7feb352d
	k ^= k >> 15
	k *= 0x846ca68b
	k ^= k >> 16
	return k
}

func hashU64(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

// U32Set is a zero-pointer open-addressed set of uint32 keys.
type U32Set struct {
	slots   []uint32
	count   int
	hasZero bool
}

func (s *U32Set) Len() int {
	if s.hasZero {
		return s.count + 1
	}
	return s.count
}

func (s *U32Set) Reset() {
	clear(s.slots)
	s.count = 0
	s.hasZero = false
}

func (s *U32Set) Reserve(n int) {
	if n <= 0 {
		return
	}
	need := nextPow2((n*10)/7 + 1)
	if len(s.slots) < need {
		s.rehash(need)
	}
}

func (s *U32Set) rehash(size int) {
	old := s.slots
	next := make([]uint32, size)
	mask := uint32(size - 1)
	for _, k := range old {
		if k == 0 {
			continue
		}
		pos := hashU32(k) & mask
		for next[pos] != 0 {
			pos = (pos + 1) & mask
		}
		next[pos] = k
	}
	s.slots = next
}

func (s *U32Set) Has(k uint32) bool {
	if k == 0 {
		return s.hasZero
	}
	if len(s.slots) == 0 {
		return false
	}
	mask := uint32(len(s.slots) - 1)
	for pos := hashU32(k) & mask; ; pos = (pos + 1) & mask {
		cur := s.slots[pos]
		if cur == k {
			return true
		}
		if cur == 0 {
			return false
		}
	}
}

// Add inserts k and reports whether k was newly added.
func (s *U32Set) Add(k uint32) bool {
	if k == 0 {
		if s.hasZero {
			return false
		}
		s.hasZero = true
		return true
	}
	if len(s.slots) == 0 {
		s.rehash(minFlatCap)
	} else if (s.count+1)*10 > len(s.slots)*7 {
		s.rehash(len(s.slots) * 2)
	}
	mask := uint32(len(s.slots) - 1)
	for pos := hashU32(k) & mask; ; pos = (pos + 1) & mask {
		cur := s.slots[pos]
		if cur == k {
			return false
		}
		if cur == 0 {
			s.slots[pos] = k
			s.count++
			return true
		}
	}
}

// Delete removes k using backward-shift deletion and reports whether it existed.
func (s *U32Set) Delete(k uint32) bool {
	if k == 0 {
		if !s.hasZero {
			return false
		}
		s.hasZero = false
		return true
	}
	if len(s.slots) == 0 {
		return false
	}
	mask := uint32(len(s.slots) - 1)
	for pos := hashU32(k) & mask; ; pos = (pos + 1) & mask {
		cur := s.slots[pos]
		if cur == 0 {
			return false
		}
		if cur == k {
			i := pos
			j := (i + 1) & mask
			for {
				jk := s.slots[j]
				if jk == 0 {
					s.slots[i] = 0
					break
				}
				r := hashU32(jk) & mask
				if (i-r)&mask < (j-r)&mask {
					s.slots[i] = jk
					i = j
				}
				j = (j + 1) & mask
			}
			s.count--
			return true
		}
	}
}

func (s *U32Set) Range(fn func(uint32) bool) {
	if s.hasZero && !fn(0) {
		return
	}
	for _, k := range s.slots {
		if k != 0 && !fn(k) {
			return
		}
	}
}

func (s *U32Set) AppendTo(dst []uint32) []uint32 {
	if s.hasZero {
		dst = append(dst, 0)
	}
	for _, k := range s.slots {
		if k != 0 {
			dst = append(dst, k)
		}
	}
	return dst
}

// U64Set is a zero-pointer open-addressed set of uint64 keys.
type U64Set struct {
	slots   []uint64
	count   int
	hasZero bool
}

func (s *U64Set) Len() int {
	if s.hasZero {
		return s.count + 1
	}
	return s.count
}

func (s *U64Set) Reset() {
	clear(s.slots)
	s.count = 0
	s.hasZero = false
}

func (s *U64Set) Reserve(n int) {
	if n <= 0 {
		return
	}
	need := nextPow2((n*10)/7 + 1)
	if len(s.slots) < need {
		s.rehash(need)
	}
}

func (s *U64Set) rehash(size int) {
	old := s.slots
	next := make([]uint64, size)
	mask := uint64(size - 1)
	for _, k := range old {
		if k == 0 {
			continue
		}
		pos := hashU64(k) & mask
		for next[pos] != 0 {
			pos = (pos + 1) & mask
		}
		next[pos] = k
	}
	s.slots = next
}

func (s *U64Set) Has(k uint64) bool {
	if k == 0 {
		return s.hasZero
	}
	if len(s.slots) == 0 {
		return false
	}
	mask := uint64(len(s.slots) - 1)
	for pos := hashU64(k) & mask; ; pos = (pos + 1) & mask {
		cur := s.slots[pos]
		if cur == k {
			return true
		}
		if cur == 0 {
			return false
		}
	}
}

// Add inserts k and reports whether k was newly added.
func (s *U64Set) Add(k uint64) bool {
	if k == 0 {
		if s.hasZero {
			return false
		}
		s.hasZero = true
		return true
	}
	if len(s.slots) == 0 {
		s.rehash(minFlatCap)
	} else if (s.count+1)*10 > len(s.slots)*7 {
		s.rehash(len(s.slots) * 2)
	}
	mask := uint64(len(s.slots) - 1)
	for pos := hashU64(k) & mask; ; pos = (pos + 1) & mask {
		cur := s.slots[pos]
		if cur == k {
			return false
		}
		if cur == 0 {
			s.slots[pos] = k
			s.count++
			return true
		}
	}
}

// Delete removes k using backward-shift deletion and reports whether it existed.
func (s *U64Set) Delete(k uint64) bool {
	if k == 0 {
		if !s.hasZero {
			return false
		}
		s.hasZero = false
		return true
	}
	if len(s.slots) == 0 {
		return false
	}
	mask := uint64(len(s.slots) - 1)
	for pos := hashU64(k) & mask; ; pos = (pos + 1) & mask {
		cur := s.slots[pos]
		if cur == 0 {
			return false
		}
		if cur == k {
			i := pos
			j := (i + 1) & mask
			for {
				jk := s.slots[j]
				if jk == 0 {
					s.slots[i] = 0
					break
				}
				r := hashU64(jk) & mask
				if (i-r)&mask < (j-r)&mask {
					s.slots[i] = jk
					i = j
				}
				j = (j + 1) & mask
			}
			s.count--
			return true
		}
	}
}

func (s *U64Set) AppendTo(dst []uint64) []uint64 {
	if s.hasZero {
		dst = append(dst, 0)
	}
	for _, k := range s.slots {
		if k != 0 {
			dst = append(dst, k)
		}
	}
	return dst
}

type u64Entry[V any] struct {
	key uint64
	val V
}

// U64Table is an open-addressed table mapping uint64 keys to values of type V.
// When V contains no pointers, the backing slice contains zero GC pointers.
type U64Table[V any] struct {
	slots   []u64Entry[V]
	count   int
	hasZero bool
	zeroVal V
}

func (t *U64Table[V]) Len() int {
	if t.hasZero {
		return t.count + 1
	}
	return t.count
}

func (t *U64Table[V]) Reset() {
	clear(t.slots)
	t.count = 0
	t.hasZero = false
	var z V
	t.zeroVal = z
}

func (t *U64Table[V]) Reserve(n int) {
	if n <= 0 {
		return
	}
	need := nextPow2((n*10)/7 + 1)
	if len(t.slots) < need {
		t.rehash(need)
	}
}

func (t *U64Table[V]) rehash(size int) {
	old := t.slots
	next := make([]u64Entry[V], size)
	mask := uint64(size - 1)
	for _, e := range old {
		if e.key == 0 {
			continue
		}
		pos := hashU64(e.key) & mask
		for next[pos].key != 0 {
			pos = (pos + 1) & mask
		}
		next[pos] = e
	}
	t.slots = next
}

func (t *U64Table[V]) Get(k uint64) (V, bool) {
	if k == 0 {
		if t.hasZero {
			return t.zeroVal, true
		}
		var z V
		return z, false
	}
	if len(t.slots) == 0 {
		var z V
		return z, false
	}
	mask := uint64(len(t.slots) - 1)
	for pos := hashU64(k) & mask; ; pos = (pos + 1) & mask {
		cur := t.slots[pos]
		if cur.key == k {
			return cur.val, true
		}
		if cur.key == 0 {
			var z V
			return z, false
		}
	}
}

func (t *U64Table[V]) Put(k uint64, v V) (prev V, replaced bool) {
	if k == 0 {
		if t.hasZero {
			prev = t.zeroVal
			t.zeroVal = v
			return prev, true
		}
		t.hasZero = true
		t.zeroVal = v
		return prev, false
	}
	if len(t.slots) == 0 {
		t.rehash(minFlatCap)
	} else if (t.count+1)*10 > len(t.slots)*7 {
		t.rehash(len(t.slots) * 2)
	}
	mask := uint64(len(t.slots) - 1)
	for pos := hashU64(k) & mask; ; pos = (pos + 1) & mask {
		cur := &t.slots[pos]
		if cur.key == k {
			prev = cur.val
			cur.val = v
			return prev, true
		}
		if cur.key == 0 {
			cur.key = k
			cur.val = v
			t.count++
			return prev, false
		}
	}
}

func (t *U64Table[V]) Delete(k uint64) (prev V, deleted bool) {
	if k == 0 {
		if !t.hasZero {
			return prev, false
		}
		prev = t.zeroVal
		var z V
		t.zeroVal = z
		t.hasZero = false
		return prev, true
	}
	if len(t.slots) == 0 {
		return prev, false
	}
	mask := uint64(len(t.slots) - 1)
	for pos := hashU64(k) & mask; ; pos = (pos + 1) & mask {
		cur := t.slots[pos]
		if cur.key == 0 {
			return prev, false
		}
		if cur.key == k {
			prev = cur.val
			i := pos
			j := (i + 1) & mask
			for {
				je := t.slots[j]
				if je.key == 0 {
					t.slots[i] = u64Entry[V]{}
					break
				}
				r := hashU64(je.key) & mask
				if (i-r)&mask < (j-r)&mask {
					t.slots[i] = je
					i = j
				}
				j = (j + 1) & mask
			}
			t.count--
			return prev, true
		}
	}
}

func (t *U64Table[V]) Range(fn func(key uint64, val V) bool) {
	if t.hasZero {
		if !fn(0, t.zeroVal) {
			return
		}
	}
	for i := range t.slots {
		if t.slots[i].key != 0 {
			if !fn(t.slots[i].key, t.slots[i].val) {
				return
			}
		}
	}
}

type u32Entry[V any] struct {
	key uint32
	val V
}

// U32Table is an open-addressed table mapping uint32 keys to values of type V.
type U32Table[V any] struct {
	slots   []u32Entry[V]
	count   int
	hasZero bool
	zeroVal V
}

func (t *U32Table[V]) Len() int {
	if t.hasZero {
		return t.count + 1
	}
	return t.count
}

func (t *U32Table[V]) Reserve(n int) {
	if n <= 0 {
		return
	}
	need := nextPow2((n*10)/7 + 1)
	if len(t.slots) < need {
		t.rehash(need)
	}
}

func (t *U32Table[V]) rehash(size int) {
	old := t.slots
	next := make([]u32Entry[V], size)
	mask := uint32(size - 1)
	for _, e := range old {
		if e.key == 0 {
			continue
		}
		pos := hashU32(e.key) & mask
		for next[pos].key != 0 {
			pos = (pos + 1) & mask
		}
		next[pos] = e
	}
	t.slots = next
}

func (t *U32Table[V]) Get(k uint32) (V, bool) {
	if k == 0 {
		if t.hasZero {
			return t.zeroVal, true
		}
		var z V
		return z, false
	}
	if len(t.slots) == 0 {
		var z V
		return z, false
	}
	mask := uint32(len(t.slots) - 1)
	for pos := hashU32(k) & mask; ; pos = (pos + 1) & mask {
		cur := t.slots[pos]
		if cur.key == k {
			return cur.val, true
		}
		if cur.key == 0 {
			var z V
			return z, false
		}
	}
}

func (t *U32Table[V]) Put(k uint32, v V) (prev V, replaced bool) {
	if k == 0 {
		if t.hasZero {
			prev = t.zeroVal
			t.zeroVal = v
			return prev, true
		}
		t.hasZero = true
		t.zeroVal = v
		return prev, false
	}
	if len(t.slots) == 0 {
		t.rehash(minFlatCap)
	} else if (t.count+1)*10 > len(t.slots)*7 {
		t.rehash(len(t.slots) * 2)
	}
	mask := uint32(len(t.slots) - 1)
	for pos := hashU32(k) & mask; ; pos = (pos + 1) & mask {
		cur := &t.slots[pos]
		if cur.key == k {
			prev = cur.val
			cur.val = v
			return prev, true
		}
		if cur.key == 0 {
			cur.key = k
			cur.val = v
			t.count++
			return prev, false
		}
	}
}
