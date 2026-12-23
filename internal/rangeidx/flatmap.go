package rangeidx

func flatMapCap(count int) int {
	if count <= 0 {
		return 0
	}
	want := count + (count >> 2) + 4
	capN := 16
	for capN < want {
		capN <<= 1
	}
	return capN
}

func mixU64(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

// u64U64Map is a pointer-free open-addressing map[uint64]uint64 (16 B/slot, noscan)
// with backward-shift deletion. Key 0 is stored out-of-band so every uint64 key
// and value is supported with zero sentinel bits.
type u64U64Entry struct {
	key uint64
	val uint64
}

type u64U64Map struct {
	entries []u64U64Entry
	mask    uint64
	count   int
	zeroVal uint64
	hasZero bool
}

func newU64U64Map(capHint int) u64U64Map {
	n := flatMapCap(capHint)
	if n == 0 {
		return u64U64Map{}
	}
	return u64U64Map{
		entries: make([]u64U64Entry, n),
		mask:    uint64(n - 1),
	}
}

func (m *u64U64Map) len() int { return m.count }

func (m *u64U64Map) get(key uint64) (uint64, bool) {
	if key == 0 {
		if m.hasZero {
			return m.zeroVal, true
		}
		return 0, false
	}
	if len(m.entries) == 0 {
		return 0, false
	}
	mask := m.mask
	i := mixU64(key) & mask
	for {
		e := m.entries[i]
		if e.key == 0 {
			return 0, false
		}
		if e.key == key {
			return e.val, true
		}
		i = (i + 1) & mask
	}
}

func (m *u64U64Map) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := m.entries
	m.entries = make([]u64U64Entry, newCap)
	m.mask = uint64(newCap - 1)
	mask := m.mask
	for _, e := range old {
		if e.key == 0 {
			continue
		}
		i := mixU64(e.key) & mask
		for m.entries[i].key != 0 {
			i = (i + 1) & mask
		}
		m.entries[i] = e
	}
}

func (m *u64U64Map) set(key, val uint64) {
	if key == 0 {
		if !m.hasZero {
			m.hasZero = true
			m.count++
		}
		m.zeroVal = val
		return
	}
	if len(m.entries) == 0 {
		m.grow(16)
	} else if (m.count+1)*5 > len(m.entries)*4 {
		m.grow(len(m.entries) << 1)
	}
	mask := m.mask
	i := mixU64(key) & mask
	for {
		e := m.entries[i]
		if e.key == 0 {
			m.entries[i] = u64U64Entry{key: key, val: val}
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

func (m *u64U64Map) del(key uint64) {
	if key == 0 {
		if m.hasZero {
			m.hasZero = false
			m.zeroVal = 0
			m.count--
		}
		return
	}
	if len(m.entries) == 0 {
		return
	}
	mask := m.mask
	i := mixU64(key) & mask
	for {
		e := m.entries[i]
		if e.key == 0 {
			return
		}
		if e.key == key {
			break
		}
		i = (i + 1) & mask
	}
	m.count--
	hole := i
	cur := (i + 1) & mask
	for {
		e := m.entries[cur]
		if e.key == 0 {
			m.entries[hole] = u64U64Entry{}
			return
		}
		ideal := mixU64(e.key) & mask
		if (hole-ideal)&mask < (cur-ideal)&mask {
			m.entries[hole] = e
			hole = cur
		}
		cur = (cur + 1) & mask
	}
}

// u64Set is a pointer-free open-addressing set of uint64 (8 B/slot, noscan)
// with backward-shift deletion.
type u64Set struct {
	keys    []uint64
	mask    uint64
	count   int
	hasZero bool
	ready   bool
}

func newU64Set(capHint int) u64Set {
	n := flatMapCap(capHint)
	if n < 16 {
		n = 16
	}
	return u64Set{
		keys:  make([]uint64, n),
		mask:  uint64(n - 1),
		ready: true,
	}
}

func (s *u64Set) active() bool { return s.ready }

func (s *u64Set) has(key uint64) bool {
	if key == 0 {
		return s.hasZero
	}
	if len(s.keys) == 0 {
		return false
	}
	mask := s.mask
	i := mixU64(key) & mask
	for {
		k := s.keys[i]
		if k == 0 {
			return false
		}
		if k == key {
			return true
		}
		i = (i + 1) & mask
	}
}

func (s *u64Set) grow(newCap int) {
	if newCap < 16 {
		newCap = 16
	}
	old := s.keys
	s.keys = make([]uint64, newCap)
	s.mask = uint64(newCap - 1)
	mask := s.mask
	for _, k := range old {
		if k == 0 {
			continue
		}
		i := mixU64(k) & mask
		for s.keys[i] != 0 {
			i = (i + 1) & mask
		}
		s.keys[i] = k
	}
}

func (s *u64Set) add(key uint64) {
	if key == 0 {
		if !s.hasZero {
			s.hasZero = true
			s.count++
		}
		return
	}
	if len(s.keys) == 0 {
		s.grow(16)
	} else if (s.count+1)*5 > len(s.keys)*4 {
		s.grow(len(s.keys) << 1)
	}
	mask := s.mask
	i := mixU64(key) & mask
	for {
		k := s.keys[i]
		if k == 0 {
			s.keys[i] = key
			s.count++
			return
		}
		if k == key {
			return
		}
		i = (i + 1) & mask
	}
}

func (s *u64Set) del(key uint64) {
	if key == 0 {
		if s.hasZero {
			s.hasZero = false
			s.count--
		}
		return
	}
	if len(s.keys) == 0 {
		return
	}
	mask := s.mask
	i := mixU64(key) & mask
	for {
		k := s.keys[i]
		if k == 0 {
			return
		}
		if k == key {
			break
		}
		i = (i + 1) & mask
	}
	s.count--
	hole := i
	cur := (i + 1) & mask
	for {
		k := s.keys[cur]
		if k == 0 {
			s.keys[hole] = 0
			return
		}
		ideal := mixU64(k) & mask
		if (hole-ideal)&mask < (cur-ideal)&mask {
			s.keys[hole] = k
			hole = cur
		}
		cur = (cur + 1) & mask
	}
}
