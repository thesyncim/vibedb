package hybrid

// u64ToU32Slot is one 16-byte pointer-free entry in u64ToU32Table.
type u64ToU32Slot struct {
	key  uint64
	val  uint32
	used uint32
}

// u64ToU32Table is a compact, pointer-free (noscan) open-addressed flat table
// mapping uint64 keys to uint32 values.
type u64ToU32Table struct {
	slots []u64ToU32Slot
	count int
}

func u64TableCap(entries int) int {
	size := 16
	need := entries * 2
	for size < need {
		size <<= 1
	}
	return size
}

func newU64ToU32Table(capacity int) *u64ToU32Table {
	t := &u64ToU32Table{}
	if capacity > 0 {
		t.slots = make([]u64ToU32Slot, u64TableCap(capacity))
	}
	return t
}

func (t *u64ToU32Table) len() int {
	if t == nil {
		return 0
	}
	return t.count
}

func (t *u64ToU32Table) get(key uint64) (uint32, bool) {
	if t == nil || t.count == 0 {
		return 0, false
	}
	slots := t.slots
	mask := uint64(len(slots) - 1)
	for pos := hashDocID(key) & mask; ; pos = (pos + 1) & mask {
		s := slots[pos]
		if s.used == 0 {
			return 0, false
		}
		if s.key == key {
			return s.val, true
		}
	}
}

func (t *u64ToU32Table) grow(nextCap int) {
	old := t.slots
	slots := make([]u64ToU32Slot, nextCap)
	mask := uint64(nextCap - 1)
	for _, s := range old {
		if s.used == 0 {
			continue
		}
		for pos := hashDocID(s.key) & mask; ; pos = (pos + 1) & mask {
			if slots[pos].used == 0 {
				slots[pos] = s
				break
			}
		}
	}
	t.slots = slots
}

func (t *u64ToU32Table) set(key uint64, val uint32) (uint32, bool) {
	if len(t.slots) == 0 {
		t.grow(16)
	}
	mask := uint64(len(t.slots) - 1)
	for pos := hashDocID(key) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if s.used == 0 {
			if (t.count+1)*2 > len(t.slots) {
				t.grow(len(t.slots) * 2)
				return t.insertFresh(key, val)
			}
			*s = u64ToU32Slot{key: key, val: val, used: 1}
			t.count++
			return 0, false
		}
		if s.key == key {
			prev := s.val
			s.val = val
			return prev, true
		}
	}
}

func (t *u64ToU32Table) insertFresh(key uint64, val uint32) (uint32, bool) {
	mask := uint64(len(t.slots) - 1)
	for pos := hashDocID(key) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if s.used == 0 {
			*s = u64ToU32Slot{key: key, val: val, used: 1}
			t.count++
			return 0, false
		}
	}
}
