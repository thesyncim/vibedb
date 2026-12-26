package hnsw

// u64ToU32Slot is one 16-byte pointer-free entry in u64ToU32Table.
// Storing used explicitly supports the full uint64 key and uint32 value ranges
// (including 0 and MaxUint32) with zero overflow or sentinel edge cases.
type u64ToU32Slot struct {
	key  uint64
	val  uint32
	used uint32
}

// u64ToU32Table is a compact, pointer-free (noscan) open-addressed flat table
// mapping uint64 keys to uint32 values with backward-shift deletion.
type u64ToU32Table struct {
	slots []u64ToU32Slot // power-of-two capacity, load factor <= 0.5
	count int
}

func mixU64(k uint64) uint64 {
	k ^= k >> 33
	k *= 0xff51afd7ed558ccd
	k ^= k >> 33
	k *= 0xc4ceb9fe1a85ec53
	k ^= k >> 33
	return k
}

func u64TableCap(entries int) int {
	if entries <= 0 {
		return 16
	}
	maxInt := uint64(^uint(0) >> 1)
	if uint64(entries) > maxInt/4 {
		return int(uint64(1) << (62 - (maxInt >> 63) + (maxInt >> 63)))
	}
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

func (t *u64ToU32Table) init(capacity int) {
	if capacity > 0 {
		t.slots = make([]u64ToU32Slot, u64TableCap(capacity))
	}
}

func (t *u64ToU32Table) len() int {
	if t == nil {
		return 0
	}
	return t.count
}

func (t *u64ToU32Table) bytes() int64 {
	if t == nil {
		return 0
	}
	return int64(len(t.slots)) * 16
}

func (t *u64ToU32Table) get(key uint64) (uint32, bool) {
	if t == nil || t.count == 0 {
		return 0, false
	}
	slots := t.slots
	mask := uint64(len(slots) - 1)
	for pos := mixU64(key) & mask; ; pos = (pos + 1) & mask {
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
		for pos := mixU64(s.key) & mask; ; pos = (pos + 1) & mask {
			if slots[pos].used == 0 {
				slots[pos] = s
				break
			}
		}
	}
	t.slots = slots
}

// set inserts or replaces key->val and returns the previous value and whether
// key already existed.
func (t *u64ToU32Table) set(key uint64, val uint32) (uint32, bool) {
	if len(t.slots) == 0 {
		t.grow(16)
	}
	mask := uint64(len(t.slots) - 1)
	for pos := mixU64(key) & mask; ; pos = (pos + 1) & mask {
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
	for pos := mixU64(key) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if s.used == 0 {
			*s = u64ToU32Slot{key: key, val: val, used: 1}
			t.count++
			return 0, false
		}
	}
}

// del removes key using backward-shift deletion so probe chains never accumulate
// tombstones.
func (t *u64ToU32Table) del(key uint64) (uint32, bool) {
	if t == nil || t.count == 0 {
		return 0, false
	}
	slots := t.slots
	mask := uint64(len(slots) - 1)
	pos := mixU64(key) & mask
	for {
		s := slots[pos]
		if s.used == 0 {
			return 0, false
		}
		if s.key == key {
			prev := s.val
			t.count--
			hole := pos
			for {
				next := (pos + 1) & mask
				ns := slots[next]
				if ns.used == 0 {
					slots[hole] = u64ToU32Slot{}
					return prev, true
				}
				home := mixU64(ns.key) & mask
				if (next > hole && (home <= hole || home > next)) ||
					(next < hole && (home <= hole && home > next)) {
					slots[hole] = ns
					hole = next
				}
				pos = next
			}
		}
		pos = (pos + 1) & mask
	}
}
