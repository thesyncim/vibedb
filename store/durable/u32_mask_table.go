package durable

// u32MaskSlot is one 16-byte pointer-free entry in u32MaskTable.
// used=1 supports the full uint32 key domain (including 0 and MaxUint32).
type u32MaskSlot struct {
	key  uint32
	used uint32
	mask uint64
}

// u32MaskTable is a compact, pointer-free (noscan) open-addressed flat table
// mapping uint32 posting-tile IDs to uint64 bitmasks. Callers may back small
// tables with a stack array for zero heap allocations.
type u32MaskTable struct {
	slots []u32MaskSlot // power-of-two capacity, load factor <= 0.5
	count int
}

func mixU32(k uint32) uint32 {
	k ^= k >> 16
	k *= 0x7feb352d
	k ^= k >> 15
	k *= 0x846ca68b
	k ^= k >> 16
	return k
}

func u32MaskTableCap(entries int) int {
	size := 16
	need := entries * 2
	for size < need {
		size <<= 1
	}
	return size
}

func (t *u32MaskTable) init(entries int) {
	if entries > 0 {
		t.slots = make([]u32MaskSlot, u32MaskTableCap(entries))
	}
}

func (t *u32MaskTable) initStack(buf []u32MaskSlot) {
	clear(buf)
	t.slots = buf
	t.count = 0
}

func (t *u32MaskTable) get(key uint32) (uint64, bool) {
	if t == nil || t.count == 0 {
		return 0, false
	}
	slots := t.slots
	mask := uint32(len(slots) - 1)
	for pos := mixU32(key) & mask; ; pos = (pos + 1) & mask {
		s := slots[pos]
		if s.used == 0 {
			return 0, false
		}
		if s.key == key {
			return s.mask, true
		}
	}
}

func (t *u32MaskTable) grow(nextCap int) {
	old := t.slots
	slots := make([]u32MaskSlot, nextCap)
	mask := uint32(nextCap - 1)
	for _, s := range old {
		if s.used == 0 {
			continue
		}
		for pos := mixU32(s.key) & mask; ; pos = (pos + 1) & mask {
			if slots[pos].used == 0 {
				slots[pos] = s
				break
			}
		}
	}
	t.slots = slots
}

func (t *u32MaskTable) or(key uint32, bits uint64) {
	if len(t.slots) == 0 {
		t.grow(16)
	}
	mask := uint32(len(t.slots) - 1)
	for pos := mixU32(key) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if s.used == 0 {
			if (t.count+1)*2 > len(t.slots) {
				t.grow(len(t.slots) * 2)
				t.insertOrFresh(key, bits)
				return
			}
			*s = u32MaskSlot{key: key, used: 1, mask: bits}
			t.count++
			return
		}
		if s.key == key {
			s.mask |= bits
			return
		}
	}
}

func (t *u32MaskTable) insertOrFresh(key uint32, bits uint64) {
	mask := uint32(len(t.slots) - 1)
	for pos := mixU32(key) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if s.used == 0 {
			*s = u32MaskSlot{key: key, used: 1, mask: bits}
			t.count++
			return
		}
	}
}

func (t *u32MaskTable) set(key uint32, val uint64) {
	if len(t.slots) == 0 {
		t.grow(16)
	}
	mask := uint32(len(t.slots) - 1)
	for pos := mixU32(key) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if s.used == 0 {
			if (t.count+1)*2 > len(t.slots) {
				t.grow(len(t.slots) * 2)
				t.insertOrFresh(key, val)
				return
			}
			*s = u32MaskSlot{key: key, used: 1, mask: val}
			t.count++
			return
		}
		if s.key == key {
			s.mask = val
			return
		}
	}
}

// termSeenSlot is one 16-byte pointer-free slot in an open-addressed set of
// byte slices stored inside a single contiguous arena. hash=0 denotes empty.
type termSeenSlot struct {
	off  uint32
	len  uint32
	hash uint64
}

func hashUniqueTerm(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	if h == 0 {
		return 1
	}
	return h
}
