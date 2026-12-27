package codec

import "math/bits"

// intDictionary stores either dictionary codes for signed integers or
// frequencies of packed (parent, child) code pairs. Zero marks an empty
// slot, so dictionary codes are stored one-based. Counts start at one.
type intDictionary struct {
	keys   []uint64
	values []uint32
	count  int
}

func (d *intDictionary) reset(hint int) {
	size := 1 << bits.Len(uint(max(16, hint)*2-1))
	if len(d.keys) < size {
		d.keys = make([]uint64, size)
		d.values = make([]uint32, size)
	} else {
		clear(d.values)
	}
	d.count = 0
}

func mixU64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func (d *intDictionary) slot(key uint64) uint64 {
	if (d.count+1)*4 >= len(d.keys)*3 {
		d.grow()
	}
	mask := uint64(len(d.keys) - 1)
	slot := mixU64(key) & mask
	for d.values[slot] != 0 && d.keys[slot] != key {
		slot = (slot + 1) & mask
	}
	if d.values[slot] == 0 {
		d.keys[slot] = key
		d.count++
	}
	return slot
}

func (d *intDictionary) getOrInsert(key int64, next uint32) (uint32, bool) {
	slot := d.slot(uint64(key))
	if v := d.values[slot]; v != 0 {
		return v - 1, false
	}
	d.values[slot] = next + 1
	return next, true
}

func (d *intDictionary) incPair(parent, child uint32) uint32 {
	slot := d.slot(uint64(parent)<<32 | uint64(child))
	d.values[slot]++
	return d.values[slot]
}

func (d *intDictionary) grow() {
	keys, values := d.keys, d.values
	size := len(keys) * 2
	d.keys = make([]uint64, size)
	d.values = make([]uint32, size)
	mask := uint64(size - 1)
	for i, value := range values {
		if value == 0 {
			continue
		}
		slot := mixU64(keys[i]) & mask
		for d.values[slot] != 0 {
			slot = (slot + 1) & mask
		}
		d.keys[slot], d.values[slot] = keys[i], value
	}
}
