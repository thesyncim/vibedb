// Package idxutil provides concrete, pointer-free entries for index tables and
// ranking buffers. The caller owns the tables and any synchronization.
package idxutil

import "math/bits"

// Mix64 is the MurmurHash3 finalizer. The low bits select a slot in a
// power-of-two table even for sequential or aligned document IDs.
func Mix64(k uint64) uint64 {
	k ^= k >> 33
	k *= 0xff51afd7ed558ccd
	k ^= k >> 33
	k *= 0xc4ceb9fe1a85ec53
	return k ^ (k >> 33)
}

// SplitMix64 is the SplitMix64 finalizer. Its output must remain stable for
// persisted graph hash tables and deterministic sampling.
func SplitMix64(z uint64) uint64 {
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// Small tables start at 16 slots. Saturate before rounding up so even an
// untrusted capacity hint cannot wrap the shift on 32-bit platforms.
const maxSlots = 1 << (bits.UintSize - 2)

func tableSize(n int) int {
	return 1 << bits.Len(uint(max(16, n)-1))
}

// IDCapacity reserves at most half the slots for live entries.
func IDCapacity(n int) int {
	if n > maxSlots/2 {
		return maxSlots
	}
	return tableSize(2 * max(0, n))
}

// FlatCapacity sizes a compact table for up to 80% occupancy.
func FlatCapacity(n int) int {
	if n <= 0 {
		return 0
	}
	if n > maxSlots/2 {
		return maxSlots
	}
	return tableSize(n + n/4 + 4)
}

// IdentityIDs reports whether each external ID is its own ordinal.
func IdentityIDs(ids []uint64) bool {
	for i, id := range ids {
		if id != uint64(i) {
			return false
		}
	}
	return true
}

// Explicit occupancy keeps all 64 key bits and 32 value bits usable in
// a 16-byte slot, including document zero and the maximum ordinal.
type idSlot struct {
	key   uint64
	value uint32
	used  uint32
}

// IDMap maps external IDs to ordinals at a maximum load of 50%. The zero
// value is ready to use. Do not copy a populated table.
type IDMap struct {
	slots []idSlot
	count int
}

// Init replaces the table with an empty one sized for n entries.
func (m *IDMap) Init(n int) {
	*m = IDMap{}
	if n > 0 {
		m.slots = make([]idSlot, IDCapacity(n))
	}
}

func NewIDMap(n int) *IDMap {
	m := new(IDMap)
	m.Init(n)
	return m
}

func (m *IDMap) Len() int {
	if m == nil {
		return 0
	}
	return m.count
}

// Bytes reports the size of the pointer-free backing array.
func (m *IDMap) Bytes() int64 {
	return int64(len(m.slots)) * 16
}

func (m *IDMap) Get(key uint64) (uint32, bool) {
	if m.count != 0 {
		mask := uint64(len(m.slots) - 1)
		for i := Mix64(key) & mask; m.slots[i].used != 0; i = (i + 1) & mask {
			if m.slots[i].key == key {
				return m.slots[i].value, true
			}
		}
	}
	return 0, false
}

// Set returns the previous value and whether the key was already present.
func (m *IDMap) Set(key uint64, value uint32) (uint32, bool) {
	return m.put(key, value, len(m.slots)/2)
}

// FlatMap trades a higher load (up to 80%) for less memory in posting and
// graph dictionaries. Lookups and deletions use the same probe chains.
type FlatMap struct{ IDMap }

func NewFlatMap(n int) FlatMap {
	var m FlatMap
	if n > 0 {
		m.slots = make([]idSlot, FlatCapacity(n))
	}
	return m
}

func (m *FlatMap) Set(key uint64, value uint32) (uint32, bool) {
	return m.put(key, value, len(m.slots)*4/5)
}

func (m *IDMap) put(key uint64, value uint32, limit int) (uint32, bool) {
	if len(m.slots) == 0 {
		m.grow()
		limit = len(m.slots)
	}
	mask := uint64(len(m.slots) - 1)
	i := Mix64(key) & mask
	for m.slots[i].used != 0 {
		if m.slots[i].key == key {
			prev := m.slots[i].value
			m.slots[i].value = value
			return prev, true
		}
		i = (i + 1) & mask
	}
	// Replacements never grow the table, even at the load limit.
	if m.count >= limit {
		m.grow()
		i = m.emptySlot(key)
	}
	m.slots[i] = idSlot{key: key, value: value, used: 1}
	m.count++
	return 0, false
}

func (m *IDMap) emptySlot(key uint64) uint64 {
	mask := uint64(len(m.slots) - 1)
	i := Mix64(key) & mask
	for m.slots[i].used != 0 {
		i = (i + 1) & mask
	}
	return i
}

func (m *IDMap) grow() {
	old := m.slots
	m.slots = make([]idSlot, max(16, 2*len(old)))
	for _, s := range old {
		if s.used != 0 {
			m.slots[m.emptySlot(s.key)] = s
		}
	}
}

// Delete shifts entries back across the hole only when their probe chain
// passes through it. Masked distances handle chains wrapping past slot zero.
func (m *IDMap) Delete(key uint64) (uint32, bool) {
	if m == nil || m.count == 0 {
		return 0, false
	}
	slots := m.slots
	mask := uint64(len(slots) - 1)
	hole := Mix64(key) & mask
	for slots[hole].used != 0 {
		if slots[hole].key == key {
			prev := slots[hole].value
			m.count--
			for i := (hole + 1) & mask; slots[i].used != 0; i = (i + 1) & mask {
				home := Mix64(slots[i].key) & mask
				if (hole-home)&mask < (i-home)&mask {
					slots[hole] = slots[i]
					hole = i
				}
			}
			slots[hole] = idSlot{}
			return prev, true
		}
		hole = (hole + 1) & mask
	}
	return 0, false
}
