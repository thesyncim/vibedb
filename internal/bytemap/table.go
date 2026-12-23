// Package bytemap provides pointer-free, 8-way carry-free SWAR hash tables,
// sets, and ordered byte slabs keyed directly by []byte to avoid string([]byte)
// allocations and Go GC pointer scanning on hot paths.
package bytemap

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
)

const (
	groupWidth = 8

	ctrlEmpty   uint8 = 0x80
	ctrlDeleted uint8 = 0xFE

	loBits uint64 = 0x0101010101010101
	hiBits uint64 = 0x8080808080808080
	mask7F uint64 = 0x7F7F7F7F7F7F7F7F

	// Load factor ceiling: 7/8 = 87.5%.
	loadNum = 7
	loadDen = 8

	hashSeed0 uint64 = 0xa0761d6478bd642f
	hashSeed1 uint64 = 0xe7037ed1a0b428db
	hashSeed2 uint64 = 0x8ebc6af09c88c6e3
	hashSeed3 uint64 = 0x589965cc75374cc3

	minCompactDeadBytes = 4096
)

// ErrArenaOverflow is raised when total stored key bytes would exceed the
// uint32 offset range (4 GiB - 1).
var ErrArenaOverflow = errors.New("bytemap: arena exceeds uint32 offset limit")

type entry[V any] struct {
	hash uint64
	off  uint32
	len  uint32
	val  V
}

// Table is an open-addressed hash table keyed directly by []byte.
// Keys are stored contiguously in a flat byte arena referenced by uint32
// offsets and lengths, so Go's GC scans zero key pointers regardless of entry
// count. Slices returned by Get/KeyAt/Iterate are valid until the next mutating
// call that compacts, grows, or resets the table. Not safe for concurrent use.
type Table[V any] struct {
	ctrl       []byte
	entries    []entry[V]
	arena      []byte
	len        int
	growthLeft int
	deadBytes  int
	groupMask  uint64
}

// NewTable returns a Table pre-sized for hint entries (0 allocates lazily on
// first Put).
func NewTable[V any](hint int) *Table[V] {
	t := &Table[V]{}
	if hint > 0 {
		t.init(groupsForHint(hint), hint*16)
	}
	return t
}

func groupsForHint(hint int) int {
	if hint <= 0 {
		return 1
	}
	// Minimum capacity C such that C*7/8 >= hint and C is a multiple of 8 power of two.
	need := (uint64(hint)*loadDen + loadNum - 1) / loadNum
	if need < groupWidth {
		need = groupWidth
	}
	capPow2 := uint64(1) << bits.Len64(need-1)
	if capPow2 < groupWidth {
		capPow2 = groupWidth
	}
	return int(capPow2 / groupWidth)
}

func maxLoad(capacity int) int {
	return (capacity * loadNum) / loadDen
}

func (t *Table[V]) init(numGroups, arenaCap int) {
	capacity := numGroups * groupWidth
	t.ctrl = make([]byte, capacity)
	fillEmpty(t.ctrl)
	t.entries = make([]entry[V], capacity)
	if arenaCap > 0 {
		t.arena = make([]byte, 0, arenaCap)
	} else {
		t.arena = nil
	}
	t.len = 0
	t.deadBytes = 0
	t.growthLeft = maxLoad(capacity)
	t.groupMask = uint64(numGroups - 1)
}

func fillEmpty(ctrl []byte) {
	for i := range ctrl {
		ctrl[i] = ctrlEmpty
	}
}

func wymix(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

// hashBytes hashes b in pure Go without unsafe or allocations.
func hashBytes(b []byte) uint64 {
	n := len(b)
	seed := hashSeed0 ^ wymix(hashSeed1, uint64(n))
	var a, c uint64
	switch {
	case n == 0:
		return wymix(seed, hashSeed2)
	case n <= 3:
		a = (uint64(b[0]) << 16) | (uint64(b[n>>1]) << 8) | uint64(b[n-1])
	case n <= 8:
		a = uint64(binary.LittleEndian.Uint32(b))
		c = uint64(binary.LittleEndian.Uint32(b[n-4:]))
	case n <= 16:
		a = binary.LittleEndian.Uint64(b)
		c = binary.LittleEndian.Uint64(b[n-8:])
	default:
		s := seed
		for i := 0; i+16 < n; i += 16 {
			s = wymix(
				binary.LittleEndian.Uint64(b[i:])^hashSeed2,
				binary.LittleEndian.Uint64(b[i+8:])^s,
			)
		}
		seed = s
		a = binary.LittleEndian.Uint64(b[n-16:])
		c = binary.LittleEndian.Uint64(b[n-8:])
	}
	return wymix(hashSeed1^uint64(n), wymix(a^hashSeed2, c^seed))
}

func h2Tag(h uint64) uint8 {
	return uint8(h >> 57) // 0x00..0x7F
}

// matchH2 returns a word with bit 7 set in every byte lane equal to tag.
// Masking x with mask7F before adding mask7F prevents inter-byte carry when a
// byte of x exceeds 0x80, keeping the check exact for all 2^64 inputs.
func matchH2(g uint64, tag uint8) uint64 {
	x := g ^ (uint64(tag) * loBits)
	return ^(((x & mask7F) + mask7F) | x | mask7F)
}

// matchEmpty returns a word with bit 7 set in every lane equal to ctrlEmpty (0x80).
func matchEmpty(g uint64) uint64 {
	return g & ^(g << 1) & hiBits
}

// matchEmptyOrDeleted returns a word with bit 7 set in every empty or deleted lane.
func matchEmptyOrDeleted(g uint64) uint64 {
	return g & hiBits
}

// Len returns the number of live entries in the table.
func (t *Table[V]) Len() int { return t.len }

// Reset clears all entries while retaining ctrl, entries, and arena backing
// arrays so subsequent warm puts perform zero allocations.
func (t *Table[V]) Reset() {
	if len(t.ctrl) == 0 {
		return
	}
	if t.len > 0 || t.deadBytes > 0 || t.growthLeft != maxLoad(len(t.ctrl)) {
		fillEmpty(t.ctrl)
		clear(t.entries)
		t.len = 0
		t.deadBytes = 0
		t.growthLeft = maxLoad(len(t.ctrl))
	}
	t.arena = t.arena[:0]
}

// Reserve ensures the table can hold at least n entries without rehashing.
func (t *Table[V]) Reserve(n int) {
	if n <= 0 {
		return
	}
	if len(t.ctrl) == 0 {
		t.init(groupsForHint(n), n*16)
		return
	}
	wantGroups := groupsForHint(n)
	if wantGroups > len(t.ctrl)/groupWidth {
		t.rehash(wantGroups, t.deadBytes > 0)
	}
}

// Put inserts or replaces key with val. It returns the previous value and true
// if key was already present. Key bytes are copied into the internal arena on
// insert; overwrites update the value in place without growing the arena.
func (t *Table[V]) Put(key []byte, val V) (prev V, replaced bool) {
	if len(t.ctrl) == 0 {
		t.init(1, max(len(key), 64))
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	gIdx := h & t.groupMask
	step := uint64(0)
	insertSlot := -1
	insertFromEmpty := false

	for {
		base := int(gIdx) * groupWidth
		g := binary.LittleEndian.Uint64(t.ctrl[base:])

		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			slot := base + (bits.TrailingZeros64(m) >> 3)
			e := &t.entries[slot]
			if e.hash == h && int(e.len) == len(key) && bytes.Equal(t.arena[e.off:e.off+e.len], key) {
				prev = e.val
				e.val = val
				return prev, true
			}
		}

		if insertSlot < 0 {
			if avail := matchEmptyOrDeleted(g); avail != 0 {
				bit := bits.TrailingZeros64(avail) >> 3
				insertSlot = base + bit
				insertFromEmpty = t.ctrl[insertSlot] == ctrlEmpty
			}
		}

		if matchEmpty(g) != 0 {
			break
		}
		step++
		gIdx = (gIdx + step) & t.groupMask
	}

	if insertFromEmpty && t.growthLeft == 0 {
		t.growOrCompact()
		return t.insertUnique(h, tag, key, val), false
	}
	if insertSlot < 0 {
		t.growOrCompact()
		return t.insertUnique(h, tag, key, val), false
	}

	off, klen := t.appendKey(key)
	t.ctrl[insertSlot] = tag
	t.entries[insertSlot] = entry[V]{
		hash: h,
		off:  off,
		len:  klen,
		val:  val,
	}
	t.len++
	if insertFromEmpty {
		t.growthLeft--
	}
	return prev, false
}

func (t *Table[V]) insertUnique(h uint64, tag uint8, key []byte, val V) (zero V) {
	if t.growthLeft == 0 {
		t.growOrCompact()
	}
	gIdx := h & t.groupMask
	step := uint64(0)
	for {
		base := int(gIdx) * groupWidth
		g := binary.LittleEndian.Uint64(t.ctrl[base:])
		if avail := matchEmptyOrDeleted(g); avail != 0 {
			slot := base + (bits.TrailingZeros64(avail) >> 3)
			fromEmpty := t.ctrl[slot] == ctrlEmpty
			off, klen := t.appendKey(key)
			t.ctrl[slot] = tag
			t.entries[slot] = entry[V]{hash: h, off: off, len: klen, val: val}
			t.len++
			if fromEmpty {
				t.growthLeft--
			}
			return zero
		}
		step++
		gIdx = (gIdx + step) & t.groupMask
	}
}

func (t *Table[V]) appendKey(key []byte) (uint32, uint32) {
	if uint64(len(t.arena))+uint64(len(key)) > math.MaxUint32 {
		if t.deadBytes > 0 {
			t.compactArena()
		}
		if uint64(len(t.arena))+uint64(len(key)) > math.MaxUint32 {
			panic(ErrArenaOverflow)
		}
	} else if len(t.arena)+len(key) > cap(t.arena) && t.deadBytes > len(t.arena)/2 && t.deadBytes >= minCompactDeadBytes {
		t.compactArena()
	}
	off := uint32(len(t.arena))
	t.arena = append(t.arena, key...)
	return off, uint32(len(key))
}

func (t *Table[V]) compactArena() {
	liveBytes := len(t.arena) - t.deadBytes
	if liveBytes < 0 {
		liveBytes = 0
	}
	newArena := make([]byte, 0, liveBytes)
	for base := 0; base < len(t.ctrl); base += groupWidth {
		g := binary.LittleEndian.Uint64(t.ctrl[base:])
		for m := ^g & hiBits; m != 0; m &= m - 1 {
			slot := base + (bits.TrailingZeros64(m) >> 3)
			e := &t.entries[slot]
			newOff := uint32(len(newArena))
			newArena = append(newArena, t.arena[e.off:e.off+e.len]...)
			e.off = newOff
		}
	}
	t.arena = newArena
	t.deadBytes = 0
}

func (t *Table[V]) growOrCompact() {
	numGroups := len(t.ctrl) / groupWidth
	compactArena := t.deadBytes > len(t.arena)/2 && t.deadBytes >= minCompactDeadBytes
	// If live occupancy is <= 50%, tombstones exhausted growthLeft; rehash in
	// place at the same capacity to reclaim tombstones without growing.
	if t.len*2 <= len(t.ctrl) {
		t.rehash(numGroups, compactArena || t.deadBytes > 0)
		return
	}
	t.rehash(numGroups*2, compactArena)
}

func (t *Table[V]) rehash(newGroups int, compactArena bool) {
	oldCtrl := t.ctrl
	oldEntries := t.entries
	oldArena := t.arena

	newCap := newGroups * groupWidth
	newCtrl := make([]byte, newCap)
	fillEmpty(newCtrl)
	newEntries := make([]entry[V], newCap)
	newMask := uint64(newGroups - 1)

	var newArena []byte
	if compactArena {
		liveBytes := len(oldArena) - t.deadBytes
		if liveBytes < 0 {
			liveBytes = 0
		}
		newArena = make([]byte, 0, liveBytes)
	} else {
		newArena = oldArena
	}

	for base := 0; base < len(oldCtrl); base += groupWidth {
		g := binary.LittleEndian.Uint64(oldCtrl[base:])
		for m := ^g & hiBits; m != 0; m &= m - 1 {
			oldSlot := base + (bits.TrailingZeros64(m) >> 3)
			e := oldEntries[oldSlot]
			if compactArena {
				newOff := uint32(len(newArena))
				newArena = append(newArena, oldArena[e.off:e.off+e.len]...)
				e.off = newOff
			}
			tag := h2Tag(e.hash)
			gIdx := e.hash & newMask
			step := uint64(0)
			for {
				nb := int(gIdx) * groupWidth
				ng := binary.LittleEndian.Uint64(newCtrl[nb:])
				if emp := matchEmpty(ng); emp != 0 {
					ns := nb + (bits.TrailingZeros64(emp) >> 3)
					newCtrl[ns] = tag
					newEntries[ns] = e
					break
				}
				step++
				gIdx = (gIdx + step) & newMask
			}
		}
	}

	t.ctrl = newCtrl
	t.entries = newEntries
	t.arena = newArena
	t.growthLeft = maxLoad(newCap) - t.len
	t.groupMask = newMask
	if compactArena {
		t.deadBytes = 0
	}
}

func (t *Table[V]) findSlot(key []byte) int {
	if t.len == 0 {
		return -1
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	gIdx := h & t.groupMask
	step := uint64(0)
	for {
		base := int(gIdx) * groupWidth
		g := binary.LittleEndian.Uint64(t.ctrl[base:])
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			slot := base + (bits.TrailingZeros64(m) >> 3)
			e := &t.entries[slot]
			if e.hash == h && int(e.len) == len(key) && bytes.Equal(t.arena[e.off:e.off+e.len], key) {
				return slot
			}
		}
		if matchEmpty(g) != 0 {
			return -1
		}
		step++
		gIdx = (gIdx + step) & t.groupMask
	}
}

// Get returns the value associated with key and true if present.
func (t *Table[V]) Get(key []byte) (val V, ok bool) {
	slot := t.findSlot(key)
	if slot < 0 {
		return val, false
	}
	return t.entries[slot].val, true
}

// GetPtr returns a pointer to the stored value for in-place updates.
// The pointer is invalidated by any Put that grows/rehashes, Delete of key, or Reset.
func (t *Table[V]) GetPtr(key []byte) (*V, bool) {
	slot := t.findSlot(key)
	if slot < 0 {
		return nil, false
	}
	return &t.entries[slot].val, true
}

// Has reports whether key is present in the table.
func (t *Table[V]) Has(key []byte) bool {
	return t.findSlot(key) >= 0
}

// Delete removes key from the table, returning its previous value and true if
// it existed.
func (t *Table[V]) Delete(key []byte) (prev V, deleted bool) {
	if t.len == 0 {
		return prev, false
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	gIdx := h & t.groupMask
	step := uint64(0)
	for {
		base := int(gIdx) * groupWidth
		g := binary.LittleEndian.Uint64(t.ctrl[base:])
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			slot := base + (bits.TrailingZeros64(m) >> 3)
			e := &t.entries[slot]
			if e.hash == h && int(e.len) == len(key) && bytes.Equal(t.arena[e.off:e.off+e.len], key) {
				prev = e.val
				t.deadBytes += int(e.len)
				var zero V
				e.val = zero
				if matchEmpty(g) != 0 {
					t.ctrl[slot] = ctrlEmpty
					t.growthLeft++
				} else {
					t.ctrl[slot] = ctrlDeleted
				}
				t.len--
				if t.len == 0 {
					fillEmpty(t.ctrl)
					t.arena = t.arena[:0]
					t.deadBytes = 0
					t.growthLeft = maxLoad(len(t.ctrl))
				}
				return prev, true
			}
		}
		if matchEmpty(g) != 0 {
			return prev, false
		}
		step++
		gIdx = (gIdx + step) & t.groupMask
	}
}

// Iterate calls fn for each live key/value pair in unspecified order until fn
// returns false. The key slice aliases the internal arena and must not be
// retained across mutating calls.
func (t *Table[V]) Iterate(fn func(key []byte, val V) bool) {
	if t.len == 0 {
		return
	}
	for base := 0; base < len(t.ctrl); base += groupWidth {
		g := binary.LittleEndian.Uint64(t.ctrl[base:])
		for m := ^g & hiBits; m != 0; m &= m - 1 {
			slot := base + (bits.TrailingZeros64(m) >> 3)
			e := &t.entries[slot]
			if !fn(t.arena[e.off:e.off+e.len:e.off+e.len], e.val) {
				return
			}
		}
	}
}

// KeyAt returns the key stored at raw slot idx if occupied, or nil otherwise.
// The returned slice aliases the internal arena.
func (t *Table[V]) KeyAt(idx int) []byte {
	if idx < 0 || idx >= len(t.ctrl) || t.ctrl[idx] >= ctrlEmpty {
		return nil
	}
	e := &t.entries[idx]
	return t.arena[e.off : e.off+e.len : e.off+e.len]
}

// ArenaBytes returns the current length of the contiguous key arena in bytes.
func (t *Table[V]) ArenaBytes() int { return len(t.arena) }

// SlotCount returns the number of backing slots in the table.
func (t *Table[V]) SlotCount() int { return len(t.ctrl) }
