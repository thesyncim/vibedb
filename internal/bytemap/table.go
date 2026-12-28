// Package bytemap provides pointer-free, 8-way carry-free SWAR hash tables,
// sets, and ordered byte slabs keyed directly by []byte to avoid string([]byte)
// allocations and Go GC pointer scanning on hot paths.
package bytemap

import (
	"errors"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	groupWidth = 8

	ctrlEmpty    uint8  = 0x80
	ctrlDeleted  uint8  = 0xFE
	ctrlAllEmpty uint64 = 0x8080808080808080

	loBits uint64 = 0x0101010101010101
	hiBits uint64 = 0x8080808080808080

	// Load factor ceiling: 7/8 = 87.5%.
	loadNum = 7
	loadDen = 8

	hashSeed0 uint64 = 0xa0761d6478bd642f
	hashSeed1 uint64 = 0xe7037ed1a0b428db
	hashSeed2 uint64 = 0x8ebc6af09c88c6e3
	hashSeed3 uint64 = 0x589965cc75374cc3
	hashSeed4 uint64 = 0x1d8e4e27c47d124f

	minCompactDeadBytes = 4096
)

// ErrArenaOverflow is raised when total stored key bytes would exceed the
// uint32 offset range (4 GiB - 1).
var ErrArenaOverflow = errors.New("bytemap: arena exceeds uint32 offset limit")

// entry omits the 8-byte cached hash: the 7-bit H2 tag already rejects
// 127/128 mismatches per group, cutting Table[uint64]/Table[*T] entries from
// 24B to 16B and Set entries from 16B to 8B.
type entry[V any] struct {
	off uint32
	len uint32
	val V
}

// group co-locates the 8-byte SWAR control word with its 8 compact entries so
// probing a group hits a single allocation and avoids separate ctrl/entry cache
// misses and bounds checks.
type group[V any] struct {
	ctrl    uint64
	entries [groupWidth]entry[V]
}

// Table is an open-addressed hash table keyed directly by []byte.
// Keys are stored contiguously in a flat byte arena referenced by uint32
// offsets and lengths, so Go's GC scans zero key pointers regardless of entry
// count. Slices returned by Get/KeyAt/Iterate are valid until the next mutating
// call that compacts, grows, resets, or closes the table. Not safe for
// concurrent use.
type Table[V any] struct {
	groups     []group[V]
	arena      []byte
	arenaReg   *memlife.Region
	backend    memlife.Backend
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
		t.init(groupsForHint(hint), arenaCapForHint(hint))
	}
	return t
}

// NewTableWithBackend returns a Table whose key byte arena is allocated through
// backend (charged to memlife.TagByteMap) and released deterministically by Close.
func NewTableWithBackend[V any](hint int, b memlife.Backend) *Table[V] {
	t := &Table[V]{backend: b}
	if hint > 0 {
		t.init(groupsForHint(hint), arenaCapForHint(hint))
	}
	return t
}

func allocArenaSlice(b memlife.Backend, size int) ([]byte, *memlife.Region) {
	if size <= 0 {
		return nil, nil
	}
	if b != nil {
		if reg, err := b.Alloc(size, memlife.TagByteMap); err == nil {
			if buf, berr := reg.Bytes(); berr == nil {
				return buf[:0], reg
			}
			_ = reg.Close()
		}
	}
	return make([]byte, 0, size), nil
}

func growArenaSlice(b memlife.Backend, cur []byte, curReg *memlife.Region, add int) ([]byte, *memlife.Region) {
	if b == nil {
		return cur, curReg
	}
	need := len(cur) + add
	newCap := cap(cur) * 2
	if newCap < need {
		newCap = need
	}
	if newCap < 64 {
		newCap = 64
	}
	reg, err := b.Alloc(newCap, memlife.TagByteMap)
	if err != nil {
		return cur, curReg
	}
	buf, berr := reg.Bytes()
	if berr != nil {
		_ = reg.Close()
		return cur, curReg
	}
	buf = buf[:len(cur)]
	copy(buf, cur)
	if curReg != nil {
		_ = curReg.Close()
	}
	return buf, reg
}

func groupsForHint(hint int) int {
	if hint <= 0 {
		return 1
	}
	const maxHint = math.MaxInt / loadDen
	if hint > maxHint {
		panic("bytemap: hint overflows table capacity")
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

func arenaCapForHint(hint int) int {
	if hint <= 0 {
		return 0
	}
	const maxArenaCap = int(min(uint64(math.MaxInt), uint64(math.MaxUint32)))
	const maxArenaHint = maxArenaCap / 16
	if hint > maxArenaHint {
		return maxArenaCap
	}
	return hint * 16
}

func maxLoad(capacity int) int {
	return (capacity >> 3) * loadNum
}

func (t *Table[V]) init(numGroups, arenaCap int) {
	if t.arenaReg != nil {
		_ = t.arenaReg.Close()
		t.arenaReg = nil
	}
	capacity := numGroups * groupWidth
	t.groups = make([]group[V], numGroups)
	fillEmptyGroups(t.groups)
	if arenaCap > 0 {
		t.arena, t.arenaReg = allocArenaSlice(t.backend, arenaCap)
	} else {
		t.arena = nil
	}
	t.len = 0
	t.deadBytes = 0
	t.growthLeft = maxLoad(capacity)
	t.groupMask = uint64(numGroups - 1)
}

func fillEmptyGroups[V any](groups []group[V]) {
	for i := range groups {
		groups[i].ctrl = ctrlAllEmpty
	}
}

func setCtrlShift(ctrl *uint64, shift uint, tag uint8) {
	*ctrl = (*ctrl &^ (uint64(0xFF) << shift)) | (uint64(tag) << shift)
}

// Len returns the number of live entries in the table.
func (t *Table[V]) Len() int { return t.len }

// Reset clears all entries while retaining groups and arena backing arrays so
// subsequent warm puts perform zero allocations.
func (t *Table[V]) Reset() {
	if len(t.groups) == 0 {
		return
	}
	capacity := len(t.groups) * groupWidth
	if t.len > 0 || t.deadBytes > 0 || t.growthLeft != maxLoad(capacity) {
		for i := range t.groups {
			t.groups[i].ctrl = ctrlAllEmpty
			clear(t.groups[i].entries[:])
		}
		t.len = 0
		t.deadBytes = 0
		t.growthLeft = maxLoad(capacity)
	}
	t.arena = t.arena[:0]
}

// Close releases any backend-managed arena region and detaches all backing
// slices immediately. Safe to call multiple times.
func (t *Table[V]) Close() error {
	var err error
	if t.arenaReg != nil {
		err = t.arenaReg.Close()
		t.arenaReg = nil
	}
	clear(t.groups)
	t.groups = nil
	t.arena = nil
	t.len = 0
	t.growthLeft = 0
	t.deadBytes = 0
	t.groupMask = 0
	return err
}

// Reserve ensures the table can hold at least n entries without rehashing.
func (t *Table[V]) Reserve(n int) {
	if n <= 0 {
		return
	}
	if len(t.groups) == 0 {
		t.init(groupsForHint(n), arenaCapForHint(n))
		return
	}
	wantGroups := groupsForHint(n)
	if wantGroups > len(t.groups) {
		t.rehash(wantGroups, t.deadBytes > 0)
	}
}

// Put inserts or replaces key with val. It returns the previous value and true
// if key was already present. Key bytes are copied into the internal arena on
// insert; overwrites update the value in place without growing the arena.
func (t *Table[V]) Put(key []byte, val V) (prev V, replaced bool) {
	if len(t.groups) == 0 {
		t.init(1, max(len(key), 64))
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	groups := t.groups
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)

	// Home-group fast path: handles updates and single-group inserts without
	// probe-state tracking.
	grp := &groups[gIdx]
	g := grp.ctrl
	for m := matchH2(g, tag); m != 0; m &= m - 1 {
		e := &grp.entries[bits.TrailingZeros64(m)>>3]
		if int(e.len) == klen && eqArenaBytes(arena, e.off, key) {
			prev = e.val
			e.val = val
			return prev, true
		}
	}
	if matchEmpty(g) != 0 {
		avail := matchEmptyOrDeleted(g)
		shift := uint(bits.TrailingZeros64(avail)) &^ 7
		fromEmpty := uint8(g>>shift) == ctrlEmpty
		if fromEmpty && t.growthLeft == 0 {
			t.growOrCompact()
			return t.insertUnique(h, tag, key, val), false
		}
		off, kLen := t.appendKey(key)
		setCtrlShift(&grp.ctrl, shift, tag)
		grp.entries[shift>>3] = entry[V]{off: off, len: kLen, val: val}
		t.len++
		if fromEmpty {
			t.growthLeft--
		}
		return prev, false
	}

	insertGroup := -1
	insertShift := uint(0)
	insertFromEmpty := false
	if avail := matchEmptyOrDeleted(g); avail != 0 {
		insertGroup = int(gIdx)
		insertShift = uint(bits.TrailingZeros64(avail)) &^ 7
		insertFromEmpty = false
	}
	step := uint64(1)
	for {
		gIdx = (gIdx + step) & mask
		grp = &groups[gIdx]
		g = grp.ctrl

		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaBytes(arena, e.off, key) {
				prev = e.val
				e.val = val
				return prev, true
			}
		}

		if insertGroup < 0 {
			if avail := matchEmptyOrDeleted(g); avail != 0 {
				insertGroup = int(gIdx)
				insertShift = uint(bits.TrailingZeros64(avail)) &^ 7
				insertFromEmpty = uint8(g>>insertShift) == ctrlEmpty
			}
		}

		if matchEmpty(g) != 0 {
			break
		}
		step++
	}

	if (insertFromEmpty && t.growthLeft == 0) || insertGroup < 0 {
		t.growOrCompact()
		return t.insertUnique(h, tag, key, val), false
	}

	off, kLen := t.appendKey(key)
	grp = &groups[insertGroup]
	setCtrlShift(&grp.ctrl, insertShift, tag)
	grp.entries[insertShift>>3] = entry[V]{
		off: off,
		len: kLen,
		val: val,
	}
	t.len++
	if insertFromEmpty {
		t.growthLeft--
	}
	return prev, false
}

// GetOrPut returns the existing value for key (with inserted=false) if present,
// otherwise inserts val and returns (val, true) in a single probe pass.
func (t *Table[V]) GetOrPut(key []byte, val V) (out V, inserted bool) {
	if len(t.groups) == 0 {
		t.init(1, max(len(key), 64))
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	gIdx := h & t.groupMask
	step := uint64(0)
	insertGroup := -1
	insertShift := uint(0)
	insertFromEmpty := false
	arena := t.arena
	klen := len(key)

	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl

		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaBytes(arena, e.off, key) {
				return e.val, false
			}
		}

		if insertGroup < 0 {
			if avail := matchEmptyOrDeleted(g); avail != 0 {
				insertGroup = int(gIdx)
				insertShift = uint(bits.TrailingZeros64(avail)) &^ 7
				insertFromEmpty = uint8(g>>insertShift) == ctrlEmpty
			}
		}

		if matchEmpty(g) != 0 {
			break
		}
		step++
		gIdx = (gIdx + step) & t.groupMask
	}

	if (insertFromEmpty && t.growthLeft == 0) || insertGroup < 0 {
		t.growOrCompact()
		t.insertUnique(h, tag, key, val)
		return val, true
	}

	off, kLen := t.appendKey(key)
	grp := &t.groups[insertGroup]
	setCtrlShift(&grp.ctrl, insertShift, tag)
	grp.entries[insertShift>>3] = entry[V]{
		off: off,
		len: kLen,
		val: val,
	}
	t.len++
	if insertFromEmpty {
		t.growthLeft--
	}
	return val, true
}

func (t *Table[V]) insertUnique(h uint64, tag uint8, key []byte, val V) (zero V) {
	if t.growthLeft == 0 {
		t.growOrCompact()
	}
	gIdx := h & t.groupMask
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		if avail := matchEmptyOrDeleted(g); avail != 0 {
			shift := uint(bits.TrailingZeros64(avail)) &^ 7
			fromEmpty := uint8(g>>shift) == ctrlEmpty
			off, klen := t.appendKey(key)
			setCtrlShift(&grp.ctrl, shift, tag)
			grp.entries[shift>>3] = entry[V]{off: off, len: klen, val: val}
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

// PutString inserts or replaces string key with val without allocating a
// []byte(key) copy. Key bytes are copied directly into the internal arena on
// insert; overwrites update the value in place without growing the arena.
func (t *Table[V]) PutString(key string, val V) (prev V, replaced bool) {
	if len(t.groups) == 0 {
		t.init(1, max(len(key), 64))
	}
	h := hashString(key)
	tag := h2Tag(h)
	groups := t.groups
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)

	// Home-group fast path: handles updates and single-group inserts without
	// probe-state tracking.
	grp := &groups[gIdx]
	g := grp.ctrl
	for m := matchH2(g, tag); m != 0; m &= m - 1 {
		e := &grp.entries[bits.TrailingZeros64(m)>>3]
		if int(e.len) == klen && eqArenaString(arena, e.off, key) {
			prev = e.val
			e.val = val
			return prev, true
		}
	}
	if matchEmpty(g) != 0 {
		avail := matchEmptyOrDeleted(g)
		shift := uint(bits.TrailingZeros64(avail)) &^ 7
		fromEmpty := uint8(g>>shift) == ctrlEmpty
		if fromEmpty && t.growthLeft == 0 {
			t.growOrCompact()
			return t.insertUniqueString(h, tag, key, val), false
		}
		off, kLen := t.appendKeyString(key)
		setCtrlShift(&grp.ctrl, shift, tag)
		grp.entries[shift>>3] = entry[V]{off: off, len: kLen, val: val}
		t.len++
		if fromEmpty {
			t.growthLeft--
		}
		return prev, false
	}

	insertGroup := -1
	insertShift := uint(0)
	insertFromEmpty := false
	if avail := matchEmptyOrDeleted(g); avail != 0 {
		insertGroup = int(gIdx)
		insertShift = uint(bits.TrailingZeros64(avail)) &^ 7
		insertFromEmpty = false
	}
	step := uint64(1)
	for {
		gIdx = (gIdx + step) & mask
		grp = &groups[gIdx]
		g = grp.ctrl

		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaString(arena, e.off, key) {
				prev = e.val
				e.val = val
				return prev, true
			}
		}

		if insertGroup < 0 {
			if avail := matchEmptyOrDeleted(g); avail != 0 {
				insertGroup = int(gIdx)
				insertShift = uint(bits.TrailingZeros64(avail)) &^ 7
				insertFromEmpty = uint8(g>>insertShift) == ctrlEmpty
			}
		}

		if matchEmpty(g) != 0 {
			break
		}
		step++
	}

	if (insertFromEmpty && t.growthLeft == 0) || insertGroup < 0 {
		t.growOrCompact()
		return t.insertUniqueString(h, tag, key, val), false
	}

	off, kLen := t.appendKeyString(key)
	grp = &groups[insertGroup]
	setCtrlShift(&grp.ctrl, insertShift, tag)
	grp.entries[insertShift>>3] = entry[V]{
		off: off,
		len: kLen,
		val: val,
	}
	t.len++
	if insertFromEmpty {
		t.growthLeft--
	}
	return prev, false
}

func (t *Table[V]) insertUniqueString(h uint64, tag uint8, key string, val V) (zero V) {
	if t.growthLeft == 0 {
		t.growOrCompact()
	}
	gIdx := h & t.groupMask
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		if avail := matchEmptyOrDeleted(g); avail != 0 {
			shift := uint(bits.TrailingZeros64(avail)) &^ 7
			fromEmpty := uint8(g>>shift) == ctrlEmpty
			off, klen := t.appendKeyString(key)
			setCtrlShift(&grp.ctrl, shift, tag)
			grp.entries[shift>>3] = entry[V]{off: off, len: klen, val: val}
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

func (t *Table[V]) prepareArena(itemLen int) (uint32, uint32) {
	if uint64(len(t.arena))+uint64(itemLen) > math.MaxUint32 {
		if t.deadBytes > 0 {
			t.compactArena()
		}
		if uint64(len(t.arena))+uint64(itemLen) > math.MaxUint32 {
			panic(ErrArenaOverflow)
		}
	} else if len(t.arena)+itemLen > cap(t.arena) && t.deadBytes > len(t.arena)/2 && t.deadBytes >= minCompactDeadBytes {
		t.compactArena()
	}
	if t.backend != nil && len(t.arena)+itemLen > cap(t.arena) {
		t.arena, t.arenaReg = growArenaSlice(t.backend, t.arena, t.arenaReg, itemLen)
	}
	return uint32(len(t.arena)), uint32(itemLen)
}

func (t *Table[V]) appendKeyString(key string) (uint32, uint32) {
	off, klen := t.prepareArena(len(key))
	t.arena = append(t.arena, key...)
	return off, klen
}

func (t *Table[V]) appendKey(key []byte) (uint32, uint32) {
	off, klen := t.prepareArena(len(key))
	t.arena = append(t.arena, key...)
	return off, klen
}

func (t *Table[V]) compactArena() {
	liveBytes := max(len(t.arena)-t.deadBytes, 0)
	newArena, newReg := allocArenaSlice(t.backend, liveBytes)
	for gi := range t.groups {
		grp := &t.groups[gi]
		for m := ^grp.ctrl & hiBits; m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			newOff := uint32(len(newArena))
			newArena = append(newArena, t.arena[e.off:e.off+e.len]...)
			e.off = newOff
		}
	}
	if t.arenaReg != nil {
		_ = t.arenaReg.Close()
	}
	t.arena = newArena
	t.arenaReg = newReg
	t.deadBytes = 0
}

func (t *Table[V]) growOrCompact() {
	numGroups := len(t.groups)
	compactArena := t.deadBytes > len(t.arena)/2 && t.deadBytes >= minCompactDeadBytes
	// If live occupancy is <= 50%, tombstones exhausted growthLeft; rehash in
	// place at the same capacity to reclaim tombstones without growing.
	if t.len*2 <= numGroups*groupWidth {
		t.rehash(numGroups, compactArena || t.deadBytes > 0)
		return
	}
	t.rehash(numGroups*2, compactArena)
}

func (t *Table[V]) rehash(newGroups int, compactArena bool) {
	oldGroups := t.groups
	oldArena := t.arena

	newCap := newGroups * groupWidth
	dst := make([]group[V], newGroups)
	fillEmptyGroups(dst)
	newMask := uint64(newGroups - 1)

	newArena, newReg := oldArena, t.arenaReg
	if compactArena {
		liveBytes := max(len(oldArena)-t.deadBytes, 0)
		newArena, newReg = allocArenaSlice(t.backend, liveBytes)
	}

	for gi := range oldGroups {
		og := &oldGroups[gi]
		for m := ^og.ctrl & hiBits; m != 0; m &= m - 1 {
			e := og.entries[bits.TrailingZeros64(m)>>3]
			key := oldArena[e.off : e.off+e.len]
			h := hashBytes(key)
			if compactArena {
				newOff := uint32(len(newArena))
				newArena = append(newArena, key...)
				e.off = newOff
			}
			tag := h2Tag(h)
			gIdx := h & newMask
			step := uint64(0)
			for {
				ng := &dst[gIdx]
				if emp := matchEmpty(ng.ctrl); emp != 0 {
					shift := uint(bits.TrailingZeros64(emp)) &^ 7
					setCtrlShift(&ng.ctrl, shift, tag)
					ng.entries[shift>>3] = e
					break
				}
				step++
				gIdx = (gIdx + step) & newMask
			}
		}
	}

	if compactArena && t.arenaReg != nil {
		_ = t.arenaReg.Close()
	}
	t.groups = dst
	t.arena = newArena
	t.arenaReg = newReg
	t.growthLeft = maxLoad(newCap) - t.len
	t.groupMask = newMask
	if compactArena {
		t.deadBytes = 0
	}
}
