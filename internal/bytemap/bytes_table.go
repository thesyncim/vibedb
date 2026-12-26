package bytemap

import (
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// bytesEntry is 16 bytes and strictly pointer-free (4 entries per 64B cache line).
type bytesEntry struct {
	keyOff uint32
	keyLen uint32
	valOff uint32
	valLen uint32
}

// bytesGroup co-locates the 8-byte SWAR control word with its 8 compact entries.
type bytesGroup struct {
	ctrl    uint64
	entries [groupWidth]bytesEntry
}

// BytesTable is an open-addressed []byte -> []byte hash table that stores both
// keys and values in contiguous pointer-free byte arenas referenced by uint32
// offsets and lengths. Go's GC scans zero pointers regardless of entry count.
//
// Slices returned by Get and Iterate alias the internal value/key arenas and
// remain valid until the next mutating call that overwrites, compacts, grows,
// resets, or closes the table. Not safe for concurrent use.
type BytesTable struct {
	groups       []bytesGroup
	keyArena     []byte
	valArena     []byte
	keyReg       *memlife.Region
	valReg       *memlife.Region
	backend      memlife.Backend
	len          int
	growthLeft   int
	keyDeadBytes int
	valDeadBytes int
	groupMask    uint64
}

// NewBytesTable returns a BytesTable pre-sized for hint entries (0 allocates
// lazily on first Put).
func NewBytesTable(hint int) *BytesTable {
	t := &BytesTable{}
	if hint > 0 {
		t.init(groupsForHint(hint), hint*16, hint*16)
	}
	return t
}

// NewBytesTableWithBackend returns a BytesTable whose key and value arenas are
// allocated through backend (charged to memlife.TagByteMap) and released
// deterministically by Close.
func NewBytesTableWithBackend(hint int, b memlife.Backend) *BytesTable {
	t := &BytesTable{backend: b}
	if hint > 0 {
		t.init(groupsForHint(hint), hint*16, hint*16)
	}
	return t
}

func fillEmptyBytesGroups(groups []bytesGroup) {
	for i := range groups {
		groups[i].ctrl = ctrlAllEmpty
	}
}

func (t *BytesTable) init(numGroups, keyCap, valCap int) {
	capacity := numGroups * groupWidth
	t.groups = make([]bytesGroup, numGroups)
	fillEmptyBytesGroups(t.groups)
	if keyCap > 0 {
		t.keyArena, t.keyReg = allocArenaSlice(t.backend, keyCap)
	} else {
		if t.keyReg != nil {
			_ = t.keyReg.Close()
			t.keyReg = nil
		}
		t.keyArena = nil
	}
	if valCap > 0 {
		t.valArena, t.valReg = allocArenaSlice(t.backend, valCap)
	} else {
		if t.valReg != nil {
			_ = t.valReg.Close()
			t.valReg = nil
		}
		t.valArena = nil
	}
	t.len = 0
	t.keyDeadBytes = 0
	t.valDeadBytes = 0
	t.growthLeft = maxLoad(capacity)
	t.groupMask = uint64(numGroups - 1)
}

// Len returns the number of live entries in the table.
func (t *BytesTable) Len() int { return t.len }

// SlotCount returns the number of backing slots in the table.
func (t *BytesTable) SlotCount() int { return len(t.groups) * groupWidth }

// KeyArenaBytes returns the current length of the contiguous key arena.
func (t *BytesTable) KeyArenaBytes() int { return len(t.keyArena) }

// ValArenaBytes returns the current length of the contiguous value arena.
func (t *BytesTable) ValArenaBytes() int { return len(t.valArena) }

// Reset clears all entries in O(groups) while retaining all backing memory so
// subsequent warm Puts perform zero allocations. Because entries are strictly
// pointer-free, clear(entries) is skipped entirely.
func (t *BytesTable) Reset() {
	if len(t.groups) == 0 {
		return
	}
	capacity := len(t.groups) * groupWidth
	if t.len > 0 || t.keyDeadBytes > 0 || t.valDeadBytes > 0 || t.growthLeft != maxLoad(capacity) {
		fillEmptyBytesGroups(t.groups)
		t.len = 0
		t.keyDeadBytes = 0
		t.valDeadBytes = 0
		t.growthLeft = maxLoad(capacity)
	}
	t.keyArena = t.keyArena[:0]
	t.valArena = t.valArena[:0]
}

// Close releases any backend-managed arena regions and detaches all backing
// slices immediately. Safe to call multiple times.
func (t *BytesTable) Close() error {
	var firstErr error
	if t.keyReg != nil {
		if err := t.keyReg.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		t.keyReg = nil
	}
	if t.valReg != nil {
		if err := t.valReg.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		t.valReg = nil
	}
	t.groups = nil
	t.keyArena = nil
	t.valArena = nil
	t.len = 0
	t.growthLeft = 0
	t.keyDeadBytes = 0
	t.valDeadBytes = 0
	t.groupMask = 0
	return firstErr
}

// Reserve ensures the table can hold at least n entries without rehashing.
func (t *BytesTable) Reserve(n int) {
	if n <= 0 {
		return
	}
	if len(t.groups) == 0 {
		t.init(groupsForHint(n), n*16, n*16)
		return
	}
	wantGroups := groupsForHint(n)
	if wantGroups > len(t.groups) {
		t.rehash(wantGroups, t.keyDeadBytes > 0, t.valDeadBytes > 0)
	}
}

// Put inserts or replaces key with val, returning true if key was already
// present. Overwrites whose new value fits within the previous slot update in
// place without advancing the value arena.
func (t *BytesTable) Put(key, val []byte) (replaced bool) {
	if len(t.groups) == 0 {
		t.init(1, max(len(key), 64), max(len(val), 64))
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	gIdx := h & t.groupMask
	step := uint64(0)
	insertGroup := -1
	insertLane := 0
	insertFromEmpty := false
	kArena := t.keyArena
	kLen := len(key)

	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl

		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			lane := bits.TrailingZeros64(m) >> 3
			e := &grp.entries[lane]
			if int(e.keyLen) == kLen && string(kArena[e.keyOff:e.keyOff+e.keyLen]) == string(key) {
				if len(val) <= int(e.valLen) {
					copy(t.valArena[e.valOff:], val)
					t.valDeadBytes += int(e.valLen) - len(val)
					e.valLen = uint32(len(val))
				} else {
					t.valDeadBytes += int(e.valLen)
					vOff, vLen := t.appendVal(val)
					e = &grp.entries[lane]
					e.valOff = vOff
					e.valLen = vLen
				}
				return true
			}
		}

		if insertGroup < 0 {
			if avail := matchEmptyOrDeleted(g); avail != 0 {
				insertGroup = int(gIdx)
				insertLane = bits.TrailingZeros64(avail) >> 3
				insertFromEmpty = uint8(g>>(uint(insertLane)<<3)) == ctrlEmpty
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
		return false
	}

	kOff, kL := t.appendKey(key)
	vOff, vL := t.appendVal(val)
	grp := &t.groups[insertGroup]
	setCtrlWord(&grp.ctrl, insertLane, tag)
	grp.entries[insertLane] = bytesEntry{
		keyOff: kOff,
		keyLen: kL,
		valOff: vOff,
		valLen: vL,
	}
	t.len++
	if insertFromEmpty {
		t.growthLeft--
	}
	return false
}

func (t *BytesTable) insertUnique(h uint64, tag uint8, key, val []byte) {
	if t.growthLeft == 0 {
		t.growOrCompact()
	}
	gIdx := h & t.groupMask
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		if avail := matchEmptyOrDeleted(g); avail != 0 {
			lane := bits.TrailingZeros64(avail) >> 3
			fromEmpty := uint8(g>>(uint(lane)<<3)) == ctrlEmpty
			kOff, kL := t.appendKey(key)
			vOff, vL := t.appendVal(val)
			setCtrlWord(&grp.ctrl, lane, tag)
			grp.entries[lane] = bytesEntry{
				keyOff: kOff,
				keyLen: kL,
				valOff: vOff,
				valLen: vL,
			}
			t.len++
			if fromEmpty {
				t.growthLeft--
			}
			return
		}
		step++
		gIdx = (gIdx + step) & t.groupMask
	}
}

// PutString inserts or replaces string key with string val without allocating
// []byte copies. Overwrites whose new value fits within the previous slot
// update in place without advancing the value arena.
func (t *BytesTable) PutString(key, val string) (replaced bool) {
	if len(t.groups) == 0 {
		t.init(1, max(len(key), 64), max(len(val), 64))
	}
	h := hashString(key)
	tag := h2Tag(h)
	gIdx := h & t.groupMask
	step := uint64(0)
	insertGroup := -1
	insertLane := 0
	insertFromEmpty := false
	kArena := t.keyArena
	kLen := len(key)

	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl

		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			lane := bits.TrailingZeros64(m) >> 3
			e := &grp.entries[lane]
			if int(e.keyLen) == kLen && string(kArena[e.keyOff:e.keyOff+e.keyLen]) == key {
				if len(val) <= int(e.valLen) {
					copy(t.valArena[e.valOff:], val)
					t.valDeadBytes += int(e.valLen) - len(val)
					e.valLen = uint32(len(val))
				} else {
					t.valDeadBytes += int(e.valLen)
					vOff, vLen := t.appendValString(val)
					e = &grp.entries[lane]
					e.valOff = vOff
					e.valLen = vLen
				}
				return true
			}
		}

		if insertGroup < 0 {
			if avail := matchEmptyOrDeleted(g); avail != 0 {
				insertGroup = int(gIdx)
				insertLane = bits.TrailingZeros64(avail) >> 3
				insertFromEmpty = uint8(g>>(uint(insertLane)<<3)) == ctrlEmpty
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
		t.insertUniqueString(h, tag, key, val)
		return false
	}

	kOff, kL := t.appendKeyString(key)
	vOff, vL := t.appendValString(val)
	grp := &t.groups[insertGroup]
	setCtrlWord(&grp.ctrl, insertLane, tag)
	grp.entries[insertLane] = bytesEntry{
		keyOff: kOff,
		keyLen: kL,
		valOff: vOff,
		valLen: vL,
	}
	t.len++
	if insertFromEmpty {
		t.growthLeft--
	}
	return false
}

func (t *BytesTable) insertUniqueString(h uint64, tag uint8, key, val string) {
	if t.growthLeft == 0 {
		t.growOrCompact()
	}
	gIdx := h & t.groupMask
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		if avail := matchEmptyOrDeleted(g); avail != 0 {
			lane := bits.TrailingZeros64(avail) >> 3
			fromEmpty := uint8(g>>(uint(lane)<<3)) == ctrlEmpty
			kOff, kL := t.appendKeyString(key)
			vOff, vL := t.appendValString(val)
			setCtrlWord(&grp.ctrl, lane, tag)
			grp.entries[lane] = bytesEntry{
				keyOff: kOff,
				keyLen: kL,
				valOff: vOff,
				valLen: vL,
			}
			t.len++
			if fromEmpty {
				t.growthLeft--
			}
			return
		}
		step++
		gIdx = (gIdx + step) & t.groupMask
	}
}

func (t *BytesTable) appendKeyString(key string) (uint32, uint32) {
	if uint64(len(t.keyArena))+uint64(len(key)) > math.MaxUint32 {
		if t.keyDeadBytes > 0 {
			t.compactKeyArena()
		}
		if uint64(len(t.keyArena))+uint64(len(key)) > math.MaxUint32 {
			panic(ErrArenaOverflow)
		}
	} else if len(t.keyArena)+len(key) > cap(t.keyArena) && t.keyDeadBytes > len(t.keyArena)/2 && t.keyDeadBytes >= minCompactDeadBytes {
		t.compactKeyArena()
	}
	if t.backend != nil && len(t.keyArena)+len(key) > cap(t.keyArena) {
		t.keyArena, t.keyReg = growArenaSlice(t.backend, t.keyArena, t.keyReg, len(key))
	}
	off := uint32(len(t.keyArena))
	t.keyArena = append(t.keyArena, key...)
	return off, uint32(len(key))
}

func (t *BytesTable) appendValString(val string) (uint32, uint32) {
	if uint64(len(t.valArena))+uint64(len(val)) > math.MaxUint32 {
		if t.valDeadBytes > 0 {
			t.compactValArena()
		}
		if uint64(len(t.valArena))+uint64(len(val)) > math.MaxUint32 {
			panic(ErrArenaOverflow)
		}
	} else if len(t.valArena)+len(val) > cap(t.valArena) && t.valDeadBytes > len(t.valArena)/2 && t.valDeadBytes >= minCompactDeadBytes {
		t.compactValArena()
	}
	if t.backend != nil && len(t.valArena)+len(val) > cap(t.valArena) {
		t.valArena, t.valReg = growArenaSlice(t.backend, t.valArena, t.valReg, len(val))
	}
	off := uint32(len(t.valArena))
	t.valArena = append(t.valArena, val...)
	return off, uint32(len(val))
}

func (t *BytesTable) appendKey(key []byte) (uint32, uint32) {
	if uint64(len(t.keyArena))+uint64(len(key)) > math.MaxUint32 {
		if t.keyDeadBytes > 0 {
			t.compactKeyArena()
		}
		if uint64(len(t.keyArena))+uint64(len(key)) > math.MaxUint32 {
			panic(ErrArenaOverflow)
		}
	} else if len(t.keyArena)+len(key) > cap(t.keyArena) && t.keyDeadBytes > len(t.keyArena)/2 && t.keyDeadBytes >= minCompactDeadBytes {
		t.compactKeyArena()
	}
	if t.backend != nil && len(t.keyArena)+len(key) > cap(t.keyArena) {
		t.keyArena, t.keyReg = growArenaSlice(t.backend, t.keyArena, t.keyReg, len(key))
	}
	off := uint32(len(t.keyArena))
	t.keyArena = append(t.keyArena, key...)
	return off, uint32(len(key))
}

func (t *BytesTable) appendVal(val []byte) (uint32, uint32) {
	if uint64(len(t.valArena))+uint64(len(val)) > math.MaxUint32 {
		if t.valDeadBytes > 0 {
			t.compactValArena()
		}
		if uint64(len(t.valArena))+uint64(len(val)) > math.MaxUint32 {
			panic(ErrArenaOverflow)
		}
	} else if len(t.valArena)+len(val) > cap(t.valArena) && t.valDeadBytes > len(t.valArena)/2 && t.valDeadBytes >= minCompactDeadBytes {
		t.compactValArena()
	}
	if t.backend != nil && len(t.valArena)+len(val) > cap(t.valArena) {
		t.valArena, t.valReg = growArenaSlice(t.backend, t.valArena, t.valReg, len(val))
	}
	off := uint32(len(t.valArena))
	t.valArena = append(t.valArena, val...)
	return off, uint32(len(val))
}

func (t *BytesTable) compactKeyArena() {
	liveBytes := max(len(t.keyArena)-t.keyDeadBytes, 0)
	newArena, newReg := allocArenaSlice(t.backend, liveBytes)
	for gi := range t.groups {
		grp := &t.groups[gi]
		for m := ^grp.ctrl & hiBits; m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			newOff := uint32(len(newArena))
			newArena = append(newArena, t.keyArena[e.keyOff:e.keyOff+e.keyLen]...)
			e.keyOff = newOff
		}
	}
	if t.keyReg != nil {
		_ = t.keyReg.Close()
	}
	t.keyArena = newArena
	t.keyReg = newReg
	t.keyDeadBytes = 0
}

func (t *BytesTable) compactValArena() {
	liveBytes := max(len(t.valArena)-t.valDeadBytes, 0)
	newArena, newReg := allocArenaSlice(t.backend, liveBytes)
	for gi := range t.groups {
		grp := &t.groups[gi]
		for m := ^grp.ctrl & hiBits; m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			newOff := uint32(len(newArena))
			newArena = append(newArena, t.valArena[e.valOff:e.valOff+e.valLen]...)
			e.valOff = newOff
		}
	}
	if t.valReg != nil {
		_ = t.valReg.Close()
	}
	t.valArena = newArena
	t.valReg = newReg
	t.valDeadBytes = 0
}

func (t *BytesTable) growOrCompact() {
	numGroups := len(t.groups)
	compactKeys := t.keyDeadBytes > len(t.keyArena)/2 && t.keyDeadBytes >= minCompactDeadBytes
	compactVals := t.valDeadBytes > len(t.valArena)/2 && t.valDeadBytes >= minCompactDeadBytes
	if t.len*2 <= numGroups*groupWidth {
		t.rehash(numGroups, compactKeys || t.keyDeadBytes > 0, compactVals || t.valDeadBytes > 0)
		return
	}
	t.rehash(numGroups*2, compactKeys, compactVals)
}

func (t *BytesTable) rehash(newGroups int, compactKeys, compactVals bool) {
	oldGroups := t.groups
	oldKeys := t.keyArena
	oldVals := t.valArena

	newCap := newGroups * groupWidth
	dst := make([]bytesGroup, newGroups)
	fillEmptyBytesGroups(dst)
	newMask := uint64(newGroups - 1)

	newKeys, newKeyReg := oldKeys, t.keyReg
	if compactKeys {
		newKeys, newKeyReg = allocArenaSlice(t.backend, max(len(oldKeys)-t.keyDeadBytes, 0))
	}
	newVals, newValReg := oldVals, t.valReg
	if compactVals {
		newVals, newValReg = allocArenaSlice(t.backend, max(len(oldVals)-t.valDeadBytes, 0))
	}

	for gi := range oldGroups {
		og := &oldGroups[gi]
		for m := ^og.ctrl & hiBits; m != 0; m &= m - 1 {
			e := og.entries[bits.TrailingZeros64(m)>>3]
			key := oldKeys[e.keyOff : e.keyOff+e.keyLen]
			h := hashBytes(key)
			if compactKeys {
				off := uint32(len(newKeys))
				newKeys = append(newKeys, key...)
				e.keyOff = off
			}
			if compactVals {
				off := uint32(len(newVals))
				newVals = append(newVals, oldVals[e.valOff:e.valOff+e.valLen]...)
				e.valOff = off
			}
			tag := h2Tag(h)
			gIdx := h & newMask
			step := uint64(0)
			for {
				ng := &dst[gIdx]
				if emp := matchEmpty(ng.ctrl); emp != 0 {
					lane := bits.TrailingZeros64(emp) >> 3
					setCtrlWord(&ng.ctrl, lane, tag)
					ng.entries[lane] = e
					break
				}
				step++
				gIdx = (gIdx + step) & newMask
			}
		}
	}

	if compactKeys && t.keyReg != nil {
		_ = t.keyReg.Close()
	}
	if compactVals && t.valReg != nil {
		_ = t.valReg.Close()
	}
	t.groups = dst
	t.keyArena = newKeys
	t.keyReg = newKeyReg
	t.valArena = newVals
	t.valReg = newValReg
	t.growthLeft = maxLoad(newCap) - t.len
	t.groupMask = newMask
	if compactKeys {
		t.keyDeadBytes = 0
	}
	if compactVals {
		t.valDeadBytes = 0
	}
}

// Get returns a read-only, capacity-capped view of the value associated with
// key and true if present.
func (t *BytesTable) Get(key []byte) ([]byte, bool) {
	if t.len == 0 {
		return nil, false
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	kArena := t.keyArena
	kLen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.keyLen) == kLen && string(kArena[e.keyOff:e.keyOff+e.keyLen]) == string(key) {
				return t.valArena[e.valOff : e.valOff+e.valLen : e.valOff+e.valLen], true
			}
		}
		if matchEmpty(g) != 0 {
			return nil, false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// Has reports whether key is present in the table.
func (t *BytesTable) Has(key []byte) bool {
	if t.len == 0 {
		return false
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	kArena := t.keyArena
	kLen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.keyLen) == kLen && string(kArena[e.keyOff:e.keyOff+e.keyLen]) == string(key) {
				return true
			}
		}
		if matchEmpty(g) != 0 {
			return false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// Delete removes key from the table, returning true if it existed.
func (t *BytesTable) Delete(key []byte) bool {
	if t.len == 0 {
		return false
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	kArena := t.keyArena
	kLen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			lane := bits.TrailingZeros64(m) >> 3
			e := &grp.entries[lane]
			if int(e.keyLen) == kLen && string(kArena[e.keyOff:e.keyOff+e.keyLen]) == string(key) {
				t.keyDeadBytes += int(e.keyLen)
				t.valDeadBytes += int(e.valLen)
				if matchEmpty(g) != 0 {
					setCtrlWord(&grp.ctrl, lane, ctrlEmpty)
					t.growthLeft++
				} else {
					setCtrlWord(&grp.ctrl, lane, ctrlDeleted)
				}
				t.len--
				if t.len == 0 {
					fillEmptyBytesGroups(t.groups)
					t.keyArena = t.keyArena[:0]
					t.valArena = t.valArena[:0]
					t.keyDeadBytes = 0
					t.valDeadBytes = 0
					t.growthLeft = maxLoad(len(t.groups) * groupWidth)
				}
				return true
			}
		}
		if matchEmpty(g) != 0 {
			return false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// GetString returns a read-only, capacity-capped view of the value associated
// with string key and true if present, without allocating a []byte(key) copy.
func (t *BytesTable) GetString(key string) ([]byte, bool) {
	if t.len == 0 {
		return nil, false
	}
	h := hashString(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	kArena := t.keyArena
	kLen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.keyLen) == kLen && string(kArena[e.keyOff:e.keyOff+e.keyLen]) == key {
				return t.valArena[e.valOff : e.valOff+e.valLen : e.valOff+e.valLen], true
			}
		}
		if matchEmpty(g) != 0 {
			return nil, false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// HasString reports whether string key is present in the table, without
// allocating a []byte(key) copy.
func (t *BytesTable) HasString(key string) bool {
	if t.len == 0 {
		return false
	}
	h := hashString(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	kArena := t.keyArena
	kLen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.keyLen) == kLen && string(kArena[e.keyOff:e.keyOff+e.keyLen]) == key {
				return true
			}
		}
		if matchEmpty(g) != 0 {
			return false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// DeleteString removes string key from the table without allocating a
// []byte(key) copy, returning true if it existed.
func (t *BytesTable) DeleteString(key string) bool {
	if t.len == 0 {
		return false
	}
	h := hashString(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	kArena := t.keyArena
	kLen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			lane := bits.TrailingZeros64(m) >> 3
			e := &grp.entries[lane]
			if int(e.keyLen) == kLen && string(kArena[e.keyOff:e.keyOff+e.keyLen]) == key {
				t.keyDeadBytes += int(e.keyLen)
				t.valDeadBytes += int(e.valLen)
				if matchEmpty(g) != 0 {
					setCtrlWord(&grp.ctrl, lane, ctrlEmpty)
					t.growthLeft++
				} else {
					setCtrlWord(&grp.ctrl, lane, ctrlDeleted)
				}
				t.len--
				if t.len == 0 {
					fillEmptyBytesGroups(t.groups)
					t.keyArena = t.keyArena[:0]
					t.valArena = t.valArena[:0]
					t.keyDeadBytes = 0
					t.valDeadBytes = 0
					t.growthLeft = maxLoad(len(t.groups) * groupWidth)
				}
				return true
			}
		}
		if matchEmpty(g) != 0 {
			return false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// Iterate calls fn for each live key/value pair in unspecified order until fn
// returns false. Returned slices alias the internal arenas.
func (t *BytesTable) Iterate(fn func(key, val []byte) bool) {
	if t.len == 0 {
		return
	}
	for gi := range t.groups {
		grp := &t.groups[gi]
		for m := ^grp.ctrl & hiBits; m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			k := t.keyArena[e.keyOff : e.keyOff+e.keyLen : e.keyOff+e.keyLen]
			v := t.valArena[e.valOff : e.valOff+e.valLen : e.valOff+e.valLen]
			if !fn(k, v) {
				return
			}
		}
	}
}
