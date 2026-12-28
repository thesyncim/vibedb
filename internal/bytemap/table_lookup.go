package bytemap

import "math/bits"

// Get returns the value associated with key and true if present.
func (t *Table[V]) Get(key []byte) (val V, ok bool) {
	if t.len == 0 {
		return val, false
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	groups := t.groups
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaBytes(arena, e.off, key) {
				return e.val, true
			}
		}
		if matchEmpty(g) != 0 {
			return val, false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// GetPtr returns a pointer to the stored value for in-place updates.
// The pointer is invalidated by any Put that grows/rehashes, Delete of key, or Reset.
func (t *Table[V]) GetPtr(key []byte) (*V, bool) {
	if t.len == 0 {
		return nil, false
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaBytes(arena, e.off, key) {
				return &e.val, true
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
func (t *Table[V]) Has(key []byte) bool {
	if t.len == 0 {
		return false
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	groups := t.groups
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaBytes(arena, e.off, key) {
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

// Delete removes key from the table, returning its previous value and true if
// it existed.
func (t *Table[V]) Delete(key []byte) (prev V, deleted bool) {
	if t.len == 0 {
		return prev, false
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			shift := uint(bits.TrailingZeros64(m)) &^ 7
			e := &grp.entries[shift>>3]
			if int(e.len) == klen && eqArenaBytes(arena, e.off, key) {
				prev = e.val
				t.deadBytes += int(e.len)
				var zero V
				e.val = zero
				if matchEmpty(g) != 0 {
					setCtrlShift(&grp.ctrl, shift, ctrlEmpty)
					t.growthLeft++
				} else {
					setCtrlShift(&grp.ctrl, shift, ctrlDeleted)
				}
				t.len--
				if t.len == 0 {
					fillEmptyGroups(t.groups)
					t.arena = t.arena[:0]
					t.deadBytes = 0
					t.growthLeft = maxLoad(len(t.groups) * groupWidth)
				}
				return prev, true
			}
		}
		if matchEmpty(g) != 0 {
			return prev, false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// GetString returns the value associated with string key and true if present,
// without allocating a []byte(key) copy.
func (t *Table[V]) GetString(key string) (val V, ok bool) {
	if t.len == 0 {
		return val, false
	}
	h := hashString(key)
	tag := h2Tag(h)
	groups := t.groups
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaString(arena, e.off, key) {
				return e.val, true
			}
		}
		if matchEmpty(g) != 0 {
			return val, false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// GetPtrString returns a pointer to the stored value for string key for
// in-place updates, without allocating a []byte(key) copy.
// The pointer is invalidated by any Put that grows/rehashes, Delete of key, or Reset.
func (t *Table[V]) GetPtrString(key string) (*V, bool) {
	if t.len == 0 {
		return nil, false
	}
	h := hashString(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaString(arena, e.off, key) {
				return &e.val, true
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
func (t *Table[V]) HasString(key string) bool {
	if t.len == 0 {
		return false
	}
	h := hashString(key)
	tag := h2Tag(h)
	groups := t.groups
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaString(arena, e.off, key) {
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
// []byte(key) copy, returning its previous value and true if it existed.
func (t *Table[V]) DeleteString(key string) (prev V, deleted bool) {
	if t.len == 0 {
		return prev, false
	}
	h := hashString(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			shift := uint(bits.TrailingZeros64(m)) &^ 7
			e := &grp.entries[shift>>3]
			if int(e.len) == klen && eqArenaString(arena, e.off, key) {
				prev = e.val
				t.deadBytes += int(e.len)
				var zero V
				e.val = zero
				if matchEmpty(g) != 0 {
					setCtrlShift(&grp.ctrl, shift, ctrlEmpty)
					t.growthLeft++
				} else {
					setCtrlShift(&grp.ctrl, shift, ctrlDeleted)
				}
				t.len--
				if t.len == 0 {
					fillEmptyGroups(t.groups)
					t.arena = t.arena[:0]
					t.deadBytes = 0
					t.growthLeft = maxLoad(len(t.groups) * groupWidth)
				}
				return prev, true
			}
		}
		if matchEmpty(g) != 0 {
			return prev, false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// Iterate calls fn for each live key/value pair in unspecified order until fn
// returns false. The key slice aliases the internal arena and must not be
// retained across mutating calls.
func (t *Table[V]) Iterate(fn func(key []byte, val V) bool) {
	if t.len == 0 {
		return
	}
	for gi := range t.groups {
		grp := &t.groups[gi]
		for m := ^grp.ctrl & hiBits; m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if !fn(t.arena[e.off:e.off+e.len:e.off+e.len], e.val) {
				return
			}
		}
	}
}

// KeyAt returns the key stored at raw slot idx if occupied, or nil otherwise.
// The returned slice aliases the internal arena.
func (t *Table[V]) KeyAt(idx int) []byte {
	if idx < 0 || idx >= len(t.groups)*groupWidth {
		return nil
	}
	grp := &t.groups[idx>>3]
	lane := idx & 7
	if uint8(grp.ctrl>>(uint(lane)<<3)) >= ctrlEmpty {
		return nil
	}
	e := &grp.entries[lane]
	return t.arena[e.off : e.off+e.len : e.off+e.len]
}

// ArenaBytes returns the current length of the contiguous key arena in bytes.
func (t *Table[V]) ArenaBytes() int { return len(t.arena) }

// SlotCount returns the number of backing slots in the table.
func (t *Table[V]) SlotCount() int { return len(t.groups) * groupWidth }
