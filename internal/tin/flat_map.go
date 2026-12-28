package tin

import "math/bits"

const (
	u64MapGroupWidth = 8

	u64CtrlEmpty    uint8  = 0x80
	u64CtrlDeleted  uint8  = 0xFE
	u64CtrlAllEmpty uint64 = 0x8080808080808080

	u64LoBits uint64 = 0x0101010101010101
	u64HiBits uint64 = 0x8080808080808080

	u64LoadNum = 7
	u64LoadDen = 8
)

// u64Group stores one 8-byte SWAR control word alongside 8 parallel keys and
// values. When V contains no pointers, Go's GC marks []u64Group[V] as noscan.
type u64Group[V any] struct {
	ctrl uint64
	keys [u64MapGroupWidth]uint64
	vals [u64MapGroupWidth]V
}

// u64Map is a pointer-free (when V is pointer-free) open-addressed SwissTable
// mapping uint64 keys to V values without unsafe or Go runtime map pointers.
// Not safe for concurrent use.
type u64Map[V any] struct {
	groups     []u64Group[V]
	len        int
	growthLeft int
	mask       uint64
}

func u64Hash(k uint64) uint64 {
	x := (k ^ (k >> 32)) * 0x9e3779b97f4a7c15
	return x ^ (x >> 32)
}

func u64H2(h uint64) uint8 {
	return uint8(h >> 57)
}

func u64MatchH2(ctrl uint64, tag uint8) uint64 {
	x := ctrl ^ (uint64(tag) * u64LoBits)
	return ^(((x | u64HiBits) - u64LoBits) | x) & u64HiBits
}

func u64MatchEmpty(ctrl uint64) uint64 {
	return ctrl & ^(ctrl << 1) & u64HiBits
}

func u64MatchOccupied(ctrl uint64) uint64 {
	return ^ctrl & u64HiBits
}

func u64SetCtrl(ctrl uint64, slot int, b uint8) uint64 {
	shift := uint(slot) * 8
	return (ctrl &^ (uint64(0xFF) << shift)) | (uint64(b) << shift)
}

func u64GroupsForHint(hint int) int {
	if hint <= 0 {
		return 1
	}
	need := (uint64(hint)*u64LoadDen + u64LoadNum - 1) / u64LoadNum
	if need < u64MapGroupWidth {
		need = u64MapGroupWidth
	}
	capPow2 := uint64(1) << bits.Len64(need-1)
	if capPow2 < u64MapGroupWidth {
		capPow2 = u64MapGroupWidth
	}
	return int(capPow2 / u64MapGroupWidth)
}

func u64MaxLoad(capacity int) int {
	return (capacity * u64LoadNum) / u64LoadDen
}

func (m *u64Map[V]) init(numGroups int) {
	groups := make([]u64Group[V], numGroups)
	for i := range groups {
		groups[i].ctrl = u64CtrlAllEmpty
	}
	m.groups = groups
	m.len = 0
	m.growthLeft = u64MaxLoad(numGroups * u64MapGroupWidth)
	m.mask = uint64(numGroups - 1)
}

// Len returns the number of live entries.
func (m *u64Map[V]) Len() int { return m.len }

// Reserve ensures the table can hold at least hint live entries without rehashing.
func (m *u64Map[V]) Reserve(hint int) {
	if hint <= 0 {
		return
	}
	wantGroups := u64GroupsForHint(hint)
	if len(m.groups) == 0 {
		m.init(wantGroups)
		return
	}
	if len(m.groups) < wantGroups {
		m.rehash(wantGroups)
	}
}

// Reset clears all entries in O(groups) while keeping backing memory for
// zero-allocation reuse. Callers storing pointer-bearing V must not rely on
// Reset to release references.
func (m *u64Map[V]) Reset() {
	if len(m.groups) == 0 {
		return
	}
	maxL := u64MaxLoad(len(m.groups) * u64MapGroupWidth)
	if m.len > 0 || m.growthLeft != maxL {
		for i := range m.groups {
			m.groups[i].ctrl = u64CtrlAllEmpty
		}
		m.len = 0
		m.growthLeft = maxL
	}
}

// Clone returns an independent copy of m with a single flat backing copy.
func (m *u64Map[V]) Clone() u64Map[V] {
	if m.len == 0 {
		return u64Map[V]{}
	}
	if m.len*4 < len(m.groups)*u64MapGroupWidth && len(m.groups) > 1 {
		var cp u64Map[V]
		cp.init(u64GroupsForHint(m.len))
		for gi := range m.groups {
			gr := &m.groups[gi]
			occ := u64MatchOccupied(gr.ctrl)
			for occ != 0 {
				slot := bits.TrailingZeros64(occ) >> 3
				occ &= occ - 1
				cp.insertUnique(gr.keys[slot], gr.vals[slot])
			}
		}
		return cp
	}
	groups := make([]u64Group[V], len(m.groups))
	copy(groups, m.groups)
	return u64Map[V]{
		groups:     groups,
		len:        m.len,
		growthLeft: m.growthLeft,
		mask:       m.mask,
	}
}

// Get looks up key and returns (value, true) if present.
func (m *u64Map[V]) Get(key uint64) (V, bool) {
	if len(m.groups) == 0 {
		var zero V
		return zero, false
	}
	h := u64Hash(key)
	tag := u64H2(h)
	g := h & m.mask
	for {
		gr := &m.groups[g]
		match := u64MatchH2(gr.ctrl, tag)
		for match != 0 {
			slot := bits.TrailingZeros64(match) >> 3
			match &= match - 1
			if gr.keys[slot] == key {
				return gr.vals[slot], true
			}
		}
		if u64MatchEmpty(gr.ctrl) != 0 {
			var zero V
			return zero, false
		}
		g = (g + 1) & m.mask
	}
}

// GetPtr returns a pointer to key's stored value slot, or nil if absent.
// The pointer stays valid only until the next mutating call that rehashes.
func (m *u64Map[V]) GetPtr(key uint64) *V {
	if len(m.groups) == 0 {
		return nil
	}
	h := u64Hash(key)
	tag := u64H2(h)
	g := h & m.mask
	for {
		gr := &m.groups[g]
		match := u64MatchH2(gr.ctrl, tag)
		for match != 0 {
			slot := bits.TrailingZeros64(match) >> 3
			match &= match - 1
			if gr.keys[slot] == key {
				return &gr.vals[slot]
			}
		}
		if u64MatchEmpty(gr.ctrl) != 0 {
			return nil
		}
		g = (g + 1) & m.mask
	}
}

// Has reports whether key is present.
func (m *u64Map[V]) Has(key uint64) bool {
	if len(m.groups) == 0 {
		return false
	}
	h := u64Hash(key)
	tag := u64H2(h)
	g := h & m.mask
	for {
		gr := &m.groups[g]
		match := u64MatchH2(gr.ctrl, tag)
		for match != 0 {
			slot := bits.TrailingZeros64(match) >> 3
			match &= match - 1
			if gr.keys[slot] == key {
				return true
			}
		}
		if u64MatchEmpty(gr.ctrl) != 0 {
			return false
		}
		g = (g + 1) & m.mask
	}
}

// Set inserts or updates key with val and returns true if key was newly inserted.
func (m *u64Map[V]) Set(key uint64, val V) bool {
	if len(m.groups) == 0 {
		m.init(1)
	}
	h := u64Hash(key)
	tag := u64H2(h)
	g := h & m.mask
	var delG uint64
	delSlot := -1
	for {
		gr := &m.groups[g]
		match := u64MatchH2(gr.ctrl, tag)
		for match != 0 {
			slot := bits.TrailingZeros64(match) >> 3
			match &= match - 1
			if gr.keys[slot] == key {
				gr.vals[slot] = val
				return false
			}
		}
		if delSlot < 0 {
			if emptyOrDel := gr.ctrl & u64HiBits; emptyOrDel != 0 {
				if empty := u64MatchEmpty(gr.ctrl); empty != 0 {
					if delOnly := emptyOrDel &^ empty; delOnly != 0 {
						delG = g
						delSlot = bits.TrailingZeros64(delOnly) >> 3
					}
				} else {
					delG = g
					delSlot = bits.TrailingZeros64(emptyOrDel) >> 3
				}
			}
		}
		if empty := u64MatchEmpty(gr.ctrl); empty != 0 {
			if delSlot >= 0 {
				dg := &m.groups[delG]
				dg.ctrl = u64SetCtrl(dg.ctrl, delSlot, tag)
				dg.keys[delSlot] = key
				dg.vals[delSlot] = val
				m.len++
				return true
			}
			if m.growthLeft == 0 {
				m.rehashWhenFull()
				m.insertUnique(key, val)
				return true
			}
			slot := bits.TrailingZeros64(empty) >> 3
			gr.ctrl = u64SetCtrl(gr.ctrl, slot, tag)
			gr.keys[slot] = key
			gr.vals[slot] = val
			m.len++
			m.growthLeft--
			return true
		}
		g = (g + 1) & m.mask
	}
}

// Delete removes key from the map and returns true if it was present.
func (m *u64Map[V]) Delete(key uint64) bool {
	if len(m.groups) == 0 {
		return false
	}
	h := u64Hash(key)
	tag := u64H2(h)
	g := h & m.mask
	for {
		gr := &m.groups[g]
		match := u64MatchH2(gr.ctrl, tag)
		for match != 0 {
			slot := bits.TrailingZeros64(match) >> 3
			match &= match - 1
			if gr.keys[slot] == key {
				if u64MatchEmpty(gr.ctrl) != 0 {
					gr.ctrl = u64SetCtrl(gr.ctrl, slot, u64CtrlEmpty)
					m.growthLeft++
				} else {
					gr.ctrl = u64SetCtrl(gr.ctrl, slot, u64CtrlDeleted)
				}
				var zero V
				gr.vals[slot] = zero
				m.len--
				return true
			}
		}
		if u64MatchEmpty(gr.ctrl) != 0 {
			return false
		}
		g = (g + 1) & m.mask
	}
}

func (m *u64Map[V]) rehashWhenFull() {
	capacity := len(m.groups) * u64MapGroupWidth
	if m.len <= capacity/2 {
		m.rehash(len(m.groups))
		return
	}
	m.rehash(len(m.groups) * 2)
}

func (m *u64Map[V]) rehash(newGroups int) {
	old := m.groups
	m.init(newGroups)
	for gi := range old {
		gr := &old[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			m.insertUnique(gr.keys[slot], gr.vals[slot])
		}
	}
}

// ForEach invokes fn for every live (key, value) pair in m.
func (m *u64Map[V]) ForEach(fn func(key uint64, val V)) {
	for gi := range m.groups {
		gr := &m.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			fn(gr.keys[slot], gr.vals[slot])
		}
	}
}

func (m *u64Map[V]) insertUnique(key uint64, val V) {
	h := u64Hash(key)
	tag := u64H2(h)
	g := h & m.mask
	for {
		gr := &m.groups[g]
		if empty := u64MatchEmpty(gr.ctrl); empty != 0 {
			slot := bits.TrailingZeros64(empty) >> 3
			gr.ctrl = u64SetCtrl(gr.ctrl, slot, tag)
			gr.keys[slot] = key
			gr.vals[slot] = val
			m.len++
			m.growthLeft--
			return
		}
		g = (g + 1) & m.mask
	}
}
