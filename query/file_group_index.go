package query

import (
	"math"
	"math/bits"
	"reflect"

	"github.com/thesyncim/vibejson/x/keyhash"
)

const fileGroupIndexInitCap = 64

// fileGroupIndexSlot is one probe entry in a fileGroupIndex. It contains no Go
// pointers so its backing slice is allocated in noscan spans and never scanned
// by the garbage collector. At 8 B/slot plus 1 B ctrl at 87.5% max load, the
// table uses 10.29 B/group (down from 22.86 B/group at 16 B/slot, 70% load).
type fileGroupIndexSlot struct {
	hash    uint32
	groupID uint32
}

func fillFileGroupIndexCtrlEmpty(ctrl []byte) {
	fillSwissCtrlEmpty(ctrl)
}

// fileGroupIndex is a 100% pointer-free (noscan), 16-way SIMD H2 SwissTable
// mapping encoded group keys (stored in an external []fileGroup slice) to their
// group index at 87.5% max load (14/16 slots per group).
type fileGroupIndex struct {
	ctrl      []byte               // len = len(slots) + 16 mirror tail
	slots     []fileGroupIndexSlot // 8 B/slot, noscan
	groupMask uint
	count     int
	limit     int // max count before grow: len(slots)*7/8
}

func (t *fileGroupIndex) len() int {
	return t.count
}

func (t *fileGroupIndex) retainedBytes() uint64 {
	return uint64(cap(t.ctrl)) +
		uint64(cap(t.slots))*uint64(reflect.TypeFor[fileGroupIndexSlot]().Size())
}

// reset clears all occupied entries while retaining the backing slabs.
// Repeated resets on an already empty table are O(1) no-ops.
func (t *fileGroupIndex) reset() {
	if t.count == 0 {
		return
	}
	t.count = 0
	fillFileGroupIndexCtrlEmpty(t.ctrl)
}

// release drops the backing slices and resets all metadata.
func (t *fileGroupIndex) release() {
	*t = fileGroupIndex{}
}

func (t *fileGroupIndex) lookupBytes(key []byte, groups []fileGroup) (int, bool) {
	if t.count == 0 {
		return 0, false
	}
	id, _, ok := t.lookupBytesSlot(key, keyhash.Bytes(key), groups)
	return id, ok
}

func (t *fileGroupIndex) lookupBytesHash(
	key []byte, hash uint32, groups []fileGroup,
) (int, bool) {
	id, _, ok := t.lookupBytesSlot(key, hash, groups)
	return id, ok
}

// lookupBytesSlot probes for key using its precomputed keyhash. On a miss, pos
// is the first unoccupied slot in the current table (valid for insertAt while
// t.count < t.limit and no other mutation occurs).
func (t *fileGroupIndex) lookupBytesSlot(
	key []byte, hash uint32, groups []fileGroup,
) (id int, pos uint, ok bool) {
	slots := t.slots
	if len(slots) == 0 {
		return 0, 0, false
	}
	mask := t.groupMask
	g := uint(hash>>7) & mask
	if t.count == 0 {
		return 0, g * swissGroupWidth, false
	}
	h2 := byte(hash & 0x7f)
	ctrl := t.ctrl
	step := uint(1)
	for {
		base := g * swissGroupWidth
		grp := (*[16]byte)(ctrl[base:])
		if swissUseSparseSWAR {
			m0, m1 := swissMatchH2Sparse(grp, h2)
			for ; m0 != 0; m0 &= m0 - 1 {
				cand := base + uint(bits.TrailingZeros64(m0)>>3)
				s := slots[cand]
				if s.hash == hash && string(key) == groups[s.groupID].key {
					return int(s.groupID), cand, true
				}
			}
			for ; m1 != 0; m1 &= m1 - 1 {
				cand := base + 8 + uint(bits.TrailingZeros64(m1)>>3)
				s := slots[cand]
				if s.hash == hash && string(key) == groups[s.groupID].key {
					return int(s.groupID), cand, true
				}
			}
		} else {
			for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
				cand := base + uint(bits.TrailingZeros16(matches))
				s := slots[cand]
				if s.hash == hash && string(key) == groups[s.groupID].key {
					return int(s.groupID), cand, true
				}
			}
		}
		if lane, ok := swissFirstEmpty(grp); ok {
			return 0, base + uint(lane), false
		}
		g = (g + step) & mask
		step++
	}
}

func (t *fileGroupIndex) lookupString(key string, groups []fileGroup) (int, bool) {
	if t.count == 0 {
		return 0, false
	}
	id, _, ok := t.lookupStringSlot(key, keyhash.String(key), groups)
	return id, ok
}

func (t *fileGroupIndex) lookupStringHash(
	key string, hash uint32, groups []fileGroup,
) (int, bool) {
	id, _, ok := t.lookupStringSlot(key, hash, groups)
	return id, ok
}

// lookupStringSlot probes for key using its precomputed keyhash. On a miss, pos
// is the first unoccupied slot in the current table (valid for insertAt while
// t.count < t.limit and no other mutation occurs).
func (t *fileGroupIndex) lookupStringSlot(
	key string, hash uint32, groups []fileGroup,
) (id int, pos uint, ok bool) {
	slots := t.slots
	if len(slots) == 0 {
		return 0, 0, false
	}
	mask := t.groupMask
	g := uint(hash>>7) & mask
	if t.count == 0 {
		return 0, g * swissGroupWidth, false
	}
	h2 := byte(hash & 0x7f)
	ctrl := t.ctrl
	step := uint(1)
	for {
		base := g * swissGroupWidth
		grp := (*[16]byte)(ctrl[base:])
		if swissUseSparseSWAR {
			m0, m1 := swissMatchH2Sparse(grp, h2)
			for ; m0 != 0; m0 &= m0 - 1 {
				cand := base + uint(bits.TrailingZeros64(m0)>>3)
				s := slots[cand]
				if s.hash == hash && key == groups[s.groupID].key {
					return int(s.groupID), cand, true
				}
			}
			for ; m1 != 0; m1 &= m1 - 1 {
				cand := base + 8 + uint(bits.TrailingZeros64(m1)>>3)
				s := slots[cand]
				if s.hash == hash && key == groups[s.groupID].key {
					return int(s.groupID), cand, true
				}
			}
		} else {
			for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
				cand := base + uint(bits.TrailingZeros16(matches))
				s := slots[cand]
				if s.hash == hash && key == groups[s.groupID].key {
					return int(s.groupID), cand, true
				}
			}
		}
		if lane, ok := swissFirstEmpty(grp); ok {
			return 0, base + uint(lane), false
		}
		g = (g + step) & mask
		step++
	}
}

// insertAt inserts a key known to be absent at the empty slot pos returned by
// an immediately preceding lookup*Slot miss, avoiding a second probe when no
// growth is required.
func (t *fileGroupIndex) insertAt(pos uint, hash uint32, groupID int) {
	if uint64(groupID) > math.MaxUint32 {
		panic("query: file group index group ID overflow")
	}
	if t.count >= t.limit {
		t.insertHash(hash, groupID)
		return
	}
	h2 := byte(hash & 0x7f)
	t.ctrl[pos] = h2
	if pos < swissGroupWidth {
		t.ctrl[uint(len(t.slots))+pos] = h2
	}
	t.slots[pos] = fileGroupIndexSlot{
		hash:    hash,
		groupID: uint32(groupID),
	}
	t.count++
}

// insertHash inserts a key known to be absent from t using its precomputed
// keyhash. Callers must check lookup* first so duplicate keys are never
// inserted into the table.
func (t *fileGroupIndex) insertHash(hash uint32, groupID int) {
	if uint64(groupID) > math.MaxUint32 {
		panic("query: file group index group ID overflow")
	}
	if t.count >= t.limit {
		t.grow()
	}
	ctrl := t.ctrl
	slots := t.slots
	mask := t.groupMask
	h2 := byte(hash & 0x7f)
	g := uint(hash>>7) & mask
	step := uint(1)
	for {
		base := g * swissGroupWidth
		grp := (*[16]byte)(ctrl[base:])
		if lane, ok := swissFirstEmpty(grp); ok {
			idx := base + uint(lane)
			ctrl[idx] = h2
			if idx < swissGroupWidth {
				ctrl[uint(len(slots))+idx] = h2
			}
			slots[idx] = fileGroupIndexSlot{
				hash:    hash,
				groupID: uint32(groupID),
			}
			t.count++
			return
		}
		g = (g + step) & mask
		step++
	}
}

func (t *fileGroupIndex) grow() {
	const maxInt = int(^uint(0) >> 1)
	var newCap int
	if len(t.slots) == 0 {
		newCap = fileGroupIndexInitCap
	} else {
		if len(t.slots) > (maxInt-swissGroupWidth)/2 {
			panic("query: file group index capacity overflow")
		}
		newCap = len(t.slots) * 2
	}
	newCtrl := make([]byte, newCap+swissGroupWidth)
	fillFileGroupIndexCtrlEmpty(newCtrl)
	newSlots := make([]fileGroupIndexSlot, newCap)
	newMask := uint(newCap/swissGroupWidth - 1)
	if t.count > 0 {
		oldCtrl := t.ctrl
		oldSlots := t.slots
		for i := range oldSlots {
			h2 := oldCtrl[i]
			if h2 == swissCtrlEmpty {
				continue
			}
			s := oldSlots[i]
			g := uint(s.hash>>7) & newMask
			step := uint(1)
			for {
				base := g * swissGroupWidth
				grp := (*[16]byte)(newCtrl[base:])
				if lane, ok := swissFirstEmpty(grp); ok {
					idx := base + uint(lane)
					newCtrl[idx] = h2
					if idx < swissGroupWidth {
						newCtrl[uint(newCap)+idx] = h2
					}
					newSlots[idx] = s
					break
				}
				g = (g + step) & newMask
				step++
			}
		}
	}
	t.ctrl = newCtrl
	t.slots = newSlots
	t.groupMask = newMask
	t.limit = (newCap * int(swissMaxLoadNum)) / int(swissMaxLoadDen)
}
