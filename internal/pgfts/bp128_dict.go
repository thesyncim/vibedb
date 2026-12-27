package pgfts

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	bp128DictGroupWidth = 8
	bp128DictInitGroups = 4 // 32 slots
	bp128CtrlEmpty      = 0x80
	bp128LoBits         = uint64(0x0101010101010101)
	bp128HiBits         = uint64(0x8080808080808080)
	bp128Mask7F         = uint64(0x7F7F7F7F7F7F7F7F)

	bp128HashSeed0 uint64 = 0xa0761d6478bd642f
	bp128HashSeed1 uint64 = 0xe7037ed1a0b428db
	bp128HashSeed2 uint64 = 0x8ebc6af09c88c6e3
)

func bp128Wymix(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

func bp128HashBytes(b []byte) uint64 {
	n := len(b)
	seed := bp128HashSeed0 ^ bp128Wymix(bp128HashSeed1, uint64(n))
	var a, c uint64
	switch {
	case n == 0:
		return bp128Wymix(seed, bp128HashSeed2)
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
			s = bp128Wymix(
				binary.LittleEndian.Uint64(b[i:])^bp128HashSeed2,
				binary.LittleEndian.Uint64(b[i+8:])^s,
			)
		}
		seed = s
		a = binary.LittleEndian.Uint64(b[n-16:])
		c = binary.LittleEndian.Uint64(b[n-8:])
	}
	return bp128Wymix(bp128HashSeed1^uint64(n), bp128Wymix(a^bp128HashSeed2, c^seed))
}

func bp128MatchH2(g uint64, tag uint8) uint64 {
	x := g ^ (uint64(tag) * bp128LoBits)
	return ^(((x & bp128Mask7F) + bp128Mask7F) | x | bp128Mask7F)
}

func bp128FillEmpty(ctrl []byte) {
	for i := range ctrl {
		ctrl[i] = bp128CtrlEmpty
	}
}

// bp128TermDict is an append-only, pointer-free []byte -> termID interner.
// Term bytes are stored once in bytemap.OrderedSlab and indexed by an 8-way
// carry-free SWAR table (5 bytes per slot, zero Go pointers).
type bp128TermDict struct {
	names      bytemap.OrderedSlab
	ctrl       []byte
	slots      []int32
	groupMask  uint64
	growthLeft int
}

func (d *bp128TermDict) Len() int { return d.names.Len() }

func (d *bp128TermDict) Get(tid int) []byte { return d.names.Get(tid) }

func (d *bp128TermDict) init(numGroups int) {
	capacity := numGroups * bp128DictGroupWidth
	d.ctrl = make([]byte, capacity)
	bp128FillEmpty(d.ctrl)
	d.slots = make([]int32, capacity)
	d.groupMask = uint64(numGroups - 1)
	d.growthLeft = (capacity * 7) / 8
}

func (d *bp128TermDict) Reset() {
	d.names.Reset()
	if len(d.ctrl) > 0 {
		bp128FillEmpty(d.ctrl)
		d.growthLeft = (len(d.ctrl) * 7) / 8
	}
}

func (d *bp128TermDict) grow() {
	newGroups := (len(d.ctrl) / bp128DictGroupWidth) * 2
	if newGroups < bp128DictInitGroups {
		newGroups = bp128DictInitGroups
	}
	newCap := newGroups * bp128DictGroupWidth
	newCtrl := make([]byte, newCap)
	bp128FillEmpty(newCtrl)
	newSlots := make([]int32, newCap)
	newMask := uint64(newGroups - 1)
	n := d.names.Len()
	for tid := range n {
		h := bp128HashBytes(d.names.Get(tid))
		tag := uint8(h >> 57)
		gIdx := h & newMask
		step := uint64(0)
		for {
			base := int(gIdx) * bp128DictGroupWidth
			g := binary.LittleEndian.Uint64(newCtrl[base:])
			if emp := g & bp128HiBits; emp != 0 {
				slot := base + (bits.TrailingZeros64(emp) >> 3)
				newCtrl[slot] = tag
				newSlots[slot] = int32(tid)
				break
			}
			step++
			gIdx = (gIdx + step) & newMask
		}
	}
	d.ctrl = newCtrl
	d.slots = newSlots
	d.groupMask = newMask
	d.growthLeft = (newCap*7)/8 - n
}

func (d *bp128TermDict) Lookup(key []byte) int {
	if d == nil || d.names.Len() == 0 {
		return -1
	}
	h := bp128HashBytes(key)
	tag := uint8(h >> 57)
	gIdx := h & d.groupMask
	step := uint64(0)
	for {
		base := int(gIdx) * bp128DictGroupWidth
		g := binary.LittleEndian.Uint64(d.ctrl[base:])
		for m := bp128MatchH2(g, tag); m != 0; m &= m - 1 {
			slot := base + (bits.TrailingZeros64(m) >> 3)
			tid := int(d.slots[slot])
			if bytes.Equal(d.names.Get(tid), key) {
				return tid
			}
		}
		if g&bp128HiBits != 0 {
			return -1
		}
		step++
		gIdx = (gIdx + step) & d.groupMask
	}
}

func (d *bp128TermDict) Intern(key []byte) (int, bool) {
	if len(d.ctrl) == 0 {
		d.init(bp128DictInitGroups)
	}
	h := bp128HashBytes(key)
	tag := uint8(h >> 57)
	gIdx := h & d.groupMask
	step := uint64(0)
	insertSlot := -1
	for {
		base := int(gIdx) * bp128DictGroupWidth
		g := binary.LittleEndian.Uint64(d.ctrl[base:])
		for m := bp128MatchH2(g, tag); m != 0; m &= m - 1 {
			slot := base + (bits.TrailingZeros64(m) >> 3)
			tid := int(d.slots[slot])
			if bytes.Equal(d.names.Get(tid), key) {
				return tid, false
			}
		}
		if emp := g & bp128HiBits; emp != 0 {
			insertSlot = base + (bits.TrailingZeros64(emp) >> 3)
			break
		}
		step++
		gIdx = (gIdx + step) & d.groupMask
	}
	tid := d.names.Len()
	d.names.Append(key)
	if d.growthLeft == 0 {
		d.grow()
		return tid, true
	}
	d.ctrl[insertSlot] = tag
	d.slots[insertSlot] = int32(tid)
	d.growthLeft--
	return tid, true
}

// sortedIDs orders only the interned IDs. The spellings stay in their slab.
func (d *bp128TermDict) sortedIDs(dst []int) []int {
	n := d.Len()
	if cap(dst) < n {
		dst = make([]int, n)
	} else {
		dst = dst[:n]
	}
	for i := range dst {
		dst[i] = i
	}
	slices.SortFunc(dst, func(a, b int) int {
		return bytes.Compare(d.Get(a), d.Get(b))
	})
	return dst
}
