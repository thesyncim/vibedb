package store

import (
	"encoding/binary"
	"math/bits"
)

const (
	inMemSwissGroupSize = 16
	inMemSwissEmpty     = 0x80
	inMemSwissTombstone = 0xFE
)

type inMemSwissGroup struct {
	ctrl [inMemSwissGroupSize]byte
}

// inMemSwissIndex stores control bytes and row IDs in pointer-free arrays.
// Probes verify matching tags against the compressed primary-key stripe.
type inMemSwissIndex struct {
	groups    []inMemSwissGroup
	slots     []uint32
	groupMask uint64
}

func inMemHashInt64(k int64) uint64 {
	x := uint64(k)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func newInMemSwissIndex(n int) inMemSwissIndex {
	if n <= 0 {
		return inMemSwissIndex{}
	}
	// Target <= 0.70 load factor, power-of-two number of 16-slot groups.
	wantSlots := (n*10 + 6) / 7
	if wantSlots < inMemSwissGroupSize {
		wantSlots = inMemSwissGroupSize
	}
	numGroups := uint64(1)
	for int(numGroups)*inMemSwissGroupSize < wantSlots {
		numGroups <<= 1
	}
	groups := make([]inMemSwissGroup, numGroups)
	for i := range groups {
		groups[i] = inMemSwissGroup{
			ctrl: [inMemSwissGroupSize]byte{
				inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty,
				inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty,
				inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty,
				inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty, inMemSwissEmpty,
			},
		}
	}
	return inMemSwissIndex{
		groups:    groups,
		slots:     make([]uint32, numGroups*inMemSwissGroupSize),
		groupMask: numGroups - 1,
	}
}

// matchSWAR8 marks candidate lanes with the high bit of each byte. A
// borrow can also mark the lane after a match. The first match is exact.
func matchSWAR8(w uint64, tag byte) uint64 {
	const lo = 0x0101010101010101
	const hi = 0x8080808080808080
	v := w ^ (lo * uint64(tag))
	return (v - lo) &^ v & hi
}

// insert is only called on a fresh index during Publish. Deleted snapshots
// share their immutable slot arrays and never receive new rows.
func (idx *inMemSwissIndex) insert(key int64, rowID uint32, pkKeys []int64) bool {
	if len(idx.groups) == 0 {
		return false
	}
	h := inMemHashInt64(key)
	h2 := byte(h & 0x7F)
	g := (h >> 7) & idx.groupMask
	for {
		ctrl := &idx.groups[g].ctrl
		base := int(g) * inMemSwissGroupSize
		lo := binary.LittleEndian.Uint64(ctrl[0:8])
		hi := binary.LittleEndian.Uint64(ctrl[8:16])

		// Check duplicates matching h2.
		for m := matchSWAR8(lo, h2); m != 0; m &= m - 1 {
			pos := base + (bits.TrailingZeros64(m) >> 3)
			if pkKeys[idx.slots[pos]] == key {
				return false
			}
		}
		for m := matchSWAR8(hi, h2); m != 0; m &= m - 1 {
			pos := base + 8 + (bits.TrailingZeros64(m) >> 3)
			if pkKeys[idx.slots[pos]] == key {
				return false
			}
		}
		lane := 0
		if m := matchSWAR8(lo, inMemSwissEmpty); m != 0 {
			lane = bits.TrailingZeros64(m) >> 3
		} else if m := matchSWAR8(hi, inMemSwissEmpty); m != 0 {
			lane = 8 + (bits.TrailingZeros64(m) >> 3)
		} else {
			g = (g + 1) & idx.groupMask
			continue
		}
		ctrl[lane] = h2
		idx.slots[base+lane] = rowID
		return true
	}
}

// lookup returns the row and its control-byte position. A negative position
// indicates a miss. Deletion uses the same probe as point reads.
func (idx *inMemSwissIndex) lookup(key int64, snap *InMemSnapshot, pkSlot int) (uint32, int) {
	if len(idx.groups) == 0 {
		return 0, -1
	}
	h := inMemHashInt64(key)
	h2 := byte(h & 0x7F)
	g := (h >> 7) & idx.groupMask
	for {
		ctrl := &idx.groups[g].ctrl
		base := int(g) * inMemSwissGroupSize
		lo := binary.LittleEndian.Uint64(ctrl[0:8])
		for m := matchSWAR8(lo, h2); m != 0; m &= m - 1 {
			pos := base + (bits.TrailingZeros64(m) >> 3)
			rowID := idx.slots[pos]
			if v, ok := snap.stripes[rowID>>inMemStripeShift].ints[pkSlot].get(int(rowID & inMemStripeMask)); ok && v == key {
				return rowID, pos
			}
		}
		hi := binary.LittleEndian.Uint64(ctrl[8:16])
		for m := matchSWAR8(hi, h2); m != 0; m &= m - 1 {
			pos := base + 8 + (bits.TrailingZeros64(m) >> 3)
			rowID := idx.slots[pos]
			if v, ok := snap.stripes[rowID>>inMemStripeShift].ints[pkSlot].get(int(rowID & inMemStripeMask)); ok && v == key {
				return rowID, pos
			}
		}
		// Any empty slot terminates the probe sequence.
		if matchSWAR8(lo, inMemSwissEmpty)|matchSWAR8(hi, inMemSwissEmpty) != 0 {
			return 0, -1
		}
		g = (g + 1) & idx.groupMask
	}
}
