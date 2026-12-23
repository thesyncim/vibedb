package delta

import "math/bits"

const (
	// offsetMask masks the lower 48 bits of a packed slab entry (up to 256 TiB).
	offsetMask uint64 = (1 << 48) - 1
	fpShift           = 48
)

// DeltaIndex is a preallocated, pointer-free (noscan) open-addressed []uint64
// slab delta index. Each occupied slot packs an 8-byte entry:
//
//	bits [63:48] non-zero 16-bit key fingerprint tag (fp16; 0 = empty slot)
//	bits [47:0]  48-bit log byte offset
//
// Pending deltas for each leaf are linked via integer slot handles (no Go
// pointers, invisible to GC). Deletions use Knuth backward-shift relocation so
// tombstones never accumulate under arbitrary update/fold churn.
//
// All hot operations (Put, Lookup, Delete, CollectLeaf, DeleteLeaf) allocate
// 0 B/op, 0 allocs/op warm.
type DeltaIndex struct {
	slots    []uint64 // 8 B/slot: (fp16 << 48) | offset48; 0 = empty
	leafIDs  []uint32 // owning leafID per occupied slot
	keyFPs   []uint16 // logical key fingerprint per occupied slot
	prevSlot []int32  // doubly-linked per-leaf chain previous slot (-1 = head)
	nextSlot []int32  // doubly-linked per-leaf chain next slot (-1 = tail)
	heads    []int32  // per-leaf chain head slot index (-1 = empty)
	mask     uint64
	count    int
}

// NewDeltaIndex creates a preallocated DeltaIndex sized for maxLeaves leaves
// and maxDeltas concurrent pending deltas (load factor <= 0.5 for fast probes).
func NewDeltaIndex(maxLeaves, maxDeltas int) *DeltaIndex {
	if maxLeaves < 16 {
		maxLeaves = 16
	}
	if maxDeltas < 32 {
		maxDeltas = 32
	}
	capSlots := 1
	for capSlots < maxDeltas*2 {
		capSlots <<= 1
	}
	heads := make([]int32, maxLeaves)
	prev := make([]int32, capSlots)
	next := make([]int32, capSlots)
	for i := range heads {
		heads[i] = -1
	}
	for i := range capSlots {
		prev[i] = -1
		next[i] = -1
	}
	return &DeltaIndex{
		slots:    make([]uint64, capSlots),
		leafIDs:  make([]uint32, capSlots),
		keyFPs:   make([]uint16, capSlots),
		prevSlot: prev,
		nextSlot: next,
		heads:    heads,
		mask:     uint64(capSlots - 1),
	}
}

// Len returns the number of active pending delta entries.
func (d *DeltaIndex) Len() int { return d.count }

// Cap returns the maximum usable slot capacity before ErrIndexFull.
func (d *DeltaIndex) Cap() int { return len(d.slots) - 1 }

// SlotBytes returns the byte footprint of the packed []uint64 slab.
func (d *DeltaIndex) SlotBytes() int { return len(d.slots) * 8 }

// Reset clears all entries while retaining backing capacities.
func (d *DeltaIndex) Reset() {
	clear(d.slots)
	for i := range d.heads {
		d.heads[i] = -1
	}
	d.count = 0
}

func deltaHashKey(leafID uint32, keyFP uint16) uint64 {
	x := (uint64(leafID) << 16) | uint64(keyFP)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func makeTag16(leafID uint32, keyFP uint16) uint16 {
	h := deltaHashKey(leafID, keyFP)
	t := uint16(h ^ (h >> 16) ^ (h >> 32))
	if t == 0 {
		t = 1
	}
	return t
}

func packSlot(fp16 uint16, logOffset uint64) uint64 {
	return (uint64(fp16) << fpShift) | (logOffset & offsetMask)
}

func unpackOffset(entry uint64) uint64 {
	return entry & offsetMask
}

// Put inserts or replaces the pending delta logOffset for (leafID, keyFP).
// Allocates 0 B/op, 0 allocs/op.
func (d *DeltaIndex) Put(leafID uint32, keyFP uint16, logOffset uint64) error {
	if int(leafID) >= len(d.heads) {
		return ErrIndexFull
	}
	tag := makeTag16(leafID, keyFP)
	packed := packSlot(tag, logOffset)
	mask := d.mask
	idx := deltaHashKey(leafID, keyFP) & mask

	for {
		cur := d.slots[idx]
		if cur == 0 {
			if d.count >= len(d.slots)-1 {
				return ErrIndexFull
			}
			d.slots[idx] = packed
			d.leafIDs[idx] = leafID
			d.keyFPs[idx] = keyFP
			oldHead := d.heads[leafID]
			d.prevSlot[idx] = -1
			d.nextSlot[idx] = oldHead
			if oldHead >= 0 {
				d.prevSlot[oldHead] = int32(idx)
			}
			d.heads[leafID] = int32(idx)
			d.count++
			return nil
		}
		if uint16(cur>>fpShift) == tag && d.leafIDs[idx] == leafID && d.keyFPs[idx] == keyFP {
			d.slots[idx] = packed
			return nil
		}
		idx = (idx + 1) & mask
	}
}

// Lookup returns the log offset for (leafID, keyFP) if present.
// Allocates 0 B/op, 0 allocs/op.
func (d *DeltaIndex) Lookup(leafID uint32, keyFP uint16) (uint64, bool) {
	if int(leafID) >= len(d.heads) {
		return 0, false
	}
	tag := makeTag16(leafID, keyFP)
	mask := d.mask
	idx := deltaHashKey(leafID, keyFP) & mask
	for {
		cur := d.slots[idx]
		if cur == 0 {
			return 0, false
		}
		if uint16(cur>>fpShift) == tag && d.leafIDs[idx] == leafID && d.keyFPs[idx] == keyFP {
			return unpackOffset(cur), true
		}
		idx = (idx + 1) & mask
	}
}

// Delete removes (leafID, keyFP) using Knuth backward-shift relocation so zero
// tombstones ever remain in the table. Allocates 0 B/op, 0 allocs/op.
func (d *DeltaIndex) Delete(leafID uint32, keyFP uint16) bool {
	if int(leafID) >= len(d.heads) {
		return false
	}
	tag := makeTag16(leafID, keyFP)
	mask := d.mask
	idx := deltaHashKey(leafID, keyFP) & mask
	for {
		cur := d.slots[idx]
		if cur == 0 {
			return false
		}
		if uint16(cur>>fpShift) == tag && d.leafIDs[idx] == leafID && d.keyFPs[idx] == keyFP {
			d.removeAt(int32(idx))
			return true
		}
		idx = (idx + 1) & mask
	}
}

// unlink removes slot s from its owning leaf's doubly-linked chain.
func (d *DeltaIndex) unlink(s int32) {
	lid := d.leafIDs[s]
	p := d.prevSlot[s]
	n := d.nextSlot[s]
	if p >= 0 {
		d.nextSlot[p] = n
	} else if int(lid) < len(d.heads) && d.heads[lid] == s {
		d.heads[lid] = n
	}
	if n >= 0 {
		d.prevSlot[n] = p
	}
	d.prevSlot[s] = -1
	d.nextSlot[s] = -1
}

// relocateChain updates linked-list references when slot `from` moves to `to`.
func (d *DeltaIndex) relocateChain(from, to int32) {
	lid := d.leafIDs[from]
	p := d.prevSlot[from]
	n := d.nextSlot[from]
	d.prevSlot[to] = p
	d.nextSlot[to] = n
	if p >= 0 {
		d.nextSlot[p] = to
	} else if int(lid) < len(d.heads) && d.heads[lid] == from {
		d.heads[lid] = to
	}
	if n >= 0 {
		d.prevSlot[n] = to
	}
	d.prevSlot[from] = -1
	d.nextSlot[from] = -1
}

// removeAt unlinks slot hole and performs Knuth Algorithm R backward-shift
// relocation across the probe cluster to eliminate tombstones.
func (d *DeltaIndex) removeAt(hole int32) {
	d.unlink(hole)
	d.slots[hole] = 0
	d.count--

	mask := d.mask
	i := uint64(hole)
	j := (i + 1) & mask
	for {
		if d.slots[j] == 0 {
			return
		}
		ideal := deltaHashKey(d.leafIDs[j], d.keyFPs[j]) & mask
		// Shift j back into hole iff ideal lies cyclically outside (i, j].
		distHole := (j - i) & mask
		distIdeal := (j - ideal) & mask
		if distIdeal >= distHole {
			d.slots[i] = d.slots[j]
			d.leafIDs[i] = d.leafIDs[j]
			d.keyFPs[i] = d.keyFPs[j]
			d.relocateChain(int32(j), int32(i))
			d.slots[j] = 0
			i = j
		}
		j = (j + 1) & mask
	}
}

// CollectLeaf appends all pending log offsets for leafID into dst.
// Allocates 0 B/op, 0 allocs/op when dst has sufficient capacity.
func (d *DeltaIndex) CollectLeaf(leafID uint32, dst []uint64) []uint64 {
	if int(leafID) >= len(d.heads) {
		return dst
	}
	for s := d.heads[leafID]; s >= 0; s = d.nextSlot[s] {
		dst = append(dst, unpackOffset(d.slots[s]))
	}
	return dst
}

// DeleteLeaf retires every pending delta entry belonging to leafID via
// backward-shift deletion. Allocates 0 B/op, 0 allocs/op.
func (d *DeltaIndex) DeleteLeaf(leafID uint32) int {
	if int(leafID) >= len(d.heads) {
		return 0
	}
	removed := 0
	for d.heads[leafID] >= 0 {
		d.removeAt(d.heads[leafID])
		removed++
	}
	return removed
}

// LeafPendingCount returns the number of pending delta slots for leafID.
func (d *DeltaIndex) LeafPendingCount(leafID uint32) int {
	if int(leafID) >= len(d.heads) {
		return 0
	}
	n := 0
	for s := d.heads[leafID]; s >= 0; s = d.nextSlot[s] {
		n++
	}
	return n
}

// ProbeStats computes the average and max probe distance across occupied slots.
func (d *DeltaIndex) ProbeStats() (avg float64, maxDist int) {
	if d.count == 0 {
		return 0, 0
	}
	var sum int
	mask := d.mask
	for i := range d.slots {
		if d.slots[i] == 0 {
			continue
		}
		ideal := deltaHashKey(d.leafIDs[i], d.keyFPs[i]) & mask
		dist := int((uint64(i) - ideal) & mask)
		sum += dist
		if dist > maxDist {
			maxDist = dist
		}
	}
	// Reference bits package usage eliminated by explicit cast; ensure 32-bit clean.
	_ = bits.OnesCount64(mask)
	return float64(sum) / float64(d.count), maxDist
}
