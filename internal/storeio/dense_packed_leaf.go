package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"slices"
)

const (
	vdpMagic0     = 'V'
	vdpMagic1     = 'D'
	vdpMagic2     = 'P'
	vdpMagic3     = '1'
	vdpVersion    = 1
	vdpHeaderLen  = 28
	vdpDeltaLen   = 24
	vdpTrailerLen = 4

	// DenseLeafRows is the nominal row capacity of one packed leaf slab.
	DenseLeafRows = 65536
	// DenseDeltaCap bounds the inline micro-delta buffer per 65,536-row leaf
	// (128 / 65,536 = 0.1953% max headroom, keeping space amp <= 1.0020x).
	DenseDeltaCap = 128

	// ExtentAlign is the exact byte alignment for tail-swap leaf extents.
	ExtentAlign = 64

	deltaOpInsert uint8 = 1
	deltaOpUpdate uint8 = 2
	deltaOpDelete uint8 = 3
)

var vdpCRCTable = crc32.MakeTable(crc32.Castagnoli)

// ErrDenseLeafCorrupt reports a truncated, malformed, overflowed, or
// checksum-failed VDP1 frame.
var ErrDenseLeafCorrupt = errors.New("storeio: corrupt VDP1 dense packed leaf")

// ErrDenseLeafBounds reports an out-of-range rowID, capacity overflow, or
// invalid extent handle.
var ErrDenseLeafBounds = errors.New("storeio: dense packed leaf bounds violated")

type denseDeltaEntry struct {
	key int64
	val int64
	op  uint8
}

// DensePackedLeaf stores up to DenseLeafRows columnar (key, val) rows in
// 100%-dense contiguous arrays with zero tombstones and zero holes, paired
// with a fixed 128-entry inline micro-delta buffer (<= 0.195% headroom).
//
// Invariants:
//   - Zero background goroutines and zero Go maps/pointers inside hot arrays.
//   - len(keys) == len(vals) == len(rowIDs) == n (100% dense, 0..n-1).
//   - For every slot s in [0, n), slots[rowIDs[s]] == s.
//   - Delete(rowID) performs O(1) swap-with-last and decrements n (0.000% bloat).
//   - deltaLen <= DenseDeltaCap; overflow folds synchronously via FoldDelta().
//   - ScanSum reads vals[0:n] branchlessly with zero mask or tombstone checks.
//
// Thread-safety: single-writer / externally synchronized mutation. Concurrent
// readers may inspect immutable snapshots safely.
type DensePackedLeaf struct {
	LeafID      uint64
	capRows     int
	n           int
	keys        []int64
	vals        []int64
	rowIDs      []uint32
	slots       []int32
	freeIDs     []uint32
	sortedSlots []uint32
	sortedDirty bool
	deltaLen    int
	delta       [DenseDeltaCap]denseDeltaEntry
}

// NewDensePackedLeaf allocates a reusable dense leaf with capacity capRows.
func NewDensePackedLeaf(leafID uint64, capRows int) *DensePackedLeaf {
	if capRows <= 0 {
		capRows = DenseLeafRows
	}
	return &DensePackedLeaf{
		LeafID:      leafID,
		capRows:     capRows,
		keys:        make([]int64, 0, capRows),
		vals:        make([]int64, 0, capRows),
		rowIDs:      make([]uint32, 0, capRows),
		slots:       make([]int32, 0, capRows),
		freeIDs:     make([]uint32, 0, 64),
		sortedSlots: make([]uint32, 0, capRows),
	}
}

// Reset clears l while retaining backing slice capacities for reuse.
func (l *DensePackedLeaf) Reset(leafID uint64, capRows int) {
	l.LeafID = leafID
	if capRows > 0 {
		l.capRows = capRows
	}
	l.n = 0
	l.keys = l.keys[:0]
	l.vals = l.vals[:0]
	l.rowIDs = l.rowIDs[:0]
	l.slots = l.slots[:0]
	l.freeIDs = l.freeIDs[:0]
	l.sortedSlots = l.sortedSlots[:0]
	l.sortedDirty = false
	l.deltaLen = 0
}

// Len returns the number of dense rows currently stored in the main slab.
func (l *DensePackedLeaf) Len() int { return l.n }

// DeltaLen returns the number of buffered micro-delta entries (0..128).
func (l *DensePackedLeaf) DeltaLen() int { return l.deltaLen }

// SpaceAmplification returns (denseRows + deltaLen) / denseRows (<= 1.00195x at full 64K leaf).
func (l *DensePackedLeaf) SpaceAmplification() float64 {
	if l.n == 0 {
		return 1.0
	}
	return float64(l.n+l.deltaLen) / float64(l.n)
}

// AppendDense appends a row directly into the dense slab in O(1), returning its
// stable rowID (0 allocs warm).
func (l *DensePackedLeaf) AppendDense(key, val int64) (uint32, error) {
	if l.n >= l.capRows {
		return 0, ErrDenseLeafBounds
	}
	var id uint32
	if fn := len(l.freeIDs); fn > 0 {
		id = l.freeIDs[fn-1]
		l.freeIDs = l.freeIDs[:fn-1]
		l.slots[id] = int32(l.n)
	} else {
		id = uint32(len(l.slots))
		l.slots = append(l.slots, int32(l.n))
	}
	l.keys = append(l.keys, key)
	l.vals = append(l.vals, val)
	l.rowIDs = append(l.rowIDs, id)
	l.n++
	l.sortedDirty = true
	return id, nil
}

// Get looks up a live row by stable rowID in O(1) (0 allocs warm).
func (l *DensePackedLeaf) Get(rowID uint32) (key, val int64, ok bool) {
	if int(rowID) >= len(l.slots) {
		return 0, 0, false
	}
	s := l.slots[rowID]
	if s < 0 || int(s) >= l.n {
		return 0, 0, false
	}
	return l.keys[s], l.vals[s], true
}

// Overwrite updates the value of rowID directly in place with zero bloat, zero
// tombstones, and zero allocations.
func (l *DensePackedLeaf) Overwrite(rowID uint32, newVal int64) bool {
	if int(rowID) >= len(l.slots) {
		return false
	}
	s := l.slots[rowID]
	if s < 0 || int(s) >= l.n {
		return false
	}
	l.vals[s] = newVal
	return true
}

// Delete removes rowID in O(1) via swap-with-last, keeping arrays 100% dense
// with 0.000% value-slab bloat and 0 allocations.
func (l *DensePackedLeaf) Delete(rowID uint32) bool {
	if int(rowID) >= len(l.slots) {
		return false
	}
	s := int(l.slots[rowID])
	if s < 0 || s >= l.n {
		return false
	}
	last := l.n - 1
	if s != last {
		movedID := l.rowIDs[last]
		l.keys[s] = l.keys[last]
		l.vals[s] = l.vals[last]
		l.rowIDs[s] = movedID
		l.slots[movedID] = int32(s)
	}
	l.slots[rowID] = -1
	l.freeIDs = append(l.freeIDs, rowID)
	l.n = last
	l.keys = l.keys[:last]
	l.vals = l.vals[:last]
	l.rowIDs = l.rowIDs[:last]
	l.sortedDirty = true
	return true
}

// Put records a key-addressed insert or overwrite inside the inline 128-entry
// micro-delta buffer, folding synchronously into the dense slab when full.
// Warm calls perform 0 B/op, 0 allocs/op.
func (l *DensePackedLeaf) Put(key, val int64) error {
	for i := range l.deltaLen {
		if l.delta[i].key == key {
			l.delta[i].val = val
			l.delta[i].op = deltaOpUpdate
			return nil
		}
	}
	if l.deltaLen == DenseDeltaCap {
		if err := l.FoldDelta(); err != nil {
			return err
		}
	}
	l.delta[l.deltaLen] = denseDeltaEntry{key: key, val: val, op: deltaOpInsert}
	l.deltaLen++
	return nil
}

// FoldDelta applies all buffered micro-delta entries inline into the dense
// slab and rebuilds the sorted key-order indirection, leaving 100.00% dense
// storage and deltaLen == 0.
func (l *DensePackedLeaf) FoldDelta() error {
	if l.deltaLen == 0 {
		return nil
	}
	if l.sortedDirty {
		l.rebuildSorted()
	}
	for i := range l.deltaLen {
		d := l.delta[i]
		if slot, ok := l.findSortedKey(d.key); ok {
			switch d.op {
			case deltaOpInsert, deltaOpUpdate:
				l.vals[slot] = d.val
			case deltaOpDelete:
				l.Delete(l.rowIDs[slot])
				l.rebuildSorted()
			}
			continue
		}
		if d.op == deltaOpDelete {
			continue
		}
		if _, err := l.AppendDense(d.key, d.val); err != nil {
			return err
		}
	}
	l.deltaLen = 0
	if l.sortedDirty {
		l.rebuildSorted()
	}
	return nil
}

// ScanSum returns the sum of vals across all dense rows using a branchless
// 4-way unrolled loop with zero tombstone or bitmap checks (0 allocs warm).
func (l *DensePackedLeaf) ScanSum() int64 {
	vals := l.vals[:l.n]
	var s0, s1, s2, s3 int64
	i := 0
	for ; i+3 < len(vals); i += 4 {
		s0 += vals[i]
		s1 += vals[i+1]
		s2 += vals[i+2]
		s3 += vals[i+3]
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < len(vals); i++ {
		sum += vals[i]
	}
	return sum
}

func (l *DensePackedLeaf) rebuildSorted() {
	l.sortedSlots = l.sortedSlots[:0]
	for i := range l.n {
		l.sortedSlots = append(l.sortedSlots, uint32(i))
	}
	keys := l.keys
	slices.SortFunc(l.sortedSlots, func(a, b uint32) int {
		ka, kb := keys[a], keys[b]
		if ka < kb {
			return -1
		}
		if ka > kb {
			return 1
		}
		return 0
	})
	l.sortedDirty = false
}

func (l *DensePackedLeaf) findSortedKey(key int64) (int, bool) {
	ss := l.sortedSlots
	keys := l.keys
	lo, hi := 0, len(ss)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if keys[ss[mid]] < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(ss) && keys[ss[lo]] == key {
		return int(ss[lo]), true
	}
	return -1, false
}

// MarshalAppend encodes l into canonical VDP1 binary format protected by a
// Castagnoli CRC32C trailer.
func (l *DensePackedLeaf) MarshalAppend(dst []byte) ([]byte, error) {
	if l == nil {
		return dst, ErrDenseLeafCorrupt
	}
	start := len(dst)
	total := vdpHeaderLen + l.n*(8+8+4) + l.deltaLen*vdpDeltaLen + vdpTrailerLen
	dst = slices.Grow(dst, total)[:start+total]
	buf := dst[start:]
	buf[0], buf[1], buf[2], buf[3] = vdpMagic0, vdpMagic1, vdpMagic2, vdpMagic3
	buf[4] = vdpVersion
	buf[5], buf[6], buf[7] = 0, 0, 0
	binary.LittleEndian.PutUint64(buf[8:16], l.LeafID)
	binary.LittleEndian.PutUint32(buf[16:20], uint32(l.n))
	binary.LittleEndian.PutUint32(buf[20:24], uint32(l.deltaLen))
	binary.LittleEndian.PutUint32(buf[24:28], uint32(l.capRows))

	pos := vdpHeaderLen
	for i := range l.n {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(l.keys[i]))
		pos += 8
	}
	for i := range l.n {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(l.vals[i]))
		pos += 8
	}
	for i := range l.n {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], l.rowIDs[i])
		pos += 4
	}
	for i := range l.deltaLen {
		d := l.delta[i]
		binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(d.key))
		binary.LittleEndian.PutUint64(buf[pos+8:pos+16], uint64(d.val))
		buf[pos+16] = d.op
		clear(buf[pos+17 : pos+24])
		pos += vdpDeltaLen
	}
	crc := crc32.Checksum(buf[:pos], vdpCRCTable)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], crc)
	return dst, nil
}

// UnmarshalDenseLeafInto decodes and verifies a VDP1 frame into dst, reusing
// existing capacity (0 B/op, 0 allocs/op warm). Fails closed on any corruption.
func UnmarshalDenseLeafInto(src []byte, dst *DensePackedLeaf) error {
	if dst == nil || len(src) < vdpHeaderLen+vdpTrailerLen {
		return ErrDenseLeafCorrupt
	}
	if src[0] != vdpMagic0 || src[1] != vdpMagic1 || src[2] != vdpMagic2 || src[3] != vdpMagic3 {
		return ErrDenseLeafCorrupt
	}
	if src[4] != vdpVersion || src[5] != 0 || src[6] != 0 || src[7] != 0 {
		return ErrDenseLeafCorrupt
	}
	crcOff := len(src) - vdpTrailerLen
	if crc32.Checksum(src[:crcOff], vdpCRCTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		return ErrDenseLeafCorrupt
	}
	leafID := binary.LittleEndian.Uint64(src[8:16])
	n := uint64(binary.LittleEndian.Uint32(src[16:20]))
	dLen := uint64(binary.LittleEndian.Uint32(src[20:24]))
	capRows := uint64(binary.LittleEndian.Uint32(src[24:28]))
	if dLen > DenseDeltaCap || capRows == 0 || n > capRows {
		return ErrDenseLeafCorrupt
	}
	need := uint64(vdpHeaderLen) + n*20 + dLen*vdpDeltaLen + uint64(vdpTrailerLen)
	if need != uint64(len(src)) {
		return ErrDenseLeafCorrupt
	}

	dst.LeafID = leafID
	dst.capRows = int(capRows)
	dst.n = int(n)
	dst.deltaLen = int(dLen)
	dst.keys = ensureSliceCap(dst.keys, int(n))
	dst.vals = ensureSliceCap(dst.vals, int(n))
	dst.rowIDs = ensureSliceCap(dst.rowIDs, int(n))
	dst.freeIDs = dst.freeIDs[:0]

	pos := vdpHeaderLen
	var maxID uint32
	for i := range int(n) {
		dst.keys[i] = int64(binary.LittleEndian.Uint64(src[pos : pos+8]))
		pos += 8
	}
	for i := range int(n) {
		dst.vals[i] = int64(binary.LittleEndian.Uint64(src[pos : pos+8]))
		pos += 8
	}
	for i := range int(n) {
		id := binary.LittleEndian.Uint32(src[pos : pos+4])
		pos += 4
		dst.rowIDs[i] = id
		if id > maxID {
			maxID = id
		}
	}
	slotsLen := 0
	if n > 0 {
		slotsLen = int(maxID) + 1
	}
	dst.slots = ensureSliceCap(dst.slots, slotsLen)
	for i := range slotsLen {
		dst.slots[i] = -1
	}
	for s := range int(n) {
		id := dst.rowIDs[s]
		if dst.slots[id] != -1 {
			return ErrDenseLeafCorrupt
		}
		dst.slots[id] = int32(s)
	}
	for id := range slotsLen {
		if dst.slots[id] == -1 {
			dst.freeIDs = append(dst.freeIDs, uint32(id))
		}
	}
	for i := range int(dLen) {
		key := int64(binary.LittleEndian.Uint64(src[pos : pos+8]))
		val := int64(binary.LittleEndian.Uint64(src[pos+8 : pos+16]))
		op := src[pos+16]
		for j := 17; j < 24; j++ {
			if src[pos+j] != 0 {
				return ErrDenseLeafCorrupt
			}
		}
		if op < deltaOpInsert || op > deltaOpDelete {
			return ErrDenseLeafCorrupt
		}
		dst.delta[i] = denseDeltaEntry{key: key, val: val, op: op}
		pos += vdpDeltaLen
	}
	dst.sortedDirty = true
	return nil
}

type extentMeta struct {
	off     uint64
	length  uint64
	aligned uint64
	alive   bool
}

// DenseExtentArena backs variable-size 64-byte-aligned leaf extents in a single
// contiguous buffer with 1-for-1 inline tail-to-hole relocation on Free,
// guaranteeing 0.000% internal file-hole bloat at all times.
type DenseExtentArena struct {
	data    []byte
	extents []extentMeta
	order   []int32 // live extent slots ordered by ascending byte offset
	freeIDs []int32
	liveSum uint64
}

// Alloc reserves an exact-fit 64-byte-aligned extent copying payload.
func (a *DenseExtentArena) Alloc(payload []byte) int32 {
	aligned := alignUp64(uint64(len(payload)))
	off := uint64(len(a.data))
	a.data = slices.Grow(a.data, int(aligned))[:off+aligned]
	copy(a.data[off:], payload)
	if aligned > uint64(len(payload)) {
		clear(a.data[off+uint64(len(payload)) : off+aligned])
	}
	var slot int32
	if n := len(a.freeIDs); n > 0 {
		slot = a.freeIDs[n-1]
		a.freeIDs = a.freeIDs[:n-1]
	} else {
		slot = int32(len(a.extents))
		a.extents = append(a.extents, extentMeta{})
	}
	a.extents[slot] = extentMeta{off: off, length: uint64(len(payload)), aligned: aligned, alive: true}
	a.order = append(a.order, slot)
	a.liveSum += aligned
	return slot
}

// Bytes returns the exact live bytes stored at slot.
func (a *DenseExtentArena) Bytes(slot int32) ([]byte, bool) {
	if slot < 0 || int(slot) >= len(a.extents) || !a.extents[slot].alive {
		return nil, false
	}
	e := a.extents[slot]
	return a.data[e.off : e.off+e.length], true
}

// Free releases slot by performing 1 inline tail-to-hole relocation and
// truncating the arena tail, preserving zero internal holes.
func (a *DenseExtentArena) Free(slot int32) bool {
	if slot < 0 || int(slot) >= len(a.extents) || !a.extents[slot].alive {
		return false
	}
	hole := a.extents[slot]
	lastPos := len(a.order) - 1
	tailSlot := a.order[lastPos]

	// Locate hole in order slice (fast path: freeing the tail itself).
	holePos := -1
	for i := lastPos; i >= 0; i-- {
		if a.order[i] == slot {
			holePos = i
			break
		}
	}
	if holePos < 0 {
		return false
	}
	if holePos != lastPos {
		tail := a.extents[tailSlot]
		if tail.aligned == hole.aligned {
			// Exact 1-for-1 tail-to-hole swap: zero shifting required.
			copy(a.data[hole.off:hole.off+tail.aligned], a.data[tail.off:tail.off+tail.aligned])
			a.extents[tailSlot].off = hole.off
			a.order[holePos] = tailSlot
			a.order = a.order[:lastPos]
		} else {
			// General exact-fit compaction: shift suffix left over hole.
			copy(a.data[hole.off:], a.data[hole.off+hole.aligned:])
			for i := holePos + 1; i <= lastPos; i++ {
				a.extents[a.order[i]].off -= hole.aligned
			}
			copy(a.order[holePos:], a.order[holePos+1:])
			a.order = a.order[:lastPos]
		}
	} else {
		a.order = a.order[:lastPos]
	}
	a.extents[slot] = extentMeta{}
	a.freeIDs = append(a.freeIDs, slot)
	a.liveSum -= hole.aligned
	a.data = a.data[:a.liveSum]
	return true
}

// HoleBytes always equals 0 under the inline tail-relocation invariant.
func (a *DenseExtentArena) HoleBytes() uint64 {
	return uint64(len(a.data)) - a.liveSum
}

// UsedBytes returns total backing arena length (equals liveSum with 0 holes).
func (a *DenseExtentArena) UsedBytes() uint64 {
	return uint64(len(a.data))
}

func alignUp64(n uint64) uint64 {
	return (n + ExtentAlign - 1) &^ (ExtentAlign - 1)
}

func ensureSliceCap[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}
