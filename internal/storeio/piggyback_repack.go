package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"
	"slices"
)

const (
	vprMagic0     = 'V'
	vprMagic1     = 'P'
	vprMagic2     = 'R'
	vprMagic3     = '1'
	vprVersion    = 1
	vprHeaderLen  = 24
	vprLeafRecLen = 20
	vprTrailerLen = 4

	// DefaultMinBloatPct is the default minimum dead-bytes percentage (dead/total)
	// before a leaf is eligible for inline worst-first repack.
	DefaultMinBloatPct uint32 = 5

	// DefaultCoalesceFillPct is the default maximum live fill percentage
	// (live/target) for adjacent under-filled leaf coalescing.
	DefaultCoalesceFillPct uint32 = 35

	noSlot int32 = -1
)

var vprCRCTable = crc32.MakeTable(crc32.Castagnoli)

// ErrRepackBounds reports an invalid slot, underflow, or out-of-range byte delta.
var ErrRepackBounds = errors.New("storeio: repack accounting bounds violated")

// ErrRepackCorrupt reports a truncated, malformed, or checksum-failed VPR1 frame.
var ErrRepackCorrupt = errors.New("storeio: corrupt VPR1 repack metadata")

// RepackConfig tunes inline, synchronous, budgeted leaf repacking and coalescing.
type RepackConfig struct {
	// MinBloatPct skips repacking leaves with deadBytes*100 < totalBytes*MinBloatPct.
	MinBloatPct uint32
	// CoalesceFillPct marks leaves with liveBytes*100 < targetBytes*CoalesceFillPct
	// as under-filled candidates for adjacent coalescing.
	CoalesceFillPct uint32
	// MaxLeavesPerStep caps the number of leaves repacked in a single step (0 = unlimited within budget).
	MaxLeavesPerStep int
	// MaxCoalescesPerStep caps adjacent pair merges per step (0 = 1).
	MaxCoalescesPerStep int
}

func (c RepackConfig) normalized() RepackConfig {
	if c.MinBloatPct == 0 {
		c.MinBloatPct = DefaultMinBloatPct
	}
	if c.CoalesceFillPct == 0 {
		c.CoalesceFillPct = DefaultCoalesceFillPct
	}
	if c.MaxCoalescesPerStep <= 0 {
		c.MaxCoalescesPerStep = 1
	}
	return c
}

// RepackStepStats summarizes the synchronous work performed by one StepRepackInto call.
type RepackStepStats struct {
	LeavesRepacked int
	LeavesDropped  int
	PairsCoalesced int
	BytesCopied    uint64
	BytesReclaimed uint64
}

// repackLeaf stores scalar-only accounting and intrusive heap/list links for one
// leaf (zero GC pointers).
type repackLeaf struct {
	id          uint64
	targetBytes uint32
	liveBytes   uint32
	deadBytes   uint32
	heapIdx     int32
	underIdx    int32
	prev        int32
	next        int32
	alive       bool
}

// PiggybackRepacker tracks per-leaf live/dead bytes in O(1), maintains an
// O(log L) worst-first bloat max-heap and an O(1) under-filled candidate list,
// and executes strictly synchronous, micro-budgeted inline repacks and
// adjacent leaf coalescing piggybacked on flush or checkpoint.
//
// Invariants:
//   - Zero background goroutines are ever spawned.
//   - totalLive == sum of liveBytes over all alive leaves.
//   - totalDead == sum of deadBytes over all alive leaves.
//   - heap contains every alive leaf with deadBytes > 0, ordered by exact
//     bloat ratio deadBytes/(liveBytes+deadBytes) descending.
//   - underList contains every alive leaf with liveBytes*100 < targetBytes*CoalesceFillPct.
//   - prev/next link all alive leaves in key order from head to tail.
//
// Thread-safety: single-writer / externally synchronized. Callers running
// flushes concurrently with writers must hold their flush/metadata lock.
type PiggybackRepacker struct {
	cfg       RepackConfig
	leaves    []repackLeaf
	freeList  []int32
	heap      []int32
	underList []int32
	head      int32
	tail      int32
	liveCount int
	totalLive uint64
	totalDead uint64
}

// NewPiggybackRepacker constructs a repacker with cfg and initial capacity hint.
func NewPiggybackRepacker(cfg RepackConfig, capHint int) *PiggybackRepacker {
	r := &PiggybackRepacker{
		cfg:  cfg.normalized(),
		head: noSlot,
		tail: noSlot,
	}
	if capHint > 0 {
		r.leaves = make([]repackLeaf, 0, capHint)
		r.heap = make([]int32, 0, capHint)
		r.underList = make([]int32, 0, capHint/4+1)
	}
	return r
}

// Reset clears r while retaining backing slice capacities for reuse.
func (r *PiggybackRepacker) Reset() {
	r.leaves = r.leaves[:0]
	r.freeList = r.freeList[:0]
	r.heap = r.heap[:0]
	r.underList = r.underList[:0]
	r.head = noSlot
	r.tail = noSlot
	r.liveCount = 0
	r.totalLive = 0
	r.totalDead = 0
}

// LiveLeaves returns the count of active (non-dropped) leaves.
func (r *PiggybackRepacker) LiveLeaves() int { return r.liveCount }

// TotalLiveBytes returns the sum of liveBytes across all active leaves.
func (r *PiggybackRepacker) TotalLiveBytes() uint64 { return r.totalLive }

// TotalDeadBytes returns the sum of deadBytes across all active leaves.
func (r *PiggybackRepacker) TotalDeadBytes() uint64 { return r.totalDead }

// SpaceAmplification returns (totalLive + totalDead) / totalLive, or 1.0 when empty.
func (r *PiggybackRepacker) SpaceAmplification() float64 {
	if r.totalLive == 0 {
		if r.totalDead == 0 {
			return 1.0
		}
		return float64(r.totalDead)
	}
	return float64(r.totalLive+r.totalDead) / float64(r.totalLive)
}

// AddLeaf appends a leaf at the tail of the key-ordered doubly-linked list.
func (r *PiggybackRepacker) AddLeaf(id uint64, targetBytes, liveBytes, deadBytes uint32) (int32, error) {
	if targetBytes == 0 {
		return noSlot, ErrRepackBounds
	}
	var slot int32
	if n := len(r.freeList); n > 0 {
		slot = r.freeList[n-1]
		r.freeList = r.freeList[:n-1]
	} else {
		slot = int32(len(r.leaves))
		r.leaves = append(r.leaves, repackLeaf{})
	}
	r.leaves[slot] = repackLeaf{
		id:          id,
		targetBytes: targetBytes,
		liveBytes:   liveBytes,
		deadBytes:   deadBytes,
		heapIdx:     noSlot,
		underIdx:    noSlot,
		prev:        r.tail,
		next:        noSlot,
		alive:       true,
	}
	if r.tail != noSlot {
		r.leaves[r.tail].next = slot
	} else {
		r.head = slot
	}
	r.tail = slot
	r.liveCount++
	r.totalLive += uint64(liveBytes)
	r.totalDead += uint64(deadBytes)
	r.syncHeap(slot)
	r.syncUnder(slot)
	return slot, nil
}

// LeafBytes returns the tracked (liveBytes, deadBytes, ok) for slot.
func (r *PiggybackRepacker) LeafBytes(slot int32) (uint32, uint32, bool) {
	if !r.validSlot(slot) {
		return 0, 0, false
	}
	lf := &r.leaves[slot]
	return lf.liveBytes, lf.deadBytes, true
}

// RecordInsert adds liveDelta bytes to slot in O(log L).
func (r *PiggybackRepacker) RecordInsert(slot int32, liveDelta uint32) error {
	if !r.validSlot(slot) {
		return ErrRepackBounds
	}
	lf := &r.leaves[slot]
	if uint64(lf.liveBytes)+uint64(liveDelta) > uint64(^uint32(0)) {
		return ErrRepackBounds
	}
	lf.liveBytes += liveDelta
	r.totalLive += uint64(liveDelta)
	r.syncHeap(slot)
	r.syncUnder(slot)
	return nil
}

// RecordDelete moves deletedBytes from liveBytes to deadBytes in O(log L).
func (r *PiggybackRepacker) RecordDelete(slot int32, deletedBytes uint32) error {
	if !r.validSlot(slot) {
		return ErrRepackBounds
	}
	lf := &r.leaves[slot]
	if deletedBytes > lf.liveBytes || uint64(lf.deadBytes)+uint64(deletedBytes) > uint64(^uint32(0)) {
		return ErrRepackBounds
	}
	lf.liveBytes -= deletedBytes
	lf.deadBytes += deletedBytes
	r.totalLive -= uint64(deletedBytes)
	r.totalDead += uint64(deletedBytes)
	r.syncHeap(slot)
	r.syncUnder(slot)
	return nil
}

// RecordOverwrite replaces oldBytes of live data with newBytes, marking
// oldBytes as dead in place.
func (r *PiggybackRepacker) RecordOverwrite(slot int32, oldBytes, newBytes uint32) error {
	if !r.validSlot(slot) {
		return ErrRepackBounds
	}
	lf := &r.leaves[slot]
	if oldBytes > lf.liveBytes {
		return ErrRepackBounds
	}
	nextLive := uint64(lf.liveBytes) - uint64(oldBytes) + uint64(newBytes)
	nextDead := uint64(lf.deadBytes) + uint64(oldBytes)
	if nextLive > uint64(^uint32(0)) || nextDead > uint64(^uint32(0)) {
		return ErrRepackBounds
	}
	r.totalLive = r.totalLive - uint64(lf.liveBytes) + nextLive
	r.totalDead = r.totalDead - uint64(lf.deadBytes) + nextDead
	lf.liveBytes = uint32(nextLive)
	lf.deadBytes = uint32(nextDead)
	r.syncHeap(slot)
	r.syncUnder(slot)
	return nil
}

// WorstLeaf returns the slot and bloat stats of the highest-bloat leaf, or
// noSlot when no leaf holds dead bytes.
func (r *PiggybackRepacker) WorstLeaf() (slot int32, liveBytes, deadBytes uint32) {
	if len(r.heap) == 0 {
		return noSlot, 0, 0
	}
	s := r.heap[0]
	lf := &r.leaves[s]
	return s, lf.liveBytes, lf.deadBytes
}

// StepRepackInto executes one synchronous, micro-budgeted inline self-healing
// pass piggybacked on flush or checkpoint:
//  1. Pops/repacts highest-bloat leaves from the max-heap while bloat >=
//     MinBloatPct and liveBytes fits within the remaining budgetBytes (zero
//     bytes copied for completely empty dead leaves).
//  2. Coalesces up to MaxCoalescesPerStep adjacent under-filled leaf pairs
//     (< CoalesceFillPct each, combined liveBytes <= targetBytes) within the
//     remaining budgetBytes.
//
// Both callbacks are optional; when nil, accounting updates assume lossless
// compaction of liveBytes and mergedLive = left.liveBytes + right.liveBytes.
// Zero allocations are performed on warm calls.
func (r *PiggybackRepacker) StepRepackInto(
	budgetBytes uint32,
	compact func(leafID uint64) (newLiveBytes uint32, err error),
	coalesce func(leftID, rightID uint64) (mergedLiveBytes uint32, err error),
) (RepackStepStats, error) {
	var st RepackStepStats
	rem := uint64(budgetBytes)

	// Phase 1: worst-first inline leaf repack.
	for len(r.heap) > 0 {
		if r.cfg.MaxLeavesPerStep > 0 && st.LeavesRepacked >= r.cfg.MaxLeavesPerStep {
			break
		}
		slot := r.heap[0]
		lf := &r.leaves[slot]
		if lf.deadBytes == 0 {
			r.heapRemove(slot)
			continue
		}
		// Empty dead leaf: reclaim metadata instantly at zero copy cost.
		if lf.liveBytes == 0 {
			reclaimed := uint64(lf.deadBytes)
			r.removeLeaf(slot)
			st.LeavesDropped++
			st.BytesReclaimed += reclaimed
			continue
		}
		total := uint64(lf.liveBytes) + uint64(lf.deadBytes)
		if uint64(lf.deadBytes)*100 < total*uint64(r.cfg.MinBloatPct) {
			break
		}
		cost := uint64(lf.liveBytes)
		if cost > rem {
			break
		}
		newLive := lf.liveBytes
		if compact != nil {
			var err error
			newLive, err = compact(lf.id)
			if err != nil {
				return st, err
			}
		}
		reclaimed := uint64(lf.deadBytes)
		r.totalLive = r.totalLive - uint64(lf.liveBytes) + uint64(newLive)
		r.totalDead -= reclaimed
		lf.liveBytes = newLive
		lf.deadBytes = 0
		r.syncHeap(slot)
		r.syncUnder(slot)
		rem -= cost
		st.LeavesRepacked++
		st.BytesCopied += cost
		st.BytesReclaimed += reclaimed
	}

	// Phase 2: coalesce adjacent under-filled leaf pairs (< CoalesceFillPct).
	for st.PairsCoalesced < r.cfg.MaxCoalescesPerStep && len(r.underList) > 0 {
		left, right, ok := r.findUnderfilledPair(rem)
		if !ok {
			break
		}
		ll := &r.leaves[left]
		rl := &r.leaves[right]
		cost := uint64(ll.liveBytes) + uint64(rl.liveBytes)
		mergedLive := uint32(cost)
		if coalesce != nil {
			var err error
			mergedLive, err = coalesce(ll.id, rl.id)
			if err != nil {
				return st, err
			}
		}
		reclaimed := uint64(ll.deadBytes) + uint64(rl.deadBytes)
		r.totalLive = r.totalLive - uint64(ll.liveBytes) - uint64(rl.liveBytes) + uint64(mergedLive)
		r.totalDead -= reclaimed
		ll.liveBytes = mergedLive
		ll.deadBytes = 0
		r.unlinkAndFree(right)
		r.syncHeap(left)
		r.syncUnder(left)
		rem -= cost
		st.PairsCoalesced++
		st.BytesCopied += cost
		st.BytesReclaimed += reclaimed
	}
	return st, nil
}

func (r *PiggybackRepacker) findUnderfilledPair(budget uint64) (int32, int32, bool) {
	// Scan from the front of the under-filled list; entries are kept in O(1)
	// via swap-remove so steady-state scans stop on the first eligible neighbor.
	for _, slot := range r.underList {
		lf := &r.leaves[slot]
		if !lf.alive {
			continue
		}
		if nxt := lf.next; nxt != noSlot {
			rf := &r.leaves[nxt]
			if rf.alive && r.isUnderfilled(rf) {
				combined := uint64(lf.liveBytes) + uint64(rf.liveBytes)
				if combined <= uint64(lf.targetBytes) && combined <= budget {
					return slot, nxt, true
				}
			}
		}
		if prv := lf.prev; prv != noSlot {
			pf := &r.leaves[prv]
			if pf.alive && r.isUnderfilled(pf) {
				combined := uint64(pf.liveBytes) + uint64(lf.liveBytes)
				if combined <= uint64(pf.targetBytes) && combined <= budget {
					return prv, slot, true
				}
			}
		}
	}
	return noSlot, noSlot, false
}

// MarshalAppend encodes the live leaf accounting table in canonical VPR1
// binary format protected by Castagnoli CRC32C.
func (r *PiggybackRepacker) MarshalAppend(dst []byte) ([]byte, error) {
	if r == nil {
		return dst, ErrRepackCorrupt
	}
	start := len(dst)
	total := vprHeaderLen + r.liveCount*vprLeafRecLen + vprTrailerLen
	dst = slices.Grow(dst, total)[:start+total]
	buf := dst[start:]
	buf[0], buf[1], buf[2], buf[3] = vprMagic0, vprMagic1, vprMagic2, vprMagic3
	buf[4] = vprVersion
	buf[5] = byte(r.cfg.MinBloatPct)
	buf[6] = byte(r.cfg.CoalesceFillPct)
	buf[7] = 0
	binary.LittleEndian.PutUint64(buf[8:16], r.totalLive)
	binary.LittleEndian.PutUint32(buf[16:20], uint32(r.liveCount))
	binary.LittleEndian.PutUint32(buf[20:24], 0)

	pos := vprHeaderLen
	for slot := r.head; slot != noSlot; slot = r.leaves[slot].next {
		lf := &r.leaves[slot]
		binary.LittleEndian.PutUint64(buf[pos:pos+8], lf.id)
		binary.LittleEndian.PutUint32(buf[pos+8:pos+12], lf.targetBytes)
		binary.LittleEndian.PutUint32(buf[pos+12:pos+16], lf.liveBytes)
		binary.LittleEndian.PutUint32(buf[pos+16:pos+20], lf.deadBytes)
		pos += vprLeafRecLen
	}
	if pos != len(buf)-vprTrailerLen {
		return dst[:start], ErrRepackCorrupt
	}
	crc := crc32.Checksum(buf[:pos], vprCRCTable)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], crc)
	return dst, nil
}

// UnmarshalRepackerInto decodes and verifies a VPR1 frame into dst, reusing
// existing capacity (0 allocs warm). Fails closed on any corruption.
func UnmarshalRepackerInto(src []byte, dst *PiggybackRepacker) error {
	if dst == nil || len(src) < vprHeaderLen+vprTrailerLen {
		return ErrRepackCorrupt
	}
	if src[0] != vprMagic0 || src[1] != vprMagic1 || src[2] != vprMagic2 || src[3] != vprMagic3 {
		return ErrRepackCorrupt
	}
	if src[4] != vprVersion || src[7] != 0 {
		return ErrRepackCorrupt
	}
	crcOff := len(src) - vprTrailerLen
	if crc32.Checksum(src[:crcOff], vprCRCTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		return ErrRepackCorrupt
	}
	wantLive := binary.LittleEndian.Uint64(src[8:16])
	count := uint64(binary.LittleEndian.Uint32(src[16:20]))
	if binary.LittleEndian.Uint32(src[20:24]) != 0 {
		return ErrRepackCorrupt
	}
	if uint64(vprHeaderLen)+count*vprLeafRecLen+vprTrailerLen != uint64(len(src)) {
		return ErrRepackCorrupt
	}
	dst.cfg = RepackConfig{
		MinBloatPct:     uint32(src[5]),
		CoalesceFillPct: uint32(src[6]),
	}.normalized()
	dst.Reset()
	pos := vprHeaderLen
	for range int(count) {
		id := binary.LittleEndian.Uint64(src[pos : pos+8])
		target := binary.LittleEndian.Uint32(src[pos+8 : pos+12])
		live := binary.LittleEndian.Uint32(src[pos+12 : pos+16])
		dead := binary.LittleEndian.Uint32(src[pos+16 : pos+20])
		pos += vprLeafRecLen
		if target == 0 {
			return ErrRepackCorrupt
		}
		if _, err := dst.AddLeaf(id, target, live, dead); err != nil {
			return ErrRepackCorrupt
		}
	}
	if dst.totalLive != wantLive {
		return ErrRepackCorrupt
	}
	return nil
}

// GatherCompactMaskInto compacts surviving elements of src selected by set bits
// in liveWords into dst[:0], copying contiguous 64-element runs directly.
func GatherCompactMaskInto[T any](src []T, liveWords []uint64, dst []T) []T {
	out := dst[:0]
	n := len(src)
	for w, word := range liveWords {
		base := w << 6
		if base >= n {
			break
		}
		if word == ^uint64(0) {
			end := min(base+64, n)
			out = append(out, src[base:end]...)
			continue
		}
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			idx := base + bit
			if idx < n {
				out = append(out, src[idx])
			}
			word &= word - 1
		}
	}
	return out
}

func (r *PiggybackRepacker) validSlot(slot int32) bool {
	return slot >= 0 && int(slot) < len(r.leaves) && r.leaves[slot].alive
}

func (r *PiggybackRepacker) isUnderfilled(lf *repackLeaf) bool {
	return uint64(lf.liveBytes)*100 < uint64(lf.targetBytes)*uint64(r.cfg.CoalesceFillPct)
}

func (r *PiggybackRepacker) removeLeaf(slot int32) {
	lf := &r.leaves[slot]
	r.totalLive -= uint64(lf.liveBytes)
	r.totalDead -= uint64(lf.deadBytes)
	lf.liveBytes = 0
	lf.deadBytes = 0
	r.unlinkAndFree(slot)
}

func (r *PiggybackRepacker) unlinkAndFree(slot int32) {
	r.heapRemove(slot)
	r.underRemove(slot)
	lf := &r.leaves[slot]
	if lf.prev != noSlot {
		r.leaves[lf.prev].next = lf.next
	} else {
		r.head = lf.next
	}
	if lf.next != noSlot {
		r.leaves[lf.next].prev = lf.prev
	} else {
		r.tail = lf.prev
	}
	lf.prev = noSlot
	lf.next = noSlot
	lf.alive = false
	r.liveCount--
	r.freeList = append(r.freeList, slot)
}

func (r *PiggybackRepacker) syncUnder(slot int32) {
	lf := &r.leaves[slot]
	want := lf.alive && r.isUnderfilled(lf)
	if want && lf.underIdx == noSlot {
		lf.underIdx = int32(len(r.underList))
		r.underList = append(r.underList, slot)
	} else if !want && lf.underIdx != noSlot {
		r.underRemove(slot)
	}
}

func (r *PiggybackRepacker) underRemove(slot int32) {
	idx := r.leaves[slot].underIdx
	if idx == noSlot {
		return
	}
	last := len(r.underList) - 1
	if int(idx) != last {
		moved := r.underList[last]
		r.underList[idx] = moved
		r.leaves[moved].underIdx = idx
	}
	r.underList = r.underList[:last]
	r.leaves[slot].underIdx = noSlot
}

func (r *PiggybackRepacker) higherBloat(aSlot, bSlot int32) bool {
	a := &r.leaves[aSlot]
	b := &r.leaves[bSlot]
	aTot := uint64(a.liveBytes) + uint64(a.deadBytes)
	bTot := uint64(b.liveBytes) + uint64(b.deadBytes)
	// Exact integer cross-multiplication avoids float rounding and division.
	lhs := uint64(a.deadBytes) * bTot
	rhs := uint64(b.deadBytes) * aTot
	if lhs != rhs {
		return lhs > rhs
	}
	if a.deadBytes != b.deadBytes {
		return a.deadBytes > b.deadBytes
	}
	return a.id < b.id
}

func (r *PiggybackRepacker) syncHeap(slot int32) {
	lf := &r.leaves[slot]
	want := lf.alive && lf.deadBytes > 0
	if !want {
		r.heapRemove(slot)
		return
	}
	if lf.heapIdx == noSlot {
		lf.heapIdx = int32(len(r.heap))
		r.heap = append(r.heap, slot)
		r.siftUp(int(lf.heapIdx))
		return
	}
	idx := int(lf.heapIdx)
	if !r.siftUp(idx) {
		r.siftDown(idx)
	}
}

func (r *PiggybackRepacker) heapRemove(slot int32) {
	idx := r.leaves[slot].heapIdx
	if idx == noSlot {
		return
	}
	last := len(r.heap) - 1
	r.leaves[slot].heapIdx = noSlot
	if int(idx) == last {
		r.heap = r.heap[:last]
		return
	}
	moved := r.heap[last]
	r.heap[idx] = moved
	r.leaves[moved].heapIdx = idx
	r.heap = r.heap[:last]
	if !r.siftUp(int(idx)) {
		r.siftDown(int(idx))
	}
}

func (r *PiggybackRepacker) siftUp(i int) bool {
	moved := false
	for i > 0 {
		p := (i - 1) >> 1
		if !r.higherBloat(r.heap[i], r.heap[p]) {
			break
		}
		r.heap[i], r.heap[p] = r.heap[p], r.heap[i]
		r.leaves[r.heap[i]].heapIdx = int32(i)
		r.leaves[r.heap[p]].heapIdx = int32(p)
		i = p
		moved = true
	}
	return moved
}

func (r *PiggybackRepacker) siftDown(i int) {
	n := len(r.heap)
	for {
		best := i
		l := i*2 + 1
		rc := l + 1
		if l < n && r.higherBloat(r.heap[l], r.heap[best]) {
			best = l
		}
		if rc < n && r.higherBloat(r.heap[rc], r.heap[best]) {
			best = rc
		}
		if best == i {
			return
		}
		r.heap[i], r.heap[best] = r.heap[best], r.heap[i]
		r.leaves[r.heap[i]].heapIdx = int32(i)
		r.leaves[r.heap[best]].heapIdx = int32(best)
		i = best
	}
}
