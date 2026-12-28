package storeio

import (
	"fmt"
	"slices"
)

// Restore re-establishes a pending set replayed from the durable free log.
//
// The durable log should already be disjoint, but Restore still verifies that
// boundary before taking ownership: bounded sets use the linear oracle and
// larger sets build the interval index while checking every insertion. This
// avoids a quadratic hundred-thousand-extent replay without trusting corrupt
// free-space metadata. Restoring into a non-empty reclaimer is refused rather
// than merged, because the only caller is the open path and a second call
// would mean the store replayed twice.
func (r *ExtentReclaimer) Restore(extents []FreeExtent) error {
	if r == nil {
		return fmt.Errorf("%w: nil extent reclaimer", ErrInvalidWrite)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	pending := r.activePendingLocked()
	if len(pending) != 0 {
		return fmt.Errorf("%w: reclaimer already holds %d extents", ErrInvalidWrite, len(pending))
	}
	if len(extents) > r.limit {
		return ErrRetiredExtentCapacity
	}
	pendingBytes := uint64(0)
	for _, extent := range extents {
		if extent.Offset == 0 || extent.Length == 0 || extent.RetiredGeneration == 0 ||
			extent.Offset > ^uint64(0)-extent.Length {
			return fmt.Errorf("%w: restored retired extent", ErrInvalidWrite)
		}
		if pendingBytes > ^uint64(0)-extent.Length {
			return fmt.Errorf("%w: restored retired byte count", ErrInvalidWrite)
		}
		pendingBytes += extent.Length
	}
	r.resetPendingLocked()
	if len(extents) <= retiredIntervalIndexThreshold {
		if retiredExtentsOverlap(nil, extents) {
			return fmt.Errorf("%w: restored retired extent overlap", ErrInvalidWrite)
		}
	} else {
		if !r.insertRetiredIntervalsLocked(extents) {
			r.intervals.reset()
			return fmt.Errorf("%w: restored retired extent overlap", ErrInvalidWrite)
		}
		r.indexed = true
	}
	r.pending = append(r.pending, extents...)
	slices.SortStableFunc(r.pending, compareReclamationGeneration)
	r.pendingBytes = pendingBytes
	return nil
}

// ForgetPendingRanges removes every pending extent whose offset lies in one of
// ranges, which are sorted, disjoint, half-open [low, high) pairs, and reports
// how many it removed. The caller has written those extents to a durable page
// that becomes their only holder: reading the page back fences each extent
// again by its own retired generation, exactly as a replay at open does.
// Generation order is preserved; it allocates nothing.
func (r *ExtentReclaimer) ForgetPendingRanges(ranges [][2]uint64) int {
	if r == nil || len(ranges) == 0 {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	pending := r.activePendingLocked()
	kept := pending[:0]
	removed := 0
	for _, extent := range pending {
		at, _ := slices.BinarySearchFunc(ranges, extent.Offset, func(span [2]uint64, offset uint64) int {
			switch {
			case span[1] <= offset:
				return -1
			case span[0] > offset:
				return 1
			default:
				return 0
			}
		})
		if at < len(ranges) && ranges[at][0] <= extent.Offset && extent.Offset < ranges[at][1] {
			r.pendingBytes -= extent.Length
			removed++
			continue
		}
		kept = append(kept, extent)
	}
	if removed == 0 {
		return 0
	}
	clear(pending[len(kept):])
	r.pending = r.pending[:r.pendingHead+len(kept)]
	if len(kept) == 0 {
		r.resetPendingLocked()
		return removed
	}
	if r.indexed {
		r.rebuildRetiredIntervalsLocked()
	}
	return removed
}

// PendingCount reports how many extents are still fenced.
func (r *ExtentReclaimer) PendingCount() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pending) - r.pendingHead
}

// Stats reports bounded retirement pressure.
func (r *ExtentReclaimer) Stats() ExtentReclaimerStats {
	if r == nil {
		return ExtentReclaimerStats{}
	}
	r.mu.Lock()
	pending := r.activePendingLocked()
	stats := ExtentReclaimerStats{
		Capacity: uint64(r.limit), Pending: uint64(len(pending)),
		PendingBytes: r.pendingBytes, RetiredBytes: r.retiredBytes,
	}
	if len(pending) != 0 {
		stats.OldestRetired = pending[0].RetiredGeneration
	}
	r.mu.Unlock()
	return stats
}

func compareReclamationGeneration(a, b FreeExtent) int {
	switch {
	case a.RetiredGeneration < b.RetiredGeneration:
		return -1
	case a.RetiredGeneration > b.RetiredGeneration:
		return 1
	case a.Offset < b.Offset:
		return -1
	case a.Offset > b.Offset:
		return 1
	case a.Length < b.Length:
		return -1
	case a.Length > b.Length:
		return 1
	default:
		return 0
	}
}

func reclamationGenerationOrdered(extents []FreeExtent) bool {
	for i := 1; i < len(extents); i++ {
		if compareReclamationGeneration(extents[i-1], extents[i]) > 0 {
			return false
		}
	}
	return true
}

func (r *ExtentReclaimer) activePendingLocked() []FreeExtent {
	return r.pending[r.pendingHead:]
}

// compactPendingLocked recovers reclaimed prefix capacity only when the next
// append needs it. The common pinned-snapshot query and bounded drain paths
// therefore move no retained entries.
func (r *ExtentReclaimer) compactPendingLocked(appendCount int) {
	if appendCount <= cap(r.pending)-len(r.pending) {
		return
	}
	pending := r.activePendingLocked()
	moved := copy(r.pending, pending)
	clear(r.pending[moved:])
	r.pending = r.pending[:moved]
	r.pendingHead = 0
}

func (r *ExtentReclaimer) resetPendingLocked() {
	clear(r.pending)
	r.pending = r.pending[:0]
	r.pendingHead = 0
	r.pendingBytes = 0
	// Full drains and cancellation remove every interval before reaching this
	// point. Preserve that already-complete O(batch log n) free list instead of
	// rewriting all MaxRetiredExtents nodes merely to represent the same empty
	// tree. Restore calls this only when the active set is already empty.
	if r.intervals.len() != 0 {
		r.intervals.reset()
	}
	r.indexed = false
}

func (r *ExtentReclaimer) insertRetiredIntervalsLocked(
	extents []FreeExtent,
) bool {
	inserted := 0
	for ; inserted < len(extents); inserted++ {
		extent := extents[inserted]
		if !r.intervals.insert(extent.Offset, extent.Length) {
			break
		}
	}
	if inserted == len(extents) {
		return true
	}
	for _, extent := range extents[:inserted] {
		_ = r.intervals.remove(extent.Offset, extent.Length)
	}
	return false
}

func (r *ExtentReclaimer) removeRetiredIntervalsLocked(
	extents []FreeExtent,
) bool {
	if len(extents) == 1 {
		extent := extents[0]
		if r.intervals.remove(extent.Offset, extent.Length) {
			return true
		}
		r.rebuildRetiredIntervalsLocked()
		return false
	}
	for _, extent := range extents {
		if !r.intervals.contains(extent.Offset, extent.Length) {
			r.rebuildRetiredIntervalsLocked()
			return false
		}
	}
	removed := 0
	for ; removed < len(extents); removed++ {
		extent := extents[removed]
		if !r.intervals.remove(extent.Offset, extent.Length) {
			break
		}
	}
	if removed == len(extents) {
		return true
	}
	// Preflight makes this reachable only if an internal invariant failed
	// during removal. Rebuild from the still-unchanged authoritative pending
	// set before exposing the error; this also repairs any nodes mutated by the
	// failed removal rather than assuming only its earlier operands changed.
	r.rebuildRetiredIntervalsLocked()
	return false
}

func (r *ExtentReclaimer) rebuildRetiredIntervalsLocked() {
	r.intervals.reset()
	if !r.insertRetiredIntervalsLocked(r.activePendingLocked()) {
		r.intervals.reset()
	}
}

// retiredExtentsOverlap validates a small incoming batch against the held set
// and against its own earlier entries. Both sets already passed shape and
// overflow validation.
func retiredExtentsOverlap(held, incoming []FreeExtent) bool {
	for rank, extent := range incoming {
		end := extent.Offset + extent.Length
		for _, other := range held {
			if extent.Offset < other.Offset+other.Length &&
				other.Offset < end {
				return true
			}
		}
		for _, other := range incoming[:rank] {
			if extent.Offset < other.Offset+other.Length &&
				other.Offset < end {
				return true
			}
		}
	}
	return false
}
