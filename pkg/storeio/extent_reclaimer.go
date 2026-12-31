package storeio

import (
	"fmt"
	"slices"
	"sync"

	"github.com/thesyncim/vibekit/holepunch"
)

// ExtentReclaimerOptions fixes retained copy-on-write metadata.
type ExtentReclaimerOptions struct {
	MaxRetiredExtents int
	// Epochs optionally adds the direct-read epoch table to the reclamation
	// floor. Nil keeps the lease-only floor for standalone users. When set,
	// no extent is reused while an epoch reader still protects a generation
	// that could reference it, exactly as for lease holders.
	Epochs *ReadEpochs
	// IntervalIndexStorage optionally supplies exact, aligned, pointer-free
	// backing from the table's existing metadata arena. Nil keeps the
	// standalone constructor self-contained. A non-nil slice transfers
	// exclusive mutable ownership to the reclaimer: the caller must retain its
	// backing allocation, but must not read, write, reuse, resize, or release it
	// until the reclaimer can no longer be called.
	IntervalIndexStorage []byte
	// RetiredExtentStorage optionally supplies exact, aligned, pointer-free
	// backing for the generation-ordered pending set. Durable stores put both
	// arenas in one mmap-backed block; nil preserves a self-contained fallback
	// for standalone users. The same exclusive-ownership and lifetime contract
	// as IntervalIndexStorage applies.
	RetiredExtentStorage []byte
}

func (o ExtentReclaimerOptions) normalized() (ExtentReclaimerOptions, error) {
	if o.MaxRetiredExtents == 0 {
		o.MaxRetiredExtents = 1 << 16
	}
	if o.MaxRetiredExtents < 1 || o.MaxRetiredExtents > 1<<24 {
		return ExtentReclaimerOptions{}, fmt.Errorf("%w: maximum retired extents %d", ErrInvalidWrite, o.MaxRetiredExtents)
	}
	required := RetiredIntervalIndexStorageBytes(o.MaxRetiredExtents)
	if o.IntervalIndexStorage != nil && len(o.IntervalIndexStorage) < required {
		return ExtentReclaimerOptions{}, fmt.Errorf(
			"%w: retired interval index storage has %d bytes, need %d",
			ErrInvalidWrite, len(o.IntervalIndexStorage), required,
		)
	}
	required = RetiredExtentStorageBytes(o.MaxRetiredExtents)
	if o.RetiredExtentStorage != nil && len(o.RetiredExtentStorage) < required {
		return ExtentReclaimerOptions{}, fmt.Errorf(
			"%w: retired extent storage has %d bytes, need %d",
			ErrInvalidWrite, len(o.RetiredExtentStorage), required,
		)
	}
	return o, nil
}

// ExtentReclaimerStats accounts for extents waiting on snapshots or the
// alternate recovery root.
type ExtentReclaimerStats struct {
	Capacity      uint64
	Pending       uint64
	PendingBytes  uint64
	OldestRetired uint64
	// RetiredBytes is the monotonic total of bytes ever retired. Its growth
	// between two points is the copy-on-write space superseded in between.
	RetiredBytes uint64
}

// Small pending sets are cheaper to validate with one contiguous scan than by
// maintaining a pointer-chasing tree. The index is built once when pressure
// crosses this bound and retained until the set drains completely.
const retiredIntervalIndexThreshold = 256

// ExtentReclaimer retains a fixed number of retired extents. The serialized
// Store writer calls Retire and Reclaim; readers only touch GenerationLeases.
type ExtentReclaimer struct {
	mu           sync.Mutex
	leases       *GenerationLeases
	epochs       *ReadEpochs
	pending      []FreeExtent
	pendingHead  int
	pendingBytes uint64
	retiredBytes uint64
	limit        int
	intervals    retiredIntervalIndex
	indexed      bool
}

// NewExtentReclaimer creates bounded retirement tracking over leases.
//
// With nil external arenas, the standalone fallback owns two pointer-free Go
// arrays totaling exactly 48 bytes per configured extent (24 bytes for
// generation order and 24 bytes for physical interval order), plus the small
// reclaimer object. Supplying arenas moves both arrays out of the Go heap but
// transfers their exclusive mutable ownership for the reclaimer's full
// lifetime as documented by ExtentReclaimerOptions.
func NewExtentReclaimer(leases *GenerationLeases, options ExtentReclaimerOptions) (*ExtentReclaimer, error) {
	if leases == nil {
		return nil, fmt.Errorf("%w: nil generation leases", ErrInvalidWrite)
	}
	normalized, err := options.normalized()
	if err != nil {
		return nil, err
	}
	if normalized.IntervalIndexStorage != nil &&
		normalized.RetiredExtentStorage != nil &&
		fixedStorageRangesOverlap(
			normalized.IntervalIndexStorage,
			RetiredIntervalIndexStorageBytes(normalized.MaxRetiredExtents),
			normalized.RetiredExtentStorage,
			RetiredExtentStorageBytes(normalized.MaxRetiredExtents),
		) {
		return nil, fmt.Errorf(
			"%w: retired metadata storage overlaps",
			ErrInvalidWrite,
		)
	}
	var intervals retiredIntervalIndex
	if normalized.IntervalIndexStorage == nil {
		intervals = newRetiredIntervalIndex(normalized.MaxRetiredExtents)
	} else {
		var ok bool
		intervals, ok = newRetiredIntervalIndexIn(
			normalized.MaxRetiredExtents,
			normalized.IntervalIndexStorage,
		)
		if !ok {
			return nil, fmt.Errorf(
				"%w: retired interval index storage alignment",
				ErrInvalidWrite,
			)
		}
	}
	var pending []FreeExtent
	if normalized.RetiredExtentStorage == nil {
		pending = make([]FreeExtent, 0, normalized.MaxRetiredExtents)
	} else {
		var ok bool
		pending, ok = newRetiredExtentArenaIn(
			normalized.MaxRetiredExtents,
			normalized.RetiredExtentStorage,
		)
		if !ok {
			return nil, fmt.Errorf(
				"%w: retired extent storage alignment",
				ErrInvalidWrite,
			)
		}
	}
	return &ExtentReclaimer{
		leases: leases, epochs: normalized.Epochs, pending: pending,
		limit:     normalized.MaxRetiredExtents,
		intervals: intervals,
	}, nil
}

// Retire records an extent made unreachable by the next root. Overlap with an
// already-pending extent is rejected before publication.
func (r *ExtentReclaimer) Retire(extent FreeExtent) error {
	return r.RetireBatch([]FreeExtent{extent})
}

// RetireBatch atomically reserves retirement metadata for a publication. No
// extent is recorded if capacity, shape, or overlap validation fails.
func (r *ExtentReclaimer) RetireBatch(extents []FreeExtent) error {
	return r.retireBatch(extents, true)
}

// ReturnBatch restores extents previously popped by AppendReusable without
// double-counting them in retiredBytes.
func (r *ExtentReclaimer) ReturnBatch(extents []FreeExtent) error {
	return r.retireBatch(extents, false)
}

func (r *ExtentReclaimer) retireBatch(extents []FreeExtent, countRetired bool) error {
	if r == nil {
		return fmt.Errorf("%w: nil extent reclaimer", ErrInvalidWrite)
	}
	if len(extents) == 0 {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	pending := r.activePendingLocked()
	if len(extents) > r.limit-len(pending) {
		return ErrRetiredExtentCapacity
	}
	if !r.indexed && len(pending) == 0 && len(extents) == 1 {
		extent := extents[0]
		if !validRetiredExtent(extent) {
			return fmt.Errorf("%w: retired extent", ErrInvalidWrite)
		}
		if r.pendingBytes > ^uint64(0)-extent.Length {
			return fmt.Errorf("%w: retired byte count", ErrInvalidWrite)
		}
		r.compactPendingLocked(1)
		r.pending = append(r.pending, extent)
		r.pendingBytes += extent.Length
		if countRetired {
			r.retiredBytes += extent.Length
		}
		return nil
	}
	if r.indexed && r.intervals.len() != len(pending) ||
		!r.indexed && r.intervals.len() != 0 {
		return fmt.Errorf("%w: retired interval index", ErrInvalidWrite)
	}
	addedBytes := uint64(0)
	for _, extent := range extents {
		if !validRetiredExtent(extent) {
			return fmt.Errorf("%w: retired extent", ErrInvalidWrite)
		}
		if addedBytes > ^uint64(0)-extent.Length {
			return fmt.Errorf("%w: retired byte count", ErrInvalidWrite)
		}
		addedBytes += extent.Length
	}
	if r.pendingBytes > ^uint64(0)-addedBytes {
		return fmt.Errorf("%w: retired byte count", ErrInvalidWrite)
	}
	nextCount := len(pending) + len(extents)
	switch {
	case r.indexed:
		if !r.insertRetiredIntervalsLocked(extents) {
			return fmt.Errorf("%w: overlapping retired extent", ErrInvalidWrite)
		}
	case nextCount <= retiredIntervalIndexThreshold:
		if retiredExtentsOverlap(pending, extents) {
			return fmt.Errorf("%w: overlapping retired extent", ErrInvalidWrite)
		}
	default:
		if !r.insertRetiredIntervalsLocked(pending) ||
			!r.insertRetiredIntervalsLocked(extents) {
			r.intervals.reset()
			return fmt.Errorf("%w: overlapping retired extent", ErrInvalidWrite)
		}
		r.indexed = true
	}
	r.compactPendingLocked(len(extents))
	start := len(r.pending)
	r.pending = append(r.pending, extents...)
	r.pendingBytes += addedBytes
	if countRetired {
		r.retiredBytes += addedBytes
	}
	added := r.pending[start:]
	if len(added) > 1 && !reclamationGenerationOrdered(added) {
		slices.SortStableFunc(added, compareReclamationGeneration)
	}
	if start != 0 &&
		compareReclamationGeneration(
			r.pending[start-1], r.pending[start],
		) > 0 {
		// A bounded reclamation batch may be returned after a fold-budget trim.
		// That rare path can insert an older generation behind still-fenced
		// generations. Restore ordering here; ordinary serialized retirements
		// append in O(batch) time.
		slices.SortStableFunc(
			r.activePendingLocked(), compareReclamationGeneration,
		)
	}
	return nil
}

// CancelRetiredGeneration rolls back an unpublished serialized-writer
// reservation. The generation must occupy the complete pending tail.
func (r *ExtentReclaimer) CancelRetiredGeneration(generation uint64) error {
	if r == nil || generation == 0 {
		return fmt.Errorf("%w: retired generation", ErrInvalidWrite)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	pending := r.activePendingLocked()
	first := len(r.pending)
	for first > r.pendingHead && r.pending[first-1].RetiredGeneration == generation {
		first--
	}
	if first == len(r.pending) {
		pending := r.activePendingLocked()
		low, high := 0, len(pending)
		for low < high {
			middle := int(uint(low+high) >> 1)
			if pending[middle].RetiredGeneration < generation {
				low = middle + 1
			} else {
				high = middle
			}
		}
		if low < len(pending) &&
			pending[low].RetiredGeneration == generation {
			return fmt.Errorf("%w: non-tail retired generation", ErrInvalidWrite)
		}
		return nil
	}
	if r.indexed {
		cancelled := r.pending[first:]
		if !r.removeRetiredIntervalsLocked(cancelled) {
			return fmt.Errorf("%w: retired interval index", ErrInvalidWrite)
		}
	}
	for _, extent := range r.pending[first:] {
		r.pendingBytes -= extent.Length
	}
	clear(r.pending[first:])
	r.pending = r.pending[:first]
	if len(pending) == first-r.pendingHead {
		return nil
	}
	if first == r.pendingHead {
		r.resetPendingLocked()
	}
	return nil
}

// ExtractRetiredExact transfers exact pending retirements into dst without
// applying the ordinary reader/recovery generation floor. It is the narrow
// handoff for a stronger external proof: the manual committer has omitted the
// matching copy-on-write page from every possible checkpoint after a
// reader-fenced publication made it unreachable.
//
// Candidates that are malformed, duplicated, absent, or do not fit dst are
// ignored. Interval-index inconsistency fails closed and transfers nothing.
// This method allocates nothing and preserves pending generation order.
func (r *ExtentReclaimer) ExtractRetiredExact(
	dst []FreeExtent,
	candidates []FreeExtent,
) []FreeExtent {
	if r == nil || len(candidates) == 0 || len(dst) == cap(dst) {
		return dst
	}
	base := len(dst)
	r.mu.Lock()
	pending := r.activePendingLocked()
	for _, candidate := range candidates {
		if len(dst) == cap(dst) {
			break
		}
		if !validRetiredExtent(candidate) {
			continue
		}
		duplicate := false
		for _, chosen := range dst[base:] {
			if chosen == candidate {
				duplicate = true
				break
			}
		}
		if duplicate {
			continue
		}
		at, found := slices.BinarySearchFunc(
			pending, candidate, compareReclamationGeneration,
		)
		if found && pending[at] == candidate {
			dst = append(dst, candidate)
		}
	}
	extracted := dst[base:]
	if len(extracted) == 0 {
		r.mu.Unlock()
		return dst
	}
	slices.SortFunc(extracted, compareReclamationGeneration)
	if r.indexed && !r.removeRetiredIntervalsLocked(extracted) {
		r.mu.Unlock()
		clear(dst[base:])
		return dst[:base]
	}
	kept := pending[:0]
	extractedAt := 0
	for _, extent := range pending {
		if extractedAt < len(extracted) &&
			extent == extracted[extractedAt] {
			r.pendingBytes -= extent.Length
			extractedAt++
			continue
		}
		kept = append(kept, extent)
	}
	clear(pending[len(kept):])
	r.pending = r.pending[:r.pendingHead+len(kept)]
	if len(kept) == 0 {
		r.resetPendingLocked()
	}
	r.mu.Unlock()
	return dst
}

func validRetiredExtent(extent FreeExtent) bool {
	return extent.Offset != 0 && extent.Length != 0 &&
		extent.RetiredGeneration != 0 &&
		extent.Offset <= ^uint64(0)-extent.Length
}

func (r *ExtentReclaimer) eligiblePendingLocked(floor uint64) ([]FreeExtent, int) {
	pending := r.activePendingLocked()
	eligible := len(pending)
	if eligible == 0 || pending[eligible-1].RetiredGeneration < floor {
		return pending, eligible
	}
	if pending[0].RetiredGeneration >= floor {
		return pending, 0
	}
	low, high := 0, eligible
	for low < high {
		middle := int(uint(low+high) >> 1)
		if pending[middle].RetiredGeneration < floor {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return pending, low
}

// AppendReusable appends and removes extents whose retired generation is
// older than both every active reader and oldestRecoveryGeneration. dst lets
// the serialized allocator reuse its own scratch without allocation.
//
// limit caps how many extents are moved, because dst is backed by a fixed
// off-heap arena that must never be reallocated onto the Go heap. Extents past
// the limit stay pending and are offered again at the next call, so a caller
// with no room left reclaims nothing rather than losing anything. A
// non-positive limit moves nothing.
//
// Taking a limit is what lets the caller stop declining the whole batch when
// its arena is nearly full. Refusing to reclaim anything is not a smaller
// version of reclaiming: this is the only drain of the pending set, so a
// caller that declines stops the one process that would create the room it is
// waiting for, and the pending set then grows to its own capacity and fails
// every subsequent retirement.
func (r *ExtentReclaimer) AppendReusable(
	dst []FreeExtent,
	currentGeneration, oldestRecoveryGeneration uint64,
	limit int,
) ([]FreeExtent, error) {
	if r == nil || limit <= 0 || len(dst) == cap(dst) {
		return dst, nil
	}
	readerFloor := r.leases.Minimum(currentGeneration)
	// Epoch readers publish before re-validating the visible state, so any
	// reader this scan misses observed a root at least as new as the one whose
	// retirements are being drained; see the ReadEpochs reclaim protocol.
	floor := min(
		readerFloor,
		r.epochs.Minimum(currentGeneration),
		oldestRecoveryGeneration,
	)
	r.mu.Lock()
	pending, eligible := r.eligiblePendingLocked(floor)
	moved := min(eligible, limit, cap(dst)-len(dst))
	if moved == 0 {
		r.mu.Unlock()
		return dst, nil
	}
	if r.indexed {
		reclaimed := pending[:moved]
		if !r.removeRetiredIntervalsLocked(reclaimed) {
			r.mu.Unlock()
			return dst, fmt.Errorf(
				"%w: retired interval index", ErrInvalidWrite,
			)
		}
	}
	dst = append(dst, pending[:moved]...)
	switch {
	case moved == len(pending):
		r.resetPendingLocked()
	default:
		for _, extent := range pending[:moved] {
			r.pendingBytes -= extent.Length
		}
		clear(pending[:moved])
		r.pendingHead += moved
	}
	r.mu.Unlock()
	return dst, nil
}

// AppendPunchable copies, without removing, the generation-ordered prefix of
// pending retirements that no active reader, physically durable root, or
// fallback root can still address. It is the storage-release counterpart of
// AppendReusable and deliberately derives the identical three-way generation
// floor. This means a pinned historical reader narrows the copied prefix rather
// than disabling physical reclamation of older-safe extents.
//
// The method deliberately does not mutate pending, pendingBytes, or the
// interval index. Hole punching changes filesystem allocation only; allocator
// and free-log authority continue to move exclusively through AppendReusable
// and the ordinary commit path. A non-positive limit or full destination is a
// bounded no-op.
func (r *ExtentReclaimer) AppendPunchable(
	dst []FreeExtent,
	currentGeneration, oldestRecoveryGeneration uint64,
	limit int,
) []FreeExtent {
	dst, _, _ = r.AppendPunchableAfter(
		dst, currentGeneration, oldestRecoveryGeneration,
		PunchableExtentCursor{}, limit,
	)
	return dst
}

// PunchableExtentCursor is fixed-size, process-local progress through pending
// retirements. Its zero value starts before every valid extent. Callers should
// retain the returned value unchanged; its fields are deliberately private so
// only an extent actually copied by AppendPunchableAfter can advance it.
//
// The cursor identifies the last copied (retired generation, offset, length),
// rather than an array index. Removing or compacting the pending head therefore
// cannot skip work, while re-retiring the same physical range at a newer
// generation naturally places it after the cursor.
type PunchableExtentCursor = holepunch.Cursor

// AppendPunchableAfter copies a bounded, non-circular window from the
// generation-ordered punchable prefix. It starts strictly after cursor and
// returns the last copied identity as next. done reports that no extent in the
// currently punchable prefix remains after next; next is intentionally
// preserved at the end so retirements appended at a higher generation become
// visible to a later call without revisiting older extents.
//
// Reader, direct-read epoch, and recovery-root safety use exactly the same
// strict generation floor as AppendReusable. The method does not remove or
// otherwise mutate allocator authority. A non-positive limit or full
// destination makes no progress and conservatively reports done=false.
func (r *ExtentReclaimer) AppendPunchableAfter(
	dst []FreeExtent,
	currentGeneration, oldestRecoveryGeneration uint64,
	cursor PunchableExtentCursor,
	limit int,
) ([]FreeExtent, PunchableExtentCursor, bool) {
	if r == nil || currentGeneration == 0 || oldestRecoveryGeneration == 0 {
		return dst, cursor, true
	}
	if limit <= 0 || len(dst) == cap(dst) {
		return dst, cursor, false
	}
	readerFloor := r.leases.Minimum(currentGeneration)
	// Match AppendReusable's publication protocol exactly. A direct reader that
	// this minimum scan misses must revalidate against a state at least as new as
	// the publication whose retirements are under consideration.
	floor := min(
		readerFloor,
		r.epochs.Minimum(currentGeneration),
		oldestRecoveryGeneration,
	)
	r.mu.Lock()
	pending, eligible := r.eligiblePendingLocked(floor)
	// Find the first identity strictly greater than the last copied extent. The
	// complete tuple is important when a future format permits more than one
	// physical shape at the same generation and offset.
	low, high := 0, eligible
	for low < high {
		middle := int(uint(low+high) >> 1)
		if compareReclamationGeneration(pending[middle], cursor.After) <= 0 {
			low = middle + 1
		} else {
			high = middle
		}
	}
	at := low
	copied := min(eligible-at, limit, cap(dst)-len(dst))
	if copied != 0 {
		dst = append(dst, pending[at:at+copied]...)
		cursor.After = pending[at+copied-1]
	}
	done := at+copied == eligible
	r.mu.Unlock()
	return dst, cursor, done
}

// AppendPending copies the extents still waiting on a reader or the alternate
// recovery root in nondecreasing retirement-generation and physical-offset
// order. Consumers that merge the result with a set ordered only by physical
// offset must still sort it by offset first. The durable free log carries them
// alongside the
// reusable set — they are free space, merely fenced — so a fold needs them to
// write a complete image, and dropping them from that image is what used to
// lose them at every restart.
func (r *ExtentReclaimer) AppendPending(dst []FreeExtent) []FreeExtent {
	if r == nil {
		return dst
	}
	r.mu.Lock()
	dst = append(dst, r.activePendingLocked()...)
	r.mu.Unlock()
	return dst
}
