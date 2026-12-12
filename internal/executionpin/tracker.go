package executionpin

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
)

var (
	// ErrLeaseTableFull is returned when LeaseTracker has reached its bounded
	// active lease capacity.
	ErrLeaseTableFull = errors.New("executionpin: active lease tracker capacity exceeded")
	// ErrLeaseAlreadyHeld is returned when a PinID already has an active lease
	// tracked locally.
	ErrLeaseAlreadyHeld = errors.New("executionpin: pin lease already held")
	// ErrLeaseNotFound is returned when renewing a handle that has already been
	// released, reaped, or superseded.
	ErrLeaseNotFound = errors.New("executionpin: pin lease not found or superseded")
)

// LeaseHandle is an allocation-free generation-stamped handle returned by
// LeaseTracker.Acquire. Passing a stale handle after release or expiry reap is
// safely ignored without affecting a newer incarnation of the same PinID.
type LeaseHandle struct {
	PinID      PinID
	slot       uint32
	generation uint64
}

// Valid reports whether handle refers to an acquired lease slot.
func (h LeaseHandle) Valid() bool { return h.generation != 0 }

// LeaseTrackerMetrics is a detached diagnostic snapshot of local pin lease
// lifecycle health and leak-defense activity.
type LeaseTrackerMetrics struct {
	Active           int64
	Capacity         int
	Acquired         uint64
	Renewed          uint64
	Released         uint64
	ExpiredReaped    uint64
	PanicCleaned     uint64
	CanceledCleaned  uint64
	CapacityRejected uint64
	StaleReleases    uint64
}

type slotState uint8

const (
	slotEmpty slotState = iota
	slotOccupied
	slotTombstone
)

type leaseEntry struct {
	state      slotState
	pinID      PinID
	controller ID
	epoch      uint64
	expiry     uint64
	generation uint64
}

// LeaseTracker is a fixed-capacity, open-addressed local active-pin lease
// registry designed to prevent leaked execution pins on canceled contexts,
// panicking callers, or stalled controllers.
//
// Steady-state Acquire, Renew, Release, and ReapExpired perform zero heap
// allocations (0 B/op, 0 allocs/op).
type LeaseTracker struct {
	mu      sync.Mutex
	entries []leaseEntry
	mask    uint32
	maxLoad int
	active  int
	used    int // occupied + tombstones
	nextGen uint64

	// Atomic diagnostic counters (lock-free Metrics snapshot).
	activeCount      atomic.Int64
	acquired         atomic.Uint64
	renewed          atomic.Uint64
	released         atomic.Uint64
	expiredReaped    atomic.Uint64
	panicCleaned     atomic.Uint64
	canceledCleaned  atomic.Uint64
	capacityRejected atomic.Uint64
	staleReleases    atomic.Uint64
}

// NewLeaseTracker allocates a fixed open-addressed table sized for up to
// maxActive concurrent active leases (at least 16) at <=50% load factor so
// lookup, insert, renew, release, and reaping perform zero steady-state
// allocations.
func NewLeaseTracker(maxActive int) *LeaseTracker {
	if maxActive < 16 {
		maxActive = 16
	}
	tableCap := 32
	for tableCap < maxActive*2 {
		tableCap <<= 1
	}
	return &LeaseTracker{
		entries: make([]leaseEntry, tableCap),
		mask:    uint32(tableCap - 1),
		maxLoad: maxActive,
	}
}

func pinSlotHash(pin PinID) uint32 {
	// PinID is a SHA-256 digest, so its leading 64 bits are uniformly distributed.
	h := binary.LittleEndian.Uint64(pin[:8]) ^ binary.LittleEndian.Uint64(pin[8:16])
	return uint32(h ^ (h >> 32))
}

func (t *LeaseTracker) findSlotLocked(pin PinID) (idx uint32, found bool, insertIdx uint32) {
	start := pinSlotHash(pin) & t.mask
	firstTomb := ^uint32(0)
	for step := uint32(0); step <= t.mask; step++ {
		i := (start + step) & t.mask
		e := &t.entries[i]
		switch e.state {
		case slotEmpty:
			if firstTomb != ^uint32(0) {
				return i, false, firstTomb
			}
			return i, false, i
		case slotTombstone:
			if firstTomb == ^uint32(0) {
				firstTomb = i
			}
		case slotOccupied:
			if e.pinID == pin {
				return i, true, i
			}
		}
	}
	return 0, false, firstTomb
}

// compactLocked clears tombstones in-place when dead slots accumulate, using
// a zero-allocation Robin-Hood / cyclic reinsertion pass only when tombstones
// exceed a quarter of the table.
func (t *LeaseTracker) compactLocked() {
	n := len(t.entries)
	// First convert tombstones to empty, then re-probe occupied slots to
	// restore probe chains. Since maxLoad <= n/2, we can relocate in-place.
	for i := range n {
		if t.entries[i].state == slotTombstone {
			t.entries[i].state = slotEmpty
		}
	}
	// Re-insert any displaced occupied entry closer to its home slot. Every move
	// strictly reduces total probe distance, so the loop always converges and
	// guarantees intact probe chains after clearing tombstones.
	for moved := true; moved; {
		moved = false
		for i := range n {
			if t.entries[i].state != slotOccupied {
				continue
			}
			entry := t.entries[i]
			t.entries[i] = leaseEntry{}
			start := pinSlotHash(entry.pinID) & t.mask
			for step := uint32(0); step <= t.mask; step++ {
				dst := (start + step) & t.mask
				if t.entries[dst].state == slotEmpty {
					t.entries[dst] = entry
					if int(dst) != i {
						moved = true
					}
					break
				}
			}
		}
	}
	t.used = t.active
}

// Acquire registers an active execution pin lease and returns a value handle.
// It allocates nothing.
func (t *LeaseTracker) Acquire(pin PinID, controller ID, epoch, expiry uint64) (LeaseHandle, error) {
	if t == nil || pin == (PinID{}) || controller == (ID{}) || epoch == 0 || expiry == 0 {
		return LeaseHandle{}, ErrCorrupt
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.active >= t.maxLoad {
		t.capacityRejected.Add(1)
		return LeaseHandle{}, ErrLeaseTableFull
	}
	if t.used >= len(t.entries)*3/4 {
		t.compactLocked()
	}
	_, found, insertIdx := t.findSlotLocked(pin)
	if found {
		return LeaseHandle{}, ErrLeaseAlreadyHeld
	}
	if insertIdx == ^uint32(0) {
		t.compactLocked()
		_, found, insertIdx = t.findSlotLocked(pin)
		if found {
			return LeaseHandle{}, ErrLeaseAlreadyHeld
		}
		if insertIdx == ^uint32(0) {
			t.capacityRejected.Add(1)
			return LeaseHandle{}, ErrLeaseTableFull
		}
	}
	t.nextGen++
	if t.nextGen == 0 {
		t.nextGen = 1
	}
	wasEmpty := t.entries[insertIdx].state == slotEmpty
	t.entries[insertIdx] = leaseEntry{
		state:      slotOccupied,
		pinID:      pin,
		controller: controller,
		epoch:      epoch,
		expiry:     expiry,
		generation: t.nextGen,
	}
	t.active++
	if wasEmpty {
		t.used++
	}
	t.activeCount.Add(1)
	t.acquired.Add(1)
	return LeaseHandle{PinID: pin, slot: insertIdx, generation: t.nextGen}, nil
}

// Renew extends the expiry of a live lease identified by handle.
func (t *LeaseTracker) Renew(handle LeaseHandle, newExpiry uint64) error {
	if t == nil || !handle.Valid() || newExpiry == 0 {
		return ErrCorrupt
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	idx, ok := t.locateHandleLocked(handle)
	if !ok {
		return ErrLeaseNotFound
	}
	if newExpiry <= t.entries[idx].expiry {
		return ErrCorrupt
	}
	t.entries[idx].expiry = newExpiry
	t.renewed.Add(1)
	return nil
}

// Release releases a tracked lease handle. Release is idempotent and
// generation-checked so stale or double releases never remove a newer lease.
func (t *LeaseTracker) Release(handle LeaseHandle) bool {
	if t == nil || !handle.Valid() {
		return false
	}
	t.mu.Lock()
	idx, ok := t.locateHandleLocked(handle)
	if !ok {
		t.mu.Unlock()
		t.staleReleases.Add(1)
		return false
	}
	t.entries[idx] = leaseEntry{state: slotTombstone}
	t.active--
	t.activeCount.Add(-1)
	t.released.Add(1)
	t.mu.Unlock()
	return true
}

func (t *LeaseTracker) locateHandleLocked(handle LeaseHandle) (uint32, bool) {
	if handle.slot <= t.mask {
		e := &t.entries[handle.slot]
		if e.state == slotOccupied && e.generation == handle.generation && e.pinID == handle.PinID {
			return handle.slot, true
		}
	}
	// Slot may have moved during in-place compaction; fall back to lookup.
	idx, found, _ := t.findSlotLocked(handle.PinID)
	if found && t.entries[idx].generation == handle.generation {
		return idx, true
	}
	return 0, false
}

// WithScopedLease acquires a lease, runs fn, and guarantees leak-free release
// on normal return, context cancellation, or panic (recording PanicCleaned /
// CanceledCleaned diagnostics and re-panicking after cleanup).
func (t *LeaseTracker) WithScopedLease(
	ctx context.Context,
	pin PinID,
	controller ID,
	epoch, expiry uint64,
	fn func(context.Context, LeaseHandle) error,
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			if t != nil {
				t.canceledCleaned.Add(1)
			}
			return err
		}
	}
	handle, err := t.Acquire(pin, controller, epoch, expiry)
	if err != nil {
		return err
	}
	completed := false
	defer func() {
		if !completed {
			// Panic unwound through fn: clean up the lease before re-panicking.
			if t.Release(handle) {
				t.panicCleaned.Add(1)
			}
			return
		}
		if t.Release(handle) && ctx != nil && ctx.Err() != nil {
			t.canceledCleaned.Add(1)
		}
	}()
	err = fn(ctx, handle)
	completed = true
	return err
}

// ReapExpired removes every tracked lease with expiry <= nowNanos so stalled
// or abandoned callers cannot permanently hold pins. When onReap is non-nil,
// it is invoked for each reaped pin outside the tracker lock (panic-safe).
func (t *LeaseTracker) ReapExpired(nowNanos uint64, onReap func(pin PinID, controller ID, epoch uint64)) int {
	if t == nil {
		return 0
	}
	// Stack buffer avoids heap allocations for typical reap batches.
	type reapedItem struct {
		pin        PinID
		controller ID
		epoch      uint64
	}
	var batch [32]reapedItem
	totalReaped := 0
	for {
		n := 0
		t.mu.Lock()
		for i := range t.entries {
			e := &t.entries[i]
			if e.state == slotOccupied && e.expiry <= nowNanos {
				if onReap != nil {
					batch[n] = reapedItem{pin: e.pinID, controller: e.controller, epoch: e.epoch}
				}
				t.entries[i] = leaseEntry{state: slotTombstone}
				t.active--
				t.activeCount.Add(-1)
				t.expiredReaped.Add(1)
				n++
				if onReap != nil && n == len(batch) {
					break
				}
			}
		}
		t.mu.Unlock()
		totalReaped += n
		if onReap != nil {
			for i := range n {
				invokeReapSafe(onReap, batch[i].pin, batch[i].controller, batch[i].epoch)
			}
		}
		if onReap == nil || n < len(batch) {
			break
		}
	}
	return totalReaped
}

func invokeReapSafe(fn func(PinID, ID, uint64), pin PinID, controller ID, epoch uint64) {
	defer func() { _ = recover() }()
	fn(pin, controller, epoch)
}

// Metrics returns a lock-free, zero-allocation snapshot of tracker health.
func (t *LeaseTracker) Metrics() LeaseTrackerMetrics {
	if t == nil {
		return LeaseTrackerMetrics{}
	}
	return LeaseTrackerMetrics{
		Active:           t.activeCount.Load(),
		Capacity:         t.maxLoad,
		Acquired:         t.acquired.Load(),
		Renewed:          t.renewed.Load(),
		Released:         t.released.Load(),
		ExpiredReaped:    t.expiredReaped.Load(),
		PanicCleaned:     t.panicCleaned.Load(),
		CanceledCleaned:  t.canceledCleaned.Load(),
		CapacityRejected: t.capacityRejected.Load(),
		StaleReleases:    t.staleReleases.Load(),
	}
}
