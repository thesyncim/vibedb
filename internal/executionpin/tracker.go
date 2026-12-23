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
	shard      uint8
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

const (
	leaseTrackerShards    = 16
	leaseTrackerShardMask = leaseTrackerShards - 1
)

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

type leaseTrackerShard struct {
	mu      sync.Mutex
	entries []leaseEntry
	mask    uint32
	maxLoad int
	active  int
	used    int
	quota   int
	nextGen uint64

	// Local counter mirrors written only under mu; atomic snapshots let
	// Metrics stay lock-free without cross-core RMW contention.
	acquiredLocal         uint64
	renewedLocal          uint64
	releasedLocal         uint64
	expiredReapedLocal    uint64
	capacityRejectedLocal uint64
	staleReleasesLocal    uint64

	activeCount      atomic.Int64
	acquired         atomic.Uint64
	renewed          atomic.Uint64
	released         atomic.Uint64
	expiredReaped    atomic.Uint64
	capacityRejected atomic.Uint64
	staleReleases    atomic.Uint64

	// Pad each shard to a multiple of 128 bytes to eliminate false sharing on
	// ARM64 and x86-64.
	_ [72]byte
}

// LeaseTracker is a fixed-capacity, sharded open-addressed local active-pin
// lease registry designed to prevent leaked execution pins on canceled
// contexts, panicking callers, or stalled controllers.
//
// Steady-state Acquire, Renew, Release, and ReapExpired perform zero heap
// allocations (0 B/op, 0 allocs/op) and touch only the owning shard's cache
// line (exact capacity is enforced via distributed per-shard quota).
type LeaseTracker struct {
	shards  [leaseTrackerShards]leaseTrackerShard
	maxLoad int

	// quotaMu serializes rare quota rebalancing when a single shard exceeds
	// its initial share of maxLoad. Lock ordering: quotaMu -> shard.mu.
	quotaMu sync.Mutex

	// Cold-path diagnostic counters.
	panicCleaned    atomic.Uint64
	canceledCleaned atomic.Uint64
}

// NewLeaseTracker allocates a sharded open-addressed table sized for up to
// maxActive concurrent active leases (at least 16) at <=50% load factor so
// steady-state lookup, insert, renew, release, and reaping perform zero
// allocations and avoid cross-core lock contention.
func NewLeaseTracker(maxActive int) *LeaseTracker {
	if maxActive < 16 {
		maxActive = 16
	}
	t := &LeaseTracker{maxLoad: maxActive}
	baseQuota := maxActive / leaseTrackerShards
	rem := maxActive % leaseTrackerShards
	perShardLoad := max(baseQuota+1, 8)
	tableCap := 16
	for tableCap < perShardLoad*2 {
		tableCap <<= 1
	}
	for i := range t.shards {
		q := baseQuota
		if i < rem {
			q++
		}
		t.shards[i] = leaseTrackerShard{
			entries: make([]leaseEntry, tableCap),
			mask:    uint32(tableCap - 1),
			maxLoad: tableCap / 2,
			quota:   q,
		}
	}
	return t
}

func pinSlotHash(pin PinID) uint32 {
	// PinID is a SHA-256 digest, so its leading 64 bits are uniformly distributed.
	h := binary.LittleEndian.Uint64(pin[:8]) ^ binary.LittleEndian.Uint64(pin[8:16])
	return uint32(h ^ (h >> 32))
}

func pinShardIndex(pin PinID) (uint8, uint32) {
	h := pinSlotHash(pin)
	return uint8((h >> 28) & leaseTrackerShardMask), h
}

func (s *leaseTrackerShard) findSlotLocked(pin PinID, h uint32) (idx uint32, found bool, insertIdx uint32) {
	start := h & s.mask
	firstTomb := ^uint32(0)
	for step := uint32(0); step <= s.mask; step++ {
		i := (start + step) & s.mask
		e := &s.entries[i]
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
// a zero-allocation cyclic reinsertion pass only when tombstones exceed a
// quarter of the shard table.
func (s *leaseTrackerShard) compactLocked() {
	n := len(s.entries)
	for i := range n {
		if s.entries[i].state == slotTombstone {
			s.entries[i].state = slotEmpty
		}
	}
	for moved := true; moved; {
		moved = false
		for i := range n {
			if s.entries[i].state != slotOccupied {
				continue
			}
			entry := s.entries[i]
			s.entries[i] = leaseEntry{}
			start := pinSlotHash(entry.pinID) & s.mask
			for step := uint32(0); step <= s.mask; step++ {
				dst := (start + step) & s.mask
				if s.entries[dst].state == slotEmpty {
					s.entries[dst] = entry
					if int(dst) != i {
						moved = true
					}
					break
				}
			}
		}
	}
	s.used = s.active
}

// growLocked doubles a single shard's backing table if skewed hashes push it
// above its initial load share while global capacity still has headroom.
func (s *leaseTrackerShard) growLocked() {
	newCap := len(s.entries) * 2
	newMask := uint32(newCap - 1)
	next := make([]leaseEntry, newCap)
	for i := range s.entries {
		e := s.entries[i]
		if e.state != slotOccupied {
			continue
		}
		start := pinSlotHash(e.pinID) & newMask
		for step := uint32(0); step <= newMask; step++ {
			dst := (start + step) & newMask
			if next[dst].state == slotEmpty {
				next[dst] = e
				break
			}
		}
	}
	s.entries = next
	s.mask = newMask
	s.maxLoad = newCap / 2
	s.used = s.active
}

// tryBorrowQuota reclaims unused quota from idle shards under quotaMu.
// Caller must NOT hold any shard lock.
func (t *LeaseTracker) tryBorrowQuota(dstIdx uint8) bool {
	t.quotaMu.Lock()
	defer t.quotaMu.Unlock()

	borrowed := 0
	for i := range t.shards {
		if uint8(i) == dstIdx {
			continue
		}
		donor := &t.shards[i]
		donor.mu.Lock()
		if spare := donor.quota - donor.active; spare > 0 {
			take := max(1, spare/2)
			donor.quota -= take
			borrowed += take
		}
		donor.mu.Unlock()
		if borrowed >= 4 {
			break
		}
	}
	if borrowed == 0 {
		return false
	}
	dst := &t.shards[dstIdx]
	dst.mu.Lock()
	dst.quota += borrowed
	dst.mu.Unlock()
	return true
}

// Acquire registers an active execution pin lease and returns a value handle.
// It allocates nothing in steady state.
func (t *LeaseTracker) Acquire(pin PinID, controller ID, epoch, expiry uint64) (LeaseHandle, error) {
	if t == nil || pin == (PinID{}) || controller == (ID{}) || epoch == 0 || expiry == 0 {
		return LeaseHandle{}, ErrCorrupt
	}
	shardIdx, h := pinShardIndex(pin)
	s := &t.shards[shardIdx]
	for {
		s.mu.Lock()
		if s.active >= s.quota {
			s.mu.Unlock()
			if !t.tryBorrowQuota(shardIdx) {
				s.mu.Lock()
				s.capacityRejectedLocal++
				s.capacityRejected.Store(s.capacityRejectedLocal)
				s.mu.Unlock()
				return LeaseHandle{}, ErrLeaseTableFull
			}
			continue
		}
		if s.active >= s.maxLoad {
			s.growLocked()
		} else if s.used >= len(s.entries)*3/4 {
			s.compactLocked()
		}
		_, found, insertIdx := s.findSlotLocked(pin, h)
		if found {
			s.mu.Unlock()
			return LeaseHandle{}, ErrLeaseAlreadyHeld
		}
		if insertIdx == ^uint32(0) {
			s.compactLocked()
			_, found, insertIdx = s.findSlotLocked(pin, h)
			if found {
				s.mu.Unlock()
				return LeaseHandle{}, ErrLeaseAlreadyHeld
			}
			if insertIdx == ^uint32(0) {
				s.growLocked()
				_, found, insertIdx = s.findSlotLocked(pin, h)
				if found {
					s.mu.Unlock()
					return LeaseHandle{}, ErrLeaseAlreadyHeld
				}
			}
		}
		s.nextGen++
		if s.nextGen == 0 {
			s.nextGen = 1
		}
		gen := s.nextGen
		wasEmpty := s.entries[insertIdx].state == slotEmpty
		s.entries[insertIdx] = leaseEntry{
			state:      slotOccupied,
			pinID:      pin,
			controller: controller,
			epoch:      epoch,
			expiry:     expiry,
			generation: gen,
		}
		s.active++
		if wasEmpty {
			s.used++
		}
		s.activeCount.Store(int64(s.active))
		s.acquiredLocal++
		s.acquired.Store(s.acquiredLocal)
		s.mu.Unlock()
		return LeaseHandle{PinID: pin, slot: insertIdx, shard: shardIdx, generation: gen}, nil
	}
}

// Renew extends the expiry of a live lease identified by handle.
func (t *LeaseTracker) Renew(handle LeaseHandle, newExpiry uint64) error {
	if t == nil || !handle.Valid() || newExpiry == 0 {
		return ErrCorrupt
	}
	shardIdx, h := pinShardIndex(handle.PinID)
	s := &t.shards[shardIdx]
	s.mu.Lock()
	idx, ok := s.locateHandleLocked(handle, h)
	if !ok {
		s.mu.Unlock()
		return ErrLeaseNotFound
	}
	if newExpiry <= s.entries[idx].expiry {
		s.mu.Unlock()
		return ErrCorrupt
	}
	s.entries[idx].expiry = newExpiry
	s.renewedLocal++
	s.renewed.Store(s.renewedLocal)
	s.mu.Unlock()
	return nil
}

// Release releases a tracked lease handle. Release is idempotent and
// generation-checked so stale or double releases never remove a newer lease.
func (t *LeaseTracker) Release(handle LeaseHandle) bool {
	if t == nil || !handle.Valid() {
		return false
	}
	shardIdx, h := pinShardIndex(handle.PinID)
	s := &t.shards[shardIdx]
	s.mu.Lock()
	idx, ok := s.locateHandleLocked(handle, h)
	if !ok {
		s.staleReleasesLocal++
		s.staleReleases.Store(s.staleReleasesLocal)
		s.mu.Unlock()
		return false
	}
	s.entries[idx] = leaseEntry{state: slotTombstone}
	s.active--
	s.activeCount.Store(int64(s.active))
	s.releasedLocal++
	s.released.Store(s.releasedLocal)
	s.mu.Unlock()
	return true
}

func (s *leaseTrackerShard) locateHandleLocked(handle LeaseHandle, h uint32) (uint32, bool) {
	if handle.slot <= s.mask {
		e := &s.entries[handle.slot]
		if e.state == slotOccupied && e.generation == handle.generation && e.pinID == handle.PinID {
			return handle.slot, true
		}
	}
	// Slot may have moved during in-place compaction or growth; fall back to lookup.
	idx, found, _ := s.findSlotLocked(handle.PinID, h)
	if found && s.entries[idx].generation == handle.generation {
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
// it is invoked for each reaped pin outside the shard lock (panic-safe).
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
	for si := range t.shards {
		s := &t.shards[si]
		for {
			n := 0
			s.mu.Lock()
			for i := range s.entries {
				e := &s.entries[i]
				if e.state == slotOccupied && e.expiry <= nowNanos {
					if onReap != nil {
						batch[n] = reapedItem{pin: e.pinID, controller: e.controller, epoch: e.epoch}
					}
					s.entries[i] = leaseEntry{state: slotTombstone}
					s.active--
					s.expiredReapedLocal++
					n++
					if onReap != nil && n == len(batch) {
						break
					}
				}
			}
			if n > 0 {
				s.activeCount.Store(int64(s.active))
				s.expiredReaped.Store(s.expiredReapedLocal)
			}
			s.mu.Unlock()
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
	m := LeaseTrackerMetrics{
		Capacity:        t.maxLoad,
		PanicCleaned:    t.panicCleaned.Load(),
		CanceledCleaned: t.canceledCleaned.Load(),
	}
	for i := range t.shards {
		s := &t.shards[i]
		m.Active += s.activeCount.Load()
		m.Acquired += s.acquired.Load()
		m.Renewed += s.renewed.Load()
		m.Released += s.released.Load()
		m.ExpiredReaped += s.expiredReaped.Load()
		m.CapacityRejected += s.capacityRejected.Load()
		m.StaleReleases += s.staleReleases.Load()
	}
	return m
}
