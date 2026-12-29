package replread

import (
	"sync/atomic"
)

// ReuseStats reports read-reuse cache hit/miss/eviction and retention metrics.
type ReuseStats struct {
	Hits, Misses, Evictions uint64
	RetainedSlots           int
	RetainedBytes           int64
}

// ReuseSlotState is a cache-line-padded atomic slot state word.
type ReuseSlotState struct {
	V atomic.Uint32
	_ [60]byte
}

// NextGeneration advances gen atomically, skipping 0.
func NextGeneration(gen *atomic.Uint64) uint64 {
	v := gen.Add(1)
	if v == 0 {
		v = gen.Add(1)
	}
	return v
}

// CountParkedSlots counts slots currently in ReadReuseSlotParked.
func CountParkedSlots(states *[ReadReuseSlotCount]ReuseSlotState) int {
	n := 0
	for i := range states {
		if states[i].V.Load() == ReadReuseSlotParked {
			n++
		}
	}
	return n
}

// ReadStats snapshots counters and parked slot count lock-free.
func ReadStats(
	hits, misses, evictions *atomic.Uint64,
	retainedBytes *atomic.Int64,
	states *[ReadReuseSlotCount]ReuseSlotState,
) ReuseStats {
	return ReuseStats{
		Hits:          hits.Load(),
		Misses:        misses.Load(),
		Evictions:     evictions.Load(),
		RetainedBytes: retainedBytes.Load(),
		RetainedSlots: CountParkedSlots(states),
	}
}

// TryClaimIdle transitions the first idle slot to active and returns its index,
// or -1 when no slot is idle. Caller holds the cache mutex.
func TryClaimIdle(states *[ReadReuseSlotCount]ReuseSlotState) int {
	for i := range states {
		if states[i].V.CompareAndSwap(ReadReuseSlotIdle, ReadReuseSlotActive) {
			return i
		}
	}
	return -1
}

// ClaimParkedForShutdown transitions every parked slot to closing and writes
// their indices into out, returning the number of claimed slots. Caller holds
// the cache mutex.
func ClaimParkedForShutdown(states *[ReadReuseSlotCount]ReuseSlotState, out *[ReadReuseSlotCount]int) int {
	n := 0
	for i := range states {
		if states[i].V.CompareAndSwap(ReadReuseSlotParked, ReadReuseSlotClosing) {
			out[n] = i
			n++
		}
	}
	return n
}

// UpdateRetainedLocked applies the slot byte delta when it fits within maxBytes.
// Returns false if admitting retained would exceed the cache budget.
func UpdateRetainedLocked(
	cacheRetained *int64,
	cacheRetainedAtomic *atomic.Int64,
	slotRetained *int64,
	retained int64,
	maxBytes int64,
) bool {
	if *cacheRetained-*slotRetained > maxBytes-retained {
		return false
	}
	*cacheRetained += retained - *slotRetained
	cacheRetainedAtomic.Store(*cacheRetained)
	*slotRetained = retained
	return true
}

// ReleaseRetainedLocked subtracts a detached slot's retained bytes, clamped at zero.
func ReleaseRetainedLocked(
	cacheRetained *int64,
	cacheRetainedAtomic *atomic.Int64,
	slotRetained int64,
) {
	if slotRetained <= 0 {
		return
	}
	*cacheRetained -= slotRetained
	if *cacheRetained < 0 {
		*cacheRetained = 0
	}
	cacheRetainedAtomic.Store(*cacheRetained)
}
