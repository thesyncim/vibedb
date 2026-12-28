package coremesh

import (
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/cpuwait"
)

type mpscSlot[T any] struct {
	seq atomic.Uint64
	val T
}

// MPSC is a bounded, lock-free multiple-producer single-consumer ring buffer
// using Vyukov sequence-numbered slots.
type MPSC[T any] struct {
	_ [cacheLineSize]byte

	// Producer-contended enqueue cursor.
	enqueuePos atomic.Uint64
	_          [cacheLineSize - 8]byte

	// Consumer-owned dequeue cursor.
	dequeuePos atomic.Uint64
	_          [cacheLineSize - 8]byte

	// Read-only shared ring metadata and backing slice.
	slots []mpscSlot[T]
	mask  uint64
	_     [cacheLineSize - 32]byte
}

// NewMPSC allocates a bounded Vyukov MPSC ring buffer whose capacity is rounded
// up to a power of two (minimum 2, required so full and empty sequence states
// remain distinct). It panics if capacity <= 0.
func NewMPSC[T any](capacity int) *MPSC[T] {
	if capacity <= 0 {
		panic("coremesh: MPSC capacity must be positive")
	}
	if capacity < 2 {
		capacity = 2
	}
	size := nextPow2(capacity)
	slots := make([]mpscSlot[T], size)
	for i := range slots {
		slots[i].seq.Store(uint64(i))
	}
	return &MPSC[T]{
		slots: slots,
		mask:  uint64(size - 1),
	}
}

// TryPush enqueues v without blocking. It returns false when the ring is full
// or the target slot has not yet been released. It is safe for concurrent use
// by multiple producers.
func (q *MPSC[T]) TryPush(v T) bool {
	pos := q.enqueuePos.Load()
	for {
		slot := &q.slots[pos&q.mask]
		seq := slot.seq.Load()
		dif := int64(seq - pos)
		switch {
		case dif == 0:
			if q.enqueuePos.CompareAndSwap(pos, pos+1) {
				slot.val = v
				slot.seq.Store(pos + 1)
				return true
			}
			pos = q.enqueuePos.Load()
		case dif < 0:
			return false
		default:
			pos = q.enqueuePos.Load()
		}
	}
}

// PushSpin enqueues v, backing off with cpuwait.Backoff until space is
// available. It is safe for concurrent use by multiple producers and falls back
// to runtime.Gosched() so GOMAXPROCS=1 and GC safepoints never livelock.
func (q *MPSC[T]) PushSpin(v T) {
	var backoff cpuwait.Backoff
	for !q.TryPush(v) {
		backoff.Spin()
	}
}

// TryPop dequeues the next item and clears its slot so the GC does not retain
// dead pointers. It returns (zero, false) when no published item is ready. Only
// the single consumer goroutine may call TryPop.
func (q *MPSC[T]) TryPop() (T, bool) {
	pos := q.dequeuePos.Load()
	slot := &q.slots[pos&q.mask]
	seq := slot.seq.Load()
	if int64(seq-(pos+1)) != 0 {
		var zero T
		return zero, false
	}
	v := slot.val
	var zero T
	slot.val = zero
	q.dequeuePos.Store(pos + 1)
	slot.seq.Store(pos + q.mask + 1)
	return v, true
}

// Drain removes up to max ready items, clears each popped slot, invokes fn
// (when non-nil) for each item, and returns the count drained. If max <= 0,
// Drain drains all currently available items up to one ring capacity so
// continuous producer traffic cannot starve the caller. Only the single
// consumer goroutine may call Drain.
func (q *MPSC[T]) Drain(max int, fn func(T)) int {
	limit := max
	capSize := q.mask + 1
	if limit <= 0 {
		limit = int(capSize)
	}
	var zero T
	pos := q.dequeuePos.Load()
	drained := 0
	for drained < limit {
		slot := &q.slots[pos&q.mask]
		if int64(slot.seq.Load()-(pos+1)) != 0 {
			break
		}
		v := slot.val
		slot.val = zero
		oldPos := pos
		pos++
		q.dequeuePos.Store(pos)
		slot.seq.Store(oldPos + capSize)
		drained++
		if fn != nil {
			fn(v)
		}
	}
	return drained
}

// Len returns an approximate count of queued items. It is safe to call
// concurrently from any goroutine.
func (q *MPSC[T]) Len() int {
	enq := q.enqueuePos.Load()
	deq := q.dequeuePos.Load()
	diff := enq - deq
	if diff > q.mask+1 {
		return 0
	}
	return int(diff)
}

// Cap returns the ring buffer capacity.
func (q *MPSC[T]) Cap() int {
	return int(q.mask + 1)
}

// Empty reports whether Len is zero.
func (q *MPSC[T]) Empty() bool {
	return q.Len() == 0
}
