package query

import (
	"math/bits"
	"sync/atomic"
)

const defaultContinuationQueueCap = 64

// CooperativeYield lets long-running columnar morsel loops yield cleanly to
// waiting higher-priority OLTP work without goroutine preemption overhead.
//
// A nil receiver, nil Pending pointer, or zero Pending value returns false from
// Check with a single atomic load and zero memory writes or allocations.
// CooperativeYield is safe for concurrent Check and Count calls across parallel
// workers; callers supplying OnYield must ensure it is safe for concurrent use
// when shared across workers.
type CooperativeYield struct {
	Pending *atomic.Uint32
	OnYield func()
	Yields  atomic.Uint64
}

// Check reports whether Pending is non-zero. When non-zero, it increments
// Yields, invokes OnYield if non-nil, and returns true.
func (y *CooperativeYield) Check() bool {
	return y != nil && y.Pending != nil && y.Pending.Load() != 0 && y.yieldSlow()
}

//go:noinline
func (y *CooperativeYield) yieldSlow() bool {
	y.Yields.Add(1)
	if y.OnYield != nil {
		y.OnYield()
	}
	return true
}

// Count returns the total number of times Check observed a non-zero Pending flag.
func (y *CooperativeYield) Count() uint64 {
	if y == nil {
		return 0
	}
	return y.Yields.Load()
}

// ContinuationQueue is a bounded, zero-allocation ring buffer of resumable
// step functions for fair round-robin cooperative scheduling.
//
// Each step returns true when complete or false to be re-enqueued at the tail.
// The zero value is ready to use and lazily initializes to capacity 64 on the
// first Enqueue call. Not safe for concurrent use by multiple goroutines.
type ContinuationQueue struct {
	buf   []func() bool
	head  int
	count int
	mask  int
}

// Init allocates or resets the ring buffer to capacity rounded up to a power
// of two (defaulting to 64 when capacity <= 0).
func (q *ContinuationQueue) Init(capacity int) {
	if capacity <= 0 {
		capacity = defaultContinuationQueueCap
	}
	size := nextPow2Cap(capacity)
	if len(q.buf) == size {
		clear(q.buf)
	} else {
		q.buf = make([]func() bool, size)
	}
	q.head = 0
	q.count = 0
	q.mask = size - 1
}

func nextPow2Cap(n int) int {
	if n <= 1 {
		return 1
	}
	if n > 1<<(bits.UintSize-2) {
		panic("query: continuation queue capacity overflow")
	}
	return 1 << bits.Len(uint(n-1))
}

// Enqueue appends step to the tail of the queue. It returns false if step is
// nil or the queue is full.
func (q *ContinuationQueue) Enqueue(step func() bool) bool {
	if step == nil {
		return false
	}
	if len(q.buf) == 0 {
		q.Init(defaultContinuationQueueCap)
	}
	if q.count == len(q.buf) {
		return false
	}
	tail := (q.head + q.count) & q.mask
	q.buf[tail] = step
	q.count++
	return true
}

// RunBudget executes queued continuations round-robin until the queue is empty,
// maxSteps steps have run, or pending is non-nil and non-zero. Completed slots
// are cleared immediately so dead closures are never retained by the GC.
func (q *ContinuationQueue) RunBudget(pending *atomic.Uint32, maxSteps int) int {
	if maxSteps <= 0 || q.count == 0 {
		return 0
	}
	steps := 0
	for steps < maxSteps && q.count > 0 {
		if pending != nil && pending.Load() != 0 {
			break
		}
		oldHead := q.head
		fn := q.buf[oldHead]
		q.buf[oldHead] = nil
		done := fn()
		steps++
		q.head = (oldHead + 1) & q.mask
		if done {
			q.count--
			continue
		}
		tail := (q.head + q.count - 1) & q.mask
		q.buf[tail] = fn
	}
	return steps
}

// Len returns the number of queued continuations.
func (q *ContinuationQueue) Len() int { return q.count }

// Cap returns the current ring buffer capacity.
func (q *ContinuationQueue) Cap() int { return len(q.buf) }

// Empty reports whether the queue has no pending continuations.
func (q *ContinuationQueue) Empty() bool { return q.count == 0 }
