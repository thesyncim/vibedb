package kubeoperator

import (
	"context"
	"sync"
	"time"
)

const (
	defaultWorkqueueBaseDelay = 100 * time.Millisecond
	defaultWorkqueueMaxDelay  = 30 * time.Second
)

// WorkQueue is a deduplicating, exponentially rate-limited FIFO queue for
// NamespacedName reconciliation keys. It guarantees that a key is never
// processed concurrently by two workers while ensuring concurrent updates
// re-enqueue the key once processing finishes.
type WorkQueue struct {
	mu           sync.Mutex
	notify       chan struct{}
	queue        []NamespacedName
	head         int
	count        int
	dirty        map[NamespacedName]struct{}
	processing   map[NamespacedName]struct{}
	failures     map[NamespacedName]int
	timers       map[NamespacedName]*time.Timer
	shuttingDown bool

	baseDelay time.Duration
	maxDelay  time.Duration
}

// NewWorkQueue creates a WorkQueue with exponential backoff bounds.
func NewWorkQueue(baseDelay, maxDelay time.Duration) *WorkQueue {
	if baseDelay <= 0 {
		baseDelay = defaultWorkqueueBaseDelay
	}
	if maxDelay < baseDelay {
		maxDelay = defaultWorkqueueMaxDelay
	}
	return &WorkQueue{
		notify:     make(chan struct{}, 1),
		dirty:      make(map[NamespacedName]struct{}),
		processing: make(map[NamespacedName]struct{}),
		failures:   make(map[NamespacedName]int),
		timers:     make(map[NamespacedName]*time.Timer),
		baseDelay:  baseDelay,
		maxDelay:   maxDelay,
	}
}

func (q *WorkQueue) signal() {
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *WorkQueue) pushLocked(key NamespacedName) {
	if q.count == len(q.queue) {
		newCap := len(q.queue) * 2
		if newCap < 16 {
			newCap = 16
		}
		grown := make([]NamespacedName, newCap)
		if q.count > 0 {
			tail := copy(grown, q.queue[q.head:])
			copy(grown[tail:], q.queue[:q.head])
		}
		q.queue = grown
		q.head = 0
	}
	idx := q.head + q.count
	if idx >= len(q.queue) {
		idx -= len(q.queue)
	}
	q.queue[idx] = key
	q.count++
}

func (q *WorkQueue) popLocked() NamespacedName {
	key := q.queue[q.head]
	q.queue[q.head] = NamespacedName{}
	q.head++
	if q.head == len(q.queue) {
		q.head = 0
	}
	q.count--
	if q.count == 0 {
		q.head = 0
	}
	return key
}

// Add enqueues key immediately unless already queued or shutting down.
func (q *WorkQueue) Add(key NamespacedName) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.shuttingDown {
		return
	}
	if t, ok := q.timers[key]; ok {
		t.Stop()
		delete(q.timers, key)
	}
	if _, exists := q.dirty[key]; exists {
		return
	}
	q.dirty[key] = struct{}{}
	if _, active := q.processing[key]; active {
		return
	}
	q.pushLocked(key)
	q.signal()
}

// AddAfter schedules key to be enqueued after delay.
func (q *WorkQueue) AddAfter(key NamespacedName, delay time.Duration) {
	if delay <= 0 {
		q.Add(key)
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.shuttingDown {
		return
	}
	if t, ok := q.timers[key]; ok {
		t.Stop()
	}
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		q.mu.Lock()
		if cur, ok := q.timers[key]; ok && cur == timer {
			delete(q.timers, key)
		}
		shutting := q.shuttingDown
		q.mu.Unlock()
		if !shutting {
			q.Add(key)
		}
	})
	q.timers[key] = timer
}

// AddRateLimited re-enqueues key using exponential backoff based on prior failures.
func (q *WorkQueue) AddRateLimited(key NamespacedName) time.Duration {
	q.mu.Lock()
	if q.shuttingDown {
		q.mu.Unlock()
		return 0
	}
	exp := q.failures[key]
	q.failures[key] = exp + 1
	delay := q.baseDelay
	for i := 0; i < exp && delay < q.maxDelay; i++ {
		if delay > q.maxDelay/2 {
			delay = q.maxDelay
			break
		}
		delay *= 2
	}
	if delay > q.maxDelay {
		delay = q.maxDelay
	}
	q.mu.Unlock()
	q.AddAfter(key, delay)
	return delay
}

// Forget clears the backoff history for key after a successful reconcile.
func (q *WorkQueue) Forget(key NamespacedName) {
	q.mu.Lock()
	delete(q.failures, key)
	q.mu.Unlock()
}

// NumRequeues returns the current consecutive failure count for key.
func (q *WorkQueue) NumRequeues(key NamespacedName) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.failures[key]
}

// Get blocks until a key is ready, ctx is canceled, or ShutDown is called.
func (q *WorkQueue) Get(ctx context.Context) (NamespacedName, bool) {
	for {
		q.mu.Lock()
		if q.count > 0 {
			key := q.popLocked()
			delete(q.dirty, key)
			q.processing[key] = struct{}{}
			if q.count > 0 {
				q.signal()
			}
			q.mu.Unlock()
			return key, true
		}
		if q.shuttingDown {
			q.mu.Unlock()
			return NamespacedName{}, false
		}
		q.mu.Unlock()

		select {
		case <-ctx.Done():
			return NamespacedName{}, false
		case <-q.notify:
		}
	}
}

// Done marks key as no longer being processed, re-enqueuing it if dirtied while active.
func (q *WorkQueue) Done(key NamespacedName) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.processing, key)
	if _, dirty := q.dirty[key]; dirty && !q.shuttingDown {
		q.pushLocked(key)
		q.signal()
	}
}

// Len returns the number of items currently waiting in the immediate queue.
func (q *WorkQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.count
}

// ShutDown stops all pending timers and unblocks all waiting consumers.
func (q *WorkQueue) ShutDown() {
	q.mu.Lock()
	if q.shuttingDown {
		q.mu.Unlock()
		return
	}
	q.shuttingDown = true
	for k, t := range q.timers {
		t.Stop()
		delete(q.timers, k)
	}
	close(q.notify)
	q.mu.Unlock()
}
