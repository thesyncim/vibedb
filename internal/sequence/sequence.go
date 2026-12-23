package sequence

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// Store keeps the position of sequences. A reservation is stored before any
// of its values is handed out, so neither a crash nor another gateway can
// make a value come up twice. A Sequence without a store lives in memory.
type Store interface {
	// Swap makes next the stored state of name if prior still is. stored is
	// the state kept afterwards; when found is false the sequence is gone.
	// After an error the outcome is unknown and prior may still be stored.
	Swap(ctx context.Context, name string, prior, next State) (stored State, applied, found bool, err error)
	// Ahead is how many values one write should at least reserve.
	Ahead() int64
}

// maxRebases bounds how often one reservation starts over because another
// gateway moved the sequence.
const maxRebases = 64

// fastBatch is an immutable run of guaranteed in-bounds sequence values
// drained lock-free via a single atomic fetch-and-add on left (no in-flight
// counter or spin-wait needed). Slow paths revoke it with fast.Swap(nil) and
// left.Swap(0).
type fastBatch struct {
	left  atomic.Int64
	base  int64
	total int64
	inc   int64
	id    uint64
	epoch uint64
}

// Sequence hands out the values of one sequence to all sessions of a
// process. Concurrent draws that need a store write share one.
type Sequence struct {
	name  string
	store Store

	fast          atomic.Pointer[fastBatch]
	idAtomic      atomic.Uint64
	droppedAtomic atomic.Bool

	mu     sync.Mutex
	stored State // as the store has it: values up to stored.Last are reserved
	// last and called are the position of what was handed out. left values
	// after last are reserved and may be handed out without a write.
	last    int64
	called  bool
	dropped bool
	left    int64
	epoch   uint64 // counts the changes other than handing out values

	// busy marks a leader, which reserves or alters without holding mu.
	// The others queue in order of arrival.
	busy       bool
	head, tail *waiter
}

// waiter is one queued draw, or a caller of Lock when want is 0.
type waiter struct {
	next  *waiter
	want  int64
	first int64
	n     int64
	inc   int64
	id    uint64
	epoch uint64
	err   error
	lead  bool
	wake  chan struct{}
}

// maxFastMemoryRun bounds one lock-free batch armed for an in-memory sequence.
const maxFastMemoryRun = 1 << 30

// New returns the sequence name at state. store may be nil.
func New(name string, state State, store Store) *Sequence {
	q := &Sequence{name: name, store: store, stored: state, last: state.Last, called: state.Called}
	q.idAtomic.Store(state.ID)
	q.armFastLocked()
	return q
}

func (q *Sequence) Name() string { return q.name }

// ID returns the sequence's identity, and false once it is dropped.
func (q *Sequence) ID() (uint64, bool) {
	if q.droppedAtomic.Load() {
		return q.idAtomic.Load(), false
	}
	id := q.idAtomic.Load()
	if q.droppedAtomic.Load() {
		return id, false
	}
	return id, true
}

// armFastLocked publishes a lock-free batch of guaranteed in-bounds values.
// Caller holds mu.
func (q *Sequence) armFastLocked() {
	if q.fast.Load() != nil || q.busy || q.dropped || q.stored.Increment == 0 {
		return
	}
	var base, n int64
	if q.store == nil {
		s := q.position()
		var err error
		base, err = s.next(q.name)
		if err != nil {
			return
		}
		n = s.run(base, maxFastMemoryRun)
	} else {
		if q.left <= 0 {
			return
		}
		base = q.last
		if q.called {
			base += q.stored.Increment
		}
		n = q.left
	}
	if n <= 0 {
		return
	}
	b := &fastBatch{
		base:  base,
		total: n,
		inc:   q.stored.Increment,
		id:    q.stored.ID,
		epoch: q.epoch,
	}
	b.left.Store(n)
	q.fast.Store(b)
}

// disarmFastLocked revokes the lock-free batch and folds all claimed values
// back into last/called/left. Caller holds mu.
func (q *Sequence) disarmFastLocked() {
	b := q.fast.Swap(nil)
	if b == nil {
		return
	}
	rem := max(b.left.Swap(0), 0)
	claimed := b.total - rem
	if claimed > 0 {
		q.last = b.base + (claimed-1)*b.inc
		q.called = true
	}
	if q.store != nil {
		q.left = rem
	}
}

// tryDrawFast serves w without acquiring mu when an in-bounds lock-free batch
// is armed. Single-value draws use one wait-free atomic fetch-and-add.
func (q *Sequence) tryDrawFast(w *waiter) bool {
	b := q.fast.Load()
	if b == nil || b.left.Load() <= 0 {
		return false
	}
	if w.want == 1 {
		after := b.left.Add(-1)
		if after < 0 {
			return false
		}
		idx := b.total - (after + 1)
		w.id, w.epoch, w.inc = b.id, b.epoch, b.inc
		w.first, w.n, w.err = b.base+idx*b.inc, 1, nil
		return true
	}
	for {
		left := b.left.Load()
		if left <= 0 {
			return false
		}
		take := min(w.want, left)
		if b.left.CompareAndSwap(left, left-take) {
			idx := b.total - left
			w.id, w.epoch, w.inc = b.id, b.epoch, b.inc
			w.first, w.n, w.err = b.base+idx*b.inc, take, nil
			return true
		}
	}
}

// Is reports whether q is the sequence with identity id.
func (q *Sequence) Is(id uint64) bool {
	is, live := q.ID()
	return live && is == id
}

// Next hands out one value outside any session.
func (q *Sequence) Next() (int64, error) {
	ready := waiter{want: 1}
	if q.tryDrawFast(&ready) {
		return ready.first, nil
	}
	if q.drawReady(&ready) {
		return ready.first, ready.err
	}
	w := &waiter{want: 1}
	q.draw(w)
	return w.first, w.err
}

// drawReady is draw for values that need no store write. It reports false
// if there are none.
func (q *Sequence) drawReady(w *waiter) bool {
	if q.tryDrawFast(w) {
		return true
	}
	q.mu.Lock()
	q.disarmFastLocked()
	ready := !q.busy && !q.dropped && (q.left > 0 || q.store == nil)
	if ready {
		q.take(w)
		q.armFastLocked()
	}
	q.mu.Unlock()
	return ready
}

// draw hands w up to w.want consecutive values: w.first and every w.inc
// after it, w.n in all.
func (q *Sequence) draw(w *waiter) {
	w.err = nil
	if w.want > 0 && q.tryDrawFast(w) {
		return
	}
	q.mu.Lock()
	q.disarmFastLocked()
	if !q.busy && !q.dropped && (q.left > 0 || q.store == nil) {
		q.take(w)
		q.armFastLocked()
		q.mu.Unlock()
		return
	}
	if !q.enter(w) {
		return
	}
	q.reserve()
}

// position returns the state as seen by what was handed out.
func (q *Sequence) position() State {
	s := q.stored
	s.Last, s.Called = q.last, q.called
	return s
}

// take serves w from the reserved values, or in memory from the sequence
// itself. The caller holds mu and has checked that there are any.
func (q *Sequence) take(w *waiter) {
	s := &q.stored
	inc := s.Increment
	w.id, w.epoch, w.inc = s.ID, q.epoch, inc
	if q.store == nil {
		s.Last, s.Called = q.last, q.called
		if w.first, w.err = s.next(q.name); w.err != nil {
			return
		}
		w.n = s.run(w.first, w.want)
	} else {
		w.first, w.n = q.last, min(w.want, q.left)
		if q.called {
			w.first += inc
		}
		q.left -= w.n
	}
	q.last, q.called = w.first+(w.n-1)*inc, true
}

// enter makes the caller the leader, waiting behind the current one. It
// returns false when w's draw was served meanwhile. mu is held on entry and
// when it returns true.
func (q *Sequence) enter(w *waiter) bool {
	q.disarmFastLocked()
	w.next, w.lead = nil, false
	if q.busy {
		if w.wake == nil {
			w.wake = make(chan struct{}, 1)
		}
		if q.tail == nil {
			q.head = w
		} else {
			q.tail.next = w
		}
		q.tail = w
		q.mu.Unlock()
		<-w.wake
		if !w.lead {
			return false
		}
		q.mu.Lock()
		return true
	}
	q.busy = true
	if w.want > 0 {
		q.head, q.tail = w, w
	}
	return true
}

// leave hands leadership to the next in line. The caller holds mu.
func (q *Sequence) leave() {
	w := q.head
	if w == nil {
		q.busy = false
		return
	}
	w.lead = true
	if w.want == 0 {
		q.pop()
	}
	w.wake <- struct{}{}
}

func (q *Sequence) pop() *waiter {
	w := q.head
	if q.head = w.next; q.head == nil {
		q.tail = nil
	}
	return w
}

// reserve serves the queue's leading draws, the caller's first, with one
// store write. The caller leads and holds mu; both are released.
func (q *Sequence) reserve() {
	leader := q.head
	var want int64
	for w := q.head; w != nil && w.want > 0; w = w.next {
		want += w.want
	}
	var err error
	if q.dropped {
		err = q.notFound()
	} else if q.left == 0 && q.store != nil {
		err = q.extend(max(want, q.stored.Cache, q.store.Ahead()))
	}
	for {
		w := q.head
		if err != nil {
			w.err = err
		} else {
			q.take(w)
		}
		q.pop()
		if w != leader {
			w.wake <- struct{}{}
		}
		// A sequence that ends early serves whom it can: the next leader
		// finds the bound, or starts the next cycle.
		if q.head == nil || q.head.want == 0 || err == nil && q.store != nil && q.left == 0 {
			break
		}
	}
	q.leave()
	q.armFastLocked()
	q.mu.Unlock()
}

// extend stores a reservation of up to want values that stops at the
// sequence's bound. The caller leads and holds mu, which is released during
// the write.
func (q *Sequence) extend(want int64) error {
	for range maxRebases {
		next := q.position()
		first, err := next.next(q.name)
		if err != nil {
			return err
		}
		n := next.run(first, want)
		next.Last, next.Called = first+(n-1)*next.Increment, true
		applied, err := q.swap(context.Background(), next)
		if err != nil {
			return err
		}
		if applied {
			q.last, q.called, q.left = first, false, n
			return nil
		}
		if q.dropped {
			return q.notFound()
		}
	}
	return fmt.Errorf("%w: sequence %q kept moving on other gateways", ErrBusy, q.name)
}

// swap stores next over the state last seen. If another gateway changed the
// sequence, it adopts the change and reports false.
func (q *Sequence) swap(ctx context.Context, next State) (bool, error) {
	prior := q.stored
	q.mu.Unlock()
	stored, applied, found, err := q.store.Swap(ctx, q.name, prior, next)
	q.mu.Lock()
	if err != nil {
		return false, err
	}
	if !applied && !found {
		q.dropped = true
		q.droppedAtomic.Store(true)
		return false, nil
	}
	q.stored = stored
	q.idAtomic.Store(stored.ID)
	if !applied {
		q.moved()
	}
	return applied, nil
}

// moved continues from the stored position.
func (q *Sequence) moved() {
	q.last, q.called, q.left = q.stored.Last, q.stored.Called, 0
	q.epoch++
}

func (q *Sequence) notFound() error { return fmt.Errorf("%w: %q", ErrNotFound, q.name) }

// giveBack returns the n values that follow value, the unused end of a run
// drawn at epoch. They come up again next if nothing happened to q since;
// otherwise they stay a gap.
func (q *Sequence) giveBack(epoch uint64, value, n, inc int64) {
	q.mu.Lock()
	q.disarmFastLocked()
	if !q.busy && q.epoch == epoch && q.last == value+n*inc {
		q.last = value
		if q.store != nil && max(q.stored.Cache, q.store.Ahead()) > 1 {
			q.left += n
		}
		// A store that reserves one value at a time keeps none here: other
		// gateways order their values after the reservation. The next write
		// moves the position back, unless one of them moved it on.
	}
	q.armFastLocked()
	q.mu.Unlock()
}

// Lock keeps every other user of q waiting until Unlock, so a caller can
// store a change of q next to other state. While locked, Position is the
// sequence's exact position and values reserved but not handed out are kept
// back.
func (q *Sequence) Lock() {
	var w waiter
	q.mu.Lock()
	q.enter(&w)
	q.mu.Unlock()
}

func (q *Sequence) Unlock() {
	q.mu.Lock()
	q.leave()
	q.armFastLocked()
	q.mu.Unlock()
}

// Position returns the definition with the position of the values handed
// out.
func (q *Sequence) Position() State {
	q.mu.Lock()
	q.disarmFastLocked()
	pos := q.position()
	q.armFastLocked()
	q.mu.Unlock()
	return pos
}

// Reset makes state, which the caller has stored, the sequence's state.
// The caller holds Lock.
func (q *Sequence) Reset(state State) {
	q.mu.Lock()
	q.disarmFastLocked()
	q.stored = state
	q.idAtomic.Store(state.ID)
	q.moved()
	q.mu.Unlock()
}

// Observe tells q the stored state, which another gateway may have moved.
func (q *Sequence) Observe(state State) {
	q.Lock()
	q.mu.Lock()
	if state != q.stored {
		q.stored = state
		q.idAtomic.Store(state.ID)
		q.moved()
	}
	q.leave()
	q.armFastLocked()
	q.mu.Unlock()
}

// Drop makes every later use fail with ErrNotFound. The caller holds Lock.
func (q *Sequence) Drop() {
	q.mu.Lock()
	q.disarmFastLocked()
	q.dropped, q.left = true, 0
	q.droppedAtomic.Store(true)
	q.mu.Unlock()
}

// Change stores the state change derives from the sequence's position,
// starting over if another gateway moved it.
func (q *Sequence) Change(ctx context.Context, change func(State) (State, error)) error {
	var w waiter
	q.mu.Lock()
	q.enter(&w)
	defer func() {
		q.leave()
		q.armFastLocked()
		q.mu.Unlock()
	}()
	for range maxRebases {
		if q.dropped {
			return q.notFound()
		}
		next, err := change(q.position())
		if err != nil {
			return err
		}
		if q.store == nil {
			q.stored = next
			q.idAtomic.Store(next.ID)
			q.moved()
			return nil
		}
		applied, err := q.swap(ctx, next)
		if err != nil {
			return err
		}
		if applied {
			q.moved()
			return nil
		}
	}
	return fmt.Errorf("%w: sequence %q kept moving on other gateways", ErrBusy, q.name)
}

// Set is setval.
func (q *Sequence) Set(ctx context.Context, value int64, called bool) error {
	return q.Change(ctx, func(s State) (State, error) {
		if value < s.MinValue || value > s.MaxValue {
			return s, fmt.Errorf("%w: setval: value %d is out of bounds for sequence %q (%d..%d)", ErrOutOfRange, value, q.name, s.MinValue, s.MaxValue)
		}
		s.Last, s.Called = value, called
		return s, nil
	})
}
