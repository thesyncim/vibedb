package driver

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibemem/scratchlease"
)

// databaseLock is the database's lock. Statements that change one table may
// give it up before their rows are durable and wait for the sync without it, so
// clients that write at the same time share syncs. Readers do not see such held
// rows, and every other holder of the exclusive lock finds them settled.
type databaseLock struct {
	sync.RWMutex
	// held are the tables that may have held rows. listing guards it from other
	// holders of the shared lock.
	held    []*durable.Table
	listing sync.Mutex
	// freeing guards the list and all sends. The fast path checks waiting
	// before touching it. The database retains at most 64 idle waiters.
	waiting atomic.Int32
	freeing sync.Mutex
	waiters *lockWaiter
	idle    scratchlease.Elastic[lockWaiter]
}

type lockWaiter struct {
	prev, next *lockWaiter
	wake       chan struct{}
	timer      *time.Timer
}

func (l *databaseLock) Lock() {
	l.RWMutex.Lock()
	l.settle(nil)
}

func (l *databaseLock) TryLock() bool {
	if !l.RWMutex.TryLock() {
		return false
	}
	l.settle(nil)
	return true
}

func (l *databaseLock) Unlock() {
	l.RWMutex.Unlock()
	l.wake()
}

func (l *databaseLock) RUnlock() {
	l.RWMutex.RUnlock()
	l.wake()
}

// wake lets the waiting statements try again. A waiter counts itself before
// its last try, so either that try or this load sees the other.
func (l *databaseLock) wake() {
	if l.waiting.Load() == 0 {
		return
	}
	l.freeing.Lock()
	for w := l.waiters; w != nil; w = w.next {
		// Releases coalesce until the waiter retries.
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
	l.freeing.Unlock()
}

// Only blocked statements borrow a waiter. A queued write turn and a
// lock acquisition can never own the same waiter at the same time.
func (l *databaseLock) takeWaiter() *lockWaiter {
	if w := l.idle.Get(); w != nil {
		return w
	}
	return &lockWaiter{wake: make(chan struct{}, 1)}
}

// Ordinary contexts wake through Done. Only the extra cooperative flag
// needs a timer, even if the underlying context also has a Done channel.
func (w *lockWaiter) poll(ctx context.Context) <-chan time.Time {
	if !contextNeedsPoll(ctx) {
		return nil
	}
	if w.timer == nil {
		w.timer = time.NewTimer(contextLockPoll)
	} else {
		w.timer.Reset(contextLockPoll)
	}
	return w.timer.C

}

// The last sender must have relinquished w before its owner releases it.
func (l *databaseLock) releaseWaiter(w *lockWaiter) {
	if w.timer != nil {
		w.timer.Stop()
	}
	select {
	case <-w.wake:
	default:
	}
	l.idle.Put(w)
}

// await calls try until it succeeds, after every release of the lock, or until
// ctx is cancelled. It does not queue for the lock: a queued writer would keep
// new readers out for as long as the slowest reader runs.
func (l *databaseLock) await(ctx context.Context, try func() bool) error {
	w := l.takeWaiter()
	poll := w.poll(ctx)
	l.freeing.Lock()
	w.next = l.waiters
	if w.next != nil {
		w.next.prev = w
	}
	l.waiters = w
	l.waiting.Add(1)
	l.freeing.Unlock()
	defer l.leave(w)
	for {
		if err := contextCancellationError(ctx); err != nil {
			return err
		}
		if try() {
			return nil
		}
		select {
		case <-w.wake:
		case <-ctx.Done():
		case <-poll:
			w.timer.Reset(contextLockPoll)
		}
	}
}

// leave unlinks on acquisition, cancellation or panic. No sender can reach w
// after unlinking, so its owner can drain any pending wake before reuse.
func (l *databaseLock) leave(w *lockWaiter) {
	l.freeing.Lock()
	if w.prev == nil {
		l.waiters = w.next
	} else {
		w.prev.next = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	}
	l.waiting.Add(-1)
	l.freeing.Unlock()
	w.prev, w.next = nil, nil
	l.releaseWaiter(w)
}

// settle makes held rows durable in every table but one. A sync that fails
// leaves its table refusing writes, so the caller meets the error there.
func (l *databaseLock) settle(except *durable.Table) {
	kept := l.held[:0]
	for _, table := range l.held {
		if table == except {
			kept = append(kept, table)
		} else {
			_ = table.Settle()
		}
	}
	clear(l.held[len(kept):])
	l.held = kept
}

// list notes that table may have held rows.
func (l *databaseLock) list(table *durable.Table) {
	l.listing.Lock()
	if !slices.Contains(l.held, table) {
		l.held = append(l.held, table)
	}
	l.listing.Unlock()
}

// holdWritesLocked lets the statement's changes to t become durable after the
// lock is given up, by unlockWriter. It settles what the statement would not
// expect to find held, and reports whether t's changes are held.
func (d *database) holdWritesLocked(name string, t *table) bool {
	if t.collection == nil || t.isColumnar() || d.catalog.hasReplicatedShardStore() ||
		d.stageHasDerivedIndexesLocked(name) {
		d.mu.settle(nil)
		return false
	}
	if len(t.meta.ForeignKeys) != 0 || d.hasReferencingForeignKeysLocked(name) {
		// A row must not outlive the parent it was checked against, nor a
		// child be missed.
		d.mu.settle(t.collection)
	}
	d.mu.list(t.collection)
	t.collection.HoldAcks()
	return true
}

// unlockWriter gives up the lock. If held is not nil it then waits until the
// statement's changes to it, and those the statement read, are durable.
func (d *database) unlockWriter(held *table, err error) error {
	if held == nil {
		d.mu.Unlock()
		return err
	}
	ack := held.collection.TakeAck()
	d.mu.Unlock()
	if ackErr := ack.Wait(); err == nil {
		err = ackErr
	}
	return err
}

// claimTable makes the caller, which holds d.mu for reading, the only writer of
// t until releaseTable: every other writer holds d.mu exclusively or claims t.
// What it checks therefore still holds when it writes. It must queue the
// conflicts of its write before it gives up d.mu.
func (d *database) claimTable(t *table) {
	t.claim.Lock()
	d.mu.list(t.collection)
	t.collection.HoldAcks()
}

// releaseTable ends claimTable. The caller waits for the acknowledgement
// after it has given up d.mu.
func (t *table) releaseTable() durable.WriteAck {
	ack := t.collection.TakeAck()
	t.claim.Unlock()
	return ack
}
