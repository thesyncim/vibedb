package distributedtxn

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// leaseRecordingStore records the leases and waits the transaction asks the
// shards for. A blocking acquire on parkKey ends its park at the requested
// wait (the shard's wait deadline) parks times, moving the fake wall by that
// wait, before the lock is granted.
type leaseRecordingStore struct {
	*MemoryParticipantStore
	wall *fakeWallClock

	mu         sync.Mutex
	acquireTTL []time.Duration
	renewTTL   []time.Duration
	parkWaits  []time.Duration
	parkKey    string
	parks      int
	lost       bool
}

func (s *leaseRecordingStore) AcquireRowLocks(ctx context.Context, groupID uint64, txnID uint64, ownerTS hlc.Timestamp, req RowLockAcquireRequest) (RowLockResult, error) {
	s.mu.Lock()
	s.acquireTTL = append(s.acquireTTL, req.LeaseTTL)
	busy := len(req.Keys) == 1 && string(req.Keys[0]) == s.parkKey && s.parks > 0
	if busy && req.WaitMode == RowLockWaitNoWait {
		s.mu.Unlock()
		return RowLockResult{}, ErrRowLocked
	}
	park := busy && req.WaitMode == RowLockWaitBlock
	if park {
		s.parks--
		s.parkWaits = append(s.parkWaits, req.WaitTimeout)
	}
	s.mu.Unlock()
	if park {
		s.wall.Advance(req.WaitTimeout)
		return RowLockResult{}, ErrRowLocked
	}
	return s.MemoryParticipantStore.AcquireRowLocks(ctx, groupID, txnID, ownerTS, req)
}

func (s *leaseRecordingStore) RenewRowLocks(ctx context.Context, groupID uint64, txnID uint64, leaseTTL time.Duration) (bool, error) {
	s.mu.Lock()
	s.renewTTL = append(s.renewTTL, leaseTTL)
	lost := s.lost
	s.mu.Unlock()
	if lost {
		return false, nil
	}
	return s.MemoryParticipantStore.RenewRowLocks(ctx, groupID, txnID, leaseTTL)
}

func (s *leaseRecordingStore) renewals() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.renewTTL)
}

func newLeaseRecordingCoordinator(t *testing.T, idle time.Duration) (*InteractiveCoordinator, *leaseRecordingStore) {
	t.Helper()
	wall := newFakeWallClock(time.Unix(1_700_000_000, 0).UTC())
	store := &leaseRecordingStore{MemoryParticipantStore: NewMemoryParticipantStore(), wall: wall}
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(func() int64 { return wall.Now().UnixNano() }, 50*time.Millisecond),
		Decisions:    NewMemoryDecisionStore(),
		Participants: store,
		IdleTimeout:  idle,
		Now:          wall.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	return coord, store
}

// TestRowLockLeaseCoversIdleWindowInline: a row lock's lease is the idle
// window plus a quarter, and the transaction renews it inline, on a touch,
// only once what is left no longer covers a full window. There is no
// renewal goroutine: with no touch, nothing renews.
func TestRowLockLeaseCoversIdleWindowInline(t *testing.T) {
	ctx := context.Background()
	const idle = 8 * time.Second
	coord, store := newLeaseRecordingCoordinator(t, idle)
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.RenewRowLocksIfDue(ctx); err != nil || store.renewals() != 0 {
		t.Fatalf("lock-free renew: err=%v renewals=%d", err, store.renewals())
	}
	if _, err := tx.AcquireRowLocks(ctx, 1, [][]byte{[]byte("row")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); err != nil {
		t.Fatal(err)
	}
	if got := store.acquireTTL[0]; got != idle+idle/4 {
		t.Fatalf("acquire lease = %v, want %v", got, idle+idle/4)
	}
	store.wall.Advance(idle / 8)
	if err := tx.RenewRowLocksIfDue(ctx); err != nil || store.renewals() != 0 {
		t.Fatalf("renewed while the lease still covers the window: err=%v renewals=%d", err, store.renewals())
	}
	store.wall.Advance(idle / 4)
	if err := tx.RenewRowLocksIfDue(ctx); err != nil || store.renewals() != 1 {
		t.Fatalf("due renew: err=%v renewals=%d", err, store.renewals())
	}
	if got := store.renewTTL[0]; got != idle+idle/4 {
		t.Fatalf("renew lease = %v, want %v", got, idle+idle/4)
	}
	if err := tx.RenewRowLocksIfDue(ctx); err != nil || store.renewals() != 1 {
		t.Fatalf("renewed again right after a renewal: err=%v renewals=%d", err, store.renewals())
	}

	// A read is a touch: it renews when due.
	store.wall.Advance(idle/4 + time.Millisecond)
	if _, _, err := tx.Read(ctx, 1, []byte("other")); err != nil || store.renewals() != 2 {
		t.Fatalf("read touch: err=%v renewals=%d", err, store.renewals())
	}

	// A shard that no longer holds the locks (a lapsed lease, a new
	// leader) is not fatal: commit digest-checks the locked rows. The
	// lease still moves on, so the next renewal is a quarter window away
	// and touches in between send nothing.
	store.mu.Lock()
	store.lost = true
	store.mu.Unlock()
	store.wall.Advance(idle/4 + time.Millisecond)
	if err := tx.RenewRowLocksIfDue(ctx); err != nil || store.renewals() != 3 {
		t.Fatalf("inactive renew: err=%v renewals=%d", err, store.renewals())
	}
	for range 4 {
		if _, _, err := tx.Read(ctx, 1, []byte("other")); err != nil {
			t.Fatalf("read after an inactive renewal: %v", err)
		}
	}
	if got := store.renewals(); got != 3 {
		t.Fatalf("renewals after touches = %d, want 3", got)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Without idle expiry the window is DefaultRowLockLeaseTTL.
	coord, store = newLeaseRecordingCoordinator(t, 0)
	tx, err = coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.AcquireRowLocks(ctx, 1, [][]byte{[]byte("row")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); err != nil {
		t.Fatal(err)
	}
	if got, want := store.acquireTTL[0], DefaultRowLockLeaseTTL+DefaultRowLockLeaseTTL/4; got != want {
		t.Fatalf("lease without idle expiry = %v, want %v", got, want)
	}
}

// TestRowLockWaiterRenewsOwnLeaseWhileParked: a waiter that already holds
// locks parks behind a holder for longer than its own lease. Each park ends
// at the waiter's renewal point (a deadline, not a poll), the waiter renews
// its locks and parks again, and its locks are never lost while it waits;
// the caller's lock timeout is unchanged.
func TestRowLockWaiterRenewsOwnLeaseWhileParked(t *testing.T) {
	ctx := context.Background()
	const idle = 8 * time.Second
	coord, store := newLeaseRecordingCoordinator(t, idle)
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.AcquireRowLocks(ctx, 1, [][]byte{[]byte("mine")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	store.parkKey, store.parks = "busy", 3
	store.mu.Unlock()
	res, err := tx.AcquireRowLocks(ctx, 1, [][]byte{[]byte("busy")}, RowLockStrengthUpdate, RowLockWaitBlock, time.Hour)
	if err != nil || res.AcquiredCount != 1 {
		t.Fatalf("acquire after parks: res=%+v err=%v", res, err)
	}
	store.mu.Lock()
	waits := append([]time.Duration(nil), store.parkWaits...)
	store.mu.Unlock()
	if len(waits) != 3 {
		t.Fatalf("parks = %d, want 3", len(waits))
	}
	for i, w := range waits {
		if w <= 0 || w > idle/4 {
			t.Fatalf("park %d waited %v, want a bound at the renewal point (<= %v)", i, w, idle/4)
		}
	}
	// Every park after the first started from a renewal.
	if got := store.renewals(); got < 2 {
		t.Fatalf("renewals while parked = %d, want >= 2", got)
	}
	if err := tx.RenewRowLocksIfDue(ctx); err != nil {
		t.Fatalf("waiter's locks after parking: %v", err)
	}

	// The caller's own timeout still ends the wait.
	store.mu.Lock()
	store.parkKey, store.parks = "busy2", 1<<20
	store.mu.Unlock()
	if _, err := tx.AcquireRowLocks(ctx, 1, [][]byte{[]byte("busy2")}, RowLockStrengthUpdate, RowLockWaitBlock, idle); !errors.Is(err, ErrRowLocked) {
		t.Fatalf("lock timeout err = %v, want ErrRowLocked", err)
	}
}

// TestBeginSettlesAbandonedTransaction: with no reaper, an idle-expired
// transaction that no owner touch or conflict meets is settled by later
// Begins: each Begin checks the shard its new ID joins, and sequential IDs
// visit every shard in turn.
func TestBeginSettlesAbandonedTransaction(t *testing.T) {
	ctx := context.Background()
	const idle = 8 * time.Second
	coord, store := newLeaseRecordingCoordinator(t, idle)
	abandoned, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := abandoned.AcquireRowLocks(ctx, 1, [][]byte{[]byte("row")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); err != nil {
		t.Fatal(err)
	}
	store.wall.Advance(idle + time.Second)
	for i := 0; i < activeTxnShards; i++ {
		tx, err := coord.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := coord.ReapedCount(); got != 1 {
		t.Fatalf("reaped = %d, want the abandoned transaction settled by Begin", got)
	}
	if !abandoned.Completed() {
		t.Fatal("abandoned transaction still active")
	}
	// Its lock was released: another transaction takes it without waiting.
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := tx.AcquireRowLocks(ctx, 1, [][]byte{[]byte("row")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); err != nil || res.AcquiredCount != 1 {
		t.Fatalf("acquire after settle: res=%+v err=%v", res, err)
	}
}
