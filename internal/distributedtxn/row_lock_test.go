package distributedtxn

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func newRowLockTestCoordinator(t *testing.T, idleTimeout time.Duration) (*InteractiveCoordinator, *MemoryParticipantStore, *time.Time) {
	t.Helper()
	clock := hlc.NewClock(nil, 5*time.Millisecond)
	now := time.Unix(1_700_000_000, 0)
	store := NewMemoryParticipantStore()
	decisions := NewMemoryDecisionStore()
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        clock,
		Decisions:    decisions,
		Participants: store,
		IdleTimeout:  idleTimeout,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	return coord, store, &now
}

func TestInteractiveTxnRowLocksSavepointCommitRollbackReap(t *testing.T) {
	coord, store, now := newRowLockTestCoordinator(t, 5*time.Second)
	ctx := t.Context()

	ts0 := coord.Clock().Now()
	store.DirectPut(1, []byte("k1"), []byte("v1"), ts0)
	store.DirectPut(1, []byte("k2"), []byte("v2"), ts0)
	store.DirectPut(2, []byte("k3"), []byte("v3"), ts0)

	tx1, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	tx2, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}

	// 1. Tx1 locks k1 before savepoint, then locks k2 after savepoint.
	res, err := tx1.AcquireRowLocks(ctx, 1, [][]byte{[]byte("k1")}, RowLockStrengthUpdate, RowLockWaitBlock, 0)
	if err != nil || res.AcquiredCount != 1 {
		t.Fatalf("tx1 lock k1: res=%+v err=%v", res, err)
	}
	if tx1.IsClean() {
		t.Fatal("tx1 with row locks should not be clean")
	}
	if err := tx1.Savepoint(context.Background(), "sp1"); err != nil {
		t.Fatalf("savepoint: %v", err)
	}
	res, err = tx1.AcquireRowLocks(ctx, 1, [][]byte{[]byte("k2")}, RowLockStrengthUpdate, RowLockWaitBlock, 0)
	if err != nil || res.AcquiredCount != 1 {
		t.Fatalf("tx1 lock k2: res=%+v err=%v", res, err)
	}

	// Both k1 and k2 reject tx2 NOWAIT.
	if _, err := tx2.AcquireRowLocks(ctx, 1, [][]byte{[]byte("k1")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); !errors.Is(err, ErrRowLocked) {
		t.Fatalf("tx2 nowait k1 = %v, want ErrRowLocked", err)
	}
	if _, err := tx2.AcquireRowLocks(ctx, 1, [][]byte{[]byte("k2")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); !errors.Is(err, ErrRowLocked) {
		t.Fatalf("tx2 nowait k2 = %v, want ErrRowLocked", err)
	}

	// 2. ROLLBACK TO sp1 releases k2 while keeping k1 locked!
	if err := tx1.RollbackTo(context.Background(), "sp1"); err != nil {
		t.Fatalf("RollbackTo sp1: %v", err)
	}
	if _, err := tx2.AcquireRowLocks(ctx, 1, [][]byte{[]byte("k1")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); !errors.Is(err, ErrRowLocked) {
		t.Fatalf("k1 should still be locked after RollbackTo: %v", err)
	}
	// SKIP LOCKED on [k1, k2] should skip k1 and acquire k2!
	skipRes, err := tx2.AcquireRowLocks(ctx, 1, [][]byte{[]byte("k1"), []byte("k2")}, RowLockStrengthUpdate, RowLockWaitSkipLocked, 0)
	if err != nil || skipRes.AcquiredCount != 1 || skipRes.Acquired(0) || !skipRes.Acquired(1) {
		t.Fatalf("tx2 skip locked = %+v err=%v", skipRes, err)
	}

	// 3. Cross-shard Wait-Die: tx2 (younger, holds k2) waits on k1 -> ErrDeadlockDetected!
	if _, err := tx2.AcquireRowLocks(ctx, 1, [][]byte{[]byte("k1")}, RowLockStrengthUpdate, RowLockWaitBlock, 200*time.Millisecond); !errors.Is(err, ErrDeadlockDetected) {
		t.Fatalf("younger tx2 with prior lock on k1 = %v, want ErrDeadlockDetected", err)
	}

	// 4. Tx2 rollback releases k2; tx1 locks k3 on shard 2 (read-only shard) and writes k1 on shard 1 -> Commit releases BOTH shards!
	if err := tx2.Rollback(ctx); err != nil {
		t.Fatalf("tx2 rollback: %v", err)
	}
	if _, err := tx1.AcquireRowLocks(ctx, 2, [][]byte{[]byte("k3")}, RowLockStrengthShare, RowLockWaitBlock, 0); err != nil {
		t.Fatalf("tx1 lock k3 on shard 2: %v", err)
	}
	if err := tx1.Put(ctx, 1, []byte("k1"), []byte("v1-updated")); err != nil {
		t.Fatalf("tx1 put k1: %v", err)
	}
	if _, err := tx1.Commit(ctx); err != nil {
		t.Fatalf("tx1 commit: %v", err)
	}

	// Both k1 (shard 1) and k3 (shard 2) must be unlocked now!
	tx3, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx3: %v", err)
	}
	if _, err := tx3.AcquireRowLocks(ctx, 1, [][]byte{[]byte("k1")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); err != nil {
		t.Fatalf("k1 should be unlocked after tx1 commit: %v", err)
	}
	if _, err := tx3.AcquireRowLocks(ctx, 2, [][]byte{[]byte("k3")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); err != nil {
		t.Fatalf("k3 should be unlocked after tx1 commit: %v", err)
	}

	// 5. Settling an idle-expired transaction on touch releases its locks.
	*now = now.Add(10 * time.Second)
	coord.SafeGCTimestamp(context.Background(), 0)
	if reaped := coord.ReapedCount(); reaped != 1 {
		t.Fatalf("reaped = %d, want 1", reaped)
	}
	tx4, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx4: %v", err)
	}
	defer tx4.Rollback(ctx)
	if _, err := tx4.AcquireRowLocks(ctx, 1, [][]byte{[]byte("k1")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); err != nil {
		t.Fatalf("k1 should be unlocked after tx3 reap: %v", err)
	}
}

func TestInteractiveTxnRowLockWriteGateBlocksConflictingCommit(t *testing.T) {
	coord, store, _ := newRowLockTestCoordinator(t, 0)
	ctx := t.Context()

	store.DirectPut(1, []byte("k1"), []byte("v1"), coord.Clock().Now())

	tx1, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	if _, err := tx1.AcquireRowLocks(ctx, 1, [][]byte{[]byte("k1")}, RowLockStrengthUpdate, RowLockWaitBlock, 0); err != nil {
		t.Fatalf("tx1 lock k1: %v", err)
	}

	tx2, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	if err := tx2.Put(ctx, 1, []byte("k1"), []byte("v2")); err != nil {
		t.Fatalf("tx2 put k1: %v", err)
	}

	// Tx2 commit must block while tx1 holds FOR UPDATE lock, and fail with ErrRowLocked on short timeout.
	shortCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancel()
	if _, err := tx2.Commit(shortCtx); !errors.Is(err, ErrRowLocked) {
		t.Fatalf("tx2 commit while k1 locked = %v, want ErrRowLocked", err)
	}

	// Once tx1 rolls back, a new writer commits immediately.
	if err := tx1.Rollback(ctx); err != nil {
		t.Fatalf("tx1 rollback: %v", err)
	}
	tx3, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx3: %v", err)
	}
	if err := tx3.Put(ctx, 1, []byte("k1"), []byte("v3")); err != nil {
		t.Fatalf("tx3 put k1: %v", err)
	}
	if _, err := tx3.Commit(ctx); err != nil {
		t.Fatalf("tx3 commit after tx1 rollback: %v", err)
	}
}

func TestInteractiveRowLockWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := NewMemoryParticipantStore()
		ctx := t.Context()
		key := []byte("row")
		acquire := func(id uint64, strength RowLockStrength) error {
			_, err := store.AcquireRowLocks(ctx, 1, id, hlc.Timestamp{WallTime: int64(id)}, RowLockAcquireRequest{
				Keys: [][]byte{key}, Strength: strength, WaitMode: RowLockWaitBlock,
			})
			return err
		}
		if err := acquire(1, RowLockStrengthKeyShare); err != nil {
			t.Fatal(err)
		}
		if err := acquire(2, RowLockStrengthShare); err != nil {
			t.Fatal(err)
		}

		// NO KEY UPDATE only conflicts with SHARE here. Staging a write
		// must wait on both holders, even on the same row.
		locked := make(chan error, 1)
		go func() { locked <- acquire(3, RowLockStrengthNoKeyUpdate) }()
		writeCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		staged := make(chan error, 1)
		go func() {
			staged <- store.StageIntents(writeCtx, 1, 4, hlc.Timestamp{WallTime: 4}, hlc.Timestamp{WallTime: 5},
				[]WriteIntent{{Op: WriteOpPut, Key: key, Value: []byte("new")}})
		}()
		synctest.Wait()
		table := store.getGroup(1).locks.Load()
		if !slices.Equal(table.waitingOn.getOrZero(3), []uint64{2}) || !slices.Equal(table.waitingOn.getOrZero(4), []uint64{1, 2}) {
			t.Fatalf("unexpected blockers %v", table.waitingOn)
		}
		cancel()
		if err := <-staged; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled write returned %v", err)
		}
		if err := store.ReleaseRowLocks(ctx, 1, 2, nil); err != nil {
			t.Fatal(err)
		}
		if err := <-locked; err != nil {
			t.Fatal(err)
		}
		if table.waitingOn.len() != 0 || store.PendingIntentCount(1) != 0 {
			t.Fatal("canceled write left a wait edge or intent")
		}
		for _, id := range []uint64{1, 3} {
			if err := store.ReleaseRowLocks(ctx, 1, id, nil); err != nil {
				t.Fatal(err)
			}
		}
		if table.active.Load() != 0 {
			t.Fatal("released row still has a waiter")
		}
	})
}

func TestInteractiveRowLockWaitDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := NewMemoryParticipantStore()
		key := []byte("row")
		req := RowLockAcquireRequest{
			Keys: [][]byte{key, key}, Strength: RowLockStrengthUpdate, LeaseTTL: 2 * time.Second,
		}
		acquire := func(id uint64) (RowLockResult, error) {
			return store.AcquireRowLocks(t.Context(), 1, id, hlc.Timestamp{WallTime: int64(id)}, req)
		}
		if _, err := acquire(1); err != nil {
			t.Fatal(err)
		}
		req.WaitMode = RowLockWaitSkipLocked
		if result, err := acquire(2); err != nil || result.AcquiredCount != 0 || result.Acquired(0) || result.Acquired(1) {
			t.Fatalf("skip locked got %+v, %v", result, err)
		}
		req.WaitMode = RowLockWaitBlock
		req.WaitTimeout = time.Second
		if _, err := acquire(2); !errors.Is(err, ErrRowLocked) {
			t.Fatalf("request deadline returned %v", err)
		}
		req.WaitTimeout = 2 * time.Second
		if result, err := acquire(2); err != nil || result.AcquiredCount != 2 || !result.Acquired(0) || !result.Acquired(1) {
			t.Fatalf("lease expiry got %+v, %v", result, err)
		}
	})
}
