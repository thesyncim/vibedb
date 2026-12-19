package distributedtxn

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

type fakeWallClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeWallClock(start time.Time) *fakeWallClock {
	return &fakeWallClock{now: start}
}

func (c *fakeWallClock) Now() time.Time {
	c.mu.Lock()
	t := c.now
	c.mu.Unlock()
	return t
}

func (c *fakeWallClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	c.now = c.now.Add(d)
	t := c.now
	c.mu.Unlock()
	return t
}

type trackingParticipantStore struct {
	*MemoryParticipantStore

	mu             sync.Mutex
	abortResolves  map[uint64][]uint64
	stageEntered   chan uint64
	stageRelease   chan struct{}
	stageHookTxnID uint64
	stageHookOnce  sync.Once
}

func newTrackingParticipantStore() *trackingParticipantStore {
	return &trackingParticipantStore{
		MemoryParticipantStore: NewMemoryParticipantStore(),
		abortResolves:          make(map[uint64][]uint64),
	}
}

func (s *trackingParticipantStore) StageIntents(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, intents []WriteIntent) error {
	if s.stageHookTxnID != 0 && txnID == s.stageHookTxnID {
		s.stageHookOnce.Do(func() {
			if s.stageEntered != nil {
				s.stageEntered <- txnID
			}
		})
		if s.stageRelease != nil {
			<-s.stageRelease
		}
	}
	return s.MemoryParticipantStore.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents)
}

func (s *trackingParticipantStore) ResolveIntent(ctx context.Context, groupID uint64, txnID uint64, commitTS hlc.Timestamp, commit bool) error {
	if !commit {
		s.mu.Lock()
		s.abortResolves[txnID] = append(s.abortResolves[txnID], groupID)
		s.mu.Unlock()
	}
	return s.MemoryParticipantStore.ResolveIntent(ctx, groupID, txnID, commitTS, commit)
}

func (s *trackingParticipantStore) abortResolvedGroups(txnID uint64) []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]uint64, len(s.abortResolves[txnID]))
	copy(out, s.abortResolves[txnID])
	return out
}

func TestInteractiveReaperConfigValidationAndDisabledDefault(t *testing.T) {
	ctx := context.Background()
	clock := hlc.NewClock(nil, 10*time.Millisecond)
	dec := NewMemoryDecisionStore()
	part := NewMemoryParticipantStore()

	if _, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock: clock, Decisions: dec, Participants: part, IdleTimeout: -time.Second,
	}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("negative IdleTimeout err = %v, want ErrInvalidConfig", err)
	}
	if _, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock: clock, Decisions: dec, Participants: part, ReapInterval: -time.Second,
	}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("negative ReapInterval err = %v, want ErrInvalidConfig", err)
	}

	// Zero timeouts keep full backward compatibility: ReapExpired is a no-op.
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock: clock, Decisions: dec, Participants: part,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	defer func() { _ = coord.Close() }()
	coord.StartReaper(ctx)

	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if n := coord.ReapExpired(time.Now().Add(24 * time.Hour)); n != 0 {
		t.Fatalf("ReapExpired with disabled timeouts = %d, want 0", n)
	}
	if coord.ActiveTxnCount() != 1 || coord.ReapedCount() != 0 {
		t.Fatalf("active=%d reaped=%d, want 1/0", coord.ActiveTxnCount(), coord.ReapedCount())
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
}

func TestInteractiveReaperIdleExpiryAdvancesSafeGCTimestamp(t *testing.T) {
	ctx := context.Background()
	hlcWall := atomic.Int64{}
	hlcWall.Store(int64(10 * time.Second))
	maxOffset := 50 * time.Millisecond
	hlcClock := hlc.NewClock(hlcWall.Load, maxOffset)

	t0 := time.Unix(1_700_000_000, 0).UTC()
	wall := newFakeWallClock(t0)

	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlcClock,
		Decisions:    NewMemoryDecisionStore(),
		Participants: NewMemoryParticipantStore(),
		IdleTimeout:  5 * time.Second,
		Now:          wall.Now,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	defer func() { _ = coord.Close() }()

	// tx1 starts at T0 and becomes abandoned.
	tx1, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx1: %v", err)
	}

	// Advance both HLC and wall clock by 3s and open tx2.
	hlcWall.Add(int64(3 * time.Second))
	wall.Advance(3 * time.Second)
	tx2, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx2: %v", err)
	}
	if err := tx2.Put(ctx, 1, []byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("tx2 Put: %v", err)
	}

	// Advance by another 3s (T0+6s): tx1 has been idle 6s (>= 5s), tx2 has been idle 3s (< 5s).
	hlcWall.Add(int64(3 * time.Second))
	now := wall.Advance(3 * time.Second)

	// Before reap, SafeGCTimestamp is pinned to tx1.ReadTS.
	safePinned := coord.SafeGCTimestamp(0)
	if tx1.ReadCut().ReadTS.Less(safePinned) {
		t.Fatalf("before reap: SafeGCTimestamp %v exceeded tx1 ReadTS %v", safePinned, tx1.ReadCut().ReadTS)
	}

	// ReapExpired should reap tx1 only, advancing SafeGCTimestamp to tx2.ReadTS.
	if n := coord.ReapExpired(now); n != 1 {
		t.Fatalf("ReapExpired at T+6s = %d, want 1", n)
	}
	if coord.ActiveTxnCount() != 1 || coord.ReapedCount() != 1 {
		t.Fatalf("active=%d reaped=%d, want 1/1", coord.ActiveTxnCount(), coord.ReapedCount())
	}
	safeAfterTx1 := coord.SafeGCTimestamp(0)
	if !tx1.ReadCut().ReadTS.Less(safeAfterTx1) {
		t.Fatalf("after reaping tx1: SafeGCTimestamp %v did not advance past tx1 ReadTS %v", safeAfterTx1, tx1.ReadCut().ReadTS)
	}
	if tx2.ReadCut().ReadTS.Less(safeAfterTx1) {
		t.Fatalf("after reaping tx1: SafeGCTimestamp %v exceeded active tx2 ReadTS %v", safeAfterTx1, tx2.ReadCut().ReadTS)
	}

	// Advance by another 5s (T0+11s): tx2 is now idle 8s (>= 5s) -> reaped.
	hlcWall.Add(int64(5 * time.Second))
	now = wall.Advance(5 * time.Second)
	if n := coord.ReapExpired(now); n != 1 {
		t.Fatalf("ReapExpired at T+11s = %d, want 1", n)
	}
	if coord.ActiveTxnCount() != 0 || coord.ReapedCount() != 2 {
		t.Fatalf("active=%d reaped=%d, want 0/2", coord.ActiveTxnCount(), coord.ReapedCount())
	}
	safeFinal := coord.SafeGCTimestamp(0)
	wantWall := hlcWall.Load() - int64(maxOffset)
	if safeFinal.WallTime != wantWall {
		t.Fatalf("SafeGCTimestamp after reaping all = %d, want %d", safeFinal.WallTime, wantWall)
	}
}

func TestInteractiveReaperExpiryFollowsProgressNotAge(t *testing.T) {
	ctx := context.Background()
	t0 := time.Unix(1_700_000_000, 0).UTC()
	wall := newFakeWallClock(t0)
	parts := NewMemoryParticipantStore()

	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(nil, 10*time.Millisecond),
		Decisions:    NewMemoryDecisionStore(),
		Participants: parts,
		IdleTimeout:  5 * time.Second,
		Now:          wall.Now,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	defer func() { _ = coord.Close() }()

	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if !tx.StartedAt().Equal(t0) || !tx.LastActivityAt().Equal(t0) {
		t.Fatalf("initial timestamps started=%v last=%v, want %v", tx.StartedAt(), tx.LastActivityAt(), t0)
	}

	// T+4s: Put keeps tx alive.
	now := wall.Advance(4 * time.Second)
	if err := tx.Put(ctx, 1, []byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Put at T+4s: %v", err)
	}
	if !tx.LastActivityAt().Equal(now) {
		t.Fatalf("LastActivityAt = %v, want %v", tx.LastActivityAt(), now)
	}
	if n := coord.ReapExpired(now); n != 0 {
		t.Fatalf("ReapExpired at T+4s = %d, want 0", n)
	}

	// T+8s: Read keeps tx alive (idle 4s < 5s).
	now = wall.Advance(4 * time.Second)
	if n := coord.ReapExpired(now); n != 0 {
		t.Fatalf("ReapExpired at T+8s before Read = %d, want 0", n)
	}
	if _, _, err := tx.Read(ctx, 1, []byte("k1")); err != nil {
		t.Fatalf("Read at T+8s: %v", err)
	}
	if !tx.LastActivityAt().Equal(now) {
		t.Fatalf("LastActivityAt after Read = %v, want %v", tx.LastActivityAt(), now)
	}

	// T+11s: Savepoint, Delete, RollbackTo, ReleaseSavepoint, ReadBatch, ScanPrefix all refresh activity.
	now = wall.Advance(3 * time.Second)
	if err := tx.Savepoint("sp1"); err != nil {
		t.Fatalf("Savepoint at T+11s: %v", err)
	}
	if err := tx.Delete(ctx, 1, []byte("k1")); err != nil {
		t.Fatalf("Delete at T+11s: %v", err)
	}
	if err := tx.RollbackTo("sp1"); err != nil {
		t.Fatalf("RollbackTo at T+11s: %v", err)
	}
	if err := tx.ReleaseSavepoint("sp1"); err != nil {
		t.Fatalf("ReleaseSavepoint at T+11s: %v", err)
	}
	if _, _, err := tx.ReadBatch(ctx, 1, [][]byte{[]byte("k1"), []byte("k2")}); err != nil {
		t.Fatalf("ReadBatch at T+11s: %v", err)
	}
	if _, err := tx.ScanPrefix(ctx, 1, []byte("k")); err != nil {
		t.Fatalf("ScanPrefix at T+11s: %v", err)
	}
	if !tx.LastActivityAt().Equal(now) {
		t.Fatalf("LastActivityAt at T+11s = %v, want %v", tx.LastActivityAt(), now)
	}
	// Passing zero time defaults to coordinator clock (T+11s), which must not reap yet.
	if n := coord.ReapExpired(time.Time{}); n != 0 {
		t.Fatalf("ReapExpired(zero) at T+11s = %d, want 0", n)
	}

	// Nil receiver methods must be safe no-ops.
	var nilCoord *InteractiveCoordinator
	if nilCoord.ReapedCount() != 0 || nilCoord.ReapExpired(now) != 0 {
		t.Fatal("nil coordinator reaper methods did not return 0")
	}
	nilCoord.StartReaper(ctx)
	if err := nilCoord.Close(); err != nil {
		t.Fatalf("nil coordinator Close = %v", err)
	}

	// Keep making progress for an hour, one operation every 4s: the age of
	// the transaction never expires it, only inactivity does.
	for i := 0; i < 900; i++ {
		now = wall.Advance(4 * time.Second)
		if n := coord.ReapExpired(now); n != 0 {
			t.Fatalf("ReapExpired at progress step %d = %d, want 0", i, n)
		}
		if _, _, err := tx.Read(ctx, 1, []byte("k1")); err != nil {
			t.Fatalf("Read at progress step %d: %v", i, err)
		}
	}

	// Idle for the full timeout: now it is reaped.
	now = wall.Advance(5 * time.Second)
	if n := coord.ReapExpired(now); n != 1 {
		t.Fatalf("ReapExpired after idle timeout = %d, want 1", n)
	}
	if coord.ActiveTxnCount() != 0 || coord.ReapedCount() != 1 {
		t.Fatalf("active=%d reaped=%d, want 0/1", coord.ActiveTxnCount(), coord.ReapedCount())
	}
	if _, err := tx.Commit(ctx); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("Commit after idle reap err = %v, want ErrTransactionExpired", err)
	}
}

func TestInteractiveReaperLateOperationsReturnErrTransactionExpired(t *testing.T) {
	ctx := context.Background()
	t0 := time.Unix(1_700_000_000, 0).UTC()
	wall := newFakeWallClock(t0)
	parts := newTrackingParticipantStore()

	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(nil, 10*time.Millisecond),
		Decisions:    NewMemoryDecisionStore(),
		Participants: parts,
		IdleTimeout:  2 * time.Second,
		Now:          wall.Now,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	defer func() { _ = coord.Close() }()

	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Put g1: %v", err)
	}
	if err := tx.Put(ctx, 2, []byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("Put g2: %v", err)
	}
	if err := tx.Savepoint("sp"); err != nil {
		t.Fatalf("Savepoint: %v", err)
	}
	// Also stage an intent on group 1 for tx.ID() to verify participant abort cleanup.
	stageTS := coord.Clock().Now()
	if err := parts.StageIntents(ctx, 1, tx.ID(), tx.ReadCut().ReadTS, stageTS, []WriteIntent{
		{Op: WriteOpPut, Key: []byte("k1"), Value: []byte("v1")},
	}); err != nil {
		t.Fatalf("StageIntents: %v", err)
	}
	if parts.PendingIntentCount(1) != 1 {
		t.Fatalf("PendingIntentCount(1) = %d, want 1", parts.PendingIntentCount(1))
	}

	now := wall.Advance(3 * time.Second)
	if n := coord.ReapExpired(now); n != 1 {
		t.Fatalf("ReapExpired = %d, want 1", n)
	}
	if parts.PendingIntentCount(1) != 0 {
		t.Fatalf("PendingIntentCount(1) after reap = %d, want 0", parts.PendingIntentCount(1))
	}
	if got := parts.abortResolvedGroups(tx.ID()); len(got) != 2 {
		t.Fatalf("abort ResolveIntent groups = %v, want 2 dirty groups", got)
	}

	// Every late operation must fail with ErrTransactionExpired.
	if _, _, err := tx.Read(ctx, 1, []byte("k1")); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("late Read err = %v, want ErrTransactionExpired", err)
	}
	if _, _, err := tx.ReadBatch(ctx, 1, [][]byte{[]byte("k1"), []byte("k2")}); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("late ReadBatch err = %v, want ErrTransactionExpired", err)
	}
	if _, err := tx.ScanPrefix(ctx, 1, []byte("k")); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("late ScanPrefix err = %v, want ErrTransactionExpired", err)
	}
	if err := tx.Put(ctx, 1, []byte("k3"), []byte("v3")); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("late Put err = %v, want ErrTransactionExpired", err)
	}
	if err := tx.Delete(ctx, 1, []byte("k1")); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("late Delete err = %v, want ErrTransactionExpired", err)
	}
	if err := tx.Savepoint("sp2"); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("late Savepoint err = %v, want ErrTransactionExpired", err)
	}
	if err := tx.RollbackTo("sp"); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("late RollbackTo err = %v, want ErrTransactionExpired", err)
	}
	if err := tx.ReleaseSavepoint("sp"); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("late ReleaseSavepoint err = %v, want ErrTransactionExpired", err)
	}
	if _, err := tx.Commit(ctx); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("late Commit err = %v, want ErrTransactionExpired", err)
	}
	if tx.IsClean() {
		t.Fatal("expired txn reported IsClean() == true")
	}
	// Rollback on an expired transaction is idempotent (nil).
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("Rollback on expired txn = %v, want nil", err)
	}
}

func TestInteractiveReaperSkipsMidCommitTransaction(t *testing.T) {
	ctx := context.Background()
	t0 := time.Unix(1_700_000_000, 0).UTC()
	wall := newFakeWallClock(t0)
	parts := newTrackingParticipantStore()
	parts.stageEntered = make(chan uint64, 1)
	parts.stageRelease = make(chan struct{})

	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(nil, 10*time.Millisecond),
		Decisions:    NewMemoryDecisionStore(),
		Participants: parts,
		IdleTimeout:  1 * time.Second,
		Now:          wall.Now,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	defer func() { _ = coord.Close() }()

	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	parts.stageHookTxnID = tx.ID()
	// Touch 2 groups so Commit enters full 2PC (StageIntents).
	if err := tx.Put(ctx, 1, []byte("a"), []byte("1")); err != nil {
		t.Fatalf("Put g1: %v", err)
	}
	if err := tx.Put(ctx, 2, []byte("b"), []byte("2")); err != nil {
		t.Fatalf("Put g2: %v", err)
	}

	commitDone := make(chan error, 1)
	go func() {
		_, err := tx.Commit(ctx)
		commitDone <- err
	}()

	select {
	case <-parts.stageEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Commit to enter StageIntents")
	}

	// Advance time far past IdleTimeout while Commit is in-flight.
	future := wall.Advance(10 * time.Minute)
	if n := coord.ReapExpired(future); n != 0 {
		t.Fatalf("ReapExpired while mid-Commit = %d, want 0", n)
	}
	if coord.ReapedCount() != 0 {
		t.Fatalf("ReapedCount = %d, want 0", coord.ReapedCount())
	}
	if got := parts.abortResolvedGroups(tx.ID()); len(got) != 0 {
		t.Fatalf("reaper aborted mid-Commit txn on groups %v", got)
	}

	// Release Commit and verify it completes cleanly on both groups.
	close(parts.stageRelease)
	if err := <-commitDone; err != nil {
		t.Fatalf("Commit failed after reap sweep: %v", err)
	}
	if coord.ActiveTxnCount() != 0 {
		t.Fatalf("ActiveTxnCount after Commit = %d, want 0", coord.ActiveTxnCount())
	}

	reader, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin reader: %v", err)
	}
	defer func() { _ = reader.Rollback(ctx) }()
	for _, tc := range []struct {
		group uint64
		key   string
		want  string
	}{
		{1, "a", "1"},
		{2, "b", "2"},
	} {
		val, found, err := reader.Read(ctx, tc.group, []byte(tc.key))
		if err != nil || !found || !bytes.Equal(val, []byte(tc.want)) {
			t.Fatalf("Read(%d, %q) = (%q, %v, %v), want (%q, true, nil)", tc.group, tc.key, val, found, err, tc.want)
		}
	}
}

func TestInteractiveReaperBackgroundStartAndClose(t *testing.T) {
	ctx := context.Background()
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(nil, 10*time.Millisecond),
		Decisions:    NewMemoryDecisionStore(),
		Participants: NewMemoryParticipantStore(),
		IdleTimeout:  25 * time.Millisecond,
		ReapInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	coord.StartReaper(ctx)
	// Idempotent second StartReaper must not leak a goroutine.
	coord.StartReaper(ctx)

	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("abandoned"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for coord.ReapedCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if coord.ReapedCount() != 1 || coord.ActiveTxnCount() != 0 {
		t.Fatalf("background reaper did not reap abandoned txn: reaped=%d active=%d", coord.ReapedCount(), coord.ActiveTxnCount())
	}
	if _, err := tx.Commit(ctx); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("Commit after background reap = %v, want ErrTransactionExpired", err)
	}

	// Close is idempotent and stops background reaper cleanly.
	if err := coord.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := coord.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	// StartReaper after Close must be a no-op.
	coord.StartReaper(ctx)
}

func TestInteractiveReaperConcurrentRaceCommitPutReadRollback(t *testing.T) {
	ctx := context.Background()
	t0 := time.Unix(1_700_000_000, 0).UTC()
	wall := newFakeWallClock(t0)
	parts := NewMemoryParticipantStore()

	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(nil, 5*time.Millisecond),
		Decisions:    NewMemoryDecisionStore(),
		Participants: parts,
		IdleTimeout:  10 * time.Millisecond,
		Now:          wall.Now,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	defer func() { _ = coord.Close() }()

	const totalTxns = 64
	type outcome struct {
		txnID     uint64
		key       []byte
		wantVal   []byte
		twoShard  bool
		committed bool
		expired   bool
		rolled    bool
	}
	outcomes := make([]outcome, totalTxns)

	// Start all transactions at T0.
	txns := make([]*InteractiveTxn, totalTxns)
	for i := range totalTxns {
		tx, err := coord.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin[%d]: %v", i, err)
		}
		key := []byte(fmt.Sprintf("race-key-%03d", i))
		val := []byte(fmt.Sprintf("race-val-%03d", i))
		twoShard := i%2 == 1
		if err := tx.Put(ctx, 1, key, val); err != nil {
			t.Fatalf("Put g1[%d]: %v", i, err)
		}
		if twoShard {
			if err := tx.Put(ctx, 2, key, val); err != nil {
				t.Fatalf("Put g2[%d]: %v", i, err)
			}
		}
		txns[i] = tx
		outcomes[i] = outcome{
			txnID:    tx.ID(),
			key:      key,
			wantVal:  val,
			twoShard: twoShard,
		}
	}

	// Advance past IdleTimeout so every active txn is eligible to be reaped.
	reapTime := wall.Advance(time.Second)

	start := make(chan struct{})
	var wg sync.WaitGroup

	// Concurrent reaper goroutines racing with txn Commit/Put/Read/Rollback.
	const reaperWorkers = 4
	for range reaperWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 16 {
				coord.ReapExpired(reapTime)
			}
		}()
	}

	// Concurrent transaction workers.
	for i := range totalTxns {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tx := txns[idx]
			<-start
			switch idx % 4 {
			case 0, 1:
				// Direct Commit vs ReapExpired race (both 1PC and 2PC).
				_, err := tx.Commit(ctx)
				switch {
				case err == nil:
					outcomes[idx].committed = true
				case errors.Is(err, ErrTransactionExpired):
					outcomes[idx].expired = true
				default:
					t.Errorf("tx[%d] Commit unexpected err = %v", idx, err)
				}
			case 2:
				// Read + Put + Commit vs ReapExpired race.
				if _, _, err := tx.Read(ctx, 1, outcomes[idx].key); err != nil && !errors.Is(err, ErrTransactionExpired) {
					t.Errorf("tx[%d] Read unexpected err = %v", idx, err)
				}
				if err := tx.Put(ctx, 1, outcomes[idx].key, outcomes[idx].wantVal); err != nil && !errors.Is(err, ErrTransactionExpired) {
					t.Errorf("tx[%d] Put unexpected err = %v", idx, err)
				}
				_, err := tx.Commit(ctx)
				switch {
				case err == nil:
					outcomes[idx].committed = true
				case errors.Is(err, ErrTransactionExpired):
					outcomes[idx].expired = true
				default:
					t.Errorf("tx[%d] Commit after Put unexpected err = %v", idx, err)
				}
			case 3:
				// Rollback vs ReapExpired race.
				if err := tx.Rollback(ctx); err != nil {
					t.Errorf("tx[%d] Rollback unexpected err = %v", idx, err)
				}
				outcomes[idx].rolled = true
			}
		}(i)
	}

	close(start)
	wg.Wait()

	// Final sweep ensures zero active transactions remain.
	coord.ReapExpired(reapTime)
	if coord.ActiveTxnCount() != 0 {
		t.Fatalf("ActiveTxnCount after race = %d, want 0", coord.ActiveTxnCount())
	}
	if parts.PendingIntentCount(1) != 0 || parts.PendingIntentCount(2) != 0 {
		t.Fatalf("stray pending intents: g1=%d g2=%d", parts.PendingIntentCount(1), parts.PendingIntentCount(2))
	}

	// Verify exact storage consistency: committed txns are visible on all written
	// groups; expired/rolled-back txns left zero partial state.
	verifyTx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin verify: %v", err)
	}
	defer func() { _ = verifyTx.Rollback(ctx) }()

	for i, o := range outcomes {
		val1, found1, err := verifyTx.Read(ctx, 1, o.key)
		if err != nil {
			t.Fatalf("verify Read g1[%d]: %v", i, err)
		}
		if o.committed {
			if !found1 || !bytes.Equal(val1, o.wantVal) {
				t.Fatalf("tx[%d] committed but g1 read=(%q,%v), want %q", i, val1, found1, o.wantVal)
			}
			if o.twoShard {
				val2, found2, err := verifyTx.Read(ctx, 2, o.key)
				if err != nil || !found2 || !bytes.Equal(val2, o.wantVal) {
					t.Fatalf("tx[%d] 2PC committed but g2 read=(%q,%v,%v), want %q", i, val2, found2, err, o.wantVal)
				}
			}
		} else {
			if found1 {
				t.Fatalf("tx[%d] not committed (expired=%v rolled=%v) but g1 has value %q", i, o.expired, o.rolled, val1)
			}
			if o.twoShard {
				val2, found2, err := verifyTx.Read(ctx, 2, o.key)
				if err != nil || found2 {
					t.Fatalf("tx[%d] not committed (expired=%v rolled=%v) but g2 has value %q (err=%v)", i, o.expired, o.rolled, val2, err)
				}
			}
		}
	}
}

type cleaningParticipantStore struct {
	*MemoryParticipantStore
	mu      sync.Mutex
	cleaned map[uint64]int
}

func (s *cleaningParticipantStore) CleanupTxn(txnID uint64) {
	s.mu.Lock()
	if s.cleaned == nil {
		s.cleaned = make(map[uint64]int)
	}
	s.cleaned[txnID]++
	s.mu.Unlock()
}

func (s *cleaningParticipantStore) cleanedCount(txnID uint64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cleaned[txnID]
}

func TestInteractiveReaperAndRollbackInvokeParticipantTxnCleaner(t *testing.T) {
	now := time.Unix(2000, 0)
	var mu sync.Mutex
	clockFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	clock := hlc.NewClock(func() int64 { return clockFn().UnixNano() }, 50*time.Millisecond)
	dec := NewMemoryDecisionStore()
	parts := &cleaningParticipantStore{MemoryParticipantStore: NewMemoryParticipantStore()}

	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        clock,
		Decisions:    dec,
		Participants: parts,
		IdleTimeout:  5 * time.Second,
		Now:          clockFn,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	if coord.IdleTimeout() != 5*time.Second {
		t.Fatalf("IdleTimeout = %v, want 5s", coord.IdleTimeout())
	}

	ctx := context.Background()

	// 1. Read-only commit cleans up participant read state.
	txRO, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin RO: %v", err)
	}
	if _, _, err := txRO.Read(ctx, 1, []byte("k1")); err != nil {
		t.Fatalf("Read RO: %v", err)
	}
	if _, err := txRO.Commit(ctx); err != nil {
		t.Fatalf("Commit RO: %v", err)
	}
	if parts.cleanedCount(txRO.ID()) != 1 {
		t.Fatalf("RO Commit CleanupTxn count = %d, want 1", parts.cleanedCount(txRO.ID()))
	}

	// 2. Rollback cleans up participant read state.
	txRB, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin RB: %v", err)
	}
	if err := txRB.Rollback(ctx); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if parts.cleanedCount(txRB.ID()) != 1 {
		t.Fatalf("Rollback CleanupTxn count = %d, want 1", parts.cleanedCount(txRB.ID()))
	}

	// 3. ReapExpired cleans up read-only and read-write transactions and flips Expired().
	txIdle, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin Idle: %v", err)
	}
	if txIdle.Expired() {
		t.Fatal("fresh txn reported Expired() == true")
	}
	if _, _, err := txIdle.Read(ctx, 1, []byte("k1")); err != nil {
		t.Fatalf("Read Idle: %v", err)
	}
	mu.Lock()
	now = now.Add(6 * time.Second)
	reapAt := now
	mu.Unlock()
	if got := coord.ReapExpired(reapAt); got != 1 {
		t.Fatalf("ReapExpired = %d, want 1", got)
	}
	if !txIdle.Expired() {
		t.Fatal("reaped txn reported Expired() == false")
	}
	if parts.cleanedCount(txIdle.ID()) != 1 {
		t.Fatalf("ReapExpired CleanupTxn count = %d, want 1", parts.cleanedCount(txIdle.ID()))
	}
}

func TestInteractiveReaperNeverExpiresRunningStatement(t *testing.T) {
	ctx := context.Background()
	t0 := time.Unix(1_700_000_000, 0).UTC()
	wall := newFakeWallClock(t0)
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(nil, 10*time.Millisecond),
		Decisions:    NewMemoryDecisionStore(),
		Participants: NewMemoryParticipantStore(),
		IdleTimeout:  5 * time.Second,
		Now:          wall.Now,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	defer func() { _ = coord.Close() }()
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// A statement that runs for hours without calling the transaction (an
	// external sort, say) is progress, not idleness.
	outer := tx.EnterStatement()
	inner := tx.EnterStatement() // statements nest
	for i := 0; i < 3; i++ {
		now := wall.Advance(time.Hour)
		if n := coord.ReapExpired(now); n != 0 {
			t.Fatalf("ReapExpired during running statement = %d, want 0", n)
		}
	}
	tx.ExitStatement(inner)
	if n := coord.ReapExpired(wall.Advance(time.Hour)); n != 0 {
		t.Fatalf("ReapExpired with a nested statement still running = %d, want 0", n)
	}
	tx.ExitStatement(outer)
	tx.ExitStatement(outer) // an unmatched exit changes nothing

	// Exiting restarts the idle window rather than counting the statement's
	// duration as idle time.
	if n := coord.ReapExpired(wall.Advance(4 * time.Second)); n != 0 {
		t.Fatalf("ReapExpired 4s after the statement = %d, want 0", n)
	}
	if n := coord.ReapExpired(wall.Advance(time.Second)); n != 1 {
		t.Fatalf("ReapExpired after the idle timeout = %d, want 1", n)
	}
	if _, err := tx.Commit(ctx); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("Commit after idle reap err = %v, want ErrTransactionExpired", err)
	}
}
