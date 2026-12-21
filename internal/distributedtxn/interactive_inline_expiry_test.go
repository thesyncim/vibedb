package distributedtxn

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// inlineExpiryFixture is a coordinator whose wall clock (idle expiry) and
// HLC (read timestamps, GC horizon) advance together under test control.
type inlineExpiryFixture struct {
	coord   *InteractiveCoordinator
	parts   *MemoryParticipantStore
	wall    *fakeWallClock
	hlcWall *atomic.Int64
}

func newInlineExpiryFixture(t *testing.T, idle time.Duration) *inlineExpiryFixture {
	t.Helper()
	f := &inlineExpiryFixture{
		parts:   NewMemoryParticipantStore(),
		wall:    newFakeWallClock(time.Unix(1_700_000_000, 0).UTC()),
		hlcWall: new(atomic.Int64),
	}
	f.hlcWall.Store(int64(10 * time.Second))
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(f.hlcWall.Load, 50*time.Millisecond),
		Decisions:    NewMemoryDecisionStore(),
		Participants: f.parts,
		IdleTimeout:  idle,
		Now:          f.wall.Now,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	f.coord = coord
	return f
}

func (f *inlineExpiryFixture) advance(d time.Duration) {
	f.hlcWall.Add(int64(d))
	f.wall.Advance(d)
}

// stageAbandoned begins a transaction that writes key on group 1, stages
// that write as an intent (as a commit cut short would), and is then
// abandoned by its client.
func (f *inlineExpiryFixture) stageAbandoned(t *testing.T, key string) *InteractiveTxn {
	t.Helper()
	ctx := context.Background()
	tx, err := f.coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte(key), []byte("abandoned")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := f.parts.StageIntents(ctx, 1, tx.ID(), tx.ReadCut().ReadTS, f.coord.Clock().Now(), []WriteIntent{
		{Op: WriteOpPut, Key: []byte(key), Value: []byte("abandoned")},
	}); err != nil {
		t.Fatalf("StageIntents: %v", err)
	}
	return tx
}

// An abandoned transaction past its idle timeout is settled by the MVCC GC
// horizon computation itself: no sweep and no goroutine. Its staged intent
// is aborted and the horizon moves past its read timestamp.
func TestInlineIdleExpirySettledBySafeGCTimestamp(t *testing.T) {
	f := newInlineExpiryFixture(t, 5*time.Second)
	abandoned := f.stageAbandoned(t, "k")
	readTS := abandoned.ReadCut().ReadTS

	f.advance(3 * time.Second)
	if safe := f.coord.SafeGCTimestamp(context.Background(), 0); readTS.Less(safe) {
		t.Fatalf("live transaction: SafeGCTimestamp %v passed its ReadTS %v", safe, readTS)
	}
	if f.coord.ReapedCount() != 0 || f.parts.PendingIntentCount(1) != 1 {
		t.Fatalf("live transaction settled early: reaped=%d intents=%d", f.coord.ReapedCount(), f.parts.PendingIntentCount(1))
	}

	f.advance(3 * time.Second) // idle 6s >= 5s
	safe := f.coord.SafeGCTimestamp(context.Background(), 0)
	if !readTS.Less(safe) {
		t.Fatalf("idle-expired transaction still pins SafeGCTimestamp %v at its ReadTS %v", safe, readTS)
	}
	if !abandoned.Expired(context.Background()) || f.coord.ReapedCount() != 1 || f.coord.ActiveTxnCount() != 0 {
		t.Fatalf("expired=%v reaped=%d active=%d, want true/1/0", abandoned.Expired(context.Background()), f.coord.ReapedCount(), f.coord.ActiveTxnCount())
	}
	if n := f.parts.PendingIntentCount(1); n != 0 {
		t.Fatalf("staged intent of the expired transaction left behind: %d", n)
	}
	if _, err := abandoned.Commit(context.Background()); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("Commit after inline settle err = %v, want ErrTransactionExpired", err)
	}
}

// A reader that meets the staged intent of a local idle-expired transaction
// settles that transaction inline and reads past it instead of failing on
// the conflict.
func TestInlineIdleExpirySettledByConflictingReader(t *testing.T) {
	f := newInlineExpiryFixture(t, 5*time.Second)
	ctx := context.Background()
	abandoned := f.stageAbandoned(t, "k")

	f.advance(6 * time.Second)
	reader, err := f.coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin reader: %v", err)
	}
	defer func() { _ = reader.Rollback(ctx) }()
	val, found, err := reader.Read(ctx, 1, []byte("k"))
	if err != nil {
		t.Fatalf("Read over an idle-expired owner's intent: %v", err)
	}
	if found {
		t.Fatalf("read the aborted value %q", val)
	}
	if !abandoned.Expired(context.Background()) || f.coord.ReapedCount() != 1 || f.parts.PendingIntentCount(1) != 0 {
		t.Fatalf("expired=%v reaped=%d intents=%d, want true/1/0", abandoned.Expired(context.Background()), f.coord.ReapedCount(), f.parts.PendingIntentCount(1))
	}
}

// The transaction's own next statement, arriving after the idle timeout,
// finds it expired and settles it rather than reviving it, even though the
// statement is in flight when the operation checks.
func TestInlineIdleExpirySettledByOwnNextStatement(t *testing.T) {
	f := newInlineExpiryFixture(t, 5*time.Second)
	ctx := context.Background()
	tx, err := f.coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	f.advance(6 * time.Second)

	token := tx.EnterStatement()
	_, _, err = tx.Read(ctx, 1, []byte("k"))
	tx.ExitStatement(token)
	if !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("Read after the idle timeout err = %v, want ErrTransactionExpired", err)
	}
	if !tx.Expired(context.Background()) || f.coord.ReapedCount() != 1 || f.coord.ActiveTxnCount() != 0 {
		t.Fatalf("expired=%v reaped=%d active=%d, want true/1/0", tx.Expired(context.Background()), f.coord.ReapedCount(), f.coord.ActiveTxnCount())
	}
}

// Lease renewal keeps row locks alive but is not progress: it never
// restarts the idle window, and once the window is spent it settles the
// transaction (releasing its locks) instead of renewing them.
func TestInlineIdleExpiryRowLockRenewalIsNotProgress(t *testing.T) {
	f := newInlineExpiryFixture(t, 5*time.Second)
	ctx := context.Background()
	holder, err := f.coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin holder: %v", err)
	}
	if _, err := holder.AcquireRowLocks(ctx, 1, [][]byte{[]byte("row")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); err != nil {
		t.Fatalf("AcquireRowLocks: %v", err)
	}
	for i := 0; i < 2; i++ {
		f.advance(2 * time.Second)
		_, _ = holder.RenewRowLocks(ctx, DefaultRowLockLeaseTTL)
	}
	f.advance(2 * time.Second) // 6s since the last statement
	if _, err := holder.RenewRowLocks(ctx, DefaultRowLockLeaseTTL); !errors.Is(err, ErrTransactionExpired) {
		t.Fatalf("RenewRowLocks after the idle timeout err = %v, want ErrTransactionExpired", err)
	}
	if !holder.Expired(context.Background()) || f.coord.ReapedCount() != 1 {
		t.Fatalf("expired=%v reaped=%d, want true/1", holder.Expired(context.Background()), f.coord.ReapedCount())
	}
	other, err := f.coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin other: %v", err)
	}
	defer func() { _ = other.Rollback(ctx) }()
	if _, err := other.AcquireRowLocks(ctx, 1, [][]byte{[]byte("row")}, RowLockStrengthUpdate, RowLockWaitNoWait, 0); err != nil {
		t.Fatalf("row still locked by the settled transaction: %v", err)
	}
}

// The coordinator starts no goroutine: expiry happens only on touch.
func TestInlineIdleExpiryStartsNoGoroutine(t *testing.T) {
	before := runtime.NumGoroutine()
	f := newInlineExpiryFixture(t, 5*time.Second)
	f.stageAbandoned(t, "k")
	f.advance(6 * time.Second)
	time.Sleep(10 * time.Millisecond)
	if f.coord.ReapedCount() != 0 {
		t.Fatal("an untouched expired transaction was settled in the background")
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Fatalf("coordinator started goroutines: %d -> %d", before, after)
	}
	f.coord.SafeGCTimestamp(context.Background(), 0)
	if f.coord.ReapedCount() != 1 {
		t.Fatalf("touch did not settle: reaped=%d", f.coord.ReapedCount())
	}
}

// The idle check on touch is a clock read and a compare: entering and
// leaving a statement, the GC horizon and the active count allocate nothing
// when nothing has expired.
func TestInlineIdleExpiryTouchDoesNotAllocate(t *testing.T) {
	f := newInlineExpiryFixture(t, 5*time.Second)
	ctx := context.Background()
	tx, err := f.coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	allocs := testing.AllocsPerRun(100, func() {
		tx.ExitStatement(tx.EnterStatement())
		_ = f.coord.SafeGCTimestamp(context.Background(), 0)
		_ = f.coord.ActiveTxnCount()
	})
	if allocs != 0 {
		t.Fatalf("idle-expiry touch allocated %.1f times per run", allocs)
	}
}
