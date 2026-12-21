package distributedtxn

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// TestRowLockWaiterSettlesIdleExpiredHolder: a transaction holds a row lock
// and goes idle past its idle timeout. A second transaction that wants the
// row learns the holder from the refusal and settles it inline, instead of
// failing (NOWAIT) or waiting out the holder's lease or its own lock
// timeout (blocking).
func TestRowLockWaiterSettlesIdleExpiredHolder(t *testing.T) {
	for _, mode := range []RowLockWaitMode{RowLockWaitNoWait, RowLockWaitBlock} {
		ctx := context.Background()
		var hlcWall atomic.Int64
		hlcWall.Store(int64(10 * time.Second))
		wall := newFakeWallClock(time.Unix(1_700_000_000, 0).UTC())
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:        hlc.NewClock(hlcWall.Load, 50*time.Millisecond),
			Decisions:    NewMemoryDecisionStore(),
			Participants: NewMemoryParticipantStore(),
			IdleTimeout:  5 * time.Second,
			Now:          wall.Now,
		})
		if err != nil {
			t.Fatal(err)
		}
		holder, err := coord.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		waiter, err := coord.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		key := [][]byte{[]byte("row")}
		if _, err := holder.AcquireRowLocks(ctx, 1, key, RowLockStrengthUpdate, RowLockWaitNoWait, 0); err != nil {
			t.Fatal(err)
		}
		// The waiter is live while the holder is not.
		wall.Advance(3 * time.Second)
		if _, err := waiter.AcquireRowLocks(ctx, 1, [][]byte{[]byte("other")}, RowLockStrengthShare, RowLockWaitNoWait, 0); err != nil {
			t.Fatal(err)
		}
		wall.Advance(3 * time.Second)
		start := time.Now()
		res, err := waiter.AcquireRowLocks(ctx, 1, key, RowLockStrengthUpdate, mode, 2*time.Second)
		if err != nil || res.AcquiredCount != 1 {
			t.Fatalf("mode %d: acquire res=%+v err=%v", mode, res, err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("mode %d: acquire waited %v for an abandoned holder", mode, elapsed)
		}
		if !holder.Expired(context.Background()) {
			t.Fatalf("mode %d: holder not settled", mode)
		}
	}
}
