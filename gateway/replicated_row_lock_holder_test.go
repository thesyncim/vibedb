package gateway

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
)

type rowLockHolderWall struct {
	mu  sync.Mutex
	now time.Time
}

func (w *rowLockHolderWall) Now() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.now
}

func (w *rowLockHolderWall) advance(d time.Duration) {
	w.mu.Lock()
	w.now = w.now.Add(d)
	w.mu.Unlock()
}

// TestLiveRF3RowLockWaiterSettlesIdleExpiredHolder runs on live RF3 groups.
// A shard leader's row-lock refusal names the holder and the tag its
// gateway attached. The holder's own gateway recognizes the transaction by
// re-deriving its ID, and a waiter settles a holder that sat idle past its
// timeout instead of failing or waiting out its lease. Another gateway sees
// the same holder but cannot claim it.
func TestLiveRF3RowLockWaiterSettlesIdleExpiredHolder(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthzContext(h)
	if err != nil {
		t.Fatal(err)
	}
	wall := &rowLockHolderWall{now: time.Unix(1_700_000_000, 0)}
	store := newLiveRF3RecordStore(t, h)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 50*time.Millisecond), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: store, IdleTimeout: 5 * time.Second, Now: wall.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	other := newLiveRF3RecordStore(t, h)
	otherCoord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 50*time.Millisecond), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: other,
	})
	if err != nil {
		t.Fatal(err)
	}
	key := [][]byte{EncodeDistributedKey("messages", h.leftKey)}
	holder, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waiter, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holder.AcquireRowLocks(ctx, h.leftGroup, key, distributedtxn.RowLockStrengthUpdate, distributedtxn.RowLockWaitNoWait, 0); err != nil {
		t.Fatalf("holder lock: %v", err)
	}

	// Another gateway meets the live holder: the refusal names it, but the
	// tag does not re-derive under that gateway's salt.
	stranger, err := otherCoord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = stranger.AcquireRowLocks(ctx, h.leftGroup, key, distributedtxn.RowLockStrengthUpdate, distributedtxn.RowLockWaitNoWait, 0)
	var claimed *distributedtxn.RowLockHolderError
	if !errors.Is(err, distributedtxn.ErrRowLocked) || errors.As(err, &claimed) {
		t.Fatalf("other gateway err=%v, want an unclaimed row-lock refusal", err)
	}
	_ = stranger.Rollback(ctx)

	// The holder's own gateway, before the holder's idle window is spent,
	// learns the holder but leaves it alone.
	_, err = waiter.AcquireRowLocks(ctx, h.leftGroup, key, distributedtxn.RowLockStrengthUpdate, distributedtxn.RowLockWaitNoWait, 0)
	if !errors.As(err, &claimed) || claimed.Local == 0 {
		t.Fatalf("own gateway err=%v, want the local holder named", err)
	}
	wall.advance(3 * time.Second)
	if _, err := waiter.AcquireRowLocks(ctx, h.rightGroup, [][]byte{EncodeDistributedKey("messages", h.rightKey)},
		distributedtxn.RowLockStrengthShare, distributedtxn.RowLockWaitNoWait, 0); err != nil {
		t.Fatalf("waiter touch: %v", err)
	}
	wall.advance(3 * time.Second)
	start := time.Now()
	res, err := waiter.AcquireRowLocks(ctx, h.leftGroup, key, distributedtxn.RowLockStrengthUpdate, distributedtxn.RowLockWaitBlock, 10*time.Second)
	if err != nil || res.AcquiredCount != 1 {
		t.Fatalf("waiter acquire res=%+v err=%v", res, err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("waiter waited %v behind an abandoned holder", elapsed)
	}
	if !holder.Expired(context.Background()) {
		t.Fatal("holder not settled")
	}
	_ = waiter.Rollback(ctx)
}
