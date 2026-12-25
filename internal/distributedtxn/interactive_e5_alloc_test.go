package distributedtxn

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestCommitWaiterShardInlineAndOverflow(t *testing.T) {
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    NewMemoryDecisionStore(),
		Participants: NewMemoryParticipantStore(),
		Isolation:    IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	const base = uint64(1)
	const collided = base + activeTxnShards
	coord.startInFlightCommit(base)
	if !coord.isInFlightCommit(base) {
		t.Fatal("expected inline in-flight commit")
	}
	coord.startInFlightCommit(collided)
	if !coord.isInFlightCommit(base) || !coord.isInFlightCommit(collided) {
		t.Fatal("expected both inline and overflow commits visible")
	}
	ready := make(chan struct{}, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	done1, done2 := false, false
	go func() {
		defer wg.Done()
		ready <- struct{}{}
		done1 = coord.waitForInFlightCommit(context.Background(), base, 5*time.Second)
	}()
	go func() {
		defer wg.Done()
		ready <- struct{}{}
		done2 = coord.waitForInFlightCommit(context.Background(), collided, 5*time.Second)
	}()
	<-ready
	<-ready
	// Wait briefly until both waiters install their done channels.
	for range 1000 {
		sh := &coord.commitShards[base&(activeTxnShards-1)]
		sh.mu.Lock()
		installed := sh.first.done != nil && sh.entries[collided] != nil && sh.entries[collided].done != nil
		sh.mu.Unlock()
		if installed {
			break
		}
		time.Sleep(100 * time.Microsecond)
	}
	coord.finishInFlightCommit(base)
	coord.finishInFlightCommit(collided)
	wg.Wait()
	if !done1 || !done2 {
		t.Fatalf("expected waiters released: done1=%v done2=%v", done1, done2)
	}
	if coord.isInFlightCommit(base) || coord.isInFlightCommit(collided) {
		t.Fatal("expected both entries cleared")
	}

	if a := testing.AllocsPerRun(200, func() {
		coord.startInFlightCommit(base)
		coord.finishInFlightCommit(base)
	}); !e5RaceEnabled && a != 0 {
		t.Fatalf("inline start/finishInFlightCommit allocated %v times warm, want 0", a)
	}
}

func TestPooledFanoutCtxLifecycleAndZeroAllocs(t *testing.T) {
	bg := context.Background()
	p := acquirePooledFanoutCtx(bg)
	if p.Err() != nil {
		t.Fatalf("unexpected err: %v", p.Err())
	}
	ch := p.Done()
	p.cancel()
	select {
	case <-ch:
	default:
		t.Fatal("expected Done closed after cancel")
	}
	if p.Err() != context.Canceled {
		t.Fatalf("expected Canceled, got %v", p.Err())
	}
	releasePooledFanoutCtx(p)

	// A context derived from p may outlive the fan-out: it still has a parent,
	// and p is not handed to the next one.
	watched := acquirePooledFanoutCtx(bg)
	derived, cancel := context.WithCancel(watched)
	defer cancel()
	releasePooledFanoutCtx(watched)
	<-derived.Done()
	if watched.Value(watched) != nil || context.Cause(derived) != context.Canceled {
		t.Fatalf("derived context ended with %v", context.Cause(derived))
	}

	p2 := acquirePooledFanoutCtx(bg)
	if p2.Err() != nil {
		t.Fatalf("reused ctx should be live, got %v", p2.Err())
	}
	releasePooledFanoutCtx(p2)

	if a := testing.AllocsPerRun(200, func() {
		fc := acquirePooledFanoutCtx(bg)
		if fc.Err() != nil {
			t.Fatal(fc.Err())
		}
		releasePooledFanoutCtx(fc)
	}); !e5RaceEnabled && a != 0 {
		t.Fatalf("pooledFanoutCtx acquire/release allocated %v times warm, want 0", a)
	}
}

func TestBeginIntoCommitCoordinatorPathsZeroAllocs(t *testing.T) {
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    NewMemoryDecisionStore(),
		Participants: NewMemoryParticipantStore(),
		Isolation:    IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var tx InteractiveTxn
	key := []byte("k1")
	val := []byte("v1")
	// Warm pools and verify read-only BeginInto + Commit allocates 0.
	if err := coord.BeginInto(ctx, BeginOptions{}, &tx); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(200, func() {
		if err := coord.BeginInto(ctx, BeginOptions{}, &tx); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}); !e5RaceEnabled && a != 0 {
		t.Fatalf("BeginInto + empty Commit allocated %v times warm, want 0", a)
	}
	// Warm workspace + Put/Rollback path, then verify 0 allocs warm.
	if err := coord.BeginInto(ctx, BeginOptions{}, &tx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(ctx, 1, key, val); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(200, func() {
		if err := coord.BeginInto(ctx, BeginOptions{}, &tx); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ctx, 1, key, val); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}); !e5RaceEnabled && a != 0 {
		t.Fatalf("BeginInto + Put + Rollback allocated %v times warm, want 0", a)
	}
}
