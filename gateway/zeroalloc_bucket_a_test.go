package gateway

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
)

func TestStatementContextReuseZeroAlloc(t *testing.T) {
	sc := &statementContext{}
	defer func() { sc.close() }()
	var flag query.CancelFlag
	auth := serviceauthz.Authority{
		Node:       rafttransport.NodeID{1, 2, 3, 4},
		Generation: 1,
	}
	parent := context.Background()
	// Warm timer, done channel, and cached authority context.
	ctx, err := sc.arm(parent, auth, &flag)
	if err != nil {
		t.Fatalf("warmup arm: %v", err)
	}
	tctx, cancel := tightenTimeout(ctx, 5*time.Second)
	t2ctx, cancel2 := tightenTimeout(tctx, 2*time.Second)
	cancel2()
	cancel()
	_ = t2ctx
	if next := sc.disarm(); next != sc {
		t.Fatal("a statement context that was not canceled must be reused")
	}

	allocs := testing.AllocsPerRun(500, func() {
		c, armErr := sc.arm(parent, auth, &flag)
		if armErr != nil {
			t.Fatalf("arm: %v", armErr)
		}
		c1, cancel1 := tightenTimeout(c, 5*time.Second)
		c2, cancel2 := tightenTimeout(c1, 2*time.Second)
		scPtr, ok := statementContextOf(c2)
		if !ok || scPtr != sc {
			t.Fatalf("attempt context does not resolve to its statement context")
		}
		scPtr.setAttempt(nil, true)
		if got, ok := c2.Value(replicatedSQLSnapshotKey{}).(*replicatedSQLAttempt); !ok || got != &sc.attempt {
			t.Fatalf("attempt context does not expose the statement's SQL attempt")
		}
		if got, ok := serviceauthz.FromContext(c2); !ok || got != auth {
			t.Fatalf("FromContext mismatch: %v %v", got, ok)
		}
		cancel2()
		cancel1()
		if next := sc.disarm(); next != sc {
			t.Fatal("a statement context that was not canceled must be reused")
		}
	})
	if allocs != 0 {
		t.Fatalf("statementContext reuse allocs/op = %.1f, want 0", allocs)
	}
}

func TestReplicatedParticipantGroupSlabLookupZeroAlloc(t *testing.T) {
	g := &replicatedParticipantGroup{
		keyIdx:       make(map[string]uint32),
		stagedTxns:   make(map[uint64]*replicatedStagedTxn),
		resolvedTxns: make(map[uint64]bool),
	}
	key := EncodeDistributedKey("users", "42")
	ks := g.getOrCreateKey(key)
	ks.scalarKind = replicatedKeyKindNumber

	allocs := testing.AllocsPerRun(500, func() {
		got := g.lookupKey(key)
		if got == nil || got.scalarKind != replicatedKeyKindNumber {
			t.Fatalf("lookupKey failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("replicatedParticipantGroup.lookupKey allocs/op = %.1f, want 0", allocs)
	}
}

type nonComparableTestContext struct {
	context.Context
	tags []string // slice makes this struct non-comparable
}

func TestStatementContextInnerTimeoutDoesNotCancelOuter(t *testing.T) {
	sc := &statementContext{}
	defer func() { sc.close() }()
	var flag query.CancelFlag
	auth := serviceauthz.Authority{
		Node:       rafttransport.NodeID{1, 2, 3, 4},
		Generation: 1,
	}
	ctx, err := sc.arm(context.Background(), auth, &flag)
	if err != nil {
		t.Fatalf("arm: %v", err)
	}
	defer func() { sc = sc.disarm() }()

	outerCtx, outerCancel := tightenTimeout(ctx, 5*time.Second)
	defer outerCancel()

	// Inner attempt deadline expires (e.g. replica 1 hangs).
	innerCtx, innerCancel := tightenTimeout(outerCtx, 10*time.Millisecond)
	select {
	case <-innerCtx.Done():
	case <-time.After(500 * time.Millisecond):
		t.Fatal("inner timeout did not fire")
	}
	if innerCtx.Err() != context.DeadlineExceeded {
		t.Fatalf("innerCtx.Err() = %v, want DeadlineExceeded", innerCtx.Err())
	}
	innerCancel()

	// Outer context MUST remain alive so replica failover attempt 2 can proceed.
	if outerCtx.Err() != nil {
		t.Fatalf("outerCtx.Err() = %v after inner timeout popped, want nil", outerCtx.Err())
	}
	select {
	case <-outerCtx.Done():
		t.Fatal("outerCtx.Done() is still closed after inner timeout popped")
	default:
	}

	// Non-positive deadline must cancel synchronously before returning.
	zeroCtx, zeroCancel := tightenTimeout(outerCtx, 0)
	if zeroCtx.Err() != context.DeadlineExceeded {
		t.Fatalf("zero-timeout Err() = %v, want DeadlineExceeded", zeroCtx.Err())
	}
	zeroCancel()
	if outerCtx.Err() != nil {
		t.Fatalf("outerCtx.Err() = %v after zero-timeout popped, want nil", outerCtx.Err())
	}
}

func TestStatementContextNonComparableParent(t *testing.T) {
	sc := &statementContext{}
	defer func() { sc.close() }()
	var flag query.CancelFlag
	auth := serviceauthz.Authority{
		Node:       rafttransport.NodeID{1, 2, 3, 4},
		Generation: 1,
	}
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	parent1 := nonComparableTestContext{Context: base, tags: []string{"a"}}
	parent2 := nonComparableTestContext{Context: base, tags: []string{"b"}}

	if _, err := sc.arm(parent1, auth, &flag); err != nil {
		t.Fatalf("arm parent1: %v", err)
	}
	sc = sc.disarm()
	if _, err := sc.arm(parent2, auth, &flag); err != nil {
		t.Fatalf("arm parent2: %v", err)
	}
	cancel()
	select {
	case <-sc.Done():
	case <-time.After(500 * time.Millisecond):
		t.Fatal("non-comparable parent cancel did not propagate")
	}
	sc = sc.disarm()
}

func TestStatementContextConcurrentValueAndCancelRace(t *testing.T) {
	sc := &statementContext{}
	defer func() { sc.close() }()
	var flag query.CancelFlag
	auth := serviceauthz.Authority{
		Node:       rafttransport.NodeID{1, 2, 3, 4},
		Generation: 1,
	}
	for range 50 {
		ctx, err := sc.arm(context.Background(), auth, &flag)
		if err != nil {
			t.Fatalf("arm: %v", err)
		}
		leave := enterSharedContext(ctx)
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			for range 20 {
				_, _ = serviceauthz.FromContext(ctx)
				_ = ctx.Value(replicatedSQLSnapshotKey{})
				_, _ = ctx.Deadline()
				_ = ctx.Err()
			}
		}()
		go func() {
			defer wg.Done()
			c1, cancel1 := tightenTimeout(ctx, 50*time.Millisecond)
			_ = c1.Value(replicatedSQLSnapshotKey{})
			cancel1()
		}()
		go func() {
			defer wg.Done()
			sc.setAttempt(nil, true)
			sc.cancel(context.Canceled)
		}()
		wg.Wait()
		leave()
		sc = sc.disarm()
	}
}

func TestCachedScanSQLZeroAlloc(t *testing.T) {
	store := &ReplicatedShardParticipantStore{}
	pkCols := []string{"id"}
	// Warm cache entry.
	if got := store.cachedScanSQL("users", pkCols); got != "SELECT id FROM users" {
		t.Fatalf("cachedScanSQL = %q", got)
	}
	allocs := testing.AllocsPerRun(500, func() {
		if got := store.cachedScanSQL("users", pkCols); got != "SELECT id FROM users" {
			t.Fatalf("cachedScanSQL = %q", got)
		}
	})
	if allocs != 0 {
		t.Fatalf("cachedScanSQL lookup allocs/op = %.1f, want 0", allocs)
	}
}
