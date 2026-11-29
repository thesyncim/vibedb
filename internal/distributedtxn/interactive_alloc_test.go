package distributedtxn

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestInteractiveTxnSingleShard1PCAllocs(t *testing.T) {
	clock := hlc.NewClock(nil, 0)
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        clock,
		Decisions:    NewMemoryDecisionStore(),
		Participants: NewMemoryParticipantStore(),
		Isolation:    IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	ctx := context.Background()
	key := []byte("k1")
	val := []byte("v1")
	// Warm workspace pool.
	for range 4 {
		tx, err := coord.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		if err := tx.Put(ctx, 1, key, val); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if _, err := tx.Commit(ctx); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	}
	allocs := testing.AllocsPerRun(200, func() {
		tx, err := coord.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		if err := tx.Put(ctx, 1, key, val); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if _, err := tx.Commit(ctx); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	})
	if allocs > 5 {
		t.Fatalf("InteractiveTxn 1PC allocs/op = %.1f, want <= 5", allocs)
	}
}
