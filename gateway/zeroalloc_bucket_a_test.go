package gateway

import (
	"context"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
)

func TestStatementContextReuseZeroAlloc(t *testing.T) {
	var sc statementContext
	defer sc.close()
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
	cancel()
	_ = tctx
	sc.disarm()

	allocs := testing.AllocsPerRun(500, func() {
		c, armErr := sc.arm(parent, auth, &flag)
		if armErr != nil {
			t.Fatalf("arm: %v", armErr)
		}
		c1, cancel1 := tightenTimeout(c, 5*time.Second)
		c2, cancel2 := tightenTimeout(c1, 2*time.Second)
		if scPtr, ok := c2.(*statementContext); ok {
			scPtr.setAttempt(nil, true)
		}
		if got, ok := serviceauthz.FromContext(c2); !ok || got != auth {
			t.Fatalf("FromContext mismatch: %v %v", got, ok)
		}
		cancel2()
		cancel1()
		sc.disarm()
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
