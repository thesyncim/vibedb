package gateway

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func TestLiveRF3ScanFence(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	_, peer, _ := h.openGatewayStack(t)
	scan := func(c *distributedtxn.InteractiveCoordinator, group uint64) *distributedtxn.InteractiveTxn {
		iso := distributedtxn.IsolationSerializable
		tx, err := c.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
		if err != nil {
			t.Fatal(err)
		}
		rows, err := scanTxnPrefix(ctx, tx, group, EncodeDistributedTablePrefix("messages"))
		if err != nil || len(rows) != 0 {
			t.Fatalf("expected empty scan, got %v, %v", rows, err)
		}
		return tx
	}
	put := func(tx *distributedtxn.InteractiveTxn, g uint64, key string) {
		if err := tx.Put(ctx, g, EncodeDistributedKey("messages", key), []byte(fmt.Sprintf(`{"id":%q,"n":1}`, key))); err != nil {
			t.Fatal(err)
		}
	}
	// Both transactions guard the absence of the other transaction's row.
	a, b := scan(peer, h.rightGroup), scan(h.coord, h.leftGroup)
	put(a, h.leftGroup, h.leftKey)
	put(b, h.rightGroup, h.rightKey)
	if _, err := a.Commit(ctx); err != nil {
		t.Fatalf("first guarded insert: %v", err)
	}
	if _, err := b.Commit(ctx); !errors.Is(err, distributedtxn.ErrSerializationFailure) {
		t.Fatalf("phantom allowed: %v", err)
	}
	if h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatal("failed validation leaked intents")
	}
	iso := distributedtxn.IsolationSerializable
	tx, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scanTxnPrefix(ctx, tx, h.rightGroup, EncodeDistributedTablePrefix("messages")); err != nil {
		t.Fatal(err)
	}
	put(tx, h.rightGroup, h.rightKey)
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("uncontended scan then insert: %v", err)
	}
}

func BenchmarkScanFenceValidation(b *testing.B) {
	before := distributedtxn.ScanFence{Applied: 42, Authority: [32]byte{1}}
	after := distributedtxn.ScanFence{Applied: 44, Authority: before.Authority}
	b.ReportAllocs()
	for b.Loop() {
		if err := checkScanFence(before, after, 2); err != nil {
			b.Fatal(err)
		}
	}
}

func TestScanFenceRejectsUnprovenCuts(t *testing.T) {
	before := distributedtxn.ScanFence{Applied: 42, Authority: [32]byte{1}}
	for _, tc := range []struct {
		after, own  uint64
		changed, ok bool
	}{
		{42, 0, false, true}, {43, 0, false, false}, {43, 1, false, true},
		{44, 2, false, true}, {45, 2, false, false}, {42, 1, false, false},
		{41, ^uint64(0), false, false}, {42, 0, true, false},
	} {
		after := before
		after.Applied = tc.after
		if tc.changed {
			after.Authority[0]++
		}
		err := checkScanFence(before, after, tc.own)
		if (err == nil) != tc.ok {
			t.Errorf("%+v got %v", tc, err)
		}
	}
}

func TestScanFenceMissingAuthority(t *testing.T) {
	f := distributedtxn.ScanFence{Applied: 42}
	if !errors.Is(checkScanFence(f, f, 0), distributedtxn.ErrSerializationFailure) {
		t.Fatal("accepted unauthenticated cut")
	}
}

func TestScanFenceCatalogPublicationDuringBarrier(t *testing.T) {
	var s ReplicatedShardParticipantStore
	old, current := new(Snapshot), new(Snapshot)
	route := ReplicatedRoute{AllocationGeneration: 1}
	f := distributedtxn.ScanFence{Applied: 42, Authority: replicatedRouteID(route)}
	verify := func(routes map[uint64]ReplicatedRoute, accept bool) {
		t.Helper()
		table := newParticipantRouteTable(len(routes))
		for id, r := range routes {
			table.put(id, r)
		}
		s.catalogIndex.Store(&replicatedParticipantCatalogIndex{generation: current.Generation(), routes: table})
		got, err := s.finishScanFence(old, current, 1, f)
		if accept {
			if err != nil || got != f {
				t.Fatal(got, err)
			}
		} else if !errors.Is(err, distributedtxn.ErrSerializationFailure) || got != (distributedtxn.ScanFence{}) {
			t.Fatal(got, err)
		}
	}
	verify(map[uint64]ReplicatedRoute{1: route}, true)
	route.AllocationGeneration++
	verify(map[uint64]ReplicatedRoute{1: route}, false)
	verify(nil, false)
}
