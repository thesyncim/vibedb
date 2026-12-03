package gateway

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// scopedCoordinationSession opens nothing: it builds one class-scoped
// coordination session for the client identity named by seed.
func scopedCoordinationSession(t testing.TB, executor *ReplicatedExecutor, route ReplicatedRoute, seed byte) *NativeSession {
	t.Helper()
	session, err := NewNativeSession(NativeSessionOptions{
		Executor: executor, Route: route, Distribution: string(route.Distribution), Shard: string(route.Shard),
		Tenant: []byte("tenant"), ClientID: replication.ID128{0x5c, seed}, RetryHome: replication.RetryHome{9},
		ScopedCoordination: true,
		Resolver:           BaseRelationResolver{Relation: 1}, ProposalCapability: serviceauthz.CapabilityDataWrite,
		MaxRelationBatches: 1, MaxMutations: 1,
		InitialCommandBytes: replication.MaxExecutionPinCommandBytes,
		MaxCommandBytes:     replication.MaxCommandBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	session.membershipStableCoordination = true
	return session
}

// Coordination sessions reclaim their class-scoped binding atomically with
// release. Ordinary client identities keep their permanent authority fence.
func TestScopedCoordinationSessionsReclaimCapacityAcrossRequests(t *testing.T) {
	route, client, reopen := newRouteSessionMachine(t) // Eight stable identities.
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{Node: [16]byte{7}, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := byte(1); i <= 32; i++ {
		session := scopedCoordinationSession(t, executor, route, i)
		if _, err := session.Open(ctx, math.MaxInt64); err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		if _, err := session.Retire(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := session.Release(ctx); err != nil {
			t.Fatal(err)
		}
		state, err := client.machine.SessionCapacityState()
		if err != nil || state.SessionCount != 0 || state.SessionSlotCount != 0 || state.AuthorityBindingCount != 0 {
			t.Fatalf("release %d capacity=%+v err=%v", i, state, err)
		}
		reopen()
	}
	reopen()
	session := scopedCoordinationSession(t, executor, route, 33)
	if _, err := session.Open(ctx, math.MaxInt64); err != nil {
		t.Fatalf("fresh request exhausted reclaimed capacity: %v", err)
	}
}

func TestScopedCoordinationSessionsRecoverFullCapacityWithoutChangingClientFences(t *testing.T) {
	route, client, reopen := newRouteSessionMachine(t)
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{Node: [16]byte{7}, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := byte(1); i <= 8; i++ {
		session := scopedCoordinationSession(t, executor, route, i)
		session.scopedCoordination = false // Ordinary client identities keep a permanent fence.
		if _, err = session.Open(ctx, math.MaxInt64); err != nil {
			t.Fatal(err)
		}
		if _, err = session.Retire(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err = session.Release(ctx); err != nil {
			t.Fatal(err)
		}
	}
	reopen()
	var active []*NativeSession
	for i := byte(1); i <= 8; i++ {
		session := scopedCoordinationSession(t, executor, route, i)
		if _, err = session.Open(ctx, math.MaxInt64); err != nil {
			t.Fatal(err)
		}
		if _, err = session.Put(ctx, []byte("forbidden"), []byte(`{"id":"forbidden"}`)); err == nil {
			t.Fatal("scoped session acquired data mutation authority")
		}
		active = append(active, session)
	}
	reopen()
	excess := scopedCoordinationSession(t, executor, route, 9)
	if _, err = excess.Open(ctx, math.MaxInt64); !errors.Is(err, replicatedstate.ErrAdmissionBound) {
		t.Fatalf("active session bound lost: %v", err)
	}
	for _, session := range active {
		if _, err = session.Retire(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err = session.Release(ctx); err != nil {
			t.Fatal(err)
		}
	}
	reopen()
	capacity, err := client.machine.SessionCapacityState()
	if err != nil || capacity.AuthorityBindingCount != 8 || capacity.SessionCount != 0 || capacity.SessionSlotCount != 0 {
		t.Fatalf("client fences or bounded cleanup changed: %+v %v", capacity, err)
	}
}
