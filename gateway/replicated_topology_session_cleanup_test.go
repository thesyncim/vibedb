package gateway

import (
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/splitcapture"
)

func TestNativeTopologySessionCleanupProposesCaptureRetire(t *testing.T) {
	route, machine, _ := newRouteSessionMachine(t)
	client := &routeSessionDropClient{base: machine}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{Node: [16]byte{7}, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	options := NativeSessionOptions{Executor: executor, Route: route, Distribution: string(route.Distribution), Shard: string(route.Shard),
		Tenant: []byte("split-prune"), ClientID: replication.ID128{98}, RetryHome: replication.RetryHome{24},
		Resolver: BaseRelationResolver{Relation: 1}, ProposalCapability: serviceauthz.CapabilityTopology}
	retire, err := splitcapture.AppendRetire(nil, splitcapture.Retire{Operation: [32]byte{1}, PlanDigest: [32]byte{2}, PartitionerDigest: [32]byte{3}})
	if err != nil {
		t.Fatal(err)
	}
	cleanupAt := func(options NativeSessionOptions) *NativeTopologySessionCleanup {
		t.Helper()
		cut, err := machine.machine.Snapshot("docs")
		if err != nil {
			t.Fatal(err)
		}
		defer cut.Close()
		cleanup, err := NewNativeTopologySessionCleanup(options, cut)
		if err != nil {
			t.Fatal(err)
		}
		return cleanup
	}
	header := func() (replicatedstate.SessionView, bool) {
		t.Helper()
		cut, err := machine.machine.Snapshot("docs")
		if err != nil {
			t.Fatal(err)
		}
		defer cut.Close()
		view, _, found, err := cut.TopologySession(options.Tenant, options.ClientID)
		if err != nil {
			t.Fatal(err)
		}
		return view, found
	}

	// No header: the cleanup can neither open the session nor propose.
	applied := machine.state.Applied
	if _, err := cleanupAt(options).SplitCaptureRetire(ctx, retire); !errors.Is(err, ErrNativeSession) || machine.state.Applied != applied {
		t.Fatalf("retirement without an operation session: %v", err)
	}

	session, err := NewNativeSession(options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Open(ctx, math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	first, stale := cleanupAt(options), cleanupAt(options)
	applied = machine.state.Applied
	result, err := first.SplitCaptureRetire(ctx, retire)
	if err != nil || result.Completion.ResultCode != replicatedstate.ResultApplied ||
		result.Outcome.AppliedIndex != applied+1 || machine.state.Applied != applied+1 {
		t.Fatalf("retirement result=%+v err=%v applied=%d->%d", result, err, applied, machine.state.Applied)
	}
	view, found := header()
	if !found || view.Status != replicatedstate.SessionActive || view.HighSequence != 2 {
		t.Fatalf("retirement did not take the next slot of the active session: %+v found=%t", view, found)
	}
	// A proposer that read the header before the retirement applied proposes
	// the same slot with the same bytes; apply answers it as an exact
	// duplicate of the committed retirement.
	duplicate, err := stale.SplitCaptureRetire(ctx, retire)
	if err != nil || duplicate.Completion.ResultCode != replicatedstate.ResultApplied || duplicate.Outcome.AppliedIndex == 0 {
		t.Fatalf("stale-header retirement result=%+v err=%v", duplicate, err)
	}
	if view, _ := header(); view.HighSequence != 2 {
		t.Fatalf("duplicate retirement advanced the session: %+v", view)
	}

	// A retired header carries no further command.
	if _, err := cleanupAt(options).session.Retire(ctx); err != nil {
		t.Fatal(err)
	}
	if view, found := header(); !found || view.Status != replicatedstate.SessionRetired {
		t.Fatalf("session not left retired: %+v found=%t", view, found)
	}
	applied = machine.state.Applied
	if _, err := cleanupAt(options).SplitCaptureRetire(ctx, retire); !errors.Is(err, ErrNativeSession) || machine.state.Applied != applied {
		t.Fatalf("retirement through a retired session: %v", err)
	}
}

func TestNativeTopologySessionCleanupRecoversFromReplicatedCut(t *testing.T) {
	for _, checkpoint := range []bool{false, true} {
		for _, lost := range []replication.CommandKind{0, replication.CommandSessionRetire, replication.CommandSessionRelease} {
			t.Run(fmt.Sprintf("checkpoint-%t/lost-%d", checkpoint, lost), func(t *testing.T) {
				route, machine, reopen := newRouteSessionMachineWithCheckpoint(t, checkpoint)
				client := &routeSessionDropClient{base: machine}
				executor, err := NewReplicatedExecutor(client, 1, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{Node: [16]byte{7}, Generation: 1})
				if err != nil {
					t.Fatal(err)
				}
				options := NativeSessionOptions{Executor: executor, Route: route, Distribution: string(route.Distribution), Shard: string(route.Shard),
					Tenant: []byte("completed-topology-operation"), ClientID: replication.ID128{99}, RetryHome: replication.RetryHome{23},
					Resolver: BaseRelationResolver{Relation: 1}, ProposalCapability: serviceauthz.CapabilityTopology}
				session, err := NewNativeSession(options)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := session.Open(ctx, math.MaxInt64); err != nil {
					t.Fatal(err)
				}
				if _, err := session.Put(ctx, []byte("one"), []byte(`{"id":"one"}`)); err != nil {
					t.Fatal(err)
				}
				cut, err := machine.machine.Snapshot("docs")
				if err != nil {
					t.Fatal(err)
				}
				for _, mutate := range []func(*NativeSessionOptions){
					func(o *NativeSessionOptions) { o.ProposalCapability = serviceauthz.CapabilityDataWrite },
					func(o *NativeSessionOptions) { o.Route.Group.GroupID[0]++ },
					func(o *NativeSessionOptions) { o.Route.Command.OwnershipEpoch++ },
					func(o *NativeSessionOptions) { o.RetryHome[0]++ },
				} {
					forged := options
					mutate(&forged)
					if _, err := NewNativeTopologySessionCleanup(forged, cut); !errors.Is(err, ErrNativeSession) {
						t.Fatalf("substituted cleanup authority: %v", err)
					}
				}
				client.drop = lost
				appliedBefore := machine.state.Applied
				cleanup, err := NewNativeTopologySessionCleanup(options, cut)
				if err != nil || machine.state.Applied != appliedBefore {
					t.Fatalf("preparing cleanup proposed with a live snapshot: %v", err)
				}
				if closeErr := cut.Close(); closeErr != nil {
					t.Fatal(closeErr)
				}
				err = cleanup.Run(ctx)
				if lost == 0 && err != nil || lost != 0 && err == nil {
					t.Fatalf("lost=%d first cleanup=%v", lost, err)
				}
				// A replacement controller has no original session or local journal.
				reopen()
				cut, err = machine.machine.Snapshot("docs")
				if err != nil {
					t.Fatal(err)
				}
				cleanup, err = NewNativeTopologySessionCleanup(options, cut)
				if err != nil {
					t.Fatal(err)
				}
				if closeErr := cut.Close(); closeErr != nil {
					t.Fatal(closeErr)
				}
				err = cleanup.Run(ctx)
				if err != nil {
					t.Fatalf("replacement cleanup: %v", err)
				}
				state, err := machine.machine.SessionCapacityState()
				if err != nil || state.SessionCount != 0 || state.SessionSlotCount != 0 || state.AuthorityBindingCount != 0 {
					t.Fatalf("retained cleanup state=%+v err=%v", state, err)
				}
				applied := machine.state.Applied
				cut, err = machine.machine.Snapshot("docs")
				if err != nil {
					t.Fatal(err)
				}
				defer cut.Close()
				cleanup, err = NewNativeTopologySessionCleanup(options, cut)
				if err != nil {
					t.Fatal(err)
				}
				collection, ok := cut.Collection("docs")
				if !ok {
					t.Fatal("missing user collection")
				}
				value, found, err := collection.AppendRaw(nil, []byte("one"))
				if err != nil || !found || string(value) != `{"id":"one"}` {
					t.Fatalf("cleanup changed user data=%s found=%t err=%v", value, found, err)
				}
				if err := cut.Close(); err != nil {
					t.Fatal(err)
				}
				if err := cleanup.Run(ctx); err != nil || machine.state.Applied != applied {
					t.Fatalf("cleanup replay opened or proposed a new session: %v", err)
				}
			})
		}
	}
}
