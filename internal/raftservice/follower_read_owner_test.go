package raftservice

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func TestAdvanceClosedTimestampRejectsFencedAndRetiringReplica(t *testing.T) {
	t.Run("fenced-generation", func(t *testing.T) {
		fixture := newReadAuthorityOwnerFixture(t)
		tracker := hlc.NewClosedTimestampTracker()
		fixture.owner.BindClosedTimestampTracker(tracker)

		t1 := hlc.Timestamp{WallTime: 1000, Logical: 1}
		t2 := hlc.Timestamp{WallTime: 2000, Logical: 1}
		reply := newOwnerReplySlot()
		if err := fixture.owner.handle(ownerRequest{
			kind:            requestAdvanceClosedTimestamp,
			group:           fixture.group,
			closedTimestamp: t1,
			closedApplied:   fixture.host.status.Applied,
			reply:           reply,
		}); err != nil {
			t.Fatal(err)
		}
		if r := reply.recv(); r.err != nil || !r.committed {
			t.Fatalf("active AdvanceClosedTimestamp = (%+v), want committed", r)
		}
		if got := tracker.SafeFollowerReadTS(ClosedTimestampGroupID(fixture.group)); got != t1 {
			t.Fatalf("tracker TS = %v, want %v", got, t1)
		}

		// Monotonic non-advancing watermark returns (false, nil).
		reply = newOwnerReplySlot()
		if err := fixture.owner.handle(ownerRequest{
			kind:            requestAdvanceClosedTimestamp,
			group:           fixture.group,
			closedTimestamp: t1,
			closedApplied:   fixture.host.status.Applied,
			reply:           reply,
		}); err != nil {
			t.Fatal(err)
		}
		if r := reply.recv(); r.err != nil || r.committed {
			t.Fatalf("duplicate AdvanceClosedTimestamp = (%+v), want (false, nil)", r)
		}

		// Fence the generation (ownerGenFenced is NOT isQuiescing, must still fail closed).
		fixture.generation.fence()
		reply = newOwnerReplySlot()
		if err := fixture.owner.handle(ownerRequest{
			kind:            requestAdvanceClosedTimestamp,
			group:           fixture.group,
			closedTimestamp: t2,
			closedApplied:   fixture.host.status.Applied,
			reply:           reply,
		}); !errors.Is(err, ErrServingFence) {
			t.Fatalf("fenced handle err = %v, want ErrServingFence", err)
		}
		if r := reply.recv(); !errors.Is(r.err, ErrServingFence) || r.committed {
			t.Fatalf("fenced AdvanceClosedTimestamp = (%+v), want ErrServingFence", r)
		}
		if got := tracker.SafeFollowerReadTS(ClosedTimestampGroupID(fixture.group)); got != t1 {
			t.Fatalf("fenced AdvanceClosedTimestamp mutated tracker to %v, want %v", got, t1)
		}

		// Follower read on fenced generation must also fail closed with ErrServingFence.
		reply = newOwnerReplySlot()
		if err := fixture.owner.handle(ownerRequest{
			kind:  requestReadFollower,
			group: fixture.group,
			reply: reply,
			read: readRequest{
				fence:                fixture.fence,
				checkClosedTimestamp: true,
				readCut:              t1,
			},
		}); !errors.Is(err, ErrServingFence) {
			t.Fatalf("fenced follower read handle err = %v, want ErrServingFence", err)
		}
		if r := reply.recv(); !errors.Is(r.err, ErrServingFence) {
			t.Fatalf("fenced requestReadFollower = (%+v), want ErrServingFence", r)
		}
	})

	t.Run("retiring-member", func(t *testing.T) {
		fixture := newReadAuthorityOwnerFixture(t)
		tracker := hlc.NewClosedTimestampTracker()
		fixture.owner.BindClosedTimestampTracker(tracker)

		member := fixture.owner.members[fixture.group]
		member.state = memberRetiring
		fixture.owner.members[fixture.group] = member

		t1 := hlc.Timestamp{WallTime: 1000, Logical: 1}
		reply := newOwnerReplySlot()
		if err := fixture.owner.handle(ownerRequest{
			kind:            requestAdvanceClosedTimestamp,
			group:           fixture.group,
			closedTimestamp: t1,
			closedApplied:   fixture.host.status.Applied,
			reply:           reply,
		}); !errors.Is(err, ErrServingFence) {
			t.Fatalf("retiring handle err = %v, want ErrServingFence", err)
		}
		if r := reply.recv(); !errors.Is(r.err, ErrServingFence) || r.committed {
			t.Fatalf("retiring AdvanceClosedTimestamp = (%+v), want ErrServingFence", r)
		}
		if got := tracker.SafeFollowerReadTS(ClosedTimestampGroupID(fixture.group)); !got.IsEmpty() {
			t.Fatalf("retiring AdvanceClosedTimestamp populated tracker with %v", got)
		}
	})

	t.Run("invalid-inputs", func(t *testing.T) {
		fixture := newReadAuthorityOwnerFixture(t)
		var cut LinearizableDataReadCut
		if err := fixture.owner.ReadFollowerDataInto(t.Context(), FollowerDataReadRequest{
			Fence:      fixture.fence,
			Capability: serviceauthz.CapabilityDataWrite,
		}, &cut); !errors.Is(err, ErrInvalidOwner) {
			t.Fatalf("wrong capability err=%v, want ErrInvalidOwner", err)
		}
		if _, err := fixture.owner.AdvanceClosedTimestamp(t.Context(), fixture.group, hlc.Timestamp{}, 1); !errors.Is(err, ErrInvalidOwner) {
			t.Fatalf("empty timestamp err=%v, want ErrInvalidOwner", err)
		}
		if _, err := fixture.owner.AdvanceClosedTimestamp(t.Context(), fixture.group, hlc.Timestamp{WallTime: 1}, 0); !errors.Is(err, ErrInvalidOwner) {
			t.Fatalf("zero applied err=%v, want ErrInvalidOwner", err)
		}
		// Lagging apply fails closed with ErrReadBehind.
		reply := newOwnerReplySlot()
		if err := fixture.owner.handle(ownerRequest{
			kind:            requestAdvanceClosedTimestamp,
			group:           fixture.group,
			closedTimestamp: hlc.Timestamp{WallTime: 1000, Logical: 1},
			closedApplied:   fixture.host.status.Applied + 10,
			reply:           reply,
		}); !errors.Is(err, replicatedstate.ErrReadBehind) {
			t.Fatalf("lagging handle err = %v, want ErrReadBehind", err)
		}
		if r := reply.recv(); !errors.Is(r.err, replicatedstate.ErrReadBehind) {
			t.Fatalf("lagging AdvanceClosedTimestamp = (%+v), want ErrReadBehind", r)
		}
	})
}

// parkAppliedFloorRead admits one applied-floor follower read directly on the
// serialized owner, exactly as ReadFollowerDataInto would publish it.
func parkAppliedFloorRead(owner *Owner, fence ServingFence, floor uint64, delivery *readDelivery) error {
	return owner.handle(ownerRequest{
		kind: requestReadFollower, group: fence.Group, reply: delivery.reply,
		read: readRequest{fence: fence, minimumApplied: floor, delivery: delivery, waitApplied: true},
	})
}

func parkedReplyReady(delivery *readDelivery) (ownerReply, bool) {
	select {
	case <-delivery.reply.done:
		return delivery.reply.reply, true
	default:
		return ownerReply{}, false
	}
}

func (fixture readAuthorityOwnerFixture) setApplied(applied uint64) {
	fixture.host.mu.Lock()
	fixture.host.status.Applied = applied
	if fixture.host.status.Commit < applied {
		fixture.host.status.Commit = applied
	}
	fixture.host.mu.Unlock()
}

func TestAppliedFloorFollowerReadParksUntilFloorIsApplied(t *testing.T) {
	fixture := newReadAuthorityOwnerFixture(t)
	defer fixture.close()
	owner := fixture.owner

	delivery := &readDelivery{reply: newOwnerReplySlot()}
	if err := parkAppliedFloorRead(owner, fixture.fence, 21, delivery); err != nil {
		t.Fatalf("park err=%v", err)
	}
	if _, ready := parkedReplyReady(delivery); ready || owner.ParkedFollowerReads() != 1 {
		t.Fatalf("ready=%t parked=%d, want parked read", ready, owner.ParkedFollowerReads())
	}
	// A parked read holds no generation pin, so it cannot delay quiesce.
	if pins := fixture.generation.pinCount(); pins != 0 {
		t.Fatalf("parked read pinned generation %d times", pins)
	}
	for _, applied := range []uint64{19, 20} {
		fixture.setApplied(applied)
		owner.settleParkedReads(fixture.group)
		if _, ready := parkedReplyReady(delivery); ready || owner.ParkedFollowerReads() != 1 {
			t.Fatalf("applied=%d settled below floor 21", applied)
		}
	}
	fixture.setApplied(21)
	owner.settleParkedReads(fixture.group)
	reply, ready := parkedReplyReady(delivery)
	if !ready || reply.err != nil || reply.read.minimumApplied != 21 ||
		reply.read.state.Status.Applied != 21 || reply.read.source != ReadSource(fixture.source) ||
		reply.read.generation != fixture.generation || fixture.generation.pinCount() != 1 {
		t.Fatalf("settled reply=%+v ready=%t pins=%d", reply, ready, fixture.generation.pinCount())
	}
	reply.read.generation.release()
	if owner.ParkedFollowerReads() != 0 || len(owner.parkedReads[fixture.group]) != 0 {
		t.Fatalf("settled read stayed parked: %d", owner.ParkedFollowerReads())
	}

	// A floor that is already applied is served without parking, and never
	// consults the (absent) closed timestamp.
	delivery = &readDelivery{reply: newOwnerReplySlot()}
	if err := parkAppliedFloorRead(owner, fixture.fence, 21, delivery); err != nil {
		t.Fatalf("applied floor err=%v", err)
	}
	reply, ready = parkedReplyReady(delivery)
	if !ready || reply.err != nil || reply.read.minimumApplied != 21 || owner.ParkedFollowerReads() != 0 {
		t.Fatalf("applied floor reply=%+v ready=%t parked=%d", reply, ready, owner.ParkedFollowerReads())
	}
	reply.read.generation.release()

	// Without the opt-in wait a lagging replica still refuses at once.
	delivery = &readDelivery{reply: newOwnerReplySlot()}
	if err := owner.handle(ownerRequest{
		kind: requestReadFollower, group: fixture.group, reply: delivery.reply,
		read: readRequest{fence: fixture.fence, minimumApplied: 99, delivery: delivery},
	}); !errors.Is(err, replicatedstate.ErrReadBehind) || owner.ParkedFollowerReads() != 0 {
		t.Fatalf("non-waiting lagging read err=%v parked=%d", err, owner.ParkedFollowerReads())
	}
}

func TestAppliedFloorFollowerReadTermChangeFailsNotLeader(t *testing.T) {
	fixture := newReadAuthorityOwnerFixture(t)
	defer fixture.close()
	delivery := &readDelivery{reply: newOwnerReplySlot()}
	if err := parkAppliedFloorRead(fixture.owner, fixture.fence, 30, delivery); err != nil {
		t.Fatal(err)
	}
	fixture.host.mu.Lock()
	fixture.host.status.Term++
	fixture.host.status.LeaderID = 3
	fixture.host.mu.Unlock()
	fixture.owner.settleParkedReads(fixture.group)
	reply, ready := parkedReplyReady(delivery)
	var notLeader *NotLeaderError
	if !ready || !errors.As(reply.err, &notLeader) || notLeader.Status.Term != fixture.fence.Term+1 {
		t.Fatalf("term change reply=%+v ready=%t, want NotLeaderError at the new term", reply, ready)
	}
	if fixture.owner.ParkedFollowerReads() != 0 || fixture.generation.pinCount() != 0 {
		t.Fatalf("term change left parked=%d pins=%d", fixture.owner.ParkedFollowerReads(), fixture.generation.pinCount())
	}
}

func TestAppliedFloorFollowerReadFailsOnServingFenceEdges(t *testing.T) {
	cases := []struct {
		name  string
		fence func(*testing.T, readAuthorityOwnerFixture)
	}{
		{"revoke", func(_ *testing.T, fixture readAuthorityOwnerFixture) {
			// Every command/generation/retirement/removal edge revokes first.
			fixture.owner.revokeServingFencePermit(fixture.group)
		}},
		{"quiesce", func(t *testing.T, fixture readAuthorityOwnerFixture) {
			if !fixture.generation.quiesce() {
				t.Fatal("parked read blocked quiesce")
			}
			fixture.owner.settleParkedReads(fixture.group)
		}},
		{"fenced-generation", func(_ *testing.T, fixture readAuthorityOwnerFixture) {
			// Fails at the next settle without waiting for apply.
			fixture.generation.fence()
			fixture.owner.settleParkedReads(fixture.group)
		}},
		{"command-change", func(_ *testing.T, fixture readAuthorityOwnerFixture) {
			member := fixture.owner.members[fixture.group]
			member.command.RouteGeneration++
			fixture.owner.members[fixture.group] = member
			fixture.setApplied(40)
			fixture.owner.settleParkedReads(fixture.group)
		}},
		{"removed", func(_ *testing.T, fixture readAuthorityOwnerFixture) {
			delete(fixture.owner.members, fixture.group)
			fixture.owner.settleParkedReads(fixture.group)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newReadAuthorityOwnerFixture(t)
			defer fixture.close()
			delivery := &readDelivery{reply: newOwnerReplySlot()}
			if err := parkAppliedFloorRead(fixture.owner, fixture.fence, 40, delivery); err != nil {
				t.Fatal(err)
			}
			tc.fence(t, fixture)
			reply, ready := parkedReplyReady(delivery)
			if !ready || !errors.Is(reply.err, ErrServingFence) {
				t.Fatalf("reply=%+v ready=%t, want ErrServingFence", reply, ready)
			}
			if fixture.owner.ParkedFollowerReads() != 0 || fixture.generation.pinCount() != 0 {
				t.Fatalf("edge left parked=%d pins=%d", fixture.owner.ParkedFollowerReads(), fixture.generation.pinCount())
			}
		})
	}
}

func TestAppliedFloorFollowerReadHonoursPendingReadBound(t *testing.T) {
	fixture := newReadAuthorityOwnerFixture(t)
	defer fixture.close()
	owner := fixture.owner
	if owner.limits.MaxPendingReadItems != 2 {
		t.Fatalf("fixture bound=%d, want 2", owner.limits.MaxPendingReadItems)
	}
	first := &readDelivery{reply: newOwnerReplySlot()}
	second := &readDelivery{reply: newOwnerReplySlot()}
	for _, delivery := range []*readDelivery{first, second} {
		if err := parkAppliedFloorRead(owner, fixture.fence, 50, delivery); err != nil {
			t.Fatal(err)
		}
	}
	third := &readDelivery{reply: newOwnerReplySlot()}
	if err := parkAppliedFloorRead(owner, fixture.fence, 50, third); !errors.Is(err, ErrIngressFull) {
		t.Fatalf("third parked read err=%v, want ErrIngressFull", err)
	}
	if reply, ready := parkedReplyReady(third); !ready || !errors.Is(reply.err, ErrIngressFull) {
		t.Fatalf("third reply=%+v ready=%t", reply, ready)
	}
	// Parked reads also count against ReadIndex admission.
	fixture.host.mu.Lock()
	fixture.host.tokenErr = raftauthority.ErrNotQuorum
	fixture.host.mu.Unlock()
	linear := &readDelivery{reply: newOwnerReplySlot()}
	if err := owner.handle(ownerRequest{
		kind: requestReadLinear, group: fixture.group, reply: linear.reply,
		read: readRequest{fence: fixture.fence, delivery: linear},
	}); !errors.Is(err, ErrIngressFull) {
		t.Fatalf("ReadIndex admission over parked bound err=%v, want ErrIngressFull", err)
	}
	// A context-abandoned entry must never cause a refusal: a full bound
	// reclaims it before deciding.
	if !first.state.CompareAndSwap(readDeliveryPending, readDeliveryAbandoned) {
		t.Fatal("abandon first")
	}
	fourth := &readDelivery{reply: newOwnerReplySlot()}
	if err := parkAppliedFloorRead(owner, fixture.fence, 50, fourth); err != nil {
		t.Fatalf("park after abandonment err=%v", err)
	}
	if owner.ParkedFollowerReads() != 2 {
		t.Fatalf("parked=%d after reclaim, want 2", owner.ParkedFollowerReads())
	}
	fixture.setApplied(50)
	owner.settleParkedReads(fixture.group)
	for _, delivery := range []*readDelivery{second, fourth} {
		reply, ready := parkedReplyReady(delivery)
		if !ready || reply.err != nil {
			t.Fatalf("live parked reply=%+v ready=%t", reply, ready)
		}
		reply.read.generation.release()
	}
	if _, ready := parkedReplyReady(first); ready || owner.ParkedFollowerReads() != 0 {
		t.Fatalf("abandoned delivery was settled or bound leaked: parked=%d", owner.ParkedFollowerReads())
	}
}

func TestAppliedFloorFollowerReadPublicWaitContextAndStop(t *testing.T) {
	t.Run("invalid", func(t *testing.T) {
		fixture := newReadAuthorityOwnerFixture(t)
		defer fixture.close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		var cut LinearizableDataReadCut
		for name, request := range map[string]FollowerDataReadRequest{
			"zero-floor": {Fence: fixture.fence, Capability: serviceauthz.CapabilityDataRead, AppliedFloor: true},
			"read-cut": {Fence: fixture.fence, Capability: serviceauthz.CapabilityDataRead, AppliedFloor: true,
				MinimumApplied: 5, ReadCut: hlc.Timestamp{WallTime: 1}},
			"write-capability": {Fence: fixture.fence, Capability: serviceauthz.CapabilityDataWrite,
				AppliedFloor: true, MinimumApplied: 5},
		} {
			if err := fixture.owner.ReadFollowerDataInto(ctx, request, &cut); !errors.Is(err, ErrInvalidOwner) {
				t.Fatalf("%s err=%v, want ErrInvalidOwner", name, err)
			}
		}
		// No deadline means no bound on the wait: refuse rather than park.
		if err := fixture.owner.ReadFollowerDataInto(context.Background(), FollowerDataReadRequest{
			Fence: fixture.fence, Capability: serviceauthz.CapabilityDataRead, AppliedFloor: true, MinimumApplied: 5,
		}, &cut); !errors.Is(err, ErrInvalidOwner) {
			t.Fatalf("no-deadline err=%v, want ErrInvalidOwner", err)
		}
	})

	t.Run("context-expiry-releases-accounting", func(t *testing.T) {
		fixture := newReadAuthorityOwnerFixture(t)
		defer fixture.close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		result := make(chan error, 1)
		go func() {
			var cut LinearizableDataReadCut
			result <- fixture.owner.ReadFollowerDataInto(ctx, FollowerDataReadRequest{
				Fence: fixture.fence, Capability: serviceauthz.CapabilityDataRead,
				AppliedFloor: true, MinimumApplied: 60,
			}, &cut)
		}()
		<-fixture.handled
		if fixture.owner.ParkedFollowerReads() != 1 || fixture.owner.pendingReadItems.Load() != 1 {
			t.Fatalf("parked=%d reserved=%d, want 1/1",
				fixture.owner.ParkedFollowerReads(), fixture.owner.pendingReadItems.Load())
		}
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("expired wait err=%v, want context.Canceled", err)
		}
		if got := fixture.owner.pendingReadItems.Load(); got != 0 {
			t.Fatalf("caller reservation leaked: %d", got)
		}
		// The abandoned entry is reclaimed by the next pulse sweep without any
		// apply progress on the group.
		fixture.owner.sweepParkedReads()
		if got := fixture.owner.ParkedFollowerReads(); got != 0 {
			t.Fatalf("abandoned parked read not reclaimed: %d", got)
		}
	})

	t.Run("owner-stop-drains", func(t *testing.T) {
		fixture := newReadAuthorityOwnerFixture(t)
		defer fixture.close()
		fixture.owner.done = make(chan struct{})
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		result := make(chan error, 1)
		go func() {
			var cut LinearizableDataReadCut
			result <- fixture.owner.ReadFollowerDataInto(ctx, FollowerDataReadRequest{
				Fence: fixture.fence, Capability: serviceauthz.CapabilityDataRead,
				AppliedFloor: true, MinimumApplied: 60,
			}, &cut)
		}()
		<-fixture.handled
		_ = fixture.owner.stop(nil)
		if err := <-result; !errors.Is(err, ErrOwnerClosed) {
			t.Fatalf("stopped wait err=%v, want ErrOwnerClosed", err)
		}
		if fixture.owner.ParkedFollowerReads() != 0 || fixture.owner.pendingReadItems.Load() != 0 ||
			fixture.generation.pinCount() != 0 {
			t.Fatalf("stop left parked=%d reserved=%d pins=%d", fixture.owner.ParkedFollowerReads(),
				fixture.owner.pendingReadItems.Load(), fixture.generation.pinCount())
		}
	})
}

func TestReadLinearizableBarrierReturnsSerializedCut(t *testing.T) {
	barrier := func(t *testing.T, fixture readAuthorityOwnerFixture) (LinearizableBarrierResult, int, int) {
		t.Helper()
		result, err := fixture.owner.ReadLinearizableBarrier(t.Context(), LinearizableBarrierRequest{
			Fence: fixture.fence, Capability: serviceauthz.CapabilityDataRead,
		})
		if err != nil {
			t.Fatalf("barrier err=%v", err)
		}
		fixture.host.mu.Lock()
		defer fixture.host.mu.Unlock()
		if fixture.generation.pinCount() != 0 || fixture.owner.pendingReadItems.Load() != 0 {
			t.Fatalf("barrier retained pins=%d reserved=%d", fixture.generation.pinCount(),
				fixture.owner.pendingReadItems.Load())
		}
		return result, fixture.host.readIndexes, fixture.host.validations
	}

	t.Run("read-index", func(t *testing.T) {
		fixture := newReadAuthorityOwnerFixture(t)
		defer fixture.close()
		fixture.host.mu.Lock()
		fixture.host.tokenErr = raftauthority.ErrNotQuorum
		// The fixture's quorum barrier completes at index 19; a stale local
		// commit below it proves the barrier index, not status, is returned.
		fixture.host.status.Commit, fixture.host.status.Applied = 17, 17
		fixture.host.mu.Unlock()
		result, readIndexes, validations := barrier(t, fixture)
		if result.MinimumApplied != 19 || result.State.Identity.MemberID != fixture.fence.MemberID ||
			readIndexes != 1 || validations != 0 {
			t.Fatalf("ReadIndex barrier=%+v readIndexes=%d validations=%d, want floor 19", result, readIndexes, validations)
		}
	})

	t.Run("read-authority", func(t *testing.T) {
		fixture := newReadAuthorityOwnerFixture(t)
		defer fixture.close()
		fixture.host.mu.Lock()
		// Under a validated authority the serialized cut is the commit index,
		// which may exceed the leader's own applied index.
		fixture.host.status.Commit, fixture.host.status.Applied = 23, 19
		fixture.host.mu.Unlock()
		result, readIndexes, validations := barrier(t, fixture)
		if result.MinimumApplied != 23 || readIndexes != 0 || validations != 1 {
			t.Fatalf("authority barrier=%+v readIndexes=%d validations=%d, want floor 23", result, readIndexes, validations)
		}
	})

	t.Run("unvalidated-authority-falls-back-to-read-index", func(t *testing.T) {
		fixture := newReadAuthorityOwnerFixture(t)
		defer fixture.close()
		fixture.host.mu.Lock()
		fixture.host.status.Commit = 23
		fixture.host.validationErr = []error{raftauthority.ErrNotQuorum}
		fixture.host.mu.Unlock()
		result, readIndexes, validations := barrier(t, fixture)
		if result.MinimumApplied != 19 || readIndexes != 1 || validations != 1 {
			t.Fatalf("fallback barrier=%+v readIndexes=%d validations=%d, want the ReadIndex floor", result,
				readIndexes, validations)
		}
	})

	t.Run("refusals", func(t *testing.T) {
		fixture := newReadAuthorityOwnerFixture(t)
		defer fixture.close()
		if _, err := fixture.owner.ReadLinearizableBarrier(t.Context(), LinearizableBarrierRequest{
			Fence: fixture.fence, Capability: serviceauthz.CapabilityDataWrite,
		}); !errors.Is(err, ErrInvalidOwner) {
			t.Fatalf("write capability err=%v", err)
		}
		fixture.host.mu.Lock()
		fixture.host.status.LeaderID = 3
		fixture.host.mu.Unlock()
		var notLeader *NotLeaderError
		if _, err := fixture.owner.ReadLinearizableBarrier(t.Context(), LinearizableBarrierRequest{
			Fence: fixture.fence, Capability: serviceauthz.CapabilityDataRead,
		}); !errors.As(err, &notLeader) {
			t.Fatalf("follower barrier err=%v, want NotLeaderError", err)
		}
	})
}

// appliedFloorParkSettleCycle parks one applied-floor read one entry ahead of
// the replica, applies that entry and settles it, reusing one delivery.
func appliedFloorParkSettleCycle(fixture readAuthorityOwnerFixture, delivery *readDelivery, applied uint64) {
	delivery.state.Store(readDeliveryPending)
	if err := parkAppliedFloorRead(fixture.owner, fixture.fence, applied+1, delivery); err != nil {
		panic(err)
	}
	fixture.setApplied(applied + 1)
	fixture.owner.settleParkedReads(fixture.group)
	<-delivery.reply.done
	reply := delivery.reply.reply
	if reply.err != nil || reply.read.minimumApplied != applied+1 {
		panic(reply.err)
	}
	reply.read.generation.release()
	delivery.reply.reply = ownerReply{}
}

func TestAppliedFloorParkedSettleAllocatesNothing(t *testing.T) {
	fixture := newReadAuthorityOwnerFixture(t)
	defer fixture.close()
	delivery := &readDelivery{reply: newOwnerReplySlot()}
	applied := uint64(19)
	appliedFloorParkSettleCycle(fixture, delivery, applied)
	applied++
	if got := testing.AllocsPerRun(1000, func() {
		appliedFloorParkSettleCycle(fixture, delivery, applied)
		applied++
	}); got != 0 {
		t.Fatalf("parked applied-floor settle allocations = %v, want 0", got)
	}
}

func BenchmarkOwnerAppliedFloorParkSettle(b *testing.B) {
	fixture := newReadAuthorityOwnerFixture(b)
	defer fixture.close()
	delivery := &readDelivery{reply: newOwnerReplySlot()}
	applied := uint64(19)
	appliedFloorParkSettleCycle(fixture, delivery, applied)
	applied++
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		appliedFloorParkSettleCycle(fixture, delivery, applied)
		applied++
	}
}
