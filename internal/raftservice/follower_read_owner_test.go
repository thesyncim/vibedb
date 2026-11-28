package raftservice

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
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
