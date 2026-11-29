package raftservice

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"go.etcd.io/raft/v3"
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

func TestClosedTimestampPropagationSafetyAndClamping(t *testing.T) {
	fixture := newReadAuthorityOwnerFixture(t)
	fixture.host.status.RaftState = raft.StateLeader
	fixture.host.status.LeaderID = fixture.host.status.MemberID
	fixture.host.status.Commit = fixture.host.status.Applied

	tracker := hlc.NewClosedTimestampTracker()
	fixture.owner.BindClosedTimestampTracker(tracker)

	var wall atomic.Int64
	wall.Store(int64(100 * time.Millisecond))
	clock := hlc.NewClock(func() int64 { return wall.Load() }, 0)

	var pendingTS atomic.Int64
	var emitted []ClosedTimestampUpdate

	// Invalid configs fail closed.
	if err := fixture.owner.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{
		Clock:          clock,
		TargetDuration: 0,
	}); !errors.Is(err, ErrInvalidOwner) {
		t.Fatalf("zero TargetDuration err=%v, want ErrInvalidOwner", err)
	}
	if err := fixture.owner.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{
		Clock:          clock,
		TargetDuration: 10 * time.Millisecond,
		EmitInterval:   -1,
	}); !errors.Is(err, ErrInvalidOwner) {
		t.Fatalf("negative EmitInterval err=%v, want ErrInvalidOwner", err)
	}

	if err := fixture.owner.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{
		Clock:          clock,
		TargetDuration: 10 * time.Millisecond,
		EmitInterval:   5 * time.Millisecond,
		Publish: func(u ClosedTimestampUpdate) {
			emitted = append(emitted, u)
		},
		MinPendingWriteTS: func(raftmember.GroupKey) hlc.Timestamp {
			if w := pendingTS.Load(); w > 0 {
				return hlc.Timestamp{WallTime: w, Logical: 0}
			}
			return hlc.Timestamp{}
		},
	}); err != nil {
		t.Fatalf("BindClosedTimestampPropagation: %v", err)
	}

	// 1) Initial emission on active caught-up leader: closedTS = 100ms - 10ms = 90ms.
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if len(emitted) != 1 {
		t.Fatalf("emitted=%d, want 1", len(emitted))
	}
	wantT1 := hlc.Timestamp{WallTime: int64(90 * time.Millisecond)}
	if emitted[0].ClosedTS != wantT1 || emitted[0].Term != fixture.host.status.Term ||
		emitted[0].MinimumApplied != fixture.host.status.Commit {
		t.Fatalf("first update = %+v, want TS=%v Term=%d MinApplied=%d",
			emitted[0], wantT1, fixture.host.status.Term, fixture.host.status.Commit)
	}
	if got := tracker.SafeFollowerReadTS(ClosedTimestampGroupID(fixture.group)); got != wantT1 {
		t.Fatalf("tracker TS=%v, want %v", got, wantT1)
	}

	// 2) Within EmitInterval (only +2ms): must NOT emit.
	wall.Add(int64(2 * time.Millisecond))
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if len(emitted) != 1 {
		t.Fatalf("within EmitInterval emitted=%d, want 1", len(emitted))
	}

	// 3) Uncommitted write at 95ms: even when wall jumps to 200ms (200ms-10ms=190ms > 95ms),
	// closedTS MUST clamp strictly below 95ms (<= (95ms).Prev()).
	uncommitted := hlc.Timestamp{WallTime: int64(95 * time.Millisecond)}
	pendingTS.Store(uncommitted.WallTime)
	wall.Store(int64(200 * time.Millisecond))
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if len(emitted) != 2 {
		t.Fatalf("clamped emitted=%d, want 2", len(emitted))
	}
	if !emitted[1].ClosedTS.Less(uncommitted) {
		t.Fatalf("closedTS %v advanced to/past uncommitted write %v", emitted[1].ClosedTS, uncommitted)
	}
	if emitted[1].ClosedTS != uncommitted.Prev() {
		t.Fatalf("clamped closedTS=%v, want %v", emitted[1].ClosedTS, uncommitted.Prev())
	}

	// Subsequent emission while same uncommitted write is still pending must not advance further.
	wall.Add(int64(20 * time.Millisecond))
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if len(emitted) != 2 {
		t.Fatalf("repeat while clamped emitted=%d, want 2", len(emitted))
	}

	// 4) Once uncommitted write clears, closedTS advances past uncommitted TS.
	pendingTS.Store(0)
	fixture.host.status.Commit++
	fixture.host.status.Applied = fixture.host.status.Commit
	wall.Add(int64(20 * time.Millisecond)) // wall = 240ms -> closedTS = 230ms
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if len(emitted) != 3 {
		t.Fatalf("post-commit emitted=%d, want 3", len(emitted))
	}
	if !uncommitted.Less(emitted[2].ClosedTS) || emitted[2].MinimumApplied != fixture.host.status.Commit {
		t.Fatalf("post-commit update = %+v, want TS>%v MinApplied=%d",
			emitted[2], uncommitted, fixture.host.status.Commit)
	}

	// 5) Leader transfer in progress -> stop emitting immediately.
	wall.Add(int64(20 * time.Millisecond))
	fixture.host.status.LeadTransferee = 99
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if len(emitted) != 3 {
		t.Fatalf("during leader transfer emitted=%d, want 3", len(emitted))
	}
	fixture.host.status.LeadTransferee = 0

	// 6) Leader step-down -> stop emitting immediately.
	wall.Add(int64(20 * time.Millisecond))
	fixture.host.status.RaftState = raft.StateFollower
	fixture.host.status.LeaderID = fixture.host.status.MemberID + 1
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if len(emitted) != 3 {
		t.Fatalf("after step-down emitted=%d, want 3", len(emitted))
	}
	// Restore leader in a higher term, verify emission resumes monotonically.
	fixture.host.status.RaftState = raft.StateLeader
	fixture.host.status.LeaderID = fixture.host.status.MemberID
	fixture.host.status.Term++
	wall.Add(int64(20 * time.Millisecond))
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if len(emitted) != 4 || emitted[3].Term != fixture.host.status.Term {
		t.Fatalf("after re-election emitted=%+v, want len 4 at term %d", emitted, fixture.host.status.Term)
	}

	// 7) Fenced generation -> stop emitting immediately.
	fixture.generation.fence()
	wall.Add(int64(20 * time.Millisecond))
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if len(emitted) != 4 {
		t.Fatalf("after fence emitted=%d, want 4", len(emitted))
	}
}

func TestApplyClosedTimestampUpdateTermFence(t *testing.T) {
	fixture := newReadAuthorityOwnerFixture(t)
	fixture.host.status.Term = 5
	tracker := hlc.NewClosedTimestampTracker()
	fixture.owner.BindClosedTimestampTracker(tracker)

	// Stale term (4 < 5) must fail closed with *NotLeaderError.
	reply := newOwnerReplySlot()
	err := fixture.owner.handle(ownerRequest{
		kind:            requestAdvanceClosedTimestamp,
		group:           fixture.group,
		closedTimestamp: hlc.Timestamp{WallTime: 10_000},
		closedApplied:   fixture.host.status.Applied,
		closedTerm:      4,
		reply:           reply,
	})
	var notLeader *NotLeaderError
	if !errors.As(err, &notLeader) {
		t.Fatalf("stale-term handle err=%v, want *NotLeaderError", err)
	}
	if r := reply.recv(); !errors.As(r.err, &notLeader) || r.committed {
		t.Fatalf("stale-term reply=%+v, want *NotLeaderError", r)
	}
	if got := tracker.SafeFollowerReadTS(ClosedTimestampGroupID(fixture.group)); !got.IsEmpty() {
		t.Fatalf("stale-term mutated tracker to %v", got)
	}

	// Matching term (5 == 5) succeeds.
	reply = newOwnerReplySlot()
	if err := fixture.owner.handle(ownerRequest{
		kind:            requestAdvanceClosedTimestamp,
		group:           fixture.group,
		closedTimestamp: hlc.Timestamp{WallTime: 10_000},
		closedApplied:   fixture.host.status.Applied,
		closedTerm:      5,
		reply:           reply,
	}); err != nil {
		t.Fatalf("matching-term err=%v", err)
	}
	if r := reply.recv(); r.err != nil || !r.committed {
		t.Fatalf("matching-term reply=%+v, want committed", r)
	}
	// Invalid inputs to ApplyClosedTimestampUpdate fail closed.
	if _, err := fixture.owner.ApplyClosedTimestampUpdate(t.Context(), ClosedTimestampUpdate{
		Group: fixture.group, Term: 0, ClosedTS: hlc.Timestamp{WallTime: 20_000}, MinimumApplied: 1,
	}); !errors.Is(err, ErrInvalidOwner) {
		t.Fatalf("zero term err=%v, want ErrInvalidOwner", err)
	}
}

type quiescentClosedTSFakeHost struct {
	ownerHost
	mu        sync.Mutex
	active    bool
	quiescent map[raftmember.GroupKey]bool
	statuses  map[raftmember.GroupKey]raftmember.RuntimeStatus
	ticked    atomic.Int64
	woken     atomic.Int64
}

func (h *quiescentClosedTSFakeHost) HasActiveGroups() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.active
}

func (h *quiescentClosedTSFakeHost) RequestTickActive() (int, int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.active {
		return 0, len(h.quiescent), nil
	}
	ticked, skipped := 0, 0
	for _, q := range h.quiescent {
		if q {
			skipped++
		} else {
			ticked++
		}
	}
	h.ticked.Add(int64(ticked))
	return ticked, skipped, nil
}

func (h *quiescentClosedTSFakeHost) IsIdleQuiescent(group raftmember.GroupKey) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.quiescent[group], nil
}

func (h *quiescentClosedTSFakeHost) Status(group raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.statuses[group], nil
}

func (h *quiescentClosedTSFakeHost) WakeGroup(group raftmember.GroupKey) error {
	h.woken.Add(1)
	return nil
}

func (h *quiescentClosedTSFakeHost) PopOutbound() (raftmember.OutboundMessage, bool) {
	return raftmember.OutboundMessage{}, false
}

func (h *quiescentClosedTSFakeHost) RunOne() (multiraft.Progress, bool, error) {
	return multiraft.Progress{}, false, nil
}

func (h *quiescentClosedTSFakeHost) Close() error { return nil }

func TestClosedTimestampPropagationQuiescentZeroChurn(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	activeGroup := peerServerTestGroup()
	quiescentGroup := activeGroup
	quiescentGroup.GroupID[0] ^= 0xff

	host := &quiescentClosedTSFakeHost{
		active: true,
		quiescent: map[raftmember.GroupKey]bool{
			activeGroup:    false,
			quiescentGroup: true,
		},
		statuses: map[raftmember.GroupKey]raftmember.RuntimeStatus{
			activeGroup: {
				MemberID: 1, LeaderID: 1, Term: 2, Commit: 10, Applied: 10, RaftState: raft.StateLeader,
			},
			quiescentGroup: {
				MemberID: 1, LeaderID: 1, Term: 2, Commit: 10, Applied: 10, RaftState: raft.StateLeader,
			},
		},
	}
	pulse := make(chan struct{}, 1)
	owner := &Owner{
		host:    host,
		groups:  []raftmember.GroupKey{activeGroup, quiescentGroup},
		pulse:   pulse,
		ingress: make(chan ownerRequest, 4),
		ready:   make(chan struct{}),
		done:    make(chan struct{}),
		limits:  Limits{MaxIngressItems: 4, MaxIngressBytes: 4096, MaxPendingOutboundBytes: 4096},
		members: map[raftmember.GroupKey]ownerMember{
			activeGroup: {
				identity:   raftmember.RuntimeIdentity{Group: activeGroup, MemberID: 1},
				state:      memberServing,
				generation: &ownerGeneration{},
			},
			quiescentGroup: {
				identity:   raftmember.RuntimeIdentity{Group: quiescentGroup, MemberID: 1},
				state:      memberServing,
				generation: &ownerGeneration{},
			},
		},
	}

	var wall atomic.Int64
	wall.Store(int64(100 * time.Millisecond))
	clock := hlc.NewClock(func() int64 { return wall.Load() }, 0)

	var activeEmits, quiescentEmits atomic.Int64
	emitCh := make(chan ClosedTimestampUpdate, 16)
	if err := owner.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{
		Clock:          clock,
		TargetDuration: 10 * time.Millisecond,
		EmitInterval:   5 * time.Millisecond,
		Publish: func(u ClosedTimestampUpdate) {
			if u.Group == activeGroup {
				activeEmits.Add(1)
			} else if u.Group == quiescentGroup {
				quiescentEmits.Add(1)
			}
			select {
			case emitCh <- u:
			default:
			}
		},
	}); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- owner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	<-owner.ready

	// Drive 3 pulses with advancing wall clock: activeGroup emits, quiescentGroup MUST NOT emit or wake.
	for i := 0; i < 3; i++ {
		wall.Add(int64(10 * time.Millisecond))
		pulse <- struct{}{}
		select {
		case u := <-emitCh:
			if u.Group != activeGroup {
				t.Fatalf("unexpected emission for non-active group %v", u.Group)
			}
		case <-ctx.Done():
			t.Fatal("active group did not emit closed timestamp on pulse")
		}
	}
	if got := quiescentEmits.Load(); got != 0 {
		t.Fatalf("quiescent group emitted %d closed timestamps, want 0", got)
	}
	if got := host.woken.Load(); got != 0 {
		t.Fatalf("quiescent group was woken %d times, want 0", got)
	}

	// Now quiesce all groups: pulses must emit 0 updates across all groups.
	host.mu.Lock()
	host.active = false
	host.quiescent[activeGroup] = true
	host.mu.Unlock()

	beforeActive := activeEmits.Load()
	for i := 0; i < 5; i++ {
		wall.Add(int64(10 * time.Millisecond))
		pulse <- struct{}{}
		time.Sleep(2 * time.Millisecond)
	}
	if activeEmits.Load() != beforeActive || quiescentEmits.Load() != 0 {
		t.Fatalf("fully quiescent lane emitted updates: active delta=%d quiescent=%d, want 0/0",
			activeEmits.Load()-beforeActive, quiescentEmits.Load())
	}
}

func BenchmarkOwnerMaybeEmitClosedTimestamp(b *testing.B) {
	fixture := newReadAuthorityOwnerFixture(b)
	fixture.host.status.RaftState = raft.StateLeader
	fixture.host.status.LeaderID = fixture.host.status.MemberID
	fixture.host.status.Commit = fixture.host.status.Applied

	tracker := hlc.NewClosedTimestampTracker()
	fixture.owner.BindClosedTimestampTracker(tracker)

	var wall int64 = int64(100 * time.Millisecond)
	clock := hlc.NewClock(func() int64 { return wall }, 0)
	var emitted uint64
	if err := fixture.owner.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{
		Clock:          clock,
		TargetDuration: 10 * time.Millisecond,
		EmitInterval:   time.Millisecond,
		Publish: func(ClosedTimestampUpdate) {
			emitted++
		},
	}); err != nil {
		b.Fatal(err)
	}
	// Warm up tracker map slot.
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wall += int64(2 * time.Millisecond)
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	}
	if emitted == 0 {
		b.Fatal("expected emissions")
	}
}

type pinnedRegistryHost struct {
	ownerHost
	mu     sync.Mutex
	status raftmember.RuntimeStatus
}

func (h *pinnedRegistryHost) EnqueueTrackedProposal(
	raftmember.GroupKey, []byte, multiraft.ProposalToken,
) error {
	return nil
}

func (h *pinnedRegistryHost) Status(raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.status, nil
}

func (h *pinnedRegistryHost) PopOutbound() (raftmember.OutboundMessage, bool) {
	return raftmember.OutboundMessage{}, false
}

func (h *pinnedRegistryHost) RunOne() (multiraft.Progress, bool, error) {
	return multiraft.Progress{}, false, nil
}

func (h *pinnedRegistryHost) Close() error { return nil }

func TestClosedTimestampPropagationRealRegistryClampingAndFailClosed(t *testing.T) {
	group := peerServerTestGroup()
	newTestRegistry := func() *raftserve.Registry {
		t.Helper()
		reg, err := raftserve.NewRegistry(raftserve.Limits{
			MaxGroups: 1, MaxOutstandingIdentities: 8,
			MaxOutstandingAttempts: 8, MaxWaiters: 8,
			MaxAttemptsPerIdentity:     2,
			MaxRetainedCompletionBytes: 8 * int64(replicatedstate.MaxCompletionEnvelopeBytes),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reg.Close() })
		return reg
	}
	registry := newTestRegistry()

	host := &pinnedRegistryHost{
		status: raftmember.RuntimeStatus{
			MemberID:  1,
			LeaderID:  1,
			Term:      2,
			Commit:    10,
			Applied:   10,
			RaftState: raft.StateLeader,
		},
	}
	storeID := [16]byte{1}
	identity := raftmember.RuntimeIdentity{
		Group:                  group,
		AllocationGeneration:   1,
		MemberID:               1,
		StoreID:                storeID,
		NodeIncarnation:        1,
		RelationManifestDigest: [32]byte{1},
	}
	cmdFence := CommandFence{
		ActivePolicyGeneration: 1,
		ProtectionEpoch:        1,
		OwnershipEpoch:         1,
		SchemaGeneration:       1,
		RoutingVersion:         1,
		RouteGeneration:        1,
		ReplicaSetVersion:      1,
		RelationManifestDigest: [32]byte{1},
	}
	owner := &Owner{
		host:     host,
		registry: registry,
		groups:   []raftmember.GroupKey{group},
		members: map[raftmember.GroupKey]ownerMember{
			group: {
				identity:   identity,
				command:    cmdFence,
				state:      memberServing,
				generation: &ownerGeneration{},
			},
		},
	}
	tracker := hlc.NewClosedTimestampTracker()
	owner.BindClosedTimestampTracker(tracker)

	var wall atomic.Int64
	wall.Store(int64(150 * time.Millisecond))
	clock := hlc.NewClock(func() int64 { return wall.Load() }, 0)

	var emitted []ClosedTimestampUpdate
	if err := owner.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{
		Clock:          clock,
		TargetDuration: 10 * time.Millisecond,
		EmitInterval:   5 * time.Millisecond,
		Publish: func(u ClosedTimestampUpdate) {
			emitted = append(emitted, u)
		},
	}); err != nil {
		t.Fatalf("BindClosedTimestampPropagation: %v", err)
	}

	admitProposal := func(seq uint64) raftserve.Waiter {
		t.Helper()
		payload := proposalPrefixValueCommand(t, group, seq, []byte("val"))
		reply := newOwnerReplySlot()
		if err := owner.handle(ownerRequest{
			kind:  requestProposal,
			group: group,
			fence: ServingFence{
				Group:                group,
				AllocationGeneration: 1,
				Command:              cmdFence,
				MemberID:             1,
				StoreID:              storeID,
				NodeIncarnation:      1,
				Term:                 host.status.Term,
			},
			data:     payload,
			reply:    reply,
			bytes:    int64(len(payload)),
			delivery: &proposalDelivery{},
		}); err != nil {
			t.Fatalf("handle(requestProposal seq=%d): %v", seq, err)
		}
		r := reply.recv()
		if r.err != nil {
			t.Fatalf("proposal seq=%d reply err=%v", seq, r.err)
		}
		return r.waiter
	}

	// 1) Admit a proposal in term 2 BEFORE any closed-timestamp emission has
	// occurred in term 2. The recorded pendingWriteTS (150ms) must NOT be wiped
	// on the first emission in term 2; closedTS must clamp to (150ms).Prev().
	w1 := admitProposal(1)
	if !registry.GroupHasPendingProposals(group) {
		t.Fatal("expected registry to have pending proposal")
	}
	admitTS := hlc.Timestamp{WallTime: int64(150 * time.Millisecond)}
	wall.Store(int64(200 * time.Millisecond))
	owner.maybeEmitClosedTimestamp(group)
	if len(emitted) != 1 {
		t.Fatalf("emitted=%d, want 1 (clamped below pending proposal)", len(emitted))
	}
	if emitted[0].ClosedTS != admitTS.Prev() {
		t.Fatalf("clamped closedTS=%v, want %v", emitted[0].ClosedTS, admitTS.Prev())
	}

	// Further wall advancement while the proposal remains pending must NOT advance closedTS.
	wall.Store(int64(250 * time.Millisecond))
	owner.maybeEmitClosedTimestamp(group)
	if len(emitted) != 1 {
		t.Fatalf("repeat while pending emitted=%d, want 1", len(emitted))
	}

	// 2) Once the pending proposal drains, closedTS advances past admitTS.
	_ = w1
	registry = newTestRegistry()
	owner.registry = registry
	if registry.GroupHasPendingProposals(group) {
		t.Fatal("expected registry pending proposals to be cleared")
	}
	host.status.Commit++
	host.status.Applied = host.status.Commit
	wall.Store(int64(260 * time.Millisecond))
	owner.maybeEmitClosedTimestamp(group)
	if len(emitted) != 2 {
		t.Fatalf("post-drain emitted=%d, want 2", len(emitted))
	}
	wantPostDrain := hlc.Timestamp{WallTime: int64(250 * time.Millisecond)}
	if emitted[1].ClosedTS != wantPostDrain {
		t.Fatalf("post-drain closedTS=%v, want %v", emitted[1].ClosedTS, wantPostDrain)
	}

	// 3) Fail-closed when propagation is bound mid-flight while a proposal is
	// already pending in raftserve.Registry with no recorded admission timestamp.
	if err := owner.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{Clock: nil}); err != nil {
		t.Fatal(err)
	}
	wall.Store(int64(300 * time.Millisecond))
	w2 := admitProposal(2)
	if err := owner.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{
		Clock:          clock,
		TargetDuration: 10 * time.Millisecond,
		EmitInterval:   5 * time.Millisecond,
		Publish: func(u ClosedTimestampUpdate) {
			emitted = append(emitted, u)
		},
	}); err != nil {
		t.Fatal(err)
	}
	wall.Store(int64(400 * time.Millisecond))
	owner.maybeEmitClosedTimestamp(group)
	if len(emitted) != 2 {
		t.Fatalf("mid-flight unknown pending proposal emitted=%d, want 2 (fail closed)", len(emitted))
	}
	// Admitting another proposal while the unknown-timestamp one is still pending must stay fail-closed.
	w3 := admitProposal(3)
	wall.Store(int64(450 * time.Millisecond))
	owner.maybeEmitClosedTimestamp(group)
	if len(emitted) != 2 {
		t.Fatalf("second proposal behind unknown pending emitted=%d, want 2 (fail closed)", len(emitted))
	}
	// After all pending proposals drain, emission resumes.
	_, _ = w2, w3
	registry = newTestRegistry()
	owner.registry = registry
	wall.Store(int64(500 * time.Millisecond))
	owner.maybeEmitClosedTimestamp(group)
	if len(emitted) != 3 {
		t.Fatalf("after mid-flight drain emitted=%d, want 3", len(emitted))
	}
}

func TestApplyClosedTimestampUpdateClockOffsetExceeded(t *testing.T) {
	fixture := newReadAuthorityOwnerFixture(t)
	fixture.host.status.Term = 5
	tracker := hlc.NewClosedTimestampTracker()
	fixture.owner.BindClosedTimestampTracker(tracker)

	var wall atomic.Int64
	wall.Store(int64(time.Second))
	clock := hlc.NewClock(func() int64 { return wall.Load() }, 500*time.Millisecond)
	if err := fixture.owner.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{
		Clock:          clock,
		TargetDuration: 10 * time.Millisecond,
	}); err != nil {
		t.Fatal(err)
	}

	// Remote ClosedTS ahead of local physical wall by 2s (> 500ms MaxOffset)
	// must fail closed with hlc.ErrClockOffsetExceeded without mutating state.
	reply := newOwnerReplySlot()
	err := fixture.owner.handle(ownerRequest{
		kind:            requestAdvanceClosedTimestamp,
		group:           fixture.group,
		closedTimestamp: hlc.Timestamp{WallTime: int64(3 * time.Second)},
		closedApplied:   fixture.host.status.Applied,
		closedTerm:      5,
		reply:           reply,
	})
	if !errors.Is(err, hlc.ErrClockOffsetExceeded) {
		t.Fatalf("clock-offset handle err=%v, want hlc.ErrClockOffsetExceeded", err)
	}
	if r := reply.recv(); !errors.Is(r.err, hlc.ErrClockOffsetExceeded) || r.committed {
		t.Fatalf("clock-offset reply=%+v, want ErrClockOffsetExceeded", r)
	}
	if got := tracker.SafeFollowerReadTS(ClosedTimestampGroupID(fixture.group)); !got.IsEmpty() {
		t.Fatalf("clock-offset mutated tracker to %v", got)
	}

	// Update within MaxOffset (1.2s) succeeds and advances both local clock and tracker.
	okTS := hlc.Timestamp{WallTime: int64(1200 * time.Millisecond)}
	reply = newOwnerReplySlot()
	if err := fixture.owner.handle(ownerRequest{
		kind:            requestAdvanceClosedTimestamp,
		group:           fixture.group,
		closedTimestamp: okTS,
		closedApplied:   fixture.host.status.Applied,
		closedTerm:      5,
		reply:           reply,
	}); err != nil {
		t.Fatalf("in-bound handle err=%v", err)
	}
	if r := reply.recv(); r.err != nil || !r.committed {
		t.Fatalf("in-bound reply=%+v, want committed", r)
	}
	if got := tracker.SafeFollowerReadTS(ClosedTimestampGroupID(fixture.group)); got != okTS {
		t.Fatalf("tracker TS=%v, want %v", got, okTS)
	}
	if !okTS.Less(clock.Peek()) {
		t.Fatalf("local clock Peek=%v did not catch up past %v", clock.Peek(), okTS)
	}
}

func TestExecutionOwnersClosedTimestampPropagationAndRouting(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	groupA := peerServerTestGroup()
	groupB := groupA
	groupB.GroupID[0] ^= 0xaa
	unknownGroup := groupA
	unknownGroup.GroupID[0] ^= 0x55

	makeLane := func(group raftmember.GroupKey, quiescent bool, term uint64) (*Owner, *quiescentClosedTSFakeHost, chan struct{}) {
		host := &quiescentClosedTSFakeHost{
			active:    !quiescent,
			quiescent: map[raftmember.GroupKey]bool{group: quiescent},
			statuses: map[raftmember.GroupKey]raftmember.RuntimeStatus{
				group: {MemberID: 1, LeaderID: 1, Term: term, Commit: 10, Applied: 10, RaftState: raft.StateLeader},
			},
		}
		pulse := make(chan struct{}, 2)
		owner := &Owner{
			host:    host,
			groups:  []raftmember.GroupKey{group},
			pulse:   pulse,
			ingress: make(chan ownerRequest, 8),
			ready:   make(chan struct{}),
			done:    make(chan struct{}),
			limits:  Limits{MaxIngressItems: 8, MaxIngressBytes: 4096, MaxPendingOutboundBytes: 4096},
			members: map[raftmember.GroupKey]ownerMember{
				group: {
					identity:   raftmember.RuntimeIdentity{Group: group, MemberID: 1},
					state:      memberServing,
					generation: &ownerGeneration{},
				},
			},
		}
		return owner, host, pulse
	}

	ownerA, hostA, pulseA := makeLane(groupA, false, 3)
	ownerB, hostB, pulseB := makeLane(groupB, true, 4)

	owners := &ExecutionOwners{
		owners: []*Owner{ownerA, ownerB},
	}
	owners.byGroup.Store(&executionOwnerGroups{
		values: map[raftmember.GroupKey]executionOwnerRoute{
			groupA: {owner: ownerA},
			groupB: {owner: ownerB},
		},
	})

	tracker := hlc.NewClosedTimestampTracker()
	owners.BindClosedTimestampTracker(tracker)

	var wall atomic.Int64
	wall.Store(int64(100 * time.Millisecond))
	clock := hlc.NewClock(func() int64 { return wall.Load() }, 0)

	var emitsA, emitsB atomic.Int64
	if err := owners.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{
		Clock:          clock,
		TargetDuration: 10 * time.Millisecond,
		EmitInterval:   5 * time.Millisecond,
		Publish: func(u ClosedTimestampUpdate) {
			switch u.Group {
			case groupA:
				emitsA.Add(1)
			case groupB:
				emitsB.Add(1)
			}
		},
	}); err != nil {
		t.Fatalf("ExecutionOwners.BindClosedTimestampPropagation: %v", err)
	}

	runCtx, stop := context.WithCancel(ctx)
	doneA := make(chan error, 1)
	doneB := make(chan error, 1)
	go func() { doneA <- ownerA.Run(runCtx) }()
	go func() { doneB <- ownerB.Run(runCtx) }()
	<-ownerA.ready
	<-ownerB.ready
	defer func() {
		stop()
		<-doneA
		<-doneB
	}()

	// Pulse both lanes: active lane A emits, quiescent lane B emits 0 and wakes 0.
	pulseA <- struct{}{}
	pulseB <- struct{}{}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && emitsA.Load() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if emitsA.Load() == 0 {
		t.Fatal("active lane A did not emit closed timestamp")
	}
	if emitsB.Load() != 0 || hostB.woken.Load() != 0 {
		t.Fatalf("quiescent lane B churned: emits=%d woken=%d", emitsB.Load(), hostB.woken.Load())
	}

	// ExecutionOwners.ApplyClosedTimestampUpdate routes to lane B and enforces term match.
	tsB := hlc.Timestamp{WallTime: int64(200 * time.Millisecond)}
	if _, err := owners.ApplyClosedTimestampUpdate(ctx, ClosedTimestampUpdate{
		Group: groupB, Term: 3, ClosedTS: tsB, MinimumApplied: 10,
	}); err == nil {
		t.Fatal("expected term mismatch error on lane B")
	}
	if adv, err := owners.ApplyClosedTimestampUpdate(ctx, ClosedTimestampUpdate{
		Group: groupB, Term: 4, ClosedTS: tsB, MinimumApplied: 10,
	}); err != nil || !adv {
		t.Fatalf("lane B ApplyClosedTimestampUpdate = (%v, %v), want (true, nil)", adv, err)
	}
	if got := tracker.SafeFollowerReadTS(ClosedTimestampGroupID(groupB)); got != tsB {
		t.Fatalf("lane B tracker TS=%v, want %v", got, tsB)
	}
	if _, err := owners.ApplyClosedTimestampUpdate(ctx, ClosedTimestampUpdate{
		Group: unknownGroup, Term: 1, ClosedTS: tsB, MinimumApplied: 1,
	}); !errors.Is(err, ErrExecutionGroup) {
		t.Fatalf("unknown group err=%v, want ErrExecutionGroup", err)
	}
	_ = hostA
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
