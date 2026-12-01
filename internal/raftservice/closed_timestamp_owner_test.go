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
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// closedTSTestHost is the narrow Host a closed-timestamp owner touches. It
// records ReadIndex contexts without retaining the caller's slice and, when
// turns is set, completes each barrier on the next RunOne.
type closedTSTestHost struct {
	ownerHost
	mu           sync.Mutex
	status       raftmember.RuntimeStatus
	conf         pb.ConfState
	quiescent    bool
	readIndexErr error
	readIndexes  int
	last         [16]byte
	turns        chan multiraft.Progress
	outcome      []raftmodel.ReadOutcome
}

func (host *closedTSTestHost) Status(raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	host.mu.Lock()
	defer host.mu.Unlock()
	return host.status, nil
}

func (host *closedTSTestHost) ReadIndex(group raftmember.GroupKey, context []byte) error {
	host.mu.Lock()
	defer host.mu.Unlock()
	if host.readIndexErr != nil {
		return host.readIndexErr
	}
	host.readIndexes++
	host.last = [16]byte(context)
	if host.turns != nil {
		host.outcome = []raftmodel.ReadOutcome{{Barrier: raftmodel.ReadBarrier{
			Context: append([]byte(nil), context...), Index: host.status.Commit, Term: host.status.Term, Incarnation: 4,
		}}}
		host.turns <- multiraft.Progress{Group: group, ReadOutcomes: host.outcome}
	}
	return nil
}

func (host *closedTSTestHost) Publication(raftmember.GroupKey) (raftmodel.Publication, error) {
	return raftmodel.Publication{Applied: host.status.Applied, ConfState: &host.conf}, nil
}

func (host *closedTSTestHost) IsIdleQuiescent(raftmember.GroupKey) (bool, error) {
	host.mu.Lock()
	defer host.mu.Unlock()
	return host.quiescent, nil
}

func (host *closedTSTestHost) EnqueueTrackedProposal(raftmember.GroupKey, []byte, multiraft.ProposalToken) error {
	return nil
}

func (host *closedTSTestHost) PopOutbound() (raftmember.OutboundMessage, bool) {
	return raftmember.OutboundMessage{}, false
}

func (host *closedTSTestHost) RunOne() (multiraft.Progress, bool, error) {
	if host.turns != nil {
		select {
		case progress := <-host.turns:
			return progress, true, nil
		default:
		}
	}
	return multiraft.Progress{}, false, nil
}

func (host *closedTSTestHost) Close() error { return nil }

func (host *closedTSTestHost) setStatus(update func(*raftmember.RuntimeStatus)) {
	host.mu.Lock()
	update(&host.status)
	host.mu.Unlock()
}

// closedTSTestSink records sends by value and answers per destination.
type closedTSTestSink struct {
	mu    sync.Mutex
	sent  []raftmember.OutboundMessage
	count int
	errs  map[uint64]error
	note  chan struct{}
}

func (sink *closedTSTestSink) Send(message raftmember.OutboundMessage) error {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if err := sink.errs[message.To]; err != nil {
		return err
	}
	sink.count++
	if len(sink.sent) < cap(sink.sent) {
		sink.sent = append(sink.sent, message)
	}
	if sink.note != nil {
		select {
		case sink.note <- struct{}{}:
		default:
		}
	}
	return nil
}

func (sink *closedTSTestSink) snapshot() []raftmember.OutboundMessage {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	return append([]raftmember.OutboundMessage(nil), sink.sent...)
}

type closedTSTestFixture struct {
	owner   *Owner
	host    *closedTSTestHost
	sink    *closedTSTestSink
	group   raftmember.GroupKey
	wall    *atomic.Int64
	clock   *hlc.Clock
	tracker *hlc.ClosedTimestampTracker
	fence   ServingFence
	command CommandFence
	// outcome is reused so a completion allocates nothing in the test harness.
	outcome []raftmodel.ReadOutcome
	context [16]byte
}

// newClosedTSTestFixture builds a leader of term 2 at commit 10 in a
// three-voter group whose other members are 2 and 3.
func newClosedTSTestFixture(t testing.TB) *closedTSTestFixture {
	t.Helper()
	group := peerServerTestGroup()
	command := CommandFence{
		ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1, SchemaGeneration: 1,
		RoutingVersion: 1, RouteGeneration: 1, ReplicaSetVersion: 1, RelationManifestDigest: [32]byte{1},
	}
	identity := raftmember.RuntimeIdentity{
		Group: group, AllocationGeneration: 1, MemberID: 1, StoreID: [16]byte{1},
		NodeIncarnation: 4, RelationManifestDigest: [32]byte{1},
	}
	host := &closedTSTestHost{
		status: raftmember.RuntimeStatus{MemberID: 1, LeaderID: 1, Term: 2, Commit: 10, Applied: 10, RaftState: raft.StateLeader},
		conf:   pb.ConfState{Voters: []uint64{1, 2, 3}},
	}
	sink := &closedTSTestSink{sent: make([]raftmember.OutboundMessage, 0, 64)}
	owner := &Owner{
		host: host, outbound: sink, groups: []raftmember.GroupKey{group},
		members: map[raftmember.GroupKey]ownerMember{group: {
			identity: identity, command: command, state: memberServing, generation: &ownerGeneration{},
		}},
		ingress: make(chan ownerRequest, 8), ready: make(chan struct{}), done: make(chan struct{}),
		limits: Limits{MaxIngressItems: 8, MaxIngressBytes: 1 << 20, MaxPendingOutboundBytes: 1 << 20,
			MaxPendingReadItems: 4, MaxPendingReadBytes: 1 << 20},
		pendingReads: make(map[[16]byte]*readDelivery),
	}
	wall := new(atomic.Int64)
	wall.Store(int64(100 * time.Millisecond))
	clock := hlc.NewClock(func() int64 { return wall.Load() }, 0)
	tracker := hlc.NewClosedTimestampTracker()
	owner.BindClosedTimestampTracker(tracker)
	if err := owner.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{
		Clock: clock, EmitInterval: 5 * time.Millisecond,
	}); err != nil {
		t.Fatal(err)
	}
	return &closedTSTestFixture{
		owner: owner, host: host, sink: sink, group: group, wall: wall, clock: clock, tracker: tracker,
		fence: ServingFence{Group: group, AllocationGeneration: 1, Command: command, MemberID: 1,
			StoreID: [16]byte{1}, NodeIncarnation: 4, Term: 2},
		command: command,
		outcome: make([]raftmodel.ReadOutcome, 1),
	}
}

// complete feeds one barrier outcome for the last issued context through the
// same turn boundary Run uses.
func (fixture *closedTSTestFixture) complete(index, term uint64, err error) error {
	fixture.context = fixture.host.last
	fixture.outcome[0] = raftmodel.ReadOutcome{Barrier: raftmodel.ReadBarrier{
		Context: fixture.context[:], Index: index, Term: term, Incarnation: 4,
	}, Err: err}
	return fixture.owner.observeClosedTimestampTurn(fixture.group, fixture.outcome)
}

func (fixture *closedTSTestFixture) member() ownerMember { return fixture.owner.members[fixture.group] }

func (fixture *closedTSTestFixture) trackerTS() hlc.Timestamp {
	return fixture.tracker.SafeFollowerReadTS(ClosedTimestampGroupID(fixture.group))
}

func TestClosedTimestampEmissionRequiresBarrierProof(t *testing.T) {
	fixture := newClosedTSTestFixture(t)

	// Commit 10 is not yet covered by any barrier of term 2: issue exactly one.
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if fixture.host.readIndexes != 1 {
		t.Fatalf("armed leader issued %d barriers, want 1", fixture.host.readIndexes)
	}
	candidate := fixture.member().closedEmit.candidate
	if candidate.IsEmpty() || len(fixture.sink.snapshot()) != 0 || !fixture.trackerTS().IsEmpty() {
		t.Fatalf("barrier issue emitted before proof: candidate=%v sent=%d tracker=%v",
			candidate, len(fixture.sink.snapshot()), fixture.trackerTS())
	}
	// One barrier per group: an in-flight barrier blocks another even after
	// pacing and commit both allow it.
	fixture.wall.Add(int64(time.Second))
	fixture.host.setStatus(func(status *raftmember.RuntimeStatus) { status.Commit = 11 })
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if fixture.host.readIndexes != 1 {
		t.Fatalf("in-flight barrier was duplicated: %d", fixture.host.readIndexes)
	}

	if err := fixture.complete(11, 2, nil); err != nil {
		t.Fatal(err)
	}
	sent := fixture.sink.snapshot()
	if len(sent) != 2 || sent[0].To != 2 || sent[1].To != 3 {
		t.Fatalf("emission destinations = %+v, want members 2 and 3", sent)
	}
	want := raftmember.ClosedTimestampMessage{Term: 2, ClosedTS: candidate, MinimumApplied: 11}
	for _, message := range sent {
		if message.From != 1 || message.Group != fixture.group || message.ClosedTimestamp != want ||
			message.Message != nil || message.Authority != nil {
			t.Fatalf("emitted frame = %+v, want %+v", message, want)
		}
	}
	if got := fixture.trackerTS(); got != candidate {
		t.Fatalf("leader tracker = %v, want %v", got, candidate)
	}
	if member := fixture.member(); member.closedTimestamp != candidate || member.closedApplied != 11 ||
		member.closedEmit.covered != 11 || fixture.owner.closedTimestampWork != 0 {
		t.Fatalf("leader watermark = (%v, %d covered=%d work=%d)", member.closedTimestamp,
			member.closedApplied, member.closedEmit.covered, fixture.owner.closedTimestampWork)
	}

	// Covered commit and no demand: nothing at all, however much time passes.
	for i := 0; i < 3; i++ {
		fixture.wall.Add(int64(time.Second))
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	}
	if fixture.host.readIndexes != 1 {
		t.Fatalf("idle covered leader issued %d barriers, want 1", fixture.host.readIndexes)
	}
	// A commit advance re-arms emission, but within EmitInterval it waits.
	fixture.host.setStatus(func(status *raftmember.RuntimeStatus) { status.Commit = 12 })
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if fixture.host.readIndexes != 2 {
		t.Fatalf("commit advance issued %d barriers, want 2", fixture.host.readIndexes)
	}
	if err := fixture.complete(12, 2, nil); err != nil {
		t.Fatal(err)
	}
	fixture.host.setStatus(func(status *raftmember.RuntimeStatus) { status.Commit = 13 })
	fixture.wall.Add(int64(time.Millisecond))
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if fixture.host.readIndexes != 2 {
		t.Fatalf("barrier inside EmitInterval: %d issued, want 2", fixture.host.readIndexes)
	}
	fixture.wall.Add(int64(5 * time.Millisecond))
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if fixture.host.readIndexes != 3 {
		t.Fatalf("barrier after EmitInterval: %d issued, want 3", fixture.host.readIndexes)
	}
}

// TestClosedTimestampClockMustNotStampEntries records why Raft entry stamps
// use their own clock. A stamp absorbs the group's commit clock with no
// maximum-offset refusal; if the closed-timestamp clock did that, a commit
// clock an hour ahead (as a skewed leader leaves it) would make this leader
// close timestamps an hour past physical time, which every follower within
// the maximum offset refuses ("clock-offset-refused" below), so ReadStale
// cuts minted from the same clock could not be served by followers. A
// separate entry clock leaves emission on physical time.
func TestClosedTimestampClockMustNotStampEntries(t *testing.T) {
	hour := int64(time.Hour)
	emit := func(t *testing.T, absorbIntoClosedClock bool) hlc.Timestamp {
		fixture := newClosedTSTestFixture(t)
		ahead := hlc.Timestamp{WallTime: fixture.wall.Load() + hour}
		if absorbIntoClosedClock {
			fixture.clock.Absorb(ahead)
		} else {
			hlc.NewClock(func() int64 { return fixture.wall.Load() }, 0).Absorb(ahead)
		}
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
		if err := fixture.complete(10, 2, nil); err != nil {
			t.Fatal(err)
		}
		return fixture.trackerTS()
	}
	physical := int64(100 * time.Millisecond)
	if shared := emit(t, true); shared.WallTime < physical+hour {
		t.Fatalf("shared clock closed %v, want the absorbed hour-ahead wall", shared)
	}
	if separate := emit(t, false); separate.IsEmpty() || separate.WallTime >= physical+hour/2 {
		t.Fatalf("separate entry clock left emission at %v, want physical time", separate)
	}
}

func TestClosedTimestampBarrierFailureAndLeadershipLossNeverEmit(t *testing.T) {
	t.Run("failed-outcome", func(t *testing.T) {
		fixture := newClosedTSTestFixture(t)
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
		if err := fixture.complete(10, 2, raftmodel.ErrReadLeadershipLost); err != nil {
			t.Fatal(err)
		}
		if len(fixture.sink.snapshot()) != 0 || !fixture.trackerTS().IsEmpty() ||
			fixture.member().closedEmit.inflight || fixture.owner.closedTimestampWork != 0 {
			t.Fatalf("failed barrier emitted: sent=%d tracker=%v emit=%+v work=%d",
				len(fixture.sink.snapshot()), fixture.trackerTS(), fixture.member().closedEmit,
				fixture.owner.closedTimestampWork)
		}
	})
	t.Run("other-term-outcome", func(t *testing.T) {
		fixture := newClosedTSTestFixture(t)
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
		if err := fixture.complete(10, 3, nil); err != nil {
			t.Fatal(err)
		}
		if len(fixture.sink.snapshot()) != 0 || !fixture.trackerTS().IsEmpty() {
			t.Fatal("an outcome of another term emitted")
		}
	})
	t.Run("leadership-lost-in-flight", func(t *testing.T) {
		fixture := newClosedTSTestFixture(t)
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
		fixture.host.setStatus(func(status *raftmember.RuntimeStatus) {
			status.RaftState, status.LeaderID, status.Term = raft.StateFollower, 2, 3
		})
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
		if fixture.member().closedEmit != (closedTimestampEmission{}) || fixture.owner.closedTimestampWork != 0 {
			t.Fatalf("step-down kept emission state %+v", fixture.member().closedEmit)
		}
		// The abandoned barrier's success arrives late: it matches nothing.
		if err := fixture.complete(10, 2, nil); err != nil {
			t.Fatal(err)
		}
		if len(fixture.sink.snapshot()) != 0 || !fixture.trackerTS().IsEmpty() {
			t.Fatal("abandoned barrier emitted after step-down")
		}
	})
	t.Run("transfer-fence-and-ready-pending", func(t *testing.T) {
		fixture := newClosedTSTestFixture(t)
		fixture.host.setStatus(func(status *raftmember.RuntimeStatus) { status.LeadTransferee = 3 })
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
		fixture.host.setStatus(func(status *raftmember.RuntimeStatus) { status.LeadTransferee = 0 })
		fixture.host.readIndexErr = raftmodel.ErrReadyPending
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
		if fixture.host.readIndexes != 0 || fixture.member().closedEmit.inflight {
			t.Fatal("transferring leader or a deferred ReadIndex issued a barrier")
		}
		// Still armed: the next turn issues it.
		fixture.host.readIndexErr = nil
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
		if fixture.host.readIndexes != 1 {
			t.Fatalf("deferred barrier was not retried: %d", fixture.host.readIndexes)
		}
		fixture.generationFence()
		if err := fixture.complete(10, 2, nil); err != nil {
			t.Fatal(err)
		}
		if len(fixture.sink.snapshot()) != 0 {
			t.Fatal("a fenced generation emitted")
		}
	})
}

func (fixture *closedTSTestFixture) generationFence() { fixture.member().generation.fence() }

func TestClosedTimestampPropagationQuiescentZeroChurn(t *testing.T) {
	fixture := newClosedTSTestFixture(t)
	// A quiescent group is never offered emission by the tick path.
	fixture.host.quiescent = true
	for i := 0; i < 4; i++ {
		fixture.wall.Add(int64(time.Second))
		fixture.owner.maybeEmitActiveClosedTimestamps()
	}
	if fixture.host.readIndexes != 0 {
		t.Fatalf("quiescent group issued %d barriers, want 0", fixture.host.readIndexes)
	}
	// An active group whose commit an earlier barrier covered issues nothing
	// either: without commit advance or demand there is no emission.
	fixture.host.quiescent = false
	fixture.owner.maybeEmitActiveClosedTimestamps()
	if err := fixture.complete(10, 2, nil); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		fixture.wall.Add(int64(time.Second))
		fixture.owner.maybeEmitActiveClosedTimestamps()
		if err := fixture.owner.observeClosedTimestampTurn(fixture.group, nil); err != nil {
			t.Fatal(err)
		}
	}
	if fixture.host.readIndexes != 1 {
		t.Fatalf("covered idle group issued %d barriers, want 1", fixture.host.readIndexes)
	}
	// Demand on the re-quiesced group arms exactly one barrier immediately,
	// without waiting for a tick it will never get.
	fixture.host.quiescent = true
	frozen := fixture.trackerTS()
	fixture.wall.Add(int64(time.Second))
	fixture.owner.noteStaleReadDemand(fixture.group, 2)
	if fixture.host.readIndexes != 2 || fixture.owner.closedTimestampWork != 1 {
		t.Fatalf("demand issued %d barriers (work=%d), want 2 (1)", fixture.host.readIndexes, fixture.owner.closedTimestampWork)
	}
	if err := fixture.complete(10, 2, nil); err != nil {
		t.Fatal(err)
	}
	if !frozen.Less(fixture.trackerTS()) || fixture.owner.closedTimestampWork != 0 {
		t.Fatalf("demand emission tracker=%v after %v (work=%d)", fixture.trackerTS(), frozen, fixture.owner.closedTimestampWork)
	}
	for i := 0; i < 4; i++ {
		fixture.wall.Add(int64(time.Second))
		fixture.owner.maybeEmitActiveClosedTimestamps()
		if err := fixture.owner.observeClosedTimestampTurn(fixture.group, nil); err != nil {
			t.Fatal(err)
		}
	}
	if fixture.host.readIndexes != 2 {
		t.Fatalf("group did not re-quiesce after its demanded emission: %d barriers", fixture.host.readIndexes)
	}
}

// A barrier in flight when a stale read demands one read its candidate before
// the demand, so it cannot close the demanding read's cut. The demand outlives
// it and issues exactly one follow-up barrier whose candidate is read after
// the demand; demands arriving meanwhile coalesce into that barrier, and the
// group re-quiesces after it.
func TestClosedTimestampDemandOutlivesInFlightBarrier(t *testing.T) {
	fixture := newClosedTSTestFixture(t)
	fixture.host.quiescent = true
	// Commit 10 arms a barrier of term 2 whose candidate predates the demand.
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if fixture.host.readIndexes != 1 {
		t.Fatalf("armed leader issued %d barriers, want 1", fixture.host.readIndexes)
	}
	early := fixture.member().closedEmit.candidate

	fixture.wall.Add(int64(time.Second))
	demandAt := fixture.clock.Now()
	fixture.owner.noteStaleReadDemand(fixture.group, 2)
	fixture.owner.noteStaleReadDemand(fixture.group, 2)
	if fixture.host.readIndexes != 1 {
		t.Fatalf("demand duplicated the in-flight barrier: %d", fixture.host.readIndexes)
	}
	if member := fixture.member(); !member.closedEmit.demand || fixture.owner.closedTimestampWork != 1 {
		t.Fatalf("demand absorbed by the in-flight barrier: emit=%+v work=%d",
			member.closedEmit, fixture.owner.closedTimestampWork)
	}

	// The in-flight barrier's completion emits its own candidate and, on the
	// same turn, issues the demanded barrier.
	if err := fixture.complete(10, 2, nil); err != nil {
		t.Fatal(err)
	}
	if got := fixture.trackerTS(); got != early {
		t.Fatalf("in-flight barrier tracker=%v, want %v", got, early)
	}
	if fixture.host.readIndexes != 2 {
		t.Fatalf("demand outliving the in-flight barrier issued %d barriers, want 2", fixture.host.readIndexes)
	}
	if err := fixture.complete(10, 2, nil); err != nil {
		t.Fatal(err)
	}
	if got := fixture.trackerTS(); got.Less(demandAt) || fixture.owner.closedTimestampWork != 0 {
		t.Fatalf("demanded emission tracker=%v, want at least %v (work=%d)",
			got, demandAt, fixture.owner.closedTimestampWork)
	}

	for i := 0; i < 4; i++ {
		fixture.wall.Add(int64(time.Second))
		fixture.owner.maybeEmitActiveClosedTimestamps()
		if err := fixture.owner.observeClosedTimestampTurn(fixture.group, nil); err != nil {
			t.Fatal(err)
		}
	}
	if fixture.host.readIndexes != 2 {
		t.Fatalf("group did not re-quiesce after its demanded emission: %d barriers", fixture.host.readIndexes)
	}
}

func TestClosedTimestampPendingWriteClamp(t *testing.T) {
	fixture := newClosedTSTestFixture(t)
	registry, err := raftserve.NewRegistry(raftserve.Limits{
		MaxGroups: 1, MaxOutstandingIdentities: 8, MaxOutstandingAttempts: 8, MaxWaiters: 8,
		MaxAttemptsPerIdentity: 2, MaxRetainedCompletionBytes: 8 * int64(replicatedstate.MaxCompletionEnvelopeBytes),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	fixture.owner.registry = registry
	admit := func(sequence uint64) {
		t.Helper()
		payload := proposalPrefixValueCommand(t, fixture.group, sequence, []byte("v"))
		reply := newOwnerReplySlot()
		if err := fixture.owner.handle(ownerRequest{
			kind: requestProposal, group: fixture.group, fence: fixture.fence, data: payload,
			reply: reply, bytes: int64(len(payload)), delivery: &proposalDelivery{},
		}); err != nil {
			t.Fatalf("admit %d: %v", sequence, err)
		}
		if r := reply.recv(); r.err != nil {
			t.Fatalf("admit %d reply: %v", sequence, r.err)
		}
	}
	admitted := fixture.clock.Peek()
	admit(1)
	fixture.wall.Add(int64(time.Second))
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if got := fixture.member().closedEmit.candidate; !got.Less(fixture.member().pendingWriteTS) ||
		got != fixture.member().pendingWriteTS.Prev() || !admitted.Less(fixture.member().pendingWriteTS) {
		t.Fatalf("candidate %v not clamped strictly below pending write %v",
			got, fixture.member().pendingWriteTS)
	}
	if err := fixture.complete(10, 2, nil); err != nil {
		t.Fatal(err)
	}
	if got := fixture.trackerTS(); !got.Less(fixture.member().pendingWriteTS) {
		t.Fatalf("emitted %v at or past pending write %v", got, fixture.member().pendingWriteTS)
	}

	// A proposal pending with no recorded admission in this term may carry any
	// timestamp: fail closed until it drains.
	member := fixture.member()
	member.pendingWriteTS, member.pendingWriteTerm = hlc.Timestamp{}, 0
	fixture.owner.members[fixture.group] = member
	fixture.host.setStatus(func(status *raftmember.RuntimeStatus) { status.Commit = 11 })
	fixture.wall.Add(int64(time.Second))
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if fixture.host.readIndexes != 1 {
		t.Fatalf("unknown pending admission issued a barrier: %d", fixture.host.readIndexes)
	}
}

func TestClosedTimestampPublishDropsEveryRefusalWithoutStopping(t *testing.T) {
	fixture := newClosedTSTestFixture(t)
	fixture.sink.errs = map[uint64]error{2: rafttransport.ErrBackpressure, 3: rafttransport.ErrUnauthorized}
	fixture.host.conf.Learners = []uint64{4}
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if err := fixture.complete(10, 2, nil); err != nil {
		t.Fatalf("refused frames surfaced %v", err)
	}
	if sent := fixture.sink.snapshot(); len(sent) != 1 || sent[0].To != 4 {
		t.Fatalf("delivered = %+v, want only learner 4", sent)
	}
	// Only the exact closed-transport sentinel reaches the owner's shutdown arm.
	fixture.sink.errs = map[uint64]error{2: rafttransport.ErrTransportClosed}
	fixture.host.setStatus(func(status *raftmember.RuntimeStatus) { status.Commit = 11 })
	fixture.wall.Add(int64(time.Second))
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if err := fixture.complete(11, 2, nil); !errors.Is(err, rafttransport.ErrTransportClosed) {
		t.Fatalf("closed transport err=%v", err)
	}
}

// TestClosedTimestampBackpressureDoesNotStopRunningOwner drives a full Run
// loop: commit progress arms a barrier, the next turn completes it, and every
// peer refuses with backpressure. The owner must keep running.
func TestClosedTimestampBackpressureDoesNotStopRunningOwner(t *testing.T) {
	fixture := newClosedTSTestFixture(t)
	fixture.host.turns = make(chan multiraft.Progress, 4)
	fixture.sink.errs = map[uint64]error{2: rafttransport.ErrBackpressure}
	fixture.sink.note = make(chan struct{}, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// Queue the commit turn before Run so its first RunOne observes it.
	fixture.host.turns <- multiraft.Progress{Group: fixture.group, CommitAdvancements: 1}
	done := make(chan error, 1)
	go func() { done <- fixture.owner.Run(ctx) }()
	<-fixture.owner.ready
	select {
	case <-fixture.sink.note:
	case <-ctx.Done():
		t.Fatal("emission never reached the accepting peer")
	}
	if !fixture.owner.Running() {
		t.Fatal("backpressured closed-timestamp frame stopped the owner")
	}
	select {
	case err := <-done:
		t.Fatalf("owner stopped: %v", err)
	default:
	}
	cancel()
	<-done
}

func TestClosedTimestampReceiverSlot(t *testing.T) {
	newFollower := func(t *testing.T) *closedTSTestFixture {
		fixture := newClosedTSTestFixture(t)
		fixture.host.setStatus(func(status *raftmember.RuntimeStatus) {
			*status = raftmember.RuntimeStatus{MemberID: 1, LeaderID: 2, Term: 5, Commit: 20, Applied: 20, RaftState: raft.StateFollower}
		})
		return fixture
	}
	frame := func(term uint64, wall int64, applied uint64) rafttransport.Inbound {
		return rafttransport.Inbound{From: 2, ClosedTimestamp: raftmember.ClosedTimestampMessage{
			Term: term, ClosedTS: hlc.Timestamp{WallTime: wall}, MinimumApplied: applied,
		}}
	}
	deliver := func(t *testing.T, fixture *closedTSTestFixture, inbound rafttransport.Inbound) {
		t.Helper()
		inbound.Group = fixture.group
		reply := newOwnerReplySlot()
		if err := fixture.owner.handle(ownerRequest{
			kind: requestInbound, group: fixture.group, inbound: inbound, reply: reply,
		}); err != nil {
			t.Fatalf("closed-timestamp inbound surfaced %v", err)
		}
		if r := reply.recv(); r.err != nil {
			t.Fatalf("closed-timestamp inbound reply %v", r.err)
		}
	}

	t.Run("applies-from-leader", func(t *testing.T) {
		fixture := newFollower(t)
		deliver(t, fixture, frame(5, 1000, 20))
		if got := fixture.trackerTS(); got != (hlc.Timestamp{WallTime: 1000}) || fixture.owner.closedTimestampWork != 0 {
			t.Fatalf("tracker=%v work=%d", got, fixture.owner.closedTimestampWork)
		}
		if member := fixture.member(); member.closedApplied != 20 {
			t.Fatalf("closedApplied=%d", member.closedApplied)
		}
	})
	t.Run("lagging-retried-on-apply-latest-wins", func(t *testing.T) {
		fixture := newFollower(t)
		deliver(t, fixture, frame(5, 1000, 25))
		deliver(t, fixture, frame(5, 900, 24))
		deliver(t, fixture, frame(5, 1100, 26))
		if !fixture.trackerTS().IsEmpty() || fixture.owner.closedTimestampWork != 1 ||
			fixture.member().closedSlot.message.ClosedTS.WallTime != 1100 {
			t.Fatalf("lagging update not parked latest-wins: slot=%+v", fixture.member().closedSlot)
		}
		fixture.host.setStatus(func(status *raftmember.RuntimeStatus) { status.Applied = 25 })
		if err := fixture.owner.observeClosedTimestampTurn(fixture.group, nil); err != nil {
			t.Fatal(err)
		}
		if !fixture.trackerTS().IsEmpty() {
			t.Fatal("applied below MinimumApplied advanced the watermark")
		}
		fixture.host.setStatus(func(status *raftmember.RuntimeStatus) { status.Applied = 26 })
		if err := fixture.owner.observeClosedTimestampTurn(fixture.group, nil); err != nil {
			t.Fatal(err)
		}
		if got := fixture.trackerTS(); got.WallTime != 1100 || fixture.owner.closedTimestampWork != 0 {
			t.Fatalf("parked update not applied on apply progress: tracker=%v work=%d", got, fixture.owner.closedTimestampWork)
		}
	})
	t.Run("cleared-on-term-change", func(t *testing.T) {
		fixture := newFollower(t)
		deliver(t, fixture, frame(5, 1000, 30))
		fixture.host.setStatus(func(status *raftmember.RuntimeStatus) { status.Term, status.LeaderID, status.Applied = 6, 3, 30 })
		if err := fixture.owner.observeClosedTimestampTurn(fixture.group, nil); err != nil {
			t.Fatal(err)
		}
		if !fixture.trackerTS().IsEmpty() || fixture.member().closedSlot.message.Present() || fixture.owner.closedTimestampWork != 0 {
			t.Fatal("an update of a superseded term survived the term change")
		}
	})
	t.Run("rejected-from-non-leader", func(t *testing.T) {
		fixture := newFollower(t)
		inbound := frame(5, 1000, 20)
		inbound.From = 3
		deliver(t, fixture, inbound)
		if !fixture.trackerTS().IsEmpty() || fixture.owner.closedTimestampWork != 0 {
			t.Fatal("a non-leader sender advanced the watermark")
		}
		// A stale term is dropped too.
		deliver(t, fixture, frame(4, 2000, 20))
		if !fixture.trackerTS().IsEmpty() || fixture.owner.closedTimestampWork != 0 {
			t.Fatal("a stale-term update advanced the watermark")
		}
	})
	t.Run("future-term-waits-for-leader-knowledge", func(t *testing.T) {
		fixture := newFollower(t)
		deliver(t, fixture, frame(6, 1000, 20))
		if !fixture.trackerTS().IsEmpty() || fixture.owner.closedTimestampWork != 1 {
			t.Fatal("an update of an unknown term applied early")
		}
		fixture.host.setStatus(func(status *raftmember.RuntimeStatus) { status.Term, status.LeaderID = 6, 2 })
		if err := fixture.owner.observeClosedTimestampTurn(fixture.group, nil); err != nil {
			t.Fatal(err)
		}
		if got := fixture.trackerTS(); got.WallTime != 1000 {
			t.Fatalf("update was not applied once its term and leader were known: %v", got)
		}
	})
	t.Run("clock-offset-refused", func(t *testing.T) {
		fixture := newFollower(t)
		var wall atomic.Int64
		wall.Store(int64(time.Second))
		clock := hlc.NewClock(func() int64 { return wall.Load() }, 500*time.Millisecond)
		if err := fixture.owner.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{Clock: clock}); err != nil {
			t.Fatal(err)
		}
		// A leader clock beyond the maximum offset cannot drag this replica's
		// reads forward; the frame is dropped without touching state.
		deliver(t, fixture, frame(5, int64(3*time.Second), 20))
		if !fixture.trackerTS().IsEmpty() || fixture.owner.closedTimestampWork != 0 || !clock.Peek().Less(hlc.Timestamp{WallTime: int64(2 * time.Second)}) {
			t.Fatalf("offset-exceeding watermark applied: tracker=%v clock=%v", fixture.trackerTS(), clock.Peek())
		}
		within := int64(1200 * time.Millisecond)
		deliver(t, fixture, frame(5, within, 20))
		if got := fixture.trackerTS(); got.WallTime != within || clock.Peek().WallTime < within {
			t.Fatalf("in-offset watermark: tracker=%v clock=%v", got, clock.Peek())
		}
	})
	t.Run("fenced-generation-drops", func(t *testing.T) {
		fixture := newFollower(t)
		fixture.generationFence()
		deliver(t, fixture, frame(5, 1000, 20))
		if !fixture.trackerTS().IsEmpty() || fixture.owner.closedTimestampWork != 0 {
			t.Fatal("a fenced generation accepted a watermark")
		}
	})
	t.Run("reset-clears-slot", func(t *testing.T) {
		fixture := newFollower(t)
		deliver(t, fixture, frame(5, 1000, 99))
		member := fixture.member()
		fixture.owner.resetClosedTimestamp(fixture.group, &member)
		fixture.owner.members[fixture.group] = member
		if member.closedSlot.message.Present() || fixture.owner.closedTimestampWork != 0 {
			t.Fatal("reset left closed-timestamp work behind")
		}
	})
}

func TestExecutionOwnersClosedTimestampBindingCoversEveryLane(t *testing.T) {
	laneA := &Owner{}
	laneB := &Owner{}
	owners := &ExecutionOwners{owners: []*Owner{laneA, laneB}}
	tracker := hlc.NewClosedTimestampTracker()
	owners.BindClosedTimestampTracker(tracker)
	if err := owners.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{
		Clock: hlc.NewClock(nil, hlc.DefaultMaxOffset),
	}); err != nil {
		t.Fatal(err)
	}
	// Groups installed after startup (manifest reload, split children) are
	// placed on one of these fixed lane owners; no new Owner is created, so
	// the single binding already covers them.
	for index, owner := range owners.owners {
		prop := owner.closedTSPropagator.Load()
		if owner.ClosedTimestampTracker() != tracker || prop == nil ||
			prop.emitInterval != DefaultClosedTimestampEmitInterval {
			t.Fatalf("lane %d binding = (%p, %+v)", index, owner.ClosedTimestampTracker(), prop)
		}
	}
	if err := owners.BindClosedTimestampPropagation(ClosedTimestampPropagationConfig{
		Clock: hlc.NewClock(nil, hlc.DefaultMaxOffset), EmitInterval: -1,
	}); !errors.Is(err, ErrInvalidOwner) {
		t.Fatalf("negative EmitInterval err=%v", err)
	}
}

func TestClosedTimestampOwnerPathsAllocateNothing(t *testing.T) {
	fixture := newClosedTSTestFixture(t)
	// Warm the tracker slot and the covered state.
	fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	if err := fixture.complete(10, 2, nil); err != nil {
		t.Fatal(err)
	}
	if got := testing.AllocsPerRun(1000, func() {
		fixture.wall.Add(int64(time.Second))
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
	}); got != 0 {
		t.Fatalf("unarmed emission allocations = %v, want 0", got)
	}
	commit := uint64(10)
	if got := testing.AllocsPerRun(1000, func() {
		commit++
		fixture.host.status.Commit = commit
		fixture.wall.Add(int64(time.Second))
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
		if err := fixture.complete(commit, 2, nil); err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("armed emission allocations = %v, want 0", got)
	}

	follower := newClosedTSTestFixture(t)
	follower.host.status = raftmember.RuntimeStatus{MemberID: 1, LeaderID: 2, Term: 5, Commit: 20, Applied: 20, RaftState: raft.StateFollower}
	wall := int64(1000)
	message := raftmember.ClosedTimestampMessage{Term: 5, ClosedTS: hlc.Timestamp{WallTime: wall}, MinimumApplied: 21}
	follower.owner.receiveClosedTimestamp(follower.group, 2, message)
	follower.host.status.Applied = 21
	if err := follower.owner.observeClosedTimestampTurn(follower.group, nil); err != nil {
		t.Fatal(err)
	}
	applied := uint64(21)
	if got := testing.AllocsPerRun(1000, func() {
		wall++
		applied++
		message.ClosedTS.WallTime, message.MinimumApplied = wall, applied
		follower.owner.receiveClosedTimestamp(follower.group, 2, message)
		follower.host.status.Applied = applied
		_ = follower.owner.observeClosedTimestampTurn(follower.group, nil)
	}); got != 0 {
		t.Fatalf("receiver slot apply allocations = %v, want 0", got)
	}
	if follower.trackerTS().WallTime != wall {
		t.Fatalf("receiver did not keep up: %v", follower.trackerTS())
	}
}

func BenchmarkOwnerMaybeEmitClosedTimestamp(b *testing.B) {
	b.Run("unarmed", func(b *testing.B) {
		fixture := newClosedTSTestFixture(b)
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
		if err := fixture.complete(10, 2, nil); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			fixture.wall.Add(int64(2 * time.Millisecond))
			fixture.owner.maybeEmitClosedTimestamp(fixture.group)
		}
	})
	b.Run("armed", func(b *testing.B) {
		fixture := newClosedTSTestFixture(b)
		fixture.owner.maybeEmitClosedTimestamp(fixture.group)
		if err := fixture.complete(10, 2, nil); err != nil {
			b.Fatal(err)
		}
		commit := uint64(10)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			commit++
			fixture.host.status.Commit = commit
			fixture.wall.Add(int64(10 * time.Millisecond))
			fixture.owner.maybeEmitClosedTimestamp(fixture.group)
			if err := fixture.complete(commit, 2, nil); err != nil {
				b.Fatal(err)
			}
		}
		if fixture.sink.count == 0 {
			b.Fatal("expected emissions")
		}
	})
}
