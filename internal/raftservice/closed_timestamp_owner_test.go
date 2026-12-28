package raftservice

import (
	"errors"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
)

// closedTSTestHost is the narrow Host a stale-read demand touches: Status and
// ProposeClockTick. Each tick is stamped one wall unit above the last.
type closedTSTestHost struct {
	ownerHost
	mu      sync.Mutex
	status  raftmember.RuntimeStatus
	ticks   int
	tickErr error
	stamp   hlc.Timestamp
}

func (host *closedTSTestHost) Status(raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	host.mu.Lock()
	defer host.mu.Unlock()
	return host.status, nil
}

func (host *closedTSTestHost) ProposeClockTick(raftmember.GroupKey) (hlc.Timestamp, error) {
	host.mu.Lock()
	defer host.mu.Unlock()
	if host.tickErr != nil {
		return hlc.Timestamp{}, host.tickErr
	}
	host.ticks++
	host.stamp.WallTime++
	return host.stamp, nil
}

// applyTick publishes the last proposed tick as applied.
func (host *closedTSTestHost) applyTick() {
	host.mu.Lock()
	defer host.mu.Unlock()
	host.status.Applied++
	host.status.CommitClock = host.stamp
	host.status.ClosedTimestamp = host.stamp
}

type closedTSTestFixture struct {
	owner *Owner
	host  *closedTSTestHost
	group raftmember.GroupKey
}

// newClosedTSTestFixture builds member 1 leading term 2 at commit 10 whose
// commit clock is wall 100.
func newClosedTSTestFixture(t testing.TB) *closedTSTestFixture {
	t.Helper()
	group := peerServerTestGroup()
	clock := hlc.Timestamp{WallTime: 100}
	host := &closedTSTestHost{
		status: raftmember.RuntimeStatus{MemberID: 1, LeaderID: 1, Term: 2, Commit: 10, Applied: 10,
			RaftState: raft.StateLeader, CommitClock: clock, ClosedTimestamp: clock},
		stamp: clock,
	}
	owner := &Owner{
		host: host, groups: []raftmember.GroupKey{group},
		members: ownerMembersWith(group, ownerMember{
			identity: raftmember.RuntimeIdentity{Group: group, MemberID: 1},
			state:    memberServing, generation: &ownerGeneration{},
		}),
	}
	return &closedTSTestFixture{owner: owner, host: host, group: group}
}

func (fixture *closedTSTestFixture) demand() {
	fixture.owner.noteStaleReadDemand(fixture.group, fixture.host.status)
}

func (fixture *closedTSTestFixture) inFlight() bool {
	return func() bool { m, _ := fixture.owner.members.get(fixture.group); return m.closedTimestampWork() }()
}

// TestStaleReadDemandProposesOneClockTickAtATime: a demand proposes a tick;
// demands while it is unapplied coalesce into it; the tick retires once the
// commit clock reaches its stamp, after which the next demand proposes again;
// a term change retires a tick that never applied.
func TestStaleReadDemandProposesOneClockTickAtATime(t *testing.T) {
	fixture := newClosedTSTestFixture(t)
	fixture.demand()
	fixture.demand()
	if fixture.host.ticks != 1 || !fixture.inFlight() || fixture.owner.closedTimestampWork != 1 {
		t.Fatalf("ticks=%d in flight=%t work=%d, want one tick in flight",
			fixture.host.ticks, fixture.inFlight(), fixture.owner.closedTimestampWork)
	}
	// A turn before the tick applies keeps it.
	fixture.owner.observeClosedTimestampTurn(fixture.group)
	if !fixture.inFlight() {
		t.Fatal("an unapplied tick retired")
	}
	fixture.host.applyTick()
	fixture.owner.observeClosedTimestampTurn(fixture.group)
	if fixture.inFlight() || fixture.owner.closedTimestampWork != 0 {
		t.Fatal("an applied tick stayed in flight")
	}
	fixture.demand()
	if fixture.host.ticks != 2 || !fixture.inFlight() {
		t.Fatalf("ticks=%d after a demand on a closed group", fixture.host.ticks)
	}
	// The term ends before the tick applies: it can never apply in its term.
	fixture.host.setStatus(func(status *raftmember.RuntimeStatus) { status.Term++ })
	fixture.owner.observeClosedTimestampTurn(fixture.group)
	if fixture.inFlight() || fixture.owner.closedTimestampWork != 0 {
		t.Fatal("a tick of an ended term stayed in flight")
	}
	fixture.demand()
	if fixture.host.ticks != 3 {
		t.Fatalf("ticks=%d, want a new tick in the new term", fixture.host.ticks)
	}
	member, _ := fixture.owner.members.get(fixture.group)
	fixture.owner.resetClosedTimestamp(fixture.group, &member)
	fixture.owner.members.put(fixture.group, member)
	if member.closedTimestampWork() || fixture.owner.closedTimestampWork != 0 {
		t.Fatal("reset left a tick in flight")
	}
}

func TestStaleReadDemandRefusedTickLeavesNothingInFlight(t *testing.T) {
	fixture := newClosedTSTestFixture(t)
	fixture.host.tickErr = raftmodel.ErrReadyPending
	fixture.demand()
	if fixture.inFlight() || fixture.owner.closedTimestampWork != 0 {
		t.Fatal("a refused tick is in flight")
	}
	fixture.host.tickErr = nil
	fixture.demand()
	if fixture.host.ticks != 1 || !fixture.inFlight() {
		t.Fatalf("ticks=%d, want the next demand to retry", fixture.host.ticks)
	}
	// A refusal while one is in flight cannot happen (no proposal is made);
	// a refusal after it applied drops nothing that was in flight.
	fixture.host.applyTick()
	fixture.host.tickErr = errors.New("refused")
	fixture.demand()
	if fixture.inFlight() || fixture.owner.closedTimestampWork != 0 {
		t.Fatal("a refused tick after an applied one is in flight")
	}
}

func (host *closedTSTestHost) setStatus(update func(*raftmember.RuntimeStatus)) {
	host.mu.Lock()
	update(&host.status)
	host.mu.Unlock()
}

// tickFreeHost is a Host without a log to tick.
type tickFreeHost struct{ ownerHost }

func TestStaleReadDemandWithoutClockTickHostIsANoOp(t *testing.T) {
	fixture := newClosedTSTestFixture(t)
	fixture.owner.host = tickFreeHost{}
	fixture.demand()
	if fixture.inFlight() || fixture.owner.closedTimestampWork != 0 {
		t.Fatal("a demand without a tick host left work")
	}
}

func TestClosedTimestampOwnerPathsAllocateNothing(t *testing.T) {
	fixture := newClosedTSTestFixture(t)
	if got := testing.AllocsPerRun(1000, func() {
		fixture.demand()
		fixture.host.applyTick()
		fixture.owner.observeClosedTimestampTurn(fixture.group)
	}); got != 0 {
		t.Fatalf("demand, tick and retirement allocations = %v, want 0", got)
	}
	if fixture.inFlight() {
		t.Fatal("last tick stayed in flight")
	}
}

// TestStaleReadDemandTicksOnlyOnAServingLeader: a demand that reaches a
// member which no longer leads, is handing leadership over, or is not serving
// appends nothing.
func TestStaleReadDemandTicksOnlyOnAServingLeader(t *testing.T) {
	for name, mutate := range map[string]func(*closedTSTestFixture){
		"follower": func(fixture *closedTSTestFixture) {
			fixture.host.status.LeaderID, fixture.host.status.RaftState = 2, raft.StateFollower
		},
		"transfer": func(fixture *closedTSTestFixture) { fixture.host.status.LeadTransferee = 2 },
		"retiring": func(fixture *closedTSTestFixture) {
			member, _ := fixture.owner.members.get(fixture.group)
			member.state = memberRetiring
			fixture.owner.members.put(fixture.group, member)
		},
		"fenced": func(fixture *closedTSTestFixture) {
			func() { m, _ := fixture.owner.members.get(fixture.group); m.generation.fence() }()
		},
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newClosedTSTestFixture(t)
			mutate(fixture)
			fixture.demand()
			if fixture.host.ticks != 0 || fixture.inFlight() || fixture.owner.closedTimestampWork != 0 {
				t.Fatalf("ticks=%d in flight=%t", fixture.host.ticks, fixture.inFlight())
			}
		})
	}
}
