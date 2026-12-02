package multiraft

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

func newCaughtUpFakeLeader(id uint64, commit uint64, voters ...uint64) *fakeRuntime {
	rt := newFakeRuntime(byte(id))
	rt.identity.Group.GroupID = [16]byte{byte(id), byte(id >> 8), byte(id >> 16), byte(id >> 24)}
	rt.identity.MemberID = id
	if len(voters) == 0 {
		voters = []uint64{rt.identity.MemberID}
	}
	rt.status = raftmember.RuntimeStatus{
		MemberID:  rt.identity.MemberID,
		LeaderID:  rt.identity.MemberID,
		Term:      2,
		Commit:    commit,
		Applied:   commit,
		RaftState: raft.StateLeader,
	}
	rt.publication = raftmodel.Publication{
		Applied:   commit,
		ConfState: &pb.ConfState{Voters: voters},
	}
	rt.progress = make(map[uint64]raftmodel.MemberProgress, len(voters))
	for _, voter := range voters {
		rt.progress[voter] = raftmodel.MemberProgress{
			Match:        commit,
			Next:         commit + 1,
			RecentActive: true,
		}
	}
	return rt
}

func drainHostRunOne(t *testing.T, host *Host) int {
	t.Helper()
	steps := 0
	for range 1000 {
		_, done, err := host.RunOne()
		if err != nil {
			t.Fatalf("RunOne: %v", err)
		}
		if !done {
			return steps
		}
		steps++
	}
	t.Fatal("host did not drain within 1000 RunOne turns")
	return steps
}

func TestHostIdleQuiescenceSingleNodeEntersAndWakesImmediately(t *testing.T) {
	limits := testHostLimits()
	limits.IdleQuiescenceTicks = 5
	host, err := NewHost(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()

	member := newCaughtUpFakeLeader(1, 7)
	if err := host.addRuntime(member); err != nil {
		t.Fatal(err)
	}
	key := member.identity.Group
	drainHostRunOne(t, host)

	// First 4 idle ticks keep the group active.
	for tick := 1; tick < 5; tick++ {
		ticked, skipped, err := host.RequestTickActive()
		if err != nil || ticked != 1 || skipped != 0 {
			t.Fatalf("tick %d: ticked=%d skipped=%d err=%v", tick, ticked, skipped, err)
		}
		drainHostRunOne(t, host)
		q, err := host.IsIdleQuiescent(key)
		if err != nil || q {
			t.Fatalf("tick %d: quiescent=%v err=%v, want false", tick, q, err)
		}
		if !host.HasActiveGroups() {
			t.Fatalf("tick %d: HasActiveGroups()=false, want true", tick)
		}
	}

	// 5th idle tick transitions to idle quiescence.
	ticked, skipped, err := host.RequestTickActive()
	if err != nil || ticked != 1 || skipped != 0 {
		t.Fatalf("threshold tick: ticked=%d skipped=%d err=%v", ticked, skipped, err)
	}
	drainHostRunOne(t, host)
	if q, err := host.IsIdleQuiescent(key); err != nil || !q {
		t.Fatalf("after threshold: quiescent=%v err=%v, want true", q, err)
	}
	if host.HasActiveGroups() || host.IdleQuiescentCount() != 1 {
		t.Fatalf("active=%v quiescentCount=%d, want false, 1", host.HasActiveGroups(), host.IdleQuiescentCount())
	}

	// Subsequent ticks via both RequestTickActive and RequestTick are skipped with 0 work.
	ticksBefore := len(member.inputs)
	for range 20 {
		ticked, skipped, err := host.RequestTickActive()
		if err != nil || ticked != 0 || skipped != 1 {
			t.Fatalf("quiescent RequestTickActive: ticked=%d skipped=%d err=%v", ticked, skipped, err)
		}
		if err := host.RequestTick(key); err != nil {
			t.Fatalf("quiescent RequestTick: %v", err)
		}
		if steps := drainHostRunOne(t, host); steps != 0 {
			t.Fatalf("quiescent group ran %d steps, want 0", steps)
		}
	}
	if len(member.inputs) != ticksBefore {
		t.Fatalf("quiescent group received %d extra ticks", len(member.inputs)-ticksBefore)
	}

	reQuiesce := func() {
		t.Helper()
		drainHostRunOne(t, host)
		for range 5 {
			if _, _, err := host.RequestTickActive(); err != nil {
				t.Fatal(err)
			}
			drainHostRunOne(t, host)
		}
		if q, err := host.IsIdleQuiescent(key); err != nil || !q {
			t.Fatalf("failed to re-quiesce: q=%v err=%v", q, err)
		}
	}

	// 1. Proposal wakes immediately (<1 tick).
	if err := host.EnqueueProposal(key, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if q, _ := host.IsIdleQuiescent(key); q || !host.HasActiveGroups() {
		t.Fatal("proposal did not immediately un-quiesce group")
	}
	reQuiesce()

	// 2. ReadIndex wakes immediately (<1 tick) and blocks re-quiescence until ReadOutcomes settles.
	if err := host.ReadIndex(key, []byte("read-ctx")); err != nil {
		t.Fatal(err)
	}
	if q, _ := host.IsIdleQuiescent(key); q || !host.HasActiveGroups() {
		t.Fatal("ReadIndex did not immediately un-quiesce group")
	}
	// Even after 10 ticks, pending ReadIndex prevents quiescence.
	for range 10 {
		if _, _, err := host.RequestTickActive(); err != nil {
			t.Fatal(err)
		}
		drainHostRunOne(t, host)
	}
	if q, _ := host.IsIdleQuiescent(key); q {
		t.Fatal("group quiesced while ReadIndex outcome was still pending")
	}
	// Deliver ReadOutcome -> clears pending ReadIndex -> group can quiesce again.
	member.ready = append(member.ready, fakeReady{
		kind: raftmember.DriveReadStatesFinished,
		readOutcomes: []raftmodel.ReadOutcome{{
			Barrier: raftmodel.ReadBarrier{Context: []byte("read-ctx"), Index: 7},
		}},
	})
	host.wake(host.groups[key])
	reQuiesce()

	// 3. Incoming Raft message wakes immediately (<1 tick).
	from, to, term := uint64(99), member.identity.MemberID, uint64(2)
	msg := &pb.Message{Type: pb.MsgPreVote.Enum(), From: &from, To: &to, Term: &term}
	if err := host.AdoptMessage(key, msg); err != nil {
		t.Fatal(err)
	}
	if q, _ := host.IsIdleQuiescent(key); q || !host.HasActiveGroups() {
		t.Fatal("incoming Raft message did not immediately un-quiesce group")
	}
	reQuiesce()

	// 4. ConfChange wakes immediately (<1 tick).
	addNode := uint64(2)
	if err := host.ProposeConfChange(key, &pb.ConfChange{Type: pb.ConfChangeAddNode.Enum(), NodeId: &addNode}); err != nil {
		t.Fatal(err)
	}
	if q, _ := host.IsIdleQuiescent(key); q || !host.HasActiveGroups() {
		t.Fatal("ProposeConfChange did not immediately un-quiesce group")
	}
	reQuiesce()

	// 5. RequestCampaign wakes immediately (<1 tick).
	if err := host.RequestCampaign(key); err != nil {
		t.Fatal(err)
	}
	if q, _ := host.IsIdleQuiescent(key); q || !host.HasActiveGroups() {
		t.Fatal("RequestCampaign did not immediately un-quiesce group")
	}
	reQuiesce()

	// 6. Explicit WakeGroup wakes immediately (<1 tick).
	if err := host.WakeGroup(key); err != nil {
		t.Fatal(err)
	}
	if q, _ := host.IsIdleQuiescent(key); q || !host.HasActiveGroups() {
		t.Fatal("WakeGroup did not immediately un-quiesce group")
	}
}

func TestHostIdleQuiescenceBlockedByUnsafeConditions(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*fakeRuntime)
	}{
		{
			name: "unapplied_entries",
			mutate: func(rt *fakeRuntime) {
				rt.status.Applied = rt.status.Commit - 1
				rt.publication.Applied = rt.status.Applied
			},
		},
		{
			name: "lagging_follower",
			mutate: func(rt *fakeRuntime) {
				rt.publication.ConfState = &pb.ConfState{Voters: []uint64{rt.identity.MemberID, 2}}
				rt.progress[2] = raftmodel.MemberProgress{Match: rt.status.Commit - 1, RecentActive: true}
			},
		},
		{
			name: "inflight_replication",
			mutate: func(rt *fakeRuntime) {
				rt.publication.ConfState = &pb.ConfState{Voters: []uint64{rt.identity.MemberID, 2}}
				rt.progress[2] = raftmodel.MemberProgress{Match: rt.status.Commit, InflightCount: 1, RecentActive: true}
			},
		},
		{
			name: "pending_snapshot",
			mutate: func(rt *fakeRuntime) {
				rt.publication.ConfState = &pb.ConfState{Voters: []uint64{rt.identity.MemberID, 2}}
				rt.progress[2] = raftmodel.MemberProgress{Match: rt.status.Commit, PendingSnapshot: 3, RecentActive: true}
			},
		},
		{
			name: "inactive_peer",
			mutate: func(rt *fakeRuntime) {
				rt.publication.ConfState = &pb.ConfState{Voters: []uint64{rt.identity.MemberID, 2}}
				rt.progress[2] = raftmodel.MemberProgress{Match: rt.status.Commit, RecentActive: false}
			},
		},
		{
			name: "joint_conf_state",
			mutate: func(rt *fakeRuntime) {
				rt.publication.ConfState = &pb.ConfState{
					Voters:         []uint64{rt.identity.MemberID, 2},
					VotersOutgoing: []uint64{rt.identity.MemberID},
				}
				rt.progress[2] = raftmodel.MemberProgress{Match: rt.status.Commit, RecentActive: true}
			},
		},
		{
			name: "candidate_state",
			mutate: func(rt *fakeRuntime) {
				rt.status.RaftState = raft.StateCandidate
			},
		},
		{
			name: "pending_leader_transfer",
			mutate: func(rt *fakeRuntime) {
				rt.status.LeadTransferee = 2
			},
		},
	}

	for index, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			limits := testHostLimits()
			limits.IdleQuiescenceTicks = 4
			host, err := NewHost(limits)
			if err != nil {
				t.Fatal(err)
			}
			defer host.Close()

			rt := newCaughtUpFakeLeader(uint64(10+index), 10)
			tc.mutate(rt)
			if err := host.addRuntime(rt); err != nil {
				t.Fatal(err)
			}
			drainHostRunOne(t, host)

			for range 12 {
				if _, _, err := host.RequestTickActive(); err != nil {
					t.Fatal(err)
				}
				drainHostRunOne(t, host)
			}
			if q, err := host.IsIdleQuiescent(rt.identity.Group); err != nil || q {
				t.Fatalf("%s: unexpectedly entered quiescence (q=%v err=%v)", tc.name, q, err)
			}
		})
	}
}

func TestHostIdleQuiescenceDisabledOptionAndDynamicToggle(t *testing.T) {
	limits := testHostLimits()
	limits.IdleQuiescenceTicks = IdleQuiescenceDisabled
	host, err := NewHost(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()

	rt := newCaughtUpFakeLeader(77, 5)
	if err := host.addRuntime(rt); err != nil {
		t.Fatal(err)
	}
	drainHostRunOne(t, host)

	for range DefaultIdleQuiescenceTicks + 10 {
		ticked, skipped, err := host.RequestTickActive()
		if err != nil || ticked != 1 || skipped != 0 {
			t.Fatalf("disabled quiescence: ticked=%d skipped=%d err=%v", ticked, skipped, err)
		}
		drainHostRunOne(t, host)
	}
	if q, _ := host.IsIdleQuiescent(rt.identity.Group); q {
		t.Fatal("group quiesced while IdleQuiescenceDisabled was configured")
	}

	// Enable dynamically -> enters quiescence -> disable dynamically -> immediately wakes.
	host.SetIdleQuiescenceTicks(3)
	for range 3 {
		if _, _, err := host.RequestTickActive(); err != nil {
			t.Fatal(err)
		}
		drainHostRunOne(t, host)
	}
	if q, _ := host.IsIdleQuiescent(rt.identity.Group); !q {
		t.Fatal("group did not enter quiescence after dynamic enable")
	}
	host.SetIdleQuiescenceTicks(IdleQuiescenceDisabled)
	if q, _ := host.IsIdleQuiescent(rt.identity.Group); q || !host.HasActiveGroups() {
		t.Fatal("disabling quiescence dynamically did not immediately wake quiescent group")
	}
}

type realQuiescenceHarness struct {
	t           *testing.T
	hosts       []*Host
	group       raftmember.GroupKey
	voters      []uint64
	memberIndex map[uint64]int
	isolated    map[int]bool
	heartbeats  int
	// campaigns counts MsgPreVote and MsgVote emitted by non-isolated hosts:
	// each one is a survivor starting (or restarting) an election attempt.
	campaigns   int
	cmdIdentity sqldriver.ReplicatedShardStoreIdentity
	// drop, when set, discards the message from host index from to host
	// index to: an asymmetric partition.
	drop func(from, to int, outbound raftmember.OutboundMessage) bool
	// reopen restarts one member's Runtime from its durable state.
	reopen []func() *raftmember.Runtime
	limits Limits
}

// quiescenceAgreementTicks is the number of ticks after the idle threshold a
// group needs to agree: one for the leader's marked heartbeat and one for the
// echoes to complete the leader's acknowledgements.
const quiescenceAgreementTicks = 2

func newRealQuiescenceHarness(t *testing.T, quiescenceTicks int) *realQuiescenceHarness {
	t.Helper()
	const replicas = 3
	identities := realTransferIdentities()
	voters := []uint64{identities[0].MemberID, identities[1].MemberID, identities[2].MemberID}
	hosts := make([]*Host, replicas)
	var cmdIdentity sqldriver.ReplicatedShardStoreIdentity
	var groupKey raftmember.GroupKey
	reopen := make([]func() *raftmember.Runtime, replicas)
	limits := testHostLimits()
	limits.IdleQuiescenceTicks = quiescenceTicks

	for index := range replicas {
		runtime, base, restart := newRealTransferRuntime(t, identities[index], voters)
		reopen[index] = restart
		limits := testHostLimits()
		limits.IdleQuiescenceTicks = quiescenceTicks
		host, err := NewHost(limits)
		if err != nil {
			t.Fatal(err)
		}
		if err := host.Add(runtime); err != nil {
			t.Fatal(err)
		}
		hosts[index] = host
		t.Cleanup(func() { _ = host.Close() })
		if index == 0 {
			cmdIdentity = base
			groupKey = runtime.Identity().Group
		}
	}

	h := &realQuiescenceHarness{
		t:           t,
		hosts:       hosts,
		group:       groupKey,
		voters:      voters,
		memberIndex: map[uint64]int{voters[0]: 0, voters[1]: 1, voters[2]: 2},
		isolated:    make(map[int]bool),
		cmdIdentity: cmdIdentity,
		reopen:      reopen,
		limits:      limits,
	}
	if err := hosts[0].RequestCampaign(h.group); err != nil {
		t.Fatal(err)
	}
	h.drainAll()
	// Commit one real command so all nodes have Applied == Commit > 1 and
	// every peer's Match == Commit.
	if err := hosts[0].EnqueueProposal(h.group, realTransferSessionOpen(cmdIdentity)); err != nil {
		t.Fatal(err)
	}
	h.drainAll()
	for i, host := range hosts {
		st, err := host.Status(h.group)
		if err != nil || st.LeaderID != voters[0] || st.Applied < 2 {
			t.Fatalf("node %d initial state = %+v, err=%v", i, st, err)
		}
	}
	return h
}

func (h *realQuiescenceHarness) drainAll() (steps int, outbounds int) {
	h.t.Helper()
	for round := 0; round < 20000; round++ {
		progressed := false
		for i, host := range h.hosts {
			_, done, err := host.RunOne()
			if err != nil {
				h.t.Fatalf("host %d RunOne: %v", i, err)
			}
			if done {
				steps++
				progressed = true
			}
			for {
				outbound, ok := host.PopOutbound()
				if !ok {
					break
				}
				outbounds++
				progressed = true
				if outbound.Message != nil && outbound.Message.GetType() == pb.MsgHeartbeat {
					h.heartbeats++
				}
				if h.isolated[i] {
					continue
				}
				if outbound.Message != nil {
					switch outbound.Message.GetType() {
					case pb.MsgPreVote, pb.MsgVote:
						h.campaigns++
					}
				}
				dst, found := h.memberIndex[outbound.To]
				if !found || h.isolated[dst] || (h.drop != nil && h.drop(i, dst, outbound)) {
					continue
				}
				if outbound.Message != nil {
					if err := h.hosts[dst].AdoptMarkedMessage(h.group, outbound.Message, outbound.Quiescence); err != nil {
						h.t.Fatalf("deliver %d->%d: %v", i, dst, err)
					}
				}
			}
		}
		if !progressed {
			return steps, outbounds
		}
	}
	h.t.Fatal("realQuiescenceHarness did not converge within 20000 rounds")
	return steps, outbounds
}

func (h *realQuiescenceHarness) tickAll() (ticked int, steps int, outbounds int) {
	h.t.Helper()
	for i, host := range h.hosts {
		tk, _, err := host.RequestTickActive()
		if err != nil {
			h.t.Fatalf("host %d RequestTickActive: %v", i, err)
		}
		ticked += tk
	}
	steps, outbounds = h.drainAll()
	return ticked, steps, outbounds
}

// awaitSurvivorLeader ticks every host until one of the survivors leads at a
// term above oldTerm and returns its index.
//
// Raft does not bound election latency: randomized timeouts make a split vote
// possible on every attempt, and each split costs another randomized timeout.
// What Raft does promise is that a ticking, promotable non-leader starts an
// election attempt within its randomized timeout, which is always below
// 2*ElectionTick ticks. The helper asserts that per-attempt invariant instead
// of a total tick budget: a window of 2*ElectionTick ticks with no survivor
// MsgPreVote or MsgVote means a survivor stopped ticking or stayed asleep,
// which is the liveness failure these tests exist to catch. The attempt cap
// only guards against a hang; reaching it requires dozens of consecutive
// split votes. With mustStayAwake, every survivor must also remain out of idle
// quiescence on every tick, which is how the false-quiescence tests fail.
func (h *realQuiescenceHarness) awaitSurvivorLeader(oldTerm uint64, mustStayAwake bool, survivors ...int) int {
	h.t.Helper()
	const maxAttempts = 64
	stallWindow := 2 * raftmodel.ElectionTick
	startCampaigns := h.campaigns
	lastCampaigns, lastAttemptTick := h.campaigns, 0
	for tick := 1; ; tick++ {
		h.tickAll()
		for _, candidate := range survivors {
			if q, _ := h.hosts[candidate].IsIdleQuiescent(h.group); mustStayAwake && q {
				h.t.Fatalf("survivor %d entered idle quiescence at tick %d while its leader was unreachable", candidate, tick)
			}
			st, err := h.hosts[candidate].Status(h.group)
			if err == nil && st.RaftState == raft.StateLeader && st.Term > oldTerm {
				return candidate
			}
		}
		if h.campaigns != lastCampaigns {
			lastCampaigns, lastAttemptTick = h.campaigns, tick
		}
		if tick-lastAttemptTick >= stallWindow {
			h.t.Fatalf("no survivor started an election attempt for %d ticks (tick %d, %d campaign messages so far)",
				stallWindow, tick, h.campaigns-startCampaigns)
		}
		if h.campaigns-startCampaigns > maxAttempts*len(h.hosts) {
			h.t.Fatalf("survivors did not converge on a leader after %d campaign messages", h.campaigns-startCampaigns)
		}
	}
}

func TestThreeRealHostsQuiesceStopHeartbeatsAndWakeImmediately(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)

	// Drive ticks until leader + followers reach idle quiescence.
	for range DefaultIdleQuiescenceTicks + quiescenceAgreementTicks + 2 {
		h.tickAll()
	}
	for i, host := range h.hosts {
		q, err := host.IsIdleQuiescent(h.group)
		if err != nil || !q {
			t.Fatalf("host %d did not reach idle quiescence: q=%v err=%v", i, q, err)
		}
		if host.HasActiveGroups() {
			t.Fatalf("host %d still reports HasActiveGroups()=true", i)
		}
	}

	// Verify 50 more ticks emit ZERO heartbeats, ZERO ticks, ZERO RunOne steps.
	hbBefore := h.heartbeats
	for tick := range 50 {
		ticked, steps, outbounds := h.tickAll()
		if ticked != 0 || steps != 0 || outbounds != 0 {
			t.Fatalf("quiescent tick %d: ticked=%d steps=%d outbounds=%d, want all 0",
				tick, ticked, steps, outbounds)
		}
	}
	if h.heartbeats != hbBefore {
		t.Fatalf("quiescent cluster emitted %d heartbeats, want 0", h.heartbeats-hbBefore)
	}

	// Immediate wakeup on proposal (<1 tick): no tick needed before un-quiesce!
	statusBefore, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.hosts[0].EnqueueProposal(h.group, realTransferSessionOpen(h.cmdIdentity)); err != nil {
		t.Fatal(err)
	}
	if q, _ := h.hosts[0].IsIdleQuiescent(h.group); q {
		t.Fatal("leader remained quiescent after EnqueueProposal")
	}
	h.drainAll()
	for i, host := range h.hosts {
		st, err := host.Status(h.group)
		if err != nil || st.Applied < statusBefore.Applied+1 {
			t.Fatalf("host %d did not apply post-quiescence proposal: %+v, err=%v", i, st, err)
		}
		if q, _ := host.IsIdleQuiescent(h.group); q {
			t.Fatalf("host %d remained quiescent after receiving proposal replication", i)
		}
	}

	// Re-quiesce, then verify ReadIndex wakes immediately and completes across quorum.
	for range DefaultIdleQuiescenceTicks + quiescenceAgreementTicks + 2 {
		h.tickAll()
	}
	for i, host := range h.hosts {
		if q, _ := host.IsIdleQuiescent(h.group); !q {
			t.Fatalf("host %d did not re-quiesce before ReadIndex", i)
		}
	}
	readCtx := []byte("quiescent-read-index-barrier")
	if err := h.hosts[0].ReadIndex(h.group, readCtx); err != nil {
		t.Fatal(err)
	}
	if q, _ := h.hosts[0].IsIdleQuiescent(h.group); q {
		t.Fatal("leader remained quiescent after ReadIndex")
	}
	readCompleted := false
	for round := 0; round < 2000 && !readCompleted; round++ {
		for i, host := range h.hosts {
			progress, done, err := host.RunOne()
			if err != nil {
				t.Fatalf("host %d RunOne during ReadIndex: %v", i, err)
			}
			for _, outcome := range progress.ReadOutcomes {
				if outcome.Err == nil && string(outcome.Barrier.Context) == string(readCtx) &&
					outcome.Barrier.Index >= statusBefore.Applied+1 {
					readCompleted = true
				}
			}
			_ = done
			for {
				outbound, ok := host.PopOutbound()
				if !ok {
					break
				}
				dst := h.memberIndex[outbound.To]
				if outbound.Message != nil {
					if err := h.hosts[dst].AdoptMarkedMessage(h.group, outbound.Message, outbound.Quiescence); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
	}
	if !readCompleted {
		t.Fatal("ReadIndex from quiescent state did not complete")
	}
}

func TestThreeRealHostsFailoverAndPartitionRecoveryFromQuiescentState(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)

	// Reach full 3-node quiescence.
	for range DefaultIdleQuiescenceTicks + quiescenceAgreementTicks + 2 {
		h.tickAll()
	}
	for i, host := range h.hosts {
		if q, _ := host.IsIdleQuiescent(h.group); !q {
			t.Fatalf("host %d did not reach quiescence before partition", i)
		}
	}
	oldStatus, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}

	// Partition Leader 0 while all 3 nodes are quiescent.
	h.isolated[0] = true

	// Wake Follower 1 (simulating client/routing wakeup on surviving replica).
	// Follower 2 remains quiescent until Follower 1's election vote wakes it!
	if err := h.hosts[1].WakeGroup(h.group); err != nil {
		t.Fatal(err)
	}
	// The first attempt is normally refused: follower 2's check-quorum lease
	// was frozen with its quiescence, so it ignores the MsgPreVote that wakes
	// it until its own timeout fires. Election latency is therefore at least
	// one extra randomized timeout and is unbounded under split votes; see
	// awaitSurvivorLeader.
	newLeader := h.awaitSurvivorLeader(oldStatus.Term, false, 1, 2)

	// Commit a new write on the new leader while old Leader 0 is still isolated.
	if err := h.hosts[newLeader].EnqueueProposal(h.group, realTransferSessionOpen(h.cmdIdentity)); err != nil {
		t.Fatal(err)
	}
	h.drainAll()
	newLeaderStatus, err := h.hosts[newLeader].Status(h.group)
	if err != nil || newLeaderStatus.Applied <= oldStatus.Applied {
		t.Fatalf("new leader %d did not commit post-failover write: %+v", newLeader, newLeaderStatus)
	}

	// Heal partition: new leader's heartbeat/append immediately wakes quiescent old Leader 0
	// and forces it to step down to Follower and catch up to the new committed log.
	delete(h.isolated, 0)
	for tick := 0; tick < 2*raftmodel.ElectionTick; tick++ {
		h.tickAll()
		st0, err := h.hosts[0].Status(h.group)
		if err == nil && st0.RaftState == raft.StateFollower &&
			st0.Term == newLeaderStatus.Term && st0.Applied >= newLeaderStatus.Applied {
			return
		}
	}
	st0, _ := h.hosts[0].Status(h.group)
	t.Fatalf("old leader did not step down and catch up after partition heal: old=%+v new=%+v", st0, newLeaderStatus)
}

// TestThreeRealHostsQuiescentFollowerWokenByPreVoteElectsAfterItsLease pins,
// without depending on Raft's randomized timeouts, the two steps that make a
// quiescent group live after its leader is lost: an election message wakes a
// quiescent peer, and that peer keeps the check-quorum lease it froze at
// quiescence, so the first MsgPreVote is ignored and the woken peer elects on
// its own timeout. The ignored first attempt is why no fixed tick budget
// after WakeGroup bounds failover.
func TestThreeRealHostsQuiescentFollowerWokenByPreVoteElectsAfterItsLease(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	for range DefaultIdleQuiescenceTicks + quiescenceAgreementTicks + 2 {
		h.tickAll()
	}
	for i, host := range h.hosts {
		if q, _ := host.IsIdleQuiescent(h.group); !q {
			t.Fatalf("host %d did not reach quiescence before partition", i)
		}
	}
	oldStatus, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	h.isolated[0] = true

	if err := h.hosts[1].WakeGroup(h.group); err != nil {
		t.Fatal(err)
	}
	if err := h.hosts[1].RequestCampaign(h.group); err != nil {
		t.Fatal(err)
	}
	h.drainAll()
	if q, _ := h.hosts[2].IsIdleQuiescent(h.group); q {
		t.Fatal("MsgPreVote did not wake the quiescent follower")
	}
	st1, err := h.hosts[1].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	if st1.RaftState != raft.StatePreCandidate || st1.Term != oldStatus.Term {
		t.Fatalf("woken follower's first attempt: state=%v term=%d, want PreCandidate at term %d (peer lease ignores it)",
			st1.RaftState, st1.Term, oldStatus.Term)
	}

	// Tick only the woken peer: its randomized timeout is below
	// 2*ElectionTick, after which the pre-candidate grants its pre-vote and
	// vote. With one ticking node there is no split vote.
	for tick := 1; tick < 2*raftmodel.ElectionTick; tick++ {
		if _, _, err := h.hosts[2].RequestTickActive(); err != nil {
			t.Fatal(err)
		}
		h.drainAll()
		st2, err := h.hosts[2].Status(h.group)
		if err != nil {
			t.Fatal(err)
		}
		if st2.RaftState == raft.StateLeader {
			if st2.Term <= oldStatus.Term {
				t.Fatalf("new leader term %d, want above %d", st2.Term, oldStatus.Term)
			}
			if st1, _ := h.hosts[1].Status(h.group); st1.RaftState != raft.StateFollower || st1.LeaderID != st2.MemberID {
				t.Fatalf("former pre-candidate = %+v, want follower of %d", st1, st2.MemberID)
			}
			return
		}
	}
	t.Fatalf("woken follower did not elect itself within 2*ElectionTick of its own ticks")
}

// TestThreeRealHostsWokenFollowerDoesNotRequiesceWithoutLeaderHeartbeat covers
// a short quiescence threshold. A woken follower agrees to quiesce again only
// on a leader heartbeat carrying a marker. With its leader gone it must stay
// awake until its election timer fires; re-quiescing would leave a leaderless
// group with nothing left to wake it.
func TestThreeRealHostsWokenFollowerDoesNotRequiesceWithoutLeaderHeartbeat(t *testing.T) {
	const quiescenceTicks = 4
	settle := func(h *realQuiescenceHarness) {
		t.Helper()
		for range 4 * raftmodel.ElectionTick {
			h.tickAll()
			all := true
			for _, host := range h.hosts {
				if q, _ := host.IsIdleQuiescent(h.group); !q {
					all = false
				}
			}
			if all {
				return
			}
		}
		t.Fatal("group did not reach full quiescence")
	}

	h := newRealQuiescenceHarness(t, quiescenceTicks)
	settle(h)
	oldStatus, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	h.isolated[0] = true
	if err := h.hosts[1].WakeGroup(h.group); err != nil {
		t.Fatal(err)
	}
	for tick := 1; tick <= quiescenceTicks+raftmodel.ElectionTick; tick++ {
		h.tickAll()
		if q, _ := h.hosts[1].IsIdleQuiescent(h.group); q {
			t.Fatalf("woken follower re-entered quiescence at tick %d without a leader heartbeat", tick)
		}
		if st, _ := h.hosts[1].Status(h.group); st.RaftState != raft.StateFollower {
			break
		}
	}
	h.awaitSurvivorLeader(oldStatus.Term, false, 1, 2)

	// With the leader reachable, the barrier must not keep the group awake:
	// the woken follower's pre-vote wakes the leader, whose heartbeats lift
	// the barrier, and the whole group quiesces again.
	reachable := newRealQuiescenceHarness(t, quiescenceTicks)
	settle(reachable)
	if err := reachable.hosts[1].WakeGroup(reachable.group); err != nil {
		t.Fatal(err)
	}
	settle(reachable)
}

func TestThreeRealHostsPartitionBeforeQuiescencePreventsFalseQuiescence(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)

	// Tick 5 times (still below quiescence threshold), then isolate Leader 0.
	for range 5 {
		h.tickAll()
	}
	oldStatus, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	h.isolated[0] = true

	// Without any manual WakeGroup, Followers 1 & 2 must NOT falsely quiesce
	// and must elect a new leader.
	h.awaitSurvivorLeader(oldStatus.Term, true, 1, 2)
	// Isolated old leader must also not be quiescent while peers are unreachable.
	if q, _ := h.hosts[0].IsIdleQuiescent(h.group); q {
		t.Fatal("isolated old leader falsely entered quiescence")
	}
}

func TestHostWakeAllUnquiescesAndResetsPreQuiescenceIdleTicks(t *testing.T) {
	// Part 1: WakeAll immediately wakes all quiescent groups on surviving followers
	// so they elect a new leader after the old leader is isolated.
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	for range DefaultIdleQuiescenceTicks + quiescenceAgreementTicks + 2 {
		h.tickAll()
	}
	for i, host := range h.hosts {
		if q, _ := host.IsIdleQuiescent(h.group); !q {
			t.Fatalf("host %d did not reach quiescence", i)
		}
	}
	oldStatus, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	h.isolated[0] = true
	if woken := h.hosts[1].WakeAll(); woken != 1 {
		t.Fatalf("WakeAll()=%d, want 1", woken)
	}
	if woken := h.hosts[2].WakeAll(); woken != 1 {
		t.Fatalf("WakeAll()=%d, want 1", woken)
	}
	if !h.hosts[1].HasActiveGroups() || !h.hosts[2].HasActiveGroups() {
		t.Fatal("WakeAll did not restore HasActiveGroups")
	}
	h.awaitSurvivorLeader(oldStatus.Term, true, 1, 2)

	// Part 2: WakeAll on an about-to-quiesce follower (idleTicks == threshold-1)
	// resets idleTicks so an immediate leader loss cannot trigger false follower
	// quiescence before ElectionTick fires.
	h2 := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	for range DefaultIdleQuiescenceTicks - 1 {
		h2.tickAll()
	}
	oldStatus2, err := h2.hosts[0].Status(h2.group)
	if err != nil {
		t.Fatal(err)
	}
	h2.isolated[0] = true
	// Simulate peer disconnect notification arriving before quiescence.
	h2.hosts[1].WakeAll()
	h2.hosts[2].WakeAll()
	h2.awaitSurvivorLeader(oldStatus2.Term, true, 1, 2)
}

func TestHostIdleQuiescencePendingReadIndexBeforeFirstIdleTick(t *testing.T) {
	limits := testHostLimits()
	limits.IdleQuiescenceTicks = 4
	host, err := NewHost(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()

	member := newCaughtUpFakeLeader(55, 9)
	if err := host.addRuntime(member); err != nil {
		t.Fatal(err)
	}
	key := member.identity.Group
	drainHostRunOne(t, host)

	// Issue ReadIndex BEFORE any idle tick has populated idleLastTerm.
	if err := host.ReadIndex(key, []byte("fresh-leader-read")); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if _, _, err := host.RequestTickActive(); err != nil {
			t.Fatal(err)
		}
		drainHostRunOne(t, host)
	}
	if q, _ := host.IsIdleQuiescent(key); q {
		t.Fatal("fresh leader quiesced while initial ReadIndex was still pending")
	}

	// Settle ReadOutcome -> now leader enters quiescence after threshold ticks.
	member.ready = append(member.ready, fakeReady{
		kind: raftmember.DriveReadStatesFinished,
		readOutcomes: []raftmodel.ReadOutcome{{
			Barrier: raftmodel.ReadBarrier{Context: []byte("fresh-leader-read"), Index: 9},
		}},
	})
	host.wake(host.groups[key])
	drainHostRunOne(t, host)
	for range 4 {
		if _, _, err := host.RequestTickActive(); err != nil {
			t.Fatal(err)
		}
		drainHostRunOne(t, host)
	}
	if q, _ := host.IsIdleQuiescent(key); !q {
		t.Fatal("leader did not quiesce after pending ReadIndex settled")
	}
}

func TestThreeRealHostsAsymmetricClockSkewConvergesWithoutPreVoteChurn(t *testing.T) {
	cases := []struct {
		name     string
		tickStep func(round int, h *realQuiescenceHarness, drain func())
	}{
		{
			name: "follower_1.25x_faster",
			tickStep: func(round int, h *realQuiescenceHarness, drain func()) {
				for i, host := range h.hosts {
					if _, _, err := host.RequestTickActive(); err != nil {
						t.Fatal(err)
					}
					if i == 1 && round%4 == 3 {
						drain()
						if _, _, err := host.RequestTickActive(); err != nil {
							t.Fatal(err)
						}
					}
				}
				drain()
			},
		},
		{
			name: "follower_2x_faster",
			tickStep: func(_ int, h *realQuiescenceHarness, drain func()) {
				for i, host := range h.hosts {
					if _, _, err := host.RequestTickActive(); err != nil {
						t.Fatal(err)
					}
					if i == 1 {
						drain()
						if _, _, err := host.RequestTickActive(); err != nil {
							t.Fatal(err)
						}
					}
				}
				drain()
			},
		},
		{
			name: "follower_0.8x_slower",
			tickStep: func(round int, h *realQuiescenceHarness, drain func()) {
				for i, host := range h.hosts {
					if i == 1 && round%5 == 4 {
						continue
					}
					if _, _, err := host.RequestTickActive(); err != nil {
						t.Fatal(err)
					}
				}
				drain()
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
			preVotes := 0
			drain := func() {
				for round := 0; round < 20000; round++ {
					progressed := false
					for i, host := range h.hosts {
						_, done, err := host.RunOne()
						if err != nil {
							t.Fatalf("host %d RunOne: %v", i, err)
						}
						if done {
							progressed = true
						}
						for {
							outbound, ok := host.PopOutbound()
							if !ok {
								break
							}
							progressed = true
							if outbound.Message != nil {
								if outbound.Message.GetType() == pb.MsgPreVote ||
									outbound.Message.GetType() == pb.MsgVote {
									preVotes++
								}
								dst := h.memberIndex[outbound.To]
								if err := h.hosts[dst].AdoptMarkedMessage(h.group, outbound.Message, outbound.Quiescence); err != nil {
									t.Fatalf("deliver %d->%d: %v", i, dst, err)
								}
							}
						}
					}
					if !progressed {
						return
					}
				}
				t.Fatal("asymmetric skew harness did not drain")
			}

			converged := false
			for round := range 80 {
				tc.tickStep(round, h, drain)
				q0, _ := h.hosts[0].IsIdleQuiescent(h.group)
				q1, _ := h.hosts[1].IsIdleQuiescent(h.group)
				q2, _ := h.hosts[2].IsIdleQuiescent(h.group)
				if q0 && q1 && q2 {
					converged = true
					break
				}
			}
			if !converged {
				t.Fatalf("%s: cluster did not converge to quiescence (preVotes=%d)", tc.name, preVotes)
			}
			if preVotes != 0 {
				t.Fatalf("%s: unexpected election churn during skew convergence: preVotes=%d", tc.name, preVotes)
			}

			// Verify cluster stays quiescent with zero messages for 30 more rounds.
			hbBefore := h.heartbeats
			for round := range 30 {
				ticked, steps, outbounds := h.tickAll()
				if ticked != 0 || steps != 0 || outbounds != 0 {
					t.Fatalf("%s: post-quiescence round %d had ticked=%d steps=%d outbounds=%d",
						tc.name, round, ticked, steps, outbounds)
				}
			}
			if h.heartbeats != hbBefore {
				t.Fatalf("%s: emitted %d heartbeats after quiescence", tc.name, h.heartbeats-hbBefore)
			}
		})
	}
}

func benchmarkHostTickFanout(b *testing.B, groupCount int, quiescenceTicks int) {
	limits := testHostLimits()
	limits.MaxGroups = max(limits.MaxGroups, groupCount)
	limits.MaxQueueItems = max(limits.MaxQueueItems, groupCount*4)
	limits.IdleQuiescenceTicks = quiescenceTicks
	host, err := NewHost(limits)
	if err != nil {
		b.Fatal(err)
	}
	defer host.Close()

	keys := make([]raftmember.GroupKey, groupCount)
	for i := range groupCount {
		rt := newCaughtUpFakeLeader(uint64(i+1), 5)
		if err := host.addRuntime(rt); err != nil {
			b.Fatal(err)
		}
		keys[i] = rt.identity.Group
	}
	for {
		_, done, err := host.RunOne()
		if err != nil {
			b.Fatal(err)
		}
		if !done {
			break
		}
	}
	// Warm up past quiescence threshold when enabled.
	if quiescenceTicks > 0 {
		for range quiescenceTicks + 1 {
			if _, _, err := host.RequestTickActive(); err != nil {
				b.Fatal(err)
			}
			for {
				_, done, err := host.RunOne()
				if err != nil {
					b.Fatal(err)
				}
				if !done {
					break
				}
			}
		}
		if host.IdleQuiescentCount() != groupCount {
			b.Fatalf("quiescent=%d, want %d", host.IdleQuiescentCount(), groupCount)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if quiescenceTicks > 0 {
			if _, _, err := host.RequestTickActive(); err != nil {
				b.Fatal(err)
			}
		} else {
			for _, key := range keys {
				if err := host.RequestTick(key); err != nil {
					b.Fatal(err)
				}
			}
		}
		for {
			_, done, err := host.RunOne()
			if err != nil {
				b.Fatal(err)
			}
			if !done {
				break
			}
		}
	}
}

func BenchmarkHostTickFanout256IdleGroups(b *testing.B) {
	b.Run("QuiescenceDisabled", func(b *testing.B) {
		benchmarkHostTickFanout(b, 256, IdleQuiescenceDisabled)
	})
	b.Run("QuiescenceEnabled", func(b *testing.B) {
		benchmarkHostTickFanout(b, 256, 4)
	})
}

func BenchmarkHostTickFanout1024IdleGroups(b *testing.B) {
	b.Run("QuiescenceDisabled", func(b *testing.B) {
		benchmarkHostTickFanout(b, 1024, IdleQuiescenceDisabled)
	})
	b.Run("QuiescenceEnabled", func(b *testing.B) {
		benchmarkHostTickFanout(b, 1024, 4)
	})
}

func BenchmarkExecutionLanesTickFanout1024IdleGroups(b *testing.B) {
	const (
		laneCount  = 8
		groupCount = 1024
	)
	runBench := func(b *testing.B, quiescenceTicks int) {
		limits := testHostLimits()
		limits.MaxGroups = groupCount
		limits.MaxQueueItems = groupCount * 4
		limits.IdleQuiescenceTicks = quiescenceTicks
		lanes, err := NewExecutionLanes(laneCount, limits)
		if err != nil {
			b.Fatal(err)
		}
		defer lanes.Close()

		keys := make([]raftmember.GroupKey, groupCount)
		for i := range groupCount {
			rt := newCaughtUpFakeLeader(uint64(i+1), 5)
			if err := lanes.addRuntime(rt); err != nil {
				b.Fatal(err)
			}
			keys[i] = rt.identity.Group
		}
		views := make([]*ExecutionLane, laneCount)
		for i := range laneCount {
			view, err := lanes.OwnerLane(i)
			if err != nil {
				b.Fatal(err)
			}
			views[i] = view
			for {
				_, done, err := view.RunOne()
				if err != nil {
					b.Fatal(err)
				}
				if !done {
					break
				}
			}
		}
		if quiescenceTicks > 0 {
			for range quiescenceTicks + 1 {
				for _, view := range views {
					if _, _, err := view.RequestTickActive(); err != nil {
						b.Fatal(err)
					}
					for {
						_, done, err := view.RunOne()
						if err != nil {
							b.Fatal(err)
						}
						if !done {
							break
						}
					}
				}
			}
			if lanes.IdleQuiescentCount() != groupCount {
				b.Fatalf("quiescent=%d, want %d", lanes.IdleQuiescentCount(), groupCount)
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if quiescenceTicks > 0 {
				for _, view := range views {
					if !view.HasActiveGroups() {
						continue
					}
					if _, _, err := view.RequestTickActive(); err != nil {
						b.Fatal(err)
					}
					for {
						_, done, err := view.RunOne()
						if err != nil {
							b.Fatal(err)
						}
						if !done {
							break
						}
					}
				}
			} else {
				for _, key := range keys {
					if err := lanes.RequestTick(key); err != nil {
						b.Fatal(err)
					}
				}
				for _, view := range views {
					for {
						_, done, err := view.RunOne()
						if err != nil {
							b.Fatal(err)
						}
						if !done {
							break
						}
					}
				}
			}
		}
	}

	b.Run("QuiescenceDisabled", func(b *testing.B) {
		runBench(b, IdleQuiescenceDisabled)
	})
	b.Run("QuiescenceEnabled", func(b *testing.B) {
		runBench(b, 4)
	})
}

var _ = rafttransport.NodeID{}
