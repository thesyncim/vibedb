package multiraft

import (
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// TestThreeRealHostsIdleLeaderStaysLedWhenFollowerInputLags reproduces the
// asymmetric idle quiescence that deposed idle leaders: one follower's last
// non-keepalive input lands later than the leader's, so the leader goes silent
// while that follower's election timer still runs. The group must stay led by
// the same leader at the same term across many election bounds, and once
// settled it must exchange no per-group messages at all.
func TestThreeRealHostsIdleLeaderStaysLedWhenFollowerInputLags(t *testing.T) {
	for _, lag := range []int{1, raftmodel.ElectionTick / 2, DefaultIdleQuiescenceTicks - 2} {
		h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
		before, err := h.hosts[0].Status(h.group)
		if err != nil {
			t.Fatal(err)
		}
		for tick := 0; tick < lag; tick++ {
			h.tickAll()
		}
		if err := h.hosts[1].WakeGroup(h.group); err != nil {
			t.Fatal(err)
		}
		const electionBounds = 40
		settled := -1
		for tick := 0; tick < electionBounds*raftmodel.ElectionTick; tick++ {
			_, _, outbounds := h.tickAll()
			for i, host := range h.hosts {
				st, err := host.Status(h.group)
				if err != nil {
					t.Fatal(err)
				}
				if st.Term != before.Term || st.LeaderID != before.LeaderID {
					t.Fatalf("lag %d tick %d: host %d term=%d leader=%d, want term=%d leader=%d",
						lag, tick, i, st.Term, st.LeaderID, before.Term, before.LeaderID)
				}
			}
			if settled < 0 {
				if h.allQuiescent() {
					settled = tick
				}
				continue
			}
			if outbounds != 0 {
				t.Fatalf("lag %d tick %d: quiescent group sent %d messages", lag, tick, outbounds)
			}
		}
		if settled < 0 {
			t.Fatalf("lag %d: group never reached agreed quiescence", lag)
		}
		if st, _ := h.hosts[0].Status(h.group); st.RaftState != raft.StateLeader {
			t.Fatalf("lag %d: original leader state = %v", lag, st.RaftState)
		}
	}
}

func (h *realQuiescenceHarness) allQuiescent() bool {
	for _, host := range h.hosts {
		if q, _ := host.IsIdleQuiescent(h.group); !q {
			return false
		}
	}
	return true
}

// settleQuiescent ticks until every host is quiescent and fails otherwise.
func (h *realQuiescenceHarness) settleQuiescent() {
	h.t.Helper()
	for range 8 * raftmodel.ElectionTick {
		h.tickAll()
		if h.allQuiescent() {
			return
		}
	}
	h.t.Fatal("group did not reach agreed quiescence")
}

func (h *realQuiescenceHarness) agreedMarker(index int) raftmember.QuiescenceMarker {
	h.t.Helper()
	group, err := h.hosts[index].lookup(h.group)
	if err != nil {
		h.t.Fatal(err)
	}
	return group.agreement.agreed
}

func (h *realQuiescenceHarness) requireLed(term, leader uint64) {
	h.t.Helper()
	for i, host := range h.hosts {
		st, err := host.Status(h.group)
		if err != nil {
			h.t.Fatal(err)
		}
		if st.Term != term || st.LeaderID != leader {
			h.t.Fatalf("host %d term=%d leader=%d, want term=%d leader=%d", i, st.Term, st.LeaderID, term, leader)
		}
	}
}

// TestThreeRealHostsAgreementBindsExactTuple checks that every member of a
// quiesced group holds the same marker, naming the leader's term, commit,
// member, boot incarnation and the epoch of the offer every voter echoed.
func TestThreeRealHostsAgreementBindsExactTuple(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	h.settleQuiescent()
	st, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	want := raftmember.QuiescenceMarker{
		Term: st.Term, Commit: st.Commit, Leader: st.MemberID,
		Incarnation: h.hosts[0].BootIncarnation(), Epoch: h.hosts[0].offerEpoch,
	}
	if want.Epoch == 0 {
		t.Fatal("agreed offer has no epoch")
	}
	for i := range h.hosts {
		if got := h.agreedMarker(i); got != want {
			t.Fatalf("host %d agreed %+v, want %+v", i, got, want)
		}
	}
}

// TestThreeRealHostsAsymmetricPartitionCannotKeepStaleQuiescence covers the
// ways a cut-off voter could hold an agreement the rest of the group no
// longer shares. With its echoes dropped, the follower agrees but the leader
// never sees the echo, so the leader keeps heartbeating (the follower treats
// that same-marker heartbeat as a keepalive) and nobody is deposed. With all
// its responses dropped, the leader sees it inactive and never completes an
// agreement. Fully partitioned while the group moves on, the follower keeps its old
// marker, the leader cannot complete the new agreement without its echo, and
// on healing the first differing message wakes it and the group re-agrees on
// the new tuple.
func TestThreeRealHostsAsymmetricPartitionCannotKeepStaleQuiescence(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	before, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	// Lost echoes: follower 2 agrees, but every response carrying its echo
	// is dropped on the way back.
	h.drop = func(from, to int, outbound raftmember.OutboundMessage) bool {
		return from == 2 && to == 0 && outbound.Quiescence.Present()
	}
	for tick := range 10 * raftmodel.ElectionTick {
		h.tickAll()
		h.requireLed(before.Term, before.LeaderID)
		if q, _ := h.hosts[0].IsIdleQuiescent(h.group); q {
			t.Fatalf("lost echoes, tick %d: leader quiesced without follower 2's echo", tick)
		}
	}
	if q, _ := h.hosts[2].IsIdleQuiescent(h.group); !q {
		t.Fatal("follower whose echoes are dropped did not agree to the offer it received")
	}
	// Every response dropped: the leader sees follower 2 go inactive and
	// never completes an agreement; nobody is deposed.
	h.drop = nil
	h.settleQuiescent()
	if err := h.hosts[0].EnqueueProposal(h.group, realTransferSessionOpen(h.cmdIdentity)); err != nil {
		t.Fatal(err)
	}
	h.drainAll()
	h.drop = func(from, to int, _ raftmember.OutboundMessage) bool { return from == 2 && to == 0 }
	for tick := range 10 * raftmodel.ElectionTick {
		h.tickAll()
		h.requireLed(before.Term, before.LeaderID)
		if q, _ := h.hosts[0].IsIdleQuiescent(h.group); q {
			t.Fatalf("one-way partition, tick %d: leader quiesced", tick)
		}
	}
	h.drop = nil
	h.settleQuiescent()
	stale := h.agreedMarker(2)

	h.isolated[2] = true
	if err := h.hosts[0].EnqueueProposal(h.group, realTransferSessionOpen(h.cmdIdentity)); err != nil {
		t.Fatal(err)
	}
	h.drainAll()
	for tick := range 10 * raftmodel.ElectionTick {
		h.tickAll()
		if q, _ := h.hosts[0].IsIdleQuiescent(h.group); q {
			t.Fatalf("tick %d: leader quiesced while a voter was partitioned", tick)
		}
	}
	if got := h.agreedMarker(2); got != stale {
		t.Fatalf("partitioned follower marker = %+v, want its stale %+v", got, stale)
	}
	delete(h.isolated, 2)
	h.settleQuiescent()
	fresh := h.agreedMarker(0)
	if fresh.Commit <= stale.Commit {
		t.Fatalf("re-agreed commit %d, want above the stale %d", fresh.Commit, stale.Commit)
	}
	for i := range h.hosts {
		if got := h.agreedMarker(i); got != fresh {
			t.Fatalf("host %d agreed %+v after healing, want %+v", i, got, fresh)
		}
	}
	h.requireLed(before.Term, before.LeaderID)
}

// TestThreeRealHostsReagreementNeedsFreshEchoUnderCurrentIncarnation pins
// that a leader whose boot incarnation changed never counts an echo of its
// old marker, and that followers holding the old marker wake on the new
// offer instead of keeping it, so the group re-agrees only on a fresh echo
// from every voter under the current incarnation.
func TestThreeRealHostsReagreementNeedsFreshEchoUnderCurrentIncarnation(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	h.settleQuiescent()
	old := h.agreedMarker(0)
	status, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}

	h.hosts[0].incarnation = NewBootIncarnation()
	if err := h.hosts[0].WakeGroup(h.group); err != nil {
		t.Fatal(err)
	}
	leader, err := h.hosts[0].lookup(h.group)
	if err != nil {
		t.Fatal(err)
	}
	for tick := 0; !leader.agreement.offer.Present(); tick++ {
		if tick > 4*DefaultIdleQuiescenceTicks {
			t.Fatal("woken leader never offered a new marker")
		}
		h.tickAll()
	}
	if leader.agreement.offer.Incarnation == old.Incarnation {
		t.Fatal("new offer still carries the pre-restart incarnation")
	}
	term := status.Term
	staleEcho := &pb.Message{
		Type: pb.MsgHeartbeatResp.Enum(), From: hostUint64Ptr(h.voters[1]),
		To: hostUint64Ptr(h.voters[0]), Term: &term,
	}
	if err := h.hosts[0].AdoptMarkedMessage(h.group, staleEcho, old); err != nil {
		t.Fatal(err)
	}
	for _, voter := range leader.agreement.acked {
		if voter == h.voters[1] {
			t.Fatal("leader counted an echo carrying the pre-restart incarnation")
		}
	}
	h.drainAll()
	h.settleQuiescent()
	fresh := h.agreedMarker(0)
	if fresh.Incarnation != h.hosts[0].BootIncarnation() || fresh.Incarnation == old.Incarnation {
		t.Fatalf("re-agreed marker %+v does not carry the current incarnation %d",
			fresh, h.hosts[0].BootIncarnation())
	}
	for i := range h.hosts {
		if got := h.agreedMarker(i); got != fresh {
			t.Fatalf("host %d agreed %+v, want %+v", i, got, fresh)
		}
	}
	h.requireLed(status.Term, status.LeaderID)
}

// TestThreeRealHostsRestartedFollowerRejoinsWithoutProposal restarts one
// follower of a quiesced group. The restarted process has a new boot
// incarnation and no leader knowledge; the node-level incarnation change
// wakes every group it is a member of on its peers, so the leader heartbeats
// it before its election timer fires. It learns the leader without any
// client proposal and without an election, and the group re-quiesces.
func TestThreeRealHostsRestartedFollowerRejoinsWithoutProposal(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	h.settleQuiescent()
	status, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.hosts[2].Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := NewHost(h.limits)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	if err := restarted.Add(h.reopen[2]()); err != nil {
		t.Fatal(err)
	}
	h.hosts[2] = restarted
	if st, err := restarted.Status(h.group); err != nil || st.LeaderID != 0 {
		t.Fatalf("restarted follower status = %+v err=%v, want no leader knowledge", st, err)
	}

	// The peers' liveness layer observes the new boot incarnation and wakes
	// every group with a member on the restarted node.
	restartedMember := h.voters[2]
	memberOf := func(_ raftmember.GroupKey, _ uint64, conf *pb.ConfState) bool {
		return conf == nil || slices.Contains(conf.GetVoters(), restartedMember) ||
			slices.Contains(conf.GetLearners(), restartedMember)
	}
	for i := range 2 {
		if woken := h.hosts[i].WakeQuiescentGroups(memberOf); woken != 1 {
			t.Fatalf("host %d woke %d groups for the restarted member, want 1", i, woken)
		}
	}
	campaignsBefore := h.campaigns
	h.drainAll()
	h.settleQuiescent()
	if h.campaigns != campaignsBefore {
		t.Fatalf("restart caused %d election messages, want 0", h.campaigns-campaignsBefore)
	}
	h.requireLed(status.Term, status.LeaderID)
	st, err := restarted.Status(h.group)
	if err != nil || st.Applied != status.Commit {
		t.Fatalf("restarted follower applied %d err=%v, want %d", st.Applied, err, status.Commit)
	}
}

// TestThreeRealHostsLeaderScopedWakeSelectsOnlyItsGroups pins the node-death
// wake: a match for another leader leaves the group asleep, a match for this
// group's leader wakes it, and with the leader gone the woken survivors elect
// a new one.
func TestThreeRealHostsLeaderScopedWakeSelectsOnlyItsGroups(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	h.settleQuiescent()
	status, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	ledBy := func(member uint64) QuiescentMatch {
		return func(_ raftmember.GroupKey, leader uint64, _ *pb.ConfState) bool { return leader == member }
	}
	for i := 1; i < 3; i++ {
		if woken := h.hosts[i].WakeQuiescentGroups(ledBy(h.voters[2])); woken != 0 {
			t.Fatalf("host %d woke %d groups for a node that leads none", i, woken)
		}
	}
	if !h.allQuiescent() {
		t.Fatal("an unrelated node's lapse woke the group")
	}
	// A false lapse: the leader is alive and reachable but both followers
	// wake. Each probes its leader before it can campaign, the leader wakes
	// and heartbeats, and nobody is deposed.
	for i := 1; i < 3; i++ {
		if woken := h.hosts[i].WakeQuiescentGroups(ledBy(status.LeaderID)); woken != 1 {
			t.Fatalf("host %d woke %d groups for a falsely lapsed leader, want 1", i, woken)
		}
	}
	campaigns := h.campaigns
	for range 4 * raftmodel.ElectionTick {
		h.tickAll()
		h.requireLed(status.Term, status.LeaderID)
	}
	if h.campaigns != campaigns {
		t.Fatalf("false lapse caused %d election messages, want 0", h.campaigns-campaigns)
	}
	h.settleQuiescent()

	// The leader really is gone: the woken survivors' probes go unanswered
	// and they elect within the normal bound.
	h.isolated[0] = true
	for i := 1; i < 3; i++ {
		if woken := h.hosts[i].WakeQuiescentGroups(ledBy(status.LeaderID)); woken != 1 {
			t.Fatalf("host %d woke %d groups for the lapsed leader, want 1", i, woken)
		}
	}
	h.awaitSurvivorLeader(status.Term, false, 1, 2)
}

// TestFollowerDoesNotQuiesceOnQueuedReadIndexOrWithdrawnHeartbeat verifies
// that a quiescence marker is bound strictly to the queued heartbeat it arrived
// with and is invalidated when a later heartbeat withdraws the offer.
func TestFollowerDoesNotQuiesceOnQueuedReadIndexOrWithdrawnHeartbeat(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	status, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	followerHost := h.hosts[1]
	follower, err := followerHost.lookup(h.group)
	if err != nil {
		t.Fatal(err)
	}
	term := status.Term
	from, to := h.voters[0], h.voters[1]
	marker := raftmember.QuiescenceMarker{
		Term: term, Commit: status.Commit, Leader: from,
		Incarnation: h.hosts[0].BootIncarnation(), Epoch: 99,
	}

	// Case 1: ReadIndex heartbeat queued ahead of a marked heartbeat. Popping
	// the ReadIndex heartbeat must not enter quiescence on the later marker.
	readHB := &pb.Message{
		Type: pb.MsgHeartbeat.Enum(), From: &from, To: &to, Term: &term,
		Commit: &status.Commit, Context: []byte("12345678"),
	}
	markedHB := &pb.Message{
		Type: pb.MsgHeartbeat.Enum(), From: &from, To: &to, Term: &term,
		Commit: &status.Commit,
	}
	if err := followerHost.AdoptMessage(h.group, readHB); err != nil {
		t.Fatal(err)
	}
	if err := followerHost.AdoptMarkedMessage(h.group, markedHB, marker); err != nil {
		t.Fatal(err)
	}
	if _, _, err := followerHost.RunOne(); err != nil {
		t.Fatal(err)
	}
	if q, _ := followerHost.IsIdleQuiescent(h.group); q {
		t.Fatal("follower quiesced after stepping a ReadIndex heartbeat queued before a marked heartbeat")
	}
	// Drain the ReadIndex heartbeat's Ready and step the marked heartbeat itself.
	for range 32 {
		for {
			if _, ok := followerHost.PopOutbound(); !ok {
				break
			}
		}
		if q, _ := followerHost.IsIdleQuiescent(h.group); q {
			break
		}
		_, done, err := followerHost.RunOne()
		if err != nil {
			t.Fatal(err)
		}
		if !done && follower.messages.len() == 0 {
			break
		}
	}
	if q, _ := followerHost.IsIdleQuiescent(h.group); !q {
		fst, _ := followerHost.Status(h.group)
		t.Fatalf("follower did not agree when stepping the marked heartbeat itself: msgs=%d items=%d offered=%+v leaderStatus=%+v followerStatus=%+v",
			follower.messages.len(), follower.items, follower.agreement.offered, status, fst)
	}

	// Case 2: Marked heartbeat followed by a plain empty-context heartbeat
	// (offer withdrawn). Stepping both must leave the follower awake.
	if err := followerHost.WakeGroup(h.group); err != nil {
		t.Fatal(err)
	}
	marker2 := marker
	marker2.Epoch = 100
	markedHB2 := &pb.Message{
		Type: pb.MsgHeartbeat.Enum(), From: &from, To: &to, Term: &term,
		Commit: &status.Commit,
	}
	plainHB := &pb.Message{
		Type: pb.MsgHeartbeat.Enum(), From: &from, To: &to, Term: &term,
		Commit: &status.Commit,
	}
	// Drain any pending probe/Ready work before queueing the pair.
	follower.idleLastTerm = term
	follower.idleLastLeader = from
	follower.idleLastCommit = status.Commit
	if err := followerHost.AdoptMarkedMessage(h.group, markedHB2, marker2); err != nil {
		t.Fatal(err)
	}
	if err := followerHost.AdoptMessage(h.group, plainHB); err != nil {
		t.Fatal(err)
	}
	for follower.messages.len() > 0 {
		if _, _, err := followerHost.RunOne(); err != nil {
			t.Fatal(err)
		}
	}
	if q, _ := followerHost.IsIdleQuiescent(h.group); q {
		t.Fatal("follower quiesced on a marked heartbeat whose offer was withdrawn by a queued plain heartbeat")
	}
}
