package raftmember

import (
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

func admitTransfer(t *testing.T, cluster *transferCluster, leader, target *liveMember) LeaderTransferGuard {
	t.Helper()
	guard, err := leader.runtime.PrepareLeaderTransfer(target.id)
	if err != nil {
		t.Fatal(err)
	}
	cluster.drainMember(leader)
	if err := leader.runtime.CheckLeaderTransferReady(guard); err != nil {
		t.Fatalf("CheckLeaderTransferReady: %v", err)
	}
	if err := leader.runtime.TransferLeader(guard); err != nil {
		t.Fatalf("TransferLeader: %v", err)
	}
	if !leader.runtime.LeaderTransferHoldsProposals() {
		t.Fatal("admitted transfer does not hold proposals")
	}
	if _, settled := transferOutcome(t, leader, guard); settled {
		t.Fatal("admitted transfer settled before any protocol progress")
	}
	cluster.drainMember(leader)
	return guard
}

func transferOutcome(t *testing.T, member *liveMember, guard LeaderTransferGuard) (LeaderTransferOutcome, bool) {
	t.Helper()
	outcome, settled, err := member.runtime.LeaderTransferOutcomeFor(guard)
	if err != nil {
		t.Fatalf("LeaderTransferOutcomeFor: %v", err)
	}
	return outcome, settled
}

// stepUntilSettled steps until guard's transfer settles, at most one election
// timeout.
func stepUntilSettled(t *testing.T, cluster *transferCluster, leader *liveMember, guard LeaderTransferGuard) LeaderTransferOutcome {
	t.Helper()
	for range raftmodel.ElectionTick {
		if _, settled := transferOutcome(t, leader, guard); settled {
			break
		}
		cluster.step()
	}
	outcome, settled := transferOutcome(t, leader, guard)
	if !settled {
		t.Fatalf("transfer did not settle within %d ticks", raftmodel.ElectionTick)
	}
	return outcome
}

// Every admitted transfer settles with a typed outcome: completed once this
// member left the leadership of the guard's term, not effective when the
// bound aborted it with this member still leading.
func TestLeaderTransferOutcomeIsTyped(t *testing.T) {
	cluster, leader := newTransferCluster(t, 42, false)
	target := cluster.members[1]
	if target == leader {
		target = cluster.members[2]
	}
	guard := admitTransfer(t, cluster, leader, target)
	if outcome := stepUntilSettled(t, cluster, leader, guard); outcome.Result != LeaderTransferCompleted {
		t.Fatalf("ready target outcome=%+v", outcome)
	}
	for range raftmodel.ElectionTick {
		if cluster.status(leader).LeaderID == target.id {
			break
		}
		cluster.step()
	}
	if status := cluster.status(target); status.RaftState != raft.StateLeader ||
		cluster.status(leader).LeaderID != target.id || leader.runtime.LeaderTransferHoldsProposals() {
		t.Fatalf("ready target did not lead: target=%+v old leader=%+v", status, cluster.status(leader))
	}

	cluster, leader = newTransferCluster(t, 43, false)
	target = cluster.members[1]
	if target == leader {
		target = cluster.members[2]
	}
	cluster.isolated[target.id] = true
	guard = admitTransfer(t, cluster, leader, target)
	outcome := stepUntilSettled(t, cluster, leader, guard)
	stats := leader.runtime.LeaderTransferStats()
	if outcome.Result != LeaderTransferNotEffective || outcome.Ticks != LeaderTransferAbortTicks ||
		leader.runtime.LeaderTransferHoldsProposals() || stats.Admitted != 1 || stats.NotEffective != 1 {
		t.Fatalf("unresponsive target outcome=%+v stats=%+v", outcome, stats)
	}
	if status := cluster.status(leader); status.RaftState != raft.StateLeader || status.LeadTransferee != raft.None {
		t.Fatalf("leader after abort: %+v", status)
	}
}

// A guard that names neither the pending transfer nor the last settled one
// has no outcome to wait for: the query is a typed error, not "unsettled".
func TestLeaderTransferOutcomeRejectsUnknownGuard(t *testing.T) {
	cluster, leader := newTransferCluster(t, 48, false)
	target := cluster.members[1]
	if target == leader {
		target = cluster.members[2]
	}
	if _, _, err := leader.runtime.LeaderTransferOutcomeFor(LeaderTransferGuard{}); !errors.Is(err, ErrLeaderTransferGuard) {
		t.Fatalf("zero guard outcome error = %v", err)
	}
	guard, err := leader.runtime.PrepareLeaderTransfer(target.id)
	if err != nil {
		t.Fatal(err)
	}
	// Prepared but not admitted: RawNode was never asked, so nothing settles.
	if _, _, err := leader.runtime.LeaderTransferOutcomeFor(guard); !errors.Is(err, ErrLeaderTransferGuard) {
		t.Fatalf("unadmitted guard outcome error = %v", err)
	}
	if err := leader.runtime.CancelLeaderTransfer(guard); err != nil {
		t.Fatal(err)
	}
	if _, _, err := leader.runtime.LeaderTransferOutcomeFor(guard); !errors.Is(err, ErrLeaderTransferGuard) {
		t.Fatalf("canceled guard outcome error = %v", err)
	}
}

// A MsgTimeoutNow delivered after the bound aborted its transfer still starts
// the target's election, as in RawNode. The group must converge on one leader
// without waiting out a read-authority promise or a second election timeout.
func TestLeaderTransferLateTimeoutNowAfterAbort(t *testing.T) {
	cluster, leader := newTransferCluster(t, 44, false)
	target := cluster.members[1]
	if target == leader {
		target = cluster.members[2]
	}
	before := cluster.status(leader)
	cluster.holdTimeoutNow = true
	guard := admitTransfer(t, cluster, leader, target)
	if outcome := stepUntilSettled(t, cluster, leader, guard); outcome.Result != LeaderTransferNotEffective {
		t.Fatalf("held TimeoutNow outcome=%+v", outcome)
	}
	cluster.deliverHeldTimeoutNow(target)
	cluster.requireLeaderAfter(before, nil)
}

// The same late MsgTimeoutNow with read authority on, while reads keep asking
// the old leader for authority rounds. A round granted after the abort would
// make the voters refuse the stranded candidate's votes once its higher term
// deposed the old leader, leaving the group leaderless until those promises
// lapsed. The old leader starts no round for an election timeout after an
// ineffective transfer, so the late election completes.
func TestLeaderTransferLateTimeoutNowWithReadAuthority(t *testing.T) {
	cluster, leader := newTransferCluster(t, 49, true)
	target := cluster.members[1]
	if target == leader {
		target = cluster.members[2]
	}
	if err := cluster.proposeOne(leader); err != nil {
		t.Fatalf("propose before transfer: %v", err)
	}
	cluster.settle(leader)
	cluster.grantRound(leader)
	before := cluster.status(leader)
	guard, err := leader.runtime.PrepareLeaderTransfer(target.id)
	if err != nil {
		t.Fatal(err)
	}
	cluster.holdTimeoutNow = true
	cluster.admitWhenReady(leader, guard)
	if outcome := stepUntilSettled(t, cluster, leader, guard); outcome.Result != LeaderTransferNotEffective {
		t.Fatalf("held TimeoutNow outcome=%+v", outcome)
	}
	if err := leader.runtime.StartReadAuthorityRound(); !errors.Is(err, ErrAuthorityTransferPending) {
		t.Fatalf("round right after an ineffective transfer = %v, want ErrAuthorityTransferPending", err)
	}
	cluster.deliverHeldTimeoutNow(target)
	cluster.requireLeaderAfter(before, func() {
		if current := cluster.leader(); current != nil {
			_ = current.runtime.StartReadAuthorityRound()
		}
	})
}

func (c *transferCluster) deliverHeldTimeoutNow(target *liveMember) {
	c.t.Helper()
	if len(c.held) != 1 {
		c.t.Fatalf("held %d TimeoutNow messages", len(c.held))
	}
	c.holdTimeoutNow = false
	target.inbox = append(target.inbox, c.held...)
	c.held = nil
}

// requireLeaderAfter steps, calling each before every step when set, until a
// leader of a term above before's is known, and requires that within one
// election timeout.
func (c *transferCluster) requireLeaderAfter(before RuntimeStatus, each func()) {
	c.t.Helper()
	ticks := 0
	for ; ticks < 2*raftmodel.ElectionTick; ticks++ {
		if each != nil {
			each()
		}
		c.step()
		if current := c.leader(); current != nil && c.status(current).Term > before.Term {
			break
		}
	}
	current := c.leader()
	if current == nil || ticks > raftmodel.ElectionTick {
		c.t.Fatalf("late TimeoutNow left the group leaderless for %d ticks (gated %d)", ticks, c.gated)
	}
	c.t.Logf("late TimeoutNow: leader %d at term %d after %d ticks", current.id, c.status(current).Term, ticks)
}

// After a completed transfer the old leader keeps holding proposals until it
// learns the new leader, so they are answered with that leader named; when it
// does not hear from the new leader the hold ends at the same tick bound.
func TestLeaderTransferHoldsUntilNewLeaderKnown(t *testing.T) {
	cluster, leader := newTransferCluster(t, 45, false)
	target := cluster.members[1]
	if target == leader {
		target = cluster.members[2]
	}
	cluster.noLeadershipTo = leader.id
	guard := admitTransfer(t, cluster, leader, target)
	if outcome := stepUntilSettled(t, cluster, leader, guard); outcome.Result != LeaderTransferCompleted {
		t.Fatalf("transfer outcome=%+v", outcome)
	}
	if status := cluster.status(leader); status.LeaderID != 0 || !leader.runtime.LeaderTransferHoldsProposals() {
		t.Fatalf("old leader without a known leader: status=%+v holds=%t",
			status, leader.runtime.LeaderTransferHoldsProposals())
	}
	ticks := 0
	for leader.runtime.LeaderTransferHoldsProposals() && ticks <= LeaderTransferAbortTicks {
		cluster.step()
		ticks++
	}
	// The tick that delivered the transferee's vote request may already count.
	if ticks == 0 || ticks > LeaderTransferAbortTicks || leader.runtime.LeaderTransferHoldsProposals() {
		t.Fatalf("handoff hold ended after %d ticks, bound %d", ticks, LeaderTransferAbortTicks)
	}

	cluster, leader = newTransferCluster(t, 46, false)
	target = cluster.members[1]
	if target == leader {
		target = cluster.members[2]
	}
	cluster.noLeadershipTo = leader.id
	guard = admitTransfer(t, cluster, leader, target)
	stepUntilSettled(t, cluster, leader, guard)
	cluster.noLeadershipTo = 0
	for range LeaderTransferAbortTicks {
		if cluster.status(leader).LeaderID == target.id {
			break
		}
		if !leader.runtime.LeaderTransferHoldsProposals() {
			t.Fatalf("hold ended before the new leader was known: %+v", cluster.status(leader))
		}
		cluster.step()
	}
	// The next heartbeat names the new leader; the hold ends there, before its
	// tick bound.
	if status := cluster.status(leader); status.LeaderID != target.id ||
		leader.runtime.LeaderTransferHoldsProposals() ||
		leader.runtime.leaderTransferHandoff.ticks >= LeaderTransferAbortTicks {
		t.Fatalf("old leader that learned the new leader: status=%+v holds=%t handoff=%+v",
			status, leader.runtime.LeaderTransferHoldsProposals(), leader.runtime.leaderTransferHandoff)
	}
}

// A transfer canceled before admission (its caller's deadline passed while a
// promise held it back) must not restart that wait for the caller's retry. At
// the production ratios a promise lasts 5 s and the proof can take a
// quarantine of about 6.1 s, longer than the 5 s membership attempt, and the
// retry comes one controller interval and one pass after the deadline. Reads
// ask for authority throughout. The leader starts no round between the cancel
// and the retry, so the retry is admitted as soon as it is prepared. A
// proposal lands just before the deadline, so the last readiness answer is a
// Ready window, not the promise.
func TestLeaderTransferCanceledProofHoldsRounds(t *testing.T) {
	const (
		promise = 5 * time.Second
		attempt = 5 * time.Second
		pass    = time.Second + 10*transferTickInterval
	)
	cluster, leader := newTransferClusterWithGrant(t, 50, promise)
	target := cluster.members[1]
	if target == leader {
		target = cluster.members[2]
	}
	if err := cluster.proposeOne(leader); err != nil {
		t.Fatalf("propose before transfer: %v", err)
	}
	cluster.settle(leader)
	cluster.grantRound(leader)
	quarantine, err := cluster.policy.QuarantineDuration()
	if err != nil {
		t.Fatal(err)
	}
	guard, err := leader.runtime.PrepareLeaderTransfer(target.id)
	if err != nil {
		t.Fatal(err)
	}
	deadline := cluster.clock.now + attempt
	refused := 0
	for poll := 0; cluster.clock.now < deadline; poll++ {
		_ = leader.runtime.EnsureReadAuthorityRound()
		cluster.drainMember(leader)
		switch err := leader.runtime.CheckLeaderTransferReady(guard); {
		case err == nil:
			t.Fatalf("transfer ready %v after the grant, before the promises lapsed", cluster.clock.now)
		case errors.Is(err, ErrAuthorityElectionBlocked), errors.Is(err, ErrLeaderTransferTargetUnproven):
			refused++
		}
		if poll%int(transferTickInterval/time.Millisecond) == 0 {
			now := cluster.clock.now
			cluster.step()
			cluster.clock.now = now
		}
		cluster.clock.now += time.Millisecond
	}
	if refused == 0 {
		t.Fatal("read authority never held the transfer back")
	}
	if err := cluster.proposeOne(leader); err != nil {
		t.Fatalf("propose before the deadline: %v", err)
	}
	if err := leader.runtime.CheckLeaderTransferReady(guard); err == nil ||
		errors.Is(err, ErrAuthorityElectionBlocked) || errors.Is(err, ErrLeaderTransferTargetUnproven) {
		t.Fatalf("readiness with a proposal in flight = %v, want a Ready-window refusal", err)
	}
	if err := leader.runtime.CancelLeaderTransfer(guard); err != nil {
		t.Fatal(err)
	}
	retryAt := cluster.clock.now + pass
	for cluster.clock.now < retryAt {
		if err := leader.runtime.EnsureReadAuthorityRound(); !errors.Is(err, ErrAuthorityTransferPending) {
			t.Fatalf("round %v after a canceled transfer = %v, want ErrAuthorityTransferPending",
				cluster.clock.now-deadline, err)
		}
		cluster.step()
	}
	retry, err := leader.runtime.PrepareLeaderTransfer(target.id)
	if err != nil {
		t.Fatal(err)
	}
	before := cluster.status(leader)
	prepared := cluster.clock.now
	admitted := cluster.admitWhenReady(leader, retry)
	if wait := cluster.clock.now - prepared; wait > transferTickInterval {
		t.Fatalf("retry waited %v for admission (quarantine %v)", wait, quarantine)
	}
	cluster.requireTransferEffect(leader, target, before, admitted)
	if err := cluster.leader().runtime.StartReadAuthorityRound(); errors.Is(err, ErrAuthorityTransferPending) {
		t.Fatalf("new leader's round = %v", err)
	}
}

// The per-term evidence is bounded. When every slot is taken, a member the
// configuration no longer names gives its slot to a new one; members still
// named keep theirs.
func TestLeaderTransferEvidenceReusesRemovedMemberSlots(t *testing.T) {
	var evidence transferEvidence
	conf := &pb.ConfState{}
	for member := uint64(1); member <= transferEvidenceVoters; member++ {
		voter := evidence.voter(member, 7, true, conf)
		if voter == nil {
			t.Fatalf("member %d got no slot", member)
		}
		voter.heard, voter.heardAt = true, time.Duration(member)
		conf.Voters = append(conf.Voters, member)
	}
	if voter := evidence.voter(100, 7, true, conf); voter != nil {
		t.Fatalf("full evidence of named members gave member 100 a slot: %+v", voter)
	}
	// Member 3 left the configuration; member 100 joined.
	conf.Voters = []uint64{1, 2, 4, 5, 6, 7, 8, 100}
	voter := evidence.voter(100, 7, true, conf)
	if voter == nil || voter.member != 100 || voter.heard {
		t.Fatalf("member 100 slot = %+v", voter)
	}
	if evidence.voter(3, 7, false, conf) != nil {
		t.Fatal("removed member 3 kept its evidence")
	}
	for _, member := range []uint64{1, 2, 4, 5, 6, 7, 8} {
		kept := evidence.voter(member, 7, false, conf)
		if kept == nil || !kept.heard || kept.heardAt != time.Duration(member) {
			t.Fatalf("member %d evidence = %+v", member, kept)
		}
	}
	// A new term starts empty.
	if evidence.voter(1, 8, false, conf) != nil || evidence.count != 0 {
		t.Fatalf("term change kept evidence: %+v", evidence)
	}
}

// With four voters, as during a move after the target's promotion, electing
// the target needs three votes: this leader, the target and one more voter
// proven to hold no promise.
func TestLeaderTransferQuorumOfFourVoters(t *testing.T) {
	const quarantine = 10 * time.Second
	runtime := &Runtime{identity: RuntimeIdentity{MemberID: 1}}
	evidence := &runtime.transferEvidence
	for _, member := range []uint64{2, 3, 4} {
		voter := evidence.voter(member, 9, true, nil)
		voter.heard, voter.heardAt = true, time.Duration(member)*time.Second
	}
	voters := []uint64{1, 2, 3, 4}
	// At 12 s only member 2 (heard at 2 s) is proven.
	if runtime.transferQuorumElectable(voters, 2, 12*time.Second, quarantine) {
		t.Fatal("quorum proven with only the leader and the target")
	}
	// At 13 s member 3 is proven as well.
	if !runtime.transferQuorumElectable(voters, 2, 13*time.Second, quarantine) {
		t.Fatal("quorum not proven with the leader, the target and member 3")
	}
	// An unanswered request keeps member 3 unproven one quarantine longer.
	voter := evidence.voter(3, 9, false, nil)
	voter.requestNonce, voter.requestAt = 7, 4*time.Second
	if runtime.transferQuorumElectable(voters, 2, 13*time.Second, quarantine) {
		t.Fatal("quorum proven while member 3 may hold an unanswered request's promise")
	}
	if !runtime.transferQuorumElectable(voters, 2, 14*time.Second, quarantine) {
		t.Fatal("quorum not proven once member 4 is")
	}
}
