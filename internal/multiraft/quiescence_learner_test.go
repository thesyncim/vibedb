package multiraft

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

// newRealQuiescenceLearnerHarness is the three-voter harness with a fourth,
// learner member on its own Host.
func newRealQuiescenceLearnerHarness(t *testing.T) *realQuiescenceHarness {
	t.Helper()
	return newRealQuiescenceLearnerHarnessIsolated(t, false)
}

// newRealQuiescenceLearnerHarnessIsolated optionally cuts the learner off
// before the first election, so it never receives an entry: a learner the
// group has added but not yet installed.
func newRealQuiescenceLearnerHarnessIsolated(t *testing.T, isolateLearner bool) *realQuiescenceHarness {
	t.Helper()
	identities := realTransferIdentities()
	voters := []uint64{identities[0].MemberID, identities[1].MemberID, identities[2].MemberID}
	learner := identities[3].MemberID
	h := &realQuiescenceHarness{
		t: t, voters: voters, isolated: make(map[int]bool),
		memberIndex: map[uint64]int{voters[0]: 0, voters[1]: 1, voters[2]: 2, learner: 3},
		limits:      testHostLimits(),
	}
	h.limits.IdleQuiescenceTicks = DefaultIdleQuiescenceTicks
	for index := range identities {
		runtime, base, _ := newRealTransferRuntimeWithLearners(t, identities[index], voters, []uint64{learner})
		host, err := NewHost(h.limits)
		if err != nil {
			t.Fatal(err)
		}
		if err := host.Add(runtime); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = host.Close() })
		h.hosts = append(h.hosts, host)
		if index == 0 {
			h.group, h.cmdIdentity = runtime.Identity().Group, base
		}
	}
	h.isolated[3] = isolateLearner
	if err := h.hosts[0].RequestCampaign(h.group); err != nil {
		t.Fatal(err)
	}
	h.drainAll()
	return h
}

// TestRealHostsLearnerProbesItsAgreedLeaderOnWake covers a learner as the
// probe sender. The group, learner included, quiesces; a node event wakes the
// learner, which sends its agreed leader one plain heartbeat response. The
// leader, which tracks the learner, steps it without failing, wakes, and the
// group re-agrees under the same term and leader.
func TestRealHostsLearnerProbesItsAgreedLeaderOnWake(t *testing.T) {
	h := newRealQuiescenceLearnerHarness(t)
	h.settleQuiescent()
	status, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	probes := 0
	h.drop = func(from, to int, outbound raftmember.OutboundMessage) bool {
		if from == 3 && to == 0 && outbound.Message.GetType() == pb.MsgHeartbeatResp && !outbound.Quiescence.Present() {
			probes++
		}
		return false
	}
	ledByLeader := func(_ raftmember.GroupKey, leader uint64, _ *pb.ConfState) bool {
		return leader == status.LeaderID
	}
	if woken := h.hosts[3].WakeQuiescentGroups(ledByLeader); woken != 1 {
		t.Fatalf("learner woke %d groups, want 1", woken)
	}
	h.drainAll()
	if probes != 1 {
		t.Fatalf("woken learner sent %d probes, want 1", probes)
	}
	if q, _ := h.hosts[0].IsIdleQuiescent(h.group); q {
		t.Fatal("leader stayed asleep after the learner's probe")
	}
	h.settleQuiescent()
	h.requireLed(status.Term, status.LeaderID)
}

// TestRealHostsUninstalledLearnerKeepsGroupAwake covers the state a snapshot
// install starts from. A learner must be in the applied configuration before
// its snapshot is cut (the installed artifact's ConfState names it), so an
// install always begins after a membership change that wakes the group, and
// while the learner holds nothing. The leader must not offer quiescence while
// that learner lags: the group stays awake, heartbeating, for as long as the
// learner is uninstalled. Once the learner catches up, the whole group,
// learner included, agrees.
func TestRealHostsUninstalledLearnerKeepsGroupAwake(t *testing.T) {
	h := newRealQuiescenceLearnerHarnessIsolated(t, true)
	status, err := h.hosts[0].Status(h.group)
	if err != nil || status.LeaderID != h.voters[0] {
		t.Fatalf("leader status = %+v, %v", status, err)
	}
	heartbeats := h.heartbeats
	for range 8 * raftmodel.ElectionTick {
		h.tickAll()
		for index := range 3 {
			if q, _ := h.hosts[index].IsIdleQuiescent(h.group); q {
				t.Fatalf("voter %d quiesced while the learner is uninstalled", index)
			}
		}
	}
	if h.heartbeats == heartbeats {
		t.Fatal("the leader stopped heartbeating while the learner is uninstalled")
	}
	h.isolated[3] = false
	h.settleQuiescent()
	h.requireLed(status.Term, status.LeaderID)
}
