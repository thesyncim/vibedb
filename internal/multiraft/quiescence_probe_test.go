package multiraft

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

// requireTermAndLeader checks that every host stays at term and that the
// hosts in led still follow leader. A cut-off follower may sit as a
// pre-candidate (no leader) without changing its term, exactly as it would
// on a group that never quiesced.
func (h *realQuiescenceHarness) requireTermAndLeader(term, leader uint64, led ...int) {
	h.t.Helper()
	for i, host := range h.hosts {
		st, err := host.Status(h.group)
		if err != nil {
			h.t.Fatal(err)
		}
		if st.Term != term {
			h.t.Fatalf("host %d term=%d, want %d", i, st.Term, term)
		}
	}
	for _, i := range led {
		st, _ := h.hosts[i].Status(h.group)
		if st.LeaderID != leader {
			h.t.Fatalf("host %d leader=%d, want %d", i, st.LeaderID, leader)
		}
	}
}

// TestThreeRealHostsLostProbeDoesNotDeposeQuiescedLeader covers a woken
// follower whose probe to its leader is lost. Its pre-vote then wakes the
// other quiesced follower, which must itself probe the leader before it can
// grant: the leader wakes, heartbeats that follower inside its lease, and the
// pre-vote is refused. Over twelve election bounds no term changes, matching
// a group that never quiesced: the cut-off follower stays a pre-candidate.
// Both the bidirectional cut and the one-way loss of the follower's messages
// to the leader are covered.
func TestThreeRealHostsLostProbeDoesNotDeposeQuiescedLeader(t *testing.T) {
	for _, tc := range []struct {
		name string
		drop func(from, to int, _ raftmember.OutboundMessage) bool
	}{
		{"bidirectional cut F1-L", func(from, to int, _ raftmember.OutboundMessage) bool {
			return (from == 1 && to == 0) || (from == 0 && to == 1)
		}},
		{"one-way F1 to L", func(from, to int, _ raftmember.OutboundMessage) bool {
			return from == 1 && to == 0
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
			h.settleQuiescent()
			status, err := h.hosts[0].Status(h.group)
			if err != nil {
				t.Fatal(err)
			}
			h.drop = tc.drop
			ledByLeader := func(_ raftmember.GroupKey, leader uint64, _ *pb.ConfState) bool {
				return leader == status.LeaderID
			}
			if woken := h.hosts[1].WakeQuiescentGroups(ledByLeader); woken != 1 {
				t.Fatalf("woke %d groups, want 1", woken)
			}
			for range 12 * raftmodel.ElectionTick {
				h.tickAll()
				h.requireTermAndLeader(status.Term, status.LeaderID, 0, 2)
			}
		})
	}
}

// TestThreeRealHostsLostProbeDeadLeaderStillElects is the dead-leader
// variant: the leader is really gone, the woken followers' probes go
// unanswered, and the survivors elect within the normal bound.
func TestThreeRealHostsLostProbeDeadLeaderStillElects(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	h.settleQuiescent()
	status, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	h.isolated[0] = true
	ledByLeader := func(_ raftmember.GroupKey, leader uint64, _ *pb.ConfState) bool {
		return leader == status.LeaderID
	}
	if woken := h.hosts[1].WakeQuiescentGroups(ledByLeader); woken != 1 {
		t.Fatalf("woke %d groups, want 1", woken)
	}
	h.awaitSurvivorLeader(status.Term, false, 1, 2)
}

// TestThreeRealHostsStuckLeaderLaneRecoversOnFollowerRefusalWake covers a
// leader whose node stays alive (its pings keep every node event quiet) while
// the group's lane on it makes no progress. Ticks alone never wake the
// quiesced followers. A follower that refuses a client request for the group
// wakes it once per quiescence entry; its probe goes unanswered, and the
// followers elect a new leader within the normal bound.
func TestThreeRealHostsStuckLeaderLaneRecoversOnFollowerRefusalWake(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	h.settleQuiescent()
	status, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	probes := 0
	h.drop = func(from, to int, outbound raftmember.OutboundMessage) bool {
		if from == 1 && to == 0 && outbound.Message.GetType() == pb.MsgHeartbeatResp {
			probes++
		}
		return from == 0 || to == 0
	}
	for range 12 * raftmodel.ElectionTick {
		h.tickAll()
	}
	h.requireTermAndLeader(status.Term, status.LeaderID, 1, 2)
	if !h.allQuiescent() {
		t.Fatal("a follower woke without any event")
	}

	woke, err := h.hosts[1].WakeIfQuiescent(h.group)
	if err != nil || !woke {
		t.Fatalf("first refusal wake = %v, %v; want a wake", woke, err)
	}
	if woke, err := h.hosts[1].WakeIfQuiescent(h.group); err != nil || woke {
		t.Fatalf("second refusal wake = %v, %v; want none in the same entry", woke, err)
	}
	h.drainAll()
	if probes != 1 {
		t.Fatalf("woken follower sent %d probes, want 1", probes)
	}
	h.awaitSurvivorLeader(status.Term, false, 1, 2)
}
