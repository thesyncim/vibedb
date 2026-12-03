package multiraft

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// TestHostDropsHeartbeatResponseFromNonMember covers a probe or late
// heartbeat response from a member the leader no longer tracks. The leader
// drops it without failing the lane, and keeps leading.
func TestHostDropsHeartbeatResponseFromNonMember(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	h.settleQuiescent()
	status, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	from, to, term := uint64(99), status.MemberID, status.Term
	stray := &pb.Message{Type: pb.MsgHeartbeatResp.Enum(), From: &from, To: &to, Term: &term}
	if err := h.hosts[0].AdoptMessage(h.group, stray); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, _, err := h.hosts[0].RunOne(); err != nil {
			t.Fatalf("RunOne after a non-member heartbeat response: %v", err)
		}
	}
	h.drainAll()
	if st, _ := h.hosts[0].Status(h.group); st.RaftState != raft.StateLeader || st.Term != term {
		t.Fatalf("leader after the stray response = %+v", st)
	}
}

// TestHostWokenNonMemberDoesNotProbe covers a member that is no longer in
// its group's applied configuration: waking it sends no probe, because the
// leader no longer tracks it.
func TestHostWokenNonMemberDoesNotProbe(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	member := newCaughtUpFakeLeader(2, 7, 1, 3)
	if err := host.addRuntime(member); err != nil {
		t.Fatal(err)
	}
	group, err := host.lookup(member.identity.Group)
	if err != nil {
		t.Fatal(err)
	}
	agreed := raftmember.QuiescenceMarker{Term: 2, Commit: 7, Leader: 1, Incarnation: 5, Epoch: 1}
	host.probeLeader(group, agreed)
	if _, ok := host.PopOutbound(); ok {
		t.Fatal("a member outside the applied configuration probed its old leader")
	}
	member.publication.ConfState.Voters = append(member.publication.ConfState.Voters, 2)
	host.probeLeader(group, agreed)
	out, ok := host.PopOutbound()
	if !ok || out.Message.GetType() != pb.MsgHeartbeatResp || out.To != 1 || out.Quiescence.Present() {
		t.Fatalf("member's probe = %+v ok=%v, want one plain heartbeat response to the leader", out, ok)
	}
}
