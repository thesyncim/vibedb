package multiraft

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
)

// BenchmarkHostOutboundMarkedHeartbeat measures the Host taking one leader
// heartbeat from a Ready while it offers a quiescence marker: the message is
// detached and the offer stamped beside it, then the item is popped.
func BenchmarkHostOutboundMarkedHeartbeat(b *testing.B) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		b.Fatal(err)
	}
	defer host.Close()
	member := newCaughtUpFakeLeader(1, 7, 1, 2)
	if err := host.addRuntime(member); err != nil {
		b.Fatal(err)
	}
	group, err := host.lookup(member.identity.Group)
	if err != nil {
		b.Fatal(err)
	}
	group.agreement.offer = raftmember.QuiescenceMarker{Term: 2, Commit: 7, Leader: 1, Incarnation: 9, Epoch: 1}
	from, to, term, commit := uint64(1), uint64(2), uint64(2), uint64(7)
	heartbeat := &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: &from, To: &to, Term: &term, Commit: &commit}
	outbound := raftmember.OutboundMessage{Group: group.key, From: 1, To: 2, Message: heartbeat}
	b.ReportAllocs()
	for b.Loop() {
		if err := host.enqueueOutbound(group, outbound); err != nil {
			b.Fatal(err)
		}
		popped, ok := host.PopOutbound()
		if !ok || popped.Message == nil || popped.Quiescence != group.agreement.offer {
			b.Fatal("the offer was not stamped beside the heartbeat")
		}
		if popped.HeartbeatSlot != nil {
			popped.HeartbeatSlot.Release()
		}
	}
}

// TestHostStampingMarkerAllocatesNothing checks that stamping the offer beside
// a heartbeat adds no allocation to detaching the message itself.
func TestHostStampingMarkerAllocatesNothing(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	member := newCaughtUpFakeLeader(1, 7, 1, 2)
	if err := host.addRuntime(member); err != nil {
		t.Fatal(err)
	}
	group, err := host.lookup(member.identity.Group)
	if err != nil {
		t.Fatal(err)
	}
	from, to, term, commit := uint64(1), uint64(2), uint64(2), uint64(7)
	heartbeat := &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: &from, To: &to, Term: &term, Commit: &commit}
	outbound := raftmember.OutboundMessage{Group: group.key, From: 1, To: 2, Message: heartbeat}
	allocs := func() float64 {
		return testing.AllocsPerRun(1000, func() {
			if err := host.enqueueOutbound(group, outbound); err != nil {
				panic(err)
			}
			popped, _ := host.PopOutbound()
			if popped.HeartbeatSlot != nil {
				popped.HeartbeatSlot.Release()
			}
		})
	}
	plain := allocs()
	group.agreement.offer = raftmember.QuiescenceMarker{Term: 2, Commit: 7, Leader: 1, Incarnation: 9, Epoch: 1}
	if marked := allocs(); marked != plain || marked != 0 {
		t.Fatalf("marked heartbeat allocations = %v, plain = %v; the stamp must add 0", marked, plain)
	}
}
