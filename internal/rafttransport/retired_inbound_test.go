package rafttransport

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
)

// TestDecodeDropsHeartbeatResponseFromRemovedMember covers a removed member
// that has not applied its own removal yet and still answers, or probes, its
// old leader with a heartbeat response. The leader's receiver marks that frame
// droppable instead of failing the node-pair stream; any other message from
// the removed member stays a stream fault.
func TestDecodeDropsHeartbeatResponseFromRemovedMember(t *testing.T) {
	group := testGroup(31)
	members := []Member{
		{Group: group, ReplicaSetVersion: 5, MemberID: 1, Node: testNode(1), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 5, MemberID: 2, Node: testNode(2), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 5, MemberID: 3, Node: testNode(3), Role: MemberEnrolled},
		{Group: group, ReplicaSetVersion: 5, MemberID: 4, Node: testNode(4), Role: MemberVoter},
	}
	limits := Limits{MaxGroups: 1, MaxMembers: 4}
	sender, err := NewStaticRegistry(testNode(1), members, limits)
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := NewStaticRegistry(testNode(2), members, limits)
	if err != nil {
		t.Fatal(err)
	}
	for _, registry := range []*StaticRegistry{sender, receiver} {
		if err := registry.InstallTransitionGrant(authorityTestGrant(group)); err != nil {
			t.Fatal(err)
		}
	}
	encode := func(kind pb.MessageType) []byte {
		t.Helper()
		message := frameTestMessage(kind, 1, 2)
		message.Context = nil
		frame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
			Group: group, From: 1, To: 2, Message: message,
		})
		if err != nil {
			t.Fatalf("encode %s: %v", kind, err)
		}
		return frame
	}
	heartbeatResp := encode(pb.MsgHeartbeatResp)
	appResp := encode(pb.MsgAppResp)
	for _, change := range []struct {
		version uint64
		conf    *pb.ConfState
	}{
		{6, &pb.ConfState{Voters: []uint64{1, 2, 4}, Learners: []uint64{3}}},
		{7, &pb.ConfState{Voters: []uint64{1, 2, 3, 4}}},
		{8, &pb.ConfState{Voters: []uint64{2, 3, 4}}},
	} {
		if err := receiver.PublishCommittedAuthority(group, change.version, change.conf); err != nil {
			t.Fatal(err)
		}
	}
	identity := testPeerIdentity(receiver, sender.LocalNode())
	if _, err := receiver.DecodeInbound(identity, heartbeatResp); !errors.Is(err, ErrRetiredSourceResponse) ||
		!errors.Is(err, ErrUnauthorized) {
		t.Fatalf("heartbeat response from removed member: %v, want droppable ErrRetiredSourceResponse", err)
	}
	if _, err := receiver.DecodeInbound(identity, appResp); err == nil || errors.Is(err, ErrRetiredSourceResponse) {
		t.Fatalf("append response from removed member: %v, want a stream fault", err)
	}
}
