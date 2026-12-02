package rafttransport

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
)

func FuzzDecodeInbound(f *testing.F) {
	group := testGroup(31)
	sender, receiver, from, to := frameTestRegistries(f, 2, group)
	for _, messageType := range []pb.MessageType{
		pb.MsgApp,
		pb.MsgAppResp,
		pb.MsgVote,
		pb.MsgVoteResp,
		pb.MsgHeartbeat,
		pb.MsgHeartbeatResp,
		pb.MsgPreVote,
		pb.MsgPreVoteResp,
		pb.MsgTimeoutNow,
	} {
		message := frameTestMessage(messageType, from, to)
		if messageType == pb.MsgTimeoutNow {
			message = frameTimeoutNow(from, to, 5)
		}
		f.Add(frameTestEncode(f, sender, group, message))
	}
	f.Add([]byte(nil))
	f.Add([]byte("VDRF"))
	f.Add(wireBytes(nil, 14, []byte{0x80}))
	closed := closedTimestampTestFrame(f, sender, group, from, to)
	f.Add(closed)
	for _, offset := range []int{6, FrameHeaderBytes, FrameHeaderBytes + 4, FrameHeaderBytes + 76,
		FrameHeaderBytes + 84, FrameHeaderBytes + 96, FrameHeaderBytes + 104} {
		damaged := bytes.Clone(closed)
		damaged[offset] ^= 0xff
		f.Add(damaged)
	}
	f.Add(closed[:len(closed)-1])
	marked, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to,
		Message: quiescenceTestHeartbeat(pb.MsgHeartbeat, from, to), Quiescence: markerPtr(quiescenceTestMarker(from)),
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(marked)
	for _, offset := range []int{7, FrameHeaderBytes, FrameHeaderBytes + 16, FrameHeaderBytes + 31} {
		damaged := bytes.Clone(marked)
		damaged[offset] ^= 0xff
		f.Add(damaged)
	}
	ping, err := AppendPing(nil, 0x55)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(ping)
	f.Add(ping[:len(ping)-1])

	f.Fuzz(func(t *testing.T, frame []byte) {
		inbound, err := receiver.DecodeInbound(testPeerIdentity(receiver, sender.LocalNode()), frame)
		if err != nil {
			return
		}
		if inbound.Ping != 0 {
			canonical, err := AppendPing(nil, inbound.Ping)
			if err != nil || inbound.Message != nil || inbound.Group != (raftmember.GroupKey{}) ||
				!bytes.Equal(canonical, frame) {
				t.Fatalf("accepted ping is not the unique canonical encoding: %+v %v", inbound, err)
			}
			return
		}
		if inbound.ClosedTimestamp.Present() {
			if inbound.Group != group || inbound.From != from || inbound.Message != nil ||
				inbound.Authority != nil || !inbound.ClosedTimestamp.Valid() {
				t.Fatalf("decoder admitted unexpected closed timestamp: %+v", inbound)
			}
			reencoded, destination, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
				Group: inbound.Group, From: inbound.From, To: to, ClosedTimestamp: inbound.ClosedTimestamp,
			})
			if err != nil || destination != receiver.LocalNode() || !bytes.Equal(reencoded, frame) {
				t.Fatalf("accepted closed-timestamp frame is not the unique canonical encoding: %v", err)
			}
			return
		}
		if inbound.Group != group || inbound.Message == nil ||
			inbound.Message.GetFrom() != from || inbound.Message.GetTo() != to {
			t.Fatalf("decoder admitted unexpected route: group=%+v message=%v", inbound.Group, inbound.Message)
		}
		reencoded, destination, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
			Group:      inbound.Group,
			From:       inbound.Message.GetFrom(),
			To:         inbound.Message.GetTo(),
			Message:    inbound.Message,
			Quiescence: inbound.Quiescence,
		})
		if err != nil {
			t.Fatalf("accepted frame cannot be re-encoded: %v", err)
		}
		if destination != receiver.LocalNode() || !bytes.Equal(reencoded, frame) {
			t.Fatalf("accepted frame is not the unique canonical encoding")
		}
	})
}

func FuzzPreflightOrdinaryPayload(f *testing.F) {
	for _, messageType := range []pb.MessageType{pb.MsgApp, pb.MsgHeartbeat, pb.MsgVote, pb.MsgTimeoutNow} {
		frame := frameTestMessage(messageType, 12, 11)
		if messageType == pb.MsgTimeoutNow {
			frame = frameTimeoutNow(12, 11, 5)
		}
		encoded := frameTestEncode(f, mustFuzzSender(f), testGroup(32), frame)
		f.Add(bytes.Clone(encoded[FrameHeaderBytes:]))
	}
	f.Add([]byte(nil))
	f.Add([]byte{0x80})
	f.Add(wireBytes(nil, 9, []byte{0x80}))
	f.Add(wireBytes(nil, 14, []byte{0x80}))

	f.Fuzz(func(t *testing.T, payload []byte) {
		_ = preflightOrdinaryPayload(payload)
	})
}

func mustFuzzSender(f *testing.F) *StaticRegistry {
	f.Helper()
	group := testGroup(32)
	members := []Member{
		{Group: group, ReplicaSetVersion: 1, MemberID: 11, Node: testNode(1), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 12, Node: testNode(2), Role: MemberVoter},
	}
	registry, err := NewStaticRegistry(testNode(2), members, Limits{MaxGroups: 1, MaxMembers: 2})
	if err != nil {
		f.Fatalf("sender registry: %v", err)
	}
	return registry
}
