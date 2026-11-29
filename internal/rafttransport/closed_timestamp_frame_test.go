package rafttransport

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
)

func closedTimestampTestMessage() raftmember.ClosedTimestampMessage {
	return raftmember.ClosedTimestampMessage{
		Term: 7, ClosedTS: hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 3}, MinimumApplied: 42,
	}
}

func closedTimestampTestFrame(t testing.TB, sender *StaticRegistry, group raftmember.GroupKey, from, to uint64) []byte {
	t.Helper()
	frame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to, ClosedTimestamp: closedTimestampTestMessage(),
	})
	if err != nil {
		t.Fatalf("EncodeOutbound closed timestamp: %v", err)
	}
	return frame
}

// closedTimestampLearnerRegistries returns a voter sender (member 12 on node 2)
// and a learner receiver (member 13 on node 3) in one three-member group.
func closedTimestampLearnerRegistries(t testing.TB, group raftmember.GroupKey) (voter, learner *StaticRegistry) {
	t.Helper()
	members := []Member{
		{Group: group, ReplicaSetVersion: 1, MemberID: 11, Node: testNode(1), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 12, Node: testNode(2), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 13, Node: testNode(3), Role: MemberLearner},
	}
	limits := Limits{MaxGroups: 1, MaxMembers: 3}
	voter, err := NewStaticRegistry(testNode(2), members, limits)
	if err != nil {
		t.Fatal(err)
	}
	learner, err = NewStaticRegistry(testNode(3), members, limits)
	if err != nil {
		t.Fatal(err)
	}
	return voter, learner
}

func TestClosedTimestampFrameRoundTrip(t *testing.T) {
	group := testGroup(121)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	message := closedTimestampTestMessage()
	outbound := raftmember.OutboundMessage{Group: group, From: from, To: to, ClosedTimestamp: message}
	frame, destination, err := sender.EncodeOutbound(nil, outbound)
	if err != nil {
		t.Fatal(err)
	}
	if destination != receiver.LocalNode() || len(frame) != FrameHeaderBytes+ClosedTimestampPayloadBytes {
		t.Fatalf("destination=%x bytes=%d", destination, len(frame))
	}
	again, _, err := sender.EncodeOutbound(nil, outbound)
	if err != nil || !bytes.Equal(again, frame) {
		t.Fatalf("closed-timestamp encoding is not deterministic: %v", err)
	}
	inbound, err := receiver.DecodeInbound(testPeerIdentity(receiver, sender.LocalNode()), frame)
	if err != nil {
		t.Fatal(err)
	}
	if inbound.Group != group || inbound.From != from || inbound.Message != nil || inbound.Authority != nil ||
		inbound.ClosedTimestamp != message {
		t.Fatalf("inbound = %+v, want closed timestamp %+v", inbound, message)
	}

	// A learner may receive (and serve stale reads from) a watermark.
	voter, learner := closedTimestampLearnerRegistries(t, group)
	frame, destination, err = voter.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: 12, To: 13, ClosedTimestamp: message,
	})
	if err != nil || destination != learner.LocalNode() {
		t.Fatalf("voter->learner encode: %v", err)
	}
	if inbound, err := learner.DecodeInbound(testPeerIdentity(learner, voter.LocalNode()), frame); err != nil ||
		inbound.ClosedTimestamp != message {
		t.Fatalf("learner decode = (%+v, %v)", inbound, err)
	}
}

func TestClosedTimestampFrameEncodeRejectsInvalidMessages(t *testing.T) {
	group := testGroup(122)
	sender, _, from, to := frameTestRegistries(t, 3, group)
	valid := closedTimestampTestMessage()
	cases := []struct {
		name     string
		outbound raftmember.OutboundMessage
		want     error
	}{
		{name: "zero applied", outbound: raftmember.OutboundMessage{Group: group, From: from, To: to,
			ClosedTimestamp: raftmember.ClosedTimestampMessage{Term: 1, ClosedTS: valid.ClosedTS}}, want: ErrInvalidFrame},
		{name: "empty timestamp", outbound: raftmember.OutboundMessage{Group: group, From: from, To: to,
			ClosedTimestamp: raftmember.ClosedTimestampMessage{Term: 1, MinimumApplied: 1}}, want: ErrInvalidFrame},
		{name: "negative logical", outbound: raftmember.OutboundMessage{Group: group, From: from, To: to,
			ClosedTimestamp: raftmember.ClosedTimestampMessage{Term: 1, ClosedTS: hlc.Timestamp{WallTime: 1, Logical: -1}, MinimumApplied: 1}},
			want: ErrInvalidFrame},
		{name: "mixed payload", outbound: raftmember.OutboundMessage{Group: group, From: from, To: to,
			Message: frameTestMessage(pb.MsgHeartbeat, from, to), ClosedTimestamp: valid}, want: ErrInvalidFrame},
		{name: "unknown destination", outbound: raftmember.OutboundMessage{Group: group, From: from, To: 99,
			ClosedTimestamp: valid}, want: ErrUnauthorized},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if _, _, err := sender.EncodeOutbound(nil, test.outbound); !errors.Is(err, test.want) {
				t.Fatalf("EncodeOutbound err=%v, want %v", err, test.want)
			}
		})
	}
	_, learner := closedTimestampLearnerRegistries(t, group)
	if _, _, err := learner.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: 13, To: 12, ClosedTimestamp: valid,
	}); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("learner-originated closed timestamp err=%v, want ErrUnauthorized", err)
	}
}

func TestClosedTimestampFrameDecodeRejectsEveryMalformedVariant(t *testing.T) {
	group := testGroup(123)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	frame := closedTimestampTestFrame(t, sender, group, from, to)
	identity := testPeerIdentity(receiver, sender.LocalNode())
	payload := func(mutate func([]byte)) []byte {
		damaged := bytes.Clone(frame)
		mutate(damaged[FrameHeaderBytes:])
		return damaged
	}
	cases := []struct {
		name  string
		frame []byte
		want  error
	}{
		{name: "reserved nonzero", frame: payload(func(p []byte) { p[107] = 1 }), want: ErrInvalidFrame},
		{name: "zero term", frame: payload(func(p []byte) { clear(p[76:84]) }), want: ErrInvalidFrame},
		{name: "empty timestamp", frame: payload(func(p []byte) { clear(p[84:96]) }), want: ErrInvalidFrame},
		{name: "negative wall", frame: payload(func(p []byte) { p[84] = 0x80 }), want: ErrInvalidFrame},
		{name: "negative logical", frame: payload(func(p []byte) { p[92] = 0x80 }), want: ErrInvalidFrame},
		{name: "zero applied", frame: payload(func(p []byte) { clear(p[96:104]) }), want: ErrInvalidFrame},
		{name: "magic", frame: payload(func(p []byte) { p[0] ^= 1 }), want: ErrInvalidFrame},
		{name: "payload group", frame: payload(func(p []byte) { p[4+56] ^= 1 }), want: ErrInvalidFrame},
		{name: "header flags", frame: func() []byte {
			damaged := bytes.Clone(frame)
			damaged[7] = 1
			return damaged
		}(), want: ErrUnsupportedFrame},
		{name: "short payload", frame: func() []byte {
			damaged := bytes.Clone(frame[:len(frame)-1])
			binary.BigEndian.PutUint32(damaged[96:100], ClosedTimestampPayloadBytes-1)
			return damaged
		}(), want: ErrInvalidFrame},
		{name: "long payload", frame: func() []byte {
			damaged := append(bytes.Clone(frame), 0)
			binary.BigEndian.PutUint32(damaged[96:100], ClosedTimestampPayloadBytes+1)
			return damaged
		}(), want: ErrInvalidFrame},
		{name: "truncated", frame: frame[:len(frame)-1], want: ErrInvalidFrame},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if _, err := receiver.DecodeInbound(identity, test.frame); !errors.Is(err, test.want) {
				t.Fatalf("DecodeInbound err=%v, want %v", err, test.want)
			}
		})
	}
	// The authenticated peer must be the registered source node.
	if _, err := receiver.DecodeInbound(testPeerIdentity(receiver, testNode(2)), frame); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("spoofed peer decode err=%v, want ErrUnauthorized", err)
	}
}

// TestClosedTimestampFrameDecodeToleratesTransientRoleViews proves decode
// never closes a peer stream over committed-role disagreement: a receiver
// that still sees the sender as a learner (it missed a promotion), or itself
// as merely enrolled (it has not applied its own AddLearner), decodes the
// frame, and the owner's leader-of-term check decides. A decode error here
// would tear down the stream carrying that member's catch-up appends.
func TestClosedTimestampFrameDecodeToleratesTransientRoleViews(t *testing.T) {
	group := testGroup(125)
	voter, learner := closedTimestampLearnerRegistries(t, group)
	// Sender seen as a learner by the receiver.
	forged := closedTimestampTestFrame(t, voter, group, 12, 13)
	binary.BigEndian.PutUint64(forged[80:88], 13)
	binary.BigEndian.PutUint64(forged[88:96], 12)
	if inbound, err := voter.DecodeInbound(testPeerIdentity(voter, learner.LocalNode()), forged); err != nil ||
		inbound.From != 13 || !inbound.ClosedTimestamp.Present() {
		t.Fatalf("learner-viewed sender decode = (%+v, %v), want admitted for the owner to judge", inbound, err)
	}

	// Receiver that still sees itself as enrolled while the leader already
	// counts it a learner.
	leaderView := []Member{
		{Group: group, ReplicaSetVersion: 1, MemberID: 11, Node: testNode(1), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 12, Node: testNode(2), Role: MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 14, Node: testNode(4), Role: MemberLearner},
	}
	targetView := slices.Clone(leaderView)
	targetView[2].Role = MemberEnrolled
	limits := Limits{MaxGroups: 1, MaxMembers: 3}
	sender, err := NewStaticRegistry(testNode(2), leaderView, limits)
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewStaticRegistry(testNode(4), targetView, limits)
	if err != nil {
		t.Fatal(err)
	}
	frame := closedTimestampTestFrame(t, sender, group, 12, 14)
	if inbound, err := target.DecodeInbound(testPeerIdentity(target, sender.LocalNode()), frame); err != nil ||
		inbound.From != 12 || inbound.ClosedTimestamp != closedTimestampTestMessage() {
		t.Fatalf("enrolled-target decode = (%+v, %v), want admitted", inbound, err)
	}
}

func TestClosedTimestampFrameEncodeDecodeAllocateNothing(t *testing.T) {
	group := testGroup(124)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	outbound := raftmember.OutboundMessage{Group: group, From: from, To: to, ClosedTimestamp: closedTimestampTestMessage()}
	buffer := make([]byte, 0, FrameHeaderBytes+ClosedTimestampPayloadBytes)
	identity := testPeerIdentity(receiver, sender.LocalNode())
	frame := closedTimestampTestFrame(t, sender, group, from, to)
	if got := testing.AllocsPerRun(1000, func() {
		var err error
		allocationFrameSink, _, err = sender.EncodeOutbound(buffer[:0], outbound)
		if err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("closed-timestamp encode allocations = %v, want 0", got)
	}
	if got := testing.AllocsPerRun(1000, func() {
		var err error
		allocationInboundSink, err = receiver.DecodeInbound(identity, frame)
		if err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("closed-timestamp decode allocations = %v, want 0", got)
	}
}
