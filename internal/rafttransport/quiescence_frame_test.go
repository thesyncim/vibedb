package rafttransport

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
)

func quiescenceTestHeartbeat(messageType pb.MessageType, from, to uint64) *pb.Message {
	return &pb.Message{
		Type: messageType.Enum(), From: frameU64(from), To: frameU64(to),
		Term: frameU64(5), Commit: frameU64(7),
	}
}

func quiescenceTestMarker(leader uint64) raftmember.QuiescenceMarker {
	return raftmember.QuiescenceMarker{Term: 5, Commit: 7, Leader: leader, Incarnation: 0x1122334455667788, Epoch: 3}
}

func TestQuiescenceMarkerFrameRoundTrip(t *testing.T) {
	group := testGroup(131)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())
	for _, test := range []struct {
		name    string
		message *pb.Message
		marker  raftmember.QuiescenceMarker
	}{
		{"offer", quiescenceTestHeartbeat(pb.MsgHeartbeat, from, to), quiescenceTestMarker(from)},
		{"echo", quiescenceTestHeartbeat(pb.MsgHeartbeatResp, from, to), quiescenceTestMarker(to)},
	} {
		t.Run(test.name, func(t *testing.T) {
			frame, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
				Group: group, From: from, To: to, Message: test.message, Quiescence: test.marker,
			})
			if err != nil {
				t.Fatal(err)
			}
			plain := frameTestEncode(t, sender, group, test.message)
			if len(frame) != len(plain)+raftmember.QuiescenceMarkerBytes || frame[7] != frameFlagQuiescence {
				t.Fatalf("marked frame %d bytes flags %d, plain %d", len(frame), frame[7], len(plain))
			}
			inbound, err := receiver.DecodeInbound(identity, frame)
			if err != nil {
				t.Fatal(err)
			}
			if inbound.Quiescence != test.marker || inbound.Message.GetType() != test.message.GetType() ||
				inbound.Node != sender.LocalNode() {
				t.Fatalf("inbound = %+v, want marker %+v", inbound, test.marker)
			}
			plainInbound, err := receiver.DecodeInbound(identity, plain)
			if err != nil || plainInbound.Quiescence.Present() {
				t.Fatalf("plain frame decoded marker %+v err=%v", plainInbound.Quiescence, err)
			}
		})
	}
}

func TestQuiescenceMarkerFrameRejectsMismatches(t *testing.T) {
	group := testGroup(132)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())
	readIndex := quiescenceTestHeartbeat(pb.MsgHeartbeat, from, to)
	readIndex.Context = []byte("read")
	wrongTerm := quiescenceTestMarker(from)
	wrongTerm.Term = 6
	zeroIncarnation := quiescenceTestMarker(from)
	zeroIncarnation.Incarnation = 0
	zeroEpoch := quiescenceTestMarker(from)
	zeroEpoch.Epoch = 0
	for _, test := range []struct {
		name    string
		message *pb.Message
		marker  raftmember.QuiescenceMarker
	}{
		{"append", frameTestMessage(pb.MsgApp, from, to), quiescenceTestMarker(from)},
		{"read-index heartbeat", readIndex, quiescenceTestMarker(from)},
		{"offer from non-leader", quiescenceTestHeartbeat(pb.MsgHeartbeat, from, to), quiescenceTestMarker(to)},
		{"echo to non-leader", quiescenceTestHeartbeat(pb.MsgHeartbeatResp, from, to), quiescenceTestMarker(from)},
		{"term differs", quiescenceTestHeartbeat(pb.MsgHeartbeat, from, to), wrongTerm},
		{"zero incarnation", quiescenceTestHeartbeat(pb.MsgHeartbeat, from, to), zeroIncarnation},
		{"zero epoch", quiescenceTestHeartbeat(pb.MsgHeartbeat, from, to), zeroEpoch},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
				Group: group, From: from, To: to, Message: test.message, Quiescence: test.marker,
			})
			if !errors.Is(err, ErrInvalidFrame) {
				t.Fatalf("encode err=%v, want ErrInvalidFrame", err)
			}
		})
	}

	valid, _, err := sender.EncodeOutbound(nil, raftmember.OutboundMessage{
		Group: group, From: from, To: to,
		Message: quiescenceTestHeartbeat(pb.MsgHeartbeat, from, to), Quiescence: quiescenceTestMarker(from),
	})
	if err != nil {
		t.Fatal(err)
	}
	damage := func(name string, mutate func([]byte)) {
		t.Run("decode "+name, func(t *testing.T) {
			frame := bytes.Clone(valid)
			mutate(frame)
			if _, err := receiver.DecodeInbound(identity, frame); err == nil {
				t.Fatal("damaged marked frame decoded")
			}
		})
	}
	damage("zero leader", func(frame []byte) { binary.BigEndian.PutUint64(frame[116:124], 0) })
	damage("zero epoch", func(frame []byte) { binary.BigEndian.PutUint64(frame[132:140], 0) })
	damage("leader differs from sender", func(frame []byte) { binary.BigEndian.PutUint64(frame[116:124], to) })
	damage("term differs", func(frame []byte) { binary.BigEndian.PutUint64(frame[100:108], 6) })
	damage("unknown flag", func(frame []byte) { frame[7] = 2 })
	damage("flag without marker", func(frame []byte) {
		frame[7] = 0
	})
	damage("flag on authority kind", func(frame []byte) { frame[6] = frameKindAuthority })
	damage("truncated marker", func(frame []byte) {
		copy(frame[FrameHeaderBytes:], frame[FrameHeaderBytes+8:])
	})
}

func TestPingFrameRoundTripAndRejects(t *testing.T) {
	group := testGroup(133)
	sender, receiver, _, _ := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())
	frame, err := AppendPing(nil, 0xabcdef)
	if err != nil {
		t.Fatal(err)
	}
	if len(frame) != FrameHeaderBytes+PingPayloadBytes {
		t.Fatalf("ping frame %d bytes", len(frame))
	}
	inbound, err := receiver.DecodeInbound(identity, frame)
	if err != nil {
		t.Fatal(err)
	}
	if inbound.Ping != 0xabcdef || inbound.Node != sender.LocalNode() || inbound.Message != nil ||
		inbound.Group != (raftmember.GroupKey{}) || inbound.From != 0 {
		t.Fatalf("ping inbound = %+v", inbound)
	}
	if _, err := AppendPing(nil, 0); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("zero incarnation ping err=%v", err)
	}
	for name, mutate := range map[string]func([]byte) []byte{
		"routing bytes":    func(f []byte) []byte { f[90] = 1; return f },
		"flags":            func(f []byte) []byte { f[7] = frameFlagQuiescence; return f },
		"zero incarnation": func(f []byte) []byte { clear(f[FrameHeaderBytes:]); return f },
		"long payload": func(f []byte) []byte {
			f = append(f, 0)
			binary.BigEndian.PutUint32(f[96:100], PingPayloadBytes+1)
			return f
		},
		"short payload": func(f []byte) []byte { return f[:len(f)-1] },
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := receiver.DecodeInbound(identity, mutate(bytes.Clone(frame))); err == nil {
				t.Fatal("damaged ping decoded")
			}
		})
	}
}

func TestQuiescenceAndPingFramesAllocateNothing(t *testing.T) {
	group := testGroup(134)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())
	outbound := raftmember.OutboundMessage{
		Group: group, From: from, To: to,
		Message: quiescenceTestHeartbeat(pb.MsgHeartbeat, from, to), Quiescence: quiescenceTestMarker(from),
	}
	buffer := make([]byte, 0, 512)
	if got := testing.AllocsPerRun(1000, func() {
		var err error
		allocationFrameSink, _, err = sender.EncodeOutbound(buffer[:0], outbound)
		if err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("marked heartbeat encode allocations = %v, want 0", got)
	}
	// Decoding a heartbeat allocates the detached protobuf message the Host
	// takes ownership of; the marker beside it must add nothing to that.
	marked, _, err := sender.EncodeOutbound(nil, outbound)
	if err != nil {
		t.Fatal(err)
	}
	plain := frameTestEncode(t, sender, group, outbound.Message)
	decodeAllocs := func(frame []byte) float64 {
		return testing.AllocsPerRun(1000, func() {
			var err error
			allocationInboundSink, err = receiver.DecodeInbound(identity, frame)
			if err != nil {
				panic(err)
			}
		})
	}
	if markedAllocs, plainAllocs := decodeAllocs(marked), decodeAllocs(plain); markedAllocs != plainAllocs {
		t.Fatalf("marked heartbeat decode allocations = %v, plain = %v; the marker must add 0", markedAllocs, plainAllocs)
	}
	ping, err := AppendPing(nil, 9)
	if err != nil {
		t.Fatal(err)
	}
	if got := testing.AllocsPerRun(1000, func() {
		var err error
		allocationFrameSink, err = AppendPing(buffer[:0], 9)
		if err != nil {
			panic(err)
		}
		allocationInboundSink, err = receiver.DecodeInbound(identity, ping)
		if err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("ping encode+decode allocations = %v, want 0", got)
	}
}

func TestHeartbeatReleaseAfterQueue(t *testing.T) {
	group := testGroup(136)
	sender, receiver, from, to := frameTestRegistries(t, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())
	pool := newHeartbeatPool()
	request := quiescenceTestHeartbeat(pb.MsgHeartbeat, from, to)
	response := quiescenceTestHeartbeat(pb.MsgHeartbeatResp, from, to)
	first := frameTestEncode(t, sender, group, request)
	second := frameTestEncode(t, sender, group, response)
	decode := func(frame []byte) Inbound {
		in, err := receiver.decodeInbound(identity, frame, nil, pool)
		if err != nil {
			t.Fatal(err)
		}
		return in
	}
	a, b := decode(first), decode(second)
	if a.Message == b.Message || a.Message.GetType() != pb.MsgHeartbeat || b.Message.GetType() != pb.MsgHeartbeatResp {
		t.Fatal("outstanding messages share storage")
	}
	destination := a.Message.From
	a.HeartbeatRelease()()
	// RawNode can retain this pointer in an unsent reply across slot reuse.
	other := pool.take(from + 64)
	if other != a.heartbeat || *destination != from || *other.sender != from+64 {
		t.Fatal("recycled sender changed reply destination")
	}
	other.put()
	b.HeartbeatRelease()()
	request.Context = []byte("ReadIndex")
	read := decode(frameTestEncode(t, sender, group, request))
	if read.HeartbeatRelease() != nil {
		t.Fatal("ReadIndex context may escape Step")
	}
	if owned, err := receiver.DecodeInbound(identity, first); err != nil || owned.HeartbeatRelease() != nil {
		t.Fatal("ordinary decoder must remain detached", err)
	}
	request.Context = []byte("87654321")
	question := frameTestEncode(t, sender, group, request)
	response.Context = []byte("12345678")
	ack := frameTestEncode(t, sender, group, response)
	received := decode(ack)
	if received.HeartbeatRelease() == nil || string(received.Message.Context) != "12345678" {
		t.Fatal("missing recyclable ReadIndex response")
	}
	received.HeartbeatRelease()()
	if got := testing.AllocsPerRun(1000, func() {
		for _, frame := range [][]byte{first, second, question, ack} {
			in := decode(frame)
			in.HeartbeatRelease()()
		}
	}); got != 0 {
		t.Fatalf("warm heartbeat pair allocated %v", got)
	}
	if string(read.Message.Context) != "ReadIndex" {
		t.Fatal("retained context changed")
	}
}
