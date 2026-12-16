package rafttransport

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
)

// BenchmarkMarkedHeartbeatFrame measures encoding and decoding one heartbeat
// carrying a quiescence marker, the frame an agreement round sends.
func BenchmarkMarkedHeartbeatFrame(b *testing.B) {
	group := testGroup(135)
	sender, receiver, from, to := frameTestRegistries(b, 3, group)
	identity := testPeerIdentity(receiver, sender.LocalNode())
	marker := quiescenceTestMarker(from)
	outbound := raftmember.OutboundMessage{
		Group: group, From: from, To: to,
		Message: quiescenceTestHeartbeat(pb.MsgHeartbeat, from, to), Quiescence: marker,
	}
	frame, _, err := sender.EncodeOutbound(nil, outbound)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Encode", func(b *testing.B) {
		buffer := make([]byte, 0, 512)
		b.ReportAllocs()
		b.SetBytes(int64(len(frame)))
		for b.Loop() {
			allocationFrameSink, _, err = sender.EncodeOutbound(buffer[:0], outbound)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Decode", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(frame)))
		for b.Loop() {
			allocationInboundSink, err = receiver.DecodeInbound(identity, frame)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("DecodeInto", func(b *testing.B) {
		var slab InboundDecodeSlab
		b.ReportAllocs()
		b.SetBytes(int64(len(frame)))
		for b.Loop() {
			allocationInboundSink, err = receiver.DecodeInboundInto(identity, frame, &slab)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("StreamRecycle", func(b *testing.B) {
		pool := newHeartbeatPool()
		b.ReportAllocs()
		b.SetBytes(int64(len(frame)))
		for b.Loop() {
			in, err := receiver.decodeInbound(identity, frame, nil, pool)
			if err != nil {
				b.Fatal(err)
			}
			in.HeartbeatRelease()()
		}
	})
}
