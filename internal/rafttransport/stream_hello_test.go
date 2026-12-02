package rafttransport

import (
	"context"
	"errors"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

// TestEveryStreamOpensWithBootIncarnationHello covers a busy peer pair: the
// sender always has frames to send, so it never pings, and then the sender
// process restarts. Each new stream, before and after the restart, opens with
// a hello carrying that process's boot incarnation, so the receiver learns
// the restart from first contact on the new stream rather than from a ping
// that a busy stream never sends.
func TestEveryStreamOpensWithBootIncarnationHello(t *testing.T) {
	fixture := newTransportTestFixture(t)
	receiver, err := NewStaticRegistry(
		fixture.remote[0].Node, fixture.members,
		Limits{MaxGroups: 1, MaxMembers: len(fixture.members)},
	)
	if err != nil {
		t.Fatal(err)
	}
	busyStream := func(boot uint64, first uint64) []Inbound {
		t.Helper()
		connection := newTransportTestConnection(fixture.registry, fixture.remote[0].Node)
		options := transportTestOptions(fixture, ordinaryDialFunc(func(_ context.Context, node NodeID) (PeerConnection, error) {
			if node == fixture.remote[0].Node {
				return connection, nil
			}
			return newTransportTestConnection(fixture.registry, node), nil
		}))
		options.BootIncarnation = boot
		transport, err := NewOrdinaryTransport(options)
		if err != nil {
			t.Fatal(err)
		}
		cancel, done := runTransportTest(t, transport)
		for index := first; index < first+3; index++ {
			if err := transport.Send(fixture.outbound(0, index)); err != nil {
				t.Fatal(err)
			}
		}
		transportTestEventually(t, func() bool {
			stats, _ := transport.Stats(fixture.remote[0].Node)
			return stats.SentFrames == 3
		})
		stopTransportTest(t, transport, cancel, done)

		stream := append(connection.helloBytes(), connection.writtenBytes()...)
		var delivered []Inbound
		serve := newStreamTestReceiver(t, receiver, func(_ context.Context, inbound Inbound) error {
			delivered = append(delivered, inbound)
			return nil
		})
		if err := serve.Serve(context.Background(),
			newStreamTestConnection(testPeerIdentity(receiver, fixture.local.Node), stream)); err != nil {
			t.Fatal(err)
		}
		return delivered
	}

	for _, run := range []struct {
		boot  uint64
		first uint64
	}{{0x5eed, 1}, {0x5eee, 4}} {
		delivered := busyStream(run.boot, run.first)
		if len(delivered) != 4 || delivered[0].Ping != run.boot || delivered[0].Node != fixture.local.Node {
			t.Fatalf("boot %#x stream delivered %+v, want a hello carrying it, then 3 frames", run.boot, delivered)
		}
		for index, inbound := range delivered[1:] {
			if inbound.Ping != 0 || inbound.Message.GetType() != pb.MsgHeartbeat ||
				inbound.Message.GetIndex() != run.first+uint64(index) {
				t.Fatalf("boot %#x frame %d = %+v", run.boot, index, inbound)
			}
		}
	}
}

// TestReceiverRejectsStreamWithoutHello checks that a stream whose first frame
// is not a hello is a stream fault.
func TestReceiverRejectsStreamWithoutHello(t *testing.T) {
	group := testGroup(117)
	sender, registry, from, to := frameTestRegistries(t, 2, group)
	stream, err := appendStreamRecord(nil, frameTestEncode(t, sender, group, frameTestMessage(pb.MsgHeartbeat, from, to)))
	if err != nil {
		t.Fatal(err)
	}
	delivered := 0
	receiver := newStreamTestReceiver(t, registry, func(context.Context, Inbound) error {
		delivered++
		return nil
	})
	err = receiver.Serve(context.Background(), newStreamTestConnection(testPeerIdentity(registry, sender.LocalNode()), stream))
	if !errors.Is(err, ErrInvalidFrame) || delivered != 0 {
		t.Fatalf("stream without hello: err=%v delivered=%d, want ErrInvalidFrame and nothing delivered", err, delivered)
	}
}
