package rafttransport

import (
	"context"
	"encoding/binary"
	"io"
	"testing"
	"time"
)

// TestOrdinaryTransportPingsOnlyIdlePeers checks the sender rule: a peer
// whose queue carried no frame for the idle interval gets one ping; a peer
// that carried a frame inside the interval gets none. Peers never sent to
// are idle.
func TestOrdinaryTransportPingsOnlyIdlePeers(t *testing.T) {
	fixture := newTransportTestFixture(t)
	dialer := ordinaryDialFunc(func(context.Context, NodeID) (PeerConnection, error) {
		return nil, io.ErrClosedPipe
	})
	transport, err := NewOrdinaryTransport(transportTestOptions(fixture, dialer))
	if err != nil {
		t.Fatal(err)
	}
	transport.state.Store(transportRunning)
	defer func() {
		transport.state.Store(transportReady)
		_ = transport.Close()
	}()
	const idle = 100 * time.Millisecond
	busy := transport.byNode[fixture.remote[0].Node]
	quiet := transport.byNode[fixture.remote[1].Node]
	if sent := transport.PingIdlePeers(time.Now(), 77, idle); sent != 2 {
		t.Fatalf("first round pinged %d peers, want both never-sent peers", sent)
	}
	if err := transport.Send(fixture.outbound(0, 1)); err != nil {
		t.Fatal(err)
	}
	if busy.lastQueued.Load() == 0 || quiet.lastQueued.Load() == 0 {
		t.Fatal("queued frames did not record their time")
	}
	// Pin the last-frame times on the transport epoch so the boundary is
	// exact: the quiet peer last carried a frame at 1ns, the busy one at idle.
	quiet.lastQueued.Store(1)
	busy.lastQueued.Store(int64(idle))
	busyAt := idle
	// Just inside the busy peer's interval: only the quiet peer is idle.
	at := transport.epoch.Add(busyAt + idle - time.Nanosecond)
	if sent := transport.PingIdlePeers(at, 77, idle); sent != 1 ||
		quiet.queuedCount.Load() != 2 || busy.queuedCount.Load() != 2 {
		t.Fatalf("inside the interval pinged %d (busy %d frames, quiet %d), want only the quiet peer",
			sent, busy.queuedCount.Load(), quiet.queuedCount.Load())
	}
	// Exactly at the busy peer's interval it is idle too.
	if sent := transport.PingIdlePeers(transport.epoch.Add(busyAt+idle), 77, idle); sent < 1 ||
		busy.queuedCount.Load() != 3 {
		t.Fatalf("at the interval pinged %d, busy queue %d, want the busy peer pinged", sent, busy.queuedCount.Load())
	}
	last := busy.queue[(busy.head+busy.count-1)%len(busy.queue)].buffer
	if last == nil || last.bytes[6] != frameKindPing ||
		binary.BigEndian.Uint64(last.bytes[FrameHeaderBytes:]) != 77 {
		t.Fatal("queued frame is not a ping carrying the boot incarnation")
	}
}
