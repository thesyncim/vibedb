package rafttransport

import (
	"context"
	"encoding/binary"
	"io"
	"testing"
	"time"
)

// TestOrdinaryTransportPingsOnlyIdlePeers checks the sender rule at pulse
// granularity: a peer that wrote no frame and got no ping for the idle
// interval gets one ping; a peer whose written-frame count moved since the
// last pulse gets none. Peers never sent to are idle.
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
	busy := transport.lookupPeer(fixture.remote[0].Node)
	quiet := transport.lookupPeer(fixture.remote[1].Node)
	t0 := transport.epoch.Add(time.Second)
	if sent := transport.PingIdlePeers(t0, 77, idle); sent != 2 {
		t.Fatalf("first pulse pinged %d peers, want both never-sent peers", sent)
	}
	// The busy peer writes a frame before the next pulse.
	busy.sentFrames.Add(1)
	if sent := transport.PingIdlePeers(t0.Add(idle-time.Nanosecond), 77, idle); sent != 0 {
		t.Fatalf("pulse inside the interval pinged %d, want none", sent)
	}
	if sent := transport.PingIdlePeers(t0.Add(idle), 77, idle); sent != 1 ||
		quiet.queuedCount.Load() != 2 || busy.queuedCount.Load() != 1 {
		t.Fatalf("pulse at the quiet peer's interval pinged %d (busy %d frames, quiet %d), want only the quiet peer",
			sent, busy.queuedCount.Load(), quiet.queuedCount.Load())
	}
	// The busy peer's activity was seen at the pulse just inside the
	// interval, so it goes idle one interval after that pulse.
	if sent := transport.PingIdlePeers(t0.Add(2*idle-2*time.Nanosecond), 77, idle); sent != 0 {
		t.Fatalf("pulse before the busy peer's interval pinged %d, want none", sent)
	}
	if sent := transport.PingIdlePeers(t0.Add(2*idle-time.Nanosecond), 77, idle); sent != 1 ||
		busy.queuedCount.Load() != 2 {
		t.Fatalf("pulse at the busy peer's interval pinged %d, busy queue %d, want the busy peer pinged",
			sent, busy.queuedCount.Load())
	}
	last := busy.queue[(busy.head+busy.count-1)%len(busy.queue)].buffer
	if last == nil || last.bytes[6] != frameKindPing ||
		binary.BigEndian.Uint64(last.bytes[FrameHeaderBytes:]) != 77 {
		t.Fatal("queued frame is not a ping carrying the boot incarnation")
	}
}
