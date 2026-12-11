package rafttransport

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
)

// TLS close_notify/EOF can arrive while small writes still succeed into local
// TCP buffers. The send-only stream must observe its read side to reconnect.
type peerEOFConnection struct {
	*transportTestConnection
	remoteClosed chan struct{}
}

func (connection *peerEOFConnection) Read([]byte) (int, error) {
	select {
	case <-connection.remoteClosed:
	case <-connection.closed:
	}
	return 0, io.EOF
}

func TestOrdinaryTransportReconnectsAfterPeerReadEOF(t *testing.T) {
	fixture := newTransportTestFixture(t)
	first := &peerEOFConnection{
		transportTestConnection: newTransportTestConnection(fixture.registry, fixture.remote[0].Node),
		remoteClosed:            make(chan struct{}),
	}
	second := newTransportTestConnection(fixture.registry, fixture.remote[0].Node)
	var calls atomic.Int32
	dial := ordinaryDialFunc(func(context.Context, NodeID) (PeerConnection, error) {
		if calls.Add(1) == 1 {
			return first, nil
		}
		return second, nil
	})
	transport, err := NewOrdinaryTransport(transportTestOptions(fixture, dial))
	if err != nil {
		t.Fatal(err)
	}
	cancel, done := runTransportTest(t, transport)
	defer stopTransportTest(t, transport, cancel, done)
	if err := transport.Send(fixture.outbound(0, 1)); err != nil {
		t.Fatal(err)
	}
	transportTestEventually(t, func() bool {
		stats, err := transport.Stats(fixture.remote[0].Node)
		return err == nil && first.writeCallCount() != 0 && stats.SentFrames == 1
	})
	close(first.remoteClosed)
	transportTestEventually(t, func() bool {
		select {
		case <-first.closed:
			return true
		default:
			return false
		}
	})
	stats, err := transport.Stats(fixture.remote[0].Node)
	if err != nil {
		t.Fatal(err)
	}
	if failure := stats.LastFailure; failure.Node != fixture.remote[0].Node ||
		failure.Phase != peerFailurePhaseRead || failure.Cause != "eof" {
		t.Fatalf("peer read failure snapshot = %+v", failure)
	}
	if err := transport.Send(fixture.outbound(0, 2)); err != nil {
		t.Fatal(err)
	}
	transportTestEventually(t, func() bool { return second.writeCallCount() != 0 })
	if calls.Load() != 2 {
		t.Fatalf("reconnected %d times, want two authenticated connections", calls.Load())
	}
}

func TestOrdinaryTransportOnPeerDisconnectFiresOnRemoteCloseAndDialFailureAndSkipsLocalClose(t *testing.T) {
	fixture := newTransportTestFixture(t)
	first := &peerEOFConnection{
		transportTestConnection: newTransportTestConnection(fixture.registry, fixture.remote[0].Node),
		remoteClosed:            make(chan struct{}),
	}
	second := newTransportTestConnection(fixture.registry, fixture.remote[0].Node)
	var calls atomic.Int32
	dial := ordinaryDialFunc(func(context.Context, NodeID) (PeerConnection, error) {
		switch calls.Add(1) {
		case 1:
			return first, nil
		case 2:
			return nil, errors.New("dial refused")
		default:
			return second, nil
		}
	})
	var disconnectCount atomic.Int32
	var lastNode atomic.Pointer[NodeID]
	opts := transportTestOptions(fixture, dial)
	opts.OnPeerDisconnect = func(node NodeID) {
		n := node
		lastNode.Store(&n)
		disconnectCount.Add(1)
	}
	transport, err := NewOrdinaryTransport(opts)
	if err != nil {
		t.Fatal(err)
	}
	cancel, done := runTransportTest(t, transport)

	if err := transport.Send(fixture.outbound(0, 1)); err != nil {
		t.Fatal(err)
	}
	transportTestEventually(t, func() bool {
		stats, err := transport.Stats(fixture.remote[0].Node)
		return err == nil && first.writeCallCount() != 0 && stats.SentFrames == 1
	})

	// 1) Remote EOF while idle must fire OnPeerDisconnect with the remote NodeID
	// after recording the read failure and closing the connection.
	close(first.remoteClosed)
	transportTestEventually(t, func() bool { return disconnectCount.Load() == 1 })
	if got := lastNode.Load(); got == nil || *got != fixture.remote[0].Node {
		t.Fatalf("OnPeerDisconnect node = %v, want %v", got, fixture.remote[0].Node)
	}
	select {
	case <-first.closed:
	default:
		t.Fatal("first connection was not closed before OnPeerDisconnect")
	}
	stats, err := transport.Stats(fixture.remote[0].Node)
	if err != nil {
		t.Fatal(err)
	}
	if failure := stats.LastFailure; failure.Node != fixture.remote[0].Node ||
		failure.Phase != peerFailurePhaseRead || failure.Cause != "eof" {
		t.Fatalf("peer read failure snapshot on disconnect = %+v", failure)
	}

	// 2) Next send hits dial failure (attempt 2), firing OnPeerDisconnect again,
	// then succeeds on attempt 3.
	if err := transport.Send(fixture.outbound(0, 2)); err != nil {
		t.Fatal(err)
	}
	transportTestEventually(t, func() bool { return second.writeCallCount() != 0 })
	if disconnectCount.Load() != 2 {
		t.Fatalf("disconnectCount after dial failure = %d, want 2", disconnectCount.Load())
	}

	// 3) Local shutdown must NOT fire OnPeerDisconnect.
	stopTransportTest(t, transport, cancel, done)
	if disconnectCount.Load() != 2 {
		t.Fatalf("disconnectCount after local Close = %d, want 2", disconnectCount.Load())
	}
}
