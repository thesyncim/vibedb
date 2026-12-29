package gatewayruntime

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type receiptTestStream struct{ net.Conn }

func (*receiptTestStream) PeerIdentity() rafttransport.PeerIdentity {
	return rafttransport.PeerIdentity{Node: rafttransport.NodeID{2}}
}
func (*receiptTestStream) PeerKeyDigest() [32]byte { return [32]byte{1} }
func (*receiptTestStream) TrafficClass() rafttransport.TrafficClass {
	return rafttransport.TrafficShardControl
}

func receiptPoolFixture(t testing.TB) func() {
	t.Helper()
	client, server := net.Pipe()
	endpoint := gateway.ReplicatedEndpoint{Node: rafttransport.NodeID{2}, NodeIncarnation: 1, ControlAddress: "test"}
	opener := &gatewayShardControlOpener{
		dir:      controlEndpointDirectory[gatewayReplicaControlIdentity]{members: []controlMemberAddress[gatewayReplicaControlIdentity]{{id: gatewayReplicaControlIdentity{node: endpoint.Node, incarnation: 1}, address: endpoint.ControlAddress}}},
		closeCtx: context.Background(), slots: make(chan struct{}, 1), maxIdlePerEndpoint: 1,
	}
	key := gatewayShardControlPoolKey{node: endpoint.Node, address: endpoint.ControlAddress}
	opener.putIdle(key, &receiptTestStream{client}, 0)
	go func() {
		var request [160]byte
		for {
			if _, err := io.ReadFull(server, request[:]); err != nil {
				return
			}
			if _, err := server.Write(request[:56]); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { client.Close(); server.Close() })
	var req [160]byte
	var res [56]byte
	return func() {
		req[0]++
		conn, err := opener.openControlEndpointUntil(t.Context(), endpoint, time.Now().Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = conn.Write(req[:]); err != nil {
			t.Fatal(err)
		}
		if _, err = io.ReadFull(conn, res[:]); err != nil || res[0] != req[0] {
			t.Fatalf("stale response %v", err)
		}
		if err = conn.Close(); err != nil {
			t.Fatal(err)
		}
		if opener.IdleCount() != 1 || len(opener.slots) != 0 {
			t.Fatal("stream not returned")
		}
	}
}

func TestReceiptControlCheckout(t *testing.T) {
	run := receiptPoolFixture(t)
	for range 100 {
		run()
	}
}

func BenchmarkReceiptControlCheckout(b *testing.B) {
	run := receiptPoolFixture(b)
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}
