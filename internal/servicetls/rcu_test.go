package servicetls

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

func TestServerAndClientRCUZeroAllocs(t *testing.T) {
	serverTLS, clientTLS := benchTestTLSProfiles(t)
	authorizer, err := NewNodeAuthorizer([]rafttransport.NodeID{clientTLS.LocalIdentity().Node})
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewServer(serverTLS, rafttransport.TrafficGatewayClient, authorizer)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.BindPeerAuthorizer(func(rafttransport.PeerConnection) bool { return false }); err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientOptions{
		TLS:               clientTLS,
		Class:             rafttransport.TrafficGatewayClient,
		Endpoints:         []Endpoint{{Address: "node-1:9000", Node: serverTLS.LocalIdentity().Node}},
		Dial:              func(context.Context, string) (net.Conn, error) { return nil, ErrUnauthorized },
		HandshakeDeadline: FixedDeadline(time.Second),
		MaxConnections:    4,
		MaxHandshakes:     4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	errCh := make(chan error, 1)
	go func() {
		raw, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			errCh <- err
			return
		}
		c, err := clientTLS.Client(context.Background(), raw, serverTLS.LocalIdentity().Node,
			rafttransport.TrafficGatewayClient, FixedDeadline(5*time.Second))
		if err == nil {
			defer c.Close()
		}
		errCh <- err
	}()
	serverConn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	peerConn, err := serverTLS.Server(context.Background(), serverConn, rafttransport.TrafficGatewayClient, FixedDeadline(5*time.Second))
	if err != nil {
		serverConn.Close()
		t.Fatal(err)
	}
	defer peerConn.Close()
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}

	if allocs := testing.AllocsPerRun(500, func() {
		p, a, gen, err := server.snapshot()
		if err != nil || p == nil || a == nil || gen == 0 {
			panic("bad snapshot")
		}
	}); allocs != 0 {
		t.Fatalf("server.snapshot allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if _, err := server.admit(peerConn, authorizer, 1); err != ErrUnauthorized {
			panic("expected ErrUnauthorized")
		}
	}); allocs != 0 {
		t.Fatalf("server.admit reject allocs=%v, want 0", allocs)
	}
	ctx := context.Background()
	if allocs := testing.AllocsPerRun(500, func() {
		if _, err := client.Dial(ctx, "unknown:9000"); err != ErrUnauthorized {
			panic("expected ErrUnauthorized")
		}
	}); allocs != 0 {
		t.Fatalf("client.Dial reject allocs=%v, want 0", allocs)
	}
}

func TestServerAndClientRCUConcurrentRace(t *testing.T) {
	serverTLS, clientTLS := benchTestTLSProfiles(t)
	auth1, err := NewNodeAuthorizer([]rafttransport.NodeID{clientTLS.LocalIdentity().Node})
	if err != nil {
		t.Fatal(err)
	}
	auth2, err := NewNodeAuthorizer([]rafttransport.NodeID{clientTLS.LocalIdentity().Node})
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewServer(serverTLS, rafttransport.TrafficGatewayClient, auth1)
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientOptions{
		TLS:               clientTLS,
		Class:             rafttransport.TrafficGatewayClient,
		Endpoints:         []Endpoint{{Address: "node-1:9000", Node: serverTLS.LocalIdentity().Node}},
		Dial:              func(context.Context, string) (net.Conn, error) { return nil, ErrUnauthorized },
		HandshakeDeadline: FixedDeadline(time.Second),
		MaxConnections:    4,
		MaxHandshakes:     4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, _, _, _ = server.snapshot()
				_ = server.Stats()
				_, _ = client.Dial(ctx, "unknown:9000")
				_ = client.Stats()
			}
		}()
	}
	for i := range 200 {
		if i&1 == 0 {
			if err := server.Rotate(serverTLS, auth2); err != nil {
				t.Fatal(err)
			}
			if err := server.BindPeerAuthorizer(func(rafttransport.PeerConnection) bool { return true }); err != nil {
				t.Fatal(err)
			}
			if err := client.Rotate(clientTLS, []Endpoint{{Address: "node-1:9000", Node: serverTLS.LocalIdentity().Node}}); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := server.Rotate(serverTLS, auth1); err != nil {
				t.Fatal(err)
			}
			if err := server.BindPeerAuthorizer(func(rafttransport.PeerConnection) bool { return false }); err != nil {
				t.Fatal(err)
			}
			if err := client.Rotate(clientTLS, []Endpoint{{Address: "node-2:9000", Node: serverTLS.LocalIdentity().Node}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	close(stop)
	wg.Wait()
	if got := server.Stats().Generation; got != 201 {
		t.Fatalf("server generation=%d, want 201", got)
	}
	if got := client.Stats().Generation; got != 201 {
		t.Fatalf("client generation=%d, want 201", got)
	}
}
