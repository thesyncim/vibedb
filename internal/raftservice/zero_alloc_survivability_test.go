package raftservice

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func TestReadLinearizablePointIntoZeroAlloc(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector changes allocation counts")
	}
	f := newSingleNodeExecutionFixture(t, true)
	defer f.Close()

	ctx := context.Background()
	req := LinearizablePointReadRequest{
		Fence:      f.fence,
		Capability: serviceauthz.CapabilityDataRead,
	}
	var cut LinearizablePointReadCut
	// Warm execution lane and read authority.
	for range 4 {
		if err := f.owners.ReadLinearizablePointInto(ctx, req, &cut); err != nil {
			t.Fatalf("warmup ReadLinearizablePointInto: %v", err)
		}
		if err := cut.Close(); err != nil {
			t.Fatalf("warmup cut.Close: %v", err)
		}
	}
	allocs := testing.AllocsPerRun(200, func() {
		if err := f.owners.ReadLinearizablePointInto(ctx, req, &cut); err != nil {
			t.Fatalf("ReadLinearizablePointInto: %v", err)
		}
		if err := cut.Close(); err != nil {
			t.Fatalf("cut.Close: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("ReadLinearizablePointInto allocs/op = %.1f, want 0", allocs)
	}
}

func TestPendingReadTableSharedWaitersZeroAlloc(t *testing.T) {
	var table pendingReadTable
	table.grow(16)
	var key [16]byte
	key[8] = 1
	primary := &readDelivery{}
	waiterA := &readDelivery{}
	waiterB := &readDelivery{}

	if !raceEnabled {
		allocs := testing.AllocsPerRun(1000, func() {
			table.put(key, primary)
			if !table.addWaiter(key, waiterA) || !table.addWaiter(key, waiterB) {
				t.Fatal("addWaiter failed")
			}
			gotPrimary, waiters, ok := table.take(key)
			if !ok || gotPrimary != primary {
				t.Fatal("take returned wrong primary")
			}
			count := 0
			for w := waiters; w != nil; {
				next := w.nextShared
				w.nextShared = nil
				count++
				w = next
			}
			if count != 2 {
				t.Fatalf("waiter count = %d, want 2", count)
			}
		})
		if allocs != 0 {
			t.Fatalf("pendingReadTable shared waiter allocs/op = %.1f, want 0", allocs)
		}
	} else {
		table.put(key, primary)
		if !table.addWaiter(key, waiterA) || !table.addWaiter(key, waiterB) {
			t.Fatal("addWaiter failed")
		}
		gotPrimary, waiters, ok := table.take(key)
		if !ok || gotPrimary != primary || table.len != 0 {
			t.Fatalf("take mismatch ok=%t len=%d", ok, table.len)
		}
		for w := waiters; w != nil; {
			next := w.nextShared
			w.nextShared = nil
			w = next
		}
	}
}

func TestPeerServerBurstOverloadRejectsAboveMaxStreamsZeroLeaks(t *testing.T) {
	group := peerServerTestGroup()
	clientNode := peerServerTestNode(1)
	serverNode := peerServerTestNode(2)
	members := []rafttransport.Member{
		{Group: group, ReplicaSetVersion: 1, MemberID: 1, Node: clientNode, Role: rafttransport.MemberVoter},
		{Group: group, ReplicaSetVersion: 1, MemberID: 2, Node: serverNode, Role: rafttransport.MemberVoter},
	}
	authority := newPeerServerTestAuthority(t)
	baseRegistry, err := rafttransport.NewStaticRegistry(
		serverNode, members, rafttransport.Limits{MaxGroups: 1, MaxMembers: 2},
	)
	if err != nil {
		t.Fatal(err)
	}
	domain := baseRegistry.TrustDomain()
	clientTLS := newPeerServerTestTLS(t, authority, rafttransport.PeerIdentity{
		TrustDomain: domain, Node: clientNode,
	})
	serverTLS := newPeerServerTestTLS(t, authority, rafttransport.PeerIdentity{
		TrustDomain: domain, Node: serverNode,
	})
	profiles := []*rafttransport.PeerTLS{clientTLS, serverTLS}
	serverRegistry := pinnedPeerTestRegistry(t, serverNode, members, rafttransport.Limits{MaxGroups: 1, MaxMembers: 2}, profiles)

	receiver, err := rafttransport.NewOrdinaryReceiver(rafttransport.OrdinaryReceiverOptions{
		Registry:     serverRegistry,
		ReadDeadline: func() time.Time { return time.Now().Add(5 * time.Second) },
		Handle:       func(context.Context, rafttransport.Inbound) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	const maxStreams = 2
	server, err := NewPeerServer(PeerServerOptions{
		Listener:          listener,
		TLS:               serverTLS,
		Receiver:          receiver,
		HandshakeDeadline: func() time.Time { return time.Now().Add(2 * time.Second) },
		MaxStreams:        maxStreams,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Run(ctx) }()
	<-server.Started()

	// Occupy both stream slots with raw TCP connections stalled before TLS finish.
	held := make([]net.Conn, 0, maxStreams)
	for range maxStreams {
		c, dialErr := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
		if dialErr != nil {
			t.Fatalf("dial held slot: %v", dialErr)
		}
		held = append(held, c)
	}
	deadline := time.Now().Add(2 * time.Second)
	for server.Stats().Active < maxStreams && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if active := server.Stats().Active; active != maxStreams {
		t.Fatalf("active streams = %d, want %d", active, maxStreams)
	}

	// Burst 12 excess connections; PeerServer must immediately close & reject them
	// without queuing or spawning unbounded goroutines.
	const burst = 12
	for range burst {
		c, dialErr := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
		if dialErr != nil {
			continue
		}
		_ = c.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		var b [1]byte
		_, _ = c.Read(b[:])
		_ = c.Close()
	}

	deadline = time.Now().Add(2 * time.Second)
	for server.Stats().Rejected < burst && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	stats := server.Stats()
	if stats.Rejected < burst {
		t.Fatalf("rejected = %d, want >= %d (stats=%+v)", stats.Rejected, burst, stats)
	}

	for _, c := range held {
		_ = c.Close()
	}
	cancel()
	select {
	case <-serverDone:
	case <-time.After(3 * time.Second):
		t.Fatal("PeerServer did not exit cleanly after cancel")
	}
	if active := server.Stats().Active; active != 0 {
		t.Fatalf("active streams after shutdown = %d, want 0", active)
	}
}
