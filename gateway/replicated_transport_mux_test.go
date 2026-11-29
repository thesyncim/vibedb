package gateway

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

type gatewayMuxTestOwner struct {
	state    raftservice.ServingState
	readHook func(ctx context.Context, req raftservice.PointReadRequest) (raftservice.PointReadResult, error)
}

func (o *gatewayMuxTestOwner) Probe(_ context.Context, _ raftmember.GroupKey) (raftservice.ServingState, error) {
	return o.state, nil
}
func (o *gatewayMuxTestOwner) SubmitOwned(_ context.Context, _ raftservice.ServingFence, _ []byte) (raftservice.Result, error) {
	return raftservice.Result{State: o.state}, nil
}
func (o *gatewayMuxTestOwner) ApplyMembership(_ context.Context, _ raftservice.MembershipRequest) error {
	return nil
}
func (o *gatewayMuxTestOwner) ReadPoint(
	ctx context.Context, req raftservice.PointReadRequest,
) (raftservice.PointReadResult, raftservice.PointReadLease, error) {
	if o.readHook != nil {
		res, err := o.readHook(ctx, req)
		return res, nil, err
	}
	return raftservice.PointReadResult{
		State:   o.state,
		Applied: o.state.Status.Applied,
		Found:   true,
		Value:   append([]byte("gw:"), req.Key...),
	}, nil, nil
}
func (o *gatewayMuxTestOwner) ReadTransaction(_ context.Context, _ raftservice.TransactionReadRequest) (raftservice.TransactionReadResult, raftservice.TransactionReadLease, error) {
	return raftservice.TransactionReadResult{}, nil, nil
}
func (o *gatewayMuxTestOwner) ReadRequestLedger(_ context.Context, _ raftservice.RequestLedgerReadRequest) (raftservice.RequestLedgerReadResult, raftservice.RequestLedgerReadLease, error) {
	return raftservice.RequestLedgerReadResult{}, nil, nil
}
func (o *gatewayMuxTestOwner) ReadExecutionPin(_ context.Context, _ raftservice.ExecutionPinReadRequest) (raftservice.ExecutionPinReadResult, raftservice.ExecutionPinReadLease, error) {
	return raftservice.ExecutionPinReadResult{}, nil, nil
}
func (o *gatewayMuxTestOwner) ReadRouteGate(_ context.Context, _ raftservice.RouteGateReadRequest) (raftservice.RouteGateReadResult, raftservice.RouteGateReadLease, error) {
	return raftservice.RouteGateReadResult{}, nil, nil
}

func gatewayMuxTestServingState(memberID uint64, storeID [16]byte) raftservice.ServingState {
	return raftservice.ServingState{
		Identity: raftmember.RuntimeIdentity{
			Group: raftmember.GroupKey{
				ClusterID:             [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
				ClusterIncarnation:    [16]byte{21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
				TopologyRecoveryEpoch: 3,
				ShardIncarnation:      [16]byte{41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56},
				GroupID:               [16]byte{61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76},
			},
			AllocationGeneration: 5,
			MemberID:             memberID,
			StoreID:              storeID,
			NodeIncarnation:      11,
		},
		Command: raftservice.CommandFence{
			ReplicaSetVersion:      1,
			ActivePolicyGeneration: 1,
			ProtectionEpoch:        1,
			OwnershipEpoch:         1,
			SchemaGeneration:       1,
			RelationManifestDigest: [32]byte{1},
			RoutingVersion:         1,
			RouteGeneration:        1,
		},
		Status: raftmember.RuntimeStatus{
			MemberID:          memberID,
			Term:              12,
			LeaderID:          memberID,
			Commit:            10,
			Applied:           10,
			CheckpointApplied: 9,
		},
	}
}

func gatewayMuxPointReadReq(state raftservice.ServingState, user rafttransport.NodeID, key []byte) *shardservice.ReplicatedRequest {
	return &shardservice.ReplicatedRequest{
		Operation:  shardservice.ReplicatedReadLeader,
		Authority:  serviceauthz.Authority{Node: user, Generation: 1},
		Capability: serviceauthz.CapabilityDataRead,
		Fence: shardservice.ReplicatedFence{
			Group:                state.Identity.Group,
			AllocationGeneration: state.Identity.AllocationGeneration,
			Command:              state.Command,
			MemberID:             state.Identity.MemberID,
			StoreID:              state.Identity.StoreID,
			NodeIncarnation:      state.Identity.NodeIncarnation,
			Term:                 state.Status.Term,
		},
		Relation:       1,
		Key:            key,
		MinimumApplied: 1,
		MaxValueBytes:  4096,
	}
}

func startGatewayMuxTLSServer(
	tb testing.TB,
	owner *gatewayMuxTestOwner,
) (endpoint ReplicatedEndpoint, clientProfile *rafttransport.PeerTLS, authority *gatewayTLSAuthority, userNode rafttransport.NodeID, cleanup func()) {
	tb.Helper()
	authority = newGatewayTLSAuthority(tb)
	serverIdentity := gatewayPeerIdentity(19, 41)
	clientIdentity := gatewayPeerIdentity(19, 61)
	userNode = rafttransport.NodeID{88}

	serverProfile := authority.profile(tb, serverIdentity)
	clientProfile = authority.profile(tb, clientIdentity)

	serverTLS, err := shardservice.NewReplicatedServerTLS(serverProfile, []rafttransport.NodeID{clientIdentity.Node})
	if err != nil {
		tb.Fatal(err)
	}
	policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{
		{Node: clientIdentity.Node, Capabilities: serviceauthz.CapabilityDelegate},
		{Node: userNode, Capabilities: serviceauthz.CapabilityDataRead},
	})
	if err != nil {
		tb.Fatal(err)
	}
	gate, err := serviceauthz.NewGate(policy)
	if err != nil {
		tb.Fatal(err)
	}
	server, err := shardservice.NewReplicatedServer(owner, shardservice.DefaultReplicatedInFlightFrameBytes, 10*time.Second)
	if err != nil {
		tb.Fatal(err)
	}
	if err := server.BindAuthorization(gate, nil); err != nil {
		tb.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.ServeAuthenticated(ctx, ln, serverTLS, func() time.Time { return time.Now().Add(5 * time.Second) }, 64, 16)
	}()

	endpoint = ReplicatedEndpoint{
		Member:          owner.state.Identity.MemberID,
		Node:            serverIdentity.Node,
		StoreID:         owner.state.Identity.StoreID,
		NodeIncarnation: owner.state.Identity.NodeIncarnation,
		Address:         ln.Addr().String(),
	}
	cleanup = func() {
		cancel()
		_ = ln.Close()
		<-done
	}
	return endpoint, clientProfile, authority, userNode, cleanup
}

func TestAuthenticatedReplicatedClientMultiplexedZeroHOLBlockingAndSingleConn(t *testing.T) {
	state := gatewayMuxTestServingState(7, [16]byte{9})
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	owner := &gatewayMuxTestOwner{
		state: state,
		readHook: func(ctx context.Context, req raftservice.PointReadRequest) (raftservice.PointReadResult, error) {
			if bytes.Equal(req.Key, []byte("slow")) {
				close(slowStarted)
				select {
				case <-releaseSlow:
				case <-ctx.Done():
					return raftservice.PointReadResult{}, ctx.Err()
				}
			}
			return raftservice.PointReadResult{
				State:   state,
				Applied: state.Status.Applied,
				Found:   true,
				Value:   append([]byte("gw:"), req.Key...),
			}, nil
		},
	}

	endpoint, clientProfile, authority, userNode, cleanup := startGatewayMuxTLSServer(t, owner)
	defer cleanup()

	dialer := &net.Dialer{Timeout: 5 * time.Second}
	client, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS:                      clientProfile,
		Dial:                     func(ctx context.Context, addr string) (net.Conn, error) { return dialer.DialContext(ctx, "tcp", addr) },
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           2,
		MaxPerEndpoint:           1,
		MaxIdlePerEndpoint:       1,
		MaxHandshakes:            2,
		MaxWaiters:               16,
		MaxIdleAge:               time.Minute,
		MaxLifetime:              time.Hour,
		MaxInFlightPerConnection: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	// Warmup single mTLS connection + RouteHandle.
	if resp, err := client.DoReplicated(context.Background(), endpoint, gatewayMuxPointReadReq(state, userNode, []byte("warm"))); err != nil || !bytes.Equal(resp.Value, []byte("gw:warm")) {
		t.Fatalf("warmup failed: resp=%+v err=%v", resp, err)
	}

	// Block 1 slow stream.
	slowDone := make(chan error, 1)
	go func() {
		resp, callErr := client.DoReplicated(context.Background(), endpoint, gatewayMuxPointReadReq(state, userNode, []byte("slow")))
		if callErr == nil && !bytes.Equal(resp.Value, []byte("gw:slow")) {
			callErr = fmt.Errorf("slow value = %q", resp.Value)
		}
		slowDone <- callErr
	}()
	<-slowStarted

	// 64 concurrent fast RPCs over the exact same single mTLS connection!
	const workers = 64
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := []byte(fmt.Sprintf("k-%02d", id))
			want := append([]byte("gw:"), key...)
			resp, callErr := client.DoReplicated(context.Background(), endpoint, gatewayMuxPointReadReq(state, userNode, key))
			if callErr != nil {
				errs <- fmt.Errorf("worker %d: %w", id, callErr)
				return
			}
			if !bytes.Equal(resp.Value, want) {
				errs <- fmt.Errorf("worker %d: got %q, want %q", id, resp.Value, want)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		close(releaseSlow)
		t.Fatal(err)
	}

	close(releaseSlow)
	if err := <-slowDone; err != nil {
		t.Fatalf("slow stream failed: %v", err)
	}

	stats := client.Stats()
	if stats.Dials != 1 || stats.Connections != 1 {
		t.Fatalf("expected exactly 1 mTLS connection dialed and reused, stats=%+v", stats)
	}

	// RotateTLS must drain old mux connection and redial on next call.
	rotated := authority.profile(t, clientProfile.LocalIdentity())
	if err := client.RotateTLS(rotated); err != nil {
		t.Fatalf("RotateTLS: %v", err)
	}
	if resp, err := client.DoReplicated(context.Background(), endpoint, gatewayMuxPointReadReq(state, userNode, []byte("after-rotate"))); err != nil || !bytes.Equal(resp.Value, []byte("gw:after-rotate")) {
		t.Fatalf("after RotateTLS failed: resp=%+v err=%v", resp, err)
	}
	if stats := client.Stats(); stats.Dials != 2 || stats.Generation != 2 {
		t.Fatalf("post-rotate stats = %+v, want Dials=2 Generation=2", stats)
	}
}

func TestAuthenticatedReplicatedClientMultiplexedConnectionDropRecovery(t *testing.T) {
	state := gatewayMuxTestServingState(7, [16]byte{9})
	owner := &gatewayMuxTestOwner{state: state}
	endpoint, clientProfile, _, userNode, cleanup := startGatewayMuxTLSServer(t, owner)
	defer cleanup()

	var mu sync.Mutex
	var lastRaw net.Conn
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	client, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS: clientProfile,
		Dial: func(ctx context.Context, addr string) (net.Conn, error) {
			c, dialErr := dialer.DialContext(ctx, "tcp", addr)
			if dialErr == nil {
				mu.Lock()
				lastRaw = c
				mu.Unlock()
			}
			return c, dialErr
		},
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           2,
		MaxPerEndpoint:           1,
		MaxIdlePerEndpoint:       1,
		MaxHandshakes:            2,
		MaxWaiters:               16,
		MaxIdleAge:               time.Minute,
		MaxLifetime:              time.Hour,
		MaxInFlightPerConnection: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	req := gatewayMuxPointReadReq(state, userNode, []byte("drop-test"))
	if _, err := client.DoReplicated(context.Background(), endpoint, req); err != nil {
		t.Fatalf("initial call: %v", err)
	}

	// Kill underlying TCP connection.
	mu.Lock()
	_ = lastRaw.Close()
	mu.Unlock()

	// Wait briefly for reader goroutine to observe EOF/closed.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, err := client.DoReplicated(context.Background(), endpoint, req)
		if err == nil {
			break
		}
	}

	// Subsequent call must succeed on a freshly dialed connection!
	resp, err := client.DoReplicated(context.Background(), endpoint, req)
	if err != nil || !bytes.Equal(resp.Value, []byte("gw:drop-test")) {
		t.Fatalf("recovery call failed: resp=%+v err=%v", resp, err)
	}
	if stats := client.Stats(); stats.Dials < 2 {
		t.Fatalf("expected redial after drop, stats=%+v", stats)
	}
}

func TestAuthenticatedReplicatedClientMultiplexedDialContentionRespectsContext(t *testing.T) {
	state := gatewayMuxTestServingState(7, [16]byte{9})
	owner := &gatewayMuxTestOwner{state: state}
	endpoint, clientProfile, _, userNode, cleanup := startGatewayMuxTLSServer(t, owner)
	defer cleanup()

	dialEntered := make(chan struct{})
	releaseDial := make(chan struct{})
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	client, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS: clientProfile,
		Dial: func(ctx context.Context, addr string) (net.Conn, error) {
			select {
			case <-dialEntered:
			default:
				close(dialEntered)
			}
			select {
			case <-releaseDial:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return dialer.DialContext(ctx, "tcp", addr)
		},
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           2,
		MaxPerEndpoint:           1,
		MaxIdlePerEndpoint:       1,
		MaxHandshakes:            2,
		MaxWaiters:               16,
		MaxIdleAge:               time.Minute,
		MaxLifetime:              time.Hour,
		MaxInFlightPerConnection: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	req := gatewayMuxPointReadReq(state, userNode, []byte("k1"))
	firstDone := make(chan error, 1)
	go func() {
		_, callErr := client.DoReplicated(context.Background(), endpoint, req)
		firstDone <- callErr
	}()
	<-dialEntered

	// Second caller with a 30ms timeout must NOT spin-loop ignoring ctx while
	// the first caller is still dialing (ep.count == MaxPerEndpoint == 1).
	shortCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, secondErr := client.DoReplicated(shortCtx, endpoint, req)
	elapsed := time.Since(start)
	close(releaseDial)

	if secondErr == nil {
		t.Fatal("expected second caller to time out while dial was blocked")
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("second caller ignored ctx deadline (took %v)", elapsed)
	}
	if firstErr := <-firstDone; firstErr != nil {
		t.Fatalf("first caller failed: %v", firstErr)
	}
}

func TestAuthenticatedReplicatedClientMultiplexedIdleEvictionAcrossEndpoints(t *testing.T) {
	state1 := gatewayMuxTestServingState(1, [16]byte{1})
	state2 := gatewayMuxTestServingState(2, [16]byte{2})
	state3 := gatewayMuxTestServingState(3, [16]byte{3})
	owner1 := &gatewayMuxTestOwner{state: state1}
	owner2 := &gatewayMuxTestOwner{state: state2}
	owner3 := &gatewayMuxTestOwner{state: state3}

	authority := newGatewayTLSAuthority(t)
	clientIdentity := gatewayPeerIdentity(19, 61)
	clientProfile := authority.profile(t, clientIdentity)
	userNode := rafttransport.NodeID{88}

	startServer := func(owner *gatewayMuxTestOwner, nodeByte byte) (ReplicatedEndpoint, func()) {
		t.Helper()
		serverIdentity := gatewayPeerIdentity(19, nodeByte)
		serverProfile := authority.profile(t, serverIdentity)
		serverTLS, err := shardservice.NewReplicatedServerTLS(serverProfile, []rafttransport.NodeID{clientIdentity.Node})
		if err != nil {
			t.Fatal(err)
		}
		policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{
			{Node: clientIdentity.Node, Capabilities: serviceauthz.CapabilityDelegate},
			{Node: userNode, Capabilities: serviceauthz.CapabilityDataRead},
		})
		if err != nil {
			t.Fatal(err)
		}
		gate, err := serviceauthz.NewGate(policy)
		if err != nil {
			t.Fatal(err)
		}
		server, err := shardservice.NewReplicatedServer(owner, shardservice.DefaultReplicatedInFlightFrameBytes, 10*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if err := server.BindAuthorization(gate, nil); err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = server.ServeAuthenticated(ctx, ln, serverTLS, func() time.Time { return time.Now().Add(5 * time.Second) }, 64, 16)
		}()
		ep := ReplicatedEndpoint{
			Member:          owner.state.Identity.MemberID,
			Node:            serverIdentity.Node,
			StoreID:         owner.state.Identity.StoreID,
			NodeIncarnation: owner.state.Identity.NodeIncarnation,
			Address:         ln.Addr().String(),
		}
		return ep, func() {
			cancel()
			_ = ln.Close()
			<-done
		}
	}

	ep1, cleanup1 := startServer(owner1, 41)
	defer cleanup1()
	ep2, cleanup2 := startServer(owner2, 42)
	defer cleanup2()
	ep3, cleanup3 := startServer(owner3, 43)
	defer cleanup3()

	dialer := &net.Dialer{Timeout: 5 * time.Second}
	client, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS:                      clientProfile,
		Dial:                     func(ctx context.Context, addr string) (net.Conn, error) { return dialer.DialContext(ctx, "tcp", addr) },
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           2, // Fewer than 3 endpoints!
		MaxPerEndpoint:           1,
		MaxIdlePerEndpoint:       1,
		MaxHandshakes:            2,
		MaxWaiters:               16,
		MaxIdleAge:               time.Minute,
		MaxLifetime:              time.Hour,
		MaxInFlightPerConnection: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, err := client.DoReplicated(ctx, ep1, gatewayMuxPointReadReq(state1, userNode, []byte("k1"))); err != nil {
		t.Fatalf("ep1 call: %v", err)
	}
	if _, err := client.DoReplicated(ctx, ep2, gatewayMuxPointReadReq(state2, userNode, []byte("k2"))); err != nil {
		t.Fatalf("ep2 call: %v", err)
	}
	// Now client.total == MaxConnections == 2, both mux conns are idle.
	// Calling ep3 must evict the oldest idle mux conn and succeed!
	resp3, err := client.DoReplicated(ctx, ep3, gatewayMuxPointReadReq(state3, userNode, []byte("k3")))
	if err != nil || !bytes.Equal(resp3.Value, []byte("gw:k3")) {
		t.Fatalf("ep3 call failed (idle mux conn not evicted): resp=%+v err=%v", resp3, err)
	}
	stats := client.Stats()
	if stats.IdleEvictions < 1 || stats.Connections > 2 {
		t.Fatalf("expected >=1 idle eviction and <=2 connections, stats=%+v", stats)
	}
}

func TestAuthenticatedReplicatedClientMultiplexedMaxLifetimeDoesNotKillInFlight(t *testing.T) {
	state := gatewayMuxTestServingState(7, [16]byte{9})
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	owner := &gatewayMuxTestOwner{
		state: state,
		readHook: func(ctx context.Context, req raftservice.PointReadRequest) (raftservice.PointReadResult, error) {
			if bytes.Equal(req.Key, []byte("slow")) {
				close(slowStarted)
				select {
				case <-releaseSlow:
				case <-ctx.Done():
					return raftservice.PointReadResult{}, ctx.Err()
				}
			}
			return raftservice.PointReadResult{
				State:   state,
				Applied: state.Status.Applied,
				Found:   true,
				Value:   append([]byte("gw:"), req.Key...),
			}, nil
		},
	}
	endpoint, clientProfile, _, userNode, cleanup := startGatewayMuxTLSServer(t, owner)
	defer cleanup()

	dialer := &net.Dialer{Timeout: 5 * time.Second}
	client, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS:                      clientProfile,
		Dial:                     func(ctx context.Context, addr string) (net.Conn, error) { return dialer.DialContext(ctx, "tcp", addr) },
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           4,
		MaxPerEndpoint:           2,
		MaxIdlePerEndpoint:       2,
		MaxHandshakes:            2,
		MaxWaiters:               16,
		MaxIdleAge:               40 * time.Millisecond,
		MaxLifetime:              50 * time.Millisecond,
		MaxInFlightPerConnection: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	slowDone := make(chan error, 1)
	go func() {
		resp, callErr := client.DoReplicated(context.Background(), endpoint, gatewayMuxPointReadReq(state, userNode, []byte("slow")))
		if callErr == nil && !bytes.Equal(resp.Value, []byte("gw:slow")) {
			callErr = fmt.Errorf("slow value = %q", resp.Value)
		}
		slowDone <- callErr
	}()
	<-slowStarted

	// Wait past MaxLifetime while slow RPC is still in flight.
	time.Sleep(70 * time.Millisecond)

	// A new RPC triggers tryPickMuxConn; it must dial a fresh conn and NOT kill slow RPC!
	resp2, err := client.DoReplicated(context.Background(), endpoint, gatewayMuxPointReadReq(state, userNode, []byte("fresh")))
	if err != nil || !bytes.Equal(resp2.Value, []byte("gw:fresh")) {
		close(releaseSlow)
		t.Fatalf("fresh call failed: resp=%+v err=%v", resp2, err)
	}

	close(releaseSlow)
	if err := <-slowDone; err != nil {
		t.Fatalf("in-flight slow RPC was killed by MaxLifetime expiry: %v", err)
	}
}

func BenchmarkAuthenticatedReplicatedClientMux(b *testing.B) {
	state := gatewayMuxTestServingState(7, [16]byte{9})
	owner := &gatewayMuxTestOwner{state: state}
	endpoint, clientProfile, _, userNode, cleanup := startGatewayMuxTLSServer(b, owner)
	defer cleanup()

	req := gatewayMuxPointReadReq(state, userNode, []byte("bench-key"))
	dialer := &net.Dialer{Timeout: 5 * time.Second}

	cases := []struct {
		name               string
		maxPerEndpoint     int
		disableRouteHandle bool
	}{
		{"mux_1conn_no_route_handle", 1, true},
		{"mux_1conn_route_handle", 1, false},
		{"mux_4conn_route_handle", 4, false},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var wireRead, wireWrite atomic.Int64
			client, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
				TLS: clientProfile,
				Dial: func(ctx context.Context, addr string) (net.Conn, error) {
					c, dialErr := dialer.DialContext(ctx, "tcp", addr)
					if dialErr != nil {
						return nil, dialErr
					}
					return &benchCountingConn{Conn: c, r: &wireRead, w: &wireWrite}, nil
				},
				HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
				MaxConnections:           max(tc.maxPerEndpoint+1, 2),
				MaxPerEndpoint:           tc.maxPerEndpoint,
				MaxIdlePerEndpoint:       tc.maxPerEndpoint,
				MaxHandshakes:            max(tc.maxPerEndpoint+1, 2),
				MaxWaiters:               256,
				MaxIdleAge:               time.Minute,
				MaxLifetime:              time.Hour,
				MaxInFlightPerConnection: 256,
				DisableRouteHandle:       tc.disableRouteHandle,
			})
			if err != nil {
				b.Fatal(err)
			}
			defer client.Close()

			ctx := context.Background()
			if _, err := client.DoReplicated(ctx, endpoint, req); err != nil {
				b.Fatal(err)
			}
			wireRead.Store(0)
			wireWrite.Store(0)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := client.DoReplicated(ctx, endpoint, req); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
			wireBytes := float64(wireRead.Load()+wireWrite.Load()) / float64(b.N)
			b.ReportMetric(wireBytes, "tls-wire-B/op")
		})
	}
}

type benchCountingConn struct {
	net.Conn
	r *atomic.Int64
	w *atomic.Int64
}

func (c *benchCountingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.r.Add(int64(n))
	}
	return n, err
}

func (c *benchCountingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.w.Add(int64(n))
	}
	return n, err
}

func TestAuthenticatedReplicatedClientWakesDataWaiterWhenDataInFlightDropsWhileControlActive(t *testing.T) {
	client, _ := testCapacityClient(t, 2, 1)
	client.maxPerEndpoint = 1
	client.maxIdlePerEndpoint = 1
	client.maxWaiters = 4
	client.waiterReserve = 1

	epA := testCapacityEndpoint(1)
	epB := testCapacityEndpoint(2)

	// Control holds a connection on epA, and data shares that same connection
	// (dataActiveConns = 1 == dataLimit).
	ctrlMC, err := client.acquireMuxConn(context.Background(), epA, true)
	if err != nil {
		t.Fatalf("acquire control on epA: %v", err)
	}
	dataMC, err := client.acquireMuxConn(context.Background(), epA, false)
	if err != nil {
		t.Fatalf("acquire data on epA: %v", err)
	}
	if ctrlMC != dataMC {
		t.Fatalf("expected data to share control mux conn on epA")
	}

	// Second data request for epB must block in the waiter queue because
	// dataActiveConns == 1 == maxConnections - controlReserve.
	waiterDone := make(chan error, 1)
	waiterMC := make(chan *pooledMuxReplicatedConn, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		mc, acquireErr := client.acquireMuxConn(ctx, epB, false)
		waiterMC <- mc
		waiterDone <- acquireErr
	}()

	deadline := time.Now().Add(time.Second)
	for client.Stats().Waiters != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := client.Stats().Waiters; got != 1 {
		t.Fatalf("waiters = %d, want 1", got)
	}

	// Releasing data on epA drops dataInFlight 1->0 (and dataActiveConns 1->0)
	// while ctrlMC is STILL in-flight (remaining == 1). The waiter on epB must
	// wake immediately without waiting for ctrlMC to finish.
	client.releaseMuxConn(dataMC, false, false)

	select {
	case err := <-waiterDone:
		if err != nil {
			t.Fatalf("epB data waiter failed after epA data release: %v", err)
		}
		client.releaseMuxConn(<-waiterMC, false, false)
	case <-time.After(time.Second):
		t.Fatalf("epB data waiter deadlocked when dataInFlight dropped to 0 while control remained active")
	}

	client.releaseMuxConn(ctrlMC, true, false)
}

func TestAuthenticatedReplicatedClientCloseClosesDrainingConnections(t *testing.T) {
	client, _ := testCapacityClient(t, 3, 1)
	client.maxPerEndpoint = 2
	client.maxIdlePerEndpoint = 2
	client.maxLifetime = 5 * time.Millisecond

	ep := testCapacityEndpoint(10)
	mc1, err := client.acquireMuxConn(context.Background(), ep, false)
	if err != nil {
		t.Fatalf("acquire mc1: %v", err)
	}

	// Wait past maxLifetime so a second acquire marks mc1 as draining while
	// mc1 still has inFlight == 1.
	time.Sleep(15 * time.Millisecond)
	mc2, err := client.acquireMuxConn(context.Background(), ep, false)
	if err != nil {
		t.Fatalf("acquire mc2: %v", err)
	}
	if mc2 == mc1 {
		t.Fatalf("expected fresh connection after mc1 exceeded maxLifetime")
	}
	if !mc1.draining.Load() {
		t.Fatalf("expected mc1 to be marked draining")
	}

	// Close() must immediately close both mc2 AND the draining mc1.
	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !mc1.mux.Closed() {
		t.Fatalf("expected Close() to close draining connection mc1")
	}
	if got := client.Stats().Connections; got != 0 {
		t.Fatalf("Stats().Connections after Close() = %d, want 0", got)
	}
	client.releaseMuxConn(mc1, false, false)
	client.releaseMuxConn(mc2, false, false)
}

func TestAuthenticatedReplicatedClientEnforcesMaxIdlePerEndpoint(t *testing.T) {
	// Case 1: MaxIdlePerEndpoint == 0 must retire connection immediately on idle.
	client0, _ := testCapacityClient(t, 4, 1)
	client0.maxPerEndpoint = 2
	client0.maxIdlePerEndpoint = 0

	ep := testCapacityEndpoint(20)
	mc, err := client0.acquireMuxConn(context.Background(), ep, false)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	client0.releaseMuxConn(mc, false, false)
	if stats := client0.Stats(); stats.Connections != 0 || stats.Idle != 0 {
		t.Fatalf("MaxIdlePerEndpoint=0 stats = %+v, want 0 connections and 0 idle", stats)
	}

	// Case 2: MaxIdlePerEndpoint == 1 with 2 active conns trims down to 1 idle.
	client1, _ := testCapacityClient(t, 4, 1)
	client1.maxPerEndpoint = 2
	client1.maxIdlePerEndpoint = 1
	client1.maxInFlightPerConn = 1

	mc1, err := client1.acquireMuxConn(context.Background(), ep, false)
	if err != nil {
		t.Fatalf("acquire mc1: %v", err)
	}
	mc2, err := client1.acquireMuxConn(context.Background(), ep, false)
	if err != nil {
		t.Fatalf("acquire mc2: %v", err)
	}
	if mc1 == mc2 {
		t.Fatalf("expected 2 distinct connections when maxInFlightPerConn=1")
	}
	client1.releaseMuxConn(mc1, false, false)
	client1.releaseMuxConn(mc2, false, false)
	if stats := client1.Stats(); stats.Connections != 1 || stats.Idle != 1 {
		t.Fatalf("MaxIdlePerEndpoint=1 stats = %+v, want 1 connection and 1 idle", stats)
	}
}
