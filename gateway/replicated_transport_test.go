package gateway

import (
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

type testAuthenticatedConnection struct {
	net.Conn
	identity rafttransport.PeerIdentity
}

type idleTestAddr string

func (address idleTestAddr) Network() string { return string(address) }
func (address idleTestAddr) String() string  { return string(address) }

type idleTestConn struct{}

func (idleTestConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (idleTestConn) Write(value []byte) (int, error)  { return len(value), nil }
func (idleTestConn) Close() error                     { return nil }
func (idleTestConn) LocalAddr() net.Addr              { return idleTestAddr("local") }
func (idleTestConn) RemoteAddr() net.Addr             { return idleTestAddr("remote") }
func (idleTestConn) SetDeadline(time.Time) error      { return nil }
func (idleTestConn) SetReadDeadline(time.Time) error  { return nil }
func (idleTestConn) SetWriteDeadline(time.Time) error { return nil }

type blockingTestConn struct {
	closed chan struct{}
	once   sync.Once
}

func newBlockingTestConn() *blockingTestConn {
	return &blockingTestConn{closed: make(chan struct{})}
}

func (c *blockingTestConn) Read([]byte) (int, error) {
	<-c.closed
	return 0, io.EOF
}
func (c *blockingTestConn) Write(value []byte) (int, error) {
	select {
	case <-c.closed:
		return 0, net.ErrClosed
	default:
		return len(value), nil
	}
}
func (c *blockingTestConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}
func (*blockingTestConn) LocalAddr() net.Addr              { return idleTestAddr("local") }
func (*blockingTestConn) RemoteAddr() net.Addr             { return idleTestAddr("remote") }
func (*blockingTestConn) SetDeadline(time.Time) error      { return nil }
func (*blockingTestConn) SetReadDeadline(time.Time) error  { return nil }
func (*blockingTestConn) SetWriteDeadline(time.Time) error { return nil }

func TestAuthenticatedReplicatedClientRejectsMissingTLSCapability(t *testing.T) {
	if _, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		Dial:              func(context.Context, string) (net.Conn, error) { return nil, nil },
		HandshakeDeadline: func() time.Time { return time.Now().Add(time.Second) },
		MaxConnections:    1, MaxPerEndpoint: 1, MaxIdlePerEndpoint: 1,
		MaxWaiters: 1, MaxIdleAge: time.Second, MaxLifetime: time.Minute,
	}); !errors.Is(err, ErrReplicatedTLSProfile) {
		t.Fatalf("missing TLS error = %v", err)
	}
}

func TestAuthenticatedReplicatedClientDefaultsAndBoundsControlReserve(t *testing.T) {
	authority := newGatewayTLSAuthority(t)
	profile := authority.profile(t, gatewayPeerIdentity(9, 17))
	options := AuthenticatedReplicatedClientOptions{
		TLS: profile, Dial: func(context.Context, string) (net.Conn, error) { return nil, errors.New("unused") },
		HandshakeDeadline: func() time.Time { return time.Now().Add(time.Second) },
		MaxConnections:    2, MaxPerEndpoint: 2, MaxIdlePerEndpoint: 1, MaxHandshakes: 2,
		MaxWaiters: 2, MaxIdleAge: time.Second, MaxLifetime: time.Minute,
	}
	client, err := NewAuthenticatedReplicatedClient(options)
	if err != nil {
		t.Fatal(err)
	}
	if stats := client.Stats(); stats.ReservedControlConnections != 1 || stats.ReservedControlHandshakes != 1 ||
		stats.ReservedControlWaiters != 1 {
		t.Fatalf("default reserves = %+v", stats)
	}
	_ = client.Close()
	options.ReservedControlConnections = options.MaxConnections
	if _, err = NewAuthenticatedReplicatedClient(options); !errors.Is(err, ErrReplicatedTLSProfile) {
		t.Fatalf("connection reserve bound = %v", err)
	}
	options.ReservedControlConnections = 1
	options.ReservedControlHandshakes = options.MaxHandshakes
	if _, err = NewAuthenticatedReplicatedClient(options); !errors.Is(err, ErrReplicatedTLSProfile) {
		t.Fatalf("handshake reserve bound = %v", err)
	}
	options.ReservedControlHandshakes = 1
	options.ReservedControlWaiters = options.MaxWaiters
	if _, err = NewAuthenticatedReplicatedClient(options); !errors.Is(err, ErrReplicatedTLSProfile) {
		t.Fatalf("waiter reserve bound = %v", err)
	}
}

func TestReplicatedCapabilityControlReserveClassification(t *testing.T) {
	for _, capability := range []serviceauthz.Capability{
		serviceauthz.CapabilitySchema,
		serviceauthz.CapabilityMembership,
		serviceauthz.CapabilityTopology,
		serviceauthz.CapabilityTransactionRecovery,
		serviceauthz.CapabilityRequestLedger,
		serviceauthz.CapabilityDataRead | serviceauthz.CapabilityTransactionRecovery,
	} {
		if !replicatedCapabilityUsesControlReserve(capability) {
			t.Fatalf("capability %d did not use the control reserve", capability)
		}
	}
	for _, capability := range []serviceauthz.Capability{
		0, serviceauthz.CapabilityDataRead, serviceauthz.CapabilityDataWrite,
		serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite,
	} {
		if replicatedCapabilityUsesControlReserve(capability) {
			t.Fatalf("data capability %d consumed the control reserve", capability)
		}
	}
}

func (connection *testAuthenticatedConnection) PeerIdentity() rafttransport.PeerIdentity {
	return connection.identity
}
func (*testAuthenticatedConnection) PeerKeyDigest() [32]byte { return [32]byte{} }
func (*testAuthenticatedConnection) TrafficClass() rafttransport.TrafficClass {
	return rafttransport.TrafficShardNative
}

func testPooledClient(t *testing.T, endpoint ReplicatedEndpoint, serve func(net.Conn)) (*AuthenticatedReplicatedClient, *atomic.Uint64) {
	t.Helper()
	var dials atomic.Uint64
	client := &AuthenticatedReplicatedClient{
		dial: func(context.Context, string) (net.Conn, error) {
			dials.Add(1)
			clientConn, serverConn := net.Pipe()
			go serve(serverConn)
			return clientConn, nil
		},
		authenticate: func(_ context.Context, raw net.Conn, node rafttransport.NodeID, class rafttransport.TrafficClass, _ rafttransport.DeadlineFunc) (rafttransport.PeerConnection, error) {
			if node != endpoint.Node || class != rafttransport.TrafficShardNative {
				return nil, errors.New("wrong capability")
			}
			return &testAuthenticatedConnection{Conn: raw, identity: rafttransport.PeerIdentity{Node: endpoint.Node}}, nil
		},
		handshakeDeadline: func() time.Time { return time.Now().Add(time.Second) },
		maxConnections:    1, maxPerEndpoint: 1, maxIdlePerEndpoint: 1, maxWaiters: 1,
		maxHandshakes: 1,
		maxIdleAge:    time.Minute, maxLifetime: time.Hour,
		wake: make(chan struct{}),
	}
	client.generation.Store(1)
	return client, &dials
}

func testCapacityClient(t *testing.T, maxConnections, controlReserve int) (*AuthenticatedReplicatedClient, *atomic.Uint64) {
	t.Helper()
	var dials atomic.Uint64
	client := &AuthenticatedReplicatedClient{
		dial: func(context.Context, string) (net.Conn, error) {
			dials.Add(1)
			return newBlockingTestConn(), nil
		},
		authenticate: func(_ context.Context, raw net.Conn, node rafttransport.NodeID, class rafttransport.TrafficClass, _ rafttransport.DeadlineFunc) (rafttransport.PeerConnection, error) {
			if class != rafttransport.TrafficShardNative {
				return nil, errors.New("wrong capability")
			}
			return &testAuthenticatedConnection{Conn: raw, identity: rafttransport.PeerIdentity{Node: node}}, nil
		},
		handshakeDeadline: func() time.Time { return time.Now().Add(time.Second) },
		maxConnections:    maxConnections, maxPerEndpoint: maxConnections, maxIdlePerEndpoint: 1,
		maxHandshakes: maxConnections, handshakeReserve: controlReserve,
		controlReserve: controlReserve, maxWaiters: maxConnections,
		maxIdleAge: time.Minute, maxLifetime: time.Hour,
		wake: make(chan struct{}),
	}
	client.generation.Store(1)
	t.Cleanup(func() { _ = client.Close() })
	return client, &dials
}

func testCapacityEndpoint(index byte) ReplicatedEndpoint {
	return ReplicatedEndpoint{
		Member: uint64(index) + 1, Node: rafttransport.NodeID{index + 1},
		StoreID: [16]byte{index + 1}, NodeIncarnation: 1,
		Address: "endpoint-" + strconv.Itoa(int(index)),
	}
}

func testLargeCapacityEndpoint(index int) ReplicatedEndpoint {
	value := uint64(index + 1)
	var node rafttransport.NodeID
	var store [16]byte
	for offset := 0; offset < 8; offset++ {
		node[offset] = byte(value >> (offset * 8))
		store[offset] = byte(value >> (offset * 8))
	}
	return ReplicatedEndpoint{
		Member: value, Node: node, StoreID: store, NodeIncarnation: 1,
		Address: "large-endpoint-" + strconv.Itoa(index),
	}
}

func testFullIdleClient(capacity int) (*AuthenticatedReplicatedClient, []ReplicatedEndpoint) {
	client := &AuthenticatedReplicatedClient{
		maxConnections: capacity, maxPerEndpoint: 1, maxIdlePerEndpoint: 1,
		maxHandshakes: capacity, maxWaiters: capacity,
		maxIdleAge: time.Hour, maxLifetime: time.Hour,
		wake: make(chan struct{}),
	}
	client.generation.Store(1)
	endpoints := make([]ReplicatedEndpoint, capacity*2)
	now := time.Now()
	for index := range endpoints {
		endpoints[index] = testLargeCapacityEndpoint(index)
		if index >= capacity {
			continue
		}
		physical := replicatedTransportEndpoint{node: endpoints[index].Node, address: endpoints[index].Address}
		mc := &pooledMuxReplicatedConn{
			conn:       &testAuthenticatedConnection{Conn: idleTestConn{}, identity: rafttransport.PeerIdentity{Node: physical.node}},
			endpoint:   physical,
			created:    now,
			generation: 1,
		}
		mc.lastUsed.Store(now.UnixNano())
		client.seedIdleMuxConnLocked(mc)
	}
	return client, endpoints
}

func TestAuthenticatedReplicatedClientEvictsGlobalOldestIdleOnEndpointChurn(t *testing.T) {
	client, dials := testCapacityClient(t, 4, 1)
	for index := byte(0); index < 64; index++ {
		mc, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(index), false)
		if err != nil {
			t.Fatalf("acquire endpoint %d: %v", index, err)
		}
		client.releaseMuxConn(mc, false, false)
	}
	stats := client.Stats()
	if dials.Load() != 64 || stats.Connections != 4 || stats.Idle != 4 || stats.IdleEvictions != 60 {
		t.Fatalf("churn stats = %+v dials=%d", stats, dials.Load())
	}
	mc, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(63), false)
	if err != nil {
		t.Fatal(err)
	}
	client.releaseMuxConn(mc, false, false)
	if dials.Load() != 64 || client.Stats().Reuses != 1 {
		t.Fatalf("hot endpoint was not reused: stats=%+v dials=%d", client.Stats(), dials.Load())
	}
}

func TestAuthenticatedReplicatedClientConstantTimeLRUAt4096Capacity(t *testing.T) {
	const capacity = 4096
	client, endpoints := testFullIdleClient(capacity)
	t.Cleanup(func() { _ = client.Close() })
	if stats := client.Stats(); stats.Idle != capacity || client.endpointCount != capacity || stats.Connections != capacity {
		t.Fatalf("initial capacity: idle=%d endpoints=%d total=%d", stats.Idle, client.endpointCount, stats.Connections)
	}
	now := time.Now()
	for index := 0; index < capacity; index++ {
		oldest := client.idleRingHead
		if oldest == nil || !client.evictOldestIdleLocked() || oldest.inRing ||
			oldest.ringPrev != nil || oldest.ringNext != nil || !oldest.removed {
			t.Fatalf("eviction %d left intrusive links", index)
		}
		endpoint := endpoints[capacity+index]
		physical := replicatedTransportEndpoint{node: endpoint.Node, address: endpoint.Address}
		mc := &pooledMuxReplicatedConn{
			conn:       &testAuthenticatedConnection{Conn: idleTestConn{}, identity: rafttransport.PeerIdentity{Node: physical.node}},
			endpoint:   physical,
			created:    now,
			generation: 1,
		}
		mc.lastUsed.Store(now.UnixNano())
		client.seedIdleMuxConnLocked(mc)
	}
	firstNew := replicatedTransportEndpoint{node: endpoints[capacity].Node, address: endpoints[capacity].Address}
	lastNew := replicatedTransportEndpoint{node: endpoints[2*capacity-1].Node, address: endpoints[2*capacity-1].Address}
	stats := client.Stats()
	if stats.IdleEvictions != capacity || stats.Connections != capacity || stats.Idle != capacity ||
		client.endpointCount != capacity || client.idleRingHead.endpoint != firstNew || client.idleRingTail.endpoint != lastNew {
		t.Fatalf("4096-capacity churn: stats=%+v endpoints=%d", stats, client.endpointCount)
	}
}

func TestAuthenticatedReplicatedClientControlProgressWhileDataSaturates(t *testing.T) {
	client, _ := testCapacityClient(t, 3, 1)
	first, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(1), false)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(2), false)
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, cancelWait := context.WithCancel(context.Background())
	waiting := make(chan error, 1)
	go func() {
		_, acquireErr := client.acquireMuxConn(waitCtx, testCapacityEndpoint(3), false)
		waiting <- acquireErr
	}()
	deadline := time.Now().Add(time.Second)
	for client.Stats().DataWaiters != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if stats := client.Stats(); stats.DataInUse != 2 || stats.DataWaiters != 1 ||
		stats.ReservedControlConnections != 1 || stats.ReservedControlHandshakes != 1 {
		t.Fatalf("data saturation stats = %+v", stats)
	}
	control, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(4), true)
	if err != nil {
		t.Fatalf("control acquire behind saturated data: %v", err)
	}
	if stats := client.Stats(); stats.Connections != 3 || stats.DataInUse != 2 {
		t.Fatalf("control progress stats = %+v", stats)
	}
	client.releaseMuxConn(control, true, false)
	cancelWait()
	if err := <-waiting; !errors.Is(err, context.Canceled) {
		t.Fatalf("data waiter cancellation = %v", err)
	}
	client.releaseMuxConn(first, false, false)
	client.releaseMuxConn(second, false, false)
	if stats := client.Stats(); stats.Waiters != 0 || stats.DataWaiters != 0 || stats.ControlWaiters != 0 || stats.DataInUse != 0 {
		t.Fatalf("settled stats = %+v", stats)
	}
}

func TestAuthenticatedReplicatedClientReservesControlHandshake(t *testing.T) {
	client, _ := testCapacityClient(t, 3, 1)
	entered := make(chan rafttransport.NodeID, 3)
	unblock := make(chan struct{})
	client.authenticate = func(_ context.Context, raw net.Conn, node rafttransport.NodeID, _ rafttransport.TrafficClass, _ rafttransport.DeadlineFunc) (rafttransport.PeerConnection, error) {
		entered <- node
		<-unblock
		return &testAuthenticatedConnection{Conn: raw, identity: rafttransport.PeerIdentity{Node: node}}, nil
	}
	type acquireResult struct {
		mc      *pooledMuxReplicatedConn
		control bool
		err     error
	}
	results := make(chan acquireResult, 4)
	for _, index := range []byte{1, 2, 3} {
		endpoint := testCapacityEndpoint(index)
		go func() {
			mc, err := client.acquireMuxConn(context.Background(), endpoint, false)
			results <- acquireResult{mc: mc, control: false, err: err}
		}()
	}
	for range 2 {
		<-entered
	}
	select {
	case node := <-entered:
		t.Fatalf("third data handshake consumed reserved slot: node=%x", node)
	case <-time.After(10 * time.Millisecond):
	}
	deadline := time.Now().Add(time.Second)
	for client.Stats().DataWaiters != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	controlEndpoint := testCapacityEndpoint(4)
	go func() {
		mc, err := client.acquireMuxConn(context.Background(), controlEndpoint, true)
		results <- acquireResult{mc: mc, control: true, err: err}
	}()
	select {
	case node := <-entered:
		if node != controlEndpoint.Node {
			t.Fatalf("reserved handshake went to node=%x want=%x", node, controlEndpoint.Node)
		}
	case <-time.After(time.Second):
		t.Fatal("control handshake did not enter reserved slot")
	}
	if stats := client.Stats(); stats.Handshakes != 3 || stats.DataInUse != 2 || stats.Waiters != 1 {
		t.Fatalf("reserved handshake stats = %+v", stats)
	}
	close(unblock)
	for range 4 {
		result := <-results
		if result.err != nil {
			t.Fatal(result.err)
		}
		client.releaseMuxConn(result.mc, result.control, false)
	}
	if stats := client.Stats(); stats.Handshakes != 0 || stats.Waiters != 0 || stats.DataInUse != 0 {
		t.Fatalf("completed reserved handshake stats = %+v", stats)
	}
}

func TestAuthenticatedReplicatedClientControlWaitCancellationStats(t *testing.T) {
	client, _ := testCapacityClient(t, 2, 1)
	data, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(1), false)
	if err != nil {
		t.Fatal(err)
	}
	control, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(2), true)
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, acquireErr := client.acquireMuxConn(waitCtx, testCapacityEndpoint(3), true)
		result <- acquireErr
	}()
	deadline := time.Now().Add(time.Second)
	for client.Stats().ControlWaiters != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if stats := client.Stats(); stats.ControlWaiters != 1 || stats.DataWaiters != 0 {
		t.Fatalf("control waiter stats = %+v", stats)
	}
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("control waiter cancellation = %v", err)
	}
	client.releaseMuxConn(control, true, false)
	client.releaseMuxConn(data, false, false)
	if stats := client.Stats(); stats.Waiters != 0 || stats.ControlWaiters != 0 || stats.DataWaiters != 0 {
		t.Fatalf("canceled waiter remained: %+v", stats)
	}
}

func TestAuthenticatedReplicatedClientReservesControlWaiter(t *testing.T) {
	client, _ := testCapacityClient(t, 2, 1)
	client.waiterReserve = 1
	data, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(1), false)
	if err != nil {
		t.Fatal(err)
	}
	control, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(2), true)
	if err != nil {
		t.Fatal(err)
	}

	dataWaitCtx, cancelDataWait := context.WithCancel(context.Background())
	dataWait := make(chan error, 1)
	go func() {
		_, acquireErr := client.acquireMuxConn(dataWaitCtx, testCapacityEndpoint(3), false)
		dataWait <- acquireErr
	}()
	deadline := time.Now().Add(time.Second)
	for client.Stats().DataWaiters != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if stats := client.Stats(); stats.Waiters != 1 || stats.DataWaiters != 1 ||
		stats.ReservedControlWaiters != 1 {
		t.Fatalf("reserved waiter setup = %+v", stats)
	}
	rejectedCtx, cancelRejected := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelRejected()
	if _, err = client.acquireMuxConn(rejectedCtx, testCapacityEndpoint(4), false); !errors.Is(err, ErrReplicatedTransportBound) {
		t.Fatalf("data consumed reserved control waiter: %v", err)
	}

	type acquireResult struct {
		mc  *pooledMuxReplicatedConn
		err error
	}
	recoveryWait := make(chan acquireResult, 1)
	go func() {
		mc, acquireErr := client.acquireMuxConn(context.Background(), testCapacityEndpoint(5), true)
		recoveryWait <- acquireResult{mc: mc, err: acquireErr}
	}()
	deadline = time.Now().Add(time.Second)
	for client.Stats().ControlWaiters != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if stats := client.Stats(); stats.Waiters != 2 || stats.DataWaiters != 1 || stats.ControlWaiters != 1 {
		t.Fatalf("recovery waiter did not enter reserve: %+v", stats)
	}

	client.releaseMuxConn(control, true, false)
	select {
	case result := <-recoveryWait:
		if result.err != nil {
			t.Fatalf("recovery waiter failed after capacity release: %v", result.err)
		}
		client.releaseMuxConn(result.mc, true, false)
	case <-time.After(time.Second):
		t.Fatal("recovery waiter did not progress through reserved admission")
	}
	cancelDataWait()
	if err := <-dataWait; !errors.Is(err, context.Canceled) {
		t.Fatalf("data waiter cancellation = %v", err)
	}
	client.releaseMuxConn(data, false, false)
	if stats := client.Stats(); stats.Waiters != 0 || stats.ControlWaiters != 0 || stats.DataWaiters != 0 || stats.DataInUse != 0 {
		t.Fatalf("settled stats = %+v", stats)
	}
}

func TestAuthenticatedReplicatedClientHardHandshakeBoundAndStats(t *testing.T) {
	route, _, _ := testReplicatedRouteCommand(t)
	entered := make(chan struct{}, 2)
	unblock := make(chan struct{})
	client := &AuthenticatedReplicatedClient{
		dial: func(context.Context, string) (net.Conn, error) {
			return newBlockingTestConn(), nil
		},
		authenticate: func(_ context.Context, raw net.Conn, node rafttransport.NodeID, _ rafttransport.TrafficClass, _ rafttransport.DeadlineFunc) (rafttransport.PeerConnection, error) {
			entered <- struct{}{}
			<-unblock
			return &testAuthenticatedConnection{Conn: raw,
				identity: rafttransport.PeerIdentity{Node: node}}, nil
		},
		handshakeDeadline: func() time.Time { return time.Now().Add(time.Second) },
		maxConnections:    2, maxPerEndpoint: 1, maxIdlePerEndpoint: 0,
		maxHandshakes: 1, maxWaiters: 1, maxIdleAge: time.Minute,
		maxLifetime: time.Hour,
		wake:        make(chan struct{}),
	}
	client.generation.Store(1)
	t.Cleanup(func() { _ = client.Close() })
	results := make(chan *pooledMuxReplicatedConn, 2)
	errs := make(chan error, 2)
	for _, endpoint := range route.Replicas[:2] {
		endpoint := endpoint
		go func() {
			mc, err := client.acquireMuxConn(context.Background(), endpoint, false)
			results <- mc
			errs <- err
		}()
		if endpoint.Member == route.Replicas[0].Member {
			<-entered
		}
	}
	deadline := time.Now().Add(time.Second)
	for client.Stats().Waiters != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	stats := client.Stats()
	if stats.Handshakes != 1 || stats.PeakHandshakes != 1 || stats.Waiters != 1 {
		t.Fatalf("bounded handshake stats = %+v", stats)
	}
	close(unblock)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
		client.releaseMuxConn(<-results, false, true)
	}
	stats = client.Stats()
	if stats.Handshakes != 0 || stats.PeakHandshakes != 1 || stats.Connections != 0 {
		t.Fatalf("completed handshake stats = %+v", stats)
	}
}

func TestAuthenticatedReplicatedClientReusesMuxStreamAndPoisonsIdentityMismatch(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	endpoint := route.Replicas[0]
	state := states[endpoint.Address]
	var responses atomic.Uint64
	client, rawDials := testPooledClient(t, endpoint, func(server net.Conn) {
		defer server.Close()
		for {
			streamID, _, err := shardservice.DecodeReplicatedMuxRequest(server)
			if err != nil {
				return
			}
			current := state
			if responses.Add(1) == 3 {
				current.Fence.NodeIncarnation++
			}
			if err := shardservice.EncodeReplicatedMuxResponse(server, streamID, &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: current}); err != nil {
				return
			}
		}
	})
	defer client.Close()
	request := &shardservice.ReplicatedRequest{Operation: shardservice.ReplicatedProbe,
		Fence: shardservice.ReplicatedFence{Group: route.Group, AllocationGeneration: route.AllocationGeneration,
			Command: route.Command}}
	for attempt := 0; attempt < 2; attempt++ {
		requestCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		if _, err := client.DoReplicated(requestCtx, endpoint, request); err != nil {
			cancel()
			t.Fatal(err)
		}
		cancel()
	}
	if rawDials.Load() != 1 || client.Stats().Reuses != 1 {
		t.Fatalf("dials=%d stats=%+v", rawDials.Load(), client.Stats())
	}
	if _, err := client.DoReplicated(context.Background(), endpoint, request); !errors.Is(err, ErrReplicatedRoute) {
		t.Fatalf("identity mismatch error = %v", err)
	}
	stats := client.Stats()
	if stats.Connections != 0 || stats.Idle != 0 || stats.Poisoned != 1 {
		t.Fatalf("poison stats = %+v", stats)
	}
}

func TestAuthenticatedReplicatedClientHardWaiterBound(t *testing.T) {
	client, _ := testCapacityClient(t, 1, 0)
	first, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(1), false)
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithCancel(context.Background())
	waiting := make(chan error, 1)
	go func() { _, err := client.acquireMuxConn(waitCtx, testCapacityEndpoint(2), false); waiting <- err }()
	for client.Stats().Waiters != 1 {
		time.Sleep(time.Millisecond)
	}
	if _, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(3), false); !errors.Is(err, ErrReplicatedTransportBound) {
		t.Fatalf("bound error = %v", err)
	}
	cancel()
	if err := <-waiting; !errors.Is(err, context.Canceled) {
		t.Fatalf("wait error = %v", err)
	}
	client.releaseMuxConn(first, false, true)
}

func TestAuthenticatedReplicatedClientCloseWakesWaiterAndRefusesReuse(t *testing.T) {
	client, _ := testCapacityClient(t, 1, 0)
	checkedOut, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(1), false)
	if err != nil {
		t.Fatal(err)
	}
	waiting := make(chan error, 1)
	go func() {
		_, err := client.acquireMuxConn(context.Background(), testCapacityEndpoint(2), false)
		waiting <- err
	}()
	for client.Stats().Waiters != 1 {
		time.Sleep(time.Millisecond)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-waiting; !errors.Is(err, ErrReplicatedTLSProfile) {
		t.Fatalf("waiter close error = %v", err)
	}
	client.releaseMuxConn(checkedOut, false, false)
	if stats := client.Stats(); stats.Connections != 0 || stats.Idle != 0 || stats.Waiters != 0 {
		t.Fatalf("closed stats = %+v", stats)
	}
}

func TestAuthenticatedReplicatedClientSharesPhysicalNodeAcrossShardFences(t *testing.T) {
	route, _, _ := testReplicatedRouteCommand(t)
	first := route.Replicas[0]
	second := first
	second.Member++
	second.StoreID[0]++
	second.NodeIncarnation++
	block := make(chan struct{})
	client, dials := testPooledClient(t, first, func(server net.Conn) { <-block; _ = server.Close() })
	defer client.Close()
	mc, err := client.acquireMuxConn(context.Background(), first, false)
	if err != nil {
		t.Fatal(err)
	}
	client.releaseMuxConn(mc, false, false)
	reused, err := client.acquireMuxConn(context.Background(), second, false)
	if err != nil {
		t.Fatal(err)
	}
	if reused != mc || dials.Load() != 1 {
		t.Fatalf("mc=%p reused=%p dials=%d", mc, reused, dials.Load())
	}
	client.releaseMuxConn(reused, false, true)
	close(block)
}

func TestAuthenticatedReplicatedClientCloseRejectsHandshakeCompletedAfterReturn(t *testing.T) {
	testBlockedAuthenticatedPublish(t, false)
}

func TestAuthenticatedReplicatedClientRotateRejectsOldHandshakeCompletedAfterReturn(t *testing.T) {
	testBlockedAuthenticatedPublish(t, true)
}

func TestAuthenticatedReplicatedClientRotateClosesCheckedOutOldGeneration(t *testing.T) {
	authority := newGatewayTLSAuthority(t)
	identity := gatewayPeerIdentity(13, 51)
	profile := authority.profile(t, identity)
	replacement := authority.profile(t, identity)
	peerDone := make(chan struct{})
	client, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS: profile,
		Dial: func(context.Context, string) (net.Conn, error) {
			local, peer := net.Pipe()
			go func() { defer close(peerDone); defer peer.Close(); _, _ = io.Copy(io.Discard, peer) }()
			return local, nil
		},
		HandshakeDeadline: func() time.Time { return time.Now().Add(time.Second) },
		MaxConnections:    1, MaxPerEndpoint: 1, MaxIdlePerEndpoint: 1,
		MaxWaiters: 1, MaxIdleAge: time.Minute, MaxLifetime: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.authenticate = func(_ context.Context, raw net.Conn, node rafttransport.NodeID, _ rafttransport.TrafficClass, _ rafttransport.DeadlineFunc) (rafttransport.PeerConnection, error) {
		return &testAuthenticatedConnection{Conn: raw, identity: rafttransport.PeerIdentity{Node: node}}, nil
	}
	endpoint := ReplicatedEndpoint{Member: 1, Node: identity.Node, StoreID: [16]byte{1}, NodeIncarnation: 1, Address: "active"}
	mc, err := client.acquireMuxConn(context.Background(), endpoint, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.RotateTLS(replacement); err != nil {
		t.Fatal(err)
	}
	select {
	case <-peerDone:
	case <-time.After(time.Second):
		t.Fatal("rotation returned before old active stream closed")
	}
	if _, err := mc.conn.Write([]byte{1}); err == nil {
		t.Fatal("old active stream remained writable after rotation")
	}
	client.releaseMuxConn(mc, false, true)
}

func testBlockedAuthenticatedPublish(t *testing.T, rotate bool) {
	t.Helper()
	authority := newGatewayTLSAuthority(t)
	identity := gatewayPeerIdentity(11, 31)
	profile := authority.profile(t, identity)
	replacement := authority.profile(t, identity)
	peerDone := make(chan struct{})
	client, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS: profile,
		Dial: func(context.Context, string) (net.Conn, error) {
			local, peer := net.Pipe()
			go func() { defer close(peerDone); defer peer.Close(); var one [1]byte; _, _ = peer.Read(one[:]) }()
			return local, nil
		},
		HandshakeDeadline: func() time.Time { return time.Now().Add(time.Second) },
		MaxConnections:    1, MaxPerEndpoint: 1, MaxIdlePerEndpoint: 1,
		MaxWaiters: 1, MaxIdleAge: time.Minute, MaxLifetime: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	entered := make(chan struct{})
	unblock := make(chan struct{})
	client.authenticate = func(_ context.Context, raw net.Conn, node rafttransport.NodeID, class rafttransport.TrafficClass, _ rafttransport.DeadlineFunc) (rafttransport.PeerConnection, error) {
		close(entered)
		<-unblock
		return &testAuthenticatedConnection{Conn: raw, identity: rafttransport.PeerIdentity{Node: node}}, nil
	}
	endpoint := ReplicatedEndpoint{Member: 1, Node: identity.Node, StoreID: [16]byte{1}, NodeIncarnation: 1, Address: "blocked"}
	result := make(chan error, 1)
	go func() { _, err := client.acquireMuxConn(context.Background(), endpoint, false); result <- err }()
	<-entered
	if rotate {
		if err := client.RotateTLS(replacement); err != nil {
			t.Fatal(err)
		}
	} else if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	close(unblock)
	if err := <-result; !errors.Is(err, ErrReplicatedTLSProfile) {
		t.Fatalf("late authentication error = %v", err)
	}
	if stats := client.Stats(); stats.Connections != 0 || stats.Idle != 0 {
		t.Fatalf("late authentication published: %+v", stats)
	}
	select {
	case <-peerDone:
	case <-time.After(time.Second):
		t.Fatal("rejected authenticated connection remained open")
	}
}

func TestAuthenticatedReplicatedClientNoMissedWakeupOnPoisonedRelease(t *testing.T) {
	endpoint := ReplicatedEndpoint{Member: 1, Node: [16]byte{11}, StoreID: [16]byte{12}, NodeIncarnation: 1, Address: "poison-wake"}
	client := &AuthenticatedReplicatedClient{
		dial: func(context.Context, string) (net.Conn, error) { return newBlockingTestConn(), nil },
		authenticate: func(_ context.Context, raw net.Conn, node rafttransport.NodeID, _ rafttransport.TrafficClass, _ rafttransport.DeadlineFunc) (rafttransport.PeerConnection, error) {
			return &testAuthenticatedConnection{Conn: raw, identity: rafttransport.PeerIdentity{Node: node}}, nil
		},
		handshakeDeadline:  func() time.Time { return time.Now().Add(time.Second) },
		maxConnections:     4,
		maxPerEndpoint:     2,
		maxIdlePerEndpoint: 0,
		maxHandshakes:      4,
		controlReserve:     1,
		handshakeReserve:   1,
		waiterReserve:      1,
		maxWaiters:         32,
		maxIdleAge:         time.Minute,
		maxLifetime:        time.Hour,
		wake:               make(chan struct{}),
	}
	client.generation.Store(1)
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				control := (id+i)%5 == 0
				mc, err := client.acquireMuxConn(ctx, endpoint, control)
				if err != nil {
					errCh <- err
					return
				}
				client.releaseMuxConn(mc, control, true)
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("missed wakeup or acquire failure: %v", err)
	}
	if stats := client.Stats(); stats.Connections != 0 || stats.Waiters != 0 || stats.DataInUse != 0 {
		t.Fatalf("post-stress stats = %+v, want zero active/waiters", stats)
	}
}

func TestAuthenticatedReplicatedClientExpiredIdlePrunesEmptyEndpoint(t *testing.T) {
	endpoint := ReplicatedEndpoint{Member: 1, Node: [16]byte{21}, StoreID: [16]byte{22}, NodeIncarnation: 1, Address: "expire-prune"}
	physical := replicatedTransportEndpoint{node: endpoint.Node, address: endpoint.Address}
	dialErr := errors.New("dial failed")
	client := &AuthenticatedReplicatedClient{
		dial:               func(context.Context, string) (net.Conn, error) { return nil, dialErr },
		handshakeDeadline:  func() time.Time { return time.Now().Add(time.Second) },
		maxConnections:     4,
		maxPerEndpoint:     2,
		maxIdlePerEndpoint: 2,
		maxHandshakes:      4,
		maxWaiters:         0,
		maxIdleAge:         10 * time.Millisecond,
		maxLifetime:        time.Hour,
		wake:               make(chan struct{}),
	}
	client.generation.Store(1)
	t.Cleanup(func() { _ = client.Close() })

	expired := &pooledMuxReplicatedConn{
		conn:       &testAuthenticatedConnection{Conn: idleTestConn{}, identity: rafttransport.PeerIdentity{Node: physical.node}},
		endpoint:   physical,
		created:    time.Now().Add(-time.Second),
		generation: 1,
	}
	expired.lastUsed.Store(time.Now().Add(-time.Second).UnixNano())
	client.mu.Lock()
	client.seedIdleMuxConnLocked(expired)
	client.mu.Unlock()

	if _, err := client.acquireMuxConn(context.Background(), endpoint, false); !errors.Is(err, dialErr) {
		t.Fatalf("acquire after expiry = %v, want %v", err, dialErr)
	}
	client.mu.Lock()
	epCount := client.endpointCount
	client.mu.Unlock()
	if epCount != 0 {
		t.Fatalf("endpointCount after expired idle prune = %d, want 0", epCount)
	}
	if ep := client.lookupEndpoint(physical); ep != nil {
		t.Fatalf("expired endpoint still present in shard map")
	}
}

func TestAuthenticatedReplicatedClientControlReserveStress(t *testing.T) {
	var failCounter atomic.Uint64
	client := &AuthenticatedReplicatedClient{
		dial: func(context.Context, string) (net.Conn, error) {
			if failCounter.Add(1)%11 == 0 {
				return nil, errors.New("transient dial failure")
			}
			return newBlockingTestConn(), nil
		},
		authenticate: func(_ context.Context, raw net.Conn, node rafttransport.NodeID, _ rafttransport.TrafficClass, _ rafttransport.DeadlineFunc) (rafttransport.PeerConnection, error) {
			return &testAuthenticatedConnection{Conn: raw, identity: rafttransport.PeerIdentity{Node: node}}, nil
		},
		handshakeDeadline:  func() time.Time { return time.Now().Add(time.Second) },
		maxConnections:     6,
		maxPerEndpoint:     4,
		maxIdlePerEndpoint: 2,
		maxHandshakes:      4,
		controlReserve:     2,
		handshakeReserve:   1,
		waiterReserve:      2,
		maxWaiters:         24,
		maxIdleAge:         time.Minute,
		maxLifetime:        time.Hour,
		wake:               make(chan struct{}),
	}
	client.generation.Store(1)
	t.Cleanup(func() { _ = client.Close() })

	endpoints := make([]ReplicatedEndpoint, 4)
	for i := range endpoints {
		endpoints[i] = testLargeCapacityEndpoint(i + 100)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 120; i++ {
				ep := endpoints[(id+i)%len(endpoints)]
				control := (id+i)%4 == 0
				mc, err := client.acquireMuxConn(ctx, ep, control)
				if err != nil {
					continue
				}
				poison := (id+i)%7 == 0
				client.releaseMuxConn(mc, control, poison)
			}
		}(g)
	}
	wg.Wait()

	stats := client.Stats()
	if stats.DataInUse != 0 || stats.Waiters != 0 || stats.Handshakes != 0 {
		t.Fatalf("post-stress stats = %+v, want zero DataInUse/Waiters/Handshakes", stats)
	}
	if gotGlobal := client.dataActiveConns.Load(); gotGlobal != 0 {
		t.Fatalf("global dataActiveConns = %d, want 0", gotGlobal)
	}
}

func BenchmarkAuthenticatedReplicatedPoolAcquireRelease(b *testing.B) {
	endpoint := ReplicatedEndpoint{Member: 1, Node: [16]byte{1}, StoreID: [16]byte{2}, NodeIncarnation: 3, Address: "fixed"}
	physical := replicatedTransportEndpoint{node: endpoint.Node, address: endpoint.Address}
	now := time.Now()
	mc := &pooledMuxReplicatedConn{
		conn:       &testAuthenticatedConnection{Conn: idleTestConn{}},
		endpoint:   physical,
		created:    now,
		generation: 1,
	}
	mc.lastUsed.Store(now.UnixNano())
	client := &AuthenticatedReplicatedClient{
		maxConnections: 1, maxPerEndpoint: 1, maxIdlePerEndpoint: 1,
		maxIdleAge: time.Hour, maxLifetime: time.Hour,
		wake: make(chan struct{}),
	}
	client.generation.Store(1)
	client.seedIdleMuxConnLocked(mc)
	b.ReportAllocs()
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		acquired, _ := client.acquireMuxConn(context.Background(), endpoint, false)
		client.releaseMuxConn(acquired, false, false)
	}
}

func BenchmarkAuthenticatedReplicatedPoolAcquireReleaseParallel16Endpoints(b *testing.B) {
	const numEndpoints = 16
	const connsPerEndpoint = 4
	client := &AuthenticatedReplicatedClient{
		maxConnections:     numEndpoints*connsPerEndpoint + 1,
		maxPerEndpoint:     connsPerEndpoint,
		maxIdlePerEndpoint: connsPerEndpoint,
		maxHandshakes:      numEndpoints*connsPerEndpoint + 1,
		controlReserve:     1,
		maxIdleAge:         time.Hour,
		maxLifetime:        time.Hour,
		wake:               make(chan struct{}),
	}
	client.generation.Store(1)
	endpoints := make([]ReplicatedEndpoint, numEndpoints)
	now := time.Now()
	for i := 0; i < numEndpoints; i++ {
		endpoints[i] = testLargeCapacityEndpoint(i)
		physical := replicatedTransportEndpoint{node: endpoints[i].Node, address: endpoints[i].Address}
		for c := 0; c < connsPerEndpoint; c++ {
			mc := &pooledMuxReplicatedConn{
				conn:       &testAuthenticatedConnection{Conn: idleTestConn{}, identity: rafttransport.PeerIdentity{Node: physical.node}},
				endpoint:   physical,
				created:    now,
				generation: 1,
			}
			mc.lastUsed.Store(now.UnixNano())
			client.seedIdleMuxConnLocked(mc)
		}
	}
	b.Cleanup(func() { _ = client.Close() })
	var workerSeq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		epIdx := int(workerSeq.Add(1)-1) % numEndpoints
		ep := endpoints[epIdx]
		ctx := context.Background()
		for pb.Next() {
			acquired, err := client.acquireMuxConn(ctx, ep, false)
			if err != nil {
				b.Errorf("acquire failed: %v", err)
				return
			}
			client.releaseMuxConn(acquired, false, false)
		}
	})
}

func BenchmarkAuthenticatedReplicatedPoolChurnAt4096Capacity(b *testing.B) {
	const capacity = 4096
	client, endpoints := testFullIdleClient(capacity)
	b.Cleanup(func() { _ = client.Close() })
	now := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		client.mu.Lock()
		client.evictOldestIdleLocked()
		endpoint := endpoints[capacity+(index&(capacity-1))]
		mc := &pooledMuxReplicatedConn{
			conn:       &testAuthenticatedConnection{Conn: idleTestConn{}, identity: rafttransport.PeerIdentity{Node: endpoint.Node}},
			endpoint:   replicatedTransportEndpoint{node: endpoint.Node, address: endpoint.Address},
			created:    now,
			generation: 1,
		}
		mc.lastUsed.Store(now.UnixNano())
		client.seedIdleMuxConnLocked(mc)
		client.mu.Unlock()
	}
}
