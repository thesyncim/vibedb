package shardservice

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

type countingConn struct {
	net.Conn
	readBytes  atomic.Int64
	writeBytes atomic.Int64
}

func (c *countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.readBytes.Add(int64(n))
	}
	return n, err
}

func (c *countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.writeBytes.Add(int64(n))
	}
	return n, err
}

type muxTestOwner struct {
	mu           sync.RWMutex
	state        raftservice.ServingState
	readCalls    atomic.Uint64
	readHook     func(ctx context.Context, req raftservice.PointReadRequest) (raftservice.PointReadResult, error)
	proposeCalls atomic.Uint64
}

func (o *muxTestOwner) currentState() raftservice.ServingState {
	o.mu.RLock()
	st := o.state
	o.mu.RUnlock()
	return st
}

func (o *muxTestOwner) setState(st raftservice.ServingState) {
	o.mu.Lock()
	o.state = st
	o.mu.Unlock()
}

func (o *muxTestOwner) setReadHook(hook func(context.Context, raftservice.PointReadRequest) (raftservice.PointReadResult, error)) {
	o.mu.Lock()
	o.readHook = hook
	o.mu.Unlock()
}

func (o *muxTestOwner) Probe(_ context.Context, _ raftmember.GroupKey) (raftservice.ServingState, error) {
	return o.currentState(), nil
}

func (o *muxTestOwner) SubmitOwned(_ context.Context, _ raftservice.ServingFence, _ []byte) (raftservice.Result, error) {
	o.proposeCalls.Add(1)
	return raftservice.Result{State: o.currentState()}, nil
}

func (o *muxTestOwner) ApplyMembership(_ context.Context, _ raftservice.MembershipRequest) error {
	return nil
}

func (o *muxTestOwner) ReadPoint(
	ctx context.Context,
	req raftservice.PointReadRequest,
) (raftservice.PointReadResult, raftservice.PointReadLease, error) {
	o.readCalls.Add(1)
	o.mu.RLock()
	hook := o.readHook
	o.mu.RUnlock()
	if hook != nil {
		res, err := hook(ctx, req)
		return res, nil, err
	}
	st := o.currentState()
	if req.Fence.Term != st.Status.Term || req.Fence.AllocationGeneration != st.Identity.AllocationGeneration {
		return raftservice.PointReadResult{State: st}, nil, raftservice.ErrServingFence
	}
	return raftservice.PointReadResult{
		State:   st,
		Applied: st.Status.Applied,
		Found:   true,
		Value:   append([]byte("val:"), req.Key...),
	}, nil, nil
}

func (o *muxTestOwner) ReadTransaction(_ context.Context, _ raftservice.TransactionReadRequest) (raftservice.TransactionReadResult, raftservice.TransactionReadLease, error) {
	return raftservice.TransactionReadResult{}, nil, nil
}

func (o *muxTestOwner) ReadRequestLedger(_ context.Context, _ raftservice.RequestLedgerReadRequest) (raftservice.RequestLedgerReadResult, raftservice.RequestLedgerReadLease, error) {
	return raftservice.RequestLedgerReadResult{}, nil, nil
}

func (o *muxTestOwner) ReadExecutionPin(_ context.Context, _ raftservice.ExecutionPinReadRequest) (raftservice.ExecutionPinReadResult, raftservice.ExecutionPinReadLease, error) {
	return raftservice.ExecutionPinReadResult{}, nil, nil
}

func (o *muxTestOwner) ReadRouteGate(_ context.Context, _ raftservice.RouteGateReadRequest) (raftservice.RouteGateReadResult, raftservice.RouteGateReadLease, error) {
	return raftservice.RouteGateReadResult{}, nil, nil
}

func startMuxTestServer(t testing.TB, owner replicatedOwner) (string, *ReplicatedServer, func()) {
	t.Helper()
	server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, 10*time.Second)
	if err != nil {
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
		_ = server.ServeLoopbackDevelopment(ctx, ln, 64)
	}()
	cleanup := func() {
		cancel()
		_ = ln.Close()
		<-done
	}
	return ln.Addr().String(), server, cleanup
}

func testMuxPointReadRequest(state raftservice.ServingState, key []byte) *ReplicatedRequest {
	return &ReplicatedRequest{
		Operation: ReplicatedReadLeader,
		Fence: ReplicatedFence{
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

func TestReplicatedMuxWireRoundTripAndExactParity(t *testing.T) {
	state := testReplicatedServingState()
	req := testMuxPointReadRequest(state, []byte("alpha-key"))
	req.Authority = serviceauthz.Authority{Node: rafttransport.NodeID{7}, Generation: 3}
	req.Capability = serviceauthz.CapabilityDataRead

	// 1. Full multiplexed request ('X') round-trip.
	var enc FrameEncoder
	var fullBuf bytes.Buffer
	if err := enc.EncodeReplicatedMuxRequest(&fullBuf, 42, 7, req); err != nil {
		t.Fatalf("EncodeReplicatedMuxRequest: %v", err)
	}
	routes := newServerRouteTable(16)
	dec, _, _, _, err := decodeReplicatedMuxRequestInto(&fullBuf, nil, routes, nil, false)
	if err != nil {
		t.Fatalf("decodeReplicatedMuxRequestInto full: %v", err)
	}
	if dec.streamID != 42 || dec.registerHandle != 7 || dec.unknownHandle || dec.request == nil {
		t.Fatalf("unexpected decoded full mux header: %+v", dec)
	}
	if dec.request.Fence != req.Fence || dec.request.Authority != req.Authority ||
		dec.request.Capability != req.Capability || !bytes.Equal(dec.request.Key, req.Key) {
		t.Fatalf("full mux request mismatch: got %+v, want %+v", dec.request, req)
	}

	// Register handle 7 and round-trip compact request ('C').
	routes.register(7, routeKeyFromRequest(req))
	var compactBuf bytes.Buffer
	if err := enc.EncodeReplicatedMuxCompactRequest(&compactBuf, 99, 7, req); err != nil {
		t.Fatalf("EncodeReplicatedMuxCompactRequest: %v", err)
	}
	decC, _, _, _, err := decodeReplicatedMuxRequestInto(&compactBuf, nil, routes, nil, false)
	if err != nil {
		t.Fatalf("decodeReplicatedMuxRequestInto compact: %v", err)
	}
	if decC.streamID != 99 || decC.routeHandle != 7 || decC.unknownHandle || decC.request == nil {
		t.Fatalf("unexpected decoded compact mux header: %+v", decC)
	}
	if decC.request.Fence != req.Fence || decC.request.Authority != req.Authority ||
		decC.request.Capability != req.Capability || !bytes.Equal(decC.request.Key, req.Key) ||
		decC.request.Relation != req.Relation || decC.request.MinimumApplied != req.MinimumApplied ||
		decC.request.MaxValueBytes != req.MaxValueBytes {
		t.Fatalf("compact mux request mismatch: got %+v, want %+v", decC.request, req)
	}

	// 2. Compact response ('Z') exact parity with ReplicatedResponse.
	wantResp := &ReplicatedResponse{
		Kind:        ReplicatedReadFound,
		HasState:    true,
		State:       replicatedWireState(state),
		ReadApplied: state.Status.Applied,
		Value:       []byte("hello-compact-value"),
	}
	var respBuf bytes.Buffer
	if err := enc.EncodeReplicatedMuxCompactResponse(&respBuf, 99, muxFlagRouteRegistered, req.Fence, wantResp); err != nil {
		t.Fatalf("EncodeReplicatedMuxCompactResponse: %v", err)
	}
	raw := respBuf.Bytes()
	if raw[0] != tagReplicatedMuxCompactResp {
		t.Fatalf("compact response tag = %q, want %q", raw[0], tagReplicatedMuxCompactResp)
	}
	// Strip 5B frame header + 5B (version + streamID) prefix.
	flags, gotResp, err := decodeReplicatedMuxCompactResponsePayload(raw[10:], req.Fence, 4096, true)
	if err != nil {
		t.Fatalf("decodeReplicatedMuxCompactResponsePayload: %v", err)
	}
	if flags&muxFlagRouteRegistered == 0 {
		t.Fatalf("expected muxFlagRouteRegistered, got %b", flags)
	}
	if gotResp.Kind != wantResp.Kind || gotResp.HasState != wantResp.HasState ||
		gotResp.State != wantResp.State || gotResp.ReadApplied != wantResp.ReadApplied ||
		!bytes.Equal(gotResp.Value, wantResp.Value) {
		t.Fatalf("compact response parity mismatch:\n got %+v\nwant %+v", gotResp, wantResp)
	}
}

func TestReplicatedMuxConcurrentZeroHOLBlocking(t *testing.T) {
	state := testReplicatedServingState()
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})

	owner := &muxTestOwner{
		state: state,
		readHook: func(ctx context.Context, req raftservice.PointReadRequest) (raftservice.PointReadResult, error) {
			if bytes.Equal(req.Key, []byte("slow-key")) {
				close(slowStarted)
				select {
				case <-releaseSlow:
				case <-ctx.Done():
					return raftservice.PointReadResult{}, ctx.Err()
				}
			}
			st := state
			return raftservice.PointReadResult{
				State:   st,
				Applied: st.Status.Applied,
				Found:   true,
				Value:   append([]byte("ok:"), req.Key...),
			}, nil
		},
	}

	addr, _, cleanup := startMuxTestServer(t, owner)
	defer cleanup()

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{MaxInFlight: 128})
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	defer mux.Close()

	// Warm up RouteHandle registration with one fast call.
	warmResp, err := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("warm")))
	if err != nil || !bytes.Equal(warmResp.Value, []byte("ok:warm")) {
		t.Fatalf("warm call failed: resp=%+v err=%v", warmResp, err)
	}

	// Launch 1 slow stream that blocks on the server.
	slowErrCh := make(chan error, 1)
	slowRespCh := make(chan *ReplicatedResponse, 1)
	go func() {
		resp, callErr := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("slow-key")))
		if callErr != nil {
			slowErrCh <- callErr
			return
		}
		slowRespCh <- resp
	}()

	select {
	case <-slowStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("slow stream did not reach server")
	}

	// Launch 64 concurrent fast streams over the EXACT SAME single TCP connection.
	// ALL 64 must complete out-of-order while slow-key is still blocked (proving zero HOL blocking).
	const workers = 64
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := []byte(fmt.Sprintf("fast-%02d", id))
			want := append([]byte("ok:"), key...)
			resp, callErr := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, key))
			if callErr != nil {
				errs <- fmt.Errorf("worker %d: %w", id, callErr)
				return
			}
			if !bytes.Equal(resp.Value, want) {
				errs <- fmt.Errorf("worker %d: got %q, want %q", id, resp.Value, want)
			}
		}(i)
	}

	fastDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(fastDone)
	}()

	select {
	case <-fastDone:
	case <-time.After(5 * time.Second):
		close(releaseSlow)
		t.Fatal("HOL blocking detected: fast streams blocked behind slow stream")
	}
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	// Now unblock slow-key and verify it completes cleanly.
	close(releaseSlow)
	select {
	case err := <-slowErrCh:
		t.Fatalf("slow stream failed: %v", err)
	case resp := <-slowRespCh:
		if !bytes.Equal(resp.Value, []byte("ok:slow-key")) {
			t.Fatalf("slow stream value = %q, want %q", resp.Value, "ok:slow-key")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("slow stream did not complete after release")
	}

	stats := mux.Stats()
	if stats.InFlight != 0 || stats.CompactRequests < 64 || stats.CompactResponses < 64 {
		t.Fatalf("unexpected mux stats: %+v", stats)
	}
}

func TestReplicatedMuxConnectionDropAndCancellationZeroLeaks(t *testing.T) {
	state := testReplicatedServingState()
	blockCh := make(chan struct{})
	entered := make(chan struct{}, 64)

	owner := &muxTestOwner{
		state: state,
		readHook: func(ctx context.Context, req raftservice.PointReadRequest) (raftservice.PointReadResult, error) {
			if bytes.Equal(req.Key, []byte("block")) {
				entered <- struct{}{}
				select {
				case <-blockCh:
				case <-ctx.Done():
					return raftservice.PointReadResult{}, ctx.Err()
				}
			}
			return raftservice.PointReadResult{
				State:   state,
				Applied: state.Status.Applied,
				Found:   true,
				Value:   []byte("fast-ok"),
			}, nil
		},
	}

	addr, _, cleanup := startMuxTestServer(t, owner)
	defer cleanup()

	baseGoroutines := runtime.NumGoroutine()

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{MaxInFlight: 64})
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}

	// 1. Mid-flight ctx cancellation of one stream must NOT kill the connection.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancelDone := make(chan error, 1)
	go func() {
		_, callErr := mux.RoundTrip(cancelCtx, testMuxPointReadRequest(state, []byte("block")))
		cancelDone <- callErr
	}()
	<-entered
	cancel()
	select {
	case callErr := <-cancelDone:
		if !errors.Is(callErr, context.Canceled) {
			t.Fatalf("cancelled stream err = %v, want context.Canceled", callErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled stream did not return")
	}

	// Connection must still be healthy for subsequent streams.
	resp, err := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("after-cancel")))
	if err != nil || !bytes.Equal(resp.Value, []byte("fast-ok")) {
		t.Fatalf("stream after cancel failed: resp=%+v err=%v", resp, err)
	}

	// 2. Connection drop mid-flight must cleanly fail all 32 pending streams.
	const pending = 32
	pendingErrs := make(chan error, pending)
	for i := 0; i < pending; i++ {
		go func() {
			_, callErr := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("block")))
			pendingErrs <- callErr
		}()
	}
	for i := 0; i < pending; i++ {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d/%d streams reached server", i, pending)
		}
	}

	// Abruptly drop the TCP connection.
	_ = raw.Close()

	for i := 0; i < pending; i++ {
		select {
		case callErr := <-pendingErrs:
			if callErr == nil {
				t.Fatal("expected error after connection drop, got nil")
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("pending stream %d hung after connection drop", i)
		}
	}

	close(blockCh)
	_ = mux.Close()
	if mux.Stats().InFlight != 0 {
		t.Fatalf("leaked in-flight count = %d", mux.Stats().InFlight)
	}

	// Allow runtime goroutines to settle and verify no goroutine leak.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+4 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leaked := runtime.NumGoroutine() - baseGoroutines; leaked > 4 {
		t.Fatalf("potential goroutine leak: base=%d now=%d delta=%d", baseGoroutines, runtime.NumGoroutine(), leaked)
	}
}

func TestReplicatedMuxRouteHandleWireByteReduction(t *testing.T) {
	state := testReplicatedServingState()
	owner := &muxTestOwner{state: state}
	addr, _, cleanup := startMuxTestServer(t, owner)
	defer cleanup()

	req := testMuxPointReadRequest(state, []byte("point-key")) // 9-byte key, 13-byte value ("val:point-key")

	// Measure legacy wire bytes.
	legacyRaw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	legacyCounter := &countingConn{Conn: legacyRaw}
	var legacyEnc FrameEncoder
	if _, err := legacyEnc.RoundTripReplicated(context.Background(), legacyCounter, req); err != nil {
		_ = legacyRaw.Close()
		t.Fatalf("legacy round trip: %v", err)
	}
	legacyWrite := legacyCounter.writeBytes.Load()
	legacyRead := legacyCounter.readBytes.Load()
	legacyTotal := legacyWrite + legacyRead
	_ = legacyRaw.Close()

	// Measure warm multiplexed + RouteHandle wire bytes.
	muxRaw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	muxCounter := &countingConn{Conn: muxRaw}
	mux, err := NewReplicatedMuxConn(muxCounter, ReplicatedMuxOptions{})
	if err != nil {
		_ = muxRaw.Close()
		t.Fatal(err)
	}
	defer mux.Close()

	// First call registers the RouteHandle.
	if _, err := mux.RoundTrip(context.Background(), req); err != nil {
		t.Fatalf("mux warmup round trip: %v", err)
	}
	if mux.Stats().ActiveRoutes != 1 {
		t.Fatalf("expected 1 active route after warmup, got %d", mux.Stats().ActiveRoutes)
	}

	// Reset counters and measure 100 warm compact RPCs.
	const warmCalls = 100
	muxCounter.writeBytes.Store(0)
	muxCounter.readBytes.Store(0)
	for i := 0; i < warmCalls; i++ {
		resp, err := mux.RoundTrip(context.Background(), req)
		if err != nil || !bytes.Equal(resp.Value, []byte("val:point-key")) {
			t.Fatalf("warm mux call %d failed: resp=%+v err=%v", i, resp, err)
		}
	}
	warmWritePerRPC := muxCounter.writeBytes.Load() / warmCalls
	warmReadPerRPC := muxCounter.readBytes.Load() / warmCalls
	warmTotalPerRPC := warmWritePerRPC + warmReadPerRPC
	payloadBytes := int64(len(req.Key) + len("val:point-key"))
	legacyOverhead := legacyTotal - payloadBytes
	warmOverhead := warmTotalPerRPC - payloadBytes

	t.Logf("wire bytes/RPC: legacy=%dB (req=%dB, resp=%dB, overhead=%dB) vs mux+RouteHandle=%dB (req=%dB, resp=%dB, overhead=%dB)",
		legacyTotal, legacyWrite, legacyRead, legacyOverhead,
		warmTotalPerRPC, warmWritePerRPC, warmReadPerRPC, warmOverhead)

	if legacyOverhead < 550 {
		t.Fatalf("expected legacy overhead >= 550B, got %dB", legacyOverhead)
	}
	if warmOverhead > 48 {
		t.Fatalf("expected warm mux+RouteHandle overhead <= 48B, got %dB", warmOverhead)
	}
}

func TestReplicatedMuxRouteHandleFenceInvalidationAndFailClosed(t *testing.T) {
	state := testReplicatedServingState()
	owner := &muxTestOwner{state: state}
	addr, _, cleanup := startMuxTestServer(t, owner)
	defer cleanup()

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{})
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	defer mux.Close()

	req1 := testMuxPointReadRequest(state, []byte("k1"))
	// Register handle 1.
	if _, err := mux.RoundTrip(context.Background(), req1); err != nil {
		t.Fatalf("register call: %v", err)
	}
	if _, err := mux.RoundTrip(context.Background(), req1); err != nil {
		t.Fatalf("compact call: %v", err)
	}
	if stats := mux.Stats(); stats.CompactRequests != 1 || stats.ActiveRoutes != 1 {
		t.Fatalf("expected compact request and 1 active route, got %+v", stats)
	}

	// 1. Fail-closed unknown handle rejection: server must NOT call owner.ReadPoint!
	callsBefore := owner.readCalls.Load()
	_, err = mux.RoundTripCompactHandle(context.Background(), 99999, req1)
	if !errors.Is(err, ErrReplicatedUnknownRouteHandle) {
		t.Fatalf("unknown handle err = %v, want ErrReplicatedUnknownRouteHandle", err)
	}
	if owner.readCalls.Load() != callsBefore {
		t.Fatalf("server executed owner.ReadPoint on unknown RouteHandle!")
	}

	// 2. Fence change on server: bump Term -> server evicts old handle and returns new fence.
	newState := state
	newState.Status.Term++
	owner.setState(newState)

	// Send with old fence: server returns RefusalStaleFence with newState and evicts handle 1.
	staleResp, err := mux.RoundTrip(context.Background(), req1)
	if err != nil {
		t.Fatalf("stale fence call err: %v", err)
	}
	if staleResp.Kind != ReplicatedRefusal || staleResp.Refusal != ReplicatedRefusalStaleFence ||
		staleResp.State.Fence.Term != newState.Status.Term {
		t.Fatalf("expected stale fence refusal with new term, got %+v", staleResp)
	}
	if stats := mux.Stats(); stats.ActiveRoutes != 0 || stats.RouteEvictions == 0 {
		t.Fatalf("expected old handle evicted on fence change, stats=%+v", stats)
	}

	// Proving server-side eviction: directly presenting handle 1 must now fail closed!
	callsBefore = owner.readCalls.Load()
	_, err = mux.RoundTripCompactHandle(context.Background(), 1, req1)
	if !errors.Is(err, ErrReplicatedUnknownRouteHandle) {
		t.Fatalf("evicted handle err = %v, want ErrReplicatedUnknownRouteHandle", err)
	}
	if owner.readCalls.Load() != callsBefore {
		t.Fatalf("server executed owner.ReadPoint on evicted RouteHandle!")
	}

	// 3. New fence registers a fresh RouteHandle cleanly and uses compact framing again.
	req2 := testMuxPointReadRequest(newState, []byte("k2"))
	if _, err := mux.RoundTrip(context.Background(), req2); err != nil {
		t.Fatalf("re-register call: %v", err)
	}
	resp2, err := mux.RoundTrip(context.Background(), req2)
	if err != nil || !bytes.Equal(resp2.Value, []byte("val:k2")) {
		t.Fatalf("new-fence compact call failed: resp=%+v err=%v", resp2, err)
	}
	if stats := mux.Stats(); stats.ActiveRoutes != 1 || stats.CompactRequests < 2 {
		t.Fatalf("expected new active route after fence change, stats=%+v", stats)
	}
}

func TestReplicatedMuxAuthorizationEnforcedOnCompactRequests(t *testing.T) {
	state := testReplicatedServingState()
	owner := &muxTestOwner{state: state}
	server, err := NewReplicatedServer(owner, DefaultReplicatedInFlightFrameBytes, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	gatewayNode := rafttransport.NodeID{11}
	userNode := rafttransport.NodeID{22}
	policy1, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{
		{Node: gatewayNode, Capabilities: serviceauthz.CapabilityDelegate},
		{Node: userNode, Capabilities: serviceauthz.CapabilityDataRead},
	})
	if err != nil {
		t.Fatal(err)
	}
	gate, err := serviceauthz.NewGate(policy1)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.BindAuthorization(gate, nil); err != nil {
		t.Fatal(err)
	}

	clientConn, serverConn := net.Pipe()
	serverDone := make(chan error, 1)
	go func() {
		serverDone <- server.serveReplicatedConn(
			context.Background(), serverConn, gatewayNode, true, serviceauthz.AuthenticatedPeer{},
		)
	}()

	mux, err := NewReplicatedMuxConn(clientConn, ReplicatedMuxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = mux.Close()
		_ = serverConn.Close()
		<-serverDone
	}()

	req := testMuxPointReadRequest(state, []byte("auth-key"))
	req.Authority = serviceauthz.Authority{Node: userNode, Generation: 1}
	req.Capability = serviceauthz.CapabilityDataRead

	// Register handle and run compact read while authorized.
	if _, err := mux.RoundTrip(context.Background(), req); err != nil {
		t.Fatalf("register call: %v", err)
	}
	resp, err := mux.RoundTrip(context.Background(), req)
	if err != nil || resp.Kind != ReplicatedReadFound {
		t.Fatalf("authorized compact call = (%+v, %v)", resp, err)
	}

	// Rotate policy to revoke userNode's CapabilityDataRead!
	policy2, err := serviceauthz.NewPolicy(2, []serviceauthz.Entry{
		{Node: gatewayNode, Capabilities: serviceauthz.CapabilityDelegate},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.Rotate(policy2); err != nil {
		t.Fatal(err)
	}

	// Compact request with the previously registered handle MUST fail authorization!
	callsBefore := owner.readCalls.Load()
	unauthResp, err := mux.RoundTrip(context.Background(), req)
	if err != nil {
		t.Fatalf("unauthorized compact call err: %v", err)
	}
	if unauthResp.Kind != ReplicatedRefusal || unauthResp.Refusal != ReplicatedRefusalUnauthorized {
		t.Fatalf("expected ReplicatedRefusalUnauthorized, got %+v", unauthResp)
	}
	if owner.readCalls.Load() != callsBefore {
		t.Fatal("owner.ReadPoint was invoked despite revoked authorization on compact request")
	}
	if mux.Stats().ActiveRoutes != 0 {
		t.Fatalf("expected revoked handle evicted, active=%d", mux.Stats().ActiveRoutes)
	}
}

func TestReplicatedMuxRouteHandleFIFOEvictionAndTransparentRetry(t *testing.T) {
	state := testReplicatedServingState()
	owner := &muxTestOwner{state: state}
	addr, _, cleanup := startMuxTestServer(t, owner)
	defer cleanup()

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	// Client caches more handles than the server's DefaultReplicatedMuxMaxRouteHandles (256),
	// so handle 1 stays cached on the client while the server evicts it via FIFO overflow.
	mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{
		MaxInFlight:     64,
		MaxRouteHandles: DefaultReplicatedMuxMaxRouteHandles + 32,
	})
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	defer mux.Close()

	makeReq := func(gen uint64, key string) *ReplicatedRequest {
		r := testMuxPointReadRequest(state, []byte(key))
		r.Authority = serviceauthz.Authority{Node: rafttransport.NodeID{9}, Generation: gen}
		r.Capability = serviceauthz.CapabilityDataRead
		return r
	}

	// Register 270 distinct route keys (> 256 server capacity), evicting gen=1 on server.
	const totalRoutes = DefaultReplicatedMuxMaxRouteHandles + 14
	for gen := uint64(1); gen <= totalRoutes; gen++ {
		resp, callErr := mux.RoundTrip(context.Background(), makeReq(gen, fmt.Sprintf("r-%d", gen)))
		if callErr != nil || !bytes.Equal(resp.Value, []byte(fmt.Sprintf("val:r-%d", gen))) {
			t.Fatalf("register route %d failed: resp=%+v err=%v", gen, resp, callErr)
		}
	}

	// Now call route gen=1: client still has its old handle cached, server returns
	// muxStatusUnknownRouteHandle (fail-closed), and client transparently retries once
	// with a full frame + fresh handle registration.
	resp, err := mux.RoundTrip(context.Background(), makeReq(1, "evicted-retry"))
	if err != nil || !bytes.Equal(resp.Value, []byte("val:evicted-retry")) {
		t.Fatalf("transparent retry after server FIFO eviction failed: resp=%+v err=%v", resp, err)
	}
	stats := mux.Stats()
	if stats.RouteRetries < 1 || stats.RouteEvictions < 1 {
		t.Fatalf("expected transparent retry & eviction counters >= 1, got %+v", stats)
	}
}

func TestReplicatedMuxCompactResponseSQLResultAndProposeUnknownOutcome(t *testing.T) {
	state := testReplicatedServingState()
	fence := testMuxPointReadRequest(state, []byte("k")).Fence

	// 1. Compact response ('Z') with sqlResult != nil encodes in-place and decodes identically
	// to the canonical ShardResponse wire frame.
	sqlResp := &ShardResponse{
		Kind: ResponseRows,
		Columns: []Column{
			{Name: "id", TypeOID: 20},
			{Name: "name", TypeOID: 25},
		},
		Rows: rowsOfJSON([][]Cell{
			{{Bytes: []byte("42")}, {Bytes: []byte(`"vibe"`)}},
		}),
	}
	wantResp := &ReplicatedResponse{
		Kind:        ReplicatedQueryResult,
		HasState:    true,
		State:       replicatedWireState(state),
		ReadApplied: state.Status.Applied,
		sqlResult:   sqlResp,
	}
	var enc FrameEncoder
	var compactBuf bytes.Buffer
	if err := enc.EncodeReplicatedMuxCompactResponse(&compactBuf, 17, muxFlagRouteRegistered, fence, wantResp); err != nil {
		t.Fatalf("EncodeReplicatedMuxCompactResponse(sqlResult): %v", err)
	}
	raw := compactBuf.Bytes()
	if raw[0] != tagReplicatedMuxCompactResp {
		t.Fatalf("tag = %q, want %q", raw[0], tagReplicatedMuxCompactResp)
	}
	flags, decodedResp, err := decodeReplicatedMuxCompactResponsePayload(raw[10:], fence, MaxReplicatedSQLResultBytes, true)
	if err != nil {
		t.Fatalf("decodeReplicatedMuxCompactResponsePayload(sqlResult): %v", err)
	}
	if flags&muxFlagRouteRegistered == 0 {
		t.Fatalf("expected muxFlagRouteRegistered, got %b", flags)
	}
	var expectedSQLBuf bytes.Buffer
	if err := EncodeResponse(&expectedSQLBuf, sqlResp); err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	if decodedResp.Kind != ReplicatedQueryResult || !bytes.Equal(decodedResp.Value, expectedSQLBuf.Bytes()) {
		t.Fatalf("decoded compact SQL response mismatch: kind=%v len=%d wantLen=%d",
			decodedResp.Kind, len(decodedResp.Value), expectedSQLBuf.Len())
	}

	// 2. ReplicatedPropose mid-flight connection drop wraps error in *raftservice.UnknownOutcomeError.
	proposeEntered := make(chan struct{})
	releasePropose := make(chan struct{})
	proposeOwner := &muxProposeBlockOwner{
		muxTestOwner: muxTestOwner{state: state},
		onSubmit: func(ctx context.Context) (raftservice.Result, error) {
			close(proposeEntered)
			select {
			case <-releasePropose:
			case <-ctx.Done():
				return raftservice.Result{}, ctx.Err()
			}
			return raftservice.Result{State: state}, nil
		},
	}
	addr, _, cleanup := startMuxTestServer(t, proposeOwner)
	defer cleanup()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := NewReplicatedMuxConn(conn, ReplicatedMuxOptions{MaxInFlight: 8})
	if err != nil {
		_ = conn.Close()
		t.Fatal(err)
	}
	defer mux.Close()

	cmd := testReplicatedCommand(t, fence)
	proposeReq := &ReplicatedRequest{
		Operation:  ReplicatedPropose,
		Authority:  serviceauthz.Authority{Node: rafttransport.NodeID{9}, Generation: 1},
		Capability: serviceauthz.CapabilityDataWrite,
		Fence:      fence,
		Command:    cmd,
	}
	errCh := make(chan error, 1)
	go func() {
		_, callErr := mux.RoundTrip(context.Background(), proposeReq)
		errCh <- callErr
	}()
	select {
	case <-proposeEntered:
	case callErr := <-errCh:
		t.Fatalf("propose failed before reaching server: %v", callErr)
	case <-time.After(5 * time.Second):
		t.Fatal("propose did not reach server")
	}
	_ = conn.Close()
	close(releasePropose)

	callErr := <-errCh
	var unknown *raftservice.UnknownOutcomeError
	if !errors.As(callErr, &unknown) {
		t.Fatalf("expected *raftservice.UnknownOutcomeError on propose drop, got %T: %v", callErr, callErr)
	}
	if !bytes.Equal(unknown.Command, cmd) {
		t.Fatalf("UnknownOutcomeError.Command = %q, want %q", unknown.Command, cmd)
	}
}

type muxProposeBlockOwner struct {
	muxTestOwner
	onSubmit func(ctx context.Context) (raftservice.Result, error)
}

func (o *muxProposeBlockOwner) SubmitOwned(ctx context.Context, _ raftservice.ServingFence, _ []byte) (raftservice.Result, error) {
	return o.onSubmit(ctx)
}

func TestReplicatedMuxStreamIDGenerationWraparound(t *testing.T) {
	state := testReplicatedServingState()
	owner := &muxTestOwner{state: state}
	addr, _, cleanup := startMuxTestServer(t, owner)
	defer cleanup()

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{MaxInFlight: 4})
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	defer mux.Close()

	// Force slot 0 to the top of its generation range so the next calls wrap cleanly to 1.
	mux.slots[0].mu.Lock()
	mux.slots[0].gen = mux.genMask
	mux.slots[0].mu.Unlock()

	for i := 0; i < 6; i++ {
		key := []byte(fmt.Sprintf("wrap-%d", i))
		resp, callErr := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, key))
		if callErr != nil || !bytes.Equal(resp.Value, append([]byte("val:"), key...)) {
			t.Fatalf("wrap call %d failed: resp=%+v err=%v", i, resp, callErr)
		}
	}
}

func TestReplicatedMuxAcquireSlotCancelNoDeadlock(t *testing.T) {
	// Stress acquireSlotIdx/releaseSlotIdx with MaxInFlight=2, 32 goroutines,
	// and aggressive context cancellations to prove zero missed wakeups or deadlocks.
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	mux, err := NewReplicatedMuxConn(clientConn, ReplicatedMuxOptions{MaxInFlight: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer mux.Close()

	const workers = 32
	const iters = 200
	done := make(chan struct{})
	go func() {
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(id int) {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					var (
						ctx    context.Context
						cancel context.CancelFunc
					)
					if (id+i)%2 == 0 {
						// Very short timeout to race with slotWake wakeup.
						ctx, cancel = context.WithTimeout(context.Background(), time.Duration((i%5)+1)*time.Microsecond)
					} else {
						ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
					}
					idx, acqErr := mux.acquireSlotIdx(ctx)
					cancel()
					if acqErr != nil {
						if errors.Is(acqErr, context.DeadlineExceeded) && (id+i)%2 == 0 {
							continue
						}
						t.Errorf("worker %d iter %d unexpected acquire error: %v", id, i, acqErr)
						return
					}
					if i%3 == 0 {
						time.Sleep(time.Microsecond)
					}
					mux.releaseSlotIdx(idx)
				}
			}(w)
		}
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("deadlock in acquireSlotIdx under cancellation storm")
	}

	// Verify all slots were returned and freeWaiters == 0.
	gotFree := mux.freeSlotCount()
	gotWaiters := mux.freeWaiters.Load()
	if gotFree != 2 || gotWaiters != 0 {
		t.Fatalf("after stress: freeSlots=%d freeWaiters=%d, want 2 and 0", gotFree, gotWaiters)
	}

	t.Run("missed_wakeup_on_cancel_after_wake", func(t *testing.T) {
		c1, s1 := net.Pipe()
		defer c1.Close()
		defer s1.Close()
		m1, err := NewReplicatedMuxConn(c1, ReplicatedMuxOptions{MaxInFlight: 1})
		if err != nil {
			t.Fatal(err)
		}
		defer m1.Close()

		for trial := 0; trial < 500; trial++ {
			held, err := m1.acquireSlotIdx(context.Background())
			if err != nil {
				t.Fatalf("trial %d hold: %v", trial, err)
			}
			ctxA, cancelA := context.WithCancel(context.Background())
			aDone := make(chan struct{})
			bDone := make(chan uint32, 1)

			go func() {
				defer close(aDone)
				if idx, err := m1.acquireSlotIdx(ctxA); err == nil {
					m1.releaseSlotIdx(idx)
				}
			}()
			go func() {
				idx, err := m1.acquireSlotIdx(context.Background())
				if err == nil {
					bDone <- idx
				}
			}()

			for {
				w := m1.freeWaiters.Load()
				if w == 2 {
					break
				}
				time.Sleep(time.Microsecond)
			}

			// Race releasing the single slot against cancelling waiter A.
			m1.releaseSlotIdx(held)
			cancelA()

			select {
			case idx := <-bDone:
				m1.releaseSlotIdx(idx)
			case <-time.After(2 * time.Second):
				t.Fatalf("trial %d: waiter B deadlocked (missed wakeup when waiter A cancelled after waking)", trial)
			}
			<-aDone
		}
	})
}

type failingBatchConn struct {
	net.Conn
	writeCount atomic.Int32
	firstEnter chan struct{}
	release1st chan struct{}
	failErr    error
}

func (c *failingBatchConn) Write(p []byte) (int, error) {
	n := c.writeCount.Add(1)
	if n == 1 {
		close(c.firstEnter)
		<-c.release1st
		return len(p), nil
	}
	return 0, c.failErr
}

func TestReplicatedMuxCoalescedWriteFailureMidBatch(t *testing.T) {
	clientRaw, serverRaw := net.Pipe()
	defer serverRaw.Close()
	// Drain nothing on serverRaw; failingBatchConn intercepts Write before pipe.
	fc := &failingBatchConn{
		Conn:       clientRaw,
		firstEnter: make(chan struct{}),
		release1st: make(chan struct{}),
		failErr:    errors.New("injected mid-batch write error"),
	}
	mux, err := NewReplicatedMuxConn(fc, ReplicatedMuxOptions{MaxInFlight: 16})
	if err != nil {
		_ = clientRaw.Close()
		t.Fatal(err)
	}
	defer mux.Close()

	state := testReplicatedServingState()
	fence := testMuxPointReadRequest(state, []byte("k")).Fence
	cmd := testReplicatedCommand(t, fence)

	const callers = 8
	errs := make([]error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)

	// Caller 0 becomes the coalesced-writer leader and blocks inside Write #1.
	go func() {
		defer wg.Done()
		req := &ReplicatedRequest{
			Operation:  ReplicatedPropose,
			Authority:  serviceauthz.Authority{Node: rafttransport.NodeID{9}, Generation: 1},
			Capability: serviceauthz.CapabilityDataWrite,
			Fence:      fence,
			Command:    cmd,
		}
		_, errs[0] = mux.RoundTrip(context.Background(), req)
	}()

	select {
	case <-fc.firstEnter:
	case <-time.After(5 * time.Second):
		t.Fatal("leader did not enter first Write")
	}

	// Callers 1..7 append into pending.buf while leader is flushing Write #1.
	for i := 1; i < callers; i++ {
		i := i
		go func() {
			defer wg.Done()
			var req *ReplicatedRequest
			if i%2 == 1 {
				req = &ReplicatedRequest{
					Operation:  ReplicatedPropose,
					Authority:  serviceauthz.Authority{Node: rafttransport.NodeID{9}, Generation: 1},
					Capability: serviceauthz.CapabilityDataWrite,
					Fence:      fence,
					Command:    cmd,
				}
			} else {
				req = testMuxPointReadRequest(state, []byte(fmt.Sprintf("k-%d", i)))
			}
			_, errs[i] = mux.RoundTrip(context.Background(), req)
		}()
	}

	// Wait until all 7 followers have appended their frames into pending.buf.
	deadline := time.Now().Add(5 * time.Second)
	for {
		mux.writer.mu.Lock()
		pendingLen := len(mux.writer.pending.buf)
		mux.writer.mu.Unlock()
		if pendingLen > 0 && mux.inFlight.Load() == callers {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("followers did not queue frames (inFlight=%d pendingLen=%d)", mux.inFlight.Load(), pendingLen)
		}
		time.Sleep(time.Millisecond)
	}

	// Release Write #1; Write #2 (the coalesced batch of followers) fails!
	close(fc.release1st)

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("callers hung after mid-batch write failure")
	}

	for i := 0; i < callers; i++ {
		if errs[i] == nil {
			t.Fatalf("caller %d got nil error, want failure", i)
		}
		if i == 0 || i%2 == 1 {
			var unknown *raftservice.UnknownOutcomeError
			if !errors.As(errs[i], &unknown) {
				t.Fatalf("propose caller %d error = %T (%v), want *raftservice.UnknownOutcomeError", i, errs[i], errs[i])
			}
		}
	}
}

func TestReplicatedMuxEncodeErrorPreservesConn(t *testing.T) {
	state := testReplicatedServingState()
	owner := &muxTestOwner{state: state}
	addr, _, cleanup := startMuxTestServer(t, owner)
	defer cleanup()

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := NewReplicatedMuxConn(raw, ReplicatedMuxOptions{MaxInFlight: 8})
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	defer mux.Close()

	// Send an invalid ReplicatedPropose (empty Command fails pre-write encoding).
	fence := testMuxPointReadRequest(state, []byte("k")).Fence
	badPropose := &ReplicatedRequest{
		Operation:  ReplicatedPropose,
		Authority:  serviceauthz.Authority{Node: rafttransport.NodeID{9}, Generation: 1},
		Capability: serviceauthz.CapabilityDataWrite,
		Fence:      fence,
		Command:    nil, // invalid
	}
	_, badErr := mux.RoundTrip(context.Background(), badPropose)
	if badErr == nil {
		t.Fatal("expected encoding error for invalid ReplicatedPropose")
	}
	var unknown *raftservice.UnknownOutcomeError
	if errors.As(badErr, &unknown) {
		t.Fatalf("pre-write encode error must not be wrapped as UnknownOutcomeError: %v", badErr)
	}
	if mux.Closed() {
		t.Fatal("pre-write encode error must not close the mux connection")
	}

	// Subsequent valid request on the same connection must succeed.
	resp, okErr := mux.RoundTrip(context.Background(), testMuxPointReadRequest(state, []byte("after-bad")))
	if okErr != nil || !bytes.Equal(resp.Value, []byte("val:after-bad")) {
		t.Fatalf("subsequent RoundTrip after encode error failed: resp=%+v err=%v", resp, okErr)
	}
}

func BenchmarkReplicatedPointReadLegacyVsMux(b *testing.B) {
	state := testReplicatedServingState()
	req := testMuxPointReadRequest(state, []byte("point-key"))

	b.Run("legacy_seq", func(b *testing.B) {
		owner := &muxTestOwner{state: state}
		addr, _, cleanup := startMuxTestServer(b, owner)
		defer cleanup()

		raw, err := net.Dial("tcp", addr)
		if err != nil {
			b.Fatal(err)
		}
		defer raw.Close()
		cc := &countingConn{Conn: raw}
		var enc FrameEncoder
		ctx := context.Background()
		// Warmup
		if _, err := enc.RoundTripReplicated(ctx, cc, req); err != nil {
			b.Fatal(err)
		}
		cc.readBytes.Store(0)
		cc.writeBytes.Store(0)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := enc.RoundTripReplicated(ctx, cc, req); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		wireBytes := float64(cc.readBytes.Load()+cc.writeBytes.Load()) / float64(b.N)
		b.ReportMetric(wireBytes, "wire-B/op")
	})

	for _, tc := range []struct {
		name               string
		disableRouteHandle bool
	}{
		{"mux_no_route_handle", true},
		{"mux_route_handle", false},
	} {
		b.Run(tc.name+"/seq", func(b *testing.B) {
			owner := &muxTestOwner{state: state}
			addr, _, cleanup := startMuxTestServer(b, owner)
			defer cleanup()

			raw, err := net.Dial("tcp", addr)
			if err != nil {
				b.Fatal(err)
			}
			cc := &countingConn{Conn: raw}
			mux, err := NewReplicatedMuxConn(cc, ReplicatedMuxOptions{
				MaxInFlight:        256,
				DisableRouteHandle: tc.disableRouteHandle,
			})
			if err != nil {
				_ = raw.Close()
				b.Fatal(err)
			}
			defer mux.Close()
			ctx := context.Background()
			// Warmup (registers RouteHandle when enabled)
			if _, err := mux.RoundTrip(ctx, req); err != nil {
				b.Fatal(err)
			}
			cc.readBytes.Store(0)
			cc.writeBytes.Store(0)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := mux.RoundTrip(ctx, req); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			wireBytes := float64(cc.readBytes.Load()+cc.writeBytes.Load()) / float64(b.N)
			b.ReportMetric(wireBytes, "wire-B/op")
		})

		b.Run(tc.name+"/parallel_1conn", func(b *testing.B) {
			owner := &muxTestOwner{state: state}
			addr, _, cleanup := startMuxTestServer(b, owner)
			defer cleanup()

			raw, err := net.Dial("tcp", addr)
			if err != nil {
				b.Fatal(err)
			}
			cc := &countingConn{Conn: raw}
			mux, err := NewReplicatedMuxConn(cc, ReplicatedMuxOptions{
				MaxInFlight:        256,
				DisableRouteHandle: tc.disableRouteHandle,
			})
			if err != nil {
				_ = raw.Close()
				b.Fatal(err)
			}
			defer mux.Close()
			ctx := context.Background()
			if _, err := mux.RoundTrip(ctx, req); err != nil {
				b.Fatal(err)
			}
			cc.readBytes.Store(0)
			cc.writeBytes.Store(0)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := mux.RoundTrip(ctx, req); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
			wireBytes := float64(cc.readBytes.Load()+cc.writeBytes.Load()) / float64(b.N)
			b.ReportMetric(wireBytes, "wire-B/op")
		})
	}
}
