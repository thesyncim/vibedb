package gatewayruntime

import (
	"context"
	"encoding/asn1"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/servicemetrics"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/internal/shardcontrol"
)

type testShardControlMetricsProvider struct {
	proposals atomic.Uint64
}

func (p *testShardControlMetricsProvider) ProgressMetrics() raftservice.ProgressMetricsSnapshot {
	return raftservice.ProgressMetricsSnapshot{ProposalCommands: p.proposals.Add(1)}
}

type testKeepAliveControlConn struct {
	rafttransport.PeerConnection
}

func (*testKeepAliveControlConn) Close() error { return nil }

type testPrefixKeepAliveControlConn struct {
	rafttransport.PeerConnection
	first byte
	used  bool
}

func (c *testPrefixKeepAliveControlConn) Read(dst []byte) (int, error) {
	if !c.used && len(dst) != 0 {
		dst[0] = c.first
		c.used = true
		return 1, nil
	}
	return c.PeerConnection.Read(dst)
}

func (*testPrefixKeepAliveControlConn) Close() error { return nil }

type testPersistentShardControlServer struct {
	listener         net.Listener
	cancel           context.CancelFunc
	done             chan error
	handshakes       atomic.Uint64
	activeConns      atomic.Int64
	singleShot       atomic.Bool
	provider         *testShardControlMetricsProvider
	serverTLSProfile *rafttransport.PeerTLS
}

func startTestPersistentShardControlServer(
	t testing.TB,
	address string,
	serverProfile *rafttransport.PeerTLS,
	allowedNodes []rafttransport.NodeID,
	singleShot bool,
) *testPersistentShardControlServer {
	t.Helper()
	authorizer, err := servicetls.NewNodeAuthorizer(allowedNodes)
	if err != nil {
		t.Fatal(err)
	}
	tlsServer, err := servicetls.NewServer(serverProfile, rafttransport.TrafficShardControl, authorizer)
	if err != nil {
		t.Fatal(err)
	}
	provider := &testShardControlMetricsProvider{}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	metricsService, err := servicemetrics.NewService(servicemetrics.ServiceOptions{
		Provider:      provider,
		Authorize:     func(rafttransport.PeerIdentity) bool { return true },
		ReadDeadline:  deadline,
		WriteDeadline: deadline,
	})
	if err != nil {
		t.Fatal(err)
	}
	mux, err := shardcontrol.New(shardcontrol.Route{
		Discriminator: servicemetrics.RequestDiscriminator(),
		Handler:       metricsService,
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	srv := &testPersistentShardControlServer{
		listener:         listener,
		cancel:           cancel,
		done:             make(chan error, 1),
		provider:         provider,
		serverTLSProfile: serverProfile,
	}
	srv.singleShot.Store(singleShot)
	go func() {
		srv.done <- tlsServer.Serve(ctx, listener, servicetls.Limits{
			MaxConnections:    64,
			MaxHandshakes:     32,
			HandshakeDeadline: deadline,
		}, func(connCtx context.Context, connection rafttransport.PeerConnection) {
			srv.handshakes.Add(1)
			srv.activeConns.Add(1)
			defer srv.activeConns.Add(-1)
			defer connection.Close()
			stop := context.AfterFunc(connCtx, func() { _ = connection.Close() })
			defer stop()

			keepAlive := &testKeepAliveControlConn{PeerConnection: connection}
			for index := 0; ; index++ {
				if connCtx.Err() != nil {
					return
				}
				var reqConn rafttransport.PeerConnection = keepAlive
				if index > 0 {
					if err := connection.SetDeadline(time.Time{}); err != nil {
						return
					}
					if err := connection.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
						return
					}
					var first [1]byte
					if _, err := io.ReadFull(connection, first[:]); err != nil {
						return
					}
					reqConn = &testPrefixKeepAliveControlConn{PeerConnection: connection, first: first[0]}
				}
				if err := mux.Serve(connCtx, reqConn); err != nil {
					return
				}
				if srv.singleShot.Load() {
					return
				}
			}
		})
	}()
	return srv
}

func (s *testPersistentShardControlServer) Addr() string {
	return s.listener.Addr().String()
}

func (s *testPersistentShardControlServer) Close() {
	s.cancel()
	_ = s.listener.Close()
	<-s.done
}

func makeShardControlPoolTestProfiles(
	t testing.TB,
) (clientProfile, rotatedClientProfile, serverProfile *rafttransport.PeerTLS, clientNode, serverNode rafttransport.NodeID) {
	t.Helper()
	domain := rafttransport.TrustDomain{ClusterID: [16]byte{11}, ClusterIncarnation: [16]byte{22}}
	clientNode = rafttransport.NodeID{1}
	serverNode = rafttransport.NodeID{2}
	oid := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	dir := t.TempDir()
	// Generate 3 credentials under the same root CA: client #1, rotated client #2 (same NodeID), and server.
	credentials, roots, err := rf3testfixture.WriteCredentials(
		dir, oid, domain, []rafttransport.NodeID{clientNode, clientNode, serverNode},
	)
	if err != nil {
		t.Fatal(err)
	}
	clientProfile, err = servicetls.LoadProfile(
		credentials[0].Certificate, credentials[0].Key, roots, oid.String(), time.Now,
	)
	if err != nil {
		t.Fatal(err)
	}
	rotatedClientProfile, err = servicetls.LoadProfile(
		credentials[1].Certificate, credentials[1].Key, roots, oid.String(), time.Now,
	)
	if err != nil {
		t.Fatal(err)
	}
	serverProfile, err = servicetls.LoadProfile(
		credentials[2].Certificate, credentials[2].Key, roots, oid.String(), time.Now,
	)
	if err != nil {
		t.Fatal(err)
	}
	return clientProfile, rotatedClientProfile, serverProfile, clientNode, serverNode
}

func TestGatewayShardControlOpenerPools100ConsecutivePollsSingleHandshake(t *testing.T) {
	clientProfile, _, serverProfile, clientNode, serverNode := makeShardControlPoolTestProfiles(t)
	srv := startTestPersistentShardControlServer(t, "127.0.0.1:0", serverProfile, []rafttransport.NodeID{clientNode}, false)
	defer srv.Close()

	var dials atomic.Uint64
	dial := func(ctx context.Context, address string) (net.Conn, error) {
		dials.Add(1)
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	opener, err := newGatewayShardControlOpener(
		clientProfile, deadline, dial,
		[]gateway.ReplicatedEndpoint{{Node: serverNode, NodeIncarnation: 1, ControlAddress: srv.Addr()}},
		8,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer opener.Close()

	client := servicemetrics.Client{
		Open: func(ctx context.Context) (rafttransport.PeerConnection, error) {
			return opener.OpenShardControl(ctx, serverNode)
		},
	}

	const totalPolls = 100
	for i := 1; i <= totalPolls; i++ {
		snap, err := client.ReadNode(t.Context())
		if err != nil {
			t.Fatalf("poll %d failed: %v", i, err)
		}
		if snap.Metrics.ProposalCommands != uint64(i) {
			t.Fatalf("poll %d proposals=%d want=%d", i, snap.Metrics.ProposalCommands, i)
		}
	}

	if got := opener.Handshakes(); got != 1 {
		t.Fatalf("client mTLS handshakes=%d want=1", got)
	}
	if got := srv.handshakes.Load(); got != 1 {
		t.Fatalf("server mTLS handshakes=%d want=1", got)
	}
	if got := dials.Load(); got != 1 {
		t.Fatalf("tcp dials=%d want=1", got)
	}
	if got := opener.IdleCount(); got != 1 {
		t.Fatalf("idle pooled connections=%d want=1", got)
	}
}

func TestGatewayShardControlOpenerTransparentRedialOnServerRestartAndEOF(t *testing.T) {
	clientProfile, _, serverProfile, clientNode, serverNode := makeShardControlPoolTestProfiles(t)
	srv := startTestPersistentShardControlServer(t, "127.0.0.1:0", serverProfile, []rafttransport.NodeID{clientNode}, false)
	addr := srv.Addr()

	dial := func(ctx context.Context, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	opener, err := newGatewayShardControlOpener(
		clientProfile, deadline, dial,
		[]gateway.ReplicatedEndpoint{{Node: serverNode, NodeIncarnation: 1, ControlAddress: addr}},
		8,
	)
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	defer opener.Close()

	client := servicemetrics.Client{
		Open: func(ctx context.Context) (rafttransport.PeerConnection, error) {
			return opener.OpenShardControl(ctx, serverNode)
		},
	}

	// Warm up pooled connection.
	if _, err := client.ReadNode(t.Context()); err != nil {
		srv.Close()
		t.Fatalf("initial poll failed: %v", err)
	}
	if got := opener.Handshakes(); got != 1 {
		srv.Close()
		t.Fatalf("initial handshakes=%d want=1", got)
	}

	// Restart server on the exact same address, severing the pooled connection.
	srv.Close()
	restarted := startTestPersistentShardControlServer(t, addr, serverProfile, []rafttransport.NodeID{clientNode}, false)
	defer restarted.Close()

	// Next poll must transparently redial on broken pipe/EOF and succeed without error.
	snap, err := client.ReadNode(t.Context())
	if err != nil {
		t.Fatalf("poll after server restart failed: %v", err)
	}
	if snap.Metrics.ProposalCommands != 1 {
		t.Fatalf("restarted server proposals=%d want=1", snap.Metrics.ProposalCommands)
	}
	if got := opener.Handshakes(); got != 2 {
		t.Fatalf("handshakes after restart=%d want=2", got)
	}

	// Subsequent polls must reuse the newly established persistent connection.
	for i := 2; i <= 10; i++ {
		snap, err := client.ReadNode(t.Context())
		if err != nil {
			t.Fatalf("post-restart poll %d failed: %v", i, err)
		}
		if snap.Metrics.ProposalCommands != uint64(i) {
			t.Fatalf("post-restart poll %d proposals=%d want=%d", i, snap.Metrics.ProposalCommands, i)
		}
	}
	if got := opener.Handshakes(); got != 2 {
		t.Fatalf("handshakes after post-restart reuse=%d want=2", got)
	}

	// Also verify single-shot server EOF transparently redials on every subsequent poll.
	restarted.singleShot.Store(true)
	if _, err := client.ReadNode(t.Context()); err != nil {
		t.Fatalf("single-shot poll 1 failed: %v", err)
	}
	// Server closed connection right after serving the response; next poll must redial cleanly.
	if _, err := client.ReadNode(t.Context()); err != nil {
		t.Fatalf("single-shot poll 2 (EOF redial) failed: %v", err)
	}
	if got := opener.Handshakes(); got < 3 {
		t.Fatalf("handshakes after single-shot EOF=%d want>=3", got)
	}
}

func TestGatewayShardControlOpenerTLSRotationIdleTimeoutAndClose(t *testing.T) {
	clientProfile, rotatedClientProfile, serverProfile, clientNode, serverNode := makeShardControlPoolTestProfiles(t)
	srv := startTestPersistentShardControlServer(t, "127.0.0.1:0", serverProfile, []rafttransport.NodeID{clientNode}, false)
	defer srv.Close()

	baseGoroutines := runtime.NumGoroutine()

	dial := func(ctx context.Context, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	opener, err := newGatewayShardControlOpener(
		clientProfile, deadline, dial,
		[]gateway.ReplicatedEndpoint{{Node: serverNode, NodeIncarnation: 1, ControlAddress: srv.Addr()}},
		8,
	)
	if err != nil {
		t.Fatal(err)
	}

	var fakeNow atomic.Int64
	fakeNow.Store(time.Now().UnixNano())
	opener.now = func() time.Time { return time.Unix(0, fakeNow.Load()) }
	opener.idleTimeout = 10 * time.Second

	client := servicemetrics.Client{
		Open: func(ctx context.Context) (rafttransport.PeerConnection, error) {
			return opener.OpenShardControl(ctx, serverNode)
		},
	}

	// 1. Establish pooled connection.
	if _, err := client.ReadNode(t.Context()); err != nil {
		t.Fatalf("initial poll: %v", err)
	}
	if opener.Handshakes() != 1 || opener.IdleCount() != 1 {
		t.Fatalf("after initial poll: handshakes=%d idle=%d", opener.Handshakes(), opener.IdleCount())
	}

	// 2. Check out a second connection concurrently so we have both 1 idle conn and 1 in-flight conn.
	inflight, err := opener.OpenShardControl(t.Context(), serverNode)
	if err != nil {
		t.Fatalf("open inflight: %v", err)
	}
	// Open another to force a second dial while inflight holds the first.
	second, err := opener.OpenShardControl(t.Context(), serverNode)
	if err != nil {
		_ = inflight.Close()
		t.Fatalf("open second: %v", err)
	}
	// Do a clean metrics exchange on `second` and close it so it sits in the idle pool.
	secondClient := servicemetrics.Client{
		Open: func(context.Context) (rafttransport.PeerConnection, error) { return second, nil },
	}
	if _, err := secondClient.ReadNode(t.Context()); err != nil {
		_ = inflight.Close()
		t.Fatalf("second poll: %v", err)
	}
	if opener.IdleCount() != 1 {
		_ = inflight.Close()
		t.Fatalf("expected 1 idle conn before rotation, got %d", opener.IdleCount())
	}

	// 3. Rotate TLS: must immediately drain idle pool and prevent pre-rotation inflight from re-pooling.
	if err := opener.RotateTLS(rotatedClientProfile); err != nil {
		_ = inflight.Close()
		t.Fatalf("RotateTLS: %v", err)
	}
	if opener.IdleCount() != 0 {
		_ = inflight.Close()
		t.Fatalf("expected 0 idle conns after RotateTLS, got %d", opener.IdleCount())
	}
	// Finish pre-rotation inflight conn cleanly; it must NOT re-enter the pool.
	inflightClient := servicemetrics.Client{
		Open: func(context.Context) (rafttransport.PeerConnection, error) { return inflight, nil },
	}
	if _, err := inflightClient.ReadNode(t.Context()); err != nil {
		t.Fatalf("inflight poll after rotation: %v", err)
	}
	if opener.IdleCount() != 0 {
		t.Fatalf("stale pre-rotation conn re-entered pool: idle=%d", opener.IdleCount())
	}

	// 4. Next poll must dial with the rotated TLS profile and cache the new connection.
	beforeRotatedPoll := opener.Handshakes()
	if _, err := client.ReadNode(t.Context()); err != nil {
		t.Fatalf("poll after RotateTLS: %v", err)
	}
	if opener.Handshakes() != beforeRotatedPoll+1 || opener.IdleCount() != 1 {
		t.Fatalf("after rotated poll: handshakes=%d want=%d idle=%d",
			opener.Handshakes(), beforeRotatedPoll+1, opener.IdleCount())
	}

	// 5. Idle timeout expiration: advance clock past idleTimeout -> next poll must evict and redial.
	fakeNow.Add(int64(15 * time.Second))
	beforeExpiredPoll := opener.Handshakes()
	if _, err := client.ReadNode(t.Context()); err != nil {
		t.Fatalf("poll after idle expiry: %v", err)
	}
	if opener.Handshakes() != beforeExpiredPoll+1 {
		t.Fatalf("expired idle conn was not evicted: handshakes=%d want=%d",
			opener.Handshakes(), beforeExpiredPoll+1)
	}

	// 6. Close() drains all idle connections, rejects future opens, and leaks zero goroutines.
	if err := opener.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := opener.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if opener.IdleCount() != 0 {
		t.Fatalf("idle count after Close=%d want=0", opener.IdleCount())
	}
	if _, err := opener.OpenShardControl(t.Context(), serverNode); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("OpenShardControl after Close err=%v want net.ErrClosed", err)
	}

	// Wait briefly for server handler goroutines to observe peer close.
	deadlineWait := time.Now().Add(2 * time.Second)
	for srv.activeConns.Load() > 0 && time.Now().Before(deadlineWait) {
		time.Sleep(10 * time.Millisecond)
	}
	if active := srv.activeConns.Load(); active != 0 {
		t.Fatalf("leaked server connections after Close=%d", active)
	}
	if len(opener.slots) != 0 {
		t.Fatalf("leaked semaphore slots=%d", len(opener.slots))
	}
	// Verify no unbounded goroutine growth (allow small runtime slack).
	if after := runtime.NumGoroutine(); after > baseGoroutines+4 {
		t.Fatalf("possible goroutine leak: before=%d after=%d", baseGoroutines, after)
	}
}

func TestGatewayShardControlOpenerConcurrentPollsRotationAndShutdownRace(t *testing.T) {
	clientProfile, rotatedClientProfile, serverProfile, clientNode, serverNode := makeShardControlPoolTestProfiles(t)
	srv := startTestPersistentShardControlServer(t, "127.0.0.1:0", serverProfile, []rafttransport.NodeID{clientNode}, false)
	defer srv.Close()

	dial := func(ctx context.Context, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	opener, err := newGatewayShardControlOpener(
		clientProfile, deadline, dial,
		[]gateway.ReplicatedEndpoint{{Node: serverNode, NodeIncarnation: 1, ControlAddress: srv.Addr()}},
		16,
	)
	if err != nil {
		t.Fatal(err)
	}

	client := servicemetrics.Client{
		Open: func(ctx context.Context) (rafttransport.PeerConnection, error) {
			return opener.OpenShardControl(ctx, serverNode)
		},
	}

	var wg sync.WaitGroup
	stopWorkers := make(chan struct{})
	var succeeded atomic.Uint64

	for worker := 0; worker < 12; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopWorkers:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, pollErr := client.ReadNode(ctx)
				cancel()
				if pollErr == nil {
					succeeded.Add(1)
				}
			}
		}()
	}

	// Concurrently rotate TLS multiple times while workers are polling.
	for i := 0; i < 6; i++ {
		time.Sleep(15 * time.Millisecond)
		if i%2 == 0 {
			_ = opener.RotateTLS(rotatedClientProfile)
		} else {
			_ = opener.RotateTLS(clientProfile)
		}
	}

	// Shut down opener while workers are still active.
	if err := opener.Close(); err != nil {
		t.Fatalf("Close during concurrent polls: %v", err)
	}
	close(stopWorkers)
	wg.Wait()

	if succeeded.Load() == 0 {
		t.Fatal("expected at least some concurrent polls to succeed before shutdown")
	}
	if opener.IdleCount() != 0 {
		t.Fatalf("idle count after concurrent shutdown=%d want=0", opener.IdleCount())
	}
	if len(opener.slots) != 0 {
		t.Fatalf("leaked semaphore slots after concurrent shutdown=%d", len(opener.slots))
	}
}

func TestGatewayShardControlOpenerRedialPreservesReadDeadline(t *testing.T) {
	clientProfile, _, serverProfile, _, serverNode := makeShardControlPoolTestProfiles(t)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	handshakeDeadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	var accepted atomic.Int32
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		for {
			raw, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			connNum := accepted.Add(1)
			go func(raw net.Conn, n int32) {
				defer raw.Close()
				srvConn, serveErr := serverProfile.Server(t.Context(), raw, rafttransport.TrafficShardControl, handshakeDeadline)
				if serveErr != nil {
					return
				}
				defer srvConn.Close()
				var buf [16]byte
				if n == 1 {
					// First connection: echo 1 request, then immediately close so it is dead in client's idle pool.
					if _, err := io.ReadFull(srvConn, buf[:4]); err != nil {
						return
					}
					_, _ = srvConn.Write([]byte("pong"))
					return
				}
				// Second (redialed) connection: read the replayed request, then stay silent to test read deadline.
				_, _ = io.ReadFull(srvConn, buf[:4])
				<-t.Context().Done()
			}(raw, connNum)
		}
	}()

	dial := func(ctx context.Context, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	opener, err := newGatewayShardControlOpener(
		clientProfile, handshakeDeadline, dial,
		[]gateway.ReplicatedEndpoint{{Node: serverNode, NodeIncarnation: 1, ControlAddress: listener.Addr().String()}},
		4,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer opener.Close()

	// Warm up one pooled connection; server closes it right after replying.
	first, err := opener.OpenShardControl(t.Context(), serverNode)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Write([]byte("ping")); err != nil {
		_ = first.Close()
		t.Fatal(err)
	}
	var resp [4]byte
	if _, err := io.ReadFull(first, resp[:]); err != nil {
		_ = first.Close()
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	// Give the server's close FIN a moment to arrive so the next Write/Read triggers redial.
	time.Sleep(25 * time.Millisecond)

	second, err := opener.OpenShardControl(t.Context(), serverNode)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	// Set a combined deadline BEFORE Write, and do NOT call SetReadDeadline again before Read.
	if err := second.SetDeadline(time.Now().Add(120 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Write([]byte("ping")); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	readErrCh := make(chan error, 1)
	go func() {
		var dst [4]byte
		_, rerr := second.Read(dst[:])
		readErrCh <- rerr
	}()

	select {
	case rerr := <-readErrCh:
		var netErr net.Error
		if !errors.As(rerr, &netErr) || !netErr.Timeout() {
			t.Fatalf("Read after redial err=%v want timeout", rerr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Read after redial ignored SetDeadline and hung")
	}
	if opener.Handshakes() != 2 {
		t.Fatalf("expected 2 handshakes (initial + redial), got %d", opener.Handshakes())
	}
}

func TestGatewayShardControlOpenerSlotContentionReusesReturnedConn(t *testing.T) {
	clientProfile, _, serverProfile, clientNode, serverNode := makeShardControlPoolTestProfiles(t)
	srv := startTestPersistentShardControlServer(t, "127.0.0.1:0", serverProfile, []rafttransport.NodeID{clientNode}, false)
	defer srv.Close()

	dial := func(ctx context.Context, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	// maxConnections == 1 forces waiters to block on opener.slots until Close() returns the connection.
	opener, err := newGatewayShardControlOpener(
		clientProfile, deadline, dial,
		[]gateway.ReplicatedEndpoint{{Node: serverNode, NodeIncarnation: 1, ControlAddress: srv.Addr()}},
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer opener.Close()

	client := servicemetrics.Client{
		Open: func(ctx context.Context) (rafttransport.PeerConnection, error) {
			return opener.OpenShardControl(ctx, serverNode)
		},
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				if _, pollErr := client.ReadNode(t.Context()); pollErr != nil {
					errCh <- pollErr
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for pollErr := range errCh {
		t.Fatalf("contended poll failed: %v", pollErr)
	}
	if got := opener.Handshakes(); got != 1 {
		t.Fatalf("contended 1-slot pool handshakes=%d want=1 (putIdle must happen before release)", got)
	}
	if got := srv.handshakes.Load(); got != 1 {
		t.Fatalf("server handshakes=%d want=1", got)
	}
}

func TestGatewayShardControlOpenerDiscardsDesyncedConnectionAfterSecondWriteWithoutRead(t *testing.T) {
	clientProfile, _, serverProfile, clientNode, serverNode := makeShardControlPoolTestProfiles(t)
	srv := startTestPersistentShardControlServer(t, "127.0.0.1:0", serverProfile, []rafttransport.NodeID{clientNode}, false)
	defer srv.Close()

	dial := func(ctx context.Context, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	opener, err := newGatewayShardControlOpener(
		clientProfile, deadline, dial,
		[]gateway.ReplicatedEndpoint{{Node: serverNode, NodeIncarnation: 1, ControlAddress: srv.Addr()}},
		8,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer opener.Close()

	// Check out one pooled connection, complete Call #1 (Write + Read), then
	// start Call #2 (Write) and Close WITHOUT reading Call #2's response.
	// The connection has unread response bytes in flight and MUST be closed
	// rather than returned to opener.pool.
	conn, err := opener.OpenShardControl(t.Context(), serverNode)
	if err != nil {
		t.Fatalf("open pooled shard control: %v", err)
	}
	disc := servicemetrics.RequestDiscriminator()
	var req [servicemetrics.RequestBytes]byte
	copy(req[:8], disc[:])
	if _, err := conn.Write(req[:]); err != nil {
		t.Fatalf("call 1 write: %v", err)
	}
	var resp [servicemetrics.ResponseBytes]byte
	if _, err := io.ReadFull(conn, resp[:]); err != nil {
		t.Fatalf("call 1 read: %v", err)
	}
	if _, err := conn.Write(req[:]); err != nil {
		t.Fatalf("call 2 write: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("close after call 2 write without read: %v", err)
	}
	if got := opener.IdleCount(); got != 0 {
		t.Fatalf("idle pooled connections=%d want=0 (desynchronized stream was re-pooled)", got)
	}

	// Next caller must dial a fresh connection cleanly without reading stale
	// response bytes from Call #2.
	client := servicemetrics.Client{
		Open: func(ctx context.Context) (rafttransport.PeerConnection, error) {
			return opener.OpenShardControl(ctx, serverNode)
		},
	}
	snap, err := client.ReadNode(t.Context())
	if err != nil {
		t.Fatalf("subsequent ReadNode failed after discarded desynced stream: %v", err)
	}
	if snap.Metrics.ProposalCommands == 0 {
		t.Fatalf("unexpected metrics snapshot: %+v", snap)
	}
	if got := opener.Handshakes(); got != 2 {
		t.Fatalf("client mTLS handshakes=%d want=2", got)
	}

	// Explicit Taint() must also prevent an otherwise clean connection from
	// returning to the idle pool on Close().
	taintedConn, err := opener.OpenShardControl(t.Context(), serverNode)
	if err != nil {
		t.Fatalf("open for taint check: %v", err)
	}
	if _, err := taintedConn.Write(req[:]); err != nil {
		t.Fatalf("taint check write: %v", err)
	}
	if _, err := io.ReadFull(taintedConn, resp[:]); err != nil {
		t.Fatalf("taint check read: %v", err)
	}
	taintable, ok := taintedConn.(interface{ Taint() })
	if !ok {
		t.Fatal("pooled connection does not implement Taint()")
	}
	taintable.Taint()
	if err := taintedConn.Close(); err != nil {
		t.Fatalf("close tainted connection: %v", err)
	}
	if got := opener.IdleCount(); got != 0 {
		t.Fatalf("idle pooled connections after Taint=%d want=0", got)
	}
}

func BenchmarkGatewayShardControlOpenerPolls(b *testing.B) {
	clientProfile, _, serverProfile, clientNode, serverNode := makeShardControlPoolTestProfiles(b)
	srv := startTestPersistentShardControlServer(b, "127.0.0.1:0", serverProfile, []rafttransport.NodeID{clientNode}, false)
	defer srv.Close()

	dial := func(ctx context.Context, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	addr := srv.Addr()

	b.Run("UncachedOneHandshakePerPoll", func(b *testing.B) {
		var handshakes atomic.Uint64
		client := servicemetrics.Client{
			Open: func(ctx context.Context) (rafttransport.PeerConnection, error) {
				raw, err := dial(ctx, addr)
				if err != nil {
					return nil, err
				}
				conn, err := clientProfile.Client(ctx, raw, serverNode, rafttransport.TrafficShardControl, deadline)
				if err != nil {
					_ = raw.Close()
					return nil, err
				}
				handshakes.Add(1)
				return conn, nil
			},
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := client.ReadNode(b.Context()); err != nil {
				b.Fatalf("uncached poll failed: %v", err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(handshakes.Load())/float64(b.N), "handshakes/op")
	})

	b.Run("PooledPersistentMTLS", func(b *testing.B) {
		opener, err := newGatewayShardControlOpener(
			clientProfile, deadline, dial,
			[]gateway.ReplicatedEndpoint{{Node: serverNode, NodeIncarnation: 1, ControlAddress: addr}},
			8,
		)
		if err != nil {
			b.Fatal(err)
		}
		defer opener.Close()
		client := servicemetrics.Client{
			Open: func(ctx context.Context) (rafttransport.PeerConnection, error) {
				return opener.OpenShardControl(ctx, serverNode)
			},
		}
		// Warm up the single persistent mTLS stream before timing steady-state polls.
		if _, err := client.ReadNode(b.Context()); err != nil {
			b.Fatalf("warmup poll failed: %v", err)
		}
		beforeHandshakes := opener.Handshakes()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := client.ReadNode(b.Context()); err != nil {
				b.Fatalf("pooled poll failed: %v", err)
			}
		}
		b.StopTimer()
		deltaHandshakes := opener.Handshakes() - beforeHandshakes
		b.ReportMetric(float64(deltaHandshakes)/float64(b.N), "handshakes/op")
	})
}
