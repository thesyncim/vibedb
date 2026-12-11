package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

type notifyWireClient struct {
	conn   net.Conn
	reader *bufio.Reader
	pid    int32
	done   chan struct{}
	once   sync.Once
}

func dialNotifyGateway(t *testing.T, server *pgwire.Server) *notifyWireClient {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.ServeConn(serverConn)
	}()
	c := &notifyWireClient{
		conn:   clientConn,
		reader: bufio.NewReader(clientConn),
		done:   done,
	}
	t.Cleanup(c.close)

	var body []byte
	body = binary.BigEndian.AppendUint32(body, 196608)
	body = append(body, "user\x00tester\x00database\x00app\x00\x00"...)
	startup := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(startup[:4], uint32(len(startup)))
	copy(startup[4:], body)
	if _, err := clientConn.Write(startup); err != nil {
		t.Fatalf("write startup: %v", err)
	}
	for {
		tag, msgBody := c.recvRaw(t, 5*time.Second)
		switch tag {
		case 'K':
			if len(msgBody) != 8 {
				t.Fatalf("invalid BackendKeyData len %d", len(msgBody))
			}
			c.pid = int32(binary.BigEndian.Uint32(msgBody[:4]))
		case 'E':
			t.Fatalf("startup error: %q", string(msgBody))
		case 'Z':
			if c.pid == 0 {
				t.Fatal("startup completed without BackendKeyData PID")
			}
			return c
		}
	}
}

func (c *notifyWireClient) close() {
	c.once.Do(func() {
		_ = c.conn.Close()
		<-c.done
	})
}

func (c *notifyWireClient) recvRaw(t *testing.T, timeout time.Duration) (byte, []byte) {
	t.Helper()
	if err := c.conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()
	var hdr [5]byte
	if _, err := io.ReadFull(c.reader, hdr[:]); err != nil {
		t.Fatalf("read pgwire header: %v", err)
	}
	n := int(binary.BigEndian.Uint32(hdr[1:])) - 4
	if n < 0 {
		t.Fatalf("invalid pgwire length %d", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(c.reader, body); err != nil {
		t.Fatalf("read pgwire body: %v", err)
	}
	return hdr[0], body
}

func (c *notifyWireClient) execExpectOK(t *testing.T, sqlText, wantTag string) []byte {
	t.Helper()
	frame := make([]byte, 0, 5+len(sqlText)+1)
	frame = append(frame, 'Q')
	frame = binary.BigEndian.AppendUint32(frame, uint32(4+len(sqlText)+1))
	frame = append(frame, sqlText...)
	frame = append(frame, 0)
	if _, err := c.conn.Write(frame); err != nil {
		t.Fatalf("write query %q: %v", sqlText, err)
	}
	var gotTag string
	var gotAsync []byte
	for {
		tag, body := c.recvRaw(t, 5*time.Second)
		switch tag {
		case 'C':
			gotTag = strings.TrimRight(string(body), "\x00")
		case 'A':
			gotAsync = body
		case 'E':
			t.Fatalf("query %q failed unexpectedly: %q", sqlText, string(body))
		case 'Z':
			if wantTag != "" && gotTag != wantTag {
				t.Fatalf("query %q tag = %q, want %q", sqlText, gotTag, wantTag)
			}
			return gotAsync
		}
	}
}

func (c *notifyWireClient) execExpectError(t *testing.T, sqlText, wantSQLState string) {
	t.Helper()
	frame := make([]byte, 0, 5+len(sqlText)+1)
	frame = append(frame, 'Q')
	frame = binary.BigEndian.AppendUint32(frame, uint32(4+len(sqlText)+1))
	frame = append(frame, sqlText...)
	frame = append(frame, 0)
	if _, err := c.conn.Write(frame); err != nil {
		t.Fatalf("write query %q: %v", sqlText, err)
	}
	var gotCode string
	for {
		tag, body := c.recvRaw(t, 5*time.Second)
		switch tag {
		case 'E':
			for pos := 0; pos < len(body) && body[pos] != 0; {
				fieldType := body[pos]
				pos++
				end := bytes.IndexByte(body[pos:], 0)
				if end < 0 {
					break
				}
				if fieldType == 'C' {
					gotCode = string(body[pos : pos+end])
				}
				pos += end + 1
			}
		case 'Z':
			if gotCode != wantSQLState {
				t.Fatalf("query %q SQLSTATE = %q, want %q", sqlText, gotCode, wantSQLState)
			}
			return
		}
	}
}

func decodePGNotificationBody(t *testing.T, body []byte) (pid int32, channel, payload string) {
	t.Helper()
	if len(body) < 6 {
		t.Fatalf("short NotificationResponse body (%d bytes)", len(body))
	}
	pid = int32(binary.BigEndian.Uint32(body[:4]))
	rest := body[4:]
	chEnd := bytes.IndexByte(rest, 0)
	if chEnd < 0 {
		t.Fatal("missing channel NUL terminator")
	}
	channel = string(rest[:chEnd])
	rest = rest[chEnd+1:]
	plEnd := bytes.IndexByte(rest, 0)
	if plEnd < 0 || plEnd != len(rest)-1 {
		t.Fatal("invalid payload NUL terminator")
	}
	payload = string(rest[:plEnd])
	return pid, channel, payload
}

func (c *notifyWireClient) recvNotification(t *testing.T, timeout time.Duration) (int32, string, string) {
	t.Helper()
	tag, body := c.recvRaw(t, timeout)
	if tag != 'A' {
		t.Fatalf("expected NotificationResponse ('A'), got %q (%q)", string(rune(tag)), string(body))
	}
	return decodePGNotificationBody(t, body)
}

func (c *notifyWireClient) expectNoAsync(t *testing.T, wait time.Duration) {
	t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(wait))
	_, err := c.reader.Peek(1)
	_ = c.conn.SetReadDeadline(time.Time{})
	if err == nil {
		tag, body := c.recvRaw(t, time.Second)
		t.Fatalf("expected no async message, but received %q (%q)", string(rune(tag)), string(body))
	}
	ne, ok := err.(net.Error)
	if !ok || !ne.Timeout() {
		t.Fatalf("unexpected read error while asserting silence: %v", err)
	}
}

func newNotifyTestGatewayServer(t *testing.T, nodeSeed byte, bus pgwire.NotificationBroker) *pgwire.Server {
	t.Helper()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{nodeSeed}, Generation: 1}
	backend := &PostgreSQLBackend{
		Executor:        executor,
		Authorize:       func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		NotificationBus: bus,
	}
	srv, err := pgwire.NewServerWithBackend(backend, pgwire.Options{
		Auth:     pgwire.Trust(),
		Database: "app",
	})
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return srv
}

func TestGatewayClusterNotifySharedBusMultiGateway(t *testing.T) {
	bus := NewClusterNotificationBus(ClusterNotificationBusOptions{})
	t.Cleanup(func() { _ = bus.Close() })

	gwA := newNotifyTestGatewayServer(t, 0xA1, bus)
	gwB := newNotifyTestGatewayServer(t, 0xB2, bus)

	pubA := dialNotifyGateway(t, gwA)
	localSubA := dialNotifyGateway(t, gwA)
	subB := dialNotifyGateway(t, gwB)
	pubB := dialNotifyGateway(t, gwB)

	localSubA.execExpectOK(t, "LISTEN orders", "LISTEN")
	subB.execExpectOK(t, "LISTEN orders", "LISTEN")

	// 1. Gateway A NOTIFY -> idle listener on Gateway B receives exact
	// NotificationResponse; local listener on Gateway A receives it ONCE.
	pubA.execExpectOK(t, "NOTIFY orders, 'hello'", "NOTIFY")

	pid, ch, payload := subB.recvNotification(t, 3*time.Second)
	if pid != pubA.pid || ch != "orders" || payload != "hello" {
		t.Fatalf("Gateway B got (%d, %q, %q), want (%d, orders, hello)", pid, ch, payload, pubA.pid)
	}
	subB.expectNoAsync(t, 40*time.Millisecond)

	pid, ch, payload = localSubA.recvNotification(t, 3*time.Second)
	if pid != pubA.pid || ch != "orders" || payload != "hello" {
		t.Fatalf("Gateway A local got (%d, %q, %q), want (%d, orders, hello)", pid, ch, payload, pubA.pid)
	}
	localSubA.expectNoAsync(t, 50*time.Millisecond)

	// 2. Gateway A SELECT pg_notify() -> delivered to both gateways without dup.
	pubA.execExpectOK(t, "SELECT pg_notify('orders', 'via-pg-notify')", "SELECT 1")
	pid, ch, payload = subB.recvNotification(t, 3*time.Second)
	if pid != pubA.pid || ch != "orders" || payload != "via-pg-notify" {
		t.Fatalf("Gateway B pg_notify got (%d, %q, %q)", pid, ch, payload)
	}
	pid, ch, payload = localSubA.recvNotification(t, 3*time.Second)
	if pid != pubA.pid || ch != "orders" || payload != "via-pg-notify" {
		t.Fatalf("Gateway A local pg_notify got (%d, %q, %q)", pid, ch, payload)
	}
	localSubA.expectNoAsync(t, 40*time.Millisecond)

	// 3. Reverse direction: Gateway B NOTIFY -> Gateway A receives exact event.
	pubB.execExpectOK(t, "NOTIFY orders, 'from-gw-b'", "NOTIFY")
	pid, ch, payload = localSubA.recvNotification(t, 3*time.Second)
	if pid != pubB.pid || ch != "orders" || payload != "from-gw-b" {
		t.Fatalf("Gateway A got (%d, %q, %q), want (%d, orders, from-gw-b)", pid, ch, payload, pubB.pid)
	}
	pid, ch, payload = subB.recvNotification(t, 3*time.Second)
	if pid != pubB.pid || ch != "orders" || payload != "from-gw-b" {
		t.Fatalf("Gateway B local got (%d, %q, %q)", pid, ch, payload)
	}
	subB.expectNoAsync(t, 40*time.Millisecond)
}

func TestGatewayClusterNotifyTransactionalSemantics(t *testing.T) {
	bus := NewClusterNotificationBus(ClusterNotificationBusOptions{})
	t.Cleanup(func() { _ = bus.Close() })

	gwA := newNotifyTestGatewayServer(t, 0xA1, bus)
	gwB := newNotifyTestGatewayServer(t, 0xB2, bus)

	pubA := dialNotifyGateway(t, gwA)
	subB := dialNotifyGateway(t, gwB)
	subB.execExpectOK(t, "LISTEN ch", "LISTEN")

	// 1. BEGIN; NOTIFY ch, 'p1'; ROLLBACK; delivers NOTHING to Gateway B.
	pubA.execExpectOK(t, "BEGIN", "BEGIN")
	pubA.execExpectOK(t, "NOTIFY ch, 'p1'", "NOTIFY")
	pubA.execExpectOK(t, "SELECT pg_notify('ch', 'p1-fn')", "SELECT 1")
	subB.expectNoAsync(t, 40*time.Millisecond)
	pubA.execExpectOK(t, "ROLLBACK", "ROLLBACK")
	subB.expectNoAsync(t, 60*time.Millisecond)
	if stats := bus.Stats(); stats.PublishedLocal != 0 {
		t.Fatalf("bus published %d events after ROLLBACK, want 0", stats.PublishedLocal)
	}

	// 2. BEGIN; NOTIFY ch, 'p2'; COMMIT; delivers 'p2' to Gateway B.
	pubA.execExpectOK(t, "BEGIN", "BEGIN")
	pubA.execExpectOK(t, "NOTIFY ch, 'p2'", "NOTIFY")
	subB.expectNoAsync(t, 40*time.Millisecond)
	pubA.execExpectOK(t, "COMMIT", "COMMIT")
	pid, ch, payload := subB.recvNotification(t, 3*time.Second)
	if pid != pubA.pid || ch != "ch" || payload != "p2" {
		t.Fatalf("Gateway B COMMIT got (%d, %q, %q), want (%d, ch, p2)", pid, ch, payload, pubA.pid)
	}
	subB.expectNoAsync(t, 40*time.Millisecond)

	// 3. SAVEPOINT / ROLLBACK TO SAVEPOINT + deduplication inside COMMIT.
	pubA.execExpectOK(t, "BEGIN", "BEGIN")
	pubA.execExpectOK(t, "NOTIFY ch, 'first'", "NOTIFY")
	pubA.execExpectOK(t, "NOTIFY ch, 'first'", "NOTIFY")
	pubA.execExpectOK(t, "SAVEPOINT sp1", "SAVEPOINT")
	pubA.execExpectOK(t, "NOTIFY ch, 'discarded'", "NOTIFY")
	pubA.execExpectOK(t, "ROLLBACK TO SAVEPOINT sp1", "ROLLBACK")
	pubA.execExpectOK(t, "SELECT pg_notify('ch', 'second')", "SELECT 1")
	pubA.execExpectOK(t, "COMMIT", "COMMIT")

	_, ch1, p1 := subB.recvNotification(t, 3*time.Second)
	_, ch2, p2 := subB.recvNotification(t, 3*time.Second)
	if ch1 != "ch" || p1 != "first" || ch2 != "ch" || p2 != "second" {
		t.Fatalf("savepoint+dedup got (%q,%q) then (%q,%q), want (ch,first) then (ch,second)", ch1, p1, ch2, p2)
	}
	subB.expectNoAsync(t, 40*time.Millisecond)
}

func TestGatewayClusterNotifyUnlistenAndOversizedPayload(t *testing.T) {
	bus := NewClusterNotificationBus(ClusterNotificationBusOptions{})
	t.Cleanup(func() { _ = bus.Close() })

	gwA := newNotifyTestGatewayServer(t, 0xA1, bus)
	gwB := newNotifyTestGatewayServer(t, 0xB2, bus)

	pubA := dialNotifyGateway(t, gwA)
	subB := dialNotifyGateway(t, gwB)

	subB.execExpectOK(t, "LISTEN ch1", "LISTEN")
	subB.execExpectOK(t, "LISTEN ch2", "LISTEN")

	// UNLISTEN ch1 stops ch1 while ch2 continues.
	subB.execExpectOK(t, "UNLISTEN ch1", "UNLISTEN")
	pubA.execExpectOK(t, "NOTIFY ch1, 'dropped'", "NOTIFY")
	pubA.execExpectOK(t, "NOTIFY ch2, 'delivered'", "NOTIFY")
	_, ch, payload := subB.recvNotification(t, 3*time.Second)
	if ch != "ch2" || payload != "delivered" {
		t.Fatalf("after UNLISTEN ch1 got (%q, %q), want (ch2, delivered)", ch, payload)
	}
	subB.expectNoAsync(t, 40*time.Millisecond)

	// UNLISTEN * stops all remaining channels.
	subB.execExpectOK(t, "UNLISTEN *", "UNLISTEN")
	pubA.execExpectOK(t, "NOTIFY ch2, 'dropped-all'", "NOTIFY")
	subB.expectNoAsync(t, 40*time.Millisecond)

	// Oversized payload (>8000 bytes) rejected at SQL layer AND direct bus API.
	subB.execExpectOK(t, "LISTEN lim", "LISTEN")
	exact := strings.Repeat("z", pgwire.MaxNotifyPayloadBytes)
	pubA.execExpectOK(t, "NOTIFY lim, '"+exact+"'", "NOTIFY")
	_, ch, payload = subB.recvNotification(t, 3*time.Second)
	if ch != "lim" || payload != exact {
		t.Fatalf("8000-byte cross-gateway payload mismatch: ch=%q len=%d", ch, len(payload))
	}

	tooLong := strings.Repeat("q", pgwire.MaxNotifyPayloadBytes+1)
	pubA.execExpectError(t, "NOTIFY lim, '"+tooLong+"'", "22023")
	pubA.execExpectError(t, "SELECT pg_notify('lim', '"+tooLong+"')", "22023")
	subB.expectNoAsync(t, 40*time.Millisecond)

	if err := bus.Publish(context.Background(), pgwire.NotificationEvent{
		Origin:  "gwA",
		PID:     1,
		Channel: "lim",
		Payload: tooLong,
	}); !errors.Is(err, ErrInvalidNotification) {
		t.Fatalf("bus.Publish(>8000) = %v, want ErrInvalidNotification", err)
	}
	if err := bus.DeliverRemote(pgwire.NotificationEvent{
		Origin:  "gwA",
		PID:     1,
		Channel: "lim",
		Payload: tooLong,
	}); !errors.Is(err, ErrInvalidNotification) {
		t.Fatalf("bus.DeliverRemote(>8000) = %v, want ErrInvalidNotification", err)
	}
}

// tcpNotifyPeerTransport exercises the canonical binary wire codec over real
// loopback TCP sockets between independent ClusterNotificationBus instances,
// including optional faulty/dead peers for isolation verification.
type tcpNotifyPeerTransport struct {
	mu          sync.RWMutex
	peers       map[string]string // peerID -> tcp address ("" simulates unreachable peer)
	failPeers   map[string]error
	batchesSent atomic.Int64
}

func (tr *tcpNotifyPeerTransport) PeerIDs() []string {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	out := make([]string, 0, len(tr.peers))
	for id := range tr.peers {
		out = append(out, id)
	}
	return out
}

func (tr *tcpNotifyPeerTransport) removePeer(id string) {
	tr.mu.Lock()
	delete(tr.peers, id)
	delete(tr.failPeers, id)
	tr.mu.Unlock()
}

func (tr *tcpNotifyPeerTransport) SendBatch(ctx context.Context, peerID string, batch []pgwire.NotificationEvent) error {
	tr.mu.RLock()
	addr := tr.peers[peerID]
	forcedErr := tr.failPeers[peerID]
	tr.mu.RUnlock()
	if forcedErr != nil {
		return forcedErr
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	if err := WriteNotificationBatch(conn, batch); err != nil {
		return err
	}
	if err := ReadNotificationAck(conn); err != nil {
		return err
	}
	tr.batchesSent.Add(1)
	return nil
}

func serveTCPNotifyReceiver(t *testing.T, bus *ClusterNotificationBus) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp notify receiver: %v", err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))
				events, err := ReadNotificationBatch(c)
				if err != nil {
					return
				}
				if err := bus.DeliverRemoteBatch(events); err != nil {
					return
				}
				_ = WriteNotificationAck(c)
			}(conn)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})
	return ln.Addr().String()
}

func TestGatewayClusterNotifyPeerTCPFanoutAndIsolation(t *testing.T) {
	// Independent busB on Gateway B with its own peer transport pointing back to
	// a dead peer so we also prove DeliverRemoteBatch NEVER re-forwards (zero echo loop).
	busB := NewClusterNotificationBus(ClusterNotificationBusOptions{
		PeerTransport: &tcpNotifyPeerTransport{
			peers:     map[string]string{"dead-peer": ""},
			failPeers: map[string]error{"dead-peer": errors.New("should never be called on DeliverRemote")},
		},
	})
	t.Cleanup(func() { _ = busB.Close() })
	addrB := serveTCPNotifyReceiver(t, busB)

	var peerErrCount atomic.Int64
	transportA := &tcpNotifyPeerTransport{
		peers: map[string]string{
			"gw-b":      addrB,
			"dead-peer": "",
		},
		failPeers: map[string]error{
			"dead-peer": errors.New("peer unreachable"),
		},
	}
	busA := NewClusterNotificationBus(ClusterNotificationBusOptions{
		PeerTransport:   transportA,
		PeerSendTimeout: 2 * time.Second,
		OnPeerError: func(peerID string, _ error) {
			if peerID == "dead-peer" {
				peerErrCount.Add(1)
			}
		},
	})
	t.Cleanup(func() { _ = busA.Close() })

	gwA := newNotifyTestGatewayServer(t, 0xA1, busA)
	gwB := newNotifyTestGatewayServer(t, 0xB2, busB)

	pubA := dialNotifyGateway(t, gwA)
	localSubA := dialNotifyGateway(t, gwA)
	subB := dialNotifyGateway(t, gwB)

	localSubA.execExpectOK(t, "LISTEN jobs", "LISTEN")
	subB.execExpectOK(t, "LISTEN jobs", "LISTEN")

	// Publish 30 ordered events on Gateway A while dead-peer fails concurrently.
	// Gateway B must receive ALL 30 in exact FIFO order and never echo back.
	const total = 30
	for i := range total {
		pubA.execExpectOK(t, fmt.Sprintf("NOTIFY jobs, 'job-%02d'", i), "NOTIFY")
	}

	for i := range total {
		want := fmt.Sprintf("job-%02d", i)
		pid, ch, payload := subB.recvNotification(t, 5*time.Second)
		if pid != pubA.pid || ch != "jobs" || payload != want {
			t.Fatalf("Gateway B event %d = (%d, %q, %q), want (%d, jobs, %q)", i, pid, ch, payload, pubA.pid, want)
		}
		pid, ch, payload = localSubA.recvNotification(t, 3*time.Second)
		if pid != pubA.pid || ch != "jobs" || payload != want {
			t.Fatalf("Gateway A local event %d = (%d, %q, %q), want (%d, jobs, %q)", i, pid, ch, payload, pubA.pid, want)
		}
	}
	subB.expectNoAsync(t, 50*time.Millisecond)
	localSubA.expectNoAsync(t, 50*time.Millisecond)

	// Verify Gateway B never re-forwarded remote notifications (zero echo loop).
	statsB := busB.Stats()
	if statsB.DeliveredRemote != total || statsB.ForwardedPeer != 0 || statsB.PeerSendErrors != 0 {
		t.Fatalf("Gateway B stats = %+v, want DeliveredRemote=%d ForwardedPeer=0 PeerSendErrors=0", statsB, total)
	}

	// Verify dead peer errors were isolated and dynamic peer removal prunes worker.
	deadline := time.Now().Add(2 * time.Second)
	for peerErrCount.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if peerErrCount.Load() == 0 {
		t.Fatal("expected OnPeerError callback for dead-peer")
	}
	transportA.removePeer("dead-peer")
	pubA.execExpectOK(t, "NOTIFY jobs, 'after-prune'", "NOTIFY")
	_, _, payload := subB.recvNotification(t, 3*time.Second)
	if payload != "after-prune" {
		t.Fatalf("after-prune payload = %q, want after-prune", payload)
	}
	if got := busA.Stats().ActivePeerWorkers; got != 1 {
		t.Fatalf("ActivePeerWorkers after pruning dead-peer = %d, want 1", got)
	}
}

func TestGatewayClusterNotifyWireCodecValidation(t *testing.T) {
	// Valid round-trip including exact 8000-byte payload.
	want := []pgwire.NotificationEvent{
		{Origin: "origin-1", PID: 42, Channel: "orders", Payload: ""},
		{Origin: "origin-2", PID: 777, Channel: "MixedCase", Payload: strings.Repeat("x", pgwire.MaxNotifyPayloadBytes)},
	}
	encoded, err := EncodeNotificationBatch(want)
	if err != nil {
		t.Fatalf("EncodeNotificationBatch: %v", err)
	}
	got, err := DecodeNotificationBatch(encoded)
	if err != nil {
		t.Fatalf("DecodeNotificationBatch: %v", err)
	}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("wire round-trip mismatch:\ngot  %+v\nwant %+v", got, want)
	}

	// Empty batch and oversized batch count rejected.
	if _, err := EncodeNotificationBatch(nil); !errors.Is(err, ErrNotificationWireCorrupt) {
		t.Fatalf("empty batch encode = %v, want ErrNotificationWireCorrupt", err)
	}
	tooMany := make([]pgwire.NotificationEvent, maxNotifyBatchEvents+1)
	for i := range tooMany {
		tooMany[i] = pgwire.NotificationEvent{Channel: "c"}
	}
	if _, err := EncodeNotificationBatch(tooMany); !errors.Is(err, ErrNotificationWireCorrupt) {
		t.Fatalf("oversized count encode = %v, want ErrNotificationWireCorrupt", err)
	}

	// Oversized payload > 8000 bytes rejected on encode AND decode.
	if _, err := EncodeNotificationBatch([]pgwire.NotificationEvent{{
		Channel: "c", Payload: strings.Repeat("a", pgwire.MaxNotifyPayloadBytes+1),
	}}); !errors.Is(err, ErrInvalidNotification) {
		t.Fatalf("oversized payload encode = %v, want ErrInvalidNotification", err)
	}

	// Malformed frames rejected on decode.
	badDisc := append([]byte(nil), encoded...)
	badDisc[0] ^= 0xff
	trailingOutside := append(append([]byte(nil), encoded...), 0x00)
	if _, err := DecodeNotificationBatch(trailingOutside); err == nil {
		t.Fatal("DecodeNotificationBatch(trailing-outside) succeeded, want error")
	}
	trailingInside := append(append([]byte(nil), encoded...), 0x00)
	binary.BigEndian.PutUint32(trailingInside[8:12], binary.BigEndian.Uint32(trailingInside[8:12])+1)
	truncated := encoded[:len(encoded)-1]
	zeroCount := append([]byte(nil), ClusterNotifyWireDiscriminator[:]...)
	zeroCount = binary.BigEndian.AppendUint32(zeroCount, 2)
	zeroCount = binary.BigEndian.AppendUint16(zeroCount, 0)

	// Hand-craft a wire frame with payloadLen = 8001 to verify decode rejects >8000 bytes.
	overPayload := make([]byte, 0, notifyWireHeaderBytes+2+10+1+pgwire.MaxNotifyPayloadBytes+1)
	overPayload = append(overPayload, ClusterNotifyWireDiscriminator[:]...)
	overPayload = binary.BigEndian.AppendUint32(overPayload, uint32(2+10+1+pgwire.MaxNotifyPayloadBytes+1))
	overPayload = binary.BigEndian.AppendUint16(overPayload, 1)
	overPayload = binary.BigEndian.AppendUint32(overPayload, 1)
	overPayload = binary.BigEndian.AppendUint16(overPayload, 0)
	overPayload = binary.BigEndian.AppendUint16(overPayload, 1)
	overPayload = append(overPayload, 'c')
	overPayload = binary.BigEndian.AppendUint16(overPayload, uint16(pgwire.MaxNotifyPayloadBytes+1))
	overPayload = append(overPayload, bytes.Repeat([]byte{'x'}, pgwire.MaxNotifyPayloadBytes+1)...)

	for name, raw := range map[string][]byte{
		"empty":           nil,
		"bad-disc":        badDisc,
		"trailing-inside": trailingInside,
		"truncated":       truncated,
		"zero-count":      zeroCount,
		"over-payload":    overPayload,
	} {
		if _, err := DecodeNotificationBatch(raw); err == nil {
			t.Fatalf("DecodeNotificationBatch(%s) succeeded, want error", name)
		}
		if _, err := ReadNotificationBatch(bytes.NewReader(raw)); err == nil {
			t.Fatalf("ReadNotificationBatch(%s) succeeded, want error", name)
		}
	}

	// ACK validation.
	var ackBuf bytes.Buffer
	if err := WriteNotificationAck(&ackBuf); err != nil {
		t.Fatalf("WriteNotificationAck: %v", err)
	}
	if err := ReadNotificationAck(&ackBuf); err != nil {
		t.Fatalf("ReadNotificationAck: %v", err)
	}
	if err := ReadNotificationAck(bytes.NewReader([]byte("BADACK!!"))); !errors.Is(err, ErrNotificationWireCorrupt) {
		t.Fatalf("ReadNotificationAck(corrupt) = %v, want ErrNotificationWireCorrupt", err)
	}
}

func TestGatewayClusterNotifyBoundedRingAndZeroGoroutineLeaks(t *testing.T) {
	// Settle goroutines before recording baseline.
	runtime.GC()
	time.Sleep(15 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	busB := NewClusterNotificationBus(ClusterNotificationBusOptions{MaxRingEntries: 16})
	addrB := serveTCPNotifyReceiver(t, busB)
	transportA := &tcpNotifyPeerTransport{
		peers: map[string]string{"gw-b": addrB},
	}
	busA := NewClusterNotificationBus(ClusterNotificationBusOptions{
		MaxRingEntries: 16,
		PeerTransport:  transportA,
	})

	gwA := newNotifyTestGatewayServer(t, 0xA1, busA)
	gwB := newNotifyTestGatewayServer(t, 0xB2, busB)

	pubA := dialNotifyGateway(t, gwA)
	subB := dialNotifyGateway(t, gwB)
	subB.execExpectOK(t, "LISTEN leak_ch", "LISTEN")

	const total = 40
	for i := range total {
		pubA.execExpectOK(t, fmt.Sprintf("NOTIFY leak_ch, 'm-%d'", i), "NOTIFY")
	}
	for i := range total {
		_, _, payload := subB.recvNotification(t, 5*time.Second)
		if want := fmt.Sprintf("m-%d", i); payload != want {
			t.Fatalf("event %d = %q, want %q", i, payload, want)
		}
	}

	// Verify ring buffer remained strictly bounded at 16 and kept newest 16 in order.
	recent := busA.Recent(0)
	if len(recent) != 16 {
		t.Fatalf("ring len = %d, want 16", len(recent))
	}
	for i, rec := range recent {
		wantSeq := uint64(total - 16 + i + 1)
		wantPayload := fmt.Sprintf("m-%d", total-16+i)
		if rec.Seq != wantSeq || rec.Event.Payload != wantPayload {
			t.Fatalf("ring[%d] = (seq=%d, payload=%q), want (seq=%d, payload=%q)",
				i, rec.Seq, rec.Event.Payload, wantSeq, wantPayload)
		}
	}

	// Close sessions, servers, and buses; verify zero active workers and zero goroutine leaks.
	pubA.close()
	subB.close()
	_ = gwA.Close()
	_ = gwB.Close()
	_ = busA.Close()
	_ = busB.Close()

	// Concurrent/idempotent Close must succeed cleanly.
	var closeWG sync.WaitGroup
	for range 4 {
		closeWG.Add(1)
		go func() {
			defer closeWG.Done()
			_ = busA.Close()
		}()
	}
	closeWG.Wait()

	if err := busA.Publish(context.Background(), pgwire.NotificationEvent{Channel: "leak_ch"}); !errors.Is(err, ErrNotificationBusClosed) {
		t.Fatalf("Publish after Close = %v, want ErrNotificationBusClosed", err)
	}
	for name, bus := range map[string]*ClusterNotificationBus{"busA": busA, "busB": busB} {
		st := bus.Stats()
		if st.ActiveSubscribers != 0 || st.ActivePeerWorkers != 0 {
			t.Fatalf("%s leaked workers after Close: %+v", name, st)
		}
	}

	// Allow receiver listener from serveTCPNotifyReceiver cleanup? Close happens on
	// t.Cleanup, so account for the 1 accept goroutine owned by serveTCPNotifyReceiver.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > baseGoroutines+2 {
		t.Fatalf("goroutine leak detected after Close: before=%d after=%d", baseGoroutines, after)
	}
}
