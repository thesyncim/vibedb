package gatewayruntime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/pgwire"
)

type runtimeNotifyClient struct {
	conn   net.Conn
	reader *bufio.Reader
	pid    int32
}

func dialRuntimePG(t *testing.T, addr string) *runtimeNotifyClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial pg %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	c := &runtimeNotifyClient{conn: conn, reader: bufio.NewReader(conn)}
	startup := binary.BigEndian.AppendUint32(nil, 3<<16)
	startup = append(startup, "user\x00local\x00database\x00vibedb\x00\x00"...)
	if _, err := conn.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(startup)+4)), startup...)); err != nil {
		t.Fatalf("write startup: %v", err)
	}
	for {
		tag, body := c.recvRaw(t, 5*time.Second)
		switch tag {
		case 'K':
			c.pid = int32(binary.BigEndian.Uint32(body[:4]))
		case 'E':
			t.Fatalf("startup error: %q", string(body))
		case 'Z':
			return c
		}
	}
}

func (c *runtimeNotifyClient) recvRaw(t *testing.T, timeout time.Duration) (byte, []byte) {
	t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()
	var head [5]byte
	if _, err := io.ReadFull(c.reader, head[:]); err != nil {
		t.Fatalf("read header: %v", err)
	}
	body := make([]byte, int(binary.BigEndian.Uint32(head[1:]))-4)
	if _, err := io.ReadFull(c.reader, body); err != nil {
		t.Fatalf("read body: %v", err)
	}
	return head[0], body
}

func (c *runtimeNotifyClient) execOK(t *testing.T, sqlText string) {
	t.Helper()
	q := append([]byte(sqlText), 0)
	frame := append([]byte{'Q'}, binary.BigEndian.AppendUint32(nil, uint32(len(q)+4))...)
	if _, err := c.conn.Write(append(frame, q...)); err != nil {
		t.Fatalf("write query %q: %v", sqlText, err)
	}
	for {
		tag, body := c.recvRaw(t, 5*time.Second)
		switch tag {
		case 'E':
			t.Fatalf("query %q failed: %q", sqlText, string(body))
		case 'Z':
			return
		}
	}
}

func (c *runtimeNotifyClient) recvNotify(t *testing.T, timeout time.Duration) (int32, string, string) {
	t.Helper()
	tag, body := c.recvRaw(t, timeout)
	if tag != 'A' {
		t.Fatalf("expected 'A', got %q (%q)", string(rune(tag)), string(body))
	}
	pid := int32(binary.BigEndian.Uint32(body[:4]))
	rest := body[4:]
	i := bytes.IndexByte(rest, 0)
	ch := string(rest[:i])
	rest = rest[i+1:]
	j := bytes.IndexByte(rest, 0)
	return pid, ch, string(rest[:j])
}

func (c *runtimeNotifyClient) expectSilent(t *testing.T, wait time.Duration) {
	t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(wait))
	_, err := c.reader.Peek(1)
	_ = c.conn.SetReadDeadline(time.Time{})
	if err == nil {
		tag, body := c.recvRaw(t, time.Second)
		t.Fatalf("unexpected async message %q (%q)", string(rune(tag)), string(body))
	}
	ne, ok := err.(net.Error)
	if !ok || !ne.Timeout() {
		t.Fatalf("unexpected error while checking silence: %v", err)
	}
}

func TestGatewayRuntimeAuthenticatedCrossGatewayListenNotify(t *testing.T) {
	profiles, policy := runtimeControlTLSFixture(t, []serviceauthz.Entry{
		{Node: rafttransport.NodeID{0x11}, Capabilities: serviceauthz.AllCapabilities},
		{Node: rafttransport.NodeID{0x22}, Capabilities: serviceauthz.AllCapabilities},
		{Node: rafttransport.NodeID{0x33}, Capabilities: serviceauthz.CapabilityDataRead}, // unauthorized for control topology
	})

	rtA := runtimeParticipantForTest(t, profiles[0], policy)
	rtB := runtimeParticipantForTest(t, profiles[1], policy)
	snap := rtA.holder.Current()

	roster := []gatewayControlEndpoint{
		{Member: gateway.ClusterCatalogDrainMember{Node: profiles[0].LocalIdentity().Node, Incarnation: 1}, Address: "127.0.0.1:0"},
		{Member: gateway.ClusterCatalogDrainMember{Node: profiles[1].LocalIdentity().Node, Incarnation: 2}, Address: "127.0.0.1:0"},
	}
	bounds := persistedGatewayReplicaBounds{
		MaxConnections: 16, MaxHandshakes: 8, MaxConcurrentDrains: 4, ReadTimeout: 5000, WriteTimeout: 5000,
	}
	if err := rtA.openCatalogDrainService(gatewayReplicaControlManifest{Local: roster[0], Gateways: roster, Bounds: bounds}, testReplicaHealthCatalog{snap}); err != nil {
		t.Fatalf("openCatalogDrainService A: %v", err)
	}
	if err := rtB.openCatalogDrainService(gatewayReplicaControlManifest{Local: roster[1], Gateways: roster, Bounds: bounds}, testReplicaHealthCatalog{snap}); err != nil {
		t.Fatalf("openCatalogDrainService B: %v", err)
	}
	roster[0].Address = rtA.controlListener.Addr().String()
	roster[1].Address = rtB.controlListener.Addr().String()

	dial := func(ctx context.Context, addr string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}
	deadline := servicetls.FixedDeadline(5 * time.Second)
	for i, rt := range []*Runtime{rtA, rtB} {
		opener, err := newGatewayClusterControlOpener(profiles[i], deadline, dial, roster, 4)
		if err != nil {
			t.Fatalf("newGatewayClusterControlOpener %d: %v", i, err)
		}
		rt.clusterControlOpener = opener
	}

	// Start both mTLS gateway-control servers.
	ctrlCtx, ctrlCancel := context.WithCancel(context.Background())
	t.Cleanup(ctrlCancel)
	ctrlDone := make([]chan error, 2)
	for i, rt := range []*Runtime{rtA, rtB} {
		ctrlDone[i] = make(chan error, 1)
		go func(idx int, runtime *Runtime) {
			ctrlDone[idx] <- runtime.controlTLS.Serve(ctrlCtx, runtime.controlListener, servicetls.Limits{
				MaxConnections: 16, MaxHandshakes: 8, HandshakeDeadline: deadline,
			}, func(connCtx context.Context, conn rafttransport.PeerConnection) {
				_ = runtime.serveGatewayControlConnection(connCtx, conn)
			})
		}(i, rt)
	}

	// Start PostgreSQL endpoints on both runtimes wired with openClusterNotificationBus.
	startPG := func(rt *Runtime) (string, *pgwire.Server) {
		var addr string
		logf := func(format string, args ...any) {
			if strings.Contains(format, "PostgreSQL RF3 endpoint") && len(args) > 0 {
				addr = args[0].(net.Addr).String()
			}
		}
		bus := rt.openClusterNotificationBus(logf)
		if bus == nil {
			t.Fatal("openClusterNotificationBus returned nil for multi-gateway runtime")
		}
		srv, err := startGatewayPostgreSQLWithOptions(ctrlCtx, PGEndpointOptions{
			Address:         "127.0.0.1:0",
			NotificationBus: bus,
		}, rt.exec, rt.config.InternalAuthority, nil, logf, nil)
		if err != nil {
			t.Fatalf("startGatewayPostgreSQLWithOptions: %v", err)
		}
		return addr, srv
	}
	addrA, srvA := startPG(rtA)
	addrB, srvB := startPG(rtB)

	pubA := dialRuntimePG(t, addrA)
	localSubA := dialRuntimePG(t, addrA)
	subB := dialRuntimePG(t, addrB)

	localSubA.execOK(t, "LISTEN orders")
	subB.execOK(t, "LISTEN orders")

	// 1. Authenticated mTLS cross-gateway NOTIFY from A -> B, zero dup on A.
	pubA.execOK(t, "NOTIFY orders, 'mtls-hello'")
	pid, ch, payload := subB.recvNotify(t, 5*time.Second)
	if pid != pubA.pid || ch != "orders" || payload != "mtls-hello" {
		t.Fatalf("Gateway B received (%d, %q, %q), want (%d, orders, mtls-hello)", pid, ch, payload, pubA.pid)
	}
	subB.expectSilent(t, 50*time.Millisecond)

	pid, ch, payload = localSubA.recvNotify(t, 3*time.Second)
	if pid != pubA.pid || ch != "orders" || payload != "mtls-hello" {
		t.Fatalf("Gateway A local received (%d, %q, %q), want (%d, orders, mtls-hello)", pid, ch, payload, pubA.pid)
	}
	localSubA.expectSilent(t, 50*time.Millisecond)

	// 2. Transactional ROLLBACK delivers nothing; COMMIT delivers across mTLS.
	pubA.execOK(t, "BEGIN")
	pubA.execOK(t, "NOTIFY orders, 'rolled-back'")
	pubA.execOK(t, "ROLLBACK")
	subB.expectSilent(t, 60*time.Millisecond)

	pubA.execOK(t, "BEGIN")
	pubA.execOK(t, "SELECT pg_notify('orders', 'committed-mtls')")
	pubA.execOK(t, "COMMIT")
	pid, ch, payload = subB.recvNotify(t, 5*time.Second)
	if pid != pubA.pid || ch != "orders" || payload != "committed-mtls" {
		t.Fatalf("Gateway B COMMIT received (%d, %q, %q), want (%d, orders, committed-mtls)", pid, ch, payload, pubA.pid)
	}

	// 3. Unauthorized non-roster peer (profiles[2]) cannot inject cluster notifications.
	rawConn, err := dial(context.Background(), roster[1].Address)
	if err == nil {
		peerConn, tlsErr := profiles[2].WithLocalGatewayControlConnections().Client(
			context.Background(), rawConn, profiles[1].LocalIdentity().Node,
			rafttransport.TrafficGatewayControl, deadline,
		)
		if tlsErr == nil {
			_ = gateway.WriteNotificationBatch(peerConn, []pgwire.NotificationEvent{{
				Origin: "spoofed", PID: 999, Channel: "orders", Payload: "injected",
			}})
			ackErr := gateway.ReadNotificationAck(peerConn)
			_ = peerConn.Close()
			if ackErr == nil {
				t.Fatal("unauthorized peer unexpectedly received notify ACK")
			}
		} else {
			_ = rawConn.Close()
		}
	}
	subB.expectSilent(t, 60*time.Millisecond)

	// 4. Clean teardown of servers, buses, and control listeners.
	_ = srvA.Close()
	_ = srvB.Close()
	if b := rtA.notifyBus.Swap(nil); b != nil {
		if err := b.Close(); err != nil {
			t.Fatalf("busA Close: %v", err)
		}
		if st := b.Stats(); st.ActiveSubscribers != 0 || st.ActivePeerWorkers != 0 {
			t.Fatalf("busA active workers after Close: %+v", st)
		}
	}
	if b := rtB.notifyBus.Swap(nil); b != nil {
		if err := b.Close(); err != nil {
			t.Fatalf("busB Close: %v", err)
		}
		if st := b.Stats(); st.ActiveSubscribers != 0 || st.ActivePeerWorkers != 0 {
			t.Fatalf("busB active workers after Close: %+v", st)
		}
	}
	ctrlCancel()
	_ = rtA.controlListener.Close()
	_ = rtB.controlListener.Close()
	for i := range ctrlDone {
		if err := <-ctrlDone[i]; err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, net.ErrClosed) {
			t.Fatalf("control server %d exit error: %v", i, err)
		}
	}
}
