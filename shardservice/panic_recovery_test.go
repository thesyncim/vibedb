package shardservice

import (
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type panicOnReadConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *panicOnReadConn) Read([]byte) (int, error) {
	panic("injected shard conn panic")
}

func (c *panicOnReadConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

func TestServerRecoversConnectionPanicAndContinuesServing(t *testing.T) {
	errCh := make(chan error, 4)
	srv, _ := newServer(t, Options{
		MaxConnections: 1, // Forces panic cleanup to release slot before conn 2 can be admitted.
		OnError: func(err error) {
			errCh <- err
		},
	})

	// Connection 1 panics inside c.loop() on first Read.
	client1, server1 := net.Pipe()
	defer client1.Close()
	panicking := &panicOnReadConn{Conn: server1}

	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(panicking)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("ServeConn did not return after panic")
	}

	if !panicking.closed.Load() {
		t.Fatal("panicking connection was not closed")
	}

	select {
	case gotErr := <-errCh:
		msg := gotErr.Error()
		if !strings.Contains(msg, "injected shard conn panic") {
			t.Fatalf("OnError = %q, want panic payload", msg)
		}
		if !strings.Contains(msg, "goroutine ") {
			t.Fatalf("OnError = %q, want stack trace", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for OnError panic report")
	}

	// Verify connection slot was released and subsequent connections still succeed.
	srv.mu.Lock()
	active := len(srv.conns)
	srv.mu.Unlock()
	if active != 0 {
		t.Fatalf("active connections after panic = %d, want 0", active)
	}

	client2 := dial(t, srv)
	resp := exec(t, client2, ownedRequest(`CREATE TABLE recovered_items (id TEXT PRIMARY KEY)`))
	if resp.Kind == ResponseError {
		t.Fatalf("follow-up response error: %s: %s", resp.ErrorKind, resp.ErrorMessage)
	}
}
