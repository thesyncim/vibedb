//go:build unix

package pgwire

import (
	"crypto/tls"
	"net"
	"testing"
)

func tcpPair(t testing.TB) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	cliCh := make(chan net.Conn, 1)
	errCh := make(chan error, 1)
	go func() {
		c, e := net.Dial("tcp", ln.Addr().String())
		if e != nil {
			errCh <- e
			return
		}
		cliCh <- c
	}()
	srv, err := ln.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	select {
	case err = <-errCh:
		_ = srv.Close()
		t.Fatalf("dial: %v", err)
		return nil, nil
	case cli := <-cliCh:
		return srv, cli
	}
}

func TestAdaptivePollWrapperDelegates(t *testing.T) {
	if wrapAdaptivePollConn(nil) != nil {
		t.Fatal("expected nil for nil conn")
	}

	p1, p2 := net.Pipe()
	defer p1.Close()
	defer p2.Close()
	if wrapAdaptivePollConn(p1) != p1 {
		t.Fatal("expected net.Pipe to remain unwrapped")
	}
	tlsConn := tls.Server(p1, &tls.Config{})
	if wrapAdaptivePollConn(tlsConn) != tlsConn {
		t.Fatal("expected *tls.Conn to remain unwrapped")
	}

	srv, cli := tcpPair(t)
	defer srv.Close()
	defer cli.Close()
	wrapped := wrapAdaptivePollConn(srv)
	if wrapped == srv {
		t.Fatal("expected *net.TCPConn to be wrapped")
	}
	if wrapAdaptivePollConn(wrapped) != wrapped {
		t.Fatal("expected double wrap to be idempotent")
	}
}
