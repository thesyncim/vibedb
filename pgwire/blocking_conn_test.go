//go:build unix

package pgwire

import (
	"bytes"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func dialLoopbackTCPPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	ch := make(chan net.Conn, 1)
	go func() {
		c, aerr := ln.Accept()
		if aerr == nil {
			ch <- c
		}
	}()
	cli, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	srv := <-ch
	tc := cli.(*net.TCPConn)
	ts := srv.(*net.TCPConn)
	_ = tc.SetNoDelay(true)
	_ = ts.SetNoDelay(true)
	return tc, ts
}

func TestBlockingTCPConnEchoDeadlineDemoteAndShutdown(t *testing.T) {
	cli, srv := dialLoopbackTCPPair(t)
	defer cli.Close()

	var counter atomic.Int32
	bt, ok := tryPromoteBlockingTCP(&counter, srv)
	if !ok || bt == nil {
		t.Fatal("expected plain *net.TCPConn promotion to succeed")
	}
	if counter.Load() != 1 {
		t.Fatalf("counter = %d, want 1", counter.Load())
	}
	// Non-TCP connections must decline cleanly.
	p1, p2 := net.Pipe()
	defer p1.Close()
	defer p2.Close()
	if _, ok := tryPromoteBlockingTCP(&counter, p1); ok {
		t.Fatal("expected net.Pipe promotion to decline")
	}

	// Echo round-trip.
	want := []byte("blocking-fd-roundtrip")
	go func() {
		_, _ = cli.Write(want)
	}()
	var buf [64]byte
	n, err := io.ReadFull(bt, buf[:len(want)])
	if err != nil || !bytes.Equal(buf[:n], want) {
		t.Fatalf("read = (%q, %v), want (%q, nil)", buf[:n], err, want)
	}
	if wn, werr := bt.Write(want); werr != nil || wn != len(want) {
		t.Fatalf("write = (%d, %v), want (%d, nil)", wn, werr, len(want))
	}
	var cbuf [64]byte
	if _, err := io.ReadFull(cli, cbuf[:len(want)]); err != nil || !bytes.Equal(cbuf[:len(want)], want) {
		t.Fatalf("client read = (%q, %v)", cbuf[:len(want)], err)
	}

	// Read deadline must fire with Timeout()==true.
	if err := bt.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	_, err = bt.Read(buf[:])
	if !isTimeout(err) {
		t.Fatalf("expected timeout error, got %v", err)
	}
	if err := bt.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("clear SetReadDeadline: %v", err)
	}

	// Demote restores O_NONBLOCK and delegates cleanly to bt.orig.
	bt.Demote()
	if counter.Load() != 0 {
		t.Fatalf("counter after Demote = %d, want 0", counter.Load())
	}
	go func() {
		_, _ = cli.Write([]byte("after-demote"))
	}()
	n, err = io.ReadFull(bt, buf[:len("after-demote")])
	if err != nil || string(buf[:n]) != "after-demote" {
		t.Fatalf("post-demote read = (%q, %v)", buf[:n], err)
	}
	if err := bt.Close(); err != nil {
		t.Fatalf("Close after Demote: %v", err)
	}

	// Concurrent Shutdown wakes a blocked Read cleanly.
	cli2, srv2 := dialLoopbackTCPPair(t)
	defer cli2.Close()
	bt2, ok := tryPromoteBlockingTCP(&counter, srv2)
	if !ok {
		t.Fatal("expected second promotion")
	}
	readDone := make(chan error, 1)
	go func() {
		bt2.Shutdown()
	}()
	var tmp [16]byte
	_, rerr := bt2.Read(tmp[:])
	readDone <- rerr
	if err := <-readDone; err == nil {
		t.Fatal("expected error after Shutdown")
	}
	_ = bt2.Close()
	if counter.Load() != 0 {
		t.Fatalf("counter after Close = %d, want 0", counter.Load())
	}
}

func TestBlockingTCPConnSlotCap(t *testing.T) {
	var counter atomic.Int32
	capLimit := maxBlockingTCPConns()
	counter.Store(capLimit)
	cli, srv := dialLoopbackTCPPair(t)
	defer cli.Close()
	defer srv.Close()
	if _, ok := tryPromoteBlockingTCP(&counter, srv); ok {
		t.Fatal("expected promotion to decline at slot cap")
	}
	if counter.Load() != capLimit {
		t.Fatalf("counter leaked on decline: %d != %d", counter.Load(), capLimit)
	}
}
