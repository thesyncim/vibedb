//go:build unix

package netpoll

import (
	"bytes"
	"crypto/tls"
	"errors"
	"io"
	"math"
	"net"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

func tcpPair(t *testing.T) (net.Conn, net.Conn) {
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

func TestAdaptivePollWrapFiltering(t *testing.T) {
	if WrapAdaptivePollConn(nil) != nil {
		t.Fatal("expected nil for nil conn")
	}

	p1, p2 := net.Pipe()
	defer p1.Close()
	defer p2.Close()
	if WrapAdaptivePollConn(p1) != p1 {
		t.Fatal("expected net.Pipe to remain unwrapped")
	}

	tlsConn := tls.Server(p1, &tls.Config{})
	if WrapAdaptivePollConn(tlsConn) != tlsConn {
		t.Fatal("expected *tls.Conn to remain unwrapped")
	}

	srv, cli := tcpPair(t)
	defer srv.Close()
	defer cli.Close()
	wrapped := WrapAdaptivePollConn(srv)
	apc, ok := wrapped.(*adaptivePollConn)
	if !ok {
		t.Fatalf("expected *net.TCPConn to be wrapped, got %T", wrapped)
	}
	if WrapAdaptivePollConn(wrapped) != wrapped {
		t.Fatal("expected double wrap to be idempotent")
	}
	if apc.Conn != srv {
		t.Fatal("expected underlying conn to match")
	}

	sock := filepath.Join(t.TempDir(), "test.sock")
	uln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("unix listen: %v", err)
	}
	defer uln.Close()
	uDone := make(chan net.Conn, 1)
	go func() {
		uc, e := net.Dial("unix", sock)
		if e == nil {
			uDone <- uc
		}
	}()
	usrv, err := uln.Accept()
	if err != nil {
		t.Fatalf("unix accept: %v", err)
	}
	defer usrv.Close()
	ucli := <-uDone
	defer ucli.Close()
	if _, ok := WrapAdaptivePollConn(usrv).(*adaptivePollConn); !ok {
		t.Fatal("expected *net.UnixConn to be wrapped")
	}
}

func TestAdaptivePollPingPongEOFAndDeadlines(t *testing.T) {
	srvRaw, cliRaw := tcpPair(t)
	defer cliRaw.Close()
	srv := WrapAdaptivePollConn(srvRaw)
	cli := WrapAdaptivePollConn(cliRaw)
	defer srv.Close()
	apc := srv.(*adaptivePollConn)

	var rbuf [64]byte
	msg := []byte("ping-pong-payload-0123456789")
	errCh := make(chan error, 1)
	go func() {
		var cb [64]byte
		for range 32 {
			n, err := cli.Read(cb[:])
			if err != nil {
				errCh <- err
				return
			}
			if _, err := cli.Write(cb[:n]); err != nil {
				errCh <- err
				return
			}
		}
		errCh <- nil
	}()
	for range 32 {
		if n, err := srv.Write(msg); err != nil || n != len(msg) {
			t.Fatalf("Write = (%d, %v), want (%d, nil)", n, err, len(msg))
		}
		n, err := srv.Read(rbuf[:])
		if err != nil || !bytes.Equal(rbuf[:n], msg) {
			t.Fatalf("Read = (%q, %v), want %q", rbuf[:n], err, msg)
		}
	}
	if err := <-errCh; err != nil {
		t.Fatalf("peer error: %v", err)
	}
	if got := adaptivePollActiveSpinners.Load(); got != 0 {
		t.Fatalf("leaked activeSpinners = %d, want 0", got)
	}

	if err := srv.SetReadDeadline(time.Now().Add(15 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	apc.lastWriteNS.Store(time.Now().UnixNano())
	if _, err := srv.Read(rbuf[:]); err == nil {
		t.Fatal("expected timeout error on silent peer")
	} else {
		var ne net.Error
		if !errors.As(err, &ne) || !ne.Timeout() {
			t.Fatalf("expected timeout net.Error, got %v", err)
		}
	}
	if apc.emaArrivalNS.Load() != 0 || apc.lastWriteNS.Load() != 0 {
		t.Fatal("expected hot streak reset after spin budget expiry")
	}
	_ = srv.SetReadDeadline(time.Time{})

	if err := srv.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	if _, err := srv.Write(msg); err == nil {
		t.Fatal("expected write timeout error")
	} else {
		var ne net.Error
		if !errors.As(err, &ne) || !ne.Timeout() {
			t.Fatalf("expected timeout net.Error, got %v", err)
		}
	}
	_ = srv.SetWriteDeadline(time.Time{})

	big := bytes.Repeat([]byte("vibedb-stream-"), 20000)
	recvDone := make(chan []byte, 1)
	go func() {
		got, _ := io.ReadAll(cli)
		recvDone <- got
	}()
	if n, err := srv.Write(big); err != nil || n != len(big) {
		t.Fatalf("large Write = (%d, %v), want (%d, nil)", n, err, len(big))
	}
	_ = srv.Close()
	got := <-recvDone
	if !bytes.Equal(got, big) {
		t.Fatalf("large write mismatch: got %d bytes, want %d", len(got), len(big))
	}
}

func TestAdaptivePollEOFAndSpinnerCapAndZeroAllocs(t *testing.T) {
	srvRaw, cli := tcpPair(t)
	srv := WrapAdaptivePollConn(srvRaw)
	defer srv.Close()
	apc := srv.(*adaptivePollConn)

	apc.lastWriteNS.Store(time.Now().UnixNano())
	_ = cli.Close()
	var buf [16]byte
	if n, err := srv.Read(buf[:]); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("Read after peer close = (%d, %v), want (0, io.EOF)", n, err)
	}

	maxSpin := maxAdaptivePollSpinners()
	if maxSpin > 0 {
		srv2Raw, cli2 := tcpPair(t)
		defer cli2.Close()
		srv2 := WrapAdaptivePollConn(srv2Raw)
		defer srv2.Close()
		apc2 := srv2.(*adaptivePollConn)

		adaptivePollActiveSpinners.Store(maxSpin)
		apc2.lastWriteNS.Store(time.Now().UnixNano())
		if err := srv2.SetReadDeadline(time.Now().Add(5 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		_, _ = srv2.Read(buf[:])
		if got := adaptivePollActiveSpinners.Load(); got != maxSpin {
			adaptivePollActiveSpinners.Store(0)
			t.Fatalf("activeSpinners modified above cap: got %d, want %d", got, maxSpin)
		}
		adaptivePollActiveSpinners.Store(0)
	}

	srv3Raw, cli3 := tcpPair(t)
	defer cli3.Close()
	srv3 := WrapAdaptivePollConn(srv3Raw)
	defer srv3.Close()
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		var b [16]byte
		for range 50 {
			_, _ = srv3.Read(b[:])
		}
	}()
	go func() {
		defer wg.Done()
		payload := []byte("0123456789abcdef")
		for range 50 {
			_, _ = srv3.Write(payload)
			_, _ = cli3.Write(payload)
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			_ = srv3.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
			runtime.Gosched()
		}
	}()
	_ = srv3.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	wg.Wait()
	_ = srv3.SetReadDeadline(time.Time{})

	srv4Raw, cli4 := tcpPair(t)
	defer cli4.Close()
	srv4 := WrapAdaptivePollConn(srv4Raw)
	defer srv4.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		var b [16]byte
		for {
			n, err := cli4.Read(b[:])
			if err != nil {
				return
			}
			if _, err := cli4.Write(b[:n]); err != nil {
				return
			}
		}
	}()
	payload := []byte("ping0123")
	var rbuf [16]byte
	_, _ = srv4.Write(payload)
	_, _ = srv4.Read(rbuf[:])
	allocs := testing.AllocsPerRun(200, func() {
		if _, err := srv4.Write(payload); err != nil {
			t.Fatal(err)
		}
		if _, err := srv4.Read(rbuf[:]); err != nil {
			t.Fatal(err)
		}
	})
	_ = cli4.Close()
	<-done
	if allocs != 0 {
		t.Fatalf("warm adaptivePollConn Write+Read allocs = %.2f, want 0", allocs)
	}
}

func TestDeadlineToUnixNanoEdgeCases(t *testing.T) {
	if got := deadlineToUnixNano(time.Time{}); got != 0 {
		t.Fatalf("zero time = %d, want 0", got)
	}
	if got := deadlineToUnixNano(time.Unix(0, 0)); got != 1 {
		t.Fatalf("epoch time = %d, want 1", got)
	}
	if got := deadlineToUnixNano(time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC)); got != math.MaxInt64 {
		t.Fatalf("far future time = %d, want MaxInt64", got)
	}
	ts := time.Unix(1_700_000_000, 123)
	if got := deadlineToUnixNano(ts); got != ts.UnixNano() {
		t.Fatalf("normal time = %d, want %d", got, ts.UnixNano())
	}
}
