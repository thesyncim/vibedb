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

type bareTCPConn struct{ net.Conn }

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

func BenchmarkVBPDualSidedAdaptivePoll(b *testing.B) {
	exec := &fastSliceVBPExec{data: []int64{42, 43, 44, 45}}
	req := VBPRequest{
		StmtID:     1,
		QueryCount: 4,
		Flags:      VBPFlagCRC32C,
		Columns:    []VBPColumn{{Kind: VBPColInt64, Int64: []int64{0, 1, 2, 3}}},
	}

	runMode := func(b *testing.B, adaptive bool) {
		srvRaw, cliRaw := tcpPair(b)
		if tc, ok := srvRaw.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		if tc, ok := cliRaw.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		var srvConn, cliConn net.Conn = srvRaw, cliRaw
		if !adaptive {
			srvConn = bareTCPConn{srvRaw}
			cliConn = bareTCPConn{cliRaw}
		}
		srvDone := make(chan error, 1)
		go func() {
			srvDone <- ServeSOTAWireConn(srvConn, SOTAWireConfig{
				VBPExec:       exec,
				RequireCRC32C: true,
			})
		}()
		cli, err := NewVBPClient(cliConn, VBPClientConfig{
			User:     "postgres",
			Database: "bench",
			Stateful: true,
		})
		if err != nil {
			_ = srvRaw.Close()
			_ = cliRaw.Close()
			b.Fatalf("NewVBPClient: %v", err)
		}
		var encSc, decSc VBPScratch
		// Warm once.
		if _, err := cli.DoBatchInto(&req, &encSc, &decSc); err != nil {
			b.Fatalf("warmup DoBatchInto: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := cli.DoBatchInto(&req, &encSc, &decSc); err != nil {
				b.Fatalf("DoBatchInto: %v", err)
			}
		}
		b.StopTimer()
		_ = cli.Close()
		<-srvDone
	}

	b.Run("RawTCP", func(b *testing.B) { runMode(b, false) })
	b.Run("AdaptivePoll", func(b *testing.B) { runMode(b, true) })
}
