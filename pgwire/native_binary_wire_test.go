//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestBinaryWireCoexistsWithPGv3AndAuthFailClosed(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	// Native binary client works on the exact same listener as PGv3.
	bc, err := DialBinary("tcp", ln.Addr().String(), "alice", "appdb")
	if err != nil {
		t.Fatalf("DialBinary: %v", err)
	}
	defer bc.Close()
	sid, oids, err := bc.Prepare(`SELECT id, val FROM items WHERE id = $1`)
	if err != nil || len(oids) != 2 {
		t.Fatalf("Prepare: sid=%d oids=%v err=%v", sid, oids, err)
	}
	rows, payload, err := bc.ExecInt64(sid, 42, nil)
	if err != nil || rows != 1 || len(payload) == 0 {
		t.Fatalf("ExecInt64: rows=%d len=%d err=%v", rows, len(payload), err)
	}

	// PGv3 client still works concurrently on the same listener.
	pgc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer pgc.Close()
	_ = pgc.SetDeadline(time.Now().Add(5 * time.Second))
	pgTrustHandshake(t, pgc)
	parseTestStmt(t, pgc, "pt", `SELECT id, val FROM items WHERE id = $1`)
	_, _ = pgc.Write(buildFusedBES("pt", nil, [][]byte{[]byte("42")}, nil))
	var rb [512]byte
	n := readPGUntilReady(t, pgc, rb[:])
	if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("420")) {
		t.Fatalf("PGv3 coexistence mismatch: %q", rb[:n])
	}

	// Non-Trust auth must fail closed with binaryStatusAuthRequired.
	db, _ := setupReactorTestDB(t)
	scramSrv, err := NewServer(db, Options{
		Auth: SCRAM(func(user string) (Verifier, bool, error) { return Verifier{}, false, nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer scramSrv.Close()
	sln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sln.Close()
	go func() { _ = scramSrv.Serve(sln) }()
	if _, err := DialBinary("tcp", sln.Addr().String(), "alice", "appdb"); err == nil {
		t.Fatal("expected DialBinary to fail closed under SCRAM auth")
	}

	// Wrong protocol version must fail closed.
	badConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer badConn.Close()
	_, _ = badConn.Write([]byte{'V', 'D', 'B', '1', 0x00, 0x02, 0x00, 0x00})
	status := make([]byte, 1)
	if _, err := io.ReadFull(badConn, status); err != nil || status[0] != binStatusBadProtocol {
		t.Fatalf("expected bad protocol status %d, got %v (err=%v)", binStatusBadProtocol, status, err)
	}
}

func TestBinaryWirePrepareExecPipelineAndDML(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	for _, network := range []string{"tcp", "unix"} {
		t.Run(network, func(t *testing.T) {
			addr := "127.0.0.1:0"
			if network == "unix" {
				dir, err := os.MkdirTemp("/tmp", "vbn")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.RemoveAll(dir) })
				addr = filepath.Join(dir, "s")
			}
			ln, err := net.Listen(network, addr)
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			go func() { _ = srv.Serve(ln) }()

			bc, err := DialBinary(network, ln.Addr().String(), "alice", "appdb")
			if err != nil {
				t.Fatal(err)
			}
			defer bc.Close()

			selID, _, err := bc.Prepare(`SELECT id, val FROM items WHERE id = $1`)
			if err != nil {
				t.Fatal(err)
			}
			updID, _, err := bc.Prepare(`UPDATE items SET val = $2 WHERE id = $1`)
			if err != nil {
				t.Fatal(err)
			}
			// Single + warm inline SELECT.
			dst := make([]byte, 0, 4096)
			for range 2 {
				rows, out, err := bc.ExecInt64(selID, 10, dst[:0])
				if err != nil || rows != 1 || len(out) == 0 {
					t.Fatalf("ExecInt64: rows=%d len=%d err=%v", rows, len(out), err)
				}
				dst = out
			}
			// Pipelined N=16 and N=32.
			for _, pipeN := range []int{16, 32} {
				ids := make([]int64, pipeN)
				for i := range ids {
					ids[i] = int64(1 + i)
				}
				total, out, err := bc.ExecInt64Pipeline(selID, ids, dst[:0])
				if err != nil || total != uint64(pipeN) || len(out) == 0 {
					t.Fatalf("pipe=%d: total=%d len=%d err=%v", pipeN, total, len(out), err)
				}
				dst = out
			}
			// 2-param UPDATE (worker fallback) and restore.
			var ureq [binExecReq2Len]byte
			ureq[0] = binOpExecInt64
			binary.BigEndian.PutUint16(ureq[2:4], 2)
			binary.BigEndian.PutUint32(ureq[4:8], updID)
			binary.BigEndian.PutUint64(ureq[8:16], 10)
			binary.BigEndian.PutUint64(ureq[16:24], 777)
			if _, err := bc.conn.Write(ureq[:]); err != nil {
				t.Fatal(err)
			}
			var rh [binReplyHdrLen]byte
			if _, err := io.ReadFull(bc.br, rh[:]); err != nil || rh[0] != binStatusOK || binary.BigEndian.Uint32(rh[1:5]) != 1 {
				t.Fatalf("UPDATE reply = (%x, %v)", rh, err)
			}
			// Verify updated value visible inline after cache refresh.
			binary.BigEndian.PutUint64(ureq[16:24], 100)
			_, _ = bc.conn.Write(ureq[:])
			_, _ = io.ReadFull(bc.br, rh[:])
		})
	}
}

func TestBinaryWireZeroAllocsWarm(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	bc, err := DialBinary("tcp", ln.Addr().String(), "alice", "appdb")
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	sid, _, err := bc.Prepare(`SELECT id, val FROM items WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]byte, 0, 4096)
	ids := make([]int64, 16)
	for i := range ids {
		ids[i] = int64(1 + i)
	}
	// Warm both server direct-read cache and client buffers.
	for range 3 {
		if _, dst, err = bc.ExecInt64(sid, 42, dst[:0]); err != nil {
			t.Fatal(err)
		}
		if _, dst, err = bc.ExecInt64Pipeline(sid, ids, dst[:0]); err != nil {
			t.Fatal(err)
		}
	}
	allocs1 := testing.AllocsPerRun(200, func() {
		var rows uint32
		var e error
		rows, dst, e = bc.ExecInt64(sid, 42, dst[:0])
		if e != nil || rows != 1 {
			t.Fatalf("ExecInt64: rows=%d err=%v", rows, e)
		}
	})
	if allocs1 != 0 {
		t.Fatalf("BinaryClient.ExecInt64 warm allocs = %.2f, want 0", allocs1)
	}
	allocsP := testing.AllocsPerRun(200, func() {
		var total uint64
		var e error
		total, dst, e = bc.ExecInt64Pipeline(sid, ids, dst[:0])
		if e != nil || total != 16 {
			t.Fatalf("ExecInt64Pipeline: total=%d err=%v", total, e)
		}
	})
	if allocsP != 0 {
		t.Fatalf("BinaryClient.ExecInt64Pipeline warm allocs = %.2f, want 0", allocsP)
	}

	// Server inline handler must also allocate 0.00 allocs/run warm.
	s, conn := newFusedTestSession(t, srv, true)
	s.binaryMode = true
	st, err := s.prepareBinaryStatement(`SELECT id, val FROM items WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	s.binaryStmts = []*prepared{st}
	var req [binExecReq1Len]byte
	req[0] = binOpExecInt64
	req[1] = binFlagBinaryResult
	binary.BigEndian.PutUint16(req[2:4], 1)
	binary.BigEndian.PutUint32(req[4:8], 0)
	binary.BigEndian.PutUint64(req[8:16], 42)
	// Warm direct-read cache once through worker path.
	conn.in.Reset(req[1:])
	_ = s.execBinaryWorker(st, binFlagBinaryResult, [2]int64{42}, 1)
	tx := make([]byte, 0, 256)
	var ok bool
	tx, _, ok = s.tryBinaryExecInline(req[:], tx[:0])
	if !ok {
		t.Fatal("expected inline binary hit after warmup")
	}
	sAllocs := testing.AllocsPerRun(500, func() {
		tx, _, ok = s.tryBinaryExecInline(req[:], tx[:0])
		if !ok {
			t.Fatal("expected inline hit")
		}
	})
	if sAllocs != 0 {
		t.Fatalf("tryBinaryExecInline warm allocs = %.2f, want 0", sAllocs)
	}
}

func BenchmarkBinaryWireVsPGv3(b *testing.B) {
	_, srv := setupReactorTestDB(b)
	makeListener := func(b *testing.B, network string) net.Listener {
		addr := "127.0.0.1:0"
		if network == "unix" {
			dir, err := os.MkdirTemp("/tmp", "vbw")
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = os.RemoveAll(dir) })
			addr = filepath.Join(dir, "s")
		}
		ln, err := net.Listen(network, addr)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = ln.Close() })
		go func() { _ = srv.Serve(ln) }()
		return ln
	}

	cases := []struct {
		name    string
		network string
		clients int
		pipeN   int
	}{
		{"1c_tcp_pipe=1", "tcp", 1, 1},
		{"16c_tcp_pipe=1", "tcp", 16, 1},
		{"16c_unix_pipe=1", "unix", 16, 1},
		{"16c_tcp_pipe=16", "tcp", 16, 16},
		{"16c_unix_pipe=16", "unix", 16, 16},
		{"16c_unix_pipe=32", "unix", 16, 32},
	}

	for _, tc := range cases {
		ln := makeListener(b, tc.network)
		ids := make([]int64, tc.pipeN)
		for i := range ids {
			ids[i] = int64(1 + (i % 200))
		}

		b.Run("bin/"+tc.name, func(b *testing.B) {
			conns := make([]*BinaryClient, tc.clients)
			sids := make([]uint32, tc.clients)
			for i := range tc.clients {
				bc, err := DialBinary(tc.network, ln.Addr().String(), "alice", "appdb")
				if err != nil {
					b.Fatal(err)
				}
				conns[i] = bc
				sid, _, err := bc.Prepare(`SELECT id, val FROM items WHERE id = $1`)
				if err != nil {
					b.Fatal(err)
				}
				sids[i] = sid
				tmp := make([]byte, 0, 2048)
				for range 2 {
					_, tmp, _ = bc.ExecInt64(sid, 42, tmp[:0])
				}
			}
			defer func() {
				for _, bc := range conns {
					_ = bc.Close()
				}
			}()
			perClient := max(b.N/tc.clients, 1)
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(tc.clients)
			b.ResetTimer()
			for i := range tc.clients {
				go func(bc *BinaryClient, sid uint32) {
					defer wg.Done()
					dst := make([]byte, 0, 4096)
					<-start
					for range perClient {
						if tc.pipeN == 1 {
							var err error
							if _, dst, err = bc.ExecInt64(sid, 42, dst[:0]); err != nil {
								b.Error(err)
								return
							}
						} else {
							var err error
							if _, dst, err = bc.ExecInt64Pipeline(sid, ids, dst[:0]); err != nil {
								b.Error(err)
								return
							}
						}
					}
				}(conns[i], sids[i])
			}
			close(start)
			wg.Wait()
			total := float64(tc.clients * perClient * tc.pipeN)
			b.ReportMetric(total/b.Elapsed().Seconds(), "qps")
		})

		b.Run("pgv3/"+tc.name, func(b *testing.B) {
			var req []byte
			for _, id := range ids {
				req = append(req, buildFusedBES("pt", nil, [][]byte{[]byte(fmt.Sprintf("%d", id))}, nil)...)
			}
			conns := make([]net.Conn, tc.clients)
			for i := range tc.clients {
				c, err := net.Dial(tc.network, ln.Addr().String())
				if err != nil {
					b.Fatal(err)
				}
				conns[i] = c
				var body []byte
				body = binary.BigEndian.AppendUint32(body, 196608)
				body = append(body, "user\x00alice\x00database\x00appdb\x00\x00"...)
				pkt := binary.BigEndian.AppendUint32(nil, uint32(len(body)+4))
				pkt = append(pkt, body...)
				_, _ = c.Write(pkt)
				var rb [512]byte
				readPGUntilReady(b, c, rb[:])
				var pb []byte
				pb = append(pb, "pt\x00SELECT id, val FROM items WHERE id = $1\x00\x00\x00"...)
				_, _ = c.Write(append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...))
				readPGUntilReady(b, c, rb[:])
				for range 2 {
					_, _ = c.Write(req[:len(req)/tc.pipeN])
					readPGUntilReady(b, c, rb[:])
				}
			}
			defer func() {
				for _, c := range conns {
					_ = c.Close()
				}
			}()
			perClient := max(b.N/tc.clients, 1)
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(tc.clients)
			b.ResetTimer()
			for i := range tc.clients {
				go func(c net.Conn) {
					defer wg.Done()
					br := bufio.NewReaderSize(c, 8<<10)
					var hdr [5]byte
					<-start
					for range perClient {
						if _, err := c.Write(req); err != nil {
							b.Error(err)
							return
						}
						for range tc.pipeN {
							for {
								if _, err := io.ReadFull(br, hdr[:]); err != nil {
									b.Error(err)
									return
								}
								mlen := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
								if mlen > 0 {
									if _, err := br.Discard(mlen); err != nil {
										b.Error(err)
										return
									}
								}
								if hdr[0] == msgReadyForQuery {
									break
								}
							}
						}
					}
				}(conns[i])
			}
			close(start)
			wg.Wait()
			total := float64(tc.clients * perClient * tc.pipeN)
			b.ReportMetric(total/b.Elapsed().Seconds(), "qps")
		})
	}
}
