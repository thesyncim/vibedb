//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"golang.org/x/sys/unix"
)

func TestReactorRingWraparoundAndDrain(t *testing.T) {
	var r reactorRing
	chunk := []byte("0123456789abcdef")
	// Force multiple wraps across the initial 4 KiB boundary.
	var want bytes.Buffer
	buf := make([]byte, 16)
	for i := range 600 {
		r.Write(chunk)
		want.Write(chunk)
		if i%2 == 0 {
			n := r.Read(buf[:7])
			if n != 7 || !bytes.Equal(buf[:n], want.Next(7)) {
				t.Fatalf("iter %d read mismatch", i)
			}
		}
	}
	// PeekContiguous + Discard drain.
	for !r.IsEmpty() {
		c := r.PeekContiguous()
		if len(c) == 0 {
			t.Fatal("empty peek on non-empty ring")
		}
		exp := want.Next(len(c))
		if !bytes.Equal(c, exp) {
			t.Fatalf("peek mismatch: got %q want %q", c, exp)
		}
		r.Discard(len(c))
	}
	if r.Len() != 0 || want.Len() != 0 {
		t.Fatalf("leftover bytes: ring=%d want=%d", r.Len(), want.Len())
	}

	// DrainInto preserves order across wrap.
	r.Write(bytes.Repeat([]byte{'a'}, defaultReactorRingCap-10))
	r.Discard(defaultReactorRingCap - 20)
	r.Write([]byte("WRAP-PAYLOAD-1234567890"))
	got := r.DrainInto(make([]byte, 0, 64))
	if !bytes.HasSuffix(got, []byte("WRAP-PAYLOAD-1234567890")) || len(got) != 33 {
		t.Fatalf("DrainInto mismatch: %q (len=%d)", got, len(got))
	}
	if !r.IsEmpty() {
		t.Fatal("ring not empty after DrainInto")
	}
}

func pgTrustHandshake(t *testing.T, conn net.Conn) {
	t.Helper()
	var body []byte
	body = binary.BigEndian.AppendUint32(body, 196608) // PGv3.0
	body = append(body, "user\x00alice\x00database\x00appdb\x00\x00"...)
	pkt := binary.BigEndian.AppendUint32(nil, uint32(len(body)+4))
	pkt = append(pkt, body...)
	if _, err := conn.Write(pkt); err != nil {
		t.Fatalf("write startup: %v", err)
	}
	// Read until ReadyForQuery ('Z').
	var hdr [5]byte
	for {
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			t.Fatalf("read startup hdr: %v", err)
		}
		mlen := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
		if mlen > 0 {
			tmp := make([]byte, mlen)
			if _, err := io.ReadFull(conn, tmp); err != nil {
				t.Fatalf("read startup body: %v", err)
			}
		}
		if hdr[0] == msgReadyForQuery {
			return
		}
	}
}

func readPGUntilReady(tb testing.TB, conn net.Conn, buf []byte) int {
	tb.Helper()
	total := 0
	for {
		if total+5 > len(buf) {
			tb.Fatalf("reply buffer too small: need %d have %d", total+5, len(buf))
		}
		if _, err := io.ReadFull(conn, buf[total:total+5]); err != nil {
			tb.Fatalf("read hdr: %v", err)
		}
		tag := buf[total]
		mlen := int(binary.BigEndian.Uint32(buf[total+1:total+5])) - 4
		total += 5
		if mlen < 0 || total+mlen > len(buf) {
			tb.Fatalf("reply buffer too small: need %d have %d", total+mlen, len(buf))
		}
		if mlen > 0 {
			if _, err := io.ReadFull(conn, buf[total:total+mlen]); err != nil {
				tb.Fatalf("read body: %v", err)
			}
			total += mlen
		}
		if tag == msgReadyForQuery {
			return total
		}
	}
}

func parseTestStmt(t *testing.T, conn net.Conn, name, sql string) {
	t.Helper()
	var pb []byte
	pb = append(pb, name...)
	pb = append(pb, 0)
	pb = append(pb, sql...)
	pb = append(pb, 0)
	pb = binary.BigEndian.AppendUint16(pb, 0)
	req := append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...)
	if _, err := conn.Write(req); err != nil {
		t.Fatalf("write parse: %v", err)
	}
	var buf [512]byte
	_ = readPGUntilReady(t, conn, buf[:])
}

func setupReactorTestDB(tb testing.TB) (*sqldriver.Database, *Server) {
	tb.Helper()
	db, err := sqldriver.Open(filepath.Join(tb.TempDir(), "reactor.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	sess, err := db.NewSession(context.Background())
	if err != nil {
		tb.Fatalf("new session: %v", err)
	}
	if _, err := sess.Exec(context.Background(), `CREATE TABLE items (id BIGINT PRIMARY KEY, val BIGINT NOT NULL)`); err != nil {
		tb.Fatalf("create table: %v", err)
	}
	if err := sess.Begin(context.Background(), sqldriver.TxOptions{}); err != nil {
		tb.Fatalf("begin: %v", err)
	}
	for i := 1; i <= 200; i++ {
		if _, err := sess.Exec(context.Background(), fmt.Sprintf(`INSERT INTO items (id, val) VALUES (%d, %d)`, i, i*10)); err != nil {
			tb.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := sess.Commit(context.Background()); err != nil {
		tb.Fatalf("commit: %v", err)
	}
	_ = sess.Close()
	srv, err := NewServer(db, Options{Auth: Trust(), DefaultTypedResults: true})
	if err != nil {
		tb.Fatalf("NewServer: %v", err)
	}
	tb.Cleanup(func() { _ = srv.Close() })
	return db, srv
}

func TestReactorTCPUnixPipelinedAndWorkerFallback(t *testing.T) {
	_, srv := setupReactorTestDB(t)

	for _, network := range []string{"tcp", "unix"} {
		t.Run(network, func(t *testing.T) {
			addr := "127.0.0.1:0"
			if network == "unix" {
				dir, err := os.MkdirTemp("/tmp", "vpg")
				if err != nil {
					t.Fatalf("mkdirtemp: %v", err)
				}
				t.Cleanup(func() { _ = os.RemoveAll(dir) })
				addr = filepath.Join(dir, "s")
			}
			ln, err := net.Listen(network, addr)
			if err != nil {
				t.Fatalf("listen %s: %v", network, err)
			}
			defer ln.Close()
			go func() { _ = srv.Serve(ln) }()

			conn, err := net.Dial(network, ln.Addr().String())
			if err != nil {
				t.Fatalf("dial %s: %v", network, err)
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

			pgTrustHandshake(t, conn)
			parseTestStmt(t, conn, "pt", `SELECT id, val FROM items WHERE id = $1`)

			// Single fused point SELECT (primes direct-read cache on first call, hits reactor inline on second).
			single := buildFusedBES("pt", nil, [][]byte{[]byte("42")}, nil)
			var rbuf [4096]byte
			for range 2 {
				if _, err := conn.Write(single); err != nil {
					t.Fatalf("write single: %v", err)
				}
				n := readPGUntilReady(t, conn, rbuf[:])
				if rbuf[0] != msgBindComplete || !bytes.Contains(rbuf[:n], []byte("420")) {
					t.Fatalf("unexpected single reply: %q", rbuf[:n])
				}
			}

			// Pipelined N=8 fused Bind+Execute(0)+Sync batch in ONE Write!
			const pipeN = 8
			var batch []byte
			for i := 1; i <= pipeN; i++ {
				batch = append(batch, buildFusedBES("pt", nil, [][]byte{[]byte(fmt.Sprintf("%d", i))}, nil)...)
			}
			if _, err := conn.Write(batch); err != nil {
				t.Fatalf("write pipeline: %v", err)
			}
			for i := 1; i <= pipeN; i++ {
				n := readPGUntilReady(t, conn, rbuf[:])
				wantVal := fmt.Sprintf("%d", i*10)
				if rbuf[0] != msgBindComplete || !bytes.Contains(rbuf[:n], []byte(wantVal)) {
					t.Fatalf("pipeline reply %d missing %q: %q", i, wantVal, rbuf[:n])
				}
			}

			// Simple Query DML (misses inline path -> unpinned worker -> re-arms reactor).
			q := appendPGMsg(nil, msgQuery, append([]byte(`UPDATE items SET val = 999 WHERE id = 1`), 0))
			if _, err := conn.Write(q); err != nil {
				t.Fatalf("write update: %v", err)
			}
			n := readPGUntilReady(t, conn, rbuf[:])
			if !bytes.Contains(rbuf[:n], []byte("UPDATE 1")) {
				t.Fatalf("expected UPDATE 1, got %q", rbuf[:n])
			}

			// Restore row and confirm Terminate closes cleanly.
			q2 := appendPGMsg(nil, msgQuery, append([]byte(`UPDATE items SET val = 10 WHERE id = 1`), 0))
			if _, err := conn.Write(q2); err != nil {
				t.Fatalf("write restore: %v", err)
			}
			_ = readPGUntilReady(t, conn, rbuf[:])

			if _, err := conn.Write(appendPGMsg(nil, msgTerminate, nil)); err != nil {
				t.Fatalf("write terminate: %v", err)
			}
		})
	}
}

func TestReactorInlineZeroAllocsWarm(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)

	var pb []byte
	pb = append(pb, "pt"...)
	pb = append(pb, 0)
	pb = append(pb, `SELECT id, val FROM items WHERE id = $1`...)
	pb = append(pb, 0)
	pb = binary.BigEndian.AppendUint16(pb, 0)
	_ = runSessionBytes(t, s, conn, append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...))

	var body []byte
	body = append(body, 0) // unnamed portal
	body = append(body, "pt"...)
	body = append(body, 0)
	body = binary.BigEndian.AppendUint16(body, 0)
	body = binary.BigEndian.AppendUint16(body, 1)
	body = binary.BigEndian.AppendUint32(body, 2)
	body = append(body, "42"...)
	body = binary.BigEndian.AppendUint16(body, 0)

	// Prime direct-read cache once through the normal fused path.
	_ = runSessionBytes(t, s, conn, buildFusedBES("pt", nil, [][]byte{[]byte("42")}, nil))
	dst := make([]byte, 0, 256)
	var ok bool
	dst, ok = s.tryFusedBindExecuteSyncInline(body, dst[:0], false)
	if !ok || len(dst) == 0 {
		t.Fatalf("expected inline hit on warmup, ok=%v len=%d", ok, len(dst))
	}
	allocs := testing.AllocsPerRun(500, func() {
		dst, ok = s.tryFusedBindExecuteSyncInline(body, dst[:0], false)
		if !ok {
			t.Fatal("expected inline hit")
		}
	})
	if allocs != 0 {
		t.Fatalf("tryFusedBindExecuteSyncInline warm allocs = %.2f, want 0", allocs)
	}
}

func TestReactorFlatFDTableAndStickyTransitions(t *testing.T) {
	poller, err := newReactorPoller()
	if err != nil {
		t.Fatalf("newReactorPoller: %v", err)
	}
	defer poller.close()

	sh := &reactorShard{
		poller:    poller,
		connsByFD: make([]*reactorConn, 4),
		maxFD:     -1,
	}
	// Grow beyond initial slice capacity and verify maxFD / timedConns tracking.
	rc1 := &reactorConn{fd: 3, idleDeadlineNS: 12345}
	rc2 := &reactorConn{fd: 9}
	rcHigh := &reactorConn{fd: reactorMaxFlatFD + 5, idleDeadlineNS: 67890}
	sh.attachConn(rc1)
	sh.attachConn(rc2)
	sh.attachConn(rcHigh)
	if sh.connCount != 3 || sh.timedConns != 2 || sh.maxFD != 9 {
		t.Fatalf("after attach: count=%d timed=%d maxFD=%d", sh.connCount, sh.timedConns, sh.maxFD)
	}
	if sh.lookupConn(3) != rc1 || sh.lookupConn(9) != rc2 || sh.lookupConn(rcHigh.fd) != rcHigh || sh.lookupConn(5) != nil {
		t.Fatal("lookupConn mismatch")
	}
	sh.detachConn(rc2)
	if sh.connCount != 2 || sh.timedConns != 2 || sh.maxFD != 3 {
		t.Fatalf("after detach rc2: count=%d timed=%d maxFD=%d", sh.connCount, sh.timedConns, sh.maxFD)
	}
	sh.detachConn(rc1)
	sh.detachConn(rcHigh)
	if sh.connCount != 0 || sh.timedConns != 0 || sh.maxFD != -1 {
		t.Fatalf("after detach all: count=%d timed=%d maxFD=%d", sh.connCount, sh.timedConns, sh.maxFD)
	}
	if got := sh.nextTimeoutMS(); got != -1 {
		t.Fatalf("empty nextTimeoutMS = %d, want -1", got)
	}

	// End-to-end sticky write burst -> inline read handoff -> terminate.
	_, srv := setupReactorTestDB(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	pgTrustHandshake(t, conn)
	parseTestStmt(t, conn, "pt", `SELECT id, val FROM items WHERE id = $1`)

	var rbuf [4096]byte
	// Consecutive DML writes keep the worker sticky.
	for i := range 6 {
		sql := fmt.Sprintf(`UPDATE items SET val = %d WHERE id = 2`, 100+i)
		q := appendPGMsg(nil, msgQuery, append([]byte(sql), 0))
		if _, err := conn.Write(q); err != nil {
			t.Fatalf("write update %d: %v", i, err)
		}
		n := readPGUntilReady(t, conn, rbuf[:])
		if !bytes.Contains(rbuf[:n], []byte("UPDATE 1")) {
			t.Fatalf("update %d reply = %q, want UPDATE 1", i, rbuf[:n])
		}
	}
	// Switching straight into fused Point SELECTs returns cleanly to the reactor.
	single := buildFusedBES("pt", nil, [][]byte{[]byte("2")}, nil)
	for range 4 {
		if _, err := conn.Write(single); err != nil {
			t.Fatalf("write select: %v", err)
		}
		n := readPGUntilReady(t, conn, rbuf[:])
		if rbuf[0] != msgBindComplete || !bytes.Contains(rbuf[:n], []byte("SELECT 1")) {
			t.Fatalf("select reply = %q, want BindComplete + SELECT 1", rbuf[:n])
		}
	}
	if _, err := conn.Write(appendPGMsg(nil, msgTerminate, nil)); err != nil {
		t.Fatalf("write terminate: %v", err)
	}
}

func BenchmarkReactor16cUnixAndPipelined(b *testing.B) {
	_, srv := setupReactorTestDB(b)
	for _, network := range []string{"tcp", "unix"} {
		for _, pipeN := range []int{1, 16} {
			b.Run(fmt.Sprintf("%s/pipe=%d", network, pipeN), func(b *testing.B) {
				addr := "127.0.0.1:0"
				if network == "unix" {
					dir, err := os.MkdirTemp("/tmp", "vpg")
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
				defer ln.Close()
				go func() { _ = srv.Serve(ln) }()

				const clients = 16
				conns := make([]net.Conn, clients)
				var req []byte
				for i := 1; i <= pipeN; i++ {
					req = append(req, buildFusedBES("pt", nil, [][]byte{[]byte(fmt.Sprintf("%d", 1+(i%200)))}, nil)...)
				}
				for i := range clients {
					c, err := net.Dial(network, ln.Addr().String())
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
					// Warm inline path twice.
					for range 2 {
						_, _ = c.Write(req[:len(req)/pipeN])
						readPGUntilReady(b, c, rb[:])
					}
				}
				defer func() {
					for _, c := range conns {
						_ = c.Close()
					}
				}()

				brs := make([]*bufio.Reader, clients)
				for i := range clients {
					brs[i] = bufio.NewReaderSize(conns[i], 8<<10)
				}
				perClient := max(b.N/clients, 1)
				start := make(chan struct{})
				var ready, wg sync.WaitGroup
				ready.Add(clients)
				wg.Add(clients)
				for i := range clients {
					go func(c net.Conn, br *bufio.Reader) {
						defer wg.Done()
						var hdr [5]byte
						ready.Done()
						<-start
						for range perClient {
							if _, err := c.Write(req); err != nil {
								b.Error(err)
								return
							}
							for range pipeN {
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
					}(conns[i], brs[i])
				}
				ready.Wait()
				b.ResetTimer()
				close(start)
				wg.Wait()
				totalQueries := float64(clients * perClient * pipeN)
				b.ReportMetric(totalQueries/b.Elapsed().Seconds(), "qps")
			})
		}
	}
}

func TestReactorSoloSpinAndActiveConnsAccounting(t *testing.T) {
	db, srv := setupReactorTestDB(t)
	defer db.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	// Single connection exercises trySoloReadSpin on back-to-back Point SELECTs
	// and transitions cleanly to blocking poll on idle and on close.
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pgTrustHandshake(t, conn)
	parseTestStmt(t, conn, "pt", `SELECT id, val FROM items WHERE id = $1`)

	var rb [512]byte
	req := buildFusedBES("pt", nil, [][]byte{[]byte("7")}, nil)
	for i := range 20 {
		if _, err := conn.Write(req); err != nil {
			t.Fatal(err)
		}
		n := readPGUntilReady(t, conn, rb[:])
		if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("70")) {
			t.Fatalf("solo Point SELECT[%d] mismatch: %q", i, rb[:n])
		}
	}
	// Verify activeConns == 1 while connected.
	if got := srv.reactors.activeConns.Load(); got != 1 {
		t.Fatalf("activeConns while 1 conn live = %d, want 1", got)
	}
	_ = conn.Close()
	deadline := time.Now().Add(2 * time.Second)
	for srv.reactors.activeConns.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := srv.reactors.activeConns.Load(); got != 0 {
		t.Fatalf("activeConns after close = %d, want 0", got)
	}
}

func TestReactorFastConnsAndLazyScratch(t *testing.T) {
	poller, err := newReactorPoller()
	if err != nil {
		t.Fatalf("newReactorPoller: %v", err)
	}
	defer poller.close()

	sh := &reactorShard{
		poller:    poller,
		connsByFD: make([]*reactorConn, 8),
		maxFD:     -1,
	}
	if sh.rxBuf != nil || sh.txBuf != nil {
		t.Fatal("expected nil initial scratch slices")
	}
	rx := sh.ensureRxBuf()
	tx := sh.ensureTxBuf()
	if len(rx) != reactorInitialScratchSize || cap(tx) != reactorInitialScratchSize {
		t.Fatalf("initial scratch sizes = rx:%d txCap:%d, want %d", len(rx), cap(tx), reactorInitialScratchSize)
	}
	sh.growRxBufIfFull(len(rx) - 1)
	if len(sh.rxBuf) != reactorInitialScratchSize {
		t.Fatalf("partial read should not grow rxBuf: got %d", len(sh.rxBuf))
	}
	sh.growRxBufIfFull(len(rx))
	if len(sh.rxBuf) != reactorInitialScratchSize*2 {
		t.Fatalf("full read should double rxBuf: got %d, want %d", len(sh.rxBuf), reactorInitialScratchSize*2)
	}
	for len(sh.rxBuf) < reactorScratchSize {
		sh.growRxBufIfFull(len(sh.rxBuf))
	}
	sh.growRxBufIfFull(len(sh.rxBuf))
	if len(sh.rxBuf) != reactorScratchSize {
		t.Fatalf("rxBuf exceeded cap: got %d, want %d", len(sh.rxBuf), reactorScratchSize)
	}
	sh.saveTxBuf(make([]byte, reactorRetainedScratchSize+1))
	if sh.txBuf != nil {
		t.Fatalf("oversized txBuf should be released, got cap=%d", cap(sh.txBuf))
	}
	sh.saveTxBuf(make([]byte, 0, reactorRetainedScratchSize))
	if cap(sh.txBuf) != reactorRetainedScratchSize {
		t.Fatalf("txBuf within retained cap should be kept, got cap=%d", cap(sh.txBuf))
	}

	rc1 := &reactorConn{fd: 3}
	rc2 := &reactorConn{fd: 5}
	rc3 := &reactorConn{fd: 7}
	sh.attachConn(rc1)
	if sh.fastConns[0] != rc1 || sh.fastConns[1] != nil {
		t.Fatalf("after rc1 attach: fastConns=%v", sh.fastConns)
	}
	sh.attachConn(rc2)
	if sh.fastConns[0] != rc1 || sh.fastConns[1] != rc2 {
		t.Fatalf("after rc2 attach: fastConns=%v", sh.fastConns)
	}
	sh.attachConn(rc3)
	if sh.fastConns[0] != nil || sh.fastConns[1] != nil {
		t.Fatalf("after rc3 attach (>2 conns): fastConns=%v, want empty", sh.fastConns)
	}
	sh.detachConn(rc2)
	if sh.fastConns[0] != rc1 || sh.fastConns[1] != rc3 {
		t.Fatalf("after rc2 detach (2 conns): fastConns=%v", sh.fastConns)
	}
	sh.detachConn(rc1)
	sh.detachConn(rc3)
	if sh.fastConns[0] != nil || sh.fastConns[1] != nil {
		t.Fatalf("after detach all: fastConns=%v, want empty", sh.fastConns)
	}
}

func TestReactorReadAfterWriteReturnsInline(t *testing.T) {
	db, srv := setupReactorTestDB(t)
	defer db.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pgTrustHandshake(t, conn)
	parseTestStmt(t, conn, "upd", `UPDATE items SET val = val + 1 WHERE id = $1`)
	parseTestStmt(t, conn, "sel", `SELECT id, val FROM items WHERE id = $1`)

	var rb [512]byte
	updReq := buildFusedBES("upd", nil, [][]byte{[]byte("7")}, nil)
	selReq := buildFusedBES("sel", nil, [][]byte{[]byte("7")}, nil)

	// Start a burst with consecutive writes.
	for i := range 3 {
		if _, err := conn.Write(updReq); err != nil {
			t.Fatal(err)
		}
		n := readPGUntilReady(t, conn, rb[:])
		if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("UPDATE 1")) {
			t.Fatalf("update[%d] mismatch: %q", i, rb[:n])
		}
	}

	// Capture reactorConn after the session has transferred to the reactor.
	var rc *reactorConn
	srv.mu.Lock()
	srv.sessions.forEach(func(sess *session) bool {
		rc = sess.reactor.Load()
		return true
	})
	srv.mu.Unlock()
	if rc == nil {
		t.Fatal("expected session to be attached to reactor")
	}

	// Switch immediately to SELECT; every read must return the updated value
	// (70 + 3 = 73) across the handoff to the reactor without falling back
	// to the slow reader path (s.r.next).
	const numSelects = reactorStickyReadLimit + 4
	for i := range numSelects {
		if _, err := conn.Write(selReq); err != nil {
			t.Fatal(err)
		}
		n := readPGUntilReady(t, conn, rb[:])
		if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("73")) {
			t.Fatalf("select[%d] after update mismatch: %q", i, rb[:n])
		}
	}

	// Close server before inspecting rc.sess.r.received so there is no race.
	_ = conn.Close()
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	// If SELECTs fell back to rxRing/turn/s.r.next, s.r.received would include
	// all numSelects*len(selReq) bytes. Inline handoff keeps it strictly at
	// setup + the initial DML turn.
	const setupAllowance = 256
	if rc.sess.r.received() > int64(setupAllowance+len(updReq)) {
		t.Fatalf("selects after write fell back to slow reader path: r.received=%d, want <= %d",
			rc.sess.r.received(), setupAllowance+len(updReq))
	}
}

func TestReactorWaiterHandoffZeroAlloc(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fds[1])
	rc := &reactorConn{fd: fds[0]}
	defer rc.finalize()
	for _, fd := range fds {
		if err := unix.SetNonblock(fd, true); err != nil {
			t.Fatal(err)
		}
	}
	p, err := newReactorPoller()
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	first, err := rc.waiter()
	if err != nil {
		t.Fatal(err)
	}
	// The runtime deadline may expire while the shard owns the socket.
	// Its next event still belongs to the shard, then to the new worker.
	b := []byte{42}
	if _, err := first.Read(b, time.Now().Add(-time.Second)); err != os.ErrDeadlineExceeded {
		t.Fatalf("expired read: %v", err)
	}
	until := time.Now().Add(time.Minute)
	turn := func() {
		p.queueRead(rc.fd)
		if n, err := unix.Write(fds[1], b); n != 1 || err != nil {
			t.Fatal(n, err)
		}
		// An interrupted poll reports zero events, even with data ready.
		deadline := time.Now().Add(time.Second)
		for {
			n, err := p.wait(1000)
			if n == 0 && err == nil && time.Now().Before(deadline) {
				continue
			}
			if n != 1 || err != nil {
				t.Fatalf("read event: %d, %v", n, err)
			}
			break
		}
		p.deleteSync(rc.fd, reactorArmRead)
		w, err := rc.waiter()
		if err != nil || w != first {
			t.Fatalf("waiter replaced: %v", err)
		}
		b[0] = 0
		if n, err := w.Read(b, until); n != 1 || err != nil || b[0] != 42 {
			t.Fatalf("handoff read: %d, %v, %x", n, err, b)
		}
	}
	if got := testing.AllocsPerRun(30, turn); got != 0 {
		t.Fatalf("worker handoff allocated %g objects", got)
	}
	rc.finalize()
	if rc.wait != nil || !rc.fdClosed {
		t.Fatal("socket still owned by closed connection")
	}
	if n, err := unix.Read(fds[1], b); n != 0 || err != nil {
		t.Fatalf("peer did not observe EOF: %d, %v", n, err)
	}
}

func TestReactorWaiterAdoptionFailure(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fds[1])
	// A blocking socket cannot be used with the runtime poller. The
	// failed transfer closes it and neither shutdown nor finalization may
	// touch the now reusable descriptor.
	rc := &reactorConn{fd: fds[0]}
	if w, err := rc.waiter(); err == nil || w != nil || !rc.closed.Load() || !rc.fdClosed {
		t.Fatalf("adoption left a stale socket: %v, %v", w, err)
	}
	rc.Shutdown()
	rc.finalize()
}

func TestReactorWorkerBuffersZeroAlloc(t *testing.T) {
	// More simultaneously borrowed pairs than the shared idle pool holds.
	var conns [128]reactorConn
	for i := range conns {
		rc := &conns[i]
		rc.fdClosed = true
		work := rc.workerBuffers()
		work.rx[0], work.tx[0] = byte(i), byte(^i)
	}
	if got := testing.AllocsPerRun(30, func() {
		for i := range conns {
			work := conns[i].workerBuffers()
			if work.rx[0] != byte(i) || work.tx[0] != byte(^i) {
				t.Fatal("buffer reused during an active lease")
			}
		}
	}); got != 0 {
		t.Fatalf("reborrowing worker buffers allocated %g objects", got)
	}
	for i := range conns {
		rc := &conns[i]
		rc.finalize()
		rc.finalize()
		if rc.buffers != nil {
			t.Fatal("closed connection retained worker storage")
		}
	}
}

func TestReactorZeroAllocStickyAndPartialRead(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)

	var pb []byte
	pb = append(pb, "pt"...)
	pb = append(pb, 0)
	pb = append(pb, `SELECT id, val FROM items WHERE id = $1`...)
	pb = append(pb, 0)
	pb = binary.BigEndian.AppendUint16(pb, 0)
	_ = runSessionBytes(t, s, conn, append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...))
	req := buildFusedBES("pt", nil, [][]byte{[]byte("42")}, nil)
	_ = runSessionBytes(t, s, conn, req)

	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("socketpair: %v", err)
	}
	t.Cleanup(func() {
		_ = unix.Close(fds[0])
		_ = unix.Close(fds[1])
	})
	if err := unix.SetNonblock(fds[0], true); err != nil {
		t.Fatalf("setnonblock: %v", err)
	}

	poller, err := newReactorPoller()
	if err != nil {
		t.Fatalf("newReactorPoller: %v", err)
	}
	defer poller.close()
	sh := &reactorShard{
		pool:      &reactorPool{},
		poller:    poller,
		connsByFD: make([]*reactorConn, 8),
		maxFD:     -1,
	}
	if err := sh.initSlab(); err != nil {
		t.Fatalf("initSlab: %v", err)
	}
	defer sh.closeSlab()

	rc := &reactorConn{
		fd:     fds[0],
		shard:  sh,
		sess:   s,
		armed:  reactorArmRead,
		rxRing: new(reactorRing),
	}

	mid := len(req) / 2
	var rb [256]byte
	drainReply := func() {
		n, rerr := unix.Read(fds[1], rb[:])
		if rerr != nil || n == 0 || rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("420")) {
			t.Fatalf("unexpected reply: n=%d err=%v data=%q", n, rerr, rb[:max(n, 0)])
		}
	}

	// Warm partial-frame path (rxRing + socket read directly into rxSlab).
	rc.rxRing.Write(req[:mid])
	if _, err := unix.Write(fds[1], req[mid:]); err != nil {
		t.Fatalf("write tail: %v", err)
	}
	if !sh.handleRead(rc) || !rc.rxRing.IsEmpty() {
		t.Fatal("expected inline hit after assembling split frame")
	}
	drainReply()

	allocs := testing.AllocsPerRun(100, func() {
		rc.rxRing.Write(req[:mid])
		if _, err := unix.Write(fds[1], req[mid:]); err != nil {
			t.Fatal(err)
		}
		if !sh.handleRead(rc) || !rc.rxRing.IsEmpty() {
			t.Fatal("expected inline hit on split frame")
		}
		drainReply()
	})
	if allocs != 0 {
		t.Fatalf("handleRead split-frame warm allocs = %.2f, want 0", allocs)
	}

	// EAGAIN with a complete frame already sitting in rxRing.
	rc.rxRing.Write(req)
	if !sh.handleRead(rc) || !rc.rxRing.IsEmpty() {
		t.Fatal("expected inline hit on EAGAIN with complete buffered frame")
	}
	drainReply()

	// Run through both decoders and the exact boundary at which a
	// read-only client returns to the shard.
	var work reactorStickyScratch
	burst := stickyBurst{}
	for i := 1; i <= reactorStickyReadLimit; i++ {
		want := stickyNext
		if i == reactorStickyReadLimit {
			want = stickyRearm
		}
		if got := burst.step(rc, req, work.tx[:]); got != want {
			t.Fatalf("read %d: action %d, want %d", i, got, want)
		}
		drainReply()
	}

	// A complete read and trailing partial frame must not retain the
	// worker's receive storage on the next borrow.
	joined := append(append(work.rx[:0], req...), req[:mid]...)
	if got := burst.step(rc, joined, work.tx[:]); got != stickyBuffered {
		t.Fatalf("partial tail action %d", got)
	}
	clear(work.rx[:])
	drainReply()
	if !bytes.Equal(rc.rxRing.PeekContiguous(), req[:mid]) {
		t.Fatal("buffered tail changed after scratch reuse")
	}
	rc.rxRing.Discard(mid)

	// A write breaks the run of reads and refreshes the budget. The
	// socket carries read replies and the session sink receives writes.
	parse := appendPGMsg(nil, msgParse, parseMsg("upd", "UPDATE items SET val = $1 WHERE id = $2", oidInt8, oidInt8))
	runSessionBytes(t, s, conn, appendPGMsg(parse, msgSync, nil))
	write := buildFusedBES("upd", nil, [][]byte{[]byte("420"), []byte("42")}, nil)
	mixed := func() {
		if got := burst.step(rc, write, work.tx[:]); got != stickyNext || burst.reads != 0 || !burst.wrote {
			t.Fatalf("write action %d burst %+v", got, burst)
		}
		for range 4 {
			if got := burst.step(rc, req, work.tx[:]); got != stickyNext {
				t.Fatalf("read action %d", got)
			}
			drainReply()
		}
	}
	mixed()
	if got := testing.AllocsPerRun(1, func() {
		for range 8 {
			mixed()
		}
	}); got != 0 {
		t.Fatalf("warm update and four reads allocated %g objects", got)
	}
}
