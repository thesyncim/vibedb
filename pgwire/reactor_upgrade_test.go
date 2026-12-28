//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func setupReactorUpgradeDB(tb testing.TB, opts Options) (*sqldriver.Database, *Server) {
	tb.Helper()
	db, err := sqldriver.Open(filepath.Join(tb.TempDir(), "reactor_upgrade.vdb"))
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
	if _, err := db.RefreshTableVRS1("items"); err != nil {
		tb.Fatalf("RefreshTableVRS1: %v", err)
	}
	srv, err := NewServer(db, opts)
	if err != nil {
		tb.Fatalf("NewServer: %v", err)
	}
	tb.Cleanup(func() { _ = srv.Close() })
	return db, srv
}

func TestListenReusePortMultiShardDrainAndClose(t *testing.T) {
	lns, err := ListenReusePort("tcp", "127.0.0.1:0", 2)
	if err != nil {
		t.Fatalf("ListenReusePort: %v", err)
	}
	if len(lns) != 2 {
		for _, ln := range lns {
			_ = ln.Close()
		}
		t.Fatalf("len(lns) = %d, want 2", len(lns))
	}
	addr0 := lns[0].Addr().String()
	addr1 := lns[1].Addr().String()
	for _, ln := range lns {
		_ = ln.Close()
	}
	if addr0 != addr1 {
		t.Fatalf("SO_REUSEPORT listeners bound different addresses: %s vs %s", addr0, addr1)
	}

	// Reserve a free ephemeral port for ListenAndServeReusePort.
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("probe listen: %v", err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()

	_, srv := setupReactorUpgradeDB(t, Options{
		Auth:                Trust(),
		DefaultTypedResults: true,
		PinReactorCores:     true,
		UseIOUringReactor:   true,
	})

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.ListenAndServeReusePort("tcp", addr)
	}()

	const clientCount = 4
	conns := make([]net.Conn, 0, clientCount)
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()
	for i := range clientCount {
		var conn net.Conn
		var dialErr error
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			conn, dialErr = net.DialTimeout("tcp", addr, 200*time.Millisecond)
			if dialErr == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if dialErr != nil {
			t.Fatalf("dial client %d: %v", i, dialErr)
		}
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		conns = append(conns, conn)
		pgTrustHandshake(t, conn)
		parseTestStmt(t, conn, "pt", `SELECT id, val FROM items WHERE id = $1`)

		var rb [4096]byte
		id := i + 1
		req := buildFusedBES("pt", nil, [][]byte{[]byte(fmt.Sprintf("%d", id))}, nil)
		for range 2 {
			if _, err := conn.Write(req); err != nil {
				t.Fatalf("client %d write select: %v", i, err)
			}
			n := readPGUntilReady(t, conn, rb[:])
			want := fmt.Sprintf("%d", id*10)
			if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte(want)) {
				t.Fatalf("client %d select reply = %q, want %q", i, rb[:n], want)
			}
		}
	}

	drainState := srv.BeginDrain()
	if !drainState.Draining || !drainState.AdmissionDrained {
		t.Fatalf("unexpected drain state: %+v", drainState)
	}
	select {
	case err := <-serveErrCh:
		if !errors.Is(err, ErrServerDraining) {
			t.Fatalf("ListenAndServeReusePort err = %v, want ErrServerDraining", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ListenAndServeReusePort did not exit after BeginDrain")
	}

	// Already-admitted connections remain usable during admission drain.
	var rb [4096]byte
	req := buildFusedBES("pt", nil, [][]byte{[]byte("7")}, nil)
	if _, err := conns[0].Write(req); err != nil {
		t.Fatalf("post-drain write: %v", err)
	}
	n := readPGUntilReady(t, conns[0], rb[:])
	if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("70")) {
		t.Fatalf("post-drain select reply = %q, want 70", rb[:n])
	}

	for _, c := range conns {
		_ = c.Close()
	}
	conns = nil
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestReactorMPSCHandoffAndRequeueStress(t *testing.T) {
	_, srv := setupReactorUpgradeDB(t, Options{
		Auth:                Trust(),
		DefaultTypedResults: true,
		UseIOUringReactor:   true,
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	const workers = 8
	const iters = 10
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var rb [4096]byte
			rowID := (id % 50) + 1
			selReq := buildFusedBES("pt", nil, [][]byte{[]byte(fmt.Sprintf("%d", rowID))}, nil)
			for i := range iters {
				conn, err := net.Dial("tcp", ln.Addr().String())
				if err != nil {
					errCh <- fmt.Errorf("worker %d iter %d dial: %w", id, i, err)
					return
				}
				_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
				pgTrustHandshake(t, conn)
				parseTestStmt(t, conn, "pt", `SELECT id, val FROM items WHERE id = $1`)

				if _, err := conn.Write(selReq); err != nil {
					_ = conn.Close()
					errCh <- fmt.Errorf("worker %d iter %d select1: %w", id, i, err)
					return
				}
				_ = readPGUntilReady(t, conn, rb[:])

				upd := appendPGMsg(nil, msgQuery, append([]byte(fmt.Sprintf(`UPDATE items SET val = %d WHERE id = %d`, rowID*10+i, rowID)), 0))
				if _, err := conn.Write(upd); err != nil {
					_ = conn.Close()
					errCh <- fmt.Errorf("worker %d iter %d update: %w", id, i, err)
					return
				}
				n := readPGUntilReady(t, conn, rb[:])
				if !bytes.Contains(rb[:n], []byte("UPDATE 1")) {
					_ = conn.Close()
					errCh <- fmt.Errorf("worker %d iter %d update reply = %q", id, i, rb[:n])
					return
				}

				if _, err := conn.Write(selReq); err != nil {
					_ = conn.Close()
					errCh <- fmt.Errorf("worker %d iter %d select2: %w", id, i, err)
					return
				}
				n = readPGUntilReady(t, conn, rb[:])
				want := fmt.Sprintf("%d", rowID*10+i)
				if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte(want)) {
					_ = conn.Close()
					errCh <- fmt.Errorf("worker %d iter %d select2 reply = %q, want %q", id, i, rb[:n], want)
					return
				}

				_, _ = conn.Write(appendPGMsg(nil, msgTerminate, nil))
				_ = conn.Close()
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for srv.reactors.activeConns.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := srv.reactors.activeConns.Load(); got != 0 {
		t.Fatalf("activeConns after stress = %d, want 0", got)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestReactorOffHeapSlabZeroLeak(t *testing.T) {
	before := memlife.Snapshot()

	pool := newReactorPool(2, false, true)
	if pool == nil {
		t.Fatal("newReactorPool returned nil")
	}
	if got := pool.shardCount(); got != 2 {
		pool.close()
		t.Fatalf("shardCount = %d, want 2", got)
	}
	wantMin := before.Tags[memlife.TagScratchLease].LiveBytes + uint64(2*2*reactorScratchSize)
	if got := memlife.LiveBytes(memlife.TagScratchLease); got < wantMin {
		pool.close()
		t.Fatalf("LiveBytes(TagScratchLease) = %d, want >= %d", got, wantMin)
	}
	pool.close()
	memlife.AssertDeltaZero(t, before, memlife.TagScratchLease)

	// Exercise single-owner slab rxBuf growth (zero alloc) and txBuf >64 KiB
	// spill + restore back onto the slab backing slice.
	var sh reactorShard
	if err := sh.initSlab(); err != nil {
		t.Fatalf("initSlab: %v", err)
	}
	defer func() {
		sh.closeSlab()
		memlife.AssertDeltaZero(t, before, memlife.TagScratchLease)
	}()

	rx := sh.ensureRxBuf()
	if len(rx) != reactorInitialScratchSize || &rx[0] != &sh.rxSlab[0] {
		t.Fatalf("initial rxBuf mismatch: len=%d slabBacked=%v", len(rx), &rx[0] == &sh.rxSlab[0])
	}
	allocs := testing.AllocsPerRun(100, func() {
		sh.rxBuf = sh.rxSlab[:reactorInitialScratchSize]
		for len(sh.rxBuf) < reactorScratchSize {
			sh.growRxBufIfFull(len(sh.rxBuf))
		}
	})
	if allocs != 0 {
		t.Fatalf("slab rxBuf growth allocs = %.2f, want 0", allocs)
	}
	if len(sh.rxBuf) != reactorScratchSize || &sh.rxBuf[0] != &sh.rxSlab[0] {
		t.Fatalf("grown rxBuf lost slab backing: len=%d", len(sh.rxBuf))
	}

	tx := sh.ensureTxBuf()
	spilled := append(tx, bytes.Repeat([]byte{'x'}, reactorScratchSize+1024)...)
	if len(spilled) != reactorScratchSize+1024 {
		t.Fatalf("spilled len = %d", len(spilled))
	}
	sh.saveTxBuf(spilled)
	restored := sh.ensureTxBuf()
	if len(restored) != 0 || cap(restored) != reactorScratchSize {
		t.Fatalf("restored txBuf len=%d cap=%d, want 0/%d", len(restored), cap(restored), reactorScratchSize)
	}
	if &restored[:1][0] != &sh.txSlab[0] {
		t.Fatal("restored txBuf did not return to off-heap slab slice")
	}
}

func TestReactorCooperativeOLAPYield(t *testing.T) {
	_, srv := setupReactorUpgradeDB(t, Options{
		Auth:                Trust(),
		DefaultTypedResults: true,
		UseIOUringReactor:   true,
	})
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

	req := buildFusedBES("pt", nil, [][]byte{[]byte("42")}, nil)
	var rb [4096]byte
	for range 2 {
		if _, err := conn.Write(req); err != nil {
			t.Fatalf("warmup write: %v", err)
		}
		n := readPGUntilReady(t, conn, rb[:])
		if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("420")) {
			t.Fatalf("warmup reply = %q, want 420", rb[:n])
		}
	}

	var sh *reactorShard
	srv.mu.Lock()
	srv.sessions.forEach(func(sess *session) bool {
		if rc := sess.reactor.Load(); rc != nil {
			sh = rc.shard
		}
		return true
	})
	srv.mu.Unlock()
	if sh == nil {
		t.Fatal("expected session to be attached to a reactor shard")
	}
	if sh.SubmitContinuation(nil) {
		t.Fatal("SubmitContinuation(nil) unexpectedly returned true")
	}
	cy := query.CooperativeYield{Pending: sh.PendingOLTPPtr()}

	const totalSteps = 200
	var ranSteps atomic.Int64
	doneCh := make(chan struct{})
	if !sh.SubmitContinuation(func() bool {
		_ = cy.Check()
		if ranSteps.Add(1) >= totalSteps {
			close(doneCh)
			return true
		}
		return false
	}) {
		t.Fatal("SubmitContinuation returned false")
	}

	// Execute live OLTP queries concurrently on the same shard while the
	// cooperative continuation advances one step per reactor turn.
	const oltpQueries = 200
	for i := range oltpQueries {
		if _, err := conn.Write(req); err != nil {
			t.Fatalf("oltp[%d] write: %v", i, err)
		}
		n := readPGUntilReady(t, conn, rb[:])
		if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("420")) {
			t.Fatalf("oltp[%d] reply = %q, want 420", i, rb[:n])
		}
	}

	select {
	case <-doneCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("cooperative continuation stalled at %d/%d steps", ranSteps.Load(), totalSteps)
	}
	if got := ranSteps.Load(); got != totalSteps {
		t.Fatalf("ranSteps = %d, want %d", got, totalSteps)
	}

	_ = conn.Close()
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if sh.SubmitContinuation(func() bool { return true }) {
		t.Fatal("SubmitContinuation succeeded after Server.Close")
	}
}

func BenchmarkReactorRoundTrip(b *testing.B) {
	_, srv := setupReactorUpgradeDB(b, Options{
		Auth:                Trust(),
		DefaultTypedResults: true,
		UseIOUringReactor:   true,
	})
	for _, network := range []string{"tcp", "unix"} {
		b.Run(network, func(b *testing.B) {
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

			conn, err := net.Dial(network, ln.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			defer conn.Close()

			var body []byte
			body = append(body, 0, 3, 0, 0) // PGv3.0
			body = append(body, "user\x00alice\x00database\x00appdb\x00\x00"...)
			pkt := make([]byte, 4+len(body))
			pkt[0] = byte((len(pkt)) >> 24)
			pkt[1] = byte((len(pkt)) >> 16)
			pkt[2] = byte((len(pkt)) >> 8)
			pkt[3] = byte(len(pkt))
			copy(pkt[4:], body)
			if _, err := conn.Write(pkt); err != nil {
				b.Fatal(err)
			}
			var rb [4096]byte
			_ = readPGUntilReady(b, conn, rb[:])

			var pb []byte
			pb = append(pb, "pt\x00SELECT id, val FROM items WHERE id = $1\x00\x00\x00"...)
			if _, err := conn.Write(append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...)); err != nil {
				b.Fatal(err)
			}
			_ = readPGUntilReady(b, conn, rb[:])

			req := buildFusedBES("pt", nil, [][]byte{[]byte("42")}, nil)
			for range 4 {
				if _, err := conn.Write(req); err != nil {
					b.Fatal(err)
				}
				_ = readPGUntilReady(b, conn, rb[:])
			}

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := conn.Write(req); err != nil {
					b.Fatal(err)
				}
				_ = readPGUntilReady(b, conn, rb[:])
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "qps")
		})
	}
}

func TestServeListenersAndReactorShardCount(t *testing.T) {
	_, srv := setupReactorUpgradeDB(t, Options{
		Auth:                Trust(),
		DefaultTypedResults: true,
		PinReactorCores:     true,
		UseIOUringReactor:   true,
	})
	if got := srv.ReactorShardCount(); got <= 0 {
		t.Fatalf("ReactorShardCount() = %d, want > 0", got)
	}
	if err := srv.ServeListeners(nil); !errors.Is(err, errNilListener) {
		t.Fatalf("ServeListeners(nil) = %v, want errNilListener", err)
	}
	lnProbe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("probe listen: %v", err)
	}
	if err := srv.ServeListeners([]net.Listener{lnProbe, nil}); !errors.Is(err, errNilListener) {
		t.Fatalf("ServeListeners([ln, nil]) = %v, want errNilListener", err)
	}

	lns, err := ListenReusePort("tcp", "127.0.0.1:0", 2)
	if err != nil {
		t.Fatalf("ListenReusePort: %v", err)
	}
	addr := lns[0].Addr().String()
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.ServeListeners(lns)
	}()

	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pgTrustHandshake(t, conn)
	parseTestStmt(t, conn, "pt", `SELECT id, val FROM items WHERE id = $1`)
	var rb [4096]byte
	req := buildFusedBES("pt", nil, [][]byte{[]byte("5")}, nil)
	if _, err := conn.Write(req); err != nil {
		_ = conn.Close()
		t.Fatalf("write select: %v", err)
	}
	n := readPGUntilReady(t, conn, rb[:])
	if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("50")) {
		_ = conn.Close()
		t.Fatalf("select reply = %q, want 50", rb[:n])
	}

	srv.BeginDrain()
	select {
	case err := <-serveErrCh:
		if !errors.Is(err, ErrServerDraining) {
			_ = conn.Close()
			t.Fatalf("ServeListeners err = %v, want ErrServerDraining", err)
		}
	case <-time.After(3 * time.Second):
		_ = conn.Close()
		t.Fatal("ServeListeners did not exit after BeginDrain")
	}
	_ = conn.Close()
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Single-listener ServeListeners path uses round-robin handoff.
	_, singleSrv := setupReactorUpgradeDB(t, Options{
		Auth:                Trust(),
		DefaultTypedResults: true,
		UseIOUringReactor:   true,
	})
	singleLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("single listen: %v", err)
	}
	singleErrCh := make(chan error, 1)
	go func() {
		singleErrCh <- singleSrv.ServeListeners([]net.Listener{singleLn})
	}()
	c2, err := net.DialTimeout("tcp", singleLn.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("single dial: %v", err)
	}
	_ = c2.SetDeadline(time.Now().Add(5 * time.Second))
	pgTrustHandshake(t, c2)
	parseTestStmt(t, c2, "pt", `SELECT id, val FROM items WHERE id = $1`)
	if _, err := c2.Write(req); err != nil {
		_ = c2.Close()
		t.Fatalf("single write select: %v", err)
	}
	n = readPGUntilReady(t, c2, rb[:])
	if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("50")) {
		_ = c2.Close()
		t.Fatalf("single select reply = %q, want 50", rb[:n])
	}
	_ = c2.Close()
	if err := singleSrv.Close(); err != nil {
		t.Fatalf("single Close: %v", err)
	}
	select {
	case err := <-singleErrCh:
		if !errors.Is(err, ErrServerClosed) {
			t.Fatalf("single ServeListeners err = %v, want ErrServerClosed", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("single ServeListeners did not exit after Close")
	}
}

func TestReactorHighChurnArmRearmDelete(t *testing.T) {
	_, srv := setupReactorUpgradeDB(t, Options{
		Auth:                Trust(),
		DefaultTypedResults: true,
		UseIOUringReactor:   true,
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	const workers = 4
	const connsPerWorker = 16
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var rb [4096]byte
			rowID := (id % 20) + 1
			selReq := buildFusedBES("pt", nil, [][]byte{[]byte(fmt.Sprintf("%d", rowID))}, nil)
			for i := range connsPerWorker {
				conn, err := net.Dial("tcp", ln.Addr().String())
				if err != nil {
					errCh <- fmt.Errorf("worker %d conn %d dial: %w", id, i, err)
					return
				}
				_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
				pgTrustHandshake(t, conn)
				parseTestStmt(t, conn, "pt", `SELECT id, val FROM items WHERE id = $1`)
				// Alternate read hits (reactor) and DML misses (detach/re-arm/requeue).
				for j := range 2 {
					if _, err := conn.Write(selReq); err != nil {
						_ = conn.Close()
						errCh <- fmt.Errorf("worker %d conn %d sel %d: %w", id, i, j, err)
						return
					}
					_ = readPGUntilReady(t, conn, rb[:])
					upd := appendPGMsg(nil, msgQuery, append([]byte(fmt.Sprintf(`UPDATE items SET val = %d WHERE id = %d`, rowID*10+j, rowID)), 0))
					if _, err := conn.Write(upd); err != nil {
						_ = conn.Close()
						errCh <- fmt.Errorf("worker %d conn %d upd %d: %w", id, i, j, err)
						return
					}
					_ = readPGUntilReady(t, conn, rb[:])
				}
				_ = conn.Close()
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for srv.reactors.activeConns.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := srv.reactors.activeConns.Load(); got != 0 {
		t.Fatalf("activeConns after churn = %d, want 0", got)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
