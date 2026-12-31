//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func setupDistinctBenchServer(b *testing.B, nRows int) (*sqldriver.Database, *Server) {
	b.Helper()
	ctx := context.Background()
	db, err := sqldriver.Open(filepath.Join(b.TempDir(), "distinct_pgwire.vdb"))
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	b.Cleanup(func() { _ = db.Close() })

	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatalf("session: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if _, err := sess.Exec(ctx, `CREATE TABLE accounts (
		id BIGINT PRIMARY KEY,
		balance BIGINT,
		label TEXT
	) USING columnar`); err != nil {
		b.Fatalf("create accounts: %v", err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE comp_items (
		tenant BIGINT,
		u1 TEXT,
		u2 TEXT,
		val TEXT,
		PRIMARY KEY (tenant, u1, u2)
	) USING columnar`); err != nil {
		b.Fatalf("create comp_items: %v", err)
	}
	const chunk = 64
	for start := 1; start <= nRows; start += chunk {
		end := min(start+chunk-1, nRows)
		var qa, qc string
		for i := start; i <= end; i++ {
			u1 := fmt.Sprintf("00000000-0000-4000-8000-%012d", i)
			u2 := fmt.Sprintf("11111111-1111-4000-8000-%012d", i)
			if i == start {
				qa = fmt.Sprintf("INSERT INTO accounts (id, balance, label) VALUES (%d, %d, 'acct-%d')", i, i*10, i)
				qc = fmt.Sprintf("INSERT INTO comp_items (tenant, u1, u2, val) VALUES (%d, '%s', '%s', 'v-%d')", i%8, u1, u2, i)
			} else {
				qa += fmt.Sprintf(",(%d, %d, 'acct-%d')", i, i*10, i)
				qc += fmt.Sprintf(",(%d, '%s', '%s', 'v-%d')", i%8, u1, u2, i)
			}
		}
		if _, err := sess.Exec(ctx, qa); err != nil {
			b.Fatalf("seed accounts: %v", err)
		}
		if _, err := sess.Exec(ctx, qc); err != nil {
			b.Fatalf("seed comp_items: %v", err)
		}
	}
	srv, err := NewServer(db, Options{Auth: Trust(), MaxConnections: UnlimitedConnections})
	if err != nil {
		b.Fatalf("new server: %v", err)
	}
	b.Cleanup(func() { _ = srv.Close() })
	return db, srv
}

func BenchmarkDistinct5000_PGWire_UnnamedBES_Inline_Parallel(b *testing.B) {
	const nRows = 256
	const nDistinct = 5000
	_, srv := setupDistinctBenchServer(b, nRows)

	frames := make([][]byte, nDistinct)
	for i := range nDistinct {
		pk := (i % nRows) + 1
		if i%2 == 0 {
			q := fmt.Sprintf("SELECT id, balance AS a%d FROM accounts WHERE id = $1", i)
			frames[i] = unnamedFrames(q, nil, fmt.Sprintf("%d", pk))
		} else {
			u1 := fmt.Sprintf("00000000-0000-4000-8000-%012d", pk)
			u2 := fmt.Sprintf("11111111-1111-4000-8000-%012d", pk)
			q := fmt.Sprintf("SELECT val AS c%d FROM comp_items WHERE tenant = $1 AND u1 = $2 AND u2 = $3", i)
			frames[i] = unnamedFrames(q, nil, fmt.Sprintf("%d", pk%8), u1, u2)
		}
	}

	// Warm all 5,000 queries once.
	ws, wconn := newBenchFusedSession(b, srv)
	for _, f := range frames {
		_ = runBenchSessionBytes(b, ws, wconn, f)
	}

	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		s, conn := newBenchFusedSession(b, srv)
		buf := make([]byte, 0, 512)
		for pb.Next() {
			f := frames[seq.Add(1)%nDistinct]
			var pos int
			buf, pos = s.drainInlineFrames(f, buf[:0])
			if pos != len(f) {
				_ = runBenchSessionBytes(b, s, conn, f)
			}
		}
	})
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "qps")
}

func BenchmarkDistinct5000_PGWire_SimpleShape_Inline_Parallel(b *testing.B) {
	const nRows = 256
	const nDistinct = 5000
	_, srv := setupDistinctBenchServer(b, nRows)

	frames := make([][]byte, nDistinct)
	for i := range nDistinct {
		pk := (i % nRows) + 1
		if i%2 == 0 {
			q := fmt.Sprintf("SELECT balance AS s%d FROM accounts WHERE id = %d", i, pk)
			frames[i] = appendPGMsg(nil, msgQuery, append([]byte(q), 0))
		} else {
			u1 := fmt.Sprintf("00000000-0000-4000-8000-%012d", pk)
			u2 := fmt.Sprintf("11111111-1111-4000-8000-%012d", pk)
			q := fmt.Sprintf("SELECT val AS s%d FROM comp_items WHERE tenant = %d AND u1 = '%s' AND u2 = '%s'", i, pk%8, u1, u2)
			frames[i] = appendPGMsg(nil, msgQuery, append([]byte(q), 0))
		}
	}

	// Warm twice so shapes promote cleanly across both baseline and candidate.
	ws, wconn := newBenchFusedSession(b, srv)
	for pass := range 2 {
		for i, f := range frames {
			if pass == 0 {
				_ = runBenchSessionBytes(b, ws, wconn, f)
			} else {
				pk := ((i + 1) % nRows) + 1
				var q string
				if i%2 == 0 {
					q = fmt.Sprintf("SELECT balance AS s%d FROM accounts WHERE id = %d", i, pk)
				} else {
					u1 := fmt.Sprintf("00000000-0000-4000-8000-%012d", pk)
					u2 := fmt.Sprintf("11111111-1111-4000-8000-%012d", pk)
					q = fmt.Sprintf("SELECT val AS s%d FROM comp_items WHERE tenant = %d AND u1 = '%s' AND u2 = '%s'", i, pk%8, u1, u2)
				}
				_ = runBenchSessionBytes(b, ws, wconn, appendPGMsg(nil, msgQuery, append([]byte(q), 0)))
			}
		}
	}

	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		s, conn := newBenchFusedSession(b, srv)
		buf := make([]byte, 0, 512)
		for pb.Next() {
			f := frames[seq.Add(1)%nDistinct]
			var pos int
			buf, pos = s.drainInlineFrames(f, buf[:0])
			if pos != len(f) {
				_ = runBenchSessionBytes(b, s, conn, f)
			}
		}
	})
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "qps")
}

func pgv3BenchStartup(b *testing.B, c net.Conn) {
	b.Helper()
	var pkt []byte
	pkt = binary.BigEndian.AppendUint32(pkt, 0)
	pkt = binary.BigEndian.AppendUint32(pkt, 196608)
	pkt = append(pkt, "user\x00bench\x00database\x00vibedb\x00\x00"...)
	binary.BigEndian.PutUint32(pkt[:4], uint32(len(pkt)))
	if _, err := c.Write(pkt); err != nil {
		b.Fatalf("startup write: %v", err)
	}
	var hdr [5]byte
	for {
		if _, err := io.ReadFull(c, hdr[:]); err != nil {
			b.Fatalf("startup read hdr: %v", err)
		}
		n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
		if n > 0 {
			if _, err := io.CopyN(io.Discard, c, int64(n)); err != nil {
				b.Fatalf("startup read body: %v", err)
			}
		}
		if hdr[0] == msgReadyForQuery {
			return
		}
	}
}

func pgv3BenchReadUntilRFQ(r io.Reader, scratch *[4096]byte) error {
	for {
		if _, err := io.ReadFull(r, scratch[:5]); err != nil {
			return err
		}
		tag := scratch[0]
		n := int(binary.BigEndian.Uint32(scratch[1:5])) - 4
		for n > 0 {
			chunk := min(n, len(scratch))
			if _, err := io.ReadFull(r, scratch[:chunk]); err != nil {
				return err
			}
			n -= chunk
		}
		if tag == msgReadyForQuery {
			return nil
		}
	}
}

func BenchmarkDistinct1000_PGWire_FullTCP_Parallel(b *testing.B) {
	const nRows = 256
	const nDistinct = 1000
	const nClients = 16
	_, srv := setupDistinctBenchServer(b, nRows)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(ln) }()
	b.Cleanup(func() { _ = ln.Close() })

	frames := make([][]byte, nDistinct)
	for i := range nDistinct {
		pk := (i % nRows) + 1
		q := fmt.Sprintf("SELECT id, balance AS t%d FROM accounts WHERE id = $1", i)
		frames[i] = unnamedFrames(q, nil, fmt.Sprintf("%d", pk))
	}

	// Warm all 1,000 queries once on a warmup TCP client.
	wc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		b.Fatalf("dial warmup: %v", err)
	}
	pgv3BenchStartup(b, wc)
	var scratch [4096]byte
	for _, f := range frames {
		if _, err := wc.Write(f); err != nil {
			b.Fatal(err)
		}
		if err := pgv3BenchReadUntilRFQ(wc, &scratch); err != nil {
			b.Fatal(err)
		}
	}
	_ = wc.Close()

	conns := make([]net.Conn, nClients)
	for i := range nClients {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			b.Fatalf("dial %d: %v", i, err)
		}
		pgv3BenchStartup(b, c)
		conns[i] = c
	}
	b.Cleanup(func() {
		for _, c := range conns {
			_ = c.Close()
		}
	})

	// Run 16 persistent TCP workers sharing b.N iterations.
	perClient := max(1, (b.N+nClients-1)/nClients)
	totalOps := perClient * nClients
	var wg sync.WaitGroup
	var errOnce sync.Once
	var firstErr error
	b.ResetTimer()
	for ci := range nClients {
		wg.Add(1)
		go func(id int, c net.Conn) {
			defer wg.Done()
			var buf [4096]byte
			// Send in small pipelines of 8 frames to measure realistic server QPS.
			const pipe = 8
			var batch bytes.Buffer
			for i := 0; i < perClient; {
				k := min(pipe, perClient-i)
				batch.Reset()
				for j := range k {
					batch.Write(frames[(id*67+i+j)%nDistinct])
				}
				if _, err := c.Write(batch.Bytes()); err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
				for range k {
					if err := pgv3BenchReadUntilRFQ(c, &buf); err != nil {
						errOnce.Do(func() { firstErr = err })
						return
					}
				}
				i += k
			}
		}(ci, conns[ci])
	}
	wg.Wait()
	elapsed := b.Elapsed()
	if firstErr != nil {
		b.Fatal(firstErr)
	}
	b.ReportMetric(float64(totalOps)/elapsed.Seconds(), "qps")
}
