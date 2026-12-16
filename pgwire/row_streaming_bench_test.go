package pgwire

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func BenchmarkDataRowEncodingDirect(b *testing.B) {
	docs := make([]string, 100)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"id":%d,"name":"user-%04d","email":"user-%04d@example.com","score":%d,"active":true}`, i, i, i, i*17)
	}
	db := testDatabase(b, "users", docs)
	sess, err := db.NewSession(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()
	stmt, err := sess.Prepare(context.Background(), `SELECT id, name, email, score, active FROM users`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	var runtimeCursor sqldriver.Cursor
	if err := stmt.QueryInto(context.Background(), nil, &runtimeCursor); err != nil {
		b.Fatal(err)
	}
	defer runtimeCursor.Close()
	cols := columnsFor(nil, stmt.Columns(), stmt.AppendSchema(nil))
	cells := make([]query.Cell, len(cols))

	w := newWriter(io.Discard, 1<<20)
	var encoder rowEncoder

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cursor := runtimeCursor.Snapshot()
		for cursor.Next() {
			for c := range cols {
				cells[c] = cursor.Cell(c)
			}
			if err := encoder.row(w, cells, cols, nil); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkSimpleQueryRowStreaming(b *testing.B) {
	for _, rowCount := range []int{1, 100} {
		b.Run(fmt.Sprintf("rows=%d", rowCount), func(b *testing.B) {
			docs := make([]string, rowCount)
			for i := range docs {
				docs[i] = fmt.Sprintf(`{"id":%d,"name":"user-%04d","email":"user-%04d@example.com","score":%d,"active":true}`, i, i, i, i*17)
			}
			db := testDatabase(b, "users", docs)
			srv, err := NewServer(db, Options{Auth: Trust()})
			if err != nil {
				b.Fatal(err)
			}
			defer srv.Close()

			sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "tester"})
			if err != nil {
				b.Fatal(err)
			}
			defer sqlSess.Close()

			s := &session{
				server:     srv,
				sql:        sqlSess,
				w:          newWriter(io.Discard, 1<<20),
				statements: make(map[string]*prepared),
				portals:    make(map[string]*portal),
				user:       "tester",
			}
			defer func() {
				s.clearSimpleCache()
			}()

			const q = `SELECT id, name, email, score, active FROM users`
			// Warm simple cache and buffers.
			if err := s.runSimple(q); err != nil {
				b.Fatal(err)
			}
			_ = s.w.flush()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := s.runSimple(q); err != nil {
					b.Fatal(err)
				}
				if err := s.w.flush(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

type countingPrepareBackend struct {
	Backend
	prepares *atomic.Int64
}

type countingPrepareSession struct {
	BackendSession
	prepares *atomic.Int64
}

func (b countingPrepareBackend) NewSession(ctx context.Context, identity SessionIdentity) (BackendSession, error) {
	sess, err := b.Backend.NewSession(ctx, identity)
	if err != nil {
		return nil, err
	}
	return countingPrepareSession{BackendSession: sess, prepares: b.prepares}, nil
}

func (s countingPrepareSession) Prepare(ctx context.Context, sql string) (BackendStatement, error) {
	if s.prepares != nil {
		s.prepares.Add(1)
	}
	return s.BackendSession.Prepare(ctx, sql)
}

func (s countingPrepareSession) AutocommitWrites() bool {
	return autocommitWrites(s.BackendSession)
}

func TestDirectPooledSessionPreparedCacheReuseAndDDLInvalidation(t *testing.T) {
	var prepares atomic.Int64
	base := atomicTestBackend{embeddedBackend{database: testDatabase(t, "items", nil)}}
	backend := countingPrepareBackend{Backend: base, prepares: &prepares}
	srv, err := NewServerWithBackend(backend, Options{Auth: Trust(), Database: "cachepipe"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "cachepipe"})

	const insertSQL = `INSERT INTO items ("_pgwire_key", id) VALUES ($1, $2)`
	c.send(msgParse, parseMsg("ins", insertSQL, oidText, oidInt8))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	// Run 40 pipelined autocommit writes in two batches of 20.
	// Without caching, 40 writes would trigger 40 backend Prepare calls;
	// with per-pooled-session caching, at most directPipelineDepth (16)
	// Prepare calls occur across all pooled sessions.
	for batch := 0; batch < 2; batch++ {
		for i := 0; i < 20; i++ {
			id := batch*20 + i + 1
			key := fmt.Sprintf("k%03d", id)
			c.send(msgBind, bindMsg("", "ins", nil, [][]byte{[]byte(key), []byte(fmt.Sprintf("%d", id))}, nil))
			c.send(msgExecute, executeMsg("", 0))
			c.send(msgSync, nil)
		}
		for i := 0; i < 20; i++ {
			requireWireOK(t, c.until(msgReadyForQuery))
		}
	}

	gotPrepares := prepares.Load()
	// Must have executed via directPool (>= 2 prepares: 1 client Parse + >= 1 pooled Prepare)
	// and cached across 40 executions (<= 1 + directPipelineDepth).
	if gotPrepares < 2 {
		t.Fatalf("pipelined writes prepared only %d times; directPool async path did not execute", gotPrepares)
	}
	if gotPrepares > int64(1+directPipelineDepth) {
		t.Fatalf("pipelined writes prepared %d times across 40 executions, want <= %d", gotPrepares, 1+directPipelineDepth)
	}

	// Execute DDL to advance layoutEpoch and verify cached pooled statements
	// invalidate and re-prepare cleanly without error.
	requireWireOK(t, c.query(`CREATE INDEX idx_items_id ON items (id)`))
	c.send(msgBind, bindMsg("", "ins", nil, [][]byte{[]byte("k999"), []byte("999")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	rows := rowsOf(t, c.query(`SELECT COUNT(*) FROM items`))
	if len(rows) != 1 || string(rows[0][0]) != "41" {
		t.Fatalf("COUNT(*) = %v, want 41", rows)
	}
}

func TestStagedDataRowRejectsOversizedRowPastStageThreshold(t *testing.T) {
	// Emit enough small rows to exceed dataRowStageFlushBytes (64 KiB) before
	// hitting a final row that exceeds maxDataRowBytes (16 MiB). Verify that
	// zero DataRow frames are emitted before the ErrorResponse.
	small := strings.Repeat("a", 512)
	big := strings.Repeat("x", 1<<20)
	docs := make([]string, 0, 20)
	for i := 1; i <= 15; i++ {
		docs = append(docs, fmt.Sprintf(`{"id":%d,"blob":"%s"}`, i, small))
	}
	docs = append(docs, fmt.Sprintf(`{"id":16,"blob":"%s"}`, big))

	srv, err := NewServer(testDatabase(t, "docs", docs), Options{Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "tester"})

	columns := make([]string, 17)
	for i := range columns {
		columns[i] = "blob"
	}
	msgs := c.query("SELECT " + strings.Join(columns, ",") + " FROM docs ORDER BY id")
	expectError(t, msgs, sqlstateProgramLimitExceeded)
	if has(msgs, msgDataRow) {
		t.Fatal("a DataRow preceding an oversized row past the staging threshold was emitted")
	}
}

func TestStagedDataRowSuspendedPortalRejectsOversizedRow(t *testing.T) {
	// Extended Query Protocol with Execute(maxRows=1) where row 1 is tiny
	// and row 2 exceeds maxDataRowBytes. Zero DataRow frames may be emitted
	// before the ErrorResponse.
	small := strings.Repeat("a", 64)
	big := strings.Repeat("x", 1<<20)
	docs := []string{
		fmt.Sprintf(`{"id":1,"blob":"%s"}`, small),
		fmt.Sprintf(`{"id":2,"blob":"%s"}`, big),
	}

	srv, err := NewServer(testDatabase(t, "docs", docs), Options{Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "tester"})

	columns := make([]string, 17)
	for i := range columns {
		columns[i] = "blob"
	}
	querySQL := "SELECT " + strings.Join(columns, ",") + " FROM docs ORDER BY id"
	c.send(msgParse, parseMsg("p1", querySQL))
	c.send(msgBind, bindMsg("portal1", "p1", nil, nil, nil))
	c.send(msgExecute, executeMsg("portal1", 1))
	c.send(msgSync, nil)

	msgs := c.until(msgReadyForQuery)
	expectError(t, msgs, sqlstateProgramLimitExceeded)
	if has(msgs, msgDataRow) {
		t.Fatal("a DataRow was emitted on suspended portal before rejecting oversized row 2")
	}
}

func TestDirectPooledSessionDiscardAllClearsCache(t *testing.T) {
	var prepares atomic.Int64
	base := atomicTestBackend{embeddedBackend{database: testDatabase(t, "items", []string{`{"_pgwire_key":"seed","id":0}`})}}
	backend := countingPrepareBackend{Backend: base, prepares: &prepares}
	srv, err := NewServerWithBackend(backend, Options{Auth: Trust(), Database: "discardpipe"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "discardpipe"})

	const insertSQL = `INSERT INTO items ("_pgwire_key", id) VALUES ($1, $2)`
	c.send(msgParse, parseMsg("ins", insertSQL, oidText, oidInt8))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	// Run 1 pipelined write so one pooled session caches the prepared statement.
	c.send(msgBind, bindMsg("", "ins", nil, [][]byte{[]byte("k1"), []byte("1")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	afterFirst := prepares.Load()
	// Second pipelined write reuses the cached statement (0 new prepares).
	c.send(msgBind, bindMsg("", "ins", nil, [][]byte{[]byte("k2"), []byte("2")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))
	if got := prepares.Load(); got != afterFirst {
		t.Fatalf("expected cache hit on second write: prepares=%d, want %d", got, afterFirst)
	}

	// DISCARD ALL must clear cached statements in the direct pool as well.
	requireWireOK(t, c.query(`DISCARD ALL`))

	c.send(msgParse, parseMsg("ins", insertSQL, oidText, oidInt8))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))
	beforePostDiscardExec := prepares.Load()

	c.send(msgBind, bindMsg("", "ins", nil, [][]byte{[]byte("k3"), []byte("3")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	if got := prepares.Load(); got <= beforePostDiscardExec {
		t.Fatalf("expected pooled session to re-prepare after DISCARD ALL: before=%d after=%d", beforePostDiscardExec, got)
	}
}

func TestDirectPooledSessionFIFOEvictionBoundsOrder(t *testing.T) {
	db := testDatabase(t, "items", nil)
	sess, err := embeddedBackend{database: db}.NewSession(context.Background(), SessionIdentity{User: "tester"})
	if err != nil {
		t.Fatal(err)
	}
	pooled := &directPooledSession{sess: sess}
	defer pooled.close()

	for i := 0; i < directPreparedCacheMaxEntries*3; i++ {
		sql := fmt.Sprintf(`INSERT INTO items ("_pgwire_key", id) VALUES ('k%d', %d)`, i, i)
		st, cached, err := pooled.getOrPrepare(context.Background(), sql)
		if err != nil {
			t.Fatalf("getOrPrepare(%d): %v", i, err)
		}
		if !cached || st == nil {
			t.Fatalf("expected reusable prepared statement at %d", i)
		}
	}
	if len(pooled.cache) != directPreparedCacheMaxEntries {
		t.Fatalf("cache len = %d, want %d", len(pooled.cache), directPreparedCacheMaxEntries)
	}
	if len(pooled.order) != directPreparedCacheMaxEntries {
		t.Fatalf("order len = %d, want %d", len(pooled.order), directPreparedCacheMaxEntries)
	}
	if cap(pooled.order) > directPreparedCacheMaxEntries*2 {
		t.Fatalf("order cap grew unboundedly: cap=%d", cap(pooled.order))
	}
}

func BenchmarkDirectPooledSessionPreparedCacheHit(b *testing.B) {
	db := testDatabase(b, "items", nil)
	sess, err := embeddedBackend{database: db}.NewSession(context.Background(), SessionIdentity{User: "tester"})
	if err != nil {
		b.Fatal(err)
	}
	pooled := &directPooledSession{sess: sess}
	defer pooled.close()

	const sql = `INSERT INTO items ("_pgwire_key", id) VALUES (?, ?)`
	if _, _, err := pooled.getOrPrepare(context.Background(), sql); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st, cached, err := pooled.getOrPrepare(context.Background(), sql)
		if err != nil || !cached || st == nil {
			b.Fatalf("unexpected cache miss/err: st=%v cached=%v err=%v", st, cached, err)
		}
	}
}
