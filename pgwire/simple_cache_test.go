package pgwire

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/nodemem"
)

// TestSimpleCacheReusesRuntime proves repeated identical simple queries share
// one lowered runtime instead of preparing per query: the cached entry's
// runtime pointer is stable across queries, a DDL publish retires it, and
// DISCARD ALL clears the table.
func TestSimpleCacheReusesRuntime(t *testing.T) {
	srv := newTestServer(t, Options{})
	c := dial(t, srv)
	c.startup(map[string]string{"user": "tester", "database": "app"})

	const q = `SELECT id FROM users WHERE id = 1`
	cachedRuntime := func() BackendStatement {
		t.Helper()
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.sessions.len() != 1 {
			t.Fatalf("sessions = %d, want 1", srv.sessions.len())
		}
		var entry *prepared
		var ok bool
		srv.sessions.forEach(func(sess *session) bool {
			entry, ok = sess.simpleCache.Get([]byte(q))
			return false
		})
		if !ok {
			t.Fatalf("no simple-cache entry for %q", q)
		}
		return entry.runtime
	}
	cachedSize := func() int {
		t.Helper()
		srv.mu.Lock()
		defer srv.mu.Unlock()
		n := -1
		srv.sessions.forEach(func(sess *session) bool {
			n = sess.simpleCacheLen()
			return false
		})
		return n
	}

	if got := rowsOf(t, c.query(q)); len(got) != 1 {
		t.Fatalf("rows = %d, want 1", len(got))
	}
	first := cachedRuntime()
	if got := rowsOf(t, c.query(q)); len(got) != 1 {
		t.Fatalf("rows = %d, want 1", len(got))
	}
	if second := cachedRuntime(); second != first {
		t.Fatalf("second identical query re-prepared instead of reusing the runtime")
	}

	// A DDL publish retires the entry: the next identical query lowers fresh
	// and still returns correct rows.
	c.query(`CREATE TABLE cache_probe (id STRING PRIMARY KEY)`)
	if got := rowsOf(t, c.query(q)); len(got) != 1 {
		t.Fatalf("rows = %d, want 1", len(got))
	}
	if third := cachedRuntime(); third == first {
		t.Fatalf("post-DDL query reused the pre-DDL runtime")
	}
	c.query(`DROP TABLE cache_probe`)

	// DISCARD ALL honors the cache like the named tables.
	c.query(`DISCARD ALL`)
	if size := cachedSize(); size != 0 {
		t.Fatalf("simple cache size after DISCARD ALL = %d, want 0", size)
	}
	if got := rowsOf(t, c.query(q)); len(got) != 1 {
		t.Fatalf("rows = %d, want 1", len(got))
	}
}

// TestTypedResultsToggleNoStatementBytesOrShareConnectionsLeak proves that
// toggling SET vibedb.typed_results 500 times (evicting simpleCache on every
// toggle) plus FIFO evictions and DISCARD ALL keeps s.statementBytes and
// nodemem.ShareConnections completely free of drift/leaks.
func TestTypedResultsToggleNoStatementBytesOrShareConnectionsLeak(t *testing.T) {
	prev := nodemem.Installed()
	// Give plenty of headroom for 1 session + active simpleCache entries, while
	// still being small enough that leaking 500x would immediately fail with 53200.
	ledger := nodemem.NewLedger(nodemem.PlanFor(20 << 20)) // 10% = 2 MiB connection share
	nodemem.Install(ledger)
	defer nodemem.Install(prev)

	srv := newTestServer(t, Options{})
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "tester", "database": "app"})

	sessionAccounting := func() (stmtBytes, portalBytes, cacheLen int, expectedShare int64) {
		t.Helper()
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if srv.sessions.len() != 1 {
			t.Fatalf("sessions = %d, want 1", srv.sessions.len())
		}
		var a, b, c int
		var d int64
		srv.sessions.forEach(func(sess *session) bool {
			sum := 0
			for _, st := range sess.statements.eachNamed {
				sum += st.retainedBytes
			}
			if sess.simpleCache != nil {
				sess.simpleCache.Iterate(func(_ []byte, st *prepared) bool {
					sum += st.retainedBytes
					return true
				})
			}
			if sess.statementBytes != sum {
				t.Fatalf("statementBytes drift: s.statementBytes=%d != live sum=%d", sess.statementBytes, sum)
			}
			a, b, c, d = sess.statementBytes, sess.portalBytes, sess.simpleCacheLen(),
				int64(SessionBaseBytes)+int64(sess.statementBytes)+int64(sess.portalBytes)
			return false
		})
		return a, b, c, d
	}

	const probeQuery = `SELECT id FROM users WHERE id = 1`

	// 500x toggle SET vibedb.typed_results = on/off with a cached simple query
	// between every toggle. Previously each toggle leaked simpleCache's
	// retainedBytes permanently in s.statementBytes and never synced ShareConnections.
	for i := 0; i < 500; i++ {
		if i%2 == 0 {
			requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
		} else {
			requireWireOK(t, c.query(`SET vibedb.typed_results = off`))
		}
		if got := rowsOf(t, c.query(probeQuery)); len(got) != 1 {
			t.Fatalf("iter %d: rows = %d, want 1", i, len(got))
		}
	}

	// One final toggle clears simpleCache cleanly back to 0.
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
	stmtBytes, portalBytes, cacheLen, expectedShare := sessionAccounting()
	if stmtBytes != 0 || portalBytes != 0 || cacheLen != 0 {
		t.Fatalf("after 500 toggles + final clear: statementBytes=%d portalBytes=%d cacheLen=%d, want all 0",
			stmtBytes, portalBytes, cacheLen)
	}
	if used := ledger.Connections.Used(); used != expectedShare || used != SessionBaseBytes {
		t.Fatalf("ShareConnections.Used() after 500 toggles = %d, want %d (SessionBaseBytes)", used, SessionBaseBytes)
	}

	// Trigger FIFO simple-cache evictions (> simpleCacheMaxEntries = 16 distinct queries)
	// and verify exact accounting at every step.
	for i := 0; i < 24; i++ {
		q := fmt.Sprintf(`SELECT id FROM users WHERE id = %d`, i+1)
		requireWireOK(t, c.query(q))
	}
	stmtBytes, _, cacheLen, expectedShare = sessionAccounting()
	if cacheLen > simpleCacheMaxEntries {
		t.Fatalf("cacheLen = %d > max %d", cacheLen, simpleCacheMaxEntries)
	}
	if stmtBytes <= 0 {
		t.Fatalf("expected positive statementBytes with %d cached simple queries, got %d", cacheLen, stmtBytes)
	}
	if used := ledger.Connections.Used(); used != expectedShare {
		t.Fatalf("ShareConnections.Used() with active simpleCache = %d, want %d", used, expectedShare)
	}

	// Extended Parse must still succeed (not fail with 54000 or 53200).
	c.send(msgParse, parseMsg("after_toggles", `SELECT id FROM users WHERE id = $1`))
	c.send(msgSync, nil)
	parseMsgs := c.until(msgReadyForQuery)
	if has(parseMsgs, msgErrorResponse) {
		t.Fatalf("extended Parse after 500 toggles failed: %s", formatError(find(t, parseMsgs, msgErrorResponse).body))
	}

	// DISCARD ALL must return both statementBytes and ShareConnections back to baseline.
	requireWireOK(t, c.query(`DISCARD ALL`))
	stmtBytes, portalBytes, cacheLen, _ = sessionAccounting()
	if stmtBytes != 0 || portalBytes != 0 || cacheLen != 0 {
		t.Fatalf("after DISCARD ALL: statementBytes=%d portalBytes=%d cacheLen=%d, want 0", stmtBytes, portalBytes, cacheLen)
	}
	if used := ledger.Connections.Used(); used != SessionBaseBytes {
		t.Fatalf("ShareConnections.Used() after DISCARD ALL = %d, want %d", used, SessionBaseBytes)
	}

	c.terminate()
	srv.Close()
	if used := ledger.Connections.Used(); used != 0 {
		t.Fatalf("ShareConnections.Used() after server Close = %d, want 0", used)
	}
}

func TestSimpleCacheSkipsOversizedSQL(t *testing.T) {
	var b strings.Builder
	b.WriteString("INSERT INTO users (id, name) VALUES ")
	for i := range 250 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "('bulk-%04d','user-%04d-padding-text')", i, i)
	}
	bigSQL := b.String()
	if len(bigSQL) <= simpleCacheMaxSQLBytes {
		t.Fatalf("test SQL len = %d, want > %d", len(bigSQL), simpleCacheMaxSQLBytes)
	}

	if got, owns := simpleCacheInput(bigSQL); owns || got != bigSQL {
		t.Fatalf("simpleCacheInput owned oversized SQL: owns=%v", owns)
	}

	var s session
	if stored := s.storeSimple(bigSQL, &prepared{}); stored {
		t.Fatalf("storeSimple unexpectedly cached oversized SQL")
	}
	if s.simpleCacheLen() != 0 || len(s.simpleOrder) != 0 || s.statementBytes != 0 {
		t.Fatalf("oversized storeSimple mutated session cache: cache=%d order=%d bytes=%d",
			s.simpleCacheLen(), len(s.simpleOrder), s.statementBytes)
	}

	srv := newTestServer(t, Options{})
	c := dial(t, srv)
	c.startup(map[string]string{"user": "tester", "database": "app"})

	requireWireOK(t, c.query(`CREATE TABLE bulk_cache_probe (id STRING PRIMARY KEY, name STRING)`))
	requireWireOK(t, c.query(`DISCARD ALL`))
	var ins strings.Builder
	ins.WriteString("INSERT INTO bulk_cache_probe (id, name) VALUES ")
	for i := range 200 {
		if i > 0 {
			ins.WriteByte(',')
		}
		fmt.Fprintf(&ins, "('id-%04d','payload-value-%04d-extra')", i, i)
	}
	if ins.Len() <= simpleCacheMaxSQLBytes {
		t.Fatalf("insert SQL len = %d, want > %d", ins.Len(), simpleCacheMaxSQLBytes)
	}
	requireWireOK(t, c.query(ins.String()))

	srv.mu.Lock()
	var gotCache, gotBytes int
	var gotKeys []string
	srv.sessions.forEach(func(sess *session) bool {
		gotCache += sess.simpleCacheLen()
		gotBytes += sess.statementBytes
		if sess.simpleCache != nil {
			sess.simpleCache.Iterate(func(k []byte, _ *prepared) bool {
				gotKeys = append(gotKeys, string(k))
				return true
			})
		}
		return true
	})
	srv.mu.Unlock()
	c.terminate()
	srv.Close()
	if gotCache != 0 {
		t.Fatalf("simpleCache retained %d entries after oversized INSERT (keys=%q)", gotCache, gotKeys)
	}
	if gotBytes != 0 {
		t.Fatalf("statementBytes = %d after oversized INSERT, want 0", gotBytes)
	}
}

func BenchmarkSimpleCacheInputOversized(b *testing.B) {
	bigSQL := "INSERT INTO items (id, note) VALUES " + strings.Repeat("('k','0123456789abcdef'),", 260) + "('last','end')"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, owns := simpleCacheInput(bigSQL)
		if owns {
			b.Fatal("expected oversized SQL to bypass clone")
		}
	}
}
