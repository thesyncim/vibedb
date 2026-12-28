package shardservice

import (
	"context"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// TestShardStmtCacheReusesAndInvalidates pins the per-connection preparation
// cache contract directly: an identical request reuses the same lowered plan,
// preparations made under a transaction are never cached, a DDL publish
// retires the entry, and the cache stays bounded.
func TestShardStmtCacheReusesAndInvalidates(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)
	exec(t, conn, ownedRequest(ddlDocs))
	exec(t, conn, ownedRequest(
		`INSERT INTO docs (id, name, n) VALUES (?, ?, ?)`,
		StringParam("a"), StringParam("Ada"), NumberParam("7")))

	sess, err := srv.db.NewSession(context.Background())
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { _ = sess.Close() })
	c := &shardConn{server: srv, sess: sess}
	ctx := context.Background()

	const pointRead = `SELECT name FROM docs WHERE id = ?`
	first, _, release, err := c.prepareCached(ctx, pointRead, nil, false)
	if err != nil {
		t.Fatalf("prepareCached: %v", err)
	}
	release()
	second, _, release, err := c.prepareCached(ctx, pointRead, nil, false)
	if err != nil {
		t.Fatalf("prepareCached: %v", err)
	}
	release()
	if second != first {
		t.Fatalf("repeated prepare returned distinct statements, want cache reuse")
	}
	if got := len(c.stmtEntries); got != 1 {
		t.Fatalf("cache entries = %d, want 1", got)
	}

	// A preparation made under a transaction carries the layout the transaction
	// began with. It is reused while that layout governs execution, and the
	// DDL below retires it. A distinct text isolates this from the entry above.
	const txRead = `SELECT n FROM docs WHERE id = ?`
	if err := sess.Begin(ctx, sqldriver.TxOptions{
		ReadOnly: true, Isolation: sqldriver.IsolationRepeatableRead,
	}); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	txFirst, _, release, err := c.prepareCached(ctx, txRead, nil, false)
	if err != nil {
		t.Fatalf("prepareCached in transaction: %v", err)
	}
	release()
	if !txFirst.LayoutCurrent() {
		t.Fatalf("in-transaction prepare is not stamped with the transaction's layout")
	}
	txSecond, _, release, err := c.prepareCached(ctx, txRead, nil, false)
	if err != nil {
		t.Fatalf("prepareCached in transaction: %v", err)
	}
	release()
	if err := sess.Rollback(context.Background()); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if txSecond != txFirst {
		t.Fatalf("repeated in-transaction prepare returned distinct statements, want cache reuse")
	}
	if got := len(c.stmtEntries); got != 2 {
		t.Fatalf("cache entries after transaction = %d, want 2", got)
	}

	// Any DDL publish retires the entry: the next identical request must
	// lower a fresh plan instead of serving the pre-DDL one.
	exec(t, conn, ownedRequest(`CREATE TABLE retired (id STRING PRIMARY KEY)`))
	third, _, release, err := c.prepareCached(ctx, pointRead, nil, false)
	if err != nil {
		t.Fatalf("prepareCached after DDL: %v", err)
	}
	release()
	if third == first {
		t.Fatalf("post-DDL prepare reused the pre-DDL plan, want invalidation")
	}
	if txFirst.LayoutCurrent() {
		t.Fatalf("a plan prepared in a transaction before the DDL is still current")
	}
	if got := len(c.stmtEntries); got != 2 {
		t.Fatalf("cache entries after DDL = %d, want 2", got)
	}

	// Sixteen further distinct statements evict the oldest entry first.
	for i := range shardStmtCacheMax {
		stmt := fmt.Sprintf(`SELECT n FROM docs WHERE n > %d`, i)
		if _, _, release, err := c.prepareCached(ctx, stmt, nil, false); err != nil {
			t.Fatalf("prepareCached %q: %v", stmt, err)
		} else {
			release()
		}
	}
	if got := len(c.stmtEntries); got != shardStmtCacheMax {
		t.Fatalf("cache entries = %d, want bound %d", got, shardStmtCacheMax)
	}
	fourth, _, release, err := c.prepareCached(ctx, pointRead, nil, false)
	if err != nil {
		t.Fatalf("prepareCached after eviction: %v", err)
	}
	release()
	if fourth == third {
		t.Fatalf("evicted statement was still served, want FIFO eviction")
	}
}

// TestShardStmtCacheEndToEndInvalidation drives the cache through a real
// connection: repeated reads stay correct, a DROP is observed immediately
// (no stale plan serves the retired table), and recreating the table
// recovers without restarting the connection.
func TestShardStmtCacheEndToEndInvalidation(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)
	exec(t, conn, ownedRequest(ddlDocs))
	exec(t, conn, ownedRequest(
		`INSERT INTO docs (id, name, n) VALUES (?, ?, ?)`,
		StringParam("a"), StringParam("Ada"), NumberParam("7")))

	const pointRead = `SELECT n FROM docs WHERE id = ?`
	read := ownedRequest(pointRead, StringParam("a"))
	read.ExecutionMode = ExecutionReadOnly
	// Repeated reads exercise the cached preparation and its cached wire
	// columns; every response must carry the same column descriptor.
	for i := range 3 {
		got := exec(t, conn, read)
		if got.Rows.Len() != 1 || cellText(t, got, 0, 0) != "7" {
			t.Fatalf("point read rows = %+v, want one row with n = 7", got.Rows)
		}
		if len(got.Columns) != 1 || got.Columns[0].Name != "n" ||
			got.Columns[0].TypeOID != pgOIDJSON {
			t.Fatalf("point read %d columns = %+v, want one JSON n", i, got.Columns)
		}
	}

	exec(t, conn, ownedRequest(`DROP TABLE docs`))
	if got := roundTrip(t, conn, read); got.Kind != ResponseError {
		t.Fatalf("post-DROP read kind = %s, want Error", got.Kind)
	}

	exec(t, conn, ownedRequest(ddlDocs))
	exec(t, conn, ownedRequest(
		`INSERT INTO docs (id, name, n) VALUES (?, ?, ?)`,
		StringParam("a"), StringParam("Ada"), NumberParam("7")))
	got := exec(t, conn, read)
	if got.Rows.Len() != 1 || cellText(t, got, 0, 0) != "7" {
		t.Fatalf("post-recreate read rows = %+v, want one row with n = 7", got.Rows)
	}
}

func TestShardStmtCacheKeyZeroAlloc(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)
	exec(t, conn, ownedRequest(ddlDocs))

	sess, err := srv.db.NewSession(context.Background())
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { _ = sess.Close() })
	c := &shardConn{server: srv, sess: sess}
	ctx := context.Background()

	sqlBuf := []byte(`SELECT name FROM docs WHERE id = ? AND n > ?`)
	paramTypes := []sqldriver.ParamType{sqldriver.ParamTypeText, sqldriver.ParamTypeUnspecified}
	first, _, release, err := c.prepareCached(ctx, string(sqlBuf), paramTypes, false)
	if err != nil {
		t.Fatalf("prepareCached: %v", err)
	}
	release()

	// Verify prepareCached cache hit allocates 0 bytes for parameterized lookup
	// (including stack sigScratch staying on the stack, not escaping to heap).
	const sqlLit = `SELECT name FROM docs WHERE id = ? AND n > ?`
	allocs := alloctest.PerRun(1000, func() {
		prep, _, rel, prepErr := c.prepareCached(ctx, sqlLit, paramTypes, false)
		if prepErr != nil {
			t.Fatalf("prepareCached hit: %v", prepErr)
		}
		if prep != first {
			t.Fatal("expected cache hit")
		}
		rel()
	})
	if allocs != 0 {
		t.Fatalf("prepareCached cache hit: got %.2f allocs/run, want 0", allocs)
	}

	// Verify shardStmtCacheKey map probe also allocates 0 bytes.
	keyAllocs := alloctest.PerRun(1000, func() {
		var sigScratch [64]byte
		key, ok := shardStmtCacheKey(sqlLit, paramTypes, false, sigScratch[:0])
		if !ok {
			t.Fatal("expected cacheable key")
		}
		if idx := c.findStmtIndex(key); idx < 0 || c.stmtEntries[idx].stmt.prep != first {
			t.Fatal("expected cache hit")
		}
	})
	if keyAllocs != 0 {
		t.Fatalf("shardStmtCacheKey map probe: got %.2f allocs/run, want 0", keyAllocs)
	}

	// Verify storeStmt cloned key strings so mutating a caller's scratch does not corrupt the cache.
	var scratch [64]byte
	key, ok := shardStmtCacheKey(sqlLit, paramTypes, false, scratch[:0])
	if !ok {
		t.Fatal("expected cacheable key")
	}
	if c.findStmtIndex(key) < 0 {
		t.Fatal("expected cache hit before scratch mutation")
	}
	for i := range scratch {
		scratch[i] = 0xff
	}
	var freshScratch [64]byte
	key2, _ := shardStmtCacheKey(sqlLit, paramTypes, false, freshScratch[:0])
	if idx := c.findStmtIndex(key2); idx < 0 || c.stmtEntries[idx].stmt.prep != first {
		t.Fatal("cache entry corrupted after mutating caller scratch")
	}
}

func BenchmarkShardStmtCacheKeyLookup(b *testing.B) {
	paramTypes := []sqldriver.ParamType{sqldriver.ParamTypeText, sqldriver.ParamTypeUnspecified, sqldriver.ParamTypeBool}
	const sqlLit = `SELECT name FROM docs WHERE id = ? AND n > ? AND active = ?`
	var initScratch [64]byte
	initKey, _ := shardStmtCacheKey(sqlLit, paramTypes, false, initScratch[:0])
	cache := map[shardStmtKey]*cachedStmt{
		{sql: sqlLit, params: string([]byte(initKey.params)), partial: false}: {},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var sigScratch [64]byte
		key, ok := shardStmtCacheKey(sqlLit, paramTypes, false, sigScratch[:0])
		if !ok {
			b.Fatal("not cacheable")
		}
		if _, hit := cache[key]; !hit {
			b.Fatal("miss")
		}
	}
}
