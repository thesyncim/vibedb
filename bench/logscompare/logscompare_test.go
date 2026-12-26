package logscompare

import (
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/bench/pgcompare"
	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestLogsCompareParityShort(t *testing.T) {
	const rows = 24_000
	q := BuildQueries()
	cfg := Config{
		Rows:          rows,
		Iters:         2,
		Warmup:        1,
		WALSyncMethod: "fsync",
	}

	// Always verify VibeDB partitioned columnar against VibeDB standard row-store.
	vibeCol, err := runVibeDB(filepath.Join(t.TempDir(), "col"), cfg, q, "fsync")
	if err != nil {
		t.Fatalf("runVibeDB columnar: %v", err)
	}
	if vibeCol.PartitionCount != NumHours {
		t.Fatalf("partition count = %d, want %d", vibeCol.PartitionCount, NumHours)
	}
	if vibeCol.RowsAfterExpire != rows/2 {
		t.Fatalf("rows after expire = %d, want %d", vibeCol.RowsAfterExpire, rows/2)
	}
	if vibeCol.ExpireAfterTable >= vibeCol.ExpireBeforeTable {
		t.Fatalf("expected .vjc bytes reclaimed after expire: before=%d after=%d", vibeCol.ExpireBeforeTable, vibeCol.ExpireAfterTable)
	}
	if vibeCol.NeedleCount == 0 {
		t.Fatalf("expected non-zero needle hits in h10 for svc-07")
	}

	vibeRow := runVibeDBRowStore(t, rows, q)
	if diffs := CheckParity(vibeCol, vibeRow); len(diffs) > 0 {
		t.Fatalf("columnar vs row-store parity mismatch: %v", diffs)
	}

	// When PostgreSQL is available, also assert exact parity against live PG.
	if testing.Short() {
		if _, _, err := pgcompare.FindPostgresBinaries(); err != nil {
			t.Logf("postgres not available; verified VibeDB columnar vs row-store parity")
			return
		}
	}
	pgRes, pgVer, err := runPostgres(filepath.Join(t.TempDir(), "pg"), cfg, q, "fsync")
	if err != nil {
		t.Fatalf("runPostgres: %v", err)
	}
	t.Logf("verified parity against %s", pgVer)
	if diffs := CheckParity(vibeCol, pgRes); len(diffs) > 0 {
		t.Fatalf("columnar vs postgres parity mismatch: %v", diffs)
	}
}

func runVibeDBRowStore(t *testing.T, rows int, q Queries) EngineResult {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "row")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	db, err := sqldriver.Open(filepath.Join(dir, "catalog.db"))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := pgwire.NewServer(db, pgwire.Options{
		Auth:                pgwire.Trust(),
		Database:            "bench",
		DefaultTypedResults: true,
	})
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		_ = srv.Close()
		_ = ln.Close()
		_ = db.Close()
	}()

	c, err := dialPG(ln.Addr().String(), "postgres", "bench")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	if err := c.execSimple(VibeServicesRowDDL()); err != nil {
		t.Fatal(err)
	}
	if err := c.execSimple(VibeLogsRowDDL()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.copyFromBytes(`COPY services (name, tier, region) FROM STDIN WITH (FORMAT text)`, buildServicesCopyPayload(Services())); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := c.copyFromStream(`COPY logs (id, ts, service, host, level, trace_id, status, latency_ms, body) FROM STDIN WITH (FORMAT text)`, rows); err != nil {
		t.Fatal(err)
	}

	var res EngineResult
	cfg := Config{Warmup: 0, Iters: 1}
	if err := runQuerySuite(c, cfg, q, &res); err != nil {
		t.Fatal(err)
	}
	if err := c.execSimple(q.ExpirePGDel); err != nil {
		t.Fatal(err)
	}
	cnt, err := c.queryInt64(`SELECT COUNT(*) FROM logs`)
	if err != nil {
		t.Fatal(err)
	}
	res.RowsAfterExpire = cnt
	return res
}
