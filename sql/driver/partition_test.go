package driver_test

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func openPartitionTestDB(t *testing.T, dsn string) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func dirTotalBytes(t *testing.T, dir string) int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		t.Fatalf("readdir %s: %v", dir, err)
	}
	var total int64
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			continue
		}
		if !info.IsDir() {
			total += info.Size()
		}
	}
	return total
}

func queryExplain(t *testing.T, db *stdsql.DB, q string, args ...any) string {
	t.Helper()
	var plan string
	if err := db.QueryRow("EXPLAIN "+q, args...).Scan(&plan); err != nil {
		t.Fatalf("EXPLAIN %s: %v", q, err)
	}
	return plan
}

func TestPartition100PruningAndExpireTTL(t *testing.T) {
	dir := t.TempDir()
	dsn := filepath.Join(dir, "part.vdb")
	db := openPartitionTestDB(t, dsn)
	ctx := context.Background()

	// Create partitioned parent with 100 integer-epoch partitions.
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE events (
			id BIGINT PRIMARY KEY,
			ts BIGINT NOT NULL,
			svc TEXT,
			payload TEXT
		) PARTITION BY RANGE (ts) WITH (retention = '7d', partition_interval = '100', cluster_by = 'svc,ts', skip_columns = 'ts,svc,payload')
	`); err != nil {
		t.Fatalf("create parent: %v", err)
	}

	const numParts = 100
	for i := 0; i < numParts; i++ {
		lo := i * 100
		hi := (i + 1) * 100
		stmt := fmt.Sprintf("CREATE TABLE events_p%03d PARTITION OF events FOR VALUES FROM (%d) TO (%d)", i, lo, hi)
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("create partition %d: %v", i, err)
		}
	}

	// Insert rows routed across all 100 partitions.
	bigPayload := strings.Repeat("x", 200)
	for i := 0; i < numParts; i++ {
		ts := i*100 + 50
		if _, err := db.ExecContext(ctx,
			"INSERT INTO events (id, ts, svc, payload) VALUES (?, ?, ?, ?), (?, ?, ?, ?)",
			i*2, ts, fmt.Sprintf("svc-%d", i%5), bigPayload,
			i*2+1, ts+10, fmt.Sprintf("svc-%d", i%5), bigPayload,
		); err != nil {
			t.Fatalf("insert partition %d: %v", i, err)
		}
	}

	// (a) Verify O(log P) pruning on 100 partitions: equality prunes 99/100!
	planEq := queryExplain(t, db, "SELECT id, ts FROM events WHERE ts = 4250")
	if !strings.Contains(planEq, "Partitions Pruned: 99/100") {
		t.Fatalf("expected 99/100 pruned for equality, got:\n%s", planEq)
	}
	planRange := queryExplain(t, db, "SELECT id FROM events WHERE ts >= 4200 AND ts < 4300")
	if !strings.Contains(planRange, "Partitions Pruned: 99/100") {
		t.Fatalf("expected 99/100 pruned for single-bucket range, got:\n%s", planRange)
	}
	planBetween := queryExplain(t, db, "SELECT id FROM events WHERE ts BETWEEN 1000 AND 1299")
	if !strings.Contains(planBetween, "Partitions Pruned: 97/100") {
		t.Fatalf("expected 97/100 pruned for 3-bucket BETWEEN, got:\n%s", planBetween)
	}
	planIn := queryExplain(t, db, "SELECT id FROM events WHERE ts IN (50, 9950)")
	if !strings.Contains(planIn, "Partitions Pruned: 98/100") {
		t.Fatalf("expected 98/100 pruned for 2-point IN, got:\n%s", planIn)
	}
	planEmpty := queryExplain(t, db, "SELECT id FROM events WHERE ts > 500 AND ts < 400")
	if !strings.Contains(planEmpty, "Partitions Pruned: 100/100") {
		t.Fatalf("expected 100/100 pruned for contradictory predicate, got:\n%s", planEmpty)
	}

	// Verify multi-partition SELECT, COUNT(*), GROUP BY, ORDER BY, LIMIT, OFFSET.
	var total int64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&total); err != nil {
		t.Fatalf("count all: %v", err)
	}
	if total != 200 {
		t.Fatalf("count all = %d, want 200", total)
	}
	var rangeCount int64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE ts >= 1000 AND ts < 1500").Scan(&rangeCount); err != nil {
		t.Fatalf("count range: %v", err)
	}
	if rangeCount != 10 {
		t.Fatalf("count range = %d, want 10", rangeCount)
	}
	rows, err := db.QueryContext(ctx, "SELECT id, ts FROM events WHERE ts BETWEEN 2000 AND 2499 ORDER BY id LIMIT 4 OFFSET 2")
	if err != nil {
		t.Fatalf("select order/limit/offset: %v", err)
	}
	var gotIDs []int64
	for rows.Next() {
		var id, ts int64
		if err := rows.Scan(&id, &ts); err != nil {
			t.Fatalf("scan: %v", err)
		}
		gotIDs = append(gotIDs, id)
	}
	_ = rows.Close()
	if len(gotIDs) != 4 || gotIDs[0] != 42 || gotIDs[3] != 45 {
		t.Fatalf("unexpected ORDER/LIMIT/OFFSET ids: %v", gotIDs)
	}

	// GROUP BY across multiple partitions.
	gRows, err := db.QueryContext(ctx, "SELECT svc, COUNT(*) FROM events WHERE ts < 1000 GROUP BY svc ORDER BY svc")
	if err != nil {
		t.Fatalf("group by: %v", err)
	}
	gCount := 0
	for gRows.Next() {
		var svc string
		var cnt int64
		if err := gRows.Scan(&svc, &cnt); err != nil {
			t.Fatalf("scan group: %v", err)
		}
		if cnt != 4 {
			t.Fatalf("group %s count = %d, want 4", svc, cnt)
		}
		gCount++
	}
	_ = gRows.Close()
	if gCount != 5 {
		t.Fatalf("group count = %d, want 5", gCount)
	}

	// Verify UPDATE & DELETE routed to pruned partitions.
	if res, err := db.ExecContext(ctx, "UPDATE events SET svc = 'updated' WHERE ts = 4250"); err != nil {
		t.Fatalf("update: %v", err)
	} else if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("update affected = %d, want 1", n)
	}
	var gotSvc string
	if err := db.QueryRowContext(ctx, "SELECT svc FROM events WHERE ts = 4250").Scan(&gotSvc); err != nil {
		t.Fatalf("verify update: %v", err)
	}
	if gotSvc != "updated" {
		t.Fatalf("got svc = %q, want updated", gotSvc)
	}
	if res, err := db.ExecContext(ctx, "DELETE FROM events WHERE ts >= 9800"); err != nil {
		t.Fatalf("delete: %v", err)
	} else if n, _ := res.RowsAffected(); n != 4 {
		t.Fatalf("delete affected = %d, want 4", n)
	}

	// (c) Verify persistence across close & reopen.
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	db = openPartitionTestDB(t, dsn)
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&total); err != nil {
		t.Fatalf("count after reopen: %v", err)
	}
	if total != 196 {
		t.Fatalf("count after reopen = %d, want 196", total)
	}

	// (b) EXPIRE PARTITIONS drops 50 partitions fast and physically reclaims disk space!
	tablesDir := dsn + ".tables"
	sizeBefore := dirTotalBytes(t, tablesDir)
	start := time.Now()
	expRes, err := db.ExecContext(ctx, "ALTER TABLE events EXPIRE PARTITIONS BEFORE 5000")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("expire partitions: %v", err)
	}
	dropped, _ := expRes.RowsAffected()
	if dropped != 50 {
		t.Fatalf("expired partitions = %d, want 50", dropped)
	}
	sizeAfter := dirTotalBytes(t, tablesDir)
	t.Logf("EXPIRE PARTITIONS dropped %d partitions in %v; dir bytes %d -> %d (reclaimed %d bytes)",
		dropped, elapsed, sizeBefore, sizeAfter, sizeBefore-sizeAfter)
	if sizeAfter >= sizeBefore {
		t.Fatalf("expected physical disk reclamation: before=%d after=%d", sizeBefore, sizeAfter)
	}

	// Confirm remaining row count (50..99 minus 2 deleted pairs in 98..99 = 96 rows).
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&total); err != nil {
		t.Fatalf("count after expire: %v", err)
	}
	if total != 96 {
		t.Fatalf("count after expire = %d, want 96", total)
	}
	// Confirm expired partition table no longer exists.
	if _, err := db.QueryContext(ctx, "SELECT * FROM events_p000"); err == nil {
		t.Fatal("expected expired child table events_p000 to be dropped")
	}

	// SEAL hook runs cleanly.
	if _, err := db.ExecContext(ctx, "ALTER TABLE events SEAL"); err != nil {
		t.Fatalf("seal: %v", err)
	}
}

func TestPartitionAutoCreateAndTimestamps(t *testing.T) {
	dir := t.TempDir()
	dsn := filepath.Join(dir, "ts_part.vdb")
	db := openPartitionTestDB(t, dsn)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE logs (
			id BIGINT PRIMARY KEY,
			ts TIMESTAMPTZ NOT NULL,
			msg TEXT
		) PARTITION BY RANGE (ts) WITH (retention = '7d', partition_interval = '1d')
	`); err != nil {
		t.Fatalf("create logs: %v", err)
	}

	// Multi-row INSERT spanning 3 distinct UTC days auto-creates 3 child partitions synchronously.
	t1 := "2026-01-10T01:00:00Z"
	t2 := "2026-01-11T12:30:00Z"
	t3 := "2026-01-12T23:59:59Z"
	if _, err := db.ExecContext(ctx,
		"INSERT INTO logs (id, ts, msg) VALUES (1, ?, 'a'), (2, ?, 'b'), (3, ?, 'c')",
		t1, t2, t3,
	); err != nil {
		t.Fatalf("insert auto-partitioned rows: %v", err)
	}

	// Pruning works on timestamp keys!
	plan := queryExplain(t, db, "SELECT id, msg FROM logs WHERE ts >= '2026-01-11T00:00:00Z' AND ts < '2026-01-12T00:00:00Z'")
	if !strings.Contains(plan, "Partitions Pruned: 2/3") {
		t.Fatalf("expected 2/3 pruned for timestamp range, got:\n%s", plan)
	}

	// Verify exact row returned.
	var id int64
	var msg string
	if err := db.QueryRowContext(ctx, "SELECT id, msg FROM logs WHERE ts >= '2026-01-11T00:00:00Z' AND ts < '2026-01-12T00:00:00Z'").Scan(&id, &msg); err != nil {
		t.Fatalf("select middle day: %v", err)
	}
	if id != 2 || msg != "b" {
		t.Fatalf("got (%d, %q), want (2, \"b\")", id, msg)
	}

	// Expire before 2026-01-12T00:00:00Z drops days 10 and 11, keeps day 12.
	res, err := db.ExecContext(ctx, "ALTER TABLE logs EXPIRE PARTITIONS BEFORE '2026-01-12T00:00:00Z'")
	if err != nil {
		t.Fatalf("expire timestamp partitions: %v", err)
	}
	if dropped, _ := res.RowsAffected(); dropped != 2 {
		t.Fatalf("dropped = %d, want 2", dropped)
	}
	var cnt int64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM logs").Scan(&cnt); err != nil {
		t.Fatalf("count remaining: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("remaining count = %d, want 1", cnt)
	}

	// Reopen and confirm state survives.
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	db = openPartitionTestDB(t, dsn)
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM logs").Scan(&cnt); err != nil {
		t.Fatalf("count after reopen: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("remaining count after reopen = %d, want 1", cnt)
	}
}

func TestPartitionBoundsOverlapAttachDetachAndDrop(t *testing.T) {
	dir := t.TempDir()
	dsn := filepath.Join(dir, "bounds.vdb")
	db := openPartitionTestDB(t, dsn)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE metrics (
			id BIGINT PRIMARY KEY,
			ts BIGINT NOT NULL,
			val BIGINT
		) PARTITION BY RANGE (ts)
	`); err != nil {
		t.Fatalf("create parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE metrics_p1 PARTITION OF metrics FOR VALUES FROM (100) TO (200)`); err != nil {
		t.Fatalf("create p1: %v", err)
	}
	// Overlapping range must fail closed.
	if _, err := db.ExecContext(ctx, `CREATE TABLE metrics_bad PARTITION OF metrics FOR VALUES FROM (150) TO (250)`); err == nil {
		t.Fatal("expected overlap error")
	}
	// Default partition catches unmatched keys.
	if _, err := db.ExecContext(ctx, `CREATE TABLE metrics_def PARTITION OF metrics FOR VALUES DEFAULT`); err != nil {
		t.Fatalf("create default: %v", err)
	}

	// Direct insert into child outside its bound fails closed.
	if _, err := db.ExecContext(ctx, `INSERT INTO metrics_p1 (id, ts, val) VALUES (1, 250, 99)`); err == nil {
		t.Fatal("expected bound violation on direct child insert")
	}
	// Direct insert into child inside its bound succeeds.
	if _, err := db.ExecContext(ctx, `INSERT INTO metrics_p1 (id, ts, val) VALUES (1, 150, 42)`); err != nil {
		t.Fatalf("valid direct child insert failed: %v", err)
	}
	// Direct insert into default partition matching named sibling fails closed.
	if _, err := db.ExecContext(ctx, `INSERT INTO metrics_def (id, ts, val) VALUES (2, 160, 1)`); err == nil {
		t.Fatal("expected default partition bound violation")
	}
	// Routed insert for unmatched key goes to default partition.
	if _, err := db.ExecContext(ctx, `INSERT INTO metrics (id, ts, val) VALUES (2, 999, 7)`); err != nil {
		t.Fatalf("insert into default via parent failed: %v", err)
	}

	// DETACH preserves child table data.
	if _, err := db.ExecContext(ctx, `ALTER TABLE metrics DETACH PARTITION metrics_p1`); err != nil {
		t.Fatalf("detach: %v", err)
	}
	var val int64
	if err := db.QueryRowContext(ctx, `SELECT val FROM metrics_p1 WHERE id = 1`).Scan(&val); err != nil || val != 42 {
		t.Fatalf("detached child query got val=%d err=%v, want 42", val, err)
	}

	// ATTACH back.
	if _, err := db.ExecContext(ctx, `ALTER TABLE metrics ATTACH PARTITION metrics_p1 FOR VALUES FROM (100) TO (200)`); err != nil {
		t.Fatalf("re-attach: %v", err)
	}
	var total int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM metrics`).Scan(&total); err != nil || total != 2 {
		t.Fatalf("parent count after re-attach = %d err=%v, want 2", total, err)
	}

	// DROP TABLE parent without CASCADE must fail while children attached.
	if _, err := db.ExecContext(ctx, `DROP TABLE metrics`); err == nil {
		t.Fatal("expected DROP TABLE parent without CASCADE to fail")
	}
	// DROP TABLE child atomically detaches from parent.
	if _, err := db.ExecContext(ctx, `DROP TABLE metrics_p1`); err != nil {
		t.Fatalf("drop child: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM metrics`).Scan(&total); err != nil || total != 1 {
		t.Fatalf("parent count after child drop = %d err=%v, want 1", total, err)
	}
	// DROP TABLE parent CASCADE drops remaining default child too.
	if _, err := db.ExecContext(ctx, `DROP TABLE metrics CASCADE`); err != nil {
		t.Fatalf("drop parent cascade: %v", err)
	}
	if _, err := db.QueryContext(ctx, `SELECT * FROM metrics_def`); err == nil {
		t.Fatal("expected metrics_def to be dropped by CASCADE")
	}
}

func TestRetentionRetentionNoBeforeOption(t *testing.T) {
	dir := t.TempDir()
	dsn := filepath.Join(dir, "ret.vdb")
	db := openPartitionTestDB(t, dsn)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE audit (
			id BIGINT PRIMARY KEY,
			ts TIMESTAMPTZ NOT NULL
		) PARTITION BY RANGE (ts) WITH (retention = '7d')
	`); err != nil {
		t.Fatalf("create audit: %v", err)
	}
	now := time.Now().UTC()
	oldStart := now.Add(-30 * 24 * time.Hour).Format(time.RFC3339)
	oldEnd := now.Add(-20 * 24 * time.Hour).Format(time.RFC3339)
	newStart := now.Add(-1 * time.Hour).Format(time.RFC3339)
	newEnd := now.Add(24 * time.Hour).Format(time.RFC3339)

	if _, err := db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE audit_old PARTITION OF audit FOR VALUES FROM ('%s') TO ('%s')", oldStart, oldEnd)); err != nil {
		t.Fatalf("create audit_old: %v", err)
	}
	if _, err := db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE audit_new PARTITION OF audit FOR VALUES FROM ('%s') TO ('%s')", newStart, newEnd)); err != nil {
		t.Fatalf("create audit_new: %v", err)
	}

	// EXPIRE PARTITIONS without BEFORE uses now() - retention (7d).
	res, err := db.ExecContext(ctx, `ALTER TABLE audit EXPIRE PARTITIONS`)
	if err != nil {
		t.Fatalf("expire default retention: %v", err)
	}
	if dropped, _ := res.RowsAffected(); dropped != 1 {
		t.Fatalf("dropped = %d, want 1", dropped)
	}
	if _, err := db.QueryContext(ctx, `SELECT * FROM audit_old`); err == nil {
		t.Fatal("expected audit_old to be dropped")
	}
	if _, err := db.QueryContext(ctx, `SELECT * FROM audit_new`); err != nil {
		t.Fatalf("expected audit_new to remain: %v", err)
	}
}

func TestClusterDDLAcceptsPartitionStatements(t *testing.T) {
	accepted := []string{
		`CREATE TABLE events (id BIGINT PRIMARY KEY, ts TIMESTAMPTZ NOT NULL, body TEXT) USING columnar PARTITION BY RANGE (ts) WITH (retention = '7d', partition_interval = '1d', cluster_by = 'ts', skip_columns = 'ts,body')`,
		`CREATE TABLE events_p0 PARTITION OF events FOR VALUES FROM ('2026-01-01T00:00:00Z') TO ('2026-01-02T00:00:00Z')`,
		`ALTER TABLE events EXPIRE PARTITIONS BEFORE '2026-01-02T00:00:00Z'`,
		`ALTER TABLE events SEAL`,
	}
	for _, s := range accepted {
		parsed, err := sql.ParseStatement(s)
		if err != nil {
			t.Fatalf("parse %q: %v", s, err)
		}
		if err := driver.ValidateClusterSchemaStatement(s, parsed, driver.ClusterSchemaOnline); err != nil {
			t.Fatalf("ValidateClusterSchemaStatement(%q) failed: %v", s, err)
		}
	}
	refused := []string{
		`ALTER TABLE events ATTACH PARTITION events_p1 FOR VALUES FROM ('2026-01-02T00:00:00Z') TO ('2026-01-03T00:00:00Z')`,
		`ALTER TABLE events DETACH PARTITION events_p1`,
	}
	for _, s := range refused {
		parsed, err := sql.ParseStatement(s)
		if err != nil {
			t.Fatalf("parse %q: %v", s, err)
		}
		err = driver.ValidateClusterSchemaStatement(s, parsed, driver.ClusterSchemaOnline)
		if err == nil || !strings.Contains(err.Error(), "ATTACH/DETACH PARTITION is not supported") {
			t.Fatalf("ValidateClusterSchemaStatement(%q) = %v, want unsupported error", s, err)
		}
	}
}
