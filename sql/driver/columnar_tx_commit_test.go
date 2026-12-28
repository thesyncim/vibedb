package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

func assertColumnarTableVCSB(t *testing.T, db *Database, tableName string, wantRows int) {
	t.Helper()
	db.connector.db.mu.RLock()
	tbl := db.connector.db.tables.get(tableName)
	if tbl == nil || tbl.collection == nil {
		db.connector.db.mu.RUnlock()
		t.Fatalf("table %q missing or not materialized", tableName)
	}
	if !tbl.isColumnar() || !tbl.collection.IsColumnar() {
		db.connector.db.mu.RUnlock()
		t.Fatalf("table %q isColumnar=(meta:%t, col:%t), want true/true",
			tableName, tbl.isColumnar(), tbl.collection.IsColumnar())
	}
	var snap durable.Snapshot
	err := tbl.collection.SnapshotInto(&snap)
	db.connector.db.mu.RUnlock()
	if err != nil {
		t.Fatalf("SnapshotInto(%s): %v", tableName, err)
	}
	defer snap.Close()

	var (
		rawSc    durable.ColumnarRawScanScratch
		blocks   int
		totalRow int
	)
	if err := snap.ScanColumnarRawStripesInto(&rawSc, func(v *durable.ColumnarRawBlockView) error {
		blocks++
		totalRow += v.Rows()
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarRawStripesInto(%s): %v", tableName, err)
	}
	if wantRows > 0 && blocks == 0 {
		t.Fatalf("table %q has 0 VCSB blocks, want > 0 for %d rows", tableName, wantRows)
	}
	if totalRow != wantRows {
		t.Fatalf("table %q VCSB rows=%d, want %d (blocks=%d)", tableName, totalRow, wantRows, blocks)
	}

	var batch columnbatch.Batch
	colRows := 0
	if err := snap.ScanColumnarInto(nil, &batch, func(b *columnbatch.Batch) error {
		colRows += b.Rows
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarInto(%s): %v", tableName, err)
	}
	if colRows != wantRows {
		t.Fatalf("table %q ScanColumnarInto rows=%d, want %d", tableName, colRows, wantRows)
	}
}

func TestMultiColumnarExplicitTxCommitPreservesVCSB(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "multi_col_tx.vdb")
	db, err := Open(dsn)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		t.Fatalf("NewSession: %v", err)
	}

	execSQLMust(t, ctx, sess, `CREATE TABLE a (id BIGINT PRIMARY KEY, v BIGINT NOT NULL, label TEXT NOT NULL) USING columnar`)
	execSQLMust(t, ctx, sess, `CREATE TABLE b (id BIGINT PRIMARY KEY, v BIGINT NOT NULL, label TEXT NOT NULL) USING columnar`)

	// Explicit BEGIN touching two empty USING columnar tables.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	execSQLMust(t, ctx, sess, `INSERT INTO a (id, v, label) VALUES (1, 10, 'a1'), (2, 20, 'a2')`)
	execSQLMust(t, ctx, sess, `INSERT INTO b (id, v, label) VALUES (101, 30, 'b1'), (102, 40, 'b2')`)
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit 1: %v", err)
	}
	assertColumnarTableVCSB(t, db, "a", 2)
	assertColumnarTableVCSB(t, db, "b", 2)

	// Second explicit BEGIN mixing INSERT, UPDATE, and DELETE across both columnar tables.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatalf("Begin 2: %v", err)
	}
	execSQLMust(t, ctx, sess, `UPDATE a SET v = 15 WHERE id = 1`)
	execSQLMust(t, ctx, sess, `DELETE FROM a WHERE id = 2`)
	execSQLMust(t, ctx, sess, `INSERT INTO a (id, v, label) VALUES (3, 35, 'a3')`)
	execSQLMust(t, ctx, sess, `INSERT INTO b (id, v, label) VALUES (103, 50, 'b3')`)
	execSQLMust(t, ctx, sess, `DELETE FROM b WHERE id = 101`)
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit 2: %v", err)
	}
	assertColumnarTableVCSB(t, db, "a", 2)
	assertColumnarTableVCSB(t, db, "b", 2)

	// Third explicit BEGIN: mid-statement constraint error on second table rolls back cleanly.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatalf("Begin 3: %v", err)
	}
	execSQLMust(t, ctx, sess, `INSERT INTO a (id, v, label) VALUES (4, 45, 'a4')`)
	if _, err := sess.Exec(ctx, `INSERT INTO b (id, v, label) VALUES (102, 99, 'dup')`); err == nil {
		t.Fatal("expected duplicate PK error on b")
	}
	if err := sess.Rollback(ctx); err != nil {
		t.Fatalf("Rollback 3: %v", err)
	}
	assertColumnarTableVCSB(t, db, "a", 2)
	assertColumnarTableVCSB(t, db, "b", 2)

	// Multi-partition columnar table explicit BEGIN across 3 child partitions.
	execSQLMust(t, ctx, sess, `CREATE TABLE events (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, val TEXT NOT NULL) USING columnar PARTITION BY RANGE (ts)`)
	execSQLMust(t, ctx, sess, `CREATE TABLE events_p0 PARTITION OF events FOR VALUES FROM (0) TO (100)`)
	execSQLMust(t, ctx, sess, `CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (100) TO (200)`)
	execSQLMust(t, ctx, sess, `CREATE TABLE events_p2 PARTITION OF events FOR VALUES FROM (200) TO (300)`)
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatalf("Begin 4: %v", err)
	}
	execSQLMust(t, ctx, sess, `INSERT INTO events (id, ts, val) VALUES (1, 10, 'p0'), (2, 110, 'p1'), (3, 210, 'p2')`)
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit 4: %v", err)
	}
	for _, p := range []string{"events_p0", "events_p1", "events_p2"} {
		assertColumnarTableVCSB(t, db, p, 1)
	}

	// Autocommit multi-partition columnar INSERT routes atomically through ApplyTableWrites
	// while preserving native VCSB layout; a duplicate PK on p2 rolls back p0 and p1.
	execSQLMust(t, ctx, sess, `INSERT INTO events (id, ts, val) VALUES (10, 15, 'ac_p0'), (11, 115, 'ac_p1'), (12, 215, 'ac_p2')`)
	for _, p := range []string{"events_p0", "events_p1", "events_p2"} {
		assertColumnarTableVCSB(t, db, p, 2)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO events (id, ts, val) VALUES (20, 20, 'fail_p0'), (21, 120, 'fail_p1'), (12, 220, 'dup_p2')`); err == nil {
		t.Fatal("expected duplicate PK error on events_p2")
	}
	for _, p := range []string{"events_p0", "events_p1", "events_p2"} {
		assertColumnarTableVCSB(t, db, p, 2)
	}

	// Mixed columnar + row explicit BEGIN commit preserves native VCSB on the columnar table.
	execSQLMust(t, ctx, sess, `CREATE TABLE row_audit (id BIGINT PRIMARY KEY, note TEXT NOT NULL)`)
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatalf("Begin mixed: %v", err)
	}
	execSQLMust(t, ctx, sess, `INSERT INTO a (id, v, label) VALUES (50, 500, 'mixed')`)
	execSQLMust(t, ctx, sess, `INSERT INTO row_audit (id, note) VALUES (50, 'logged')`)
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit mixed: %v", err)
	}
	assertColumnarTableVCSB(t, db, "a", 3)

	// Reopen and verify native VCSB layout persists.
	_ = sess.Close()
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := Open(dsn)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	assertColumnarTableVCSB(t, reopened, "a", 3)
	assertColumnarTableVCSB(t, reopened, "b", 2)
	for _, p := range []string{"events_p0", "events_p1", "events_p2"} {
		assertColumnarTableVCSB(t, reopened, p, 2)
	}

	// Also verify multi-columnar SEALed (wide VCSB) child partitions inside explicit BEGIN.
	rsess, err := reopened.NewSession(ctx)
	if err != nil {
		t.Fatalf("reopen NewSession: %v", err)
	}
	defer rsess.Close()
	execSQLMust(t, ctx, rsess, `ALTER TABLE events SEAL`)
	if err := rsess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatalf("Begin 5: %v", err)
	}
	execSQLMust(t, ctx, rsess, `INSERT INTO events (id, ts, val) VALUES (4, 20, 'p0b'), (5, 120, 'p1b')`)
	if err := rsess.Commit(ctx); err != nil {
		t.Fatalf("Commit 5 after SEAL: %v", err)
	}
	assertColumnarTableVCSB(t, reopened, "events_p0", 3)
	assertColumnarTableVCSB(t, reopened, "events_p1", 3)

	// Verify larger multi-columnar tx (>100 rows per table) inside explicit BEGIN.
	if err := rsess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatalf("Begin 6: %v", err)
	}
	for i := 0; i < 120; i++ {
		execSQLMust(t, ctx, rsess, fmt.Sprintf(`INSERT INTO a (id, v, label) VALUES (%d, %d, 'big_a_%d')`, 1000+i, i, i))
		execSQLMust(t, ctx, rsess, fmt.Sprintf(`INSERT INTO b (id, v, label) VALUES (%d, %d, 'big_b_%d')`, 1000+i, i, i))
	}
	if err := rsess.Commit(ctx); err != nil {
		t.Fatalf("Commit 6 large: %v", err)
	}
	assertColumnarTableVCSB(t, reopened, "a", 123)
	assertColumnarTableVCSB(t, reopened, "b", 122)
}
