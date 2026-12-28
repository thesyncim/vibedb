package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func openPartitionBugDB(t *testing.T, name string) (*Database, string) {
	t.Helper()
	dsn := filepath.Join(t.TempDir(), name)
	db, err := Open(dsn)
	if err != nil {
		t.Fatalf("Open(%s): %v", dsn, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, dsn
}

func parentStorageRowCount(t *testing.T, db *Database, tableName string) uint64 {
	t.Helper()
	db.connector.db.mu.RLock()
	tbl := db.connector.db.tables.get(tableName)
	var colLen uint64
	if tbl != nil && tbl.collection != nil {
		colLen = tbl.collection.Len()
	}
	db.connector.db.mu.RUnlock()
	return colLen
}

func queryPartInt64(t *testing.T, ctx context.Context, sess *Session, q string, args ...any) int64 {
	t.Helper()
	cur, err := sess.Query(ctx, q, args...)
	if err != nil {
		t.Fatalf("Query(%s): %v", q, err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatalf("Query(%s): expected 1 row, got 0", q)
	}
	cell := cur.Cell(0)
	v, ok := cell.Int64()
	if !ok {
		t.Fatalf("Query(%s): non-int64 cell %+v", q, cell)
	}
	return v
}

func queryPartString(t *testing.T, ctx context.Context, sess *Session, q string, args ...any) string {
	t.Helper()
	cur, err := sess.Query(ctx, q, args...)
	if err != nil {
		t.Fatalf("Query(%s): %v", q, err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatalf("Query(%s): expected 1 row, got 0", q)
	}
	if s, ok := cur.Cell(0).Text(); ok {
		return s
	}
	return cur.Cell(0).String()
}

func TestExpirePartitionsRejectsDefaultCutoffOnIntegerKey(t *testing.T) {
	db, _ := openPartitionBugDB(t, "expire_int.vdb")
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	// Integer partition key representing epoch seconds (1e9 scale, far below UnixNano 1.8e18).
	execSQLMust(t, ctx, sess, `
		CREATE TABLE events (
			id BIGINT PRIMARY KEY,
			ts BIGINT NOT NULL,
			val TEXT
		) PARTITION BY RANGE (ts) WITH (retention = '7d')
	`)
	execSQLMust(t, ctx, sess, `CREATE TABLE events_p0 PARTITION OF events FOR VALUES FROM (1000) TO (2000)`)
	execSQLMust(t, ctx, sess, `CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (2000) TO (3000)`)
	execSQLMust(t, ctx, sess, `INSERT INTO events (id, ts, val) VALUES (1, 1500, 'a'), (2, 2500, 'b')`)

	// Default cutoff without BEFORE must be rejected so active partitions are never dropped.
	if _, err := sess.Exec(ctx, `ALTER TABLE events EXPIRE PARTITIONS`); err == nil {
		t.Fatal("expected EXPIRE PARTITIONS without BEFORE on BIGINT key to fail")
	} else if !strings.Contains(err.Error(), "temporal") {
		t.Fatalf("expected temporal key error message, got: %v", err)
	}

	// BEFORE NOW() / NOW()-... must also be rejected on non-temporal integer keys.
	for _, stmt := range []string{
		`ALTER TABLE events EXPIRE PARTITIONS BEFORE 'NOW()'`,
		`ALTER TABLE events EXPIRE PARTITIONS BEFORE 'NOW()-1d'`,
		`ALTER TABLE events EXPIRE PARTITIONS BEFORE 'NOW()+1d'`,
	} {
		if _, err := sess.Exec(ctx, stmt); err == nil {
			t.Fatalf("expected %q on BIGINT key to fail", stmt)
		}
	}

	// Verify ZERO partitions or rows were dropped.
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 2 {
		t.Fatalf("count after rejected expire = %d, want 2", got)
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p0`); got != 1 {
		t.Fatalf("events_p0 count = %d, want 1", got)
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p1`); got != 1 {
		t.Fatalf("events_p1 count = %d, want 1", got)
	}

	// Explicit integer cutoff works accurately and drops only p0.
	res, err := sess.Exec(ctx, `ALTER TABLE events EXPIRE PARTITIONS BEFORE 2000`)
	if err != nil {
		t.Fatalf("explicit expire failed: %v", err)
	}
	if res.RowsAffected != 1 {
		t.Fatalf("dropped = %d, want 1", res.RowsAffected)
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 1 {
		t.Fatalf("count after explicit expire = %d, want 1", got)
	}
	if _, err := sess.Query(ctx, `SELECT * FROM events_p0`); err == nil {
		t.Fatal("expected events_p0 to be dropped")
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p1`); got != 1 {
		t.Fatalf("events_p1 count after explicit expire = %d, want 1", got)
	}

	// Temporal key with retention continues to work accurately without BEFORE.
	execSQLMust(t, ctx, sess, `
		CREATE TABLE audit (
			id BIGINT PRIMARY KEY,
			ts TIMESTAMPTZ NOT NULL
		) PARTITION BY RANGE (ts) WITH (retention = '7d')
	`)
	now := time.Now().UTC()
	oldStart := now.Add(-30 * 24 * time.Hour).Format(time.RFC3339)
	oldEnd := now.Add(-20 * 24 * time.Hour).Format(time.RFC3339)
	newStart := now.Add(-1 * time.Hour).Format(time.RFC3339)
	newEnd := now.Add(24 * time.Hour).Format(time.RFC3339)
	execSQLMust(t, ctx, sess, fmt.Sprintf("CREATE TABLE audit_old PARTITION OF audit FOR VALUES FROM ('%s') TO ('%s')", oldStart, oldEnd))
	execSQLMust(t, ctx, sess, fmt.Sprintf("CREATE TABLE audit_new PARTITION OF audit FOR VALUES FROM ('%s') TO ('%s')", newStart, newEnd))
	execSQLMust(t, ctx, sess, fmt.Sprintf("INSERT INTO audit (id, ts) VALUES (1, '%s'), (2, '%s')", now.Add(-25*24*time.Hour).Format(time.RFC3339), now.Format(time.RFC3339)))

	res, err = sess.Exec(ctx, `ALTER TABLE audit EXPIRE PARTITIONS`)
	if err != nil {
		t.Fatalf("temporal expire without BEFORE failed: %v", err)
	}
	if res.RowsAffected != 1 {
		t.Fatalf("temporal dropped = %d, want 1", res.RowsAffected)
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM audit`); got != 1 {
		t.Fatalf("audit count after expire = %d, want 1", got)
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM audit_new`); got != 1 {
		t.Fatalf("audit_new count = %d, want 1", got)
	}
}

func TestPartitionedExplicitTxRoutingVisibilityAndRollback(t *testing.T) {
	for _, access := range []string{"", "USING columnar"} {
		name := "row"
		if access != "" {
			name = "columnar"
		}
		t.Run(name, func(t *testing.T) {
			db, dsn := openPartitionBugDB(t, "tx_part_"+name+".vdb")
			ctx := context.Background()
			sess, err := db.NewSession(ctx)
			if err != nil {
				t.Fatalf("NewSession: %v", err)
			}
			defer sess.Close()

			execSQLMust(t, ctx, sess, fmt.Sprintf(`
				CREATE TABLE events (
					id BIGINT PRIMARY KEY,
					ts BIGINT NOT NULL,
					val TEXT NOT NULL
				) %s PARTITION BY RANGE (ts)
			`, access))
			execSQLMust(t, ctx, sess, `CREATE TABLE events_p0 PARTITION OF events FOR VALUES FROM (0) TO (100)`)
			execSQLMust(t, ctx, sess, `CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (100) TO (200)`)
			execSQLMust(t, ctx, sess, `CREATE TABLE events_p2 PARTITION OF events FOR VALUES FROM (200) TO (300)`)

			// 1. Explicit BEGIN -> INSERT -> SELECT -> UPDATE -> DELETE -> ROLLBACK.
			if err := sess.Begin(ctx, TxOptions{}); err != nil {
				t.Fatalf("Begin rollback tx: %v", err)
			}
			execSQLMust(t, ctx, sess, `INSERT INTO events (id, ts, val) VALUES (1, 10, 'r0'), (2, 110, 'r1'), (3, 210, 'r2')`)

			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 3 {
				t.Fatalf("parent count in tx after INSERT = %d, want 3", got)
			}
			for _, part := range []string{"events_p0", "events_p1", "events_p2"} {
				if got := queryPartInt64(t, ctx, sess, "SELECT COUNT(*) FROM "+part); got != 1 {
					t.Fatalf("%s count in tx after INSERT = %d, want 1", part, got)
				}
			}

			// Direct child INSERT violating bounds inside BEGIN must fail cleanly.
			// Use a savepoint so the test can continue checking UPDATE/DELETE in the same tx.
			if err := sess.Savepoint(ctx, "child_bound_chk"); err != nil {
				t.Fatalf("Savepoint: %v", err)
			}
			if _, err := sess.Exec(ctx, `INSERT INTO events_p0 (id, ts, val) VALUES (99, 250, 'bad')`); err == nil {
				t.Fatal("expected child partition bound violation inside BEGIN")
			}
			if err := sess.RollbackTo(ctx, "child_bound_chk"); err != nil {
				t.Fatalf("RollbackTo: %v", err)
			}
			if err := sess.ReleaseSavepoint(ctx, "child_bound_chk"); err != nil {
				t.Fatalf("ReleaseSavepoint: %v", err)
			}

			execSQLMust(t, ctx, sess, `UPDATE events SET val = 'updated' WHERE ts >= 100`)
			if got := queryPartString(t, ctx, sess, `SELECT val FROM events WHERE id = 2`); got != "updated" {
				t.Fatalf("parent val after UPDATE in tx = %q, want updated", got)
			}
			if got := queryPartString(t, ctx, sess, `SELECT val FROM events_p1 WHERE id = 2`); got != "updated" {
				t.Fatalf("child p1 val after UPDATE in tx = %q, want updated", got)
			}
			if got := queryPartString(t, ctx, sess, `SELECT val FROM events_p0 WHERE id = 1`); got != "r0" {
				t.Fatalf("child p0 val unexpectedly modified = %q, want r0", got)
			}

			execSQLMust(t, ctx, sess, `DELETE FROM events WHERE ts >= 200`)
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 2 {
				t.Fatalf("parent count in tx after DELETE = %d, want 2", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p2`); got != 0 {
				t.Fatalf("child p2 count in tx after DELETE = %d, want 0", got)
			}

			if err := sess.Rollback(ctx); err != nil {
				t.Fatalf("Rollback: %v", err)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 0 {
				t.Fatalf("parent count after ROLLBACK = %d, want 0", got)
			}
			if got := parentStorageRowCount(t, db, "events"); got != 0 {
				t.Fatalf("parent storage has %d hidden rows after ROLLBACK", got)
			}

			// 2. Explicit BEGIN -> INSERT -> UPDATE -> DELETE -> COMMIT.
			if err := sess.Begin(ctx, TxOptions{}); err != nil {
				t.Fatalf("Begin commit tx: %v", err)
			}
			execSQLMust(t, ctx, sess, `INSERT INTO events (id, ts, val) VALUES (1, 10, 'r0'), (2, 110, 'r1'), (3, 210, 'r2')`)
			execSQLMust(t, ctx, sess, `UPDATE events SET val = 'committed_u1' WHERE ts = 110`)
			execSQLMust(t, ctx, sess, `DELETE FROM events WHERE ts = 210`)
			if err := sess.Commit(ctx); err != nil {
				t.Fatalf("Commit: %v", err)
			}

			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 2 {
				t.Fatalf("parent count after COMMIT = %d, want 2", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p0`); got != 1 {
				t.Fatalf("events_p0 count after COMMIT = %d, want 1", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p1`); got != 1 {
				t.Fatalf("events_p1 count after COMMIT = %d, want 1", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p2`); got != 0 {
				t.Fatalf("events_p2 count after COMMIT = %d, want 0", got)
			}
			if got := queryPartString(t, ctx, sess, `SELECT val FROM events_p1 WHERE id = 2`); got != "committed_u1" {
				t.Fatalf("events_p1 val after COMMIT = %q, want committed_u1", got)
			}
			if got := parentStorageRowCount(t, db, "events"); got != 0 {
				t.Fatalf("parent storage has %d hidden rows after COMMIT", got)
			}

			// 3. Verify persistence across close & reopen.
			_ = sess.Close()
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			reopened, err := Open(dsn)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer reopened.Close()
			rsess, err := reopened.NewSession(ctx)
			if err != nil {
				t.Fatalf("reopen NewSession: %v", err)
			}
			defer rsess.Close()
			if got := queryPartInt64(t, ctx, rsess, `SELECT COUNT(*) FROM events`); got != 2 {
				t.Fatalf("parent count after reopen = %d, want 2", got)
			}
			if got := parentStorageRowCount(t, reopened, "events"); got != 0 {
				t.Fatalf("parent storage has %d hidden rows after reopen", got)
			}
		})
	}
}

func TestPartitionedInsertSelectRoutingAndAtomicity(t *testing.T) {
	for _, access := range []string{"", "USING columnar"} {
		name := "row"
		if access != "" {
			name = "columnar"
		}
		t.Run(name, func(t *testing.T) {
			db, _ := openPartitionBugDB(t, "ins_sel_"+name+".vdb")
			ctx := context.Background()
			sess, err := db.NewSession(ctx)
			if err != nil {
				t.Fatalf("NewSession: %v", err)
			}
			defer sess.Close()

			execSQLMust(t, ctx, sess, `CREATE TABLE src (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, val TEXT NOT NULL)`)
			execSQLMust(t, ctx, sess, `INSERT INTO src (id, ts, val) VALUES (1, 10, 'a'), (2, 120, 'b'), (3, 250, 'c')`)

			execSQLMust(t, ctx, sess, fmt.Sprintf(`
				CREATE TABLE events (
					id BIGINT PRIMARY KEY,
					ts BIGINT NOT NULL,
					val TEXT NOT NULL
				) %s PARTITION BY RANGE (ts)
			`, access))
			execSQLMust(t, ctx, sess, `CREATE TABLE events_p0 PARTITION OF events FOR VALUES FROM (0) TO (100)`)
			execSQLMust(t, ctx, sess, `CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (100) TO (200)`)
			execSQLMust(t, ctx, sess, `CREATE TABLE events_p2 PARTITION OF events FOR VALUES FROM (200) TO (300)`)

			// 1. Autocommit INSERT ... SELECT routes across all 3 partitions.
			res, err := sess.Exec(ctx, `INSERT INTO events (id, ts, val) SELECT id, ts, val FROM src`)
			if err != nil {
				t.Fatalf("autocommit INSERT ... SELECT: %v", err)
			}
			if res.RowsAffected != 3 {
				t.Fatalf("autocommit affected = %d, want 3", res.RowsAffected)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 3 {
				t.Fatalf("parent count = %d, want 3", got)
			}
			for _, part := range []string{"events_p0", "events_p1", "events_p2"} {
				if got := queryPartInt64(t, ctx, sess, "SELECT COUNT(*) FROM "+part); got != 1 {
					t.Fatalf("%s count = %d, want 1", part, got)
				}
			}
			if got := parentStorageRowCount(t, db, "events"); got != 0 {
				t.Fatalf("parent storage has %d hidden rows after autocommit INSERT ... SELECT", got)
			}

			// 2. Explicit BEGIN INSERT ... SELECT routes across partitions with zero hidden parent rows.
			execSQLMust(t, ctx, sess, `CREATE TABLE src2 (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, val TEXT NOT NULL)`)
			execSQLMust(t, ctx, sess, `INSERT INTO src2 (id, ts, val) VALUES (10, 20, 'x'), (11, 130, 'y')`)

			if err := sess.Begin(ctx, TxOptions{}); err != nil {
				t.Fatalf("Begin: %v", err)
			}
			if _, err := sess.Exec(ctx, `INSERT INTO events (id, ts, val) SELECT id, ts, val FROM src2`); err != nil {
				t.Fatalf("tx INSERT ... SELECT: %v", err)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 5 {
				t.Fatalf("parent count inside tx = %d, want 5", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p0`); got != 2 {
				t.Fatalf("p0 count inside tx = %d, want 2", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p1`); got != 2 {
				t.Fatalf("p1 count inside tx = %d, want 2", got)
			}
			if err := sess.Commit(ctx); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			if got := parentStorageRowCount(t, db, "events"); got != 0 {
				t.Fatalf("parent storage has %d hidden rows after tx INSERT ... SELECT", got)
			}

			// 3. Mid-statement duplicate PK failure on partition 2 leaves partition 1 untouched!
			execSQLMust(t, ctx, sess, `CREATE TABLE src_bad (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, val TEXT NOT NULL)`)
			execSQLMust(t, ctx, sess, `INSERT INTO src_bad (id, ts, val) VALUES (20, 30, 'new_p0'), (2, 140, 'dup_p1')`)
			if _, err := sess.Exec(ctx, `INSERT INTO events (id, ts, val) SELECT id, ts, val FROM src_bad`); err == nil {
				t.Fatal("expected duplicate PK error on p1")
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p0`); got != 2 {
				t.Fatalf("p0 was partially committed! count = %d, want 2", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p1`); got != 2 {
				t.Fatalf("p1 count = %d, want 2", got)
			}
		})
	}
}

func TestPartitionedMultiPartitionAtomicity(t *testing.T) {
	db, _ := openPartitionBugDB(t, "atomic.vdb")
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	// Create partitioned table with PK, UNIQUE, and CHECK constraints.
	execSQLMust(t, ctx, sess, `
		CREATE TABLE orders (
			id BIGINT PRIMARY KEY,
			ts BIGINT NOT NULL,
			code TEXT UNIQUE,
			amount BIGINT CHECK (amount > 0)
		) PARTITION BY RANGE (ts)
	`)
	execSQLMust(t, ctx, sess, `CREATE TABLE orders_p0 PARTITION OF orders FOR VALUES FROM (0) TO (100)`)
	execSQLMust(t, ctx, sess, `CREATE TABLE orders_p1 PARTITION OF orders FOR VALUES FROM (100) TO (200)`)

	// Seed one existing row in p1.
	execSQLMust(t, ctx, sess, `INSERT INTO orders (id, ts, code, amount) VALUES (10, 150, 'existing-p1', 100)`)

	assertCount := func(tbl string, want int64) {
		t.Helper()
		if got := queryPartInt64(t, ctx, sess, "SELECT COUNT(*) FROM "+tbl); got != want {
			t.Fatalf("count(%s) = %d, want %d", tbl, got, want)
		}
	}

	// 1. Autocommit multi-partition INSERT: PK violation on p1 must leave p0 untouched!
	if _, err := sess.Exec(ctx, `INSERT INTO orders (id, ts, code, amount) VALUES (1, 10, 'p0-pk', 50), (10, 160, 'p1-pk', 50)`); err == nil {
		t.Fatal("expected duplicate PK error on p1")
	}
	assertCount("orders_p0", 0)
	assertCount("orders_p1", 1)

	// 2. Autocommit multi-partition INSERT: UNIQUE violation on p1 must leave p0 untouched!
	if _, err := sess.Exec(ctx, `INSERT INTO orders (id, ts, code, amount) VALUES (2, 20, 'p0-uniq', 50), (11, 160, 'existing-p1', 50)`); err == nil {
		t.Fatal("expected UNIQUE violation on p1")
	}
	assertCount("orders_p0", 0)
	assertCount("orders_p1", 1)

	// 3. Autocommit multi-partition INSERT: CHECK violation on p1 must leave p0 untouched!
	if _, err := sess.Exec(ctx, `INSERT INTO orders (id, ts, code, amount) VALUES (3, 30, 'p0-chk', 50), (12, 160, 'p1-chk', -5)`); err == nil {
		t.Fatal("expected CHECK violation on p1")
	}
	assertCount("orders_p0", 0)
	assertCount("orders_p1", 1)

	// 4. Autocommit multi-partition UPDATE: CHECK violation on p1 must leave p0 unchanged!
	execSQLMust(t, ctx, sess, `INSERT INTO orders (id, ts, code, amount) VALUES (4, 40, 'p0-upd', 100)`)
	if _, err := sess.Exec(ctx, `UPDATE orders SET amount = amount - 101 WHERE ts >= 0`); err == nil {
		t.Fatal("expected CHECK violation on multi-partition UPDATE")
	}
	if amt := queryPartInt64(t, ctx, sess, `SELECT amount FROM orders_p0 WHERE id = 4`); amt != 100 {
		t.Fatalf("p0 amount after failed multi-partition UPDATE = %d, want 100", amt)
	}

	// 5. Same mid-statement failure inside explicit BEGIN must roll back only the failed
	// statement while preserving earlier statements in the same transaction!
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	execSQLMust(t, ctx, sess, `INSERT INTO orders (id, ts, code, amount) VALUES (5, 50, 'tx-keep', 25)`)
	if err := sess.Savepoint(ctx, "sp_mid_fail"); err != nil {
		t.Fatalf("Savepoint: %v", err)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO orders (id, ts, code, amount) VALUES (6, 60, 'tx-drop-p0', 25), (13, 170, 'tx-drop-p1', -1)`); err == nil {
		t.Fatal("expected CHECK violation inside BEGIN")
	}
	// Verify the statement's internal savepoint already rolled back p0 (only id=4 on disk + id=5 in overlay).
	if p0State := sess.conn.tx.tables.get("orders_p0"); p0State != nil && p0State.writes.count() != 1 {
		t.Fatalf("p0 pending writes after failed multi-partition INSERT = %d, want 1 (only id=5)", p0State.writes.count())
	}
	if err := sess.RollbackTo(ctx, "sp_mid_fail"); err != nil {
		t.Fatalf("RollbackTo: %v", err)
	}
	if err := sess.ReleaseSavepoint(ctx, "sp_mid_fail"); err != nil {
		t.Fatalf("ReleaseSavepoint: %v", err)
	}
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit after recovered statement failure: %v", err)
	}
	assertCount("orders_p0", 2) // id=4, id=5 (NOT id=6!)
	assertCount("orders_p1", 1) // id=10 (NOT id=13!)
	assertCount("orders", 3)

	// 6. RETURNING across multiple partitions.
	cur, err := sess.Query(ctx, `INSERT INTO orders (id, ts, code, amount) VALUES (7, 70, 'ret-p0', 10), (14, 180, 'ret-p1', 20) RETURNING id, ts`)
	if err != nil {
		t.Fatalf("INSERT RETURNING across partitions: %v", err)
	}
	var retIDs []int64
	for cur.Next() {
		id, _ := cur.Cell(0).Int64()
		retIDs = append(retIDs, id)
	}
	_ = cur.Close()
	if len(retIDs) != 2 {
		t.Fatalf("RETURNING rows = %v, want 2 rows", retIDs)
	}
	if got := parentStorageRowCount(t, db, "orders"); got != 0 {
		t.Fatalf("parent storage has %d hidden rows", got)
	}
}
