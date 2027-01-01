package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func openRound7DB(t *testing.T, name string) (*stdsql.DB, *dbConnector) {
	t.Helper()
	path := filepath.Join(t.TempDir(), name+".vdb")
	db, connector := openConnectorDB(t, path)
	db.SetMaxOpenConns(16)
	return db, connector
}

func assertRound7ActiveRowLocksZero(t *testing.T, connector *dbConnector) {
	t.Helper()
	if got := connector.db.rowLocks.activeCount.Load(); got != 0 {
		t.Fatalf("expected rowLocks.activeCount == 0, got %d", got)
	}
	if connector.db.rowLocks.hasActive() {
		t.Fatalf("expected rowLocks.hasActive() == false")
	}
	assertZeroLeakedRowLocks(t, connector)
}

func requireCheckViolation23514(t *testing.T, err error, desc string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected 23514 check violation, got nil", desc)
	}
	var coded interface{ SQLState() string }
	if (!errors.As(err, &coded) || coded.SQLState() != "23514") && !errors.Is(err, ErrCheckViolation) {
		t.Fatalf("%s: expected SQLSTATE 23514 / ErrCheckViolation, got err=%v", desc, err)
	}
}

func setupRound7RangePartitioned(t *testing.T, ctx context.Context, db *stdsql.DB, withDefault bool) {
	t.Helper()
	stmts := []string{
		`CREATE TABLE events (id INTEGER PRIMARY KEY, k INTEGER, val TEXT NOT NULL) PARTITION BY RANGE (k)`,
		`CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (1) TO (10)`,
		`CREATE TABLE events_p2 PARTITION OF events FOR VALUES FROM (10) TO (20)`,
	}
	if withDefault {
		stmts = append(stmts, `CREATE TABLE events_def PARTITION OF events FOR VALUES DEFAULT`)
	}
	for _, s := range stmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("exec %q: %v", s, err)
		}
	}
}

// R7H2-P0-1: Autocommit UPDATE/DELETE must respect active row locks and run EPQ on both row & columnar tables.
func TestRound7AutocommitUpdateDeleteRespectsRowLocks(t *testing.T) {
	for _, storage := range []string{"", " USING columnar"} {
		t.Run("storage="+storage, func(t *testing.T) {
			db, connector := openRound7DB(t, "r7_ac_lock")
			ctx := context.Background()

			ddl := fmt.Sprintf(`CREATE TABLE items (id INTEGER PRIMARY KEY, qty INTEGER NOT NULL, status TEXT NOT NULL)%s`, storage)
			if _, err := db.ExecContext(ctx, ddl); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO items (id, qty, status) VALUES (1, 10, 'open'), (2, 20, 'open')`); err != nil {
				t.Fatalf("INSERT: %v", err)
			}

			tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("tx1 BeginTx: %v", err)
			}
			defer func() { _ = tx1.Rollback() }()

			var id int64
			if err := tx1.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 1 FOR UPDATE`).Scan(&id); err != nil {
				t.Fatalf("tx1 FOR UPDATE: %v", err)
			}
			if !connector.db.rowLocks.hasActive() {
				t.Fatalf("expected active row locks while tx1 holds FOR UPDATE")
			}

			// Non-conflicting row succeeds immediately.
			if _, err := db.ExecContext(ctx, `UPDATE items SET qty = 25 WHERE id = 2`); err != nil {
				t.Fatalf("non-conflicting autocommit UPDATE: %v", err)
			}

			// Conflicting autocommit UPDATE blocks until tx1 commits, then EPQ sees status='closed' -> 0 rows.
			done := make(chan stdsql.Result, 1)
			errCh := make(chan error, 1)
			go func() {
				res, uerr := db.ExecContext(ctx, `UPDATE items SET qty = 99 WHERE id = 1 AND status = 'open'`)
				errCh <- uerr
				done <- res
			}()
			select {
			case err := <-errCh:
				t.Fatalf("autocommit UPDATE should have blocked on tx1 row lock, got err=%v", err)
			case <-time.After(120 * time.Millisecond):
			}

			if _, err := tx1.ExecContext(ctx, `UPDATE items SET status = 'closed' WHERE id = 1`); err != nil {
				t.Fatalf("tx1 UPDATE: %v", err)
			}
			if err := tx1.Commit(); err != nil {
				t.Fatalf("tx1 Commit: %v", err)
			}
			if err := <-errCh; err != nil {
				t.Fatalf("autocommit UPDATE after commit: %v", err)
			}
			res := <-done
			if n, _ := res.RowsAffected(); n != 0 {
				t.Fatalf("expected EPQ to affect 0 rows after status changed, got %d", n)
			}

			// Also verify autocommit DELETE blocks on FOR UPDATE.
			tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("tx2 BeginTx: %v", err)
			}
			defer func() { _ = tx2.Rollback() }()
			if err := tx2.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 2 FOR UPDATE`).Scan(&id); err != nil {
				t.Fatalf("tx2 FOR UPDATE: %v", err)
			}
			delDone := make(chan error, 1)
			go func() {
				_, derr := db.ExecContext(ctx, `DELETE FROM items WHERE id = 2`)
				delDone <- derr
			}()
			select {
			case err := <-delDone:
				t.Fatalf("autocommit DELETE should have blocked on tx2 row lock, got err=%v", err)
			case <-time.After(120 * time.Millisecond):
			}
			if err := tx2.Rollback(); err != nil {
				t.Fatalf("tx2 Rollback: %v", err)
			}
			if err := <-delDone; err != nil {
				t.Fatalf("autocommit DELETE after rollback: %v", err)
			}
			assertRound7ActiveRowLocksZero(t, connector)
		})
	}
}

// R7H1-P1-1: Autocommit direct-point, composite-PK, and IN-list SELECT ... FOR UPDATE/SHARE/NOWAIT/SKIP LOCKED must not bypass row locks.
func TestRound7AutocommitPointAndInRowLocks(t *testing.T) {
	for _, storage := range []string{"", " USING columnar"} {
		t.Run("storage="+storage, func(t *testing.T) {
			db, connector := openRound7DB(t, "r7_point_locks")
			ctx := context.Background()

			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL)%s`, storage)); err != nil {
				t.Fatalf("CREATE TABLE kv: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO kv (id, val) VALUES (1, 'a'), (2, 'b')`); err != nil {
				t.Fatalf("INSERT kv: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE ckv (a INTEGER NOT NULL, b INTEGER NOT NULL, val TEXT NOT NULL, PRIMARY KEY (a, b))%s`, storage)); err != nil {
				t.Fatalf("CREATE TABLE ckv: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO ckv (a, b, val) VALUES (1, 10, 'x')`); err != nil {
				t.Fatalf("INSERT ckv: %v", err)
			}

			tx1, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("tx1 BeginTx: %v", err)
			}
			defer func() { _ = tx1.Rollback() }()

			var v string
			if err := tx1.QueryRowContext(ctx, `SELECT val FROM kv WHERE id = $1 FOR UPDATE`, int64(1)).Scan(&v); err != nil {
				t.Fatalf("tx1 lock kv(1): %v", err)
			}
			// Autocommit single-PK NOWAIT must fail.
			err = db.QueryRowContext(ctx, `SELECT val FROM kv WHERE id = $1 FOR UPDATE NOWAIT`, int64(1)).Scan(&v)
			var lockErr *LockNotAvailableError
			if !errors.As(err, &lockErr) {
				t.Fatalf("expected LockNotAvailableError on autocommit single-PK NOWAIT, got %v", err)
			}
			// Autocommit IN-list NOWAIT must fail.
			err = db.QueryRowContext(ctx, `SELECT val FROM kv WHERE id IN (1, 2) FOR UPDATE NOWAIT`).Scan(&v)
			if !errors.As(err, &lockErr) {
				t.Fatalf("expected LockNotAvailableError on autocommit IN-list NOWAIT, got %v", err)
			}
			// Autocommit IN-list SKIP LOCKED returns only row 2.
			rows, err := db.QueryContext(ctx, `SELECT id FROM kv WHERE id IN (1, 2) FOR UPDATE SKIP LOCKED`)
			if err != nil {
				t.Fatalf("IN-list SKIP LOCKED: %v", err)
			}
			var ids []int64
			for rows.Next() {
				var id int64
				if err := rows.Scan(&id); err != nil {
					t.Fatalf("scan: %v", err)
				}
				ids = append(ids, id)
			}
			_ = rows.Close()
			if !slices.Equal(ids, []int64{2}) {
				t.Fatalf("expected SKIP LOCKED ids=[2], got %v", ids)
			}

			// Composite PK lock.
			if err := tx1.QueryRowContext(ctx, `SELECT val FROM ckv WHERE a = $1 AND b = $2 FOR UPDATE`, int64(1), int64(10)).Scan(&v); err != nil {
				t.Fatalf("tx1 lock ckv: %v", err)
			}
			err = db.QueryRowContext(ctx, `SELECT val FROM ckv WHERE a = $1 AND b = $2 FOR UPDATE NOWAIT`, int64(1), int64(10)).Scan(&v)
			if !errors.As(err, &lockErr) {
				t.Fatalf("expected LockNotAvailableError on autocommit composite-PK NOWAIT, got %v", err)
			}

			if err := tx1.Rollback(); err != nil {
				t.Fatalf("tx1 Rollback: %v", err)
			}
			assertRound7ActiveRowLocksZero(t, connector)
		})
	}
}

// R7H1-P1-2: tryFastColumnarMultiInQuery must preserve TypeDecimal Scale.
func TestRound7ColumnarMultiInDecimalScale(t *testing.T) {
	db, _ := openRound7DB(t, "r7_decimal_in")
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE prices (id INTEGER PRIMARY KEY, amount DECIMAL(10, 2) NOT NULL) USING columnar`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO prices (id, amount) VALUES (1, 12.34), (2, 56.78), (3, 99.00)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	rows, err := db.QueryContext(ctx, `SELECT id, amount FROM prices WHERE id IN (1, 2)`)
	if err != nil {
		t.Fatalf("SELECT IN: %v", err)
	}
	defer rows.Close()

	got := make(map[int64]string)
	for rows.Next() {
		var id int64
		var amt string
		if err := rows.Scan(&id, &amt); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got[id] = amt
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if len(got) != 2 || got[1] != "12.34" || got[2] != "56.78" {
		t.Fatalf("unexpected decimal IN results: %v (want 1->12.34, 2->56.78)", got)
	}
}

// R7H1-P2-1: columnarTupleExistsInSnapshot and scanColumnarFKChildren fall back cleanly on ErrColumnarLeafMismatch.
func TestRound7ColumnarFKLeafMismatchFallback(t *testing.T) {
	db, connector := openRound7DB(t, "r7_fk_mismatch")
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE row_tbl (id INTEGER PRIMARY KEY, code TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE row_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO row_tbl (id, code) VALUES (1, 'alpha')`); err != nil {
		t.Fatalf("INSERT row_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE col_tbl (id INTEGER PRIMARY KEY, code TEXT NOT NULL) USING columnar`); err != nil {
		t.Fatalf("CREATE col_tbl: %v", err)
	}

	connector.db.mu.RLock()
	rowTbl := connector.db.tables.get("row_tbl")
	colTbl := connector.db.tables.get("col_tbl")
	connector.db.mu.RUnlock()

	snap, err := rowTbl.collection.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Close()

	_, handled, cerr := columnarTupleExistsInSnapshot(ctx, colTbl, snap, []string{"/code"}, nil, [][]byte{[]byte(`"alpha"`)}, nil)
	if cerr != nil {
		t.Fatalf("expected nil error on ErrColumnarLeafMismatch, got %v", cerr)
	}
	if handled {
		t.Fatalf("expected handled == false on ErrColumnarLeafMismatch")
	}

	childPtrs, perr := compileFKPointers([]string{"/code"})
	if perr != nil {
		t.Fatalf("compileFKPointers: %v", perr)
	}
	targetTuple, tok := appendOrderedTupleFromRaw(nil, [][]byte{[]byte(`"alpha"`)}, nil)
	if !tok {
		t.Fatalf("appendOrderedTupleFromRaw failed")
	}
	plan := &fkMutationPlan{}
	var matched []fkMatchedRow
	fk := foreignKeyMeta{Columns: []string{"/code"}}
	err = plan.scanColumnarFKChildren(ctx, "child", colTbl, snap, fk, [][]byte{[]byte(`"alpha"`)}, childPtrs, targetTuple, false, &matched)
	if err != nil {
		t.Fatalf("scanColumnarFKChildren fallback error: %v", err)
	}
	if len(matched) != 1 {
		t.Fatalf("expected 1 matched child row, got %d", len(matched))
	}
}

// R7H2-P0-2: Transactional child partition UPDATE must enforce partition bounds (out-of-range and NULL).
func TestRound7TxChildPartitionUpdateBoundGuard(t *testing.T) {
	db, _ := openRound7DB(t, "r7_child_upd_tx")
	ctx := context.Background()
	setupRound7RangePartitioned(t, ctx, db, true)

	if _, err := db.ExecContext(ctx, `INSERT INTO events (id, k, val) VALUES (1, 5, 'a'), (2, 25, 'def')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	_, err = tx.ExecContext(ctx, `UPDATE events_p1 SET k = 15 WHERE id = 1`)
	requireCheckViolation23514(t, err, "tx UPDATE child out of range")
	_ = tx.Rollback()

	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx2: %v", err)
	}
	_, err = tx2.ExecContext(ctx, `UPDATE events_p1 SET k = NULL WHERE id = 1`)
	requireCheckViolation23514(t, err, "tx UPDATE child NULL key")
	_ = tx2.Rollback()

	tx3, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx3: %v", err)
	}
	_, err = tx3.ExecContext(ctx, `UPDATE events_def SET k = 5 WHERE id = 2`)
	requireCheckViolation23514(t, err, "tx UPDATE default child overlapping p1")
	_ = tx3.Rollback()
}

// R7H2-P0-3: ON CONFLICT DO UPDATE enforces bounds on direct child and routes cross-partition movement on parent.
func TestRound7PartitionedOnConflictUpdate(t *testing.T) {
	db, _ := openRound7DB(t, "r7_upsert_part")
	ctx := context.Background()
	setupRound7RangePartitioned(t, ctx, db, false)

	if _, err := db.ExecContext(ctx, `INSERT INTO events (id, k, val) VALUES (1, 5, 'init'), (2, 12, 'existing_p2')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Direct child (autocommit) rejects out-of-range DO UPDATE.
	_, err := db.ExecContext(ctx, `INSERT INTO events_p1 (id, k, val) VALUES (1, 5, 'dup') ON CONFLICT (id) DO UPDATE SET k = 15`)
	requireCheckViolation23514(t, err, "autocommit child ON CONFLICT out of range")

	// Direct child (tx) rejects NULL DO UPDATE.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO events_p1 (id, k, val) VALUES (1, 5, 'dup') ON CONFLICT (id) DO UPDATE SET k = NULL`)
	requireCheckViolation23514(t, err, "tx child ON CONFLICT NULL key")
	_ = tx.Rollback()

	// Partitioned parent moves row from p1 to p2 on ON CONFLICT DO UPDATE with RETURNING.
	var retID, retK int64
	var retVal string
	err = db.QueryRowContext(ctx, `INSERT INTO events (id, k, val) VALUES (1, 5, 'moved') ON CONFLICT (id) DO UPDATE SET k = 15, val = EXCLUDED.val RETURNING id, k, val`).Scan(&retID, &retK, &retVal)
	if err != nil {
		t.Fatalf("parent ON CONFLICT move: %v", err)
	}
	if retID != 1 || retK != 15 || retVal != "moved" {
		t.Fatalf("unexpected RETURNING: (%d, %d, %q)", retID, retK, retVal)
	}
	var cntP1, cntP2 int64
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events_p1 WHERE id = 1`).Scan(&cntP1)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events_p2 WHERE id = 1`).Scan(&cntP2)
	if cntP1 != 0 || cntP2 != 1 {
		t.Fatalf("expected row 1 moved p1->p2, got p1=%d p2=%d", cntP1, cntP2)
	}

	// Uncovered destination partition rejects with 23514 and leaves row in p2.
	_, err = db.ExecContext(ctx, `INSERT INTO events (id, k, val) VALUES (1, 15, 'bad') ON CONFLICT (id) DO UPDATE SET k = 999`)
	requireCheckViolation23514(t, err, "parent ON CONFLICT uncovered destination")
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events_p2 WHERE id = 1`).Scan(&cntP2)
	if cntP2 != 1 {
		t.Fatalf("expected row 1 still in p2 after rejected move, got %d", cntP2)
	}

	// Cross-partition move onto an existing PK in p2 fails and rolls back atomically.
	if _, err := db.ExecContext(ctx, `INSERT INTO events (id, k, val) VALUES (3, 5, 'src_p1')`); err != nil {
		t.Fatalf("INSERT row 3: %v", err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO events (id, k, val) VALUES (3, 5, 'collide') ON CONFLICT (id) DO UPDATE SET id = 2, k = 15`)
	if err == nil {
		t.Fatalf("expected duplicate key error when moving onto existing PK in p2")
	}
	var cnt3 int64
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events_p1 WHERE id = 3`).Scan(&cnt3)
	if cnt3 != 1 {
		t.Fatalf("expected atomic rollback to leave row 3 in p1, got %d", cnt3)
	}
}

// R7H2-P0-4: MERGE INTO <partitioned_parent> routes INSERT/UPDATE/DELETE and cross-partition movement atomically.
func TestRound7MergeIntoPartitionedParent(t *testing.T) {
	db, _ := openRound7DB(t, "r7_merge_part")
	ctx := context.Background()
	setupRound7RangePartitioned(t, ctx, db, false)

	if _, err := db.ExecContext(ctx, `CREATE TABLE src (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, val TEXT NOT NULL, op TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE src: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO events (id, k, val) VALUES (1, 5, 'stay'), (2, 6, 'move'), (3, 15, 'del')`); err != nil {
		t.Fatalf("INSERT events: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO src (id, k, val, op) VALUES (1, 7, 'stay_upd', 'u'), (2, 16, 'moved', 'u'), (3, 15, 'del', 'd'), (4, 18, 'ins', 'i')`); err != nil {
		t.Fatalf("INSERT src: %v", err)
	}

	res, err := db.ExecContext(ctx, `
		MERGE INTO events e
		USING src s ON e.id = s.id
		WHEN MATCHED AND s.op = 'd' THEN DELETE
		WHEN MATCHED AND s.op = 'u' THEN UPDATE SET k = s.k, val = s.val
		WHEN NOT MATCHED THEN INSERT (id, k, val) VALUES (s.id, s.k, s.val)
	`)
	if err != nil {
		t.Fatalf("MERGE INTO partitioned parent: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 4 {
		t.Fatalf("expected 4 rows affected, got %d", n)
	}

	var cntP1, cntP2 int64
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events_p1`).Scan(&cntP1)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events_p2`).Scan(&cntP2)
	if cntP1 != 1 || cntP2 != 2 {
		t.Fatalf("expected p1=1, p2=2 after MERGE, got p1=%d p2=%d", cntP1, cntP2)
	}

	// MERGE ... RETURNING on partitioned parent.
	if _, err := db.ExecContext(ctx, `DELETE FROM src`); err != nil {
		t.Fatalf("DELETE src ret: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO src (id, k, val, op) VALUES (1, 17, 'moved_ret', 'u')`); err != nil {
		t.Fatalf("INSERT src ret: %v", err)
	}
	var retID, retK int64
	if err := db.QueryRowContext(ctx, `
		MERGE INTO events e
		USING src s ON e.id = s.id
		WHEN MATCHED THEN UPDATE SET k = s.k, val = s.val
		RETURNING e.id, e.k
	`).Scan(&retID, &retK); err != nil {
		t.Fatalf("MERGE RETURNING: %v", err)
	}
	if retID != 1 || retK != 17 {
		t.Fatalf("unexpected MERGE RETURNING (%d, %d), want (1, 17)", retID, retK)
	}
	// Move back to p1 for subsequent rollback assertion.
	if _, err := db.ExecContext(ctx, `UPDATE events SET k = 7 WHERE id = 1`); err != nil {
		t.Fatalf("move id=1 back: %v", err)
	}

	// Verify atomicity when a later row violates partition coverage (23514).
	if _, err := db.ExecContext(ctx, `DELETE FROM src`); err != nil {
		t.Fatalf("DELETE src: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO src (id, k, val, op) VALUES (1, 8, 'should_rollback', 'u'), (5, 999, 'oom', 'i')`); err != nil {
		t.Fatalf("INSERT src2: %v", err)
	}
	_, err = db.ExecContext(ctx, `
		MERGE INTO events e
		USING src s ON e.id = s.id
		WHEN MATCHED THEN UPDATE SET k = s.k, val = s.val
		WHEN NOT MATCHED THEN INSERT (id, k, val) VALUES (s.id, s.k, s.val)
	`)
	requireCheckViolation23514(t, err, "MERGE uncovered key")
	var k1 int64
	if err := db.QueryRowContext(ctx, `SELECT k FROM events WHERE id = 1`).Scan(&k1); err != nil {
		t.Fatalf("SELECT k1: %v", err)
	}
	if k1 != 7 {
		t.Fatalf("expected rollback to leave id=1 at k=7, got %d", k1)
	}
}

// R7H2-P0-5: Set operations (UNION ALL/INTERSECT/EXCEPT) on partitioned parent must not prune using only left branch.
func TestRound7PartitionedSetOpsNoSingleBranchPrune(t *testing.T) {
	db, _ := openRound7DB(t, "r7_part_setops")
	ctx := context.Background()
	setupRound7RangePartitioned(t, ctx, db, false)

	if _, err := db.ExecContext(ctx, `INSERT INTO events (id, k, val) VALUES (1, 1, 'a'), (2, 15, 'b'), (3, 18, 'c')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	check := func(q string, want []int64, inTx bool) {
		t.Helper()
		var rows *stdsql.Rows
		var err error
		var tx *stdsql.Tx
		if inTx {
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			defer func() { _ = tx.Rollback() }()
			rows, err = tx.QueryContext(ctx, q)
		} else {
			rows, err = db.QueryContext(ctx, q)
		}
		if err != nil {
			t.Fatalf("query %q (inTx=%v): %v", q, inTx, err)
		}
		defer rows.Close()
		var got []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, id)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("query %q (inTx=%v): got %v, want %v", q, inTx, got, want)
		}
	}

	for _, inTx := range []bool{false, true} {
		check(`SELECT id FROM events WHERE k = 1 UNION ALL SELECT id FROM events WHERE k = 15`, []int64{1, 2}, inTx)
		check(`SELECT id FROM events WHERE k = 1 UNION SELECT id FROM events`, []int64{1, 2, 3}, inTx)
		check(`SELECT id FROM events WHERE k >= 1 EXCEPT SELECT id FROM events WHERE k = 15`, []int64{1, 3}, inTx)
		check(`SELECT id FROM events WHERE k >= 1 INTERSECT SELECT id FROM events WHERE k = 15`, []int64{2}, inTx)
	}
}

// R7H2-P1-1: execPartitionedUpdateWithMovement acquires rowLockUpdate with EPQ wait/retry.
func TestRound7PartitionedUpdateMovementRowLocksAndEPQ(t *testing.T) {
	db, connector := openRound7DB(t, "r7_part_move_lock")
	ctx := context.Background()
	setupRound7RangePartitioned(t, ctx, db, false)

	if _, err := db.ExecContext(ctx, `INSERT INTO events (id, k, val) VALUES (1, 5, 'move')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	var id int64
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM events_p1 WHERE id = 1 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("tx1 lock p1(1): %v", err)
	}

	tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()

	done := make(chan int64, 1)
	errCh := make(chan error, 1)
	go func() {
		res, uerr := tx2.ExecContext(ctx, `UPDATE events SET k = 15 WHERE id = 1 AND val = 'move'`)
		if uerr != nil {
			errCh <- uerr
			done <- -1
			return
		}
		n, _ := res.RowsAffected()
		errCh <- nil
		done <- n
	}()

	select {
	case err := <-errCh:
		t.Fatalf("partitioned UPDATE move should have blocked on tx1 lock, got err=%v", err)
	case <-time.After(120 * time.Millisecond):
	}

	if _, err := tx1.ExecContext(ctx, `UPDATE events_p1 SET val = 'changed' WHERE id = 1`); err != nil {
		t.Fatalf("tx1 UPDATE: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("tx2 UPDATE move after tx1 commit: %v", err)
	}
	if got := <-done; got != 0 {
		t.Fatalf("expected EPQ to move 0 rows after val changed, got %d", got)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("tx2 Commit: %v", err)
	}
	assertRound7ActiveRowLocksZero(t, connector)
}

// R7H2-P1-3: SELECT ... FOR UPDATE/SHARE/NOWAIT/SKIP LOCKED on partitioned parents.
func TestRound7SelectForUpdatePartitionedParent(t *testing.T) {
	db, connector := openRound7DB(t, "r7_part_for_update")
	ctx := context.Background()
	setupRound7RangePartitioned(t, ctx, db, false)

	if _, err := db.ExecContext(ctx, `INSERT INTO events (id, k, val) VALUES (1, 5, 'p1'), (2, 15, 'p2')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()

	var id int64
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM events WHERE k = 5 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("tx1 FOR UPDATE parent: %v", err)
	}

	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()

	err = tx2.QueryRowContext(ctx, `SELECT id FROM events WHERE k = 5 FOR UPDATE NOWAIT`).Scan(&id)
	var lockErr *LockNotAvailableError
	if !errors.As(err, &lockErr) {
		t.Fatalf("expected LockNotAvailableError on partitioned parent NOWAIT, got %v", err)
	}

	rows, err := tx2.QueryContext(ctx, `SELECT id FROM events WHERE k >= 1 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		t.Fatalf("tx2 SKIP LOCKED: %v", err)
	}
	var ids []int64
	for rows.Next() {
		var rid int64
		if err := rows.Scan(&rid); err != nil {
			t.Fatalf("scan: %v", err)
		}
		ids = append(ids, rid)
	}
	_ = rows.Close()
	if !slices.Equal(ids, []int64{2}) {
		t.Fatalf("expected SKIP LOCKED ids=[2], got %v", ids)
	}

	_ = tx2.Rollback()
	_ = tx1.Rollback()

	// Autocommit FOR UPDATE on partitioned parent works and releases locks cleanly.
	if err := db.QueryRowContext(ctx, `SELECT id FROM events WHERE k = 5 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("autocommit partitioned parent FOR UPDATE: %v", err)
	}
	if id != 1 {
		t.Fatalf("expected id=1, got %d", id)
	}
	assertRound7ActiveRowLocksZero(t, connector)
}

// R7H2-P2-2: JOIN SELECT ... FOR UPDATE locks all referenced base tables (or honors OF <rel>).
func TestRound7SelectForUpdateJoinLocksAllOrOf(t *testing.T) {
	db, connector := openRound7DB(t, "r7_join_lock")
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE ta (id INTEGER PRIMARY KEY, b_id INTEGER NOT NULL)`); err != nil {
		t.Fatalf("CREATE ta: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE tb (id INTEGER PRIMARY KEY, label TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE tb: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ta (id, b_id) VALUES (1, 10)`); err != nil {
		t.Fatalf("INSERT ta: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO tb (id, label) VALUES (10, 'ten')`); err != nil {
		t.Fatalf("INSERT tb: %v", err)
	}

	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	var aID, bID int64
	if err := tx1.QueryRowContext(ctx, `SELECT a.id, b.id FROM ta a JOIN tb b ON a.b_id = b.id WHERE a.id = 1 FOR UPDATE`).Scan(&aID, &bID); err != nil {
		t.Fatalf("tx1 JOIN FOR UPDATE: %v", err)
	}

	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	var lockErr *LockNotAvailableError
	err = tx2.QueryRowContext(ctx, `SELECT id FROM tb WHERE id = 10 FOR UPDATE NOWAIT`).Scan(&bID)
	if !errors.As(err, &lockErr) {
		t.Fatalf("expected tb(10) to be locked by JOIN FOR UPDATE, got %v", err)
	}
	_ = tx2.Rollback()
	_ = tx1.Rollback()

	// Now with FOR UPDATE OF a: tb(10) must NOT be locked, ta(1) MUST be locked.
	tx3, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx3 BeginTx: %v", err)
	}
	defer func() { _ = tx3.Rollback() }()
	if err := tx3.QueryRowContext(ctx, `SELECT a.id, b.id FROM ta a JOIN tb b ON a.b_id = b.id WHERE a.id = 1 FOR UPDATE OF a`).Scan(&aID, &bID); err != nil {
		t.Fatalf("tx3 JOIN FOR UPDATE OF a: %v", err)
	}
	tx4, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx4 BeginTx: %v", err)
	}
	defer func() { _ = tx4.Rollback() }()
	if err := tx4.QueryRowContext(ctx, `SELECT id FROM tb WHERE id = 10 FOR UPDATE NOWAIT`).Scan(&bID); err != nil {
		t.Fatalf("expected tb(10) to be unlocked under OF a, got %v", err)
	}
	err = tx4.QueryRowContext(ctx, `SELECT id FROM ta WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&aID)
	if !errors.As(err, &lockErr) {
		t.Fatalf("expected ta(1) to be locked under OF a, got %v", err)
	}
	_ = tx4.Rollback()
	_ = tx3.Rollback()
	assertRound7ActiveRowLocksZero(t, connector)
}

// R7H2-P2-3: Lock-mode upgrade (FOR SHARE -> FOR UPDATE) downgrades back to FOR SHARE on ROLLBACK TO SAVEPOINT.
func TestRound7SavepointRollbackDowngradesLockUpgrade(t *testing.T) {
	db, connector := openRound7DB(t, "r7_sp_downgrade")
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO docs (id, body) VALUES (1, 'hello')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()

	var id int64
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM docs WHERE id = 1 FOR SHARE`).Scan(&id); err != nil {
		t.Fatalf("tx1 FOR SHARE: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
		t.Fatalf("SAVEPOINT sp1: %v", err)
	}
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM docs WHERE id = 1 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("tx1 FOR UPDATE upgrade: %v", err)
	}

	// While upgraded, FOR SHARE NOWAIT must fail.
	txCheck, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("txCheck BeginTx: %v", err)
	}
	var lockErr *LockNotAvailableError
	err = txCheck.QueryRowContext(ctx, `SELECT id FROM docs WHERE id = 1 FOR SHARE NOWAIT`).Scan(&id)
	if !errors.As(err, &lockErr) {
		t.Fatalf("expected FOR SHARE NOWAIT to fail while upgraded, got %v", err)
	}
	_ = txCheck.Rollback()

	// Start a waiter on FOR SHARE; ROLLBACK TO SAVEPOINT sp1 must wake it up.
	waiterReady := make(chan struct{})
	waiterDone := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		txW, berr := db.BeginTx(ctx, nil)
		if berr != nil {
			waiterDone <- berr
			return
		}
		defer func() { _ = txW.Rollback() }()
		close(waiterReady)
		var wid int64
		waiterDone <- txW.QueryRowContext(ctx, `SELECT id FROM docs WHERE id = 1 FOR SHARE`).Scan(&wid)
	}()
	<-waiterReady
	time.Sleep(80 * time.Millisecond)

	if _, err := tx1.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %v", err)
	}

	select {
	case err := <-waiterDone:
		if err != nil {
			t.Fatalf("FOR SHARE waiter failed after downgrade: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("FOR SHARE waiter did not wake up after ROLLBACK TO SAVEPOINT downgrade")
	}
	wg.Wait()

	// tx1 must STILL hold FOR SHARE (so FOR UPDATE NOWAIT must fail).
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	err = tx2.QueryRowContext(ctx, `SELECT id FROM docs WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&id)
	if !errors.As(err, &lockErr) {
		t.Fatalf("expected tx1 to retain FOR SHARE after downgrade (FOR UPDATE NOWAIT should fail), got %v", err)
	}
	_ = tx2.Rollback()
	_ = tx1.Rollback()
	assertRound7ActiveRowLocksZero(t, connector)
}
