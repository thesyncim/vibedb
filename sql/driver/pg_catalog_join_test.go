package driver

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
)

func execSQLDriver(t *testing.T, ctx context.Context, s *Session, sql string) {
	t.Helper()
	stmt, err := s.Prepare(ctx, sql)
	if err != nil {
		t.Fatalf("Prepare(%q): %v", sql, err)
	}
	defer stmt.Close()
	if _, err := stmt.Exec(ctx, nil); err != nil {
		t.Fatalf("Exec(%q): %v", sql, err)
	}
}

func seedPGCatalogJoinTable(t *testing.T, ctx context.Context, s *Session, table string, count int) {
	t.Helper()
	execSQLDriver(t, ctx, s, fmt.Sprintf(`CREATE TABLE %s (id INTEGER PRIMARY KEY, label TEXT)`, table))
	for start := 1; start <= count; start += 50 {
		end := min(start+49, count)
		var b []byte
		b = append(b, fmt.Sprintf("INSERT INTO %s (id, label) VALUES ", table)...)
		for id := start; id <= end; id++ {
			if id > start {
				b = append(b, ',')
			}
			b = append(b, fmt.Sprintf("(%d, 'row-label-payload-%05d')", id, id)...)
		}
		execSQLDriver(t, ctx, s, string(b))
	}
}

// TestPGCatalogUserTableJoinReleasesRLockForConcurrentWriters deterministically
// proves that pg_catalog joins release db.mu.RLock immediately after taking
// immutable table snapshots, so concurrent writers and DDL (which acquire
// db.mu.Lock) complete without stalling while the user-table scan is active.
func TestPGCatalogUserTableJoinReleasesRLockForConcurrentWriters(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "pgcat_rlock.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	writerSess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer writerSess.Close()

	readerSess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer readerSess.Close()

	const initialRows = 80
	seedPGCatalogJoinTable(t, ctx, writerSess, "items", initialRows)

	enteredScan := make(chan struct{})
	releaseScan := make(chan struct{})
	prevHook := pgCatalogJoinScanHook
	pgCatalogJoinScanHook = func() {
		close(enteredScan)
		<-releaseScan
	}
	defer func() { pgCatalogJoinScanHook = prevHook }()

	type joinResult struct {
		count int
		err   error
	}
	done := make(chan joinResult, 1)
	go func() {
		stmt, prepErr := readerSess.Prepare(ctx,
			`SELECT c.relname, i.id FROM pg_catalog.pg_class c JOIN items i ON c.relname = 'items' ORDER BY i.id`)
		if prepErr != nil {
			done <- joinResult{err: prepErr}
			return
		}
		var cur Cursor
		if qErr := stmt.QueryInto(ctx, nil, &cur); qErr != nil {
			_ = stmt.Close()
			done <- joinResult{err: qErr}
			return
		}
		n := 0
		for cur.Next() {
			n++
		}
		closeErr := cur.Close()
		stmtErr := stmt.Close()
		if closeErr != nil {
			done <- joinResult{err: closeErr}
			return
		}
		if stmtErr != nil {
			done <- joinResult{err: stmtErr}
			return
		}
		done <- joinResult{count: n}
	}()

	select {
	case <-enteredScan:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for pg_catalog join scan to start")
	}

	// While readerSess is actively paused mid-scan, run both a concurrent INSERT
	// and a concurrent DDL (both acquire db.mu.Lock). If db.mu.RLock were still
	// held across the scan, this would deadlock.
	writeDone := make(chan error, 1)
	go func() {
		insStmt, err := writerSess.Prepare(ctx, `INSERT INTO items (id, label) VALUES (999, 'concurrent')`)
		if err != nil {
			writeDone <- err
			return
		}
		if _, err := insStmt.Exec(ctx, nil); err != nil {
			_ = insStmt.Close()
			writeDone <- err
			return
		}
		_ = insStmt.Close()

		ddlStmt, err := writerSess.Prepare(ctx, `CREATE TABLE concurrent_ddl (id INTEGER PRIMARY KEY)`)
		if err != nil {
			writeDone <- err
			return
		}
		if _, err := ddlStmt.Exec(ctx, nil); err != nil {
			_ = ddlStmt.Close()
			writeDone <- err
			return
		}
		_ = ddlStmt.Close()
		writeDone <- nil
	}()

	select {
	case wErr := <-writeDone:
		if wErr != nil {
			close(releaseScan)
			t.Fatalf("concurrent write/DDL failed while pg_catalog join paused: %v", wErr)
		}
	case <-time.After(5 * time.Second):
		close(releaseScan)
		t.Fatal("concurrent write/DDL stalled behind pg_catalog join (db.mu.RLock was held across scan!)")
	}

	// Resume the paused catalog join and verify it observes the consistent
	// pre-write snapshot (80 rows) without error.
	close(releaseScan)
	res := <-done
	if res.err != nil {
		t.Fatalf("pg_catalog join failed: %v", res.err)
	}
	if res.count != initialRows {
		t.Fatalf("pg_catalog join returned %d rows, want %d (snapshot isolation)", res.count, initialRows)
	}
}

// TestPGCatalogUserTableJoinRespectsContextCancel proves that cancellation
// during user-table materialization aborts promptly and closes all snapshots.
func TestPGCatalogUserTableJoinRespectsContextCancel(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "pgcat_cancel.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	seedPGCatalogJoinTable(t, ctx, sess, "items", 200)

	stmt, err := sess.Prepare(ctx,
		`SELECT c.relname, i.id FROM pg_catalog.pg_class c JOIN items i ON c.relname = 'items'`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()

	// Cancel mid-scan right after snapshots are taken and db.mu.RLock is released.
	cancelCtx, cancel := context.WithCancel(ctx)
	prevHook := pgCatalogJoinScanHook
	pgCatalogJoinScanHook = func() {
		cancel()
	}
	defer func() { pgCatalogJoinScanHook = prevHook }()

	var cur Cursor
	qErr := stmt.QueryInto(cancelCtx, nil, &cur)
	if !errors.Is(qErr, context.Canceled) {
		_ = cur.Close()
		t.Fatalf("QueryInto with mid-scan cancel = %v, want context.Canceled", qErr)
	}
}

// TestPGCatalogUserTableJoinEnforcesIntermediateBytes proves that both
// autocommit and in-transaction pg_catalog joins against user tables enforce
// the session IntermediateBytes budget during materialization.
func TestPGCatalogUserTableJoinEnforcesIntermediateBytes(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "pgcat_budget.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	seedPGCatalogJoinTable(t, ctx, sess, "items", 150)

	stmt, err := sess.Prepare(ctx,
		`SELECT c.relname, i.id FROM pg_catalog.pg_class c JOIN items i ON c.relname = 'items'`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()

	// Tighten IntermediateBytes to 1 KiB -> must fail with IntermediateBudgetError.
	if err := sess.SetIntermediateLimit(1024); err != nil {
		t.Fatal(err)
	}
	var cur Cursor
	err = stmt.QueryInto(ctx, nil, &cur)
	var budgetErr *query.IntermediateBudgetError
	if !errors.Is(err, query.ErrIntermediateBudget) || !errors.As(err, &budgetErr) {
		_ = cur.Close()
		t.Fatalf("autocommit pg_catalog join under 1 KiB budget = %v, want *query.IntermediateBudgetError", err)
	}

	// Same check inside an explicit transaction (covers the s.conn.tx != nil path).
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	err = stmt.QueryInto(ctx, nil, &cur)
	if !errors.Is(err, query.ErrIntermediateBudget) || !errors.As(err, &budgetErr) {
		_ = cur.Close()
		_ = sess.Rollback(ctx)
		t.Fatalf("in-tx pg_catalog join under 1 KiB budget = %v, want *query.IntermediateBudgetError", err)
	}
	if err := sess.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Raising IntermediateBytes allows the exact same query to succeed.
	if err := sess.SetIntermediateLimit(8 << 20); err != nil {
		t.Fatal(err)
	}
	if err := stmt.QueryInto(ctx, nil, &cur); err != nil {
		t.Fatalf("pg_catalog join under 8 MiB budget failed: %v", err)
	}
	n := 0
	for cur.Next() {
		n++
	}
	if err := cur.Close(); err != nil {
		t.Fatal(err)
	}
	if n != 150 {
		t.Fatalf("pg_catalog join row count = %d, want 150", n)
	}
}

// TestPGCatalogUserTableJoinEmptyUnmaterializedTable verifies joining pg_catalog
// with a freshly created table whose backing collection is still nil (empty)
// returns 0 rows cleanly instead of panicking.
func TestPGCatalogUserTableJoinEmptyUnmaterializedTable(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "pgcat_empty.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	execSQLDriver(t, ctx, sess, `CREATE TABLE empty_tbl (id INTEGER PRIMARY KEY)`)
	stmt, err := sess.Prepare(ctx,
		`SELECT c.relname, e.id FROM pg_catalog.pg_class c JOIN empty_tbl e ON c.relname = 'empty_tbl'`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()

	var cur Cursor
	if err := stmt.QueryInto(ctx, nil, &cur); err != nil {
		t.Fatalf("QueryInto empty table join failed: %v", err)
	}
	defer cur.Close()
	if cur.Next() {
		t.Fatal("expected 0 rows from join with empty table")
	}
}
