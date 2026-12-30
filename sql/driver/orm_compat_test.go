package driver

import (
	"context"
	gosql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func openORMCompatDB(t *testing.T) (*gosql.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "orm_compat.vdb")
	db, err := gosql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	db.SetMaxOpenConns(16)
	t.Cleanup(func() { _ = db.Close() })
	return db, path
}

func TestSelectForUpdateBlocksUntilCommitAndSeesCommittedWrite(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 200)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, &gosql.TxOptions{Isolation: gosql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()

	var id, bal int64
	if err := tx1.QueryRowContext(ctx, `SELECT id, balance FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&id, &bal); err != nil {
		t.Fatalf("tx1 FOR UPDATE: %v", err)
	}
	if id != 1 || bal != 100 {
		t.Fatalf("tx1 got (%d, %d), want (1, 100)", id, bal)
	}

	tx2Started := make(chan struct{})
	tx2Done := make(chan int64, 1)
	tx2Err := make(chan error, 1)
	go func() {
		tx2, err := db.BeginTx(ctx, &gosql.TxOptions{Isolation: gosql.LevelReadCommitted})
		if err != nil {
			tx2Err <- err
			return
		}
		defer func() { _ = tx2.Rollback() }()
		close(tx2Started)
		var gotBal int64
		if err := tx2.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&gotBal); err != nil {
			tx2Err <- err
			return
		}
		tx2Done <- gotBal
		if err := tx2.Commit(); err != nil {
			tx2Err <- err
		}
	}()

	<-tx2Started
	// Give tx2 a moment to enter the lock wait; it must NOT complete before tx1 commits.
	select {
	case got := <-tx2Done:
		t.Fatalf("tx2 acquired lock before tx1 committed (got balance=%d)", got)
	case err := <-tx2Err:
		t.Fatalf("tx2 failed unexpectedly: %v", err)
	case <-time.After(40 * time.Millisecond):
	}

	if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = 250 WHERE id = 1`); err != nil {
		t.Fatalf("tx1 UPDATE: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}

	select {
	case got := <-tx2Done:
		if got != 250 {
			t.Fatalf("tx2 after tx1 commit read balance=%d, want 250", got)
		}
	case err := <-tx2Err:
		t.Fatalf("tx2 error: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("tx2 timed out waiting for tx1 commit")
	}
}

func TestSelectForUpdateBlocksUntilRollbackAndContextCancel(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	var id int64
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("tx1 FOR UPDATE: %v", err)
	}

	// Context cancellation while blocked on FOR UPDATE must return context error cleanly.
	txCancel, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("txCancel BeginTx: %v", err)
	}
	cancelCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancel()
	var dummy int64
	err = txCancel.QueryRowContext(cancelCtx, `SELECT id FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&dummy)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked FOR UPDATE with timeout = %v, want context.DeadlineExceeded", err)
	}
	_ = txCancel.Rollback()

	// Now launch tx2 waiting on tx1; rollback tx1 and verify tx2 unblocks and sees original balance 100.
	tx2Done := make(chan int64, 1)
	tx2Err := make(chan error, 1)
	go func() {
		tx2, err := db.BeginTx(ctx, nil)
		if err != nil {
			tx2Err <- err
			return
		}
		defer func() { _ = tx2.Rollback() }()
		var bal int64
		if err := tx2.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&bal); err != nil {
			tx2Err <- err
			return
		}
		tx2Done <- bal
		_ = tx2.Commit()
	}()

	time.Sleep(30 * time.Millisecond)
	if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = 999 WHERE id = 1`); err != nil {
		t.Fatalf("tx1 UPDATE: %v", err)
	}
	if err := tx1.Rollback(); err != nil {
		t.Fatalf("tx1 Rollback: %v", err)
	}

	select {
	case got := <-tx2Done:
		if got != 100 {
			t.Fatalf("tx2 after tx1 rollback read balance=%d, want 100", got)
		}
	case err := <-tx2Err:
		t.Fatalf("tx2 error: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("tx2 timed out waiting for tx1 rollback")
	}
}

func TestSelectForUpdateShareNoWaitAndCompatibility(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO items (id, name) VALUES (1, 'a'), (2, 'b')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// 1. Exclusive lock held by tx1 -> tx2 FOR UPDATE NOWAIT & FOR SHARE NOWAIT fail with SQLSTATE 55P03.
	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	var id int64
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 1 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("tx1 FOR UPDATE: %v", err)
	}
	// Re-entrant lock by same tx succeeds.
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&id); err != nil {
		t.Fatalf("tx1 re-entrant FOR UPDATE NOWAIT: %v", err)
	}

	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	for _, q := range []string{
		`SELECT id FROM items WHERE id = 1 FOR UPDATE NOWAIT`,
		`SELECT id FROM items WHERE id = 1 FOR NO KEY UPDATE NOWAIT`,
		`SELECT id FROM items WHERE id = 1 FOR SHARE NOWAIT`,
		`SELECT id FROM items WHERE id = 1 FOR KEY SHARE NOWAIT`,
	} {
		err := tx2.QueryRowContext(ctx, q).Scan(&id)
		var lockErr *LockNotAvailableError
		if !errors.Is(err, ErrLockNotAvailable) || !errors.As(err, &lockErr) || lockErr.SQLState() != "55P03" {
			t.Fatalf("%s: err = %v (%T), want LockNotAvailableError (55P03)", q, err, err)
		}
	}
	// Unlocked row 2 succeeds with NOWAIT.
	if err := tx2.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 2 FOR UPDATE NOWAIT`).Scan(&id); err != nil || id != 2 {
		t.Fatalf("tx2 unlocked row 2: id=%d err=%v", id, err)
	}
	_ = tx1.Rollback()
	_ = tx2.Rollback()

	// 2. Concurrent FOR SHARE locks do not conflict with each other, but conflict with FOR UPDATE NOWAIT.
	s1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("s1 BeginTx: %v", err)
	}
	defer func() { _ = s1.Rollback() }()
	s2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("s2 BeginTx: %v", err)
	}
	defer func() { _ = s2.Rollback() }()
	if err := s1.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 1 FOR SHARE NOWAIT`).Scan(&id); err != nil {
		t.Fatalf("s1 FOR SHARE: %v", err)
	}
	if err := s2.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 1 FOR SHARE NOWAIT`).Scan(&id); err != nil {
		t.Fatalf("s2 FOR SHARE should not conflict with s1 FOR SHARE: %v", err)
	}
	if err := s2.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&id); !errors.Is(err, ErrLockNotAvailable) {
		t.Fatalf("s2 upgrade to FOR UPDATE while s1 holds FOR SHARE = %v, want ErrLockNotAvailable", err)
	}
	_ = s1.Rollback()
	// After s1 releases FOR SHARE, s2 can upgrade its own FOR SHARE to FOR UPDATE!
	if err := s2.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&id); err != nil {
		t.Fatalf("s2 upgrade after s1 release = %v", err)
	}
	_ = s2.Rollback()

	// 3. Read-only transaction refuses FOR UPDATE.
	roTx, err := db.BeginTx(ctx, &gosql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("roTx BeginTx: %v", err)
	}
	defer func() { _ = roTx.Rollback() }()
	if err := roTx.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 1 FOR UPDATE`).Scan(&id); !errors.Is(err, ErrReadOnlyTransaction) {
		t.Fatalf("read-only FOR UPDATE = %v, want ErrReadOnlyTransaction", err)
	}
}

func TestSelectForUpdateSkipLockedJobQueueRace(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE jobs (id INTEGER PRIMARY KEY, state TEXT NOT NULL, worker INTEGER NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const totalJobs = 40
	for i := 1; i <= totalJobs; i++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO jobs (id, state, worker) VALUES (?, 'queued', 0)`, i); err != nil {
			t.Fatalf("INSERT job %d: %v", i, err)
		}
	}

	const numWorkers = 8
	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		claimed   = make(map[int64]int, totalJobs)
		workerErr error
	)

	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for {
				tx, err := db.BeginTx(ctx, &gosql.TxOptions{Isolation: gosql.LevelReadCommitted})
				if err != nil {
					mu.Lock()
					if workerErr == nil {
						workerErr = fmt.Errorf("worker %d begin: %w", workerID, err)
					}
					mu.Unlock()
					return
				}
				var jobID int64
				err = tx.QueryRowContext(
					ctx,
					`SELECT id FROM jobs WHERE state = 'queued' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`,
				).Scan(&jobID)
				if errors.Is(err, gosql.ErrNoRows) {
					_ = tx.Rollback()
					return
				}
				if err != nil {
					_ = tx.Rollback()
					mu.Lock()
					if workerErr == nil {
						workerErr = fmt.Errorf("worker %d select: %w", workerID, err)
					}
					mu.Unlock()
					return
				}
				if _, err := tx.ExecContext(ctx, `UPDATE jobs SET state = 'done', worker = ? WHERE id = ?`, workerID, jobID); err != nil {
					_ = tx.Rollback()
					mu.Lock()
					if workerErr == nil {
						workerErr = fmt.Errorf("worker %d update job %d: %w", workerID, jobID, err)
					}
					mu.Unlock()
					return
				}
				if err := tx.Commit(); err != nil {
					mu.Lock()
					if workerErr == nil {
						workerErr = fmt.Errorf("worker %d commit job %d: %w", workerID, jobID, err)
					}
					mu.Unlock()
					return
				}
				mu.Lock()
				if prev, dup := claimed[jobID]; dup {
					if workerErr == nil {
						workerErr = fmt.Errorf("duplicate claim of job %d by workers %d and %d", jobID, prev, workerID)
					}
				} else {
					claimed[jobID] = workerID
				}
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()

	if workerErr != nil {
		t.Fatalf("job queue workers failed: %v", workerErr)
	}
	if len(claimed) != totalJobs {
		t.Fatalf("claimed %d jobs, want %d", len(claimed), totalJobs)
	}
	var doneCount int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs WHERE state = 'done'`).Scan(&doneCount); err != nil {
		t.Fatalf("count done: %v", err)
	}
	if doneCount != totalJobs {
		t.Fatalf("done jobs = %d, want %d", doneCount, totalJobs)
	}
}

func TestSelectForUpdateSkipLockedLimitAndOffset(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE q (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO q (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	var id int64
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM q WHERE id = 1 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("tx1 lock 1: %v", err)
	}

	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()
	rows, err := tx2.QueryContext(ctx, `SELECT id FROM q ORDER BY id LIMIT 2 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		t.Fatalf("tx2 SKIP LOCKED: %v", err)
	}
	var got []int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, v)
	}
	_ = rows.Close()
	if !slices.Equal(got, []int64{2, 3}) {
		t.Fatalf("SKIP LOCKED LIMIT 2 = %v, want [2 3]", got)
	}
}

func TestTruncateMultiTableRestartIdentityCascadeAndRBAC(t *testing.T) {
	db, path := openORMCompatDB(t)
	ctx := t.Context()

	ddl := []string{
		`CREATE TABLE parents (id SERIAL PRIMARY KEY, code TEXT NOT NULL UNIQUE, title TEXT)`,
		`CREATE INDEX idx_parents_title ON parents USING tin (title)`,
		`CREATE TABLE children (id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parents(id), note TEXT)`,
		`CREATE INDEX idx_children_parent ON children (parent_id)`,
		`CREATE TABLE grandchildren (id SERIAL PRIMARY KEY, child_id INTEGER NOT NULL REFERENCES children(id))`,
	}
	for _, q := range ddl {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	insertSample := func() {
		if _, err := db.ExecContext(ctx, `INSERT INTO parents (code, title) VALUES ('p1', 'alpha beta'), ('p2', 'gamma delta')`); err != nil {
			t.Fatalf("insert parents: %v", err)
		}
		var p1 int64
		if err := db.QueryRowContext(ctx, `SELECT id FROM parents WHERE code = 'p1'`).Scan(&p1); err != nil {
			t.Fatalf("select p1: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO children (parent_id, note) VALUES (?, 'c1')`, p1); err != nil {
			t.Fatalf("insert children: %v", err)
		}
		var c1 int64
		if err := db.QueryRowContext(ctx, `SELECT id FROM children WHERE note = 'c1'`).Scan(&c1); err != nil {
			t.Fatalf("select c1: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO grandchildren (child_id) VALUES (?)`, c1); err != nil {
			t.Fatalf("insert grandchildren: %v", err)
		}
	}
	insertSample()

	// 1. TRUNCATE parents (default RESTRICT) fails while referenced by children.
	if _, err := db.ExecContext(ctx, `TRUNCATE TABLE parents`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("TRUNCATE parents = %v, want ErrDependentObjects", err)
	}
	// 2. TRUNCATE parents, children (missing grandchildren) still fails.
	if _, err := db.ExecContext(ctx, `TRUNCATE TABLE parents, children RESTRICT`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("TRUNCATE parents, children = %v, want ErrDependentObjects", err)
	}
	// 3. TRUNCATE parents, children, grandchildren CONTINUE IDENTITY succeeds and continues sequences.
	if _, err := db.ExecContext(ctx, `TRUNCATE TABLE parents, children, grandchildren CONTINUE IDENTITY`); err != nil {
		t.Fatalf("TRUNCATE all CONTINUE IDENTITY: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO parents (code, title) VALUES ('p3', 'epsilon')`); err != nil {
		t.Fatalf("insert after CONTINUE IDENTITY: %v", err)
	}
	var nextParentID int64
	if err := db.QueryRowContext(ctx, `SELECT id FROM parents WHERE code = 'p3'`).Scan(&nextParentID); err != nil {
		t.Fatalf("select p3: %v", err)
	}
	if nextParentID != 3 {
		t.Fatalf("parent id after CONTINUE IDENTITY = %d, want 3", nextParentID)
	}

	// 4. TRUNCATE parents RESTART IDENTITY CASCADE truncates all 3 tables and resets all 3 owned sequences!
	if _, err := db.ExecContext(ctx, `TRUNCATE TABLE parents RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("TRUNCATE parents RESTART IDENTITY CASCADE: %v", err)
	}
	for _, tbl := range []string{"parents", "children", "grandchildren"} {
		var cnt int64
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+tbl).Scan(&cnt); err != nil {
			t.Fatalf("count %s: %v", tbl, err)
		}
		if cnt != 0 {
			t.Fatalf("table %s has %d rows after TRUNCATE CASCADE, want 0", tbl, cnt)
		}
	}

	// 5. Reopen database and verify restarted sequences persisted cleanly + indexes still work.
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db2, err := gosql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()

	if _, err := db2.ExecContext(ctx, `INSERT INTO parents (code, title) VALUES ('fresh', 'quantum search')`); err != nil {
		t.Fatalf("insert after reopen: %v", err)
	}
	var restartedParentID int64
	if err := db2.QueryRowContext(ctx, `SELECT id FROM parents WHERE code = 'fresh'`).Scan(&restartedParentID); err != nil {
		t.Fatalf("select fresh: %v", err)
	}
	if restartedParentID != 1 {
		t.Fatalf("parent id after RESTART IDENTITY + reopen = %d, want 1", restartedParentID)
	}
	if _, err := db2.ExecContext(ctx, `INSERT INTO children (parent_id, note) VALUES (1, 'fresh_child')`); err != nil {
		t.Fatalf("insert child after restart: %v", err)
	}
	var restartedChildID int64
	if err := db2.QueryRowContext(ctx, `SELECT id FROM children WHERE note = 'fresh_child'`).Scan(&restartedChildID); err != nil {
		t.Fatalf("select fresh_child: %v", err)
	}
	if restartedChildID != 1 {
		t.Fatalf("child id after RESTART IDENTITY = %d, want 1", restartedChildID)
	}
	// Verify unique index and FTS index still work after TRUNCATE.
	if _, err := db2.ExecContext(ctx, `INSERT INTO parents (code, title) VALUES ('fresh', 'dup')`); err == nil {
		t.Fatal("expected unique violation on code='fresh' after TRUNCATE")
	}
	var ftsCode string
	if err := db2.QueryRowContext(ctx, `SELECT code FROM parents WHERE title ==> 'quantum'`).Scan(&ftsCode); err != nil || ftsCode != "fresh" {
		t.Fatalf("FTS after TRUNCATE: code=%q err=%v, want fresh", ftsCode, err)
	}

	// 6. RBAC: role with TRUNCATE on parents but not children is denied TRUNCATE parents CASCADE.
	if _, err := db2.ExecContext(ctx, `CREATE ROLE limited_trunc`); err != nil {
		t.Fatalf("CREATE ROLE: %v", err)
	}
	if _, err := db2.ExecContext(ctx, `GRANT TRUNCATE ON parents TO limited_trunc`); err != nil {
		t.Fatalf("GRANT TRUNCATE: %v", err)
	}
	conn, err := db2.Conn(ctx)
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, `SET ROLE limited_trunc`); err != nil {
		t.Fatalf("SET ROLE: %v", err)
	}
	_, err = conn.ExecContext(ctx, `TRUNCATE TABLE parents CASCADE`)
	var permErr *PermissionDeniedError
	if !errors.As(err, &permErr) || permErr.SQLState() != "42501" {
		t.Fatalf("limited_trunc TRUNCATE CASCADE = %v, want PermissionDeniedError (42501)", err)
	}
	if _, err := conn.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatalf("RESET ROLE: %v", err)
	}
}

func TestPGCatalogORMIntrospectionJoins(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	ddl := []string{
		`CREATE TABLE orgs (
			id SERIAL PRIMARY KEY,
			slug TEXT NOT NULL UNIQUE,
			active BOOLEAN NOT NULL DEFAULT true
		)`,
		`CREATE TABLE members (
			id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			org_id INTEGER NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
			email TEXT NOT NULL,
			score DOUBLE PRECISION DEFAULT 0,
			email_len INTEGER GENERATED ALWAYS AS (LENGTH(email)) STORED,
			CHECK (score >= 0)
		)`,
		`CREATE INDEX idx_members_email ON members (email)`,
		`CREATE VIEW active_orgs AS SELECT id, slug FROM orgs WHERE active = true`,
		`CREATE MATERIALIZED VIEW mv_orgs AS SELECT id, slug FROM orgs`,
	}
	for _, q := range ddl {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// 1. pg_class + pg_namespace join (qualified pg_catalog.*).
	rows, err := db.QueryContext(ctx, `
		SELECT c.relname, c.relkind, n.nspname, c.relhasindex, c.relispopulated
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public'
		ORDER BY c.relkind, c.relname
	`)
	if err != nil {
		t.Fatalf("pg_class + pg_namespace join: %v", err)
	}
	type relInfo struct {
		name      string
		kind      string
		nsp       string
		hasIndex  bool
		populated bool
	}
	rels := map[string]relInfo{}
	for rows.Next() {
		var r relInfo
		if err := rows.Scan(&r.name, &r.kind, &r.nsp, &r.hasIndex, &r.populated); err != nil {
			t.Fatalf("Scan pg_class: %v", err)
		}
		rels[r.name] = r
	}
	_ = rows.Close()

	for _, want := range []struct {
		name     string
		kind     string
		hasIndex bool
	}{
		{"orgs", "r", true},
		{"members", "r", true},
		{"orgs_pkey", "i", false},
		{"members_pkey", "i", false},
		{"idx_members_email", "i", false},
		{"active_orgs", "v", false},
		{"mv_orgs", "m", false},
		{"orgs_id_seq", "S", false},
	} {
		got, ok := rels[want.name]
		if !ok {
			t.Fatalf("pg_class missing %q (got keys: %v)", want.name, rels)
		}
		if got.kind != want.kind || got.hasIndex != want.hasIndex || got.nsp != "public" {
			t.Fatalf("pg_class[%q] = %+v, want kind=%q hasIndex=%t nsp=public", want.name, got, want.kind, want.hasIndex)
		}
	}

	// 2. pg_attribute + pg_type + pg_class + pg_attrdef join (unqualified + qualified mix).
	rows, err = db.QueryContext(ctx, `
		SELECT a.attname, t.typname, a.attnotnull, a.atthasdef, a.attidentity, a.attgenerated, COALESCE(d.adbin, '')
		FROM pg_attribute a
		JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
		JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
		LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
		WHERE c.relname = 'members' AND a.attnum > 0 AND NOT a.attisdropped
		ORDER BY a.attnum
	`)
	if err != nil {
		t.Fatalf("pg_attribute + pg_type + pg_attrdef join: %v", err)
	}
	type colInfo struct {
		name, typ, ident, gen, def string
		notNull, hasDef            bool
	}
	cols := map[string]colInfo{}
	for rows.Next() {
		var ci colInfo
		if err := rows.Scan(&ci.name, &ci.typ, &ci.notNull, &ci.hasDef, &ci.ident, &ci.gen, &ci.def); err != nil {
			t.Fatalf("Scan pg_attribute: %v", err)
		}
		cols[ci.name] = ci
	}
	_ = rows.Close()

	if c := cols["id"]; c.typ != "int4" || !c.notNull || c.ident != "a" {
		t.Fatalf("members.id = %+v, want typ=int4 notNull=true ident=a", c)
	}
	if c := cols["email"]; c.typ != "text" || !c.notNull {
		t.Fatalf("members.email = %+v, want typ=text notNull=true", c)
	}
	if c := cols["score"]; c.typ != "float8" || !c.hasDef || c.def == "" {
		t.Fatalf("members.score = %+v, want typ=float8 hasDef=true", c)
	}
	if c := cols["email_len"]; c.typ != "int4" || c.gen != "s" || !c.hasDef {
		t.Fatalf("members.email_len = %+v, want typ=int4 gen=s hasDef=true", c)
	}

	// 3. pg_index + pg_class join.
	rows, err = db.QueryContext(ctx, `
		SELECT idx.relname, i.indisprimary, i.indisunique, i.indkey
		FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid
		JOIN pg_catalog.pg_class tbl ON tbl.oid = i.indrelid
		WHERE tbl.relname = 'members'
		ORDER BY idx.relname
	`)
	if err != nil {
		t.Fatalf("pg_index join: %v", err)
	}
	idxSeen := map[string]bool{}
	for rows.Next() {
		var name, indkey string
		var isPK, isUniq bool
		if err := rows.Scan(&name, &isPK, &isUniq, &indkey); err != nil {
			t.Fatalf("Scan pg_index: %v", err)
		}
		idxSeen[name] = true
		if name == "members_pkey" && (!isPK || !isUniq || indkey == "") {
			t.Fatalf("members_pkey: isPK=%t isUniq=%t indkey=%q", isPK, isUniq, indkey)
		}
		if name == "idx_members_email" && (isPK || isUniq || indkey == "") {
			t.Fatalf("idx_members_email: isPK=%t isUniq=%t indkey=%q", isPK, isUniq, indkey)
		}
	}
	_ = rows.Close()
	if !idxSeen["members_pkey"] || !idxSeen["idx_members_email"] {
		t.Fatalf("pg_index missing expected indexes: %v", idxSeen)
	}

	// 4. pg_constraint + pg_class join (PK, FK with ON DELETE CASCADE, CHECK).
	rows, err = db.QueryContext(ctx, `
		SELECT con.contype, con.confdeltype, COALESCE(ref.relname, '')
		FROM pg_catalog.pg_constraint con
		JOIN pg_catalog.pg_class tbl ON tbl.oid = con.conrelid
		LEFT JOIN pg_catalog.pg_class ref ON ref.oid = con.confrelid
		WHERE tbl.relname = 'members'
		ORDER BY con.contype
	`)
	if err != nil {
		t.Fatalf("pg_constraint join: %v", err)
	}
	var gotTypes []string
	sawFKCascade := false
	for rows.Next() {
		var ctype, delType, refName string
		if err := rows.Scan(&ctype, &delType, &refName); err != nil {
			t.Fatalf("Scan pg_constraint: %v", err)
		}
		gotTypes = append(gotTypes, ctype)
		if ctype == "f" && delType == "c" && refName == "orgs" {
			sawFKCascade = true
		}
	}
	_ = rows.Close()
	if !sawFKCascade {
		t.Fatalf("pg_constraint did not report FK ON DELETE CASCADE to orgs (contypes=%v)", gotTypes)
	}
	if !slices.Contains(gotTypes, "p") || !slices.Contains(gotTypes, "c") {
		t.Fatalf("pg_constraint missing p or c contypes: %v", gotTypes)
	}

	// 5. Stable OIDs across separate queries + parameterized lookup.
	var orgsOID int64
	if err := db.QueryRowContext(ctx, `SELECT oid FROM pg_catalog.pg_class WHERE relname = 'orgs'`).Scan(&orgsOID); err != nil {
		t.Fatalf("select orgs oid: %v", err)
	}
	var colCount int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_catalog.pg_attribute WHERE attrelid = ?`, orgsOID).Scan(&colCount); err != nil {
		t.Fatalf("count orgs attrs by oid: %v", err)
	}
	if colCount != 3 {
		t.Fatalf("orgs attribute count by oid=%d = %d, want 3", orgsOID, colCount)
	}

	// 6. pg_sequences, pg_matviews, pg_tables, pg_views, pg_indexes.
	var seqName string
	if err := db.QueryRowContext(ctx, `SELECT sequencename FROM pg_catalog.pg_sequences WHERE sequencename = 'orgs_id_seq'`).Scan(&seqName); err != nil || seqName != "orgs_id_seq" {
		t.Fatalf("pg_sequences: got %q err=%v", seqName, err)
	}
	var mvPop bool
	if err := db.QueryRowContext(ctx, `SELECT ispopulated FROM pg_catalog.pg_matviews WHERE matviewname = 'mv_orgs'`).Scan(&mvPop); err != nil || !mvPop {
		t.Fatalf("pg_matviews: pop=%t err=%v", mvPop, err)
	}

	// 7. Non-superuser RBAC role can query pg_catalog without explicit GRANT.
	if _, err := db.ExecContext(ctx, `CREATE ROLE reader_only`); err != nil {
		t.Fatalf("CREATE ROLE: %v", err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, `SET ROLE reader_only`); err != nil {
		t.Fatalf("SET ROLE: %v", err)
	}
	var relCount int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_catalog.pg_class WHERE relkind = 'r' AND relnamespace = 2200`).Scan(&relCount); err != nil {
		t.Fatalf("reader_only pg_catalog.pg_class: %v", err)
	}
	if relCount != 2 {
		t.Fatalf("reader_only relCount = %d, want 2", relCount)
	}
	var pgClassOID int64
	if err := conn.QueryRowContext(ctx, `SELECT oid::int8 FROM pg_class WHERE relname = 'pg_class' AND relnamespace = 11 AND relkind = 'r'`).Scan(&pgClassOID); err != nil {
		t.Fatalf("pg_class self-entry: %v", err)
	}
	if pgClassOID != 1259 {
		t.Fatalf("pg_class oid = %d, want 1259", pgClassOID)
	}
	_, _ = conn.ExecContext(ctx, `RESET ROLE`)
}
