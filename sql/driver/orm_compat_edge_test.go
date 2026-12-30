package driver

import (
	"context"
	gosql "database/sql"
	"errors"
	"slices"
	"testing"
	"time"
)

func TestORMCompatEdge_SelectStarForUpdate(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE jobs (id INTEGER PRIMARY KEY, state TEXT NOT NULL, payload TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO jobs (id, state, payload) VALUES (1, 'queued', 'p1'), (2, 'queued', 'p2')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, &gosql.TxOptions{Isolation: gosql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()

	// SELECT * FOR UPDATE must lock row 1 using its real primary key!
	var id1 int64
	var state, payload string
	if err := tx1.QueryRowContext(ctx, `SELECT * FROM jobs WHERE id = 1 FOR UPDATE`).Scan(&id1, &state, &payload); err != nil {
		t.Fatalf("tx1 SELECT * FOR UPDATE: %v", err)
	}
	if id1 != 1 || state != "queued" || payload != "p1" {
		t.Fatalf("locked row = %d, %q, %q", id1, state, payload)
	}

	tx2, err := db.BeginTx(ctx, &gosql.TxOptions{Isolation: gosql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()

	// NOWAIT on row 1 must fail with ErrLockNotAvailable (55P03)!
	err = tx2.QueryRowContext(ctx, `SELECT * FROM jobs WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&id1, &state, &payload)
	if !errors.Is(err, ErrLockNotAvailable) {
		t.Fatalf("tx2 SELECT * FOR UPDATE NOWAIT on locked row 1 = %v, want ErrLockNotAvailable", err)
	}

	// SKIP LOCKED with SELECT * must skip row 1 and return row 2!
	var id2 int64
	if err := tx2.QueryRowContext(ctx, `SELECT id FROM jobs WHERE state = 'queued' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&id2); err != nil {
		t.Fatalf("tx2 FOR UPDATE SKIP LOCKED: %v", err)
	}
	if id2 != 2 {
		t.Fatalf("tx2 SKIP LOCKED got id=%d, want 2", id2)
	}
}

func TestORMCompatEdge_ForUpdateStaleLockOnReadCommittedRetry(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE jobs (id INTEGER PRIMARY KEY, state TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO jobs (id, state) VALUES (1, 'queued')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, &gosql.TxOptions{Isolation: gosql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	var id int64
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM jobs WHERE id = 1 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("tx1 FOR UPDATE: %v", err)
	}

	tx2, err := db.BeginTx(ctx, &gosql.TxOptions{Isolation: gosql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()

	tx2Done := make(chan error, 1)
	go func() {
		var got int64
		err := tx2.QueryRowContext(ctx, `SELECT id FROM jobs WHERE state = 'queued' FOR UPDATE`).Scan(&got)
		tx2Done <- err
	}()

	time.Sleep(40 * time.Millisecond)
	// tx1 marks job 1 as 'done' and commits; tx2's WHERE state = 'queued' no longer matches row 1!
	if _, err := tx1.ExecContext(ctx, `UPDATE jobs SET state = 'done' WHERE id = 1`); err != nil {
		t.Fatalf("tx1 UPDATE: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}

	err = <-tx2Done
	if !errors.Is(err, gosql.ErrNoRows) {
		t.Fatalf("tx2 after row no longer matches WHERE = %v, want sql.ErrNoRows", err)
	}

	// While tx2 is STILL OPEN, tx2 must NOT hold a stale lock on row 1!
	tx3, err := db.BeginTx(ctx, &gosql.TxOptions{Isolation: gosql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx3 BeginTx: %v", err)
	}
	defer func() { _ = tx3.Rollback() }()
	var id3 int64
	if err := tx3.QueryRowContext(ctx, `SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&id3); err != nil {
		t.Fatalf("tx3 FOR UPDATE NOWAIT on row 1 failed (tx2 leaked stale lock!): %v", err)
	}
}

func TestORMCompatEdge_ForUpdateSkipLockedWithJoin(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE users: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE jobs (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, state TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE jobs: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO users (id, name) VALUES (10, 'alice'), (20, 'bob')`); err != nil {
		t.Fatalf("INSERT users: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO jobs (id, user_id, state) VALUES (1, 10, 'queued'), (2, 20, 'queued')`); err != nil {
		t.Fatalf("INSERT jobs: %v", err)
	}

	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	var id1 int64
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM jobs WHERE id = 1 FOR UPDATE`).Scan(&id1); err != nil {
		t.Fatalf("tx1 lock job 1: %v", err)
	}

	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()
	var jobID int64
	var userName string
	err = tx2.QueryRowContext(ctx, `
		SELECT j.id, u.name
		FROM jobs j
		JOIN users u ON j.user_id = u.id
		WHERE j.state = 'queued'
		ORDER BY j.id
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`).Scan(&jobID, &userName)
	if err != nil {
		t.Fatalf("tx2 JOIN SKIP LOCKED: %v", err)
	}
	if jobID != 2 || userName != "bob" {
		t.Fatalf("tx2 JOIN SKIP LOCKED got (%d, %q), want (2, bob)", jobID, userName)
	}
}

func TestORMCompatEdge_ForUpdateCompositePK(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE tenant_jobs (tenant_id INTEGER NOT NULL, job_id INTEGER NOT NULL, state TEXT NOT NULL, PRIMARY KEY (tenant_id, job_id))`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO tenant_jobs (tenant_id, job_id, state) VALUES (1, 1, 'queued'), (1, 2, 'queued'), (2, 1, 'queued')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	var tid, jid int64
	if err := tx1.QueryRowContext(ctx, `SELECT tenant_id, job_id FROM tenant_jobs WHERE tenant_id = 1 AND job_id = 1 FOR UPDATE`).Scan(&tid, &jid); err != nil {
		t.Fatalf("tx1 lock (1,1): %v", err)
	}

	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()
	if err := tx2.QueryRowContext(ctx, `SELECT tenant_id, job_id FROM tenant_jobs WHERE tenant_id = 1 AND job_id = 1 FOR UPDATE NOWAIT`).Scan(&tid, &jid); !errors.Is(err, ErrLockNotAvailable) {
		t.Fatalf("tx2 NOWAIT on (1,1) = %v, want ErrLockNotAvailable", err)
	}
	if err := tx2.QueryRowContext(ctx, `SELECT tenant_id, job_id FROM tenant_jobs ORDER BY tenant_id, job_id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&tid, &jid); err != nil {
		t.Fatalf("tx2 SKIP LOCKED composite PK: %v", err)
	}
	if tid != 1 || jid != 2 {
		t.Fatalf("tx2 SKIP LOCKED composite PK got (%d, %d), want (1, 2)", tid, jid)
	}
}

func TestORMCompatEdge_ForUpdateCyclicPartialLockRollbackOnTimeout(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, v INTEGER)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO items (id, v) VALUES (1, 10), (2, 20), (3, 30)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	var id int64
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 2 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("tx1 lock 2: %v", err)
	}

	// tx2 tries to lock rows 1, 2, 3 with a short timeout; it acquires 1 then blocks on 2 and times out.
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()
	tctx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancel()
	_, err = tx2.QueryContext(tctx, `SELECT id FROM items ORDER BY id FOR UPDATE`)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("tx2 multi-row lock timeout = %v, want DeadlineExceeded", err)
	}

	// Row 1 must NOT remain locked by tx2 after its failed statement!
	tx3, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx3 BeginTx: %v", err)
	}
	defer func() { _ = tx3.Rollback() }()
	if err := tx3.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&id); err != nil {
		t.Fatalf("tx3 NOWAIT on row 1 failed (tx2 leaked partial lock!): %v", err)
	}
}

func TestORMCompatEdge_PGCatalogFKSetNullAndCTEAndSubquery(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	ddl := []string{
		`CREATE TABLE parent_t (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE child_t (
			id INTEGER PRIMARY KEY,
			p1 INTEGER REFERENCES parent_t(id) ON DELETE SET NULL ON UPDATE CASCADE,
			p2 INTEGER DEFAULT 1 REFERENCES parent_t(id) ON DELETE SET DEFAULT ON UPDATE RESTRICT
		)`,
	}
	for _, q := range ddl {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// 1. Check ON DELETE SET NULL ('n') and ON DELETE SET DEFAULT ('d') and ON UPDATE RESTRICT ('r') / CASCADE ('c').
	rows, err := db.QueryContext(ctx, `
		SELECT con.confdeltype, con.confupdtype
		FROM pg_catalog.pg_constraint con
		JOIN pg_catalog.pg_class tbl ON tbl.oid = con.conrelid
		WHERE tbl.relname = 'child_t' AND con.contype = 'f'
		ORDER BY con.confdeltype
	`)
	if err != nil {
		t.Fatalf("pg_constraint FK actions: %v", err)
	}
	var got []string
	for rows.Next() {
		var delType, updType string
		if err := rows.Scan(&delType, &updType); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, delType+":"+updType)
	}
	_ = rows.Close()
	want := []string{"d:r", "n:c"}
	if !slices.Equal(got, want) {
		t.Fatalf("FK action codes = %v, want %v", got, want)
	}

	// 2. CTE over pg_catalog.pg_class.
	rows, err = db.QueryContext(ctx, `
		WITH rels AS (
			SELECT relname FROM pg_catalog.pg_class WHERE relkind = 'r' AND relnamespace = 2200
		)
		SELECT relname FROM rels ORDER BY relname
	`)
	if err != nil {
		t.Fatalf("CTE over pg_catalog.pg_class: %v", err)
	}
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatalf("Scan CTE: %v", err)
		}
		names = append(names, n)
	}
	_ = rows.Close()
	if !slices.Equal(names, []string{"child_t", "parent_t"}) {
		t.Fatalf("CTE pg_class names = %v, want [child_t parent_t]", names)
	}

	// 3. Subquery IN over pg_catalog.pg_index.
	rows, err = db.QueryContext(ctx, `
		SELECT relname FROM pg_catalog.pg_class
		WHERE oid IN (SELECT indrelid FROM pg_catalog.pg_index WHERE indisprimary = true)
		ORDER BY relname
	`)
	if err != nil {
		t.Fatalf("Subquery IN pg_catalog.pg_index: %v", err)
	}
	names = nil
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatalf("Scan subquery: %v", err)
		}
		names = append(names, n)
	}
	_ = rows.Close()
	if !slices.Equal(names, []string{"child_t", "parent_t"}) {
		t.Fatalf("Subquery pg_class names = %v, want [child_t parent_t]", names)
	}
}

func TestORMCompatEdge_TruncateSelfFKAndViewRefusal(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE nodes (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES nodes(id))`); err != nil {
		t.Fatalf("CREATE TABLE nodes: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO nodes (id, parent_id) VALUES (1, NULL), (2, 1)`); err != nil {
		t.Fatalf("INSERT nodes: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE VIEW v_nodes AS SELECT id FROM nodes`); err != nil {
		t.Fatalf("CREATE VIEW: %v", err)
	}

	// Self-referencing FK with RESTRICT must succeed!
	if _, err := db.ExecContext(ctx, `TRUNCATE TABLE nodes RESTRICT`); err != nil {
		t.Fatalf("TRUNCATE self-FK table RESTRICT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO nodes (id, parent_id) VALUES (1, NULL)`); err != nil {
		t.Fatalf("re-insert nodes: %v", err)
	}

	// TRUNCATE nodes, v_nodes must fail AND must NOT truncate nodes!
	if _, err := db.ExecContext(ctx, `TRUNCATE TABLE nodes, v_nodes`); err == nil {
		t.Fatal("TRUNCATE nodes, v_nodes unexpectedly succeeded")
	}
	var cnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM nodes`).Scan(&cnt); err != nil {
		t.Fatalf("count nodes: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("nodes count = %d after failed TRUNCATE nodes, v_nodes, want 1", cnt)
	}
}

func TestORMCompatEdge_ForUpdateSavepointRollbackReleasesLocks(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, v INTEGER)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO items (id, v) VALUES (1, 10), (2, 20)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()

	var id int64
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 1 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("tx1 lock 1: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
		t.Fatalf("SAVEPOINT sp1: %v", err)
	}
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 2 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("tx1 lock 2 after sp1: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %v", err)
	}

	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()

	// Row 1 was locked BEFORE sp1 -> must remain locked.
	if err := tx2.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&id); !errors.Is(err, ErrLockNotAvailable) {
		t.Fatalf("tx2 NOWAIT on row 1 = %v, want ErrLockNotAvailable", err)
	}
	// Row 2 was locked AFTER sp1 -> ROLLBACK TO sp1 must have released it!
	if err := tx2.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 2 FOR UPDATE NOWAIT`).Scan(&id); err != nil || id != 2 {
		t.Fatalf("tx2 NOWAIT on row 2 after ROLLBACK TO sp1: id=%d err=%v, want id=2 nil", id, err)
	}
}

func TestORMCompatEdge_ForUpdateRepeatableReadConcurrentUpdateConflict(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, &gosql.TxOptions{Isolation: gosql.LevelRepeatableRead})
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	// Establish tx1's Repeatable Read snapshot.
	var bal1 int64
	if err := tx1.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal1); err != nil {
		t.Fatalf("tx1 initial read: %v", err)
	}

	tx2, err := db.BeginTx(ctx, &gosql.TxOptions{Isolation: gosql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()
	var id int64
	if err := tx2.QueryRowContext(ctx, `SELECT id FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("tx2 lock 1: %v", err)
	}

	tx1Err := make(chan error, 1)
	go func() {
		var b int64
		tx1Err <- tx1.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&b)
	}()

	time.Sleep(40 * time.Millisecond)
	if _, err := tx2.ExecContext(ctx, `UPDATE accounts SET balance = 250 WHERE id = 1`); err != nil {
		t.Fatalf("tx2 UPDATE: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("tx2 Commit: %v", err)
	}

	err = <-tx1Err
	if !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf("REPEATABLE READ FOR UPDATE after concurrent committed update = %v, want ErrTransactionConflict", err)
	}
}

func TestORMCompatEdge_ForUpdateSkipLockedOffsetAndAllLockedJoin(t *testing.T) {
	db, _ := openORMCompatDB(t)
	ctx := t.Context()

	if _, err := db.ExecContext(ctx, `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE users: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE jobs (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE jobs: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO users (id, name) VALUES (10, 'alice'), (20, 'bob'), (30, 'carol')`); err != nil {
		t.Fatalf("INSERT users: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO jobs (id, user_id) VALUES (1, 10), (2, 20), (3, 30)`); err != nil {
		t.Fatalf("INSERT jobs: %v", err)
	}

	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	var id int64
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM jobs WHERE id = 1 FOR UPDATE`).Scan(&id); err != nil {
		t.Fatalf("tx1 lock 1: %v", err)
	}

	// OFFSET 1 LIMIT 1 skipping locked row 1 -> skips 1, skips offset row 2, returns 3.
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()
	if err := tx2.QueryRowContext(ctx, `SELECT id FROM jobs ORDER BY id LIMIT 1 OFFSET 1 FOR UPDATE SKIP LOCKED`).Scan(&id); err != nil {
		t.Fatalf("tx2 OFFSET 1 LIMIT 1 SKIP LOCKED: %v", err)
	}
	if id != 3 {
		t.Fatalf("tx2 OFFSET 1 LIMIT 1 SKIP LOCKED = %d, want 3", id)
	}
	_ = tx2.Rollback()

	// Lock all remaining rows in tx1, then verify JOIN SKIP LOCKED returns 0 rows cleanly.
	rows, err := tx1.QueryContext(ctx, `SELECT id FROM jobs ORDER BY id FOR UPDATE`)
	if err != nil {
		t.Fatalf("tx1 lock all: %v", err)
	}
	_ = rows.Close()

	tx3, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx3 BeginTx: %v", err)
	}
	defer func() { _ = tx3.Rollback() }()
	var jid int64
	var uname string
	err = tx3.QueryRowContext(ctx, `
		SELECT j.id, u.name FROM jobs j JOIN users u ON j.user_id = u.id
		ORDER BY j.id LIMIT 1 FOR UPDATE SKIP LOCKED
	`).Scan(&jid, &uname)
	if !errors.Is(err, gosql.ErrNoRows) {
		t.Fatalf("all-locked JOIN SKIP LOCKED = (%d, %q, %v), want sql.ErrNoRows", jid, uname, err)
	}
}
