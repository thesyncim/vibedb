package driver

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestTxDDLCreateInsertSelectCommitAndIsolation(t *testing.T) {
	ctx := context.Background()
	database, err := Open(filepath.Join(t.TempDir(), "txddl.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	s1, err := database.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()

	s2, err := database.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if err := s1.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s1, `CREATE TABLE items (id STRING PRIMARY KEY, name STRING NOT NULL, qty INTEGER)`, nil); err != nil {
		t.Fatalf("CREATE TABLE in tx: %v", err)
	}
	if err := testRuntimeExec(s1, `INSERT INTO items VALUES ('{"id":"1","name":"alpha","qty":10}')`, nil); err != nil {
		t.Fatalf("INSERT into uncommitted table: %v", err)
	}
	if err := testRuntimeExec(s1, `INSERT INTO items VALUES ('{"id":"2","name":"beta","qty":20}')`, nil); err != nil {
		t.Fatalf("second INSERT into uncommitted table: %v", err)
	}

	// Read-your-own-DDL + DML works inside s1.
	rows, err := runtimePrepare(t, s1, `SELECT id, name, qty FROM items ORDER BY id`).Query(ctx, nil)
	if err != nil {
		t.Fatalf("RYOW SELECT: %v", err)
	}
	var got []string
	for rows.Next() {
		id, _ := rows.Cell(0).Text()
		name, _ := rows.Cell(1).Text()
		qty, _ := rows.Cell(2).Int64()
		_ = qty
		got = append(got, id+":"+name)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != "1:alpha" || got[1] != "2:beta" {
		t.Fatalf("RYOW rows = %v, want [1:alpha 2:beta]", got)
	}

	// Session introspection sees shadow table inside s1.
	s1Tables, err := s1.Tables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(s1Tables) != 1 || s1Tables[0].Name != "items" {
		t.Fatalf("s1.Tables() before commit = %v, want [items]", s1Tables)
	}

	// Uncommitted DDL is completely invisible to s2!
	s2Tables, err := s2.Tables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(s2Tables) != 0 {
		t.Fatalf("s2.Tables() before commit = %v, want empty", s2Tables)
	}
	if _, err := s2.Prepare(ctx, `SELECT * FROM items`); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("s2 Prepare uncommitted table = %v, want ErrTableNotFound", err)
	}

	// Commit publishes both table and rows atomically!
	if err := s1.Commit(ctx); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}

	// Now s2 sees the table and rows!
	s2Rows, err := runtimePrepare(t, s2, `SELECT COUNT(*) FROM items`).Query(ctx, nil)
	if err != nil {
		t.Fatalf("s2 SELECT after commit: %v", err)
	}
	if !s2Rows.Next() {
		t.Fatal("expected count row")
	}
	cnt, ok := s2Rows.Cell(0).Int64()
	_ = s2Rows.Close()
	if !ok || cnt != 2 {
		t.Fatalf("s2 COUNT(*) after commit = %d (ok=%v), want 2", cnt, ok)
	}
}

func TestTxDDLCreateInsertRollbackLeavesZeroTrace(t *testing.T) {
	db := openTestDB(t)

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`CREATE TABLE ephemeral (id STRING PRIMARY KEY, v INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO ephemeral VALUES ('{"id":"k1","v":42}')`); err != nil {
		t.Fatal(err)
	}
	var v int
	if err := tx.QueryRow(`SELECT v FROM ephemeral WHERE id = 'k1'`).Scan(&v); err != nil {
		t.Fatalf("RYOW query before rollback: %v", err)
	}
	if v != 42 {
		t.Fatalf("v = %d, want 42", v)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	// Table must not exist after ROLLBACK.
	if err := db.QueryRow(`SELECT COUNT(*) FROM ephemeral`).Scan(&v); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("post-rollback SELECT = %v, want ErrTableNotFound", err)
	}
	// Re-creating the same table after rollback must succeed cleanly.
	if _, err := db.Exec(`CREATE TABLE ephemeral (id STRING PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE after rollback: %v", err)
	}
}

func TestTxDDLSavepointNestedRollbackAndCommit(t *testing.T) {
	ctx := context.Background()
	database, err := Open(filepath.Join(t.TempDir(), "txddl_sp.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	s, err := database.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `CREATE TABLE t1 (id STRING PRIMARY KEY, a STRING)`, nil); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `INSERT INTO t1 VALUES ('{"id":"1","a":"keep"}')`, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Savepoint(ctx, "sp1"); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `CREATE TABLE t2 (id STRING PRIMARY KEY)`, nil); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `ALTER TABLE t1 ADD COLUMN b INTEGER`, nil); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `INSERT INTO t1 VALUES ('{"id":"2","a":"drop","b":99}')`, nil); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `INSERT INTO t2 VALUES ('{"id":"x"}')`, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.RollbackTo(ctx, "sp1"); err != nil {
		t.Fatal(err)
	}
	// After rollback to sp1: t2 does not exist (and probing it fails the tx until ROLLBACK TO sp1).
	if _, err := s.Prepare(ctx, `SELECT * FROM t2`); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("t2 after ROLLBACK TO sp1 = %v, want ErrTableNotFound", err)
	}
	if err := s.RollbackTo(ctx, "sp1"); err != nil {
		t.Fatalf("second ROLLBACK TO sp1 to recover failed state: %v", err)
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatalf("COMMIT after ROLLBACK TO sp1: %v", err)
	}

	// Verify committed state.
	tables, err := s.Tables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 1 || tables[0].Name != "t1" {
		t.Fatalf("committed tables = %v, want [t1]", tables)
	}
	for _, col := range tables[0].Columns {
		if col.Path == "/b" {
			t.Fatalf("rolled-back column /b leaked into committed schema: %+v", tables[0].Columns)
		}
	}
	rows, err := runtimePrepare(t, s, `SELECT id, a FROM t1`).Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("expected row 1 in t1")
	}
	id, _ := rows.Cell(0).Text()
	a, _ := rows.Cell(1).Text()
	if id != "1" || a != "keep" {
		t.Fatalf("row = (%q, %q), want (1, keep)", id, a)
	}
	if rows.Next() {
		t.Fatal("expected only 1 row in t1")
	}
}

func TestTxDDLCreateThenDropCoalescesNoOp(t *testing.T) {
	db := openTestDB(t)

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`CREATE TABLE scratch (id STRING PRIMARY KEY, val STRING)`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO scratch VALUES ('{"id":"1","val":"temp"}')`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`DROP TABLE scratch`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit coalesced CREATE+DROP: %v", err)
	}
	var cnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM scratch`).Scan(&cnt); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("SELECT dropped scratch = %v, want ErrTableNotFound", err)
	}
}

func TestTxDDLAlterAndCreateIndexCommitAndRollback(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE users (id STRING PRIMARY KEY, name STRING)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO users VALUES ('{"id":"u1","name":"alice"}')`); err != nil {
		t.Fatal(err)
	}

	// Rollback path.
	tx1, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Exec(`ALTER TABLE users ADD COLUMN email STRING`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Exec(`CREATE UNIQUE INDEX users_email_uq ON users (email)`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Exec(`INSERT INTO users VALUES ('{"id":"u2","name":"bob","email":"b@example.com"}')`); err != nil {
		t.Fatal(err)
	}
	if err := tx1.Rollback(); err != nil {
		t.Fatal(err)
	}
	// Rolled back: email column and index do not exist, u2 does not exist.
	var cnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM users`).Scan(&cnt); err != nil {
		t.Fatal(err)
	}
	if cnt != 1 {
		t.Fatalf("count after rollback = %d, want 1", cnt)
	}
	if _, err := db.Exec(`DROP INDEX users_email_uq ON users`); !errors.Is(err, ErrIndexNotFound) {
		t.Fatalf("DROP rolled-back index = %v, want ErrIndexNotFound", err)
	}

	// Commit path.
	tx2, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Exec(`ALTER TABLE users ADD COLUMN email STRING`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Exec(`CREATE UNIQUE INDEX users_email_uq ON users (email)`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Exec(`INSERT INTO users VALUES ('{"id":"u2","name":"bob","email":"b@example.com"}')`); err != nil {
		t.Fatal(err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("commit ALTER + CREATE UNIQUE INDEX: %v", err)
	}
	// Duplicate email must now fail with ErrUniqueConstraint.
	if _, err := db.Exec(`INSERT INTO users VALUES ('{"id":"u3","name":"carol","email":"b@example.com"}')`); !errors.Is(err, ErrUniqueConstraint) {
		t.Fatalf("duplicate email insert = %v, want ErrUniqueConstraint", err)
	}
}

func TestTxDDLViewsAndSequencesCommitAndRollback(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE base (id INTEGER PRIMARY KEY, label STRING)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO base VALUES ('{"id":1,"label":"one"}')`); err != nil {
		t.Fatal(err)
	}

	// Rollback view + sequence DDL.
	tx1, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Exec(`CREATE VIEW base_v AS SELECT id, label FROM base`); err != nil {
		t.Fatalf("CREATE VIEW in tx: %v", err)
	}
	if _, err := tx1.Exec(`CREATE SEQUENCE seq_tx START 100 INCREMENT 5`); err != nil {
		t.Fatalf("CREATE SEQUENCE in tx: %v", err)
	}
	var label string
	if err := tx1.QueryRow(`SELECT label FROM base_v WHERE id = 1`).Scan(&label); err != nil {
		t.Fatalf("SELECT from uncommitted view: %v", err)
	}
	if label != "one" {
		t.Fatalf("view label = %q, want one", label)
	}
	var seqVal int64
	if err := tx1.QueryRow(`SELECT nextval('seq_tx')`).Scan(&seqVal); err != nil {
		t.Fatalf("nextval uncommitted sequence: %v", err)
	}
	if seqVal != 100 {
		t.Fatalf("nextval = %d, want 100", seqVal)
	}
	if err := tx1.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT label FROM base_v`).Scan(&label); err == nil {
		t.Fatal("expected rolled-back view to be absent")
	}
	if err := db.QueryRow(`SELECT nextval('seq_tx')`).Scan(&seqVal); !errors.Is(err, ErrSequenceNotFound) {
		t.Fatalf("rolled-back sequence nextval = %v, want ErrSequenceNotFound", err)
	}

	// Commit view + sequence DDL.
	tx2, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Exec(`CREATE VIEW base_v AS SELECT id, label FROM base`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Exec(`CREATE SEQUENCE seq_tx START 10 INCREMENT 2`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Exec(`ALTER SEQUENCE seq_tx INCREMENT 3`); err != nil {
		t.Fatal(err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("commit view + sequence DDL: %v", err)
	}
	if err := db.QueryRow(`SELECT label FROM base_v WHERE id = 1`).Scan(&label); err != nil {
		t.Fatalf("SELECT committed view: %v", err)
	}
	if err := db.QueryRow(`SELECT nextval('seq_tx')`).Scan(&seqVal); err != nil {
		t.Fatalf("nextval committed sequence: %v", err)
	}
	if seqVal != 10 {
		t.Fatalf("first committed nextval = %d, want 10", seqVal)
	}
	if err := db.QueryRow(`SELECT nextval('seq_tx')`).Scan(&seqVal); err != nil {
		t.Fatalf("second committed nextval: %v", err)
	}
	if seqVal != 13 {
		t.Fatalf("second committed nextval = %d, want 13", seqVal)
	}
}

func TestTxDDLConcurrentSchemaConflictReturns40001(t *testing.T) {
	ctx := context.Background()
	database, err := Open(filepath.Join(t.TempDir(), "txddl_conflict.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	s1, err := database.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2, err := database.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if err := testRuntimeExec(s1, `CREATE TABLE docs (id STRING PRIMARY KEY)`, nil); err != nil {
		t.Fatal(err)
	}
	// Both s1 and s2 begin transactions and alter docs concurrently.
	if err := s1.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s2.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s1, `ALTER TABLE docs ADD COLUMN a INTEGER`, nil); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s2, `ALTER TABLE docs ADD COLUMN b INTEGER`, nil); err != nil {
		t.Fatal(err)
	}
	if err := s1.Commit(ctx); err != nil {
		t.Fatalf("first DDL tx commit failed: %v", err)
	}
	if err := s2.Commit(ctx); !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf("concurrent DDL tx commit = %v, want ErrTransactionConflict", err)
	}
}

func TestTxDDLReadOnlyTransactionRefusesAllDDL(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE docs (id STRING PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE VIEW docs_v AS SELECT id FROM docs`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE SEQUENCE docs_seq`); err != nil {
		t.Fatal(err)
	}
	stmts := []string{
		`CREATE TABLE nope (id STRING PRIMARY KEY)`,
		`ALTER TABLE docs ADD COLUMN x INTEGER`,
		`CREATE INDEX docs_x ON docs (x)`,
		`TRUNCATE docs`,
		`DROP TABLE docs`,
		`CREATE VIEW v2 AS SELECT id FROM docs`,
		`DROP VIEW docs_v`,
		`CREATE SEQUENCE s2`,
		`ALTER SEQUENCE docs_seq INCREMENT 2`,
		`DROP SEQUENCE docs_seq`,
	}
	for _, q := range stmts {
		tx, err := db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(q); !errors.Is(err, ErrReadOnlyTransaction) {
			_ = tx.Rollback()
			t.Fatalf("READ ONLY %q = %v, want ErrReadOnlyTransaction", q, err)
		}
		_ = tx.Rollback()
	}
}

func TestTxDDLPreDDLSavepointRollbackCommitPreservesIncarnationAndCompositePK(t *testing.T) {
	ctx := context.Background()
	database, err := Open(filepath.Join(t.TempDir(), "txddl_preddl_sp.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	s, err := database.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := testRuntimeExec(s, `CREATE TABLE items (a INTEGER NOT NULL, b INTEGER NOT NULL, v INTEGER, PRIMARY KEY (a, b))`, nil); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `INSERT INTO items (a, b, v) VALUES (1, 2, 10)`, nil); err != nil {
		t.Fatal(err)
	}

	if err := s.Begin(ctx, TxOptions{Isolation: IsolationRepeatableRead}); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `UPDATE items SET v = 20 WHERE a = 1 AND b = 2`, nil); err != nil {
		t.Fatal(err)
	}
	// Savepoint created BEFORE any DDL (t.ddl == nil, opCount == 0).
	if err := s.Savepoint(ctx, "before_ddl"); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `CREATE TABLE tmp_ddl (id INTEGER PRIMARY KEY)`, nil); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `ALTER TABLE items ADD COLUMN c INTEGER`, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.RollbackTo(ctx, "before_ddl"); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatalf("COMMIT after rolling back to pre-DDL savepoint failed: %v", err)
	}

	tables, err := s.Tables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 1 || tables[0].Name != "items" {
		t.Fatalf("committed tables = %v, want [items]", tables)
	}
	for _, col := range tables[0].Columns {
		if col.Path == "/c" {
			t.Fatalf("rolled-back column /c leaked: %+v", tables[0].Columns)
		}
	}
	rows, err := runtimePrepare(t, s, `SELECT v FROM items WHERE a = 1 AND b = 2`).Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("missing committed row (1, 2)")
	}
	gotV, ok := rows.Cell(0).Int64()
	if !ok || gotV != 20 {
		t.Fatalf("committed v = (%d, %v), want 20", gotV, ok)
	}
}

func TestTxDDLPreDDLSavepointPreservesSerializableReadSet(t *testing.T) {
	ctx := context.Background()
	database, err := Open(filepath.Join(t.TempDir(), "txddl_ssi_sp.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	s1, err := database.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2, err := database.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if err := testRuntimeExec(s1, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`, nil); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s1, `CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER)`, nil); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s1, `INSERT INTO t (id, v) VALUES (1, 10)`, nil); err != nil {
		t.Fatal(err)
	}

	if err := s1.Begin(ctx, TxOptions{Isolation: IsolationSerializable}); err != nil {
		t.Fatal(err)
	}
	rows, err := runtimePrepare(t, s1, `SELECT v FROM t WHERE id = 1`).Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
	}
	_ = rows.Close()

	if err := s1.Savepoint(ctx, "sp"); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s1, `CREATE TABLE scratch (id INTEGER PRIMARY KEY)`, nil); err != nil {
		t.Fatal(err)
	}
	if err := s1.RollbackTo(ctx, "sp"); err != nil {
		t.Fatal(err)
	}

	// Concurrent commit mutates the row s1 read before the DDL savepoint.
	if err := testRuntimeExec(s2, `UPDATE t SET v = 99 WHERE id = 1`, nil); err != nil {
		t.Fatal(err)
	}
	// s1 writes an unrelated table and must still detect the SSI conflict.
	if err := testRuntimeExec(s1, `INSERT INTO u (id, v) VALUES (1, 1)`, nil); err != nil {
		t.Fatal(err)
	}
	if err := s1.Commit(ctx); !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf("SERIALIZABLE commit after DDL savepoint rollback = %v, want ErrTransactionConflict", err)
	}
}

func TestTxDDLStageCreateMaterializedViewSpillNoDeadlock(t *testing.T) {
	ctx := context.Background()
	database, err := Open(filepath.Join(t.TempDir(), "txddl_mv_spill.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	s, err := database.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := testRuntimeExec(s, `CREATE TABLE src (id INTEGER PRIMARY KEY, v INTEGER)`, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `INSERT INTO src (id, v) VALUES (1, 1)`, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Savepoint(ctx, "sp"); err != nil {
		t.Fatal(err)
	}
	// Mark src's write set as spilled so prepareSavepointsForDDL returns errSpilledWriteSetClone.
	txPtr := s.conn.tx
	st := txPtr.tables.get("src")
	if st == nil {
		t.Fatal("missing txTable for src")
	}
	sp, err := openTxSpill(database.connector.db.path)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	set, err := sp.NewSet()
	if err != nil {
		t.Fatal(err)
	}
	st.writes.SetSpill(set, 0)

	err = testRuntimeExec(s, `CREATE MATERIALIZED VIEW mv AS SELECT id, v FROM src`, nil)
	if !errors.Is(err, errSpilledWriteSetClone) {
		st.writes.SetSpill(nil, 0)
		_ = s.Rollback(ctx)
		t.Fatalf("CREATE MATERIALIZED VIEW with spilled write set = %v, want errSpilledWriteSetClone", err)
	}
	st.writes.SetSpill(nil, 0)
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Verify d.mu was properly unlocked (write lock succeeds immediately without deadlocking).
	database.connector.db.mu.Lock()
	database.connector.db.mu.Unlock()
}

func TestTxDDLCommitDrainsPendingConflicts(t *testing.T) {
	ctx := context.Background()
	database, err := Open(filepath.Join(t.TempDir(), "txddl_pending_conflicts.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	s, err := database.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := testRuntimeExec(s, `CREATE TABLE docs (id STRING PRIMARY KEY, v INTEGER)`, nil); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `INSERT INTO docs VALUES ('{"id":"k1","v":1}')`, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ctx, TxOptions{Isolation: IsolationSerializable}); err != nil {
		t.Fatal(err)
	}
	rows, err := runtimePrepare(t, s, `SELECT v FROM docs WHERE id = 'k1'`).Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
	}
	_ = rows.Close()
	if err := testRuntimeExec(s, `CREATE TABLE other (id STRING PRIMARY KEY)`, nil); err != nil {
		t.Fatal(err)
	}

	// Simulate an undrained point-commit conflict key queued on docs using the
	// exact encoded key tracked in docs' serializable read set.
	d := database.connector.db
	tbl := d.tables.get("docs")
	readState := s.conn.tx.tables.get("docs")
	if readState == nil || len(readState.serialReadOrder) == 0 {
		t.Fatalf("expected docs serializable read key, got state=%v", readState)
	}
	d.enqueuePendingConflict(tbl, []byte(readState.serialReadOrder[0]), nil, 0)

	if err := s.Commit(ctx); !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf("commitWithDDL with undrained pending conflict = %v, want ErrTransactionConflict", err)
	}
}

func TestTxTryCommitSinglePointRLockPendingAtomicFallback(t *testing.T) {
	ctx := context.Background()
	database, err := Open(filepath.Join(t.TempDir(), "tx_pending_atomic.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	s, err := database.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := testRuntimeExec(s, `CREATE TABLE kv (id INTEGER PRIMARY KEY, v INTEGER)`, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ctx, TxOptions{Isolation: IsolationReadCommitted}); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(s, `INSERT INTO kv (id, v) VALUES (1, 10)`, nil); err != nil {
		t.Fatal(err)
	}
	txPtr := s.conn.tx
	st := txPtr.tables.get("kv")
	if st == nil || st.conflicts == nil {
		t.Fatal("expected kv txTable with conflict clock")
	}
	st.conflicts.pendingAtomic.Store(1)
	handled, err := txPtr.tryCommitSinglePointRLock("kv")
	if err != nil {
		t.Fatalf("tryCommitSinglePointRLock err = %v", err)
	}
	if handled {
		t.Fatal("tryCommitSinglePointRLock must decline when pendingAtomic != 0")
	}
	if got := st.conflicts.pendingAtomic.Load(); got != 1 {
		t.Fatalf("pendingAtomic was mutated under RLock: got %d, want 1", got)
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatalf("fallback Commit failed: %v", err)
	}
}
