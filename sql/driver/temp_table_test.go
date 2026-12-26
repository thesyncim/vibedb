package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func openTempTestDB(t *testing.T) (*stdsql.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "temp_test.db")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	db.SetMaxOpenConns(8)
	t.Cleanup(func() { _ = db.Close() })
	return db, path
}

func TestTempTableMultiSessionIsolation(t *testing.T) {
	ctx := context.Background()
	db, _ := openTempTestDB(t)

	connA, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("connA: %v", err)
	}
	defer connA.Close()

	connB, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("connB: %v", err)
	}
	defer connB.Close()

	// Session A creates temp table scratch.
	if _, err := connA.ExecContext(ctx, `CREATE TEMP TABLE scratch (id INT PRIMARY KEY, owner TEXT)`); err != nil {
		t.Fatalf("connA create temp: %v", err)
	}
	if _, err := connA.ExecContext(ctx, `INSERT INTO scratch (id, owner) VALUES (1, 'A')`); err != nil {
		t.Fatalf("connA insert: %v", err)
	}

	// Session B cannot see Session A's temp table.
	if _, err := connB.QueryContext(ctx, `SELECT id FROM scratch`); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("connB select missing temp = %v, want ErrTableNotFound", err)
	}

	// Session B can independently create its own temp table with the exact same name and different schema.
	if _, err := connB.ExecContext(ctx, `CREATE TEMPORARY TABLE scratch (id INT PRIMARY KEY, score INT)`); err != nil {
		t.Fatalf("connB create temp: %v", err)
	}
	if _, err := connB.ExecContext(ctx, `INSERT INTO scratch (id, score) VALUES (1, 99)`); err != nil {
		t.Fatalf("connB insert: %v", err)
	}

	var ownerA string
	if err := connA.QueryRowContext(ctx, `SELECT owner FROM scratch WHERE id = 1`).Scan(&ownerA); err != nil || ownerA != "A" {
		t.Fatalf("connA read = (%q, %v), want ('A', nil)", ownerA, err)
	}
	var scoreB int
	if err := connB.QueryRowContext(ctx, `SELECT score FROM scratch WHERE id = 1`).Scan(&scoreB); err != nil || scoreB != 99 {
		t.Fatalf("connB read = (%d, %v), want (99, nil)", scoreB, err)
	}
}

func TestTempTableShadowsPermanentTable(t *testing.T) {
	ctx := context.Background()
	db, _ := openTempTestDB(t)

	if _, err := db.ExecContext(ctx, `CREATE TABLE items (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create perm items: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO items (id, name) VALUES (1, 'perm-1'), (2, 'perm-2')`); err != nil {
		t.Fatalf("seed perm items: %v", err)
	}

	connA, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("connA: %v", err)
	}
	defer connA.Close()

	connB, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("connB: %v", err)
	}
	defer connB.Close()

	// Session A creates temp table with same name "items", shadowing permanent "items".
	if _, err := connA.ExecContext(ctx, `CREATE TEMP TABLE items (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create temp items: %v", err)
	}
	if _, err := connA.ExecContext(ctx, `INSERT INTO items (id, name) VALUES (10, 'temp-10')`); err != nil {
		t.Fatalf("insert temp items: %v", err)
	}

	// Session A reads only the temp row; Session B still reads the 2 permanent rows.
	var countA int
	if err := connA.QueryRowContext(ctx, `SELECT COUNT(*) FROM items`).Scan(&countA); err != nil || countA != 1 {
		t.Fatalf("connA count = (%d, %v), want (1, nil)", countA, err)
	}
	var countB int
	if err := connB.QueryRowContext(ctx, `SELECT COUNT(*) FROM items`).Scan(&countB); err != nil || countB != 2 {
		t.Fatalf("connB count = (%d, %v), want (2, nil)", countB, err)
	}

	// UPDATE, DELETE, TRUNCATE, ALTER TABLE, CREATE INDEX, DROP INDEX all target temp items.
	if _, err := connA.ExecContext(ctx, `UPDATE items SET name = 'temp-10-updated' WHERE id = 10`); err != nil {
		t.Fatalf("update temp items: %v", err)
	}
	if _, err := connA.ExecContext(ctx, `ALTER TABLE items ADD COLUMN tag TEXT DEFAULT 'v1'`); err != nil {
		t.Fatalf("alter temp items: %v", err)
	}
	if _, err := connA.ExecContext(ctx, `CREATE UNIQUE INDEX idx_temp_items_name ON items (name)`); err != nil {
		t.Fatalf("create unique index on temp: %v", err)
	}
	if _, err := connA.ExecContext(ctx, `INSERT INTO items (id, name) VALUES (11, 'temp-10-updated')`); !errors.Is(err, ErrUniqueConstraint) {
		t.Fatalf("duplicate unique index on temp = %v, want ErrUniqueConstraint", err)
	}
	if _, err := connA.ExecContext(ctx, `DROP INDEX idx_temp_items_name ON items`); err != nil {
		t.Fatalf("drop index on temp: %v", err)
	}
	if _, err := connA.ExecContext(ctx, `TRUNCATE TABLE items`); err != nil {
		t.Fatalf("truncate temp items: %v", err)
	}
	if err := connA.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_temp.items`).Scan(&countA); err != nil || countA != 0 {
		t.Fatalf("connA count after truncate = (%d, %v), want (0, nil)", countA, err)
	}

	// Permanent items is completely untouched!
	if err := connB.QueryRowContext(ctx, `SELECT COUNT(*) FROM items`).Scan(&countB); err != nil || countB != 2 {
		t.Fatalf("connB count after connA truncate = (%d, %v), want (2, nil)", countB, err)
	}

	// DROP TABLE items drops ONLY the temp table; permanent items becomes visible again to Session A!
	if _, err := connA.ExecContext(ctx, `DROP TABLE items`); err != nil {
		t.Fatalf("drop temp items: %v", err)
	}
	if err := connA.QueryRowContext(ctx, `SELECT COUNT(*) FROM items`).Scan(&countA); err != nil || countA != 2 {
		t.Fatalf("connA count after drop temp = (%d, %v), want (2, nil)", countA, err)
	}
	// Explicit pg_temp.items now fails with ErrTableNotFound.
	if _, err := connA.QueryContext(ctx, `SELECT id FROM pg_temp.items`); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("pg_temp.items after drop = %v, want ErrTableNotFound", err)
	}
}

func TestTempTableOnCommitModes(t *testing.T) {
	ctx := context.Background()
	db, _ := openTempTestDB(t)

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer conn.Close()

	// 1. ON COMMIT PRESERVE ROWS (default)
	tx1, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `CREATE TEMP TABLE t_preserve (id INT PRIMARY KEY, v TEXT) ON COMMIT PRESERVE ROWS`); err != nil {
		t.Fatalf("create t_preserve: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `INSERT INTO t_preserve (id, v) VALUES (1, 'keep')`); err != nil {
		t.Fatalf("insert t_preserve: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("commit tx1: %v", err)
	}
	var v string
	if err := conn.QueryRowContext(ctx, `SELECT v FROM t_preserve WHERE id = 1`).Scan(&v); err != nil || v != "keep" {
		t.Fatalf("t_preserve after commit = (%q, %v), want ('keep', nil)", v, err)
	}

	// 2. ON COMMIT DELETE ROWS
	tx2, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `CREATE TEMP TABLE t_delete (id INT PRIMARY KEY, v TEXT) ON COMMIT DELETE ROWS`); err != nil {
		t.Fatalf("create t_delete: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `INSERT INTO t_delete (id, v) VALUES (1, 'ephemeral'), (2, 'gone')`); err != nil {
		t.Fatalf("insert t_delete: %v", err)
	}
	var inTxCount int
	if err := tx2.QueryRowContext(ctx, `SELECT COUNT(*) FROM t_delete`).Scan(&inTxCount); err != nil || inTxCount != 2 {
		t.Fatalf("t_delete in tx = (%d, %v), want (2, nil)", inTxCount, err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("commit tx2: %v", err)
	}
	// After commit, table still exists with 0 rows.
	var afterCount int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM t_delete`).Scan(&afterCount); err != nil || afterCount != 0 {
		t.Fatalf("t_delete after commit = (%d, %v), want (0, nil)", afterCount, err)
	}
	// Reusable in a subsequent transaction:
	tx2b, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx2b: %v", err)
	}
	if _, err := tx2b.ExecContext(ctx, `INSERT INTO t_delete (id, v) VALUES (3, 'second')`); err != nil {
		t.Fatalf("insert tx2b: %v", err)
	}
	if err := tx2b.QueryRowContext(ctx, `SELECT COUNT(*) FROM t_delete`).Scan(&inTxCount); err != nil || inTxCount != 1 {
		t.Fatalf("t_delete in tx2b = (%d, %v), want (1, nil)", inTxCount, err)
	}
	if err := tx2b.Commit(); err != nil {
		t.Fatalf("commit tx2b: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM t_delete`).Scan(&afterCount); err != nil || afterCount != 0 {
		t.Fatalf("t_delete after tx2b commit = (%d, %v), want (0, nil)", afterCount, err)
	}

	// 3. ON COMMIT DROP inside transaction
	tx3, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx3: %v", err)
	}
	if _, err := tx3.ExecContext(ctx, `CREATE TEMP TABLE t_drop (id INT PRIMARY KEY, v TEXT) ON COMMIT DROP`); err != nil {
		t.Fatalf("create t_drop: %v", err)
	}
	if _, err := tx3.ExecContext(ctx, `INSERT INTO t_drop (id, v) VALUES (1, 'temp')`); err != nil {
		t.Fatalf("insert t_drop: %v", err)
	}
	if err := tx3.QueryRowContext(ctx, `SELECT v FROM t_drop WHERE id = 1`).Scan(&v); err != nil || v != "temp" {
		t.Fatalf("t_drop in tx = (%q, %v), want ('temp', nil)", v, err)
	}
	if err := tx3.Commit(); err != nil {
		t.Fatalf("commit tx3: %v", err)
	}
	if _, err := conn.QueryContext(ctx, `SELECT id FROM t_drop`); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("t_drop after commit = %v, want ErrTableNotFound", err)
	}

	// 4. Autocommit ON COMMIT DROP drops immediately after statement completes.
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE t_auto_drop (id INT PRIMARY KEY) ON COMMIT DROP`); err != nil {
		t.Fatalf("autocommit create t_auto_drop: %v", err)
	}
	if _, err := conn.QueryContext(ctx, `SELECT id FROM t_auto_drop`); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("t_auto_drop after autocommit = %v, want ErrTableNotFound", err)
	}
}

func TestTempTableRollbackAndSavepoints(t *testing.T) {
	ctx := context.Background()
	db, _ := openTempTestDB(t)

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer conn.Close()

	// 1. ROLLBACK undoes CREATE TEMP TABLE created inside tx (including when temps was lazily initialized after SAVEPOINT!).
	tx1, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `SAVEPOINT before_any_temp`); err != nil {
		t.Fatalf("savepoint before_any_temp: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `CREATE TEMP TABLE late_t (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create late_t: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `INSERT INTO late_t (id) VALUES (1)`); err != nil {
		t.Fatalf("insert late_t: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `ROLLBACK TO SAVEPOINT before_any_temp`); err != nil {
		t.Fatalf("rollback to before_any_temp: %v", err)
	}
	if _, err := tx1.QueryContext(ctx, `SELECT id FROM late_t`); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("late_t after rollback to savepoint = %v, want ErrTableNotFound", err)
	}
	if err := tx1.Rollback(); err != nil {
		t.Fatalf("rollback tx1: %v", err)
	}

	// 2. Full nested savepoint & rollback test across DML and DDL.
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE base_t (id INT PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("create base_t: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO base_t (id, v) VALUES (1, 'orig')`); err != nil {
		t.Fatalf("seed base_t: %v", err)
	}

	tx2, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `INSERT INTO base_t (id, v) VALUES (2, 'kept')`); err != nil {
		t.Fatalf("insert 2: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
		t.Fatalf("savepoint sp1: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `UPDATE base_t SET v = 'mutated' WHERE id = 1`); err != nil {
		t.Fatalf("update 1: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `CREATE TEMP TABLE inner_t (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create inner_t: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `DROP TABLE base_t`); err != nil {
		t.Fatalf("drop base_t: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatalf("rollback to sp1: %v", err)
	}
	// base_t is back with row 1='orig' and row 2='kept'; inner_t is gone!
	if _, err := tx2.QueryContext(ctx, `SELECT id FROM inner_t`); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("inner_t after rollback to sp1 = %v, want ErrTableNotFound", err)
	}
	var v1 string
	if err := tx2.QueryRowContext(ctx, `SELECT v FROM base_t WHERE id = 1`).Scan(&v1); err != nil || v1 != "orig" {
		t.Fatalf("base_t id=1 after sp1 rollback = (%q, %v), want ('orig', nil)", v1, err)
	}
	if _, err := tx2.ExecContext(ctx, `RELEASE SAVEPOINT sp1`); err != nil {
		t.Fatalf("release sp1: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("commit tx2: %v", err)
	}

	var cnt int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM base_t`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("base_t count after commit = (%d, %v), want (2, nil)", cnt, err)
	}

	// 3. Full transaction ROLLBACK restores pre-transaction state after TRUNCATE/DROP.
	tx3, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx3: %v", err)
	}
	if _, err := tx3.ExecContext(ctx, `TRUNCATE TABLE base_t`); err != nil {
		t.Fatalf("truncate base_t in tx3: %v", err)
	}
	if err := tx3.Rollback(); err != nil {
		t.Fatalf("rollback tx3: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM base_t`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("base_t count after tx3 rollback = (%d, %v), want (2, nil)", cnt, err)
	}

	// 4. Read-only transaction rejects CREATE TEMP TABLE.
	txRO, err := conn.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin ro: %v", err)
	}
	if _, err := txRO.ExecContext(ctx, `CREATE TEMP TABLE ro_t (id INT PRIMARY KEY)`); !errors.Is(err, ErrReadOnlyTransaction) {
		t.Fatalf("create temp in read-only tx = %v, want ErrReadOnlyTransaction", err)
	}
	_ = txRO.Rollback()
}

func TestTempTableFeaturesConstraintsJoinsAndETL(t *testing.T) {
	ctx := context.Background()
	db, _ := openTempTestDB(t)

	// Permanent table for joins and ETL.
	if _, err := db.ExecContext(ctx, `CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL)`); err != nil {
		t.Fatalf("create users: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob')`); err != nil {
		t.Fatalf("seed users: %v", err)
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer conn.Close()

	// 1. SERIAL + DEFAULT + CHECK + UNIQUE + RETURNING + ON CONFLICT + Composite PK + No PK.
	if _, err := conn.ExecContext(ctx, `
		CREATE TEMP TABLE events (
			id SERIAL PRIMARY KEY,
			user_id INT NOT NULL,
			code TEXT UNIQUE,
			score INT DEFAULT 10 CHECK (score >= 0)
		)
	`); err != nil {
		t.Fatalf("create events: %v", err)
	}
	var retID, retScore int
	if err := conn.QueryRowContext(ctx, `INSERT INTO events (user_id, code) VALUES (1, 'c1') RETURNING id, score`).Scan(&retID, &retScore); err != nil {
		t.Fatalf("insert events returning: %v", err)
	}
	if retID != 1 || retScore != 10 {
		t.Fatalf("returning = (%d, %d), want (1, 10)", retID, retScore)
	}
	// CHECK violation rejected cleanly.
	if _, err := conn.ExecContext(ctx, `INSERT INTO events (user_id, code, score) VALUES (2, 'c2', -5)`); !errors.Is(err, ErrCheckViolation) {
		t.Fatalf("negative score = %v, want ErrCheckViolation", err)
	}
	// UNIQUE violation rejected cleanly.
	if _, err := conn.ExecContext(ctx, `INSERT INTO events (user_id, code) VALUES (2, 'c1')`); !errors.Is(err, ErrUniqueConstraint) {
		t.Fatalf("dup code = %v, want ErrUniqueConstraint", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO events (user_id, code, score) VALUES (2, 'c2', 25)`); err != nil {
		t.Fatalf("insert second event: %v", err)
	}

	// 2. JOIN permanent table with temp table.
	rows, err := conn.QueryContext(ctx, `
		SELECT u.name, e.score
		FROM users u
		JOIN events e ON u.id = e.user_id
		ORDER BY u.id
	`)
	if err != nil {
		t.Fatalf("join users + events: %v", err)
	}
	type pair struct {
		name  string
		score int
	}
	var got []pair
	for rows.Next() {
		var p pair
		if err := rows.Scan(&p.name, &p.score); err != nil {
			t.Fatalf("scan join: %v", err)
		}
		got = append(got, p)
	}
	rows.Close()
	if len(got) != 2 || got[0] != (pair{"alice", 10}) || got[1] != (pair{"bob", 25}) {
		t.Fatalf("join result = %+v, want [{alice 10} {bob 25}]", got)
	}

	// 3. Staging ETL: INSERT INTO permanent_table SELECT ... FROM temp_table
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE staged_users (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create staged_users: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO staged_users (id, name) VALUES (3, 'carol'), (4, 'dave')`); err != nil {
		t.Fatalf("seed staged_users: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO users (id, name) SELECT id, name FROM staged_users ORDER BY id`); err != nil {
		t.Fatalf("ETL insert perm from temp: %v", err)
	}
	var userCount int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM users`).Scan(&userCount); err != nil || userCount != 4 {
		t.Fatalf("users count after ETL = (%d, %v), want (4, nil)", userCount, err)
	}

	// 4. Export pattern: CREATE TEMP TABLE ... AS SELECT ... from permanent table.
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE user_export AS SELECT id, name FROM users ORDER BY id`); err != nil {
		t.Fatalf("CTAS temp from perm: %v", err)
	}
	var exportCount int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM user_export`).Scan(&exportCount); err != nil || exportCount != 4 {
		t.Fatalf("user_export count = (%d, %v), want (4, nil)", exportCount, err)
	}

	// 5. Temp table without PRIMARY KEY (duplicate rows, UPDATE, DELETE).
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE bag (k TEXT, v INT)`); err != nil {
		t.Fatalf("create no-pk temp table: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO bag (k, v) VALUES ('a', 1), ('a', 1), ('b', 2)`); err != nil {
		t.Fatalf("insert dup rows into no-pk temp: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE bag SET v = v + 10 WHERE k = 'a'`); err != nil {
		t.Fatalf("update no-pk temp: %v", err)
	}
	var sumA int
	if err := conn.QueryRowContext(ctx, `SELECT SUM(v) FROM bag WHERE k = 'a'`).Scan(&sumA); err != nil || sumA != 22 {
		t.Fatalf("sum(v) for k='a' = (%d, %v), want (22, nil)", sumA, err)
	}
	if _, err := conn.ExecContext(ctx, `DELETE FROM bag WHERE k = 'a'`); err != nil {
		t.Fatalf("delete no-pk temp: %v", err)
	}
	var rem int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM bag`).Scan(&rem); err != nil || rem != 1 {
		t.Fatalf("bag remaining = (%d, %v), want (1, nil)", rem, err)
	}

	// 6. Composite PK + ON CONFLICT DO UPDATE on temp table.
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE comp (a INT, b INT, val TEXT, PRIMARY KEY (a, b))`); err != nil {
		t.Fatalf("create comp: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO comp (a, b, val) VALUES (1, 2, 'first')`); err != nil {
		t.Fatalf("insert comp: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO comp (a, b, val) VALUES (1, 2, 'second') ON CONFLICT (a, b) DO UPDATE SET val = EXCLUDED.val`); err != nil {
		t.Fatalf("upsert comp: %v", err)
	}
	var compVal string
	if err := conn.QueryRowContext(ctx, `SELECT val FROM comp WHERE a = 1 AND b = 2`).Scan(&compVal); err != nil || compVal != "second" {
		t.Fatalf("comp val = (%q, %v), want ('second', nil)", compVal, err)
	}
}

func TestTempTableSessionCloseCleanup(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "session_close.db")
	db, err := Open(path)
	if err != nil {
		t.Fatalf("driver.Open: %v", err)
	}
	defer db.Close()

	s1, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession 1: %v", err)
	}
	p, err := s1.Prepare(ctx, `CREATE TEMP TABLE ephemeral (id INT PRIMARY KEY, data TEXT)`)
	if err != nil {
		t.Fatalf("prepare create temp: %v", err)
	}
	if _, err := p.Exec(ctx, nil); err != nil {
		t.Fatalf("exec create temp: %v", err)
	}
	_ = p.Close()
	if !s1.HasTempTable("ephemeral") {
		t.Fatal("expected s1.HasTempTable(ephemeral) == true")
	}
	// Close session -> temp catalog must be torn down.
	if err := s1.Close(); err != nil {
		t.Fatalf("s1.Close: %v", err)
	}
	if s1.HasAnyTempTables() {
		t.Fatal("expected s1.HasAnyTempTables() == false after Close")
	}

	// New session sees no leftover temp tables and zero permanent tables.
	s2, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession 2: %v", err)
	}
	defer s2.Close()
	tables, err := s2.Tables(ctx)
	if err != nil {
		t.Fatalf("s2.Tables: %v", err)
	}
	if len(tables) != 0 {
		t.Fatalf("s2.Tables = %+v, want empty", tables)
	}
}

func TestTempTableStandaloneNewTempSession(t *testing.T) {
	ctx := context.Background()
	s := NewTempSession()
	defer s.Close()

	exec := func(sqlText string, args ...any) {
		t.Helper()
		p, err := s.Prepare(ctx, sqlText)
		if err != nil {
			t.Fatalf("Prepare(%q): %v", sqlText, err)
		}
		defer p.Close()
		if _, err := p.Exec(ctx, args); err != nil {
			t.Fatalf("Exec(%q): %v", sqlText, err)
		}
	}

	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	exec(`CREATE TEMP TABLE t (id SERIAL PRIMARY KEY, name TEXT NOT NULL) ON COMMIT DELETE ROWS`)
	exec(`INSERT INTO t (name) VALUES ('one'), ('two')`)
	if err := s.Savepoint(ctx, "sp1"); err != nil {
		t.Fatalf("Savepoint: %v", err)
	}
	exec(`INSERT INTO t (name) VALUES ('three')`)
	if err := s.RollbackTo(ctx, "sp1"); err != nil {
		t.Fatalf("RollbackTo: %v", err)
	}
	docs, ok := s.TempTableDocs("t")
	if !ok || len(docs) != 2 {
		t.Fatalf("TempTableDocs in tx after rollback to sp1 = (%d, %v), want (2, true)", len(docs), ok)
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	// ON COMMIT DELETE ROWS truncated rows on commit while preserving schema.
	docs, ok = s.TempTableDocs("t")
	if !ok || len(docs) != 0 {
		t.Fatalf("TempTableDocs after commit = (%d, %v), want (0, true)", len(docs), ok)
	}
}

func TestTempTableSyntheticKeyAndInjectRowID(t *testing.T) {
	var tbl tempTable
	if got := tbl.nextSyntheticKey(); got != "__row_00000000000000000001" {
		t.Fatalf("first synthetic key = %q, want __row_00000000000000000001", got)
	}
	tbl.nextRowID = 999999
	if got := tbl.nextSyntheticKey(); got != "__row_00000000000001000000" {
		t.Fatalf("millionth synthetic key = %q, want __row_00000000000001000000", got)
	}
	if got := string(injectTempRowID([]byte("{}"), "k1")); got != `{"__vibedb_temp_rowid":"k1"}` {
		t.Fatalf("empty inject = %q", got)
	}
	if got := string(injectTempRowID([]byte(` {"a":1} `), "k2")); got != `{"__vibedb_temp_rowid":"k2","a":1}` {
		t.Fatalf("object inject = %q", got)
	}
	if got := string(injectTempRowID([]byte("[1,2]"), "k3")); got != "[1,2]" {
		t.Fatalf("non-object inject = %q", got)
	}
}

func TestTempTableMultiUniqueIndexReuseAndAmbiguousDropIndex(t *testing.T) {
	ctx := context.Background()
	db, _ := openTempTestDB(t)
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer conn.Close()

	// Multiple unique indexes validated over the same rows must not leak keys across indexes.
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE t1 (id INT PRIMARY KEY, a TEXT, b TEXT)`); err != nil {
		t.Fatalf("create t1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO t1 (id, a, b) VALUES (1, 'x', 'y'), (2, 'y', 'x')`); err != nil {
		t.Fatalf("insert t1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE UNIQUE INDEX uq_a ON t1 (a)`); err != nil {
		t.Fatalf("create uq_a: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE UNIQUE INDEX uq_b ON t1 (b)`); err != nil {
		t.Fatalf("create uq_b: %v", err)
	}

	// Validate both indexes together in one call to exercise bytemap reuse/reset.
	s := NewTempSession()
	defer s.Close()
	for _, q := range []string{
		`CREATE TEMP TABLE m (id INT PRIMARY KEY, a TEXT, b TEXT)`,
		`INSERT INTO m (id, a, b) VALUES (1, 'x', 'y'), (2, 'y', 'x')`,
	} {
		p, err := s.Prepare(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec %q: %v", q, err)
		}
		_ = p.Close()
	}
	tbl := s.conn.lookupTempTable("m")
	idxs := []indexMeta{
		{Name: "uq_a", Paths: []string{"/a"}, Unique: true},
		{Name: "uq_b", Paths: []string{"/b"}, Unique: true},
	}
	if err := validateTempUniqueIndexOverDocs(tbl, idxs, &tbl.rows); err != nil {
		t.Fatalf("expected disjoint unique values across two indexes, got: %v", err)
	}
	// Duplicate on the second index must still be caught.
	p, err := s.Prepare(ctx, `INSERT INTO m (id, a, b) VALUES (3, 'z', 'x')`)
	if err != nil {
		t.Fatalf("prepare dup: %v", err)
	}
	if _, err := p.Exec(ctx, nil); err != nil {
		_ = p.Close()
		t.Fatalf("exec dup: %v", err)
	}
	_ = p.Close()
	if err := validateTempUniqueIndexOverDocs(tbl, idxs, &tbl.rows); !errors.Is(err, ErrUniqueConstraint) {
		t.Fatalf("expected ErrUniqueConstraint on second index, got: %v", err)
	}

	// Ambiguous DROP INDEX across two temp tables without ON <table>.
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE t2 (id INT PRIMARY KEY, c TEXT)`); err != nil {
		t.Fatalf("create t2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE INDEX dup_idx ON t1 (a)`); err != nil {
		t.Fatalf("create dup_idx on t1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE INDEX dup_idx ON t2 (c)`); err != nil {
		t.Fatalf("create dup_idx on t2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `DROP INDEX dup_idx`); !errors.Is(err, ErrIndexAmbiguous) {
		t.Fatalf("ambiguous DROP INDEX = %v, want ErrIndexAmbiguous", err)
	}
	if _, err := conn.ExecContext(ctx, `DROP INDEX dup_idx ON t2`); err != nil {
		t.Fatalf("qualified DROP INDEX = %v", err)
	}
	if _, err := conn.ExecContext(ctx, `DROP INDEX dup_idx`); err != nil {
		t.Fatalf("now-unique DROP INDEX = %v", err)
	}
}

func TestTempTableAlterDefaultGuards(t *testing.T) {
	ctx := context.Background()
	db, _ := openTempTestDB(t)
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `
		CREATE TEMP TABLE td (
			id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			v INT,
			g INT GENERATED ALWAYS AS (v * 2) STORED
		)
	`); err != nil {
		t.Fatalf("create td: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE td ALTER COLUMN v SET DEFAULT 7`); err != nil {
		t.Fatalf("set default v: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE td ALTER COLUMN v DROP DEFAULT`); err != nil {
		t.Fatalf("drop default v: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE td ALTER COLUMN id SET DEFAULT 1`); !errors.Is(err, ErrInvalidTableDefinition) {
		t.Fatalf("identity set default = %v, want ErrInvalidTableDefinition", err)
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE td ALTER COLUMN id DROP DEFAULT`); !errors.Is(err, ErrInvalidTableDefinition) {
		t.Fatalf("identity drop default = %v, want ErrInvalidTableDefinition", err)
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE td ALTER COLUMN g SET DEFAULT 1`); !errors.Is(err, ErrInvalidTableDefinition) {
		t.Fatalf("generated set default = %v, want ErrInvalidTableDefinition", err)
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE td ALTER COLUMN g DROP DEFAULT`); !errors.Is(err, ErrInvalidTableDefinition) {
		t.Fatalf("generated drop default = %v, want ErrInvalidTableDefinition", err)
	}
}

func TestTempTableASSelectErrorLeavesConnUsable(t *testing.T) {
	ctx := context.Background()
	db, _ := openTempTestDB(t)
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE src_rows (id INT PRIMARY KEY, v INT)`); err != nil {
		t.Fatalf("create src_rows: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO src_rows (id, v) VALUES (1, 0)`); err != nil {
		t.Fatalf("insert src_rows: %v", err)
	}
	// Runtime error during row iteration must close both rowset and prepared stmt.
	if _, err := conn.ExecContext(ctx, `CREATE TEMP TABLE bad_ctas AS SELECT 1 / v AS q FROM src_rows`); err == nil {
		t.Fatal("expected division-by-zero error in CREATE TEMP TABLE AS SELECT")
	}
	var got int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM src_rows`).Scan(&got); err != nil || got != 1 {
		t.Fatalf("conn unusable after failed CTAS: (%d, %v), want (1, nil)", got, err)
	}
}
