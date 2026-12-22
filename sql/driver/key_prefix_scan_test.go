package driver

import (
	"database/sql"
	"testing"
)

type prefixExec interface {
	Exec(string, ...any) (sql.Result, error)
}

// A write on a key prefix reads the key range, not the table, and the type of
// the operand does not change which rows it selects.
func TestKeyPrefixWritesScanOnlyTheRange(t *testing.T) {
	db, _ := openFKTestDB(t)
	db.SetMaxOpenConns(1)
	mustExecFK(t, db, `CREATE TABLE k (a INTEGER, b INTEGER, v INTEGER, PRIMARY KEY (a, b))`)
	mustExecFK(t, db, `INSERT INTO k (a, b, v) VALUES (2, 1, 0), (3, 1, 0), (3, 2, 0), (30, 1, 0)`)
	stored := bulkTableTable(t, bulkTestDatabase(t, db), "k")
	run := func(x prefixExec, query string, args ...any) {
		t.Helper()
		before := stored.Stats().SnapshotFullScanCalls
		r, err := x.Exec(query, args...)
		if err != nil {
			t.Errorf("%s %v: %v", query, args, err)
			return
		}
		if n, _ := r.RowsAffected(); n != 2 {
			t.Errorf("%s %v (%T): %d rows, want 2", query, args, x, n)
		}
		if n := stored.Stats().SnapshotFullScanCalls - before; n != 0 {
			t.Errorf("%s %v (%T): %d full scans", query, args, x, n)
		}
	}
	all := func(x prefixExec) {
		t.Helper()
		run(x, `UPDATE k SET v = v + 1 WHERE a = 3`)
		run(x, `UPDATE k SET v = v + 1 WHERE a = '3'`)
		run(x, `UPDATE k SET v = v + 1 WHERE a = 3.0`)
		run(x, `UPDATE k SET v = v + 1 WHERE a BETWEEN 3 AND 29`)
		for _, arg := range []any{int64(3), "3", 3.0, []byte("3")} {
			run(x, `UPDATE k SET v = v + 1 WHERE a = $1`, arg)
		}
	}
	all(db)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	all(tx)
	run(tx, `DELETE FROM k WHERE a = 3`)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	run(db, `DELETE FROM k WHERE a = 3`)
}

// A table created by the transaction itself, also after a rollback to a
// savepoint, has the same key.
func TestKeyPrefixWritesInTheCreatingTransaction(t *testing.T) {
	db, _ := openFKTestDB(t)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	exec := func(query string, want int64) {
		t.Helper()
		r, err := tx.Exec(query)
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		if n, _ := r.RowsAffected(); n != want {
			t.Errorf("%s: %d rows, want %d", query, n, want)
		}
	}
	exec(`CREATE TABLE k (a INTEGER, b INTEGER, v INTEGER, PRIMARY KEY (a, b))`, 0)
	exec(`INSERT INTO k (a, b, v) VALUES (2, 1, 0), (3, 1, 0), (3, 2, 0)`, 3)
	exec(`UPDATE k SET v = 1 WHERE a = 3`, 2)
	exec(`SAVEPOINT s`, 0)
	exec(`ALTER TABLE k ADD COLUMN w INTEGER`, 0)
	exec(`DELETE FROM k WHERE a = 3`, 2)
	exec(`ROLLBACK TO SAVEPOINT s`, 0)
	exec(`UPDATE k SET v = 1 WHERE a = 3`, 2)
	exec(`DELETE FROM k WHERE a = 3`, 2)
}
