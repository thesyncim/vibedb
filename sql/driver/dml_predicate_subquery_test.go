package driver

import (
	stdsql "database/sql"
	"path/filepath"
	"testing"
)

// TestDMLPredicateSubqueriesSelectTheRightRows pins UPDATE and DELETE whose
// WHERE reads another relation. The subquery must run against the statement's
// snapshot; it once silently compared against a placeholder value instead.
func TestDMLPredicateSubqueriesSelectTheRightRows(t *testing.T) {
	cases := []struct {
		name, sql string
		args      []any
		want      int64 // sum of (id + 1) over changed or deleted rows
	}{
		{"in", "UPDATE t SET v = 1 WHERE id IN (SELECT id FROM s WHERE id BETWEEN 5 AND 9)", nil, 40},
		{"in params", "UPDATE t SET v = 1 WHERE id IN (SELECT id FROM s WHERE id BETWEEN ? AND ?)", []any{int64(5), int64(9)}, 40},
		{"not in", "UPDATE t SET v = 1 WHERE id NOT IN (SELECT id FROM s WHERE id > 2)", nil, 6},
		{"not in with null", "UPDATE t SET v = 1 WHERE id NOT IN (SELECT n FROM s)", nil, 0},
		{"scalar eq", "UPDATE t SET v = 1 WHERE id = (SELECT max(id) FROM s)", nil, 20},
		{"scalar gt", "UPDATE t SET v = 1 WHERE id > (SELECT max(id) - 3 FROM s)", nil, 57},
		{"computed", "UPDATE t SET v = v + 1 WHERE id IN (SELECT id FROM s WHERE id BETWEEN 5 AND 9)", nil, 40},
		{"and", "UPDATE t SET v = 1 WHERE id < 7 AND id IN (SELECT id FROM s WHERE id > 4)", nil, 13},
		{"or", "UPDATE t SET v = 1 WHERE id = 0 OR id IN (SELECT id FROM s WHERE id = 3)", nil, 5},
		{"self", "UPDATE t SET v = 1 WHERE id IN (SELECT id + 1 FROM t WHERE id < 2)", nil, 5},
		{"exists", "UPDATE t SET v = 1 WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.id AND s.id < 2)", nil, 3},
		{"delete in", "DELETE FROM t WHERE id IN (SELECT id FROM s WHERE id BETWEEN 5 AND 9)", nil, 40},
		{"delete scalar", "DELETE FROM t WHERE id >= (SELECT max(id) - 1 FROM s)", nil, 39},
	}
	for _, mode := range []string{"file", "memory", "transaction"} {
		for _, tc := range cases {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				dsn := ":memory:"
				if mode != "memory" {
					dsn = filepath.Join(t.TempDir(), "catalog.vdb")
				}
				db, err := stdsql.Open("vibedb", dsn)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				mustExec := func(q string, args ...any) {
					t.Helper()
					if _, err := db.Exec(q, args...); err != nil {
						t.Fatalf("%s: %v", q, err)
					}
				}
				mustExec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
				mustExec("CREATE TABLE s (id INTEGER PRIMARY KEY, n INTEGER)")
				for i := int64(0); i < 20; i++ {
					mustExec("INSERT INTO t VALUES (?, 0)", i)
					if i == 19 {
						mustExec("INSERT INTO s VALUES (?, NULL)", i)
					} else {
						mustExec("INSERT INTO s VALUES (?, ?)", i, i)
					}
				}
				var exec interface {
					Exec(string, ...any) (stdsql.Result, error)
				} = db
				var tx *stdsql.Tx
				if mode == "transaction" {
					if tx, err = db.Begin(); err != nil {
						t.Fatal(err)
					}
					exec = tx
				}
				res, err := exec.Exec(tc.sql, tc.args...)
				if err != nil {
					t.Fatal(err)
				}
				if tx != nil {
					if err := tx.Commit(); err != nil {
						t.Fatal(err)
					}
				}
				affected, err := res.RowsAffected()
				if err != nil {
					t.Fatal(err)
				}
				// Changed rows have v = 1; deleted rows are missing. Either way
				// sum(id+1) over untouched rows tells which rows were hit.
				var untouched, count int64
				if err := db.QueryRow("SELECT coalesce(sum(id), 0), count(*) FROM t WHERE v = 0").Scan(&untouched, &count); err != nil {
					t.Fatal(err)
				}
				if got := 210 - untouched - count; got != tc.want {
					t.Fatalf("touched rows sum(id+1) = %d, want %d", got, tc.want)
				}
				if 20-count != affected {
					t.Fatalf("RowsAffected = %d, but %d rows changed", affected, 20-count)
				}
			})
		}
	}
}

// TestDMLPredicateSubquerySeesTransactionWrites checks that the subquery
// reads the transaction's own pending rows.
func TestDMLPredicateSubquerySeesTransactionWrites(t *testing.T) {
	db, err := stdsql.Open("vibedb", filepath.Join(t.TempDir(), "catalog.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
		"CREATE TABLE s (id INTEGER PRIMARY KEY)",
		"INSERT INTO t VALUES (1, 0), (2, 0), (3, 0)",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO s VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	res, err := tx.Exec("DELETE FROM t WHERE id IN (SELECT id FROM s)")
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("deleted %d rows, want 1", n)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var ids int64
	if err := db.QueryRow("SELECT sum(id) FROM t").Scan(&ids); err != nil {
		t.Fatal(err)
	}
	if ids != 4 {
		t.Fatalf("remaining ids sum to %d, want 4", ids)
	}
}
