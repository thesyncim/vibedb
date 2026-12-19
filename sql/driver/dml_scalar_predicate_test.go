package driver_test

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"

	_ "github.com/thesyncim/vibedb/sql/driver"
)

// TestDMLScalarPredicatesSelectTheRightRows pins UPDATE and DELETE whose WHERE
// is a scalar expression over the row. The document filter evaluates path
// predicates only; such a predicate must select exactly the rows a SELECT with
// the same WHERE returns, never every row.
func TestDMLScalarPredicatesSelectTheRightRows(t *testing.T) {
	cases := []struct{ where string }{
		{`id % 7 = 1`},
		{`id + 1 = 5`},
		{`id * 2 > 30`},
		{`length(v) > 2`},
		{`abs(id - 10) < 2`},
		{`id = 3 OR id % 7 = 1`},
		{`id > 4 AND id % 2 = 0`},
		{`id % ? = 1`},
		{`NOT (id % 3 = 0)`},
		{`coalesce(n, 0) + id > 25`},
	}
	for _, mode := range []string{"memory", "file", "transaction"} {
		for _, tc := range cases {
			for _, verb := range []string{"delete", "update"} {
				t.Run(mode+"/"+verb+"/"+tc.where, func(t *testing.T) {
					dsn := ":memory:"
					if mode != "memory" {
						dsn = filepath.Join(t.TempDir(), "a.vdb")
					}
					db, err := sql.Open("vibedb", dsn)
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					mustExec(t, db, `CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT, n INTEGER)`)
					for i := 1; i <= 20; i++ {
						var n any
						if i%4 == 0 {
							n = i
						}
						mustExec(t, db, `INSERT INTO a (id, v, n) VALUES (?, ?, ?)`, i, fmt.Sprint("v", i), n)
					}
					var args []any
					if tc.where == `id % ? = 1` {
						args = []any{7}
					}
					var want int64
					if err := db.QueryRow(`SELECT count(*) FROM a WHERE `+tc.where, args...).Scan(&want); err != nil {
						t.Fatal(err)
					}
					if want == 0 || want == 20 {
						t.Fatalf("case selects %d of 20 rows; pick a discriminating predicate", want)
					}
					stmt := `DELETE FROM a WHERE ` + tc.where
					if verb == "update" {
						stmt = `UPDATE a SET v = 'hit' WHERE ` + tc.where
					}
					var res sql.Result
					if mode == "transaction" {
						tx, err := db.Begin()
						if err != nil {
							t.Fatal(err)
						}
						res, err = tx.Exec(stmt, args...)
						if err != nil {
							t.Fatal(err)
						}
						if err := tx.Commit(); err != nil {
							t.Fatal(err)
						}
					} else if res, err = db.Exec(stmt, args...); err != nil {
						t.Fatal(err)
					}
					got, err := res.RowsAffected()
					if err != nil || got != want {
						t.Fatalf("%s affected %d (err %v), want %d", stmt, got, err, want)
					}
					var remaining, hit int64
					if err := db.QueryRow(`SELECT count(*) FROM a`).Scan(&remaining); err != nil {
						t.Fatal(err)
					}
					if err := db.QueryRow(`SELECT count(*) FROM a WHERE v = 'hit'`).Scan(&hit); err != nil {
						t.Fatal(err)
					}
					if verb == "delete" && remaining != 20-want || verb == "update" && (remaining != 20 || hit != want) {
						t.Fatalf("after %s: rows=%d hit=%d, want deleted/updated %d", stmt, remaining, hit, want)
					}
				})
			}
		}
	}
}

func mustExec(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.Exec(query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}
