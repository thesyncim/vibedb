package driver_test

import (
	"database/sql"
	"path/filepath"
	"testing"
)

// A condition on the first column of a two-column key selects a range of rows
// for every write and for a joined read, inside a transaction or not, and for
// rows that the transaction itself staged. The counts are PostgreSQL's.
func TestWritesOnAKeyPrefixSelectEveryRowOfThePrefix(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	type execer interface {
		Exec(string, ...any) (sql.Result, error)
		QueryRow(string, ...any) *sql.Row
	}
	exec := func(x execer, query string, args ...any) int64 {
		t.Helper()
		r, err := x.Exec(query, args...)
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		n, _ := r.RowsAffected()
		return n
	}
	exec(db, `CREATE TABLE k (a INTEGER, b TEXT, v INTEGER, PRIMARY KEY (a, b))`)
	exec(db, `CREATE TABLE s (id INTEGER PRIMARY KEY, n INTEGER)`)
	exec(db, `INSERT INTO s (id, n) VALUES (2, 7), (3, 8)`)
	cases := []struct {
		query string
		args  []any
		want  int64
	}{
		{`UPDATE k SET v = 5 WHERE a = 2`, nil, 1},
		{`UPDATE k SET v = v + 1 WHERE a = $1`, []any{3}, 3},
		{`UPDATE k SET v = 5 WHERE a IN (2, 3)`, nil, 4},
		{`UPDATE k SET v = 5 WHERE a IN ($1, $2)`, []any{2, 25}, 2},
		{`UPDATE k SET v = 5 WHERE a BETWEEN 2 AND 3`, nil, 4},
		{`UPDATE k SET v = 5 WHERE a > 2`, nil, 4},
		{`UPDATE k SET v = 5 WHERE a >= 2 AND a < 3`, nil, 1},
		{`UPDATE k SET v = 5 WHERE a <= 2`, nil, 2},
		{`UPDATE k SET v = 5 WHERE a = 3 AND b > 'x'`, nil, 2},
		{`UPDATE k SET v = 5 WHERE a = 3 AND b = 'x'`, nil, 1},
		{`UPDATE k SET v = 5 WHERE a = 3 AND v = 0`, nil, 3},
		{`UPDATE k SET v = 5 WHERE a = 3 AND b IN (SELECT 'y' FROM s WHERE id = 2)`, nil, 1},
		{`UPDATE k SET v = 5 WHERE a = 9`, nil, 0},
		{`UPDATE k SET v = 5 WHERE a = $1`, []any{nil}, 0},
		{`UPDATE k SET v = s.n FROM s WHERE k.a = s.id AND k.a = 3`, nil, 3},
		{`DELETE FROM k WHERE a = 3`, nil, 3},
		{`DELETE FROM k WHERE a = $1`, []any{2}, 1},
		{`DELETE FROM k USING s WHERE k.a = s.id AND k.a = 3`, nil, 3},
		{`MERGE INTO k USING s ON k.a = s.id AND k.a = 3 WHEN MATCHED THEN UPDATE SET v = s.n`, nil, 3},
	}
	seed := `INSERT INTO k (a, b, v) VALUES (1, 'x', 0), (2, 'x', 0), (3, 'x', 0), (3, 'xy', 0), (3, 'y', 0), (25, 'x', 0)`
	for _, c := range cases {
		exec(db, `DELETE FROM k`)
		exec(db, seed)
		if n := exec(db, c.query, c.args...); n != c.want {
			t.Errorf("%s: %d rows, want %d", c.query, n, c.want)
		}
		// The same with stored rows, with staged rows and with a mix.
		for _, staged := range []string{``, seed, `UPDATE k SET v = 0`, `UPDATE k SET v = 0 WHERE b = 'x'`} {
			exec(db, `DELETE FROM k`)
			if staged != seed {
				exec(db, seed)
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if staged != `` {
				exec(tx, staged)
			}
			if n := exec(tx, c.query, c.args...); n != c.want {
				t.Errorf("transaction after %q: %s: %d rows, want %d", staged, c.query, n, c.want)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
	}
	exec(db, `DELETE FROM k`)
	exec(db, seed)
	for query, want := range map[string]int64{
		`SELECT count(*) FROM k WHERE a = 3`:                                         3,
		`SELECT count(*) FROM k JOIN s ON k.a = s.id WHERE k.a = 3`:                  3,
		`SELECT count(*) FROM k JOIN s ON s.id > 2 WHERE k.a IN (2, 3)`:              4,
		`SELECT count(*) FROM (SELECT v FROM k WHERE a = 3 FOR UPDATE) q`:            3,
		`SELECT sum(k.v + s.n) FROM k JOIN s ON k.a = s.id WHERE k.a = 3 AND s.id=3`: 24,
	} {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		var got int64
		if err := tx.QueryRow(query).Scan(&got); err != nil || got != want {
			t.Errorf("transaction: %s: %d, %v, want %d", query, got, err, want)
		}
		tx.Rollback()
		if err := db.QueryRow(query).Scan(&got); err != nil || got != want {
			t.Errorf("%s: %d, %v, want %d", query, got, err, want)
		}
	}

	// Of the prefix, one row is stored, one changed, one deleted and one
	// inserted by this transaction.
	for _, query := range []string{
		`WITH w AS (UPDATE k SET v = v + 1 WHERE a = 3 RETURNING b, v) SELECT string_agg(b || v::text, ',' ORDER BY b) FROM w`,
		`WITH w AS (DELETE FROM k WHERE a = 3 RETURNING b, v + 1 AS v) SELECT string_agg(b || v::text, ',' ORDER BY b) FROM w`,
	} {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		exec(tx, `UPDATE k SET v = 40 WHERE a = 3 AND b = 'xy'`)
		exec(tx, `DELETE FROM k WHERE a = 3 AND b = 'y'`)
		exec(tx, `INSERT INTO k (a, b, v) VALUES (3, 'z', 60)`)
		var got string
		if err := tx.QueryRow(query).Scan(&got); err != nil || got != "x1,xy41,z61" {
			t.Errorf("%s: %q, %v, want x1,xy41,z61", query, got, err)
		}
		tx.Rollback()
	}
}
