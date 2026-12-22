package driver

import (
	"database/sql"
	"testing"
)

// A subquery compared with a computed value names tables the write must
// capture, like the subquery of a plain column comparison.
func TestWriteComparesComputedValueWithSubquery(t *testing.T) {
	for _, dsn := range []string{":memory:", t.TempDir() + "/db"} {
		db, err := sql.Open("vibedb", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		db.SetMaxOpenConns(1)
		for _, tc := range []struct {
			sql  string
			rows int64
		}{
			{`CREATE TABLE o (id INTEGER PRIMARY KEY, n INTEGER, note TEXT)`, 0},
			{`CREATE TABLE r (id INTEGER PRIMARY KEY, n INTEGER)`, 0},
			{`INSERT INTO o (id, n) VALUES (1, 5), (2, 50), (3, 8)`, 3},
			{`INSERT INTO r (id, n) VALUES (1, 9)`, 1},
			{`UPDATE o SET note = 'x' WHERE COALESCE(n, 0) < (SELECT max(n) FROM r)`, 2},
			{`UPDATE o SET note = 'x' WHERE CASE WHEN n > 8 THEN n ELSE 0 END > (SELECT max(n) FROM r)`, 1},
			{`DELETE FROM o WHERE n + 0 < (SELECT max(n) FROM r)`, 2},
		} {
			result, err := db.Exec(tc.sql)
			if err != nil {
				t.Fatalf("%s: %s: %v", dsn, tc.sql, err)
			}
			if rows, _ := result.RowsAffected(); rows != tc.rows {
				t.Fatalf("%s: %s: %d rows, want %d", dsn, tc.sql, rows, tc.rows)
			}
		}
	}
}
