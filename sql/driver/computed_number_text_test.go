package driver_test

import (
	"database/sql"
	"testing"
)

// Computed numbers reach clients in PostgreSQL's positional spelling, and
// exact integer results scan into int64.
func TestComputedNumbersPrintPositionally(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, d NUMERIC)`)
	mustExec(t, db, `INSERT INTO t (id, a, b, d) VALUES (1, 3, 4, 1.5), (2, 5, 6, 20)`)
	for _, tc := range []struct{ q, want string }{
		{`SELECT a*b FROM t WHERE id = 1`, "12"},
		{`SELECT a+100 FROM t WHERE id = 2`, "105"},
		{`SELECT 10*10`, "100"},
		{`SELECT d*2 FROM t WHERE id = 2`, "40"},
		{`SELECT a*b+0.5 FROM t WHERE id = 2`, "30.5"},
		{`SELECT CAST(a*10+2 AS TEXT) FROM t WHERE id = 2`, "52"},
		{`SELECT 1e3::numeric`, "1000"},
		{`SELECT 120::numeric / 1`, "120.0000000000000000"},
	} {
		var got string
		if err := db.QueryRow(tc.q).Scan(&got); err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		if got != tc.want {
			t.Errorf("%s = %q, want %q", tc.q, got, tc.want)
		}
	}
	var n int64
	if err := db.QueryRow(`SELECT a*b FROM t WHERE id = 2`).Scan(&n); err != nil || n != 30 {
		t.Fatalf("scan int64 = %d, %v", n, err)
	}
}
