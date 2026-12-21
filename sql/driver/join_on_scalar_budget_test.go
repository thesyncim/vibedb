package driver_test

import (
	"database/sql"
	"testing"
)

// TestJoinOnComputedNumericExpression pins a JOIN whose ON condition does
// exact-decimal arithmetic per pair: it runs under the statement's aggregate
// byte bound, not a zero budget. Expectations are PostgreSQL 16's.
func TestJoinOnComputedNumericExpression(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, `CREATE TABLE a (id INTEGER PRIMARY KEY, v NUMERIC)`)
	mustExec(t, db, `CREATE TABLE b (id INTEGER PRIMARY KEY, w NUMERIC)`)
	mustExec(t, db, `INSERT INTO a VALUES (1, 1.5), (2, 2.5), (3, 9.25)`)
	mustExec(t, db, `INSERT INTO b VALUES (1, 2.5), (2, 3.5), (3, 0)`)
	for _, tc := range []struct{ q, want string }{
		{`SELECT a.id, b.id FROM a JOIN b ON a.v + 1 = b.w ORDER BY 1`, "1|1 ; 2|2"},
		{`SELECT a.id, b.id FROM a LEFT JOIN b ON a.v * 2 = b.w + 0.5 ORDER BY 1`, "1|1 ; 2|NULL ; 3|NULL"},
	} {
		if got, err := queryRowsText(t, db, tc.q); err != nil || got != tc.want {
			t.Errorf("%s = %q, %v; want %q", tc.q, got, err, tc.want)
		}
	}
}
