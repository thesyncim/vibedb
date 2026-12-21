package driver_test

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

// TestFloat8AggregatesMatchPostgreSQL pins SUM and AVG over float8 to
// PostgreSQL 16's float8pl and float8_avg: double-precision addition in
// input order, on the row and columnar engines. Every expectation is
// PostgreSQL's answer for the same statements.
func TestFloat8AggregatesMatchPostgreSQL(t *testing.T) {
	for _, using := range []string{"", " USING columnar"} {
		t.Run("engine"+using, func(t *testing.T) {
			db, err := sql.Open("vibedb", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mustExec(t, db, `CREATE TABLE f (id INTEGER PRIMARY KEY, g INTEGER, x FLOAT8)`+using)
			mustExec(t, db, `INSERT INTO f VALUES (1, 1, 0.1), (2, 1, 0.2), (3, 2, 1e308), (4, 2, 1e308), (5, 1, 0.3), (6, 1, NULL), (7, 3, 2.5)`)
			for _, tc := range []struct{ q, want string }{
				{`SELECT sum(x), avg(x) FROM f WHERE g = 1`, "0.6000000000000001|0.20000000000000004"},
				{`SELECT g, sum(x) FROM f WHERE g <> 2 GROUP BY g ORDER BY g`, "1|0.6000000000000001 ; 3|2.5"},
				{`SELECT sum(DISTINCT x), avg(DISTINCT x) FROM f WHERE g = 1`, "0.6000000000000001|0.20000000000000004"},
				{`SELECT sum(x) FILTER (WHERE id < 3) FROM f`, "0.30000000000000004"},
				{`SELECT sum(x), avg(x) FROM f WHERE id = 6`, "NULL|NULL"},
			} {
				got, err := queryRowsText(t, db, tc.q)
				if err != nil || got != tc.want {
					t.Errorf("%s = %q, %v; want %q", tc.q, got, err, tc.want)
				}
			}
			_, err = queryRowsText(t, db, `SELECT sum(x) FROM f`)
			if !errors.Is(err, query.ErrScalarNumericRange) || err.Error() != "value out of range: overflow" {
				t.Errorf("sum past the double range = %v, want 22003 value out of range: overflow", err)
			}
		})
	}
}
