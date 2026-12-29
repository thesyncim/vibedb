package driver

import (
	"database/sql"
	"errors"
	"slices"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// A write inside WITH either changes its table or fails. PostgreSQL 16 runs
// it only when the WITH belongs to the statement itself (0A000 otherwise).
func TestWriteInWithIsNeverLost(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "file" {
				db = openTestDB(t)
			} else {
				db = OpenMemory()
				defer db.Close()
			}
			c, err := db.Conn(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			for _, q := range []string{
				"CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER NOT NULL)",
				"CREATE TABLE s (id INTEGER PRIMARY KEY, b INTEGER NOT NULL)",
				"INSERT INTO t (id, a) VALUES (1, 1), (2, 2), (3, 3)",
				"INSERT INTO s (id, b) VALUES (1, 10), (2, 20)",
			} {
				if _, err := c.ExecContext(t.Context(), q); err != nil {
					t.Fatal(q, err)
				}
			}
			state := func() (rows, sum, other int) {
				t.Helper()
				if err := c.QueryRowContext(t.Context(), "SELECT count(*), sum(a) FROM t").Scan(&rows, &sum); err != nil {
					t.Fatal(err)
				}
				if err := c.QueryRowContext(t.Context(), "SELECT count(*) FROM s").Scan(&other); err != nil {
					t.Fatal(err)
				}
				return
			}
			for _, q := range []string{
				"SELECT * FROM (WITH d AS (DELETE FROM t RETURNING id) SELECT id FROM d) q",
				"SELECT id FROM s WHERE EXISTS (WITH d AS (DELETE FROM t RETURNING id) SELECT id FROM d)",
				"SELECT id FROM s WHERE id IN (WITH u AS (UPDATE t SET a = 9 RETURNING id) SELECT id FROM u)",
				"WITH c AS (WITH d AS (DELETE FROM t RETURNING id) SELECT id FROM d) SELECT id FROM c",
				"INSERT INTO s (id, b) SELECT * FROM (WITH d AS (DELETE FROM t RETURNING id) SELECT id + 50, id FROM d) q",
				"INSERT INTO s (id, b) WITH d AS (DELETE FROM t RETURNING id) SELECT id + 50, id FROM d",
				"WITH d AS (DELETE FROM t RETURNING id) INSERT INTO s (id, b) SELECT id + 50, id FROM d",
				"UPDATE s SET b = 0 WHERE id IN (WITH d AS (DELETE FROM t RETURNING id) SELECT id FROM d)",
				"DELETE FROM s WHERE id IN (WITH d AS (DELETE FROM t RETURNING id) SELECT id FROM d)",
				"CREATE VIEW v AS WITH d AS (DELETE FROM t RETURNING id) SELECT id FROM d",
				"EXPLAIN SELECT * FROM (WITH d AS (DELETE FROM t RETURNING id) SELECT id FROM d) q",
			} {
				for _, inTx := range []bool{false, true} {
					var err error
					if inTx {
						tx, beginErr := c.BeginTx(t.Context(), nil)
						if beginErr != nil {
							t.Fatal(beginErr)
						}
						_, err = tx.ExecContext(t.Context(), q)
						if err := tx.Rollback(); err != nil {
							t.Fatal(err)
						}
					} else {
						_, err = c.ExecContext(t.Context(), q)
					}
					var refused *sqlast.FeatureNotSupportedError
					if !errors.As(err, &refused) {
						t.Errorf("%s (transaction %v): %v, want a refusal", q, inTx, err)
					}
				}
				if rows, sum, other := state(); rows != 3 || sum != 6 || other != 2 {
					t.Fatalf("%s: t holds %d rows with sum %d, s %d rows", q, rows, sum, other)
				}
			}
			for _, step := range []struct {
				sql       string
				want      []int
				rows, sum int
			}{
				{"WITH n AS (INSERT INTO t (id, a) VALUES (4, 4), (5, 5) RETURNING id) SELECT id FROM n ORDER BY id", []int{4, 5}, 5, 15},
				{"WITH u AS (UPDATE t SET a = a + 10 WHERE id = 1 RETURNING a) SELECT a FROM u", []int{11}, 5, 25},
				{"WITH d AS (DELETE FROM t WHERE id > 3 RETURNING id) SELECT count(*) FROM d", []int{2}, 3, 16},
				{"WITH d AS (DELETE FROM t WHERE id = 3) SELECT 7", []int{7}, 2, 13},
			} {
				got, err := queryFirstInts(t, c, step.sql)
				if rows, sum, _ := state(); err != nil || !slices.Equal(got, step.want) || rows != step.rows || sum != step.sum {
					t.Errorf("%s: %v, %v, then %d rows with sum %d; want %v, %d, %d", step.sql, got, err, rows, sum, step.want, step.rows, step.sum)
				}
			}
			// No statement may answer NULL for a column that doesn't exist.
			for _, q := range []string{
				"SELECT nope",
				"SELECT nope FROM t",
				"SELECT x.a FROM t",
				"WITH c AS (SELECT id FROM t) SELECT nope FROM c",
				"SELECT q.nope FROM (SELECT id FROM t) q",
				"SELECT v.nope FROM (VALUES (1)) v(x)",
				"SELECT t.nope, s.b FROM t JOIN s ON s.id = t.id",
				"SELECT (SELECT s.nope FROM s WHERE s.id = t.id) FROM t",
				"WITH d AS (DELETE FROM t WHERE id = 1 RETURNING id) SELECT nope FROM d",
				"INSERT INTO t (id, a) VALUES (90, 1) RETURNING nope",
				"UPDATE t SET a = a RETURNING nope",
				"DELETE FROM t RETURNING nope",
				"UPDATE t SET a = s.b FROM s WHERE s.id = t.id RETURNING s.nope",
				"UPDATE t SET a = s.b FROM s WHERE s.id = t.id RETURNING nope",
			} {
				if got, err := queryFirstInts(t, c, q); err == nil {
					t.Errorf("%s: answered %v", q, got)
				}
				if rows, sum, _ := state(); rows != 2 || sum != 13 {
					t.Fatalf("%s: t holds %d rows with sum %d", q, rows, sum)
				}
			}
		})
	}
}

// queryFirstInts returns the first column of every row, -1 for NULL.
func queryFirstInts(t *testing.T, c *sql.Conn, q string) ([]int, error) {
	t.Helper()
	rows, err := c.QueryContext(t.Context(), q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var got []int
	for rows.Next() {
		var first sql.NullInt64
		cells := make([]any, len(names))
		for i := range cells {
			cells[i] = new(any)
		}
		cells[0] = &first
		if err := rows.Scan(cells...); err != nil {
			return nil, err
		}
		if !first.Valid {
			first.Int64 = -1
		}
		got = append(got, int(first.Int64))
	}
	return got, rows.Err()
}
