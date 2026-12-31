package driver

import (
	"context"
	stdsql "database/sql"
	"strings"
	"testing"
)

// subqueryPrivilegeCases read table secret from each clause that can hold a
// query. A shape vibedb does not support yet may fail for its owner, but it
// must never run for a role without SELECT on secret.
var subqueryPrivilegeCases = []string{
	`SELECT row_number() OVER (ORDER BY (SELECT MAX(v) FROM secret)) FROM t`,
	`SELECT sum(a) OVER (PARTITION BY a + (SELECT MAX(v) FROM secret)) FROM t`,
	`SELECT sum(a + (SELECT MAX(v) FROM secret)) OVER () FROM t`,
	`SELECT sum(a) OVER w FROM t WINDOW w AS (ORDER BY a + (SELECT MAX(v) FROM secret))`,
	`SELECT DISTINCT ON (a + (SELECT MAX(v) FROM secret)) a FROM t`,
	`SELECT count(*) FROM t GROUP BY a + (SELECT MAX(v) FROM secret)`,
	`SELECT string_agg('x', ',' ORDER BY (SELECT MAX(v) FROM secret)) FROM t`,
	`SELECT count(*) FILTER (WHERE a < (SELECT MAX(v) FROM secret)) FROM t`,
	`SELECT a FROM t ORDER BY a + (SELECT MAX(v) FROM secret)`,
	`SELECT CASE WHEN a < 9 THEN (SELECT MAX(v) FROM secret) END FROM t`,
	`WITH c AS (SELECT sum(a + (SELECT MAX(v) FROM secret)) OVER () AS s FROM t) SELECT s FROM c`,
	`SELECT s FROM (SELECT sum(a + (SELECT MAX(v) FROM secret)) OVER () AS s FROM t) d`,
	`SELECT l.s FROM t, LATERAL (SELECT sum(u.a + (SELECT MAX(v) FROM secret)) OVER () AS s FROM t u) l`,
	`SELECT a FROM t WHERE a < (SELECT sum(u.a + (SELECT MAX(v) FROM secret)) OVER () FROM t u LIMIT 1)`,
	`SELECT a FROM t UNION ALL SELECT sum(a + (SELECT MAX(v) FROM secret)) OVER () FROM t`,
	`SELECT a FROM t UNION ALL TABLE secret`,
	`EXPLAIN SELECT sum(a + (SELECT MAX(v) FROM secret)) OVER () FROM t`,
	`WITH m AS (UPDATE t SET a = a RETURNING a + (SELECT MAX(v) FROM secret) AS s) SELECT s FROM m`,
	`WITH m AS (DELETE FROM secret WHERE v > 1000 RETURNING v) SELECT v FROM m`,
	`INSERT INTO t SELECT 100, sum(a + (SELECT MAX(v) FROM secret)) OVER () FROM t LIMIT 1`,
	`INSERT INTO t VALUES (102, 1) RETURNING (SELECT MAX(v) FROM secret)`,
	`UPDATE t SET a = a WHERE a < (SELECT MAX(v) FROM secret)`,
	`UPDATE t SET a = a RETURNING a + (SELECT MAX(v) FROM secret)`,
	`UPDATE t SET a = s.v FROM secret s`,
	`UPDATE t SET a = s.v FROM (SELECT sum(a + (SELECT MAX(v) FROM secret)) OVER () AS v FROM t) s`,
	`DELETE FROM t WHERE a > 100 + (SELECT MAX(v) FROM secret)`,
	`DELETE FROM t WHERE id = 1 RETURNING (SELECT MAX(v) FROM secret)`,
	`DELETE FROM t USING secret WHERE t.a = secret.v + 100`,
	`MERGE INTO t USING secret s ON t.id = s.id WHEN MATCHED THEN DO NOTHING`,
	`MERGE INTO t USING (SELECT sum(a + (SELECT MAX(v) FROM secret)) OVER () AS id FROM t) s ON t.id = s.id WHEN MATCHED THEN DO NOTHING`,
	`MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED AND t.a < (SELECT MAX(v) FROM secret) THEN UPDATE SET a = 1`,
	`MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = (SELECT MAX(v) FROM secret)`,
	`MERGE INTO t USING (SELECT 103 AS id) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, a) VALUES (s.id, (SELECT MAX(v) FROM secret))`,
	`MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = 1 RETURNING (SELECT MAX(v) FROM secret)`,
	`CREATE VIEW zv AS SELECT sum(a + (SELECT MAX(v) FROM secret)) OVER () AS s FROM t`,
	`CREATE MATERIALIZED VIEW zm AS SELECT sum(a + (SELECT MAX(v) FROM secret)) OVER () AS s FROM t`,
	`CREATE TABLE zt AS SELECT MAX(v) AS v FROM secret`,
}

// runForRows runs q to its end and returns the number of rows.
func runForRows(db *stdsql.Conn, q string) (n int, err error) {
	ctx := context.Background()
	st, err := db.PrepareContext(ctx, q)
	if err != nil {
		return 0, err
	}
	defer st.Close()
	rows, err := st.QueryContext(ctx)
	if err != nil && strings.Contains(err.Error(), "use Exec") {
		_, err = st.ExecContext(ctx)
		return 0, err
	}
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	for rows.Next() {
		n++
	}
	return n, rows.Err()
}

func TestSubqueriesNeedSelectInEveryClause(t *testing.T) {
	pool, _ := openRBACTestDB(t)
	db := openPinnedConn(t, pool)
	for _, q := range []string{
		`CREATE TABLE t (id INT PRIMARY KEY, a INT)`,
		`CREATE TABLE secret (id INT PRIMARY KEY, v INT)`,
		`INSERT INTO t VALUES (1, 1), (2, 5)`,
		`INSERT INTO secret VALUES (1, 7)`,
		`CREATE ROLE reader`,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON t TO reader`,
		`CREATE ROLE writer`,
		`GRANT INSERT, UPDATE, DELETE ON t TO writer`,
		`SET ROLE reader`,
	} {
		if _, err := db.ExecContext(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, q := range subqueryPrivilegeCases {
		_, err := runForRows(db, q)
		t.Run("", func(t *testing.T) { assertPermissionDenied(t, q, err) })
	}

	// A write privilege covers the rows a statement writes, not a query of
	// the same table inside it.
	mustExecRole := func(role string) {
		if _, err := db.ExecContext(context.Background(), `RESET ROLE`); err != nil {
			t.Fatal(err)
		}
		if role != "" {
			if _, err := db.ExecContext(context.Background(), `SET ROLE `+role); err != nil {
				t.Fatal(err)
			}
		}
	}
	mustExecRole("writer")
	for _, q := range []string{
		`INSERT INTO t VALUES (7, 7) RETURNING (SELECT MAX(a) FROM t)`,
		`DELETE FROM t WHERE a = (SELECT 100 + MAX(a) FROM t)`,
		`UPDATE t SET a = a RETURNING (SELECT MAX(a) FROM t)`,
	} {
		_, err := runForRows(db, q)
		t.Run("", func(t *testing.T) { assertPermissionDenied(t, q, err) })
	}
	if _, err := runForRows(db, `UPDATE t SET a = 1`); err != nil {
		t.Fatalf("granted UPDATE: %v", err)
	}

	// The owner can run a query in these clauses.
	mustExecRole("")
	for i, q := range subqueryPrivilegeCases[:17] {
		if n, err := runForRows(db, q); err != nil {
			t.Errorf("owner, case %d: %s: %v", i, q, err)
		} else if n == 0 {
			t.Errorf("owner, case %d: %s: no rows", i, q)
		}
	}
}
