package driver

import (
	"context"
	"testing"
)

// Writing to a table takes SELECT on it as soon as the statement reads one of
// its columns, or names a conflict target. PostgreSQL 16 gave each answer.
func TestWritesThatReadTheTargetNeedSelect(t *testing.T) {
	pool, _ := openRBACTestDB(t)
	db := openPinnedConn(t, pool)
	run := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, q := range []string{
		`CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)`,
		`CREATE TABLE src (x INT PRIMARY KEY)`,
		`INSERT INTO src VALUES (1)`,
		`CREATE ROLE writer`,
		`GRANT INSERT, UPDATE, DELETE ON t TO writer`,
		`GRANT SELECT ON src TO writer`,
		`CREATE ROLE both_ways`,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON t TO both_ways`,
		`GRANT SELECT ON src TO both_ways`,
	} {
		run(q)
	}
	cases := []struct {
		sql   string
		reads bool
	}{
		{`UPDATE t SET a = 5`, false},
		{`UPDATE t SET a = 5, b = NULL`, false},
		{`UPDATE t SET a = b`, true},
		{`UPDATE t SET a = b + 1`, true},
		{`UPDATE t SET a = CASE WHEN b > 0 THEN 1 ELSE 2 END`, true},
		{`UPDATE t SET a = 5 WHERE id = 1`, true},
		{`UPDATE t SET a = 5 WHERE id + 1 = 2`, true},
		{`UPDATE t SET a = 5 RETURNING 1`, false},
		{`UPDATE t SET a = 5 RETURNING a`, true},
		{`UPDATE t SET a = 5 RETURNING a + 1`, true},
		{`UPDATE t SET a = 5 RETURNING *`, true},
		{`UPDATE t SET a = s.x FROM src s`, false},
		{`UPDATE t SET a = s.x FROM src s RETURNING s.x`, false},
		{`UPDATE t SET a = s.x FROM src s WHERE t.id = s.x`, true},
		{`UPDATE t SET a = s.x FROM src s RETURNING s.x, a`, true},
		{`UPDATE t SET a = 5 WHERE EXISTS (SELECT 1 FROM src)`, false},
		{`UPDATE t SET a = 5 WHERE EXISTS (SELECT 1 FROM src WHERE src.x = t.id)`, true},
		{`UPDATE t SET a = a + 1`, true},
		{`DELETE FROM t WHERE id = 1`, true},
		{`DELETE FROM t USING src s WHERE s.x = t.id`, true},
		{`DELETE FROM t USING src s WHERE s.x = 1`, false},
		{`DELETE FROM t RETURNING 1`, false},
		{`DELETE FROM t RETURNING id`, true},
		{`DELETE FROM t`, false},
		{`INSERT INTO t VALUES (1, 1, 1) RETURNING 1`, false},
		{`INSERT INTO t VALUES (2, 1, 1) RETURNING id`, true},
		{`INSERT INTO t VALUES (3, 1, 1) RETURNING *`, true},
		{`INSERT INTO t VALUES (1, 1, 1) ON CONFLICT DO NOTHING`, false},
		{`INSERT INTO t VALUES (1, 1, 1) ON CONFLICT (id) DO NOTHING`, true},
		{`INSERT INTO t VALUES (1, 1, 1) ON CONFLICT (id) DO UPDATE SET a = 1`, true},
		{`INSERT INTO t VALUES (1, 1, 1) ON CONFLICT (id) DO UPDATE SET a = excluded.a`, true},
		{`MERGE INTO t USING src s ON t.id = s.x WHEN MATCHED THEN UPDATE SET a = 1`, true},
		{`MERGE INTO t USING src s ON s.x = 1 WHEN MATCHED THEN UPDATE SET a = t.b`, true},
		{`MERGE INTO t USING src s ON s.x = 1 WHEN MATCHED AND t.b = 1 THEN UPDATE SET a = 1`, true},
		{`MERGE INTO t USING src s ON s.x = 1 WHEN MATCHED AND s.x = 2 THEN DO NOTHING WHEN MATCHED THEN UPDATE SET a = 1`, true},
		{`MERGE INTO t USING src s ON s.x = 1 WHEN MATCHED THEN DO NOTHING`, true},
		{`MERGE INTO t USING src s ON s.x = 1 WHEN MATCHED THEN UPDATE SET a = s.x`, false},
		{`WITH m AS (UPDATE t SET a = b RETURNING 1 AS x) SELECT x FROM m`, true},
	}
	run(`SET ROLE writer`)
	for _, tc := range cases {
		_, err := runForRows(db, tc.sql)
		t.Run("", func(t *testing.T) {
			if tc.reads {
				assertPermissionDenied(t, tc.sql, err)
			} else if err != nil {
				t.Errorf("%s: %v", tc.sql, err)
			}
		})
	}
	run(`RESET ROLE`)
	run(`SET ROLE both_ways`)
	for _, tc := range cases {
		if _, err := runForRows(db, tc.sql); err != nil {
			t.Errorf("with SELECT: %s: %v", tc.sql, err)
		}
	}
}
