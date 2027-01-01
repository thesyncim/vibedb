package driver_test

import (
	"database/sql"
	"fmt"
	"math"
	"path/filepath"
	"testing"

	vdbdriver "github.com/thesyncim/vibedb/sql/driver"
)

func openRound6DB(t *testing.T, mode string) *sql.DB {
	t.Helper()
	var db *sql.DB
	var err error
	switch mode {
	case "memory":
		db = vdbdriver.OpenMemory()
	case "durable":
		db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "round6.db"))
		if err != nil {
			t.Fatalf("open durable: %v", err)
		}
	default:
		t.Fatalf("unknown mode %q", mode)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestRound6DrivingPredicateDerivedAndCTE(t *testing.T) {
	for _, mode := range []string{"durable", "memory"} {
		t.Run(mode, func(t *testing.T) {
			db := openRound6DB(t, mode)
			for _, ddl := range []string{
				`CREATE TABLE t (id INT PRIMARY KEY, grp INT, v INT)`,
			} {
				if _, err := db.Exec(ddl); err != nil {
					t.Fatalf("setup %s: %v", ddl, err)
				}
			}
			for i := 1; i <= 120; i++ {
				if _, err := db.Exec(`INSERT INTO t (id, grp, v) VALUES ($1, $2, $3)`, i, i%5, i); err != nil {
					t.Fatalf("insert %d: %v", i, err)
				}
			}

			// 1. Derived LIMIT with WHERE id IN / = / BETWEEN.
			var cnt int
			if err := db.QueryRow(`SELECT COUNT(*) FROM (SELECT id, v FROM t ORDER BY id LIMIT 10) sub WHERE id = 50`).Scan(&cnt); err != nil {
				t.Fatalf("derived LIMIT =: %v", err)
			}
			if cnt != 0 {
				t.Fatalf("derived LIMIT id=50 got %d rows, want 0", cnt)
			}
			if err := db.QueryRow(`SELECT COUNT(*) FROM (SELECT id, v FROM t ORDER BY id LIMIT 10) sub WHERE id IN (5, 50)`).Scan(&cnt); err != nil {
				t.Fatalf("derived LIMIT IN: %v", err)
			}
			if cnt != 1 {
				t.Fatalf("derived LIMIT IN(5,50) got %d rows, want 1", cnt)
			}
			if err := db.QueryRow(`SELECT COUNT(*) FROM (SELECT id, v FROM t ORDER BY id LIMIT 10) sub WHERE id BETWEEN 8 AND 15`).Scan(&cnt); err != nil {
				t.Fatalf("derived LIMIT BETWEEN: %v", err)
			}
			if cnt != 3 {
				t.Fatalf("derived LIMIT BETWEEN 8 AND 15 got %d rows, want 3", cnt)
			}

			// 2. Derived window LEAD(>64) with WHERE id IN.
			rows, err := db.Query(`SELECT id, lv FROM (SELECT id, LEAD(v, 80) OVER (ORDER BY id) AS lv FROM t) sub WHERE id IN (1, 2) ORDER BY id`)
			if err != nil {
				t.Fatalf("derived LEAD(80): %v", err)
			}
			type idVal struct {
				id int64
				v  sql.NullInt64
			}
			var got []idVal
			for rows.Next() {
				var r idVal
				if err := rows.Scan(&r.id, &r.v); err != nil {
					_ = rows.Close()
					t.Fatalf("scan LEAD(80): %v", err)
				}
				got = append(got, r)
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				t.Fatalf("rows LEAD(80): %v", err)
			}
			_ = rows.Close()
			if len(got) != 2 || !got[0].v.Valid || got[0].v.Int64 != 81 || !got[1].v.Valid || got[1].v.Int64 != 82 {
				t.Fatalf("derived LEAD(80) got %+v, want [{1 81} {2 82}]", got)
			}

			// 3. Derived window SUM 100 FOLLOWING with WHERE id IN.
			var sv int64
			if err := db.QueryRow(`SELECT sv FROM (SELECT id, SUM(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 100 FOLLOWING) AS sv FROM t) sub WHERE id = 1`).Scan(&sv); err != nil {
				t.Fatalf("derived SUM 100 FOLLOWING: %v", err)
			}
			// sum(1..101) = 101*102/2 = 5151
			if sv != 5151 {
				t.Fatalf("derived SUM 100 FOLLOWING got %d, want 5151", sv)
			}

			// 4. Derived DISTINCT ON with WHERE id = / IN / BETWEEN.
			if err := db.QueryRow(`SELECT COUNT(*) FROM (SELECT DISTINCT ON (grp) id, grp, v FROM t ORDER BY grp, v DESC) sub WHERE id = 1`).Scan(&cnt); err != nil {
				t.Fatalf("derived DISTINCT ON =: %v", err)
			}
			if cnt != 0 {
				t.Fatalf("derived DISTINCT ON id=1 got %d, want 0 (max id per grp is 116..120)", cnt)
			}
			if err := db.QueryRow(`SELECT COUNT(*) FROM (SELECT DISTINCT ON (grp) id, grp, v FROM t ORDER BY grp, v DESC) sub WHERE id IN (1, 120)`).Scan(&cnt); err != nil {
				t.Fatalf("derived DISTINCT ON IN: %v", err)
			}
			if cnt != 1 {
				t.Fatalf("derived DISTINCT ON IN(1,120) got %d, want 1", cnt)
			}

			// 5. CTE equivalents.
			if err := db.QueryRow(`WITH c AS (SELECT id, v FROM t ORDER BY id LIMIT 10) SELECT COUNT(*) FROM c WHERE id = 50`).Scan(&cnt); err != nil {
				t.Fatalf("CTE LIMIT =: %v", err)
			}
			if cnt != 0 {
				t.Fatalf("CTE LIMIT id=50 got %d, want 0", cnt)
			}
			if err := db.QueryRow(`WITH c AS (SELECT id, LEAD(v, 80) OVER (ORDER BY id) AS lv FROM t) SELECT lv FROM c WHERE id = 1`).Scan(&sv); err != nil {
				t.Fatalf("CTE LEAD(80): %v", err)
			}
			if sv != 81 {
				t.Fatalf("CTE LEAD(80) got %d, want 81", sv)
			}
			if err := db.QueryRow(`WITH c AS (SELECT id, SUM(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 100 FOLLOWING) AS sv FROM t) SELECT sv FROM c WHERE id = 1`).Scan(&sv); err != nil {
				t.Fatalf("CTE SUM 100 FOLLOWING: %v", err)
			}
			if sv != 5151 {
				t.Fatalf("CTE SUM 100 FOLLOWING got %d, want 5151", sv)
			}
			if err := db.QueryRow(`WITH c AS (SELECT DISTINCT ON (grp) id, grp, v FROM t ORDER BY grp, v DESC) SELECT COUNT(*) FROM c WHERE id BETWEEN 1 AND 50`).Scan(&cnt); err != nil {
				t.Fatalf("CTE DISTINCT ON BETWEEN: %v", err)
			}
			if cnt != 0 {
				t.Fatalf("CTE DISTINCT ON BETWEEN got %d, want 0", cnt)
			}
		})
	}
}

func TestRound6LateralUngroupedAggregate(t *testing.T) {
	for _, mode := range []string{"durable", "memory"} {
		t.Run(mode, func(t *testing.T) {
			db := openRound6DB(t, mode)
			for _, stmt := range []string{
				`CREATE TABLE a (id INT PRIMARY KEY, flag BOOLEAN)`,
				`CREATE TABLE b (id INT PRIMARY KEY, x INT)`,
				`INSERT INTO a (id, flag) VALUES (1, true), (2, false)`,
				`INSERT INTO b (id, x) VALUES (10, 1), (11, 2)`,
			} {
				if _, err := db.Exec(stmt); err != nil {
					t.Fatalf("setup %s: %v", stmt, err)
				}
			}

			checkRows := func(name, query string, want [][2]int64) {
				t.Helper()
				rows, err := db.Query(query)
				if err != nil {
					t.Fatalf("%s query: %v", name, err)
				}
				defer rows.Close()
				var got [][2]int64
				for rows.Next() {
					var id, cnt int64
					if err := rows.Scan(&id, &cnt); err != nil {
						t.Fatalf("%s scan: %v", name, err)
					}
					got = append(got, [2]int64{id, cnt})
				}
				if err := rows.Err(); err != nil {
					t.Fatalf("%s rows err: %v", name, err)
				}
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("%s got %v, want %v", name, got, want)
				}
			}

			checkRows("CROSS JOIN COUNT(*)",
				`SELECT a.id, l.cnt FROM a CROSS JOIN LATERAL (SELECT COUNT(*) AS cnt FROM b WHERE a.flag = true) l ORDER BY a.id`,
				[][2]int64{{1, 2}, {2, 0}},
			)
			checkRows("LEFT JOIN COUNT(*)",
				`SELECT a.id, l.cnt FROM a LEFT JOIN LATERAL (SELECT COUNT(*) AS cnt FROM b WHERE a.flag = true) l ON true ORDER BY a.id`,
				[][2]int64{{1, 2}, {2, 0}},
			)
			checkRows("CROSS JOIN COUNT(a.id)",
				`SELECT a.id, l.cnt FROM a CROSS JOIN LATERAL (SELECT COUNT(a.id) AS cnt FROM b WHERE a.flag = true) l ORDER BY a.id`,
				[][2]int64{{1, 2}, {2, 0}},
			)
			checkRows("LEFT JOIN COUNT(a.id)",
				`SELECT a.id, l.cnt FROM a LEFT JOIN LATERAL (SELECT COUNT(a.id) AS cnt FROM b WHERE a.flag = true) l ON true ORDER BY a.id`,
				[][2]int64{{1, 2}, {2, 0}},
			)
			checkRows("CROSS JOIN HAVING COUNT(*) = 0",
				`SELECT a.id, l.cnt FROM a CROSS JOIN LATERAL (SELECT COUNT(*) AS cnt FROM b WHERE a.flag = true HAVING COUNT(*) = 0) l ORDER BY a.id`,
				[][2]int64{{2, 0}},
			)
			checkRows("CROSS JOIN scalar expr over COUNT(*)",
				`SELECT a.id, l.c1 FROM a CROSS JOIN LATERAL (SELECT COUNT(*) + 1 AS c1 FROM b WHERE a.flag = true) l ORDER BY a.id`,
				[][2]int64{{1, 3}, {2, 1}},
			)
		})
	}
}

func TestRound6MutationCTEAtomicity(t *testing.T) {
	for _, mode := range []string{"durable", "memory"} {
		t.Run(mode, func(t *testing.T) {
			db := openRound6DB(t, mode)
			for _, stmt := range []string{
				`CREATE TABLE t1 (id INT PRIMARY KEY, v INT)`,
				`CREATE TABLE t2 (id INT PRIMARY KEY, v INT)`,
				`INSERT INTO t2 (id, v) VALUES (1, 100)`,
			} {
				if _, err := db.Exec(stmt); err != nil {
					t.Fatalf("setup %s: %v", stmt, err)
				}
			}

			assertT1Count := func(label string, want int) {
				t.Helper()
				var got int
				if err := db.QueryRow(`SELECT COUNT(*) FROM t1`).Scan(&got); err != nil {
					t.Fatalf("%s count: %v", label, err)
				}
				if got != want {
					t.Fatalf("%s t1 count = %d, want %d", label, got, want)
				}
			}

			// 1. Duplicate PK in 2nd CTE (autocommit).
			if rows, err := db.Query(`
				WITH a AS (INSERT INTO t1 (id, v) VALUES (1, 10) RETURNING id),
				     b AS (INSERT INTO t2 (id, v) VALUES (1, 999) RETURNING id)
				SELECT id FROM a
			`); err == nil {
				for rows.Next() {
				}
				err = rows.Err()
				_ = rows.Close()
				if err == nil {
					t.Fatalf("expected duplicate PK error in 2nd CTE")
				}
			}
			assertT1Count("dup-pk autocommit", 0)

			// 2. Division by zero in outer SELECT (autocommit).
			if rows, err := db.Query(`
				WITH ins AS (INSERT INTO t1 (id, v) VALUES (1, 10), (2, 20) RETURNING id)
				SELECT 1 / (id - 2) FROM ins ORDER BY id
			`); err == nil {
				for rows.Next() {
				}
				err = rows.Err()
				_ = rows.Close()
				if err == nil {
					t.Fatalf("expected division by zero error in outer SELECT")
				}
			}
			assertT1Count("div-zero autocommit", 0)

			// 3. Type error in outer SELECT (autocommit).
			if rows, err := db.Query(`
				WITH ins AS (INSERT INTO t1 (id, v) VALUES (3, 30) RETURNING id)
				SELECT CAST('not-an-int' AS INT) FROM ins
			`); err == nil {
				for rows.Next() {
				}
				err = rows.Err()
				_ = rows.Close()
				if err == nil {
					t.Fatalf("expected cast error in outer SELECT")
				}
			}
			assertT1Count("type-error autocommit", 0)

			// 4. Inside an explicit user transaction: savepoint rollback keeps earlier writes.
			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(`INSERT INTO t1 (id, v) VALUES (10, 100)`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("seed tx row: %v", err)
			}
			if rows, err := tx.Query(`
				WITH ins AS (INSERT INTO t1 (id, v) VALUES (11, 110), (12, 120) RETURNING id)
				SELECT 1 / (id - 12) FROM ins ORDER BY id
			`); err == nil {
				for rows.Next() {
				}
				err = rows.Err()
				_ = rows.Close()
				if err == nil {
					_ = tx.Rollback()
					t.Fatalf("expected division by zero in explicit tx")
				}
			}
			var inTxCount int
			if err := tx.QueryRow(`SELECT COUNT(*) FROM t1`).Scan(&inTxCount); err != nil {
				_ = tx.Rollback()
				t.Fatalf("in-tx count: %v", err)
			}
			if inTxCount != 1 {
				_ = tx.Rollback()
				t.Fatalf("in-tx count after failed mutation CTE = %d, want 1", inTxCount)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("commit: %v", err)
			}
			assertT1Count("post-commit", 1)
		})
	}
}

func TestRound6MutationCTETypedLiterals(t *testing.T) {
	for _, mode := range []string{"durable", "memory"} {
		t.Run(mode, func(t *testing.T) {
			db := openRound6DB(t, mode)
			for _, stmt := range []string{
				`CREATE TABLE typed_cte (id INT PRIMARY KEY, n NUMERIC, f DOUBLE PRECISION, j JSONB)`,
			} {
				if _, err := db.Exec(stmt); err != nil {
					t.Fatalf("setup %s: %v", stmt, err)
				}
			}

			// 1. NUMERIC & DOUBLE PRECISION arithmetic, ordering, SUM, WHERE, JSONB ->.
			rows, err := db.Query(`
				WITH ins AS (
					INSERT INTO typed_cte (id, n, f, j) VALUES
						(1, 12.50, 2.5, CAST('{"k":"first","v":1}' AS JSONB)),
						(2, 7.25, 10.25, CAST('{"k":"second","v":2}' AS JSONB))
					RETURNING id, n, f, j
				)
				SELECT id, n + 0.25 AS n2, f * 2 AS f2, j->>'k' AS jk
				FROM ins
				WHERE n > 10 AND f < 5
				ORDER BY f
			`)
			if err != nil {
				t.Fatalf("typed mutation CTE query: %v", err)
			}
			var gotID int64
			var gotN2, gotF2 float64
			var gotJK string
			if !rows.Next() {
				err = rows.Err()
				_ = rows.Close()
				t.Fatalf("expected 1 row from typed mutation CTE (err=%v)", err)
			}
			if err := rows.Scan(&gotID, &gotN2, &gotF2, &gotJK); err != nil {
				_ = rows.Close()
				t.Fatalf("scan typed mutation CTE: %v", err)
			}
			_ = rows.Close()
			if gotID != 1 || math.Abs(gotN2-12.75) > 1e-9 || math.Abs(gotF2-5.0) > 1e-9 || gotJK != "first" {
				t.Fatalf("typed mutation CTE got (%d, %v, %v, %q), want (1, 12.75, 5, first)", gotID, gotN2, gotF2, gotJK)
			}

			// 2. SUM over NUMERIC/DOUBLE PRECISION returned from mutation CTE.
			var sumN, sumF float64
			if err := db.QueryRow(`
				WITH ins AS (
					INSERT INTO typed_cte (id, n, f, j) VALUES
						(3, 1.5, 0.25, CAST('{"a":1}' AS JSONB)),
						(4, 2.25, 0.75, CAST('{"a":2}' AS JSONB))
					RETURNING n, f
				)
				SELECT SUM(n), SUM(f) FROM ins
			`).Scan(&sumN, &sumF); err != nil {
				t.Fatalf("SUM typed mutation CTE: %v", err)
			}
			if math.Abs(sumN-3.75) > 1e-9 || math.Abs(sumF-1.0) > 1e-9 {
				t.Fatalf("SUM typed mutation CTE got (%v, %v), want (3.75, 1)", sumN, sumF)
			}

			// 3. Large/decimal precision + JSONB nested object preserved across mutation CTE.
			var gotObjKey string
			var gotNeg float64
			if err := db.QueryRow(`
				WITH ins AS (
					INSERT INTO typed_cte (id, n, f, j) VALUES
						(5, 100.125, -3.5, CAST('{"nested":{"ok":"yes"},"arr":[1,2]}' AS JSONB))
					RETURNING n, f, j
				)
				SELECT f, (j->'nested')->>'ok' FROM ins WHERE n = 100.125
			`).Scan(&gotNeg, &gotObjKey); err != nil {
				t.Fatalf("nested JSONB/negative float mutation CTE: %v", err)
			}
			if math.Abs(gotNeg+3.5) > 1e-9 || gotObjKey != "yes" {
				t.Fatalf("nested JSONB/negative float got (%v, %q), want (-3.5, yes)", gotNeg, gotObjKey)
			}
		})
	}
}
