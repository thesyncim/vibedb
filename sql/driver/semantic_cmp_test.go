package driver_test

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func querySemanticRowsText(t *testing.T, db *sql.DB, q string, args ...any) (string, error) {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return "", err
	}
	var out []string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return "", err
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			switch x := v.(type) {
			case nil:
				parts[i] = "NULL"
			case []byte:
				parts[i] = string(x)
			default:
				parts[i] = fmt.Sprint(x)
			}
		}
		out = append(out, strings.Join(parts, "|"))
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	return strings.Join(out, " ; "), nil
}

func openSemanticDB(t *testing.T, mode string) *sql.DB {
	t.Helper()
	var dsn string
	if mode == "file" {
		dsn = filepath.Join(t.TempDir(), "sem.vdb")
	} else {
		dsn = ":memory:"
	}
	db, err := sql.Open("vibedb", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	return db
}

func TestSemanticIntervalJSONBTimetzSQL(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			db := openSemanticDB(t, mode)
			mustExec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, iv INTERVAL, iw INTERVAL, j JSONB, k JSONB, js JSON, tt TIMETZ, m INTEGER)`)
			mustExec(t, db, `CREATE TABLE s (id INTEGER PRIMARY KEY, iv INTERVAL, j JSONB, tt TIMETZ)`)
			mustExec(t, db, `INSERT INTO t VALUES
				(1, '1 day', '24:00:00', '{"k":5}', '{"k":5.0}', '{"k":5}', '10:00:00+00', 0),
				(2, '1 mon', '30 days', '{"k":[1,2]}', '{"k":[1,2]}', '[1,2]', '10:00:00+02', 0),
				(3, NULL, NULL, NULL, NULL, NULL, NULL, 0),
				(4, '25 hours', '2 days', '{"a":1,"b":2}', '{"z":9}', '"hi"', '08:00:00+00', 0)`)
			mustExec(t, db, `INSERT INTO s VALUES (1, '24:00:00', '{"k":5.0}', '10:00:00+02')`)

			cases := []struct {
				name string
				q    string
				args []any
				want string
			}{
				// INTERVAL comparisons.
				{"iv eq", `SELECT id FROM t WHERE iv = '24:00:00' ORDER BY id`, nil, "1"},
				{"iv ne", `SELECT id FROM t WHERE iv <> '24:00:00' ORDER BY id`, nil, "2 ; 4"},
				{"iv not eq", `SELECT id FROM t WHERE NOT (iv = '24:00:00') ORDER BY id`, nil, "2 ; 4"},
				{"iv lt", `SELECT id FROM t WHERE iv < '10 days' ORDER BY id`, nil, "1 ; 4"},
				{"iv gt param", `SELECT id FROM t WHERE iv > $1 ORDER BY id`, []any{"24:00:00"}, "2 ; 4"},
				{"iv in", `SELECT id FROM t WHERE iv IN ('24:00:00', '30 days') ORDER BY id`, nil, "1 ; 2"},
				{"iv not in", `SELECT id FROM t WHERE iv NOT IN ('24:00:00', '2 days') ORDER BY id`, nil, "2 ; 4"},
				{"iv between", `SELECT id FROM t WHERE iv BETWEEN '0' AND '2 days' ORDER BY id`, nil, "1 ; 4"},
				{"iv distinct", `SELECT id FROM t WHERE iv IS DISTINCT FROM '24:00:00' ORDER BY id`, nil, "2 ; 3 ; 4"},
				{"iv eq col", `SELECT id FROM t WHERE iv = iw ORDER BY id`, nil, "1 ; 2"},
				{"iv ne col", `SELECT id FROM t WHERE iv <> iw ORDER BY id`, nil, "4"},
				{"iv eq subquery", `SELECT id FROM t WHERE iv = (SELECT iv FROM s) ORDER BY id`, nil, "1"},
				{"iv in subquery", `SELECT id FROM t WHERE iv IN (SELECT iv FROM s) ORDER BY id`, nil, "1"},
				{"iv not exists", `SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.iv = t.iv) ORDER BY id`, nil, "2 ; 3 ; 4"},
				{"iv case simple", `SELECT id, CASE iv WHEN '24:00:00' THEN 1 ELSE 0 END FROM t ORDER BY id`, nil, "1|1 ; 2|0 ; 3|0 ; 4|0"},
				{"iv nullif", `SELECT id FROM t WHERE NULLIF(iv, '24:00:00') IS NULL ORDER BY id`, nil, "1 ; 3"},
				{"iv greatest", `SELECT id, GREATEST(iv, iw) FROM t WHERE id IN (1, 2, 4) ORDER BY id`, nil, "1|1 day ; 2|1 mon ; 4|2 days"},
				{"iv least", `SELECT id, LEAST(iv, iw) FROM t WHERE id IN (1, 2, 4) ORDER BY id`, nil, "1|1 day ; 2|1 mon ; 4|25:00:00"},
				{"iv order asc", `SELECT id FROM t ORDER BY iv ASC`, nil, "1 ; 4 ; 2 ; 3"},
				{"iv order desc", `SELECT id FROM t ORDER BY iv DESC`, nil, "3 ; 2 ; 4 ; 1"},
				{"iv join on", `SELECT t.id FROM t JOIN s ON t.iv = s.iv ORDER BY t.id`, nil, "1"},
				{"iv join using", `SELECT t.id FROM t JOIN s USING (iv) ORDER BY t.id`, nil, "1"},
				{"iv group by", `SELECT COUNT(*) FROM t WHERE iv IS NOT NULL GROUP BY iv ORDER BY iv`, nil, "1 ; 1 ; 1"},
				{"iv distinct list", `SELECT DISTINCT iv FROM t WHERE iv IS NOT NULL ORDER BY iv`, nil, "1 day ; 25:00:00 ; 1 mon"},
				{"j group by", `SELECT COUNT(*) FROM t WHERE j IS NOT NULL GROUP BY j ORDER BY j`, nil, "1 ; 1 ; 1"},
				{"tt group by", `SELECT COUNT(*) FROM t WHERE tt IS NOT NULL GROUP BY tt ORDER BY tt`, nil, "1 ; 1 ; 1"},

				// JSONB comparisons.
				{"j eq", `SELECT id FROM t WHERE j = '{"k": 5.0}' ORDER BY id`, nil, "1"},
				{"j ne", `SELECT id FROM t WHERE j <> '{"k": 5}' ORDER BY id`, nil, "2 ; 4"},
				{"j ne param", `SELECT id FROM t WHERE j <> $1 ORDER BY id`, []any{`{"k": 5}`}, "2 ; 4"},
				{"j gt", `SELECT id FROM t WHERE j > '{"z": 9}' ORDER BY id`, nil, "4"},
				{"j in", `SELECT id FROM t WHERE j IN ('{"k": 5.0}', '{"b":2,"a":1}') ORDER BY id`, nil, "1 ; 4"},
				{"j not in", `SELECT id FROM t WHERE j NOT IN ('{"k": 5}') ORDER BY id`, nil, "2 ; 4"},
				{"j distinct", `SELECT id FROM t WHERE j IS DISTINCT FROM '{"k": 5}' ORDER BY id`, nil, "2 ; 3 ; 4"},
				{"j eq col", `SELECT id FROM t WHERE j = k ORDER BY id`, nil, "1 ; 2"},
				{"j ne col", `SELECT id FROM t WHERE j <> k ORDER BY id`, nil, "4"},
				{"j eq subquery", `SELECT id FROM t WHERE j = (SELECT j FROM s) ORDER BY id`, nil, "1"},
				{"j join using", `SELECT t.id FROM t JOIN s USING (j) ORDER BY t.id`, nil, "1"},
				{"j order asc", `SELECT id FROM t ORDER BY j ASC`, nil, "1 ; 2 ; 4 ; 3"},
				{"j order desc", `SELECT id FROM t ORDER BY j DESC`, nil, "3 ; 4 ; 2 ; 1"},

				// JSONB extracted values.
				{"j arrow eq", `SELECT id FROM t WHERE j -> 'k' = '5' ORDER BY id`, nil, "1"},
				{"j arrow ne", `SELECT id FROM t WHERE j -> 'k' <> '5' ORDER BY id`, nil, "2"},
				{"j arrow lt", `SELECT id FROM t WHERE j -> 'k' < '6' ORDER BY id`, nil, "1"},
				{"j arrow gt", `SELECT id FROM t WHERE j -> 'k' > '4' ORDER BY id`, nil, "1 ; 2"},
				{"j arrow cast", `SELECT id FROM t WHERE j -> 'k' = '5.0'::jsonb ORDER BY id`, nil, "1"},
				{"j arrow in", `SELECT id FROM t WHERE j -> 'k' IN ('5') ORDER BY id`, nil, "1"},
				{"j arrow not in", `SELECT id FROM t WHERE j -> 'k' NOT IN ('5') ORDER BY id`, nil, "2"},
				{"j arrow between", `SELECT id FROM t WHERE j -> 'k' BETWEEN '4' AND '6' ORDER BY id`, nil, "1"},
				{"j arrow distinct", `SELECT id FROM t WHERE j -> 'k' IS DISTINCT FROM '5' ORDER BY id`, nil, "2 ; 3 ; 4"},
				{"j arrow case searched", `SELECT id, CASE WHEN j -> 'k' = '5' THEN 1 ELSE 0 END FROM t ORDER BY id`, nil, "1|1 ; 2|0 ; 3|0 ; 4|0"},
				{"j arrow case simple", `SELECT id, CASE j -> 'k' WHEN '5' THEN 1 ELSE 0 END FROM t ORDER BY id`, nil, "1|1 ; 2|0 ; 3|0 ; 4|0"},
				{"j arrow eq col", `SELECT id FROM t WHERE j -> 'k' = k -> 'k' ORDER BY id`, nil, "1 ; 2"},
				{"j subscript ne", `SELECT id FROM t WHERE j['k'] <> '5' ORDER BY id`, nil, "2"},
				{"j arrow join", `SELECT t.id FROM t JOIN s ON t.j -> 'k' = s.j -> 'k' ORDER BY t.id`, nil, "1"},
				{"j arrow derived", `SELECT id FROM (SELECT id, j -> 'k' AS v FROM t) d WHERE v = '5' ORDER BY id`, nil, "1"},
				{"j arrow filter", `SELECT count(*) FILTER (WHERE j -> 'k' <> '5') FROM t`, nil, "1"},

				// TIMETZ ordering (10:00+02 = 08:00 UTC west-offset -7200 < 08:00+00 = 08:00 UTC offset 0 < 10:00+00).
				{"tt lt", `SELECT id FROM t WHERE tt < '10:30:00+01' ORDER BY id`, nil, "2 ; 4"},
				{"tt tie lt", `SELECT id FROM t WHERE tt < '08:00:00+00' ORDER BY id`, nil, "2"},
				{"tt eq", `SELECT id FROM t WHERE tt = '08:00:00+00' ORDER BY id`, nil, "4"},
				{"tt order asc", `SELECT id FROM t ORDER BY tt ASC`, nil, "2 ; 4 ; 1 ; 3"},
				{"tt order desc", `SELECT id FROM t ORDER BY tt DESC`, nil, "3 ; 1 ; 4 ; 2"},
				{"tt join", `SELECT t.id FROM t JOIN s ON t.tt = s.tt ORDER BY t.id`, nil, "2"},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					got, err := querySemanticRowsText(t, db, tc.q, tc.args...)
					if err != nil {
						t.Fatalf("%s: %v", tc.q, err)
					}
					if got != tc.want {
						t.Fatalf("%s:\n got %q\nwant %q", tc.q, got, tc.want)
					}
				})
			}

			// UPDATE / DELETE / MERGE / ON CONFLICT WHERE with semantic comparisons.
			mustExec(t, db, `UPDATE t SET m = 1 WHERE iv = '24:00:00'`)
			mustExec(t, db, `UPDATE t SET m = 2 WHERE j = '{"b": 2, "a": 1}'`)
			mustExec(t, db, `UPDATE t SET m = 3 WHERE tt < '08:00:00+00'`)
			mustExec(t, db, `INSERT INTO t (id, m) VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET m = 9 WHERE t.j = '{"k": 5.0}'`)
			if got, err := queryRowsText(t, db, `SELECT id, m FROM t ORDER BY id`); err != nil || got != "1|9 ; 2|3 ; 3|0 ; 4|2" {
				t.Fatalf("after writes: got %q err %v, want %q", got, err, "1|9 ; 2|3 ; 3|0 ; 4|2")
			}
			mustExec(t, db, `MERGE INTO t USING s ON t.id = s.id WHEN MATCHED AND t.iv = s.iv THEN UPDATE SET m = 7`)
			if got, err := queryRowsText(t, db, `SELECT m FROM t WHERE id = 1`); err != nil || got != "7" {
				t.Fatalf("after merge: got %q err %v, want 7", got, err)
			}

			// JSON (not JSONB) and type mismatches MUST still report 42883 (UndefinedOperatorError).
			for _, q := range []string{
				`SELECT id FROM t WHERE js = '{"k": 5}'`,
				`SELECT id FROM t WHERE js <> js`,
				`SELECT id FROM t WHERE js -> 'k' = '5'`,
				`SELECT id FROM t WHERE iv = 5`,
				`SELECT id FROM t WHERE j = 5`,
				`SELECT id FROM t WHERE iv = '1 day'::text`,
			} {
				_, err := db.Query(q)
				var undef *sqlast.UndefinedOperatorError
				var coded interface{ SQLState() string }
				if err == nil || (!errors.As(err, &undef) && (!errors.As(err, &coded) || coded.SQLState() != "42883")) {
					t.Errorf("%s: got err=%v, want UndefinedOperatorError / SQLSTATE 42883", q, err)
				}
			}
		})
	}
}
