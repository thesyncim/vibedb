package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// A Go string argument reads as the type of the column it is compared with,
// just as a quoted literal does, so each write changes PostgreSQL's rows.
func TestDatabaseSQLStringArgumentsTakeColumnTypes(t *testing.T) {
	type execer interface {
		Exec(string, ...any) (stdsql.Result, error)
		Query(string, ...any) (*stdsql.Rows, error)
	}
	read := func(t *testing.T, db execer, query string) string {
		t.Helper()
		rows, err := db.Query(query)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, id)
		}
		return strings.Join(ids, ";")
	}
	for _, c := range []struct {
		name, typ  string
		rows       [3]string
		op, bound  string
		hit, rest  string
		bad, code  string
		outOfRange string
	}{
		{"smallint", "SMALLINT", [3]string{"5", "42", "-1"}, "<", " +6 ", "a;c", "b;d", "x", "22P02", "32768"},
		{"integer", "INTEGER", [3]string{"5", "42", "-1"}, "<", "0x6", "a;c", "b;d", "5.0", "22P02", "2147483648"},
		{"bigint", "BIGINT", [3]string{"5", "42", "-1"}, "<", "6", "a;c", "b;d", "", "22P02", "9223372036854775808"},
		{"numeric", "NUMERIC", [3]string{"5.5", "42.5", "-1.5"}, "<=", "5.50", "a;c", "b;d", "x", "22P02", ""},
		{"float", "DOUBLE PRECISION", [3]string{"5.5", "42.5", "-1.5"}, "<", "6e0", "a;c", "b;d", "x", "22P02", "1e400"},
		{"boolean", "BOOLEAN", [3]string{"false", "true", "false"}, "<", "on", "a;c", "b;d", "x", "22P02", ""},
		{"date", "DATE", [3]string{"'2024-01-05'", "'2024-10-01'", "'2023-12-31'"}, "<", "2024-1-6", "a;c", "b;d", "x", "22007", ""},
		{"timestamp", "TIMESTAMP", [3]string{"'2024-01-05 10:00:00'", "'2024-10-01 10:00:00'", "'2023-12-31 10:00:00'"}, "<", "2024-1-5 11:00", "a;c", "b;d", "x", "22007", ""},
		{"timestamptz", "TIMESTAMPTZ", [3]string{"'2024-01-05 10:00:00+00'", "'2024-10-01 10:00:00+00'", "'2023-12-31 10:00:00+00'"}, "<", "2024-01-05 13:00:00+02", "a;c", "b;d", "x", "22007", ""},
		{"uuid", "UUID", [3]string{"'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a01'", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a02'", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a03'"}, "=", "{A0EEBC999C0B4EF8BB6D6BB9BD380A01}", "a", "b;c;d", "x", "22P02", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			db := openTestDB(t)
			for _, statement := range []string{
				`CREATE TABLE t (id TEXT PRIMARY KEY, c ` + c.typ + `, m INTEGER)`,
				`CREATE TABLE s (id TEXT PRIMARY KEY)`,
				`INSERT INTO s (id) VALUES ('a'), ('b'), ('c'), ('d')`,
			} {
				if _, err := db.Exec(statement); err != nil {
					t.Fatalf("%s: %v", statement, err)
				}
			}
			const all, marked = `SELECT id FROM t ORDER BY id`, `SELECT id FROM t WHERE m = 1 ORDER BY id`
			writes := []struct{ sql, check, want string }{
				{`DELETE FROM t WHERE c ` + c.op + ` %s`, all, c.rest},
				{`DELETE FROM t WHERE c IS NOT NULL AND NOT (c ` + c.op + ` %s)`, all, complement(c.rest)},
				{`UPDATE t SET m = 1 WHERE c ` + c.op + ` %s`, marked, c.hit},
				{`UPDATE t SET m = CASE WHEN c ` + c.op + ` %s THEN 1 ELSE 0 END`, marked, c.hit},
				{`MERGE INTO t USING s ON t.id = s.id WHEN MATCHED AND t.c ` + c.op + ` %s THEN DELETE`, all, c.rest},
				{`INSERT INTO t (id) VALUES ('a'), ('b'), ('c'), ('d') ON CONFLICT (id) DO UPDATE SET m = 1 WHERE t.c ` + c.op + ` %s`, marked, c.hit},
			}
			for _, w := range writes {
				for _, mode := range []string{"literal", "parameter"} {
					for _, tx := range []bool{false, true} {
						run := func(value string) (execer, func(), error) {
							if _, err := db.Exec(`DELETE FROM t`); err != nil {
								t.Fatal(err)
							}
							if _, err := db.Exec(fmt.Sprintf(`INSERT INTO t (id, c, m) VALUES ('a', %s, 0), ('b', %s, 0), ('c', %s, 0), ('d', NULL, 0)`, c.rows[0], c.rows[1], c.rows[2])); err != nil {
								t.Fatal(err)
							}
							var target execer = db
							end := func() {}
							if tx {
								session, err := db.BeginTx(context.Background(), nil)
								if err != nil {
									t.Fatal(err)
								}
								target, end = session, func() { _ = session.Rollback() }
							}
							var err error
							if mode == "literal" {
								_, err = target.Exec(fmt.Sprintf(w.sql, "'"+value+"'"))
							} else {
								_, err = target.Exec(fmt.Sprintf(w.sql, "$1"), value)
							}
							return target, end, err
						}
						target, end, err := run(c.bound)
						if err != nil {
							t.Errorf("%s, %s, transaction %v: %v", w.sql, mode, tx, err)
						} else if got := read(t, target, w.check); got != w.want {
							t.Errorf("%s, %s, transaction %v: rows %q, PostgreSQL %q", w.sql, mode, tx, got, w.want)
						}
						end()
						for value, code := range map[string]string{c.bad: c.code, c.outOfRange: "22003"} {
							if value == "" && code == "22003" {
								continue
							}
							_, end, err := run(value)
							var input *sqlast.InputError
							if !errors.As(err, &input) || input.Code != code {
								t.Errorf("%s with %q, %s, transaction %v: %v, PostgreSQL %s", w.sql, value, mode, tx, err, code)
							}
							end()
							if got := read(t, db, all); got != "a;b;c;d" {
								t.Errorf("%s with %q, %s, transaction %v left %q", w.sql, value, mode, tx, got)
							}
						}
					}
				}
			}
		})
	}
}

// complement lists the rows a negated predicate leaves: those it matched, and
// the row whose column is NULL.
func complement(rest string) string {
	var out []string
	for _, id := range []string{"a", "b", "c", "d"} {
		if id == "d" || !strings.Contains(rest, id) {
			out = append(out, id)
		}
	}
	return strings.Join(out, ";")
}
