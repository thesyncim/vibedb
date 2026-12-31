package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// TestAggregateExpressionArguments checks aggregates whose argument is an
// expression against PostgreSQL 18 results for the same rows. The data
// avoids the engine's separate numeric display gaps (non-integer AVG scale,
// integer division) so every expected value is PostgreSQL's text exactly.
func TestAggregateExpressionArguments(t *testing.T) {
	openBothCatalogs(t, func(t *testing.T, db *sql.DB) {
		mustExecFK(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, g TEXT, a INTEGER, b INTEGER)`)
		mustExecFK(t, db, `CREATE TABLE empty_t (id INTEGER PRIMARY KEY, a INTEGER)`)
		mustExecFK(t, db, `INSERT INTO t VALUES (1,'x',1,2),(2,'x',3,4),(3,'y',5,6),(4,'y',NULL,1),(5,'y',2,0)`)
		cases := []struct {
			sql     string
			args    []any
			columns []string
			want    []string
		}{
			{`SELECT g, SUM(a*2) FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "sum"}, []string{"x|8", "y|14"}},
			{`SELECT SUM(a*2), COUNT(a*2), COUNT(*) FROM t`, nil,
				[]string{"sum", "count", "count(*)"}, []string{"22|4|5"}},
			{`SELECT g, SUM(a*2)-6, SUM(a*2)+1 = 15 FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "?column?", "?column?"}, []string{"x|2|false", "y|8|true"}},
			{`SELECT g FROM t GROUP BY g HAVING SUM(a*2) > 10 ORDER BY g`, nil,
				[]string{"g"}, []string{"y"}},
			{`SELECT g, SUM(a*2) AS s FROM t GROUP BY g ORDER BY SUM(a*2) DESC`, nil,
				[]string{"g", "s"}, []string{"y|14", "x|8"}},
			{`SELECT g, SUM(a*2) FILTER (WHERE b > 1), COUNT(DISTINCT a%2) FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "sum", "count"}, []string{"x|8|1", "y|10|2"}},
			{`SELECT g, SUM(DISTINCT a-a), MIN(a-1) FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "sum", "min"}, []string{"x|0|0", "y|0|1"}},
			// FILTER guards the argument: the zero divisor is never evaluated.
			{`SELECT g, COUNT(12/b) FILTER (WHERE b <> 0) FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "count"}, []string{"x|2", "y|2"}},
			{`SELECT COUNT(12/b) FROM t WHERE b <> 0`, nil,
				[]string{"count"}, []string{"4"}},
			{`SELECT g, string_agg(g || '!', ',' ORDER BY a) FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "string_agg"}, []string{"x|x!,x!", "y|y!,y!,y!"}},
			{`SELECT g, string_agg(id::text, ',' ORDER BY a DESC), string_agg(id::text, ',' ORDER BY b % 2, a) FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "string_agg", "string_agg"}, []string{"x|2,1|1,2", "y|4,3,5|5,3,4"}},
			{`SELECT g, array_agg(a ORDER BY id) AS a, jsonb_agg(DISTINCT a ORDER BY a DESC) AS b, array_agg(id ORDER BY b % 2, a DESC) AS c FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "a", "b", "c"}, []string{"x|[1,3]|[3,1]|[2,1]", "y|[5,null,2]|[null,5,2]|[3,5,4]"}},
			{`SELECT string_agg(a::text, ',' ORDER BY id), array_agg(a+0) FILTER (WHERE a IS NULL), array_agg(a+0) FILTER (WHERE a > 9) FROM t`, nil,
				[]string{"string_agg", "array_agg", "array_agg"}, []string{"1,3,5,2|[null]|NULL"}},
			{`SELECT string_agg(id::text, ',' ORDER BY a DESC NULLS LAST) || '!' FROM t`, nil,
				[]string{"?column?"}, []string{"3,2,5,1,4!"}},
			{`SELECT string_agg(id::text, ',' ORDER BY b DESC) FILTER (WHERE a > 1) FROM t`, nil,
				[]string{"string_agg"}, []string{"3,2,5"}},
			{`SELECT lower(g), SUM(a*2) FROM t GROUP BY lower(g) ORDER BY 1`, nil,
				[]string{"lower", "sum"}, []string{"x|8", "y|14"}},
			{`SELECT g, SUM(a + (SELECT COUNT(*) FROM t)) FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "sum"}, []string{"x|14", "y|17"}},
			{`SELECT g, SUM(a*2) FROM t WHERE a*2 > 2 GROUP BY g ORDER BY g`, nil,
				[]string{"g", "sum"}, []string{"x|6", "y|14"}},
			{`SELECT g, SUM(a*?) FROM t GROUP BY g ORDER BY g`, []any{3},
				[]string{"g", "sum"}, []string{"x|12", "y|21"}},
			{`SELECT g, SUM(a*2) FROM t GROUP BY g ORDER BY g LIMIT 1 OFFSET 1`, nil,
				[]string{"g", "sum"}, []string{"y|14"}},
			{`SELECT SUM(a*2), COUNT(a+1) FROM empty_t`, nil,
				[]string{"sum", "count"}, []string{"NULL|0"}},
			{`SELECT g, BOOL_AND(b > 0), BOOL_OR(a*2 > 9) FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "bool_and", "bool_or"}, []string{"x|true|false", "y|false|true"}},
			{`SELECT SUM(1) FROM t`, nil,
				[]string{"sum"}, []string{"5"}},
			// An expression reads a DISTINCT, FILTER or computed-argument
			// aggregate's result.
			{`SELECT g, COUNT(DISTINCT a)+1 FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "?column?"}, []string{"x|3", "y|3"}},
			{`SELECT g FROM t GROUP BY g HAVING SUM(b) FILTER (WHERE a > 1) > 3 ORDER BY g`, nil,
				[]string{"g"}, []string{"x", "y"}},
			{`SELECT g, SUM(a*2) FILTER (WHERE b > 1) + COUNT(DISTINCT a%2) FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "?column?"}, []string{"x|9", "y|12"}},
			// A correlated value subquery reads the group's key.
			{`SELECT g, SUM(a*2), (SELECT COUNT(*) FROM t u WHERE u.g = t.g) AS n FROM t GROUP BY g ORDER BY g`, nil,
				[]string{"g", "sum", "n"}, []string{"x|8|2", "y|14|3"}},
			{`SELECT g, SUM(a*2) OVER (PARTITION BY g) FROM t ORDER BY id`, nil,
				[]string{"g", "sum"}, []string{"x|8", "x|8", "y|14", "y|14", "y|14"}},
		}
		for _, tc := range cases {
			columns, got := queryAggregateRows(t, db, tc.sql, tc.args...)
			if !slices.Equal(columns, tc.columns) {
				t.Errorf("%s: columns = %v, want %v", tc.sql, columns, tc.columns)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("%s = %v, want %v", tc.sql, got, tc.want)
			}
		}

		// PostgreSQL rejects a nested aggregate with 42803.
		if _, err := db.Query(`SELECT SUM(MAX(a)) FROM t`); err == nil {
			t.Error("SUM(MAX(a)) succeeded, want a nested-aggregate error")
		}
		// Shapes still outside the planner fail explicitly, never by
		// dropping FILTER or DISTINCT.
		for _, q := range []string{
			`SELECT g, CASE WHEN EXISTS (SELECT 1 FROM t u WHERE u.g = t.g AND u.a > 4) THEN SUM(a*2) END FROM t GROUP BY g`,
		} {
			rows, err := db.Query(q)
			if err == nil {
				rows.Close()
				t.Errorf("%s succeeded, want an explicit not-supported error", q)
				continue
			}
			if !isFeatureNotSupported(err) {
				t.Errorf("%s: err = %v, want a feature-not-supported error", q, err)
			}
		}
	})
}

// isFeatureNotSupported reports the parser's typed feature boundary, which
// pgwire reports as SQLSTATE 0A000.
func isFeatureNotSupported(err error) bool {
	var unsupported *sqlast.FeatureNotSupportedError
	return errors.As(err, &unsupported)
}

func queryAggregateRows(t *testing.T, db *sql.DB, q string, args ...any) ([]string, []string) {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Errorf("%s: %v", q, err)
		return nil, nil
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for rows.Next() {
		values := make([]any, len(columns))
		dest := make([]any, len(columns))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			t.Fatal(err)
		}
		line := ""
		for i, v := range values {
			if i > 0 {
				line += "|"
			}
			switch v := v.(type) {
			case nil:
				line += "NULL"
			case []byte:
				line += string(v)
			default:
				line += fmt.Sprint(v)
			}
		}
		out = append(out, line)
	}
	if err := rows.Err(); err != nil {
		t.Errorf("%s: %v", q, err)
	}
	return columns, out
}

// TestAggregateExpressionArgumentsRequirePrivileges checks that a table read
// only inside an aggregate's argument or FILTER still needs SELECT on it.
func TestAggregateExpressionArgumentsRequirePrivileges(t *testing.T) {
	pool, _ := openRBACTestDB(t)
	db := openPinnedConn(t, pool)
	ctx := context.Background()
	for _, stmt := range []string{
		`CREATE TABLE t (id INT PRIMARY KEY, a INT)`,
		`CREATE TABLE secret (id INT PRIMARY KEY, v INT)`,
		`INSERT INTO t VALUES (1, 1)`,
		`INSERT INTO secret VALUES (1, 7)`,
		`CREATE ROLE reader`,
		`GRANT SELECT ON t TO reader`,
		`SET ROLE reader`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	for _, q := range []string{
		`SELECT SUM(a + (SELECT MAX(v) FROM secret)) FROM t`,
		`SELECT SUM(a*2) FILTER (WHERE a < (SELECT MAX(v) FROM secret)) FROM t`,
		`SELECT COUNT(*) FROM t HAVING SUM(a - (SELECT MIN(v) FROM secret)) > 0`,
		`SELECT string_agg('x', ',' ORDER BY (SELECT MAX(v) FROM secret)) FROM t`,
	} {
		rows, err := db.QueryContext(ctx, q)
		if err == nil {
			rows.Close()
		}
		assertPermissionDenied(t, q, err)
	}
	rows, err := db.QueryContext(ctx, `SELECT SUM(a*2) FROM t`)
	if err != nil {
		t.Fatalf("granted aggregate: %v", err)
	}
	_ = rows.Close()
}
