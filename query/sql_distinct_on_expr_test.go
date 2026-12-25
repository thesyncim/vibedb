package query

import (
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

var distinctExprDocs = []string{
	`{"id":1,"a":"x","b":"Foo","c":1}`,
	`{"id":2,"a":"x","b":"FOO","c":5}`,
	`{"id":3,"a":"x","b":"bar","c":2}`,
	`{"id":4,"a":"y","b":"foo","c":3}`,
	`{"id":5,"a":"y","b":"Bar","c":9}`,
}

func TestSQLDistinctOnExpressions(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "computed key keeps first row in ORDER BY order",
			sql:  `SELECT DISTINCT ON (a, upper(b)) a, b, c FROM docs ORDER BY a, upper(b), c DESC`,
			want: []string{`"x"|"bar"|2`, `"x"|"FOO"|5`, `"y"|"Bar"|9`, `"y"|"foo"|3`},
		},
		{
			name: "keys in any order among the leftmost terms",
			sql:  `SELECT DISTINCT ON (a, upper(b)) a, b FROM docs ORDER BY upper(b), a, c`,
			want: []string{`"x"|"bar"`, `"y"|"Bar"`, `"x"|"Foo"`, `"y"|"foo"`},
		},
		{
			name: "keys missing from ORDER BY extend the sort",
			sql:  `SELECT DISTINCT ON (a, upper(b)) a, upper(b) FROM docs ORDER BY a`,
			want: []string{`"x"|"BAR"`, `"x"|"FOO"`, `"y"|"BAR"`, `"y"|"FOO"`},
		},
		{
			name: "output alias and ordinal keys",
			sql:  `SELECT DISTINCT ON (u, 2) upper(b) AS u, a, c FROM docs ORDER BY u, a, c DESC`,
			want: []string{`"BAR"|"x"|2`, `"BAR"|"y"|9`, `"FOO"|"x"|5`, `"FOO"|"y"|3`},
		},
		{
			name: "derived table selected by name",
			sql: `SELECT s.a, s.b FROM (SELECT DISTINCT ON (a, upper(b)) a, b, c FROM docs ORDER BY a, upper(b), c DESC) s
				WHERE s.c > 2 ORDER BY s.a, s.b`,
			want: []string{`"x"|"FOO"`, `"y"|"Bar"`, `"y"|"foo"`},
		},
		{
			name: "select distinct over a computed output",
			sql:  `SELECT DISTINCT upper(b) AS u, a FROM docs ORDER BY a, u`,
			want: []string{`"BAR"|"x"`, `"FOO"|"x"`, `"BAR"|"y"`, `"FOO"|"y"`},
		},
		{
			name: "distinct computed output over an authored GROUP BY",
			sql:  `SELECT DISTINCT upper(a) FROM docs GROUP BY a, b ORDER BY upper(a)`,
			want: []string{`"X"`, `"Y"`},
		},
		{
			name: "distinct computed output and aggregate over GROUP BY",
			sql:  `SELECT DISTINCT upper(a), count(*) FROM docs GROUP BY a, b ORDER BY 1, 2`,
			want: []string{`"X"|1`, `"Y"|1`},
		},
		{
			name: "distinct path and aggregate expression over GROUP BY",
			sql:  `SELECT DISTINCT a, count(*) + 1 FROM docs GROUP BY a, b ORDER BY a`,
			want: []string{`"x"|2`, `"y"|2`},
		},
		{
			name: "distinct aggregate predicate over GROUP BY",
			sql:  `SELECT DISTINCT count(*) > 1 FROM docs GROUP BY a`,
			want: []string{`true`},
		},
		{
			name: "distinct aggregate predicate with both values",
			sql:  `SELECT DISTINCT count(*) > 2 FROM docs GROUP BY a ORDER BY 1`,
			want: []string{`false`, `true`},
		},
		{
			name: "distinct after HAVING",
			sql:  `SELECT DISTINCT upper(a) FROM docs GROUP BY a, b HAVING sum(c) >= 9 ORDER BY upper(a)`,
			want: []string{`"Y"`},
		},
		{
			name: "distinct aggregate with HAVING ordered by the aggregate",
			sql:  `SELECT DISTINCT count(*) FROM docs GROUP BY a, upper(b) HAVING count(*) >= 1 ORDER BY count(*)`,
			want: []string{`1`, `2`},
		},
		{
			name: "distinct path over a wider authored GROUP BY",
			sql:  `SELECT DISTINCT a FROM docs GROUP BY a, b ORDER BY a`,
			want: []string{`"x"`, `"y"`},
		},
		{
			name: "distinct ungrouped aggregate expression",
			sql:  `SELECT DISTINCT count(*) + 1 FROM docs`,
			want: []string{`6`},
		},
		{
			name: "distinct ungrouped aggregate expression over no rows",
			sql:  `SELECT DISTINCT count(*) + 1 FROM docs WHERE id < 0`,
			want: []string{`1`},
		},
		{
			name: "select distinct with a computed filter",
			sql:  `SELECT DISTINCT a FROM docs WHERE upper(b) = 'BAR' ORDER BY a`,
			want: []string{`"x"`, `"y"`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tableFunctionRows(t, tc.sql, nil, distinctExprDocs...)
			if strings.Join(got, "\n") != strings.Join(tc.want, "\n") {
				t.Fatalf("rows =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

func TestSQLDistinctOrderRules(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`SELECT DISTINCT ON (a) a, c FROM docs ORDER BY c`, "must match initial ORDER BY expressions"},
		{`SELECT DISTINCT ON (a, upper(b)) a, b FROM docs ORDER BY a, c`, "must match initial ORDER BY expressions"},
		{`SELECT DISTINCT ON (a) a, c FROM docs ORDER BY c, a`, "must match initial ORDER BY expressions"},
		{`SELECT DISTINCT upper(b) FROM docs ORDER BY c`, "ORDER BY expressions must appear in select list"},
		{`SELECT DISTINCT a FROM docs ORDER BY c`, "ORDER BY expressions must appear in select list"},
		{`SELECT DISTINCT count(*) FROM docs GROUP BY a ORDER BY sum(c)`, "ORDER BY expressions must appear in select list"},
		{`SELECT DISTINCT ON (?) a FROM docs`, "placeholders in DISTINCT ON"},
		{`SELECT DISTINCT ON (3) a, c FROM docs`, "not in select list"},
	} {
		statement, err := PrepareStatement(tc.sql)
		if err == nil {
			statement.Release()
			t.Fatalf("%s: prepared", tc.sql)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: err = %v, want %q", tc.sql, err, tc.want)
		}
	}
}

func TestSQLDistinctOnExpressionWarmZeroAlloc(t *testing.T) {
	segment := mustSegment(t, distinctExprDocs...)
	statement, err := PrepareStatement(`SELECT DISTINCT ON (a, upper(b)) a, b FROM docs ORDER BY a, upper(b), c DESC`)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Release()
	var exec Exec
	defer exec.Release()
	run := func() {
		cursor, runErr := statement.RunInto(&exec, FromSegment(segment), nil)
		if runErr != nil {
			t.Fatal(runErr)
		}
		n := 0
		for cursor.Next() {
			n++
		}
		if n != 4 {
			t.Fatalf("rows = %d, want 4", n)
		}
	}
	run()
	if allocs := alloctest.PerRun(100, run); allocs != 0 {
		t.Fatalf("warm DISTINCT ON expression allocated %.2f/run", allocs)
	}
}

// A query grouped by computed expressions sorts by GROUP BY keys and
// aggregates that are not SELECT-list outputs through hidden columns.
func TestSQLGroupedExpressionOrderByHiddenKeys(t *testing.T) {
	cases := []struct {
		sql  string
		want []string
	}{
		{
			`SELECT upper(b) AS u, count(*) FROM docs GROUP BY a, upper(b) ORDER BY a DESC, sum(c) DESC`,
			[]string{`"BAR"|1`, `"FOO"|1`, `"FOO"|2`, `"BAR"|1`},
		},
		{
			`SELECT upper(b) AS u, count(*) FILTER (WHERE c > 2) FROM docs GROUP BY a, upper(b) ORDER BY count(*) DESC, a, u`,
			[]string{`"FOO"|1`, `"BAR"|0`, `"BAR"|1`, `"FOO"|1`},
		},
		{
			`SELECT upper(b) AS u FROM docs GROUP BY upper(b) ORDER BY max(c) DESC LIMIT 1`,
			[]string{`"BAR"`},
		},
		{
			`SELECT s.n FROM (SELECT count(*) AS n FROM docs GROUP BY a, upper(b) ORDER BY a DESC, sum(c)) s`,
			[]string{`1`, `1`, `1`, `2`},
		},
	}
	for _, tc := range cases {
		got := tableFunctionRows(t, tc.sql, nil, distinctExprDocs...)
		if strings.Join(got, "\n") != strings.Join(tc.want, "\n") {
			t.Fatalf("%s: rows =\n%s\nwant\n%s", tc.sql, strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
		}
		statement, err := PrepareStatement(tc.sql)
		if err != nil {
			t.Fatal(err)
		}
		if len(statement.Columns()) != strings.Count(tc.want[0], "|")+1 {
			t.Fatalf("%s: columns = %v", tc.sql, statement.Columns())
		}
		statement.Release()
	}
}
