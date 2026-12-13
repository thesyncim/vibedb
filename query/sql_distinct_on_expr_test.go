package query

import (
	"strings"
	"testing"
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
	if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
		t.Fatalf("warm DISTINCT ON expression allocated %.2f/run", allocs)
	}
}
