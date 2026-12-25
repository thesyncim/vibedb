package query

import (
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func tableFunctionRows(t *testing.T, sql string, args []any, rows ...string) []string {
	t.Helper()
	segment := mustSegment(t, rows...)
	statement, err := PrepareStatement(sql)
	if err != nil {
		t.Fatalf("prepare %q: %v", sql, err)
	}
	defer statement.Release()
	var exec Exec
	defer exec.Release()
	cursor, err := statement.RunInto(&exec, FromSegment(segment), args)
	if err != nil {
		t.Fatalf("run %q: %v", sql, err)
	}
	var got []string
	for cursor.Next() {
		var row string
		for col := range statement.Columns() {
			if col > 0 {
				row += "|"
			}
			row += string(cursor.Cell(col).JSON())
		}
		got = append(got, row)
	}
	return got
}

var tableFunctionDocs = []string{
	`{"id":1,"tags":["a","b","a"],"nums":[1,2]}`,
	`{"id":2,"tags":[],"nums":[]}`,
	`{"id":3,"tags":null,"nums":[3]}`,
	`{"id":4,"tags":["c",null],"nums":[4,5,6]}`,
}

func TestSQLUnnestFromItemRowSource(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		args []any
		want []string
	}{
		{
			name: "implicit lateral group",
			sql:  `SELECT x, count(*) FROM docs, unnest(docs.tags) AS x WHERE x IS NOT NULL GROUP BY x ORDER BY count(*) DESC, x`,
			want: []string{`"a"|2`, `"b"|1`, `"c"|1`},
		},
		{
			name: "unqualified argument column",
			sql:  `SELECT id, x FROM docs, unnest(tags) AS x WHERE id < 4 ORDER BY id`,
			want: []string{`1|"a"`, `1|"b"`, `1|"a"`},
		},
		{
			name: "cross join lateral keeps array order",
			sql:  `SELECT docs.id, u.x FROM docs CROSS JOIN LATERAL unnest(docs.tags) AS u(x) ORDER BY docs.id`,
			want: []string{`1|"a"`, `1|"b"`, `1|"a"`, `4|"c"`, `4|null`},
		},
		{
			name: "left join lateral null-extends empty and null arrays",
			sql:  `SELECT docs.id, x FROM docs LEFT JOIN LATERAL unnest(docs.tags) AS x ON true WHERE docs.id > 1 ORDER BY docs.id`,
			want: []string{`2|null`, `3|null`, `4|"c"`, `4|null`},
		},
		{
			name: "multi-argument zip pads shorter arrays",
			sql:  `SELECT docs.id, z.t, z.n FROM docs, unnest(docs.tags, docs.nums) AS z(t, n) WHERE docs.id <> 1 ORDER BY docs.id, z.n`,
			want: []string{`3|null|3`, `4|"c"|4`, `4|null|5`, `4|null|6`},
		},
		{
			name: "with ordinality",
			sql:  `SELECT docs.id, u.v, u.ord FROM docs, unnest(docs.nums) WITH ORDINALITY AS u(v, ord) WHERE docs.id = 4 ORDER BY u.ord DESC`,
			want: []string{`4|6|3`, `4|5|2`, `4|4|1`},
		},
		{
			name: "parameter array source",
			sql:  `SELECT u.v, u.n FROM unnest(?::text[]) WITH ORDINALITY AS u(v, n) ORDER BY u.n DESC`,
			args: []any{"{k,l,NULL}"},
			want: []string{`null|3`, `"l"|2`, `"k"|1`},
		},
		{
			name: "parameter source joined to a table",
			sql:  `SELECT u.v, docs.id FROM unnest(?::text[]) AS u(v) JOIN docs ON docs.id = 4 ORDER BY u.v`,
			args: []any{"{q,p}"},
			want: []string{`"p"|4`, `"q"|4`},
		},
		{
			name: "array constructor over row values",
			sql:  `SELECT sum(x) FROM docs, unnest(ARRAY[docs.id, docs.id * 10]) AS x`,
			want: []string{`110`},
		},
		{
			name: "null array produces no rows",
			sql:  `SELECT x FROM unnest(NULL::text[]) AS x`,
			want: nil,
		},
		{
			name: "correlated scalar subquery",
			sql:  `SELECT id, (SELECT count(*) FROM unnest(docs.tags) u WHERE u = ANY(?)) FROM docs ORDER BY id`,
			args: []any{[]any{"a", "c"}},
			want: []string{`1|2`, `2|0`, `3|0`, `4|1`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tableFunctionRows(t, tc.sql, tc.args, tableFunctionDocs...)
			if strings.Join(got, "\n") != strings.Join(tc.want, "\n") {
				t.Fatalf("rows =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

func TestSQLUnnestSelectListSetReturningFunction(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "group by ordinal",
			sql:  `SELECT unnest(tags) AS x, count(*) AS n FROM docs GROUP BY 1 HAVING count(*) >= 2 ORDER BY n DESC, x LIMIT 10`,
			want: []string{`"a"|2`},
		},
		{
			name: "one row per element next to row columns",
			sql:  `SELECT id, unnest(nums) FROM docs WHERE id <> 4 ORDER BY id`,
			want: []string{`1|1`, `1|2`, `3|3`},
		},
		{
			name: "distinct over expanded rows",
			sql:  `SELECT DISTINCT unnest(tags) AS x FROM docs WHERE id = 1 ORDER BY x`,
			want: []string{`"a"`, `"b"`},
		},
		{
			name: "derived table",
			sql:  `SELECT s.x FROM (SELECT unnest(tags) AS x FROM docs) s WHERE s.x <> 'a' ORDER BY s.x`,
			want: []string{`"b"`, `"c"`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tableFunctionRows(t, tc.sql, nil, tableFunctionDocs...)
			if strings.Join(got, "\n") != strings.Join(tc.want, "\n") {
				t.Fatalf("rows =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

// The hidden FROM item of a SELECT-list unnest(...) is unnameable: an input
// column that shares the item's output alias still resolves to the authored
// relation everywhere except where PostgreSQL consults output aliases.
func TestSQLUnnestSelectListOutputDoesNotCaptureInputColumns(t *testing.T) {
	docs := []string{
		`{"id":1,"tag":"x","tags":["a","b"]}`,
		`{"id":2,"tag":"y","tags":["x","c"]}`,
		`{"id":3,"tag":"x","tags":["x"]}`,
	}
	cases := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "WHERE reads the input column",
			sql:  `SELECT unnest(tags) AS tag FROM docs WHERE tag = 'x' ORDER BY 1`,
			want: []string{`"a"`, `"b"`, `"x"`},
		},
		{
			name: "another SELECT item reads the input column",
			sql:  `SELECT unnest(tags) AS tag, upper(tag) FROM docs WHERE id = 2 ORDER BY 1`,
			want: []string{`"c"|"Y"`, `"x"|"Y"`},
		},
		{
			name: "ORDER BY sees the output alias",
			sql:  `SELECT id, unnest(tags) AS tag FROM docs ORDER BY tag DESC, id`,
			want: []string{`2|"x"`, `3|"x"`, `2|"c"`, `1|"b"`, `1|"a"`},
		},
		{
			name: "JOIN ON reads the authored relations",
			sql:  `SELECT unnest(d.tags) AS tag, e.id FROM docs d JOIN docs e ON e.tag = d.tag AND e.id <> d.id ORDER BY 1, 2`,
			want: []string{`"a"|3`, `"b"|3`, `"x"|1`},
		},
		{
			name: "GROUP BY output alias with an input-column filter",
			sql:  `SELECT unnest(tags) AS u, count(*) FROM docs WHERE tag = 'x' GROUP BY u ORDER BY u`,
			want: []string{`"a"|1`, `"b"|1`, `"x"|1`},
		},
		{
			name: "GROUP BY an input column beside the output",
			sql:  `SELECT unnest(tags) AS u, tag FROM docs GROUP BY 1, tag ORDER BY 1, 2`,
			want: []string{`"a"|"x"`, `"b"|"x"`, `"c"|"y"`, `"x"|"x"`, `"x"|"y"`},
		},
		{
			name: "HAVING over the grouped output",
			sql:  `SELECT unnest(tags) AS tag, count(*) FROM docs GROUP BY 1 HAVING count(*) >= 2`,
			want: []string{`"x"|2`},
		},
		{
			name: "the default output name is not a column",
			sql:  `SELECT unnest(tags) FROM docs WHERE unnest = 'x'`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tableFunctionRows(t, tc.sql, nil, docs...)
			if strings.Join(got, "\n") != strings.Join(tc.want, "\n") {
				t.Fatalf("rows =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

func TestSQLUnnestRejectsUnsupportedForms(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`SELECT unnest(tags), unnest(nums) FROM docs`, "only one set-returning unnest"},
		{`SELECT unnest(tags) AS x, count(*) FROM docs`, "must also be a GROUP BY key"},
		{`SELECT unnest(tags, nums) FROM docs`, "multi-argument unnest"},
		{`SELECT unnest(tags) || 'x' FROM docs`, "whole SELECT item"},
		{`SELECT x FROM unnest(later.tags) AS x, docs AS later`, "earlier FROM items"},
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

	segment := mustSegment(t, `{"id":1,"tags":"plain"}`)
	statement, err := PrepareStatement(`SELECT x FROM docs, unnest(docs.id) AS x`)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Release()
	var exec Exec
	defer exec.Release()
	_, err = statement.RunInto(&exec, FromSegment(segment), nil)
	var argErr *TableFunctionArgumentError
	if !errors.As(err, &argErr) {
		t.Fatalf("non-array argument err = %v", err)
	}
}

func TestSQLUnnestWarmZeroAlloc(t *testing.T) {
	segment := mustSegment(t, tableFunctionDocs...)
	for _, tc := range []struct {
		sql  string
		args []any
		rows int
	}{
		{`SELECT docs.id, x FROM docs, unnest(docs.tags) AS x`, nil, 5},
		{`SELECT docs.id, x FROM docs LEFT JOIN LATERAL unnest(docs.tags) AS x ON true`, nil, 7},
		{`SELECT u.v, u.n FROM unnest(?::text[]) WITH ORDINALITY AS u(v, n)`, []any{"{a,b,c}"}, 3},
	} {
		statement, err := PrepareStatement(tc.sql)
		if err != nil {
			t.Fatal(err)
		}
		var exec Exec
		run := func() {
			cursor, runErr := statement.RunInto(&exec, FromSegment(segment), tc.args)
			if runErr != nil {
				t.Fatal(runErr)
			}
			n := 0
			for cursor.Next() {
				n++
			}
			if n != tc.rows {
				t.Fatalf("%s: rows = %d, want %d", tc.sql, n, tc.rows)
			}
		}
		run()
		if allocs := alloctest.PerRun(50, run); allocs != 0 {
			t.Errorf("%s: warm run allocated %.2f/run", tc.sql, allocs)
		}
		exec.Release()
		statement.Release()
	}
}
