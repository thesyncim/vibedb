package query

import (
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

var tsvectorDocs = []string{
	`{"id":1,"fts":"'alpha':1A 'beta':2,5 'gamma':3"}`,
	`{"id":2,"fts":"'beta':1 'delta':2"}`,
	`{"id":3,"fts":null}`,
	`{"id":4,"fts":""}`,
}

func TestSQLTSVectorToArray(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		args []any
		want []string
	}{
		{
			name: "sorted lexemes without positions or weights",
			sql:  `SELECT id, tsvector_to_array(fts) FROM docs ORDER BY id`,
			want: []string{`1|["alpha","beta","gamma"]`, `2|["beta","delta"]`, `3|null`, `4|[]`},
		},
		{
			name: "from to_tsvector",
			sql:  `SELECT tsvector_to_array(to_tsvector('simple', 'the quick brown fox the'))`,
			want: []string{`["brown","fox","quick","the"]`},
		},
		{
			name: "array_length and cardinality",
			sql:  `SELECT id, array_length(tsvector_to_array(fts), 1), cardinality(tsvector_to_array(fts)) FROM docs WHERE id < 3 ORDER BY id`,
			want: []string{`1|3|3`, `2|2|2`},
		},
		{
			name: "any over the computed array",
			sql:  `SELECT id FROM docs WHERE 'gamma' = ANY(tsvector_to_array(fts)) OR ? = ANY(tsvector_to_array(fts)) ORDER BY id`,
			args: []any{"delta"},
			want: []string{`1`, `2`},
		},
		{
			name: "lateral unnest",
			sql:  `SELECT x, count(*) FROM docs, unnest(tsvector_to_array(docs.fts)) AS x GROUP BY x ORDER BY count(*) DESC, x`,
			want: []string{`"beta"|2`, `"alpha"|1`, `"delta"|1`, `"gamma"|1`},
		},
		{
			name: "correlated overlap count against an outer array",
			sql: `WITH q AS (SELECT tsvector_to_array(to_tsvector('simple', ?)) AS lex)
				SELECT docs.id, (SELECT count(*) FROM unnest(tsvector_to_array(docs.fts)) lx WHERE lx = ANY(q.lex))
				FROM docs, q WHERE docs.id < 3 ORDER BY docs.id`,
			args: []any{"beta gamma omega"},
			want: []string{`1|2`, `2|1`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tableFunctionRows(t, tc.sql, tc.args, tsvectorDocs...)
			if strings.Join(got, "\n") != strings.Join(tc.want, "\n") {
				t.Fatalf("rows =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

// A correlated scalar subquery may compare against an outer array column with
// ANY/ALL; the array reaches the child as a bound parameter.
func TestSQLCorrelatedScalarSubqueryAnyOuterArray(t *testing.T) {
	got := tableFunctionRows(t,
		`SELECT docs.id, (SELECT count(*) FROM docs AS o WHERE o.id = ANY(docs.refs)),
			(SELECT count(*) FROM docs AS o WHERE o.id <> ALL(docs.refs))
		FROM docs ORDER BY docs.id`, nil,
		`{"id":1,"refs":[2,3]}`,
		`{"id":2,"refs":[]}`,
		`{"id":3,"refs":[1,9]}`,
	)
	want := []string{`1|2|1`, `2|0|3`, `3|1|2`}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("rows =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestSQLTSVectorToArrayWarmZeroAlloc(t *testing.T) {
	segment := mustSegment(t, tsvectorDocs...)
	statement, err := PrepareStatement(`SELECT id, tsvector_to_array(fts) FROM docs WHERE ? = ANY(tsvector_to_array(fts))`)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Release()
	var exec Exec
	defer exec.Release()
	args := []any{"beta"}
	run := func() {
		cursor, runErr := statement.RunInto(&exec, FromSegment(segment), args)
		if runErr != nil {
			t.Fatal(runErr)
		}
		n := 0
		for cursor.Next() {
			n++
		}
		if n != 2 {
			t.Fatalf("rows = %d, want 2", n)
		}
	}
	run()
	if allocs := alloctest.PerRun(100, run); allocs != 0 {
		t.Fatalf("warm tsvector_to_array allocated %.2f/run", allocs)
	}
}
