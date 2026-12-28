package query

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// existsScalarDatabase holds two tables: docs (the outer rows, each with
// a tag array) and notes (rows that point at a doc by k).
func existsScalarDatabase(t testing.TB) *store.Database {
	t.Helper()
	db := &store.Database{}
	put := func(name string, docs ...string) {
		coll, err := db.CreateTable(name, store.Options{ChunkDocuments: 2})
		if err != nil {
			t.Fatal(err)
		}
		for i, doc := range docs {
			if _, err := coll.Put(fmt.Appendf(nil, "%s%03d", name, i), []byte(doc)); err != nil {
				t.Fatal(err)
			}
		}
	}
	put("docs",
		`{"id":1,"k":10,"code":"A_one","tags":["red","blue"]}`,
		`{"id":2,"k":20,"code":"B_two","tags":[]}`,
		`{"id":3,"k":30,"code":"C_three","tags":null}`,
		`{"id":4,"k":40,"code":"a_four","tags":["green",null]}`,
	)
	put("notes",
		`{"id":1,"k":10,"body":"first note","flag":true}`,
		`{"id":2,"k":10,"body":"second","flag":false}`,
		`{"id":3,"k":40,"body":"Third Note","flag":true}`,
	)
	return db
}

func existsScalarRows(t *testing.T, db *store.Database, source string, args ...any) []string {
	t.Helper()
	statement, err := PrepareStatement(source)
	if err != nil {
		t.Fatalf("prepare %q: %v", source, err)
	}
	defer statement.Release()
	var exec Exec
	defer exec.Release()
	cursor, err := statement.RunInto(&exec, FromDatabase(db.Snapshot(), statement.Table()), args)
	if err != nil {
		t.Fatalf("run %q: %v", source, err)
	}
	var got []string
	for cursor.Next() {
		var row []string
		for col := range statement.Columns() {
			row = append(row, string(cursor.Cell(col).JSON()))
		}
		got = append(got, strings.Join(row, "|"))
	}
	return got
}

func TestSQLExistsBooleanScalar(t *testing.T) {
	db := existsScalarDatabase(t)
	cases := []struct {
		name string
		sql  string
		args []any
		want []string
	}{
		{
			name: "uncorrelated EXISTS OR EXISTS in the select list",
			sql: `SELECT EXISTS (SELECT 1 FROM notes WHERE body ILIKE ('% ' || ?)) OR ` +
				`EXISTS (SELECT 1 FROM docs WHERE upper(code) LIKE '%' || upper(?) || '%')`,
			args: []any{"note", "zzz"},
			want: []string{"true"},
		},
		{
			name: "both operands false",
			sql: `SELECT EXISTS (SELECT 1 FROM notes WHERE body ILIKE ('% ' || ?)) OR ` +
				`EXISTS (SELECT 1 FROM docs WHERE upper(code) LIKE '%' || upper(?) || '%')`,
			args: []any{"absent", "zzz"},
			want: []string{"false"},
		},
		{
			name: "EXISTS is never NULL and ignores the projection",
			sql:  `SELECT EXISTS (SELECT NULL FROM notes), EXISTS (SELECT id, body FROM notes WHERE id > 99)`,
			want: []string{"true|false"},
		},
		{
			name: "aggregate projection always yields a row",
			sql:  `SELECT EXISTS (SELECT count(*) FROM notes WHERE id > 99)`,
			want: []string{"true"},
		},
		{
			name: "NOT over EXISTS AND EXISTS",
			sql: `SELECT NOT (EXISTS (SELECT 1 FROM notes WHERE flag = true) AND ` +
				`EXISTS (SELECT 1 FROM notes WHERE id > 99))`,
			want: []string{"true"},
		},
		{
			name: "correlated EXISTS over unnest in the select list",
			sql:  `SELECT d.id, EXISTS (SELECT 1 FROM unnest(d.tags) AS u WHERE u = 'blue') FROM docs d ORDER BY d.id`,
			want: []string{"1|true", "2|false", "3|false", "4|false"},
		},
		{
			name: "correlated EXISTS inside CASE",
			sql: `SELECT d.id, CASE WHEN EXISTS (SELECT 1 FROM notes n WHERE n.k = d.k AND n.flag = true) ` +
				`THEN 'noted' ELSE 'plain' END FROM docs d ORDER BY d.id`,
			want: []string{`1|"noted"`, `2|"plain"`, `3|"plain"`, `4|"noted"`},
		},
		{
			name: "correlated NOT EXISTS AND EXISTS",
			sql: `SELECT d.id, NOT (EXISTS (SELECT 1 FROM notes n WHERE n.k = d.k) AND ` +
				`EXISTS (SELECT 1 FROM unnest(d.tags) AS u WHERE u = 'red')) FROM docs d ORDER BY d.id`,
			want: []string{"1|false", "2|true", "3|true", "4|true"},
		},
		{
			name: "WHERE EXISTS over unnest of an outer array",
			sql:  `SELECT d.id FROM docs d WHERE EXISTS (SELECT 1 FROM unnest(d.tags) AS u WHERE u = 'green') ORDER BY d.id`,
			want: []string{"4"},
		},
		{
			name: "WHERE NOT EXISTS over unnest keeps NULL and empty arrays",
			sql:  `SELECT d.id FROM docs d WHERE NOT EXISTS (SELECT 1 FROM unnest(d.tags) AS u WHERE u = 'red') ORDER BY d.id`,
			want: []string{"2", "3", "4"},
		},
		{
			name: "WHERE parameter OR correlated EXISTS, empty filter",
			sql: `SELECT d.id FROM docs d WHERE ? = '' OR EXISTS ` +
				`(SELECT 1 FROM unnest(d.tags) AS u WHERE upper(u) = ?) ORDER BY d.id`,
			args: []any{"", "RED"},
			want: []string{"1", "2", "3", "4"},
		},
		{
			name: "WHERE parameter OR correlated EXISTS, active filter",
			sql: `SELECT d.id FROM docs d WHERE ? = '' OR EXISTS ` +
				`(SELECT 1 FROM unnest(d.tags) AS u WHERE upper(u) = ?) ORDER BY d.id`,
			args: []any{"x", "RED"},
			want: []string{"1"},
		},
		{
			name: "WHERE predicate OR correlated EXISTS over a table",
			sql: `SELECT d.id FROM docs d WHERE d.id = 3 OR EXISTS ` +
				`(SELECT 1 FROM notes n WHERE n.k = d.k AND n.body LIKE 'T%') ORDER BY d.id`,
			want: []string{"3", "4"},
		},
		{
			name: "WHERE correlated EXISTS with a non-equality correlation",
			sql:  `SELECT d.id FROM docs d WHERE EXISTS (SELECT 1 FROM notes n WHERE n.k > d.k) ORDER BY d.id`,
			want: []string{"1", "2", "3"},
		},
		{
			name: "WHERE correlated EXISTS under a join",
			sql: `SELECT d.id FROM docs d JOIN notes m ON m.id = d.id WHERE EXISTS ` +
				`(SELECT 1 FROM notes n WHERE n.k = d.k AND n.flag = true) ORDER BY d.id`,
			want: []string{"1"},
		},
		{
			name: "projection of an outer column",
			sql:  `SELECT d.id FROM docs d WHERE EXISTS (SELECT d.code FROM notes n WHERE n.k = d.k) ORDER BY d.id`,
			want: []string{"1", "4"},
		},
		{
			name: "inner-only residual",
			sql:  `SELECT d.id FROM docs d WHERE EXISTS (SELECT 1 FROM notes n WHERE n.k = d.k AND n.id * 10 = n.k) ORDER BY d.id`,
			want: []string{"1"},
		},
		{
			name: "join inside the subquery",
			sql: `SELECT d.id FROM docs d WHERE EXISTS (SELECT 1 FROM notes n JOIN docs e ON e.k = n.k ` +
				`WHERE n.k = d.k AND e.code LIKE 'a%') ORDER BY d.id`,
			want: []string{"4"},
		},
		{
			name: "WITH inside the subquery",
			sql: `SELECT d.id FROM docs d WHERE EXISTS (WITH f AS (SELECT n.k FROM notes n WHERE n.flag = true) ` +
				`SELECT 1 FROM f WHERE f.k = d.k) ORDER BY d.id`,
			want: []string{"1", "4"},
		},
		{
			name: "grouping inside the subquery",
			sql: `SELECT d.id FROM docs d WHERE EXISTS (SELECT n.k FROM notes n WHERE n.k = d.k ` +
				`GROUP BY n.k HAVING count(*) > 1) ORDER BY d.id`,
			want: []string{"1"},
		},
		{
			name: "window inside the subquery",
			sql: `SELECT d.id FROM docs d WHERE EXISTS (SELECT row_number() OVER (ORDER BY n.id) FROM notes n ` +
				`WHERE n.k = d.k) ORDER BY d.id`,
			want: []string{"1", "4"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := existsScalarRows(t, db, tc.sql, tc.args...)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("rows = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSQLExistsRejectsCorrelatedSetOperation(t *testing.T) {
	for _, source := range []string{
		`SELECT d.id, EXISTS (SELECT n.id FROM notes n WHERE n.k = d.k UNION ALL SELECT 1 FROM notes) FROM docs d`,
		`SELECT d.id, (SELECT n.id FROM notes n WHERE n.k = d.k UNION ALL SELECT 1 FROM notes) FROM docs d`,
		`SELECT d.id FROM docs d WHERE d.id = 1 OR EXISTS (SELECT n.id FROM notes n WHERE n.k = d.k UNION SELECT 1 FROM notes)`,
	} {
		statement, err := PrepareStatement(source)
		if statement != nil {
			statement.Release()
		}
		var unsupported *sqlast.FeatureNotSupportedError
		if !errors.As(err, &unsupported) || !strings.Contains(err.Error(), "UNION/INTERSECT/EXCEPT") {
			t.Fatalf("%s: error = %v, want a feature refusal naming the set operation", source, err)
		}
		if want := strings.Index(source, "d.k"); unsupported.Pos != want {
			t.Fatalf("%s: position = %d, want %d", source, unsupported.Pos, want)
		}
	}
}

func TestSQLExistsRejectsMultiLevelCorrelation(t *testing.T) {
	source := `SELECT d.id FROM docs d WHERE EXISTS (SELECT 1 FROM notes n WHERE n.k = d.k AND ` +
		`EXISTS (SELECT 1 FROM notes x WHERE x.id = d.id))`
	statement, err := PrepareStatement(source)
	if statement != nil {
		statement.Release()
	}
	var unsupported *sqlast.FeatureNotSupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("error = %T %v, want a feature refusal", err, err)
	}
}

func TestSQLExistsScalarWarmZeroAlloc(t *testing.T) {
	db := existsScalarDatabase(t)
	catalog := db.Snapshot()
	for _, tc := range []struct {
		source string
		args   []any
	}{
		{`SELECT EXISTS (SELECT 1 FROM notes WHERE body ILIKE ('% ' || ?)) OR EXISTS (SELECT 1 FROM docs WHERE code = ?)`, []any{"note", "x"}},
		{`SELECT d.id, EXISTS (SELECT 1 FROM unnest(d.tags) AS u WHERE u = ?) FROM docs d`, []any{"red"}},
		{`SELECT d.id FROM docs d WHERE ? = '' OR EXISTS (SELECT 1 FROM unnest(d.tags) AS u WHERE u = ?)`, []any{"x", "red"}},
		{`SELECT d.id FROM docs d WHERE d.id = 3 OR EXISTS (SELECT 1 FROM notes n WHERE n.k = d.k AND n.flag = ?)`, []any{true}},
	} {
		source, args := tc.source, tc.args
		statement, err := PrepareStatement(source)
		if err != nil {
			t.Fatalf("prepare %q: %v", source, err)
		}
		var exec Exec
		run := func() {
			cursor, err := statement.RunInto(&exec, FromDatabase(catalog, statement.Table()), args)
			if err != nil {
				t.Fatal(err)
			}
			for cursor.Next() {
			}
		}
		run()
		if allocs := alloctest.PerRun(20, run); allocs != 0 {
			t.Errorf("%s: warm allocs = %v, want 0", source, allocs)
		}
		exec.Release()
		statement.Release()
	}
}
