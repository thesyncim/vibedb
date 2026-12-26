package sql

import "testing"

func TestRewriteLikeEscapeToBackslash(t *testing.T) {
	cases := []struct {
		pattern string
		esc     string
		want    string
	}{
		{"abc%", "", "abc%"},
		{`a\b`, "", `a\\b`},
		{"a!%b!_c", "!", `a\%b\_c`},
		{`a!\b\c`, "!", `a\\b\\c`},
		{"abc!", "!", "abc!"},
		{"a!é%b", "!", `a\é%b`},
		{"a§%b§_c", "§", `a\%b\_c`},
		{"a§é", "§", `a\é`},
		{"plain_pattern", "!", "plain_pattern"},
	}
	for _, tc := range cases {
		if got := rewriteLikeEscapeToBackslash(tc.pattern, tc.esc); got != tc.want {
			t.Fatalf("rewriteLikeEscapeToBackslash(%q, %q) = %q, want %q", tc.pattern, tc.esc, got, tc.want)
		}
	}
	if allocs := testing.AllocsPerRun(200, func() {
		_ = rewriteLikeEscapeToBackslash("plain_pattern", "!")
	}); allocs != 0 {
		t.Fatalf("no-op rewriteLikeEscapeToBackslash allocs = %.1f, want 0", allocs)
	}
}

func TestJSONTypeAppendAndStringZeroAllocs(t *testing.T) {
	buf := make([]byte, 0, 64)
	cases := []struct {
		typ  JSONType
		want string
	}{
		{0, "ANY"},
		{TypeAny, "ANY"},
		{TypeNull, "NULL"},
		{TypeBool, "BOOL"},
		{TypeInteger, "INTEGER"},
		{TypeNumber, "NUMBER"},
		{TypeString, "STRING"},
		{TypeArray, "ARRAY"},
		{TypeObject, "OBJECT"},
		{TypeString | TypeNull, "NULL|STRING"},
		{TypeInteger | TypeNumber | TypeNull, "NULL|INTEGER|NUMBER"},
	}
	for _, tc := range cases {
		if got := tc.typ.String(); got != tc.want {
			t.Fatalf("JSONType(%d).String() = %q, want %q", tc.typ, got, tc.want)
		}
		if got := string(tc.typ.Append(buf[:0])); got != tc.want {
			t.Fatalf("JSONType(%d).Append() = %q, want %q", tc.typ, got, tc.want)
		}
		if allocs := testing.AllocsPerRun(200, func() {
			buf = tc.typ.Append(buf[:0])
		}); allocs != 0 {
			t.Fatalf("JSONType(%d).Append() allocs = %.1f, want 0", tc.typ, allocs)
		}
	}
	for _, typ := range []JSONType{0, TypeAny, TypeNull, TypeBool, TypeInteger, TypeNumber, TypeString, TypeArray, TypeObject} {
		if allocs := testing.AllocsPerRun(200, func() {
			_ = typ.String()
		}); allocs != 0 {
			t.Fatalf("JSONType(%d).String() allocs = %.1f, want 0", typ, allocs)
		}
	}
}

func BenchmarkParserSlabPaths(b *testing.B) {
	cases := []struct {
		name string
		src  string
	}{
		{"CreateTableFK", `CREATE TABLE orders (id BIGINT PRIMARY KEY, user_id BIGINT REFERENCES users(id), code VARCHAR(32), amt NUMERIC(12,2), UNIQUE (user_id, code)) WITH (fillfactor = 90)`},
		{"AlterTableMulti", `ALTER TABLE orders ADD COLUMN note VARCHAR(64), ADD CONSTRAINT uq_note UNIQUE (note)`},
		{"DistinctOn", `SELECT DISTINCT ON (team, role) team, role, score FROM docs ORDER BY team, role, score DESC LIMIT 5`},
		{"RowCompare", `SELECT id FROM docs WHERE (a, b, c) >= (1, 2, 3)`},
		{"AnyArray", `SELECT id FROM docs WHERE a = ANY(ARRAY[1, 2, 3, 4])`},
		{"GenerateSeries", `SELECT x FROM generate_series(1, 50) AS g(x)`},
		{"UnnestOrdinality", `SELECT a, b, ord FROM UNNEST(ARRAY['x', 'y', 'z'], ARRAY[1, 2]) WITH ORDINALITY AS u(a, b, ord)`},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var p Parser
			var stmt Statement
			if err := p.ParseStatement(&stmt, tc.src); err != nil {
				b.Fatalf("parse %s: %v", tc.name, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := p.ParseStatement(&stmt, tc.src); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	b.Run("AppendOrderedAgg", func(b *testing.B) {
		var p Parser
		var stmt SelectStmt
		const src = `SELECT ARRAY_AGG(x ORDER BY x DESC) FROM docs`
		if err := p.Parse(&stmt, src); err != nil {
			b.Fatal(err)
		}
		buf := make([]byte, 0, 256)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			buf, err = AppendSelect(buf[:0], &stmt)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
