package sql

import "testing"

func TestSOTAAppendSelectAndUnsupportedZeroAllocs(t *testing.T) {
	queries := []string{
		benchSimple,
		benchFiltered,
		benchGrouped,
		benchJoin,
		benchRich,
		benchSetExpression,
		`SELECT DISTINCT ON (team) team, score FROM docs ORDER BY 1, 2 DESC LIMIT 5`,
		`SELECT id FROM generate_series(1, 10, 2) AS g`,
	}
	var p Parser
	var stmt SelectStmt
	buf := make([]byte, 0, 512)
	for _, src := range queries {
		if err := p.Parse(&stmt, src); err != nil {
			t.Fatalf("Parse(%q): %v", src, err)
		}
		var err error
		buf, err = AppendSelect(buf[:0], &stmt)
		if err != nil {
			t.Fatalf("AppendSelect(%q): %v", src, err)
		}
		allocs := testing.AllocsPerRun(200, func() {
			var aerr error
			buf, aerr = AppendSelect(buf[:0], &stmt)
			if aerr != nil {
				t.Fatal(aerr)
			}
		})
		if allocs != 0 {
			t.Fatalf("AppendSelect(%q) allocs/run = %.1f, want 0", src, allocs)
		}
	}

	// Verify unsupportedStatementReason handles admitted and unsupported kinds
	// without allocating, and preserves exact classification.
	for _, tc := range []struct {
		text string
		kw   keyword
		want bool
	}{
		{"SELECT", kwSelect, false},
		{"WITH", kwWith, false},
		{"EXPLAIN", kwExplain, false},
		{"ALTER", kwAlter, false},
		{"SET", kwSet, false},
		{"VALUES", kwValues, false},
		{"MERGE", kwMerge, false},
		{"ANALYZE", kwAnalyze, false},
		{"copy", kwNone, true},
		{"REPLACE", kwReplace, true},
		{"deallocate", kwNone, false},
		{"unknown_word", kwNone, false},
	} {
		tok := token{kind: tokIdent, kw: tc.kw, text: tc.text}
		if _, got := unsupportedStatementReason(tok); got != tc.want {
			t.Fatalf("unsupportedStatementReason(%q) = %v, want %v", tc.text, got, tc.want)
		}
		if allocs := testing.AllocsPerRun(200, func() {
			_, _ = unsupportedStatementReason(tok)
		}); allocs != 0 {
			t.Fatalf("unsupportedStatementReason(%q) allocs = %.1f, want 0", tc.text, allocs)
		}
	}

	// Verify scalarTypedStringHead matches every supported & rejected head word.
	for _, tc := range []struct {
		text   string
		target ScalarCastTarget
		ok     bool
		known  bool
	}{
		{"int", ScalarCastNumeric, true, true},
		{"INT4", ScalarCastNumeric, true, true},
		{"integer", ScalarCastNumeric, true, true},
		{"smallint", ScalarCastNumeric, true, true},
		{"bigint", ScalarCastNumeric, true, true},
		{"text", ScalarCastText, true, true},
		{"DATE", ScalarCastText, true, true},
		{"interval", ScalarCastText, true, true},
		{"timestamp", ScalarCastText, true, true},
		{"timestamptz", ScalarCastText, true, true},
		{"bool", ScalarCastBoolean, true, true},
		{"BOOLEAN", ScalarCastBoolean, true, true},
		{"json", 0, false, true},
		{"jsonb", 0, false, true},
		{"numeric", 0, false, true},
		{"decimal", 0, false, true},
		{"varchar", 0, false, true},
		{"char", ScalarCastText, true, true},
		{"character", 0, false, true},
		{"pg_catalog", 0, false, true},
		{"u", 0, false, false},
		{"id", 0, false, false},
		{"organization_name", 0, false, false},
	} {
		target, ok, known := scalarTypedStringHead(token{kind: tokIdent, text: tc.text})
		if target != tc.target || ok != tc.ok || known != tc.known {
			t.Fatalf("scalarTypedStringHead(%q) = (%v, %v, %v), want (%v, %v, %v)",
				tc.text, target, ok, known, tc.target, tc.ok, tc.known)
		}
	}
}

func BenchmarkAppendSelect(b *testing.B) {
	cases := []struct {
		name string
		src  string
	}{
		{"Simple", benchSimple},
		{"GroupedAggregate", benchGrouped},
		{"Join", benchJoin},
		{"SetExpression", benchSetExpression},
		{"DistinctOnPos", `SELECT DISTINCT ON (team) team, score FROM docs ORDER BY 1, 2 DESC LIMIT 5`},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var p Parser
			var stmt SelectStmt
			if err := p.Parse(&stmt, tc.src); err != nil {
				b.Fatal(err)
			}
			buf := make([]byte, 0, 512)
			var err error
			buf, err = AppendSelect(buf[:0], &stmt)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(buf)))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				buf, err = AppendSelect(buf[:0], &stmt)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
