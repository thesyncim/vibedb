package sql

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestAppendJSONQuotedSWAR(t *testing.T) {
	cases := []string{
		"",
		"a",
		"1234567",
		"12345678",
		"123456789abcdef0",
		"safe ascii string without escapes 0123456789!@#$%^&*()",
		`"`,
		`\`,
		"0123456\"89abcdef",
		"01234567\"9abcdef",
		"01234567\\9abcdef",
		"0123456789abcde\"",
		"0123456789abcde\\",
		"line1\nline2\r\ntab\t\b\f\x00\x01\x1f",
		"a\x1f\"\\b\x7f",
		"café naïve 日本語 🚀",
		strings.Repeat("abcdefgh", 16) + "\"end",
		strings.Repeat("x", 7) + "\x00" + strings.Repeat("y", 9),
	}
	buf := make([]byte, 0, 256)
	for _, s := range cases {
		got := string(appendJSONQuoted(buf[:0], s))
		raw, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		// encoding/json escapes <, >, & as \u00xx; compare decoded round-trip
		// and exact bytes when none of those appear.
		if !strings.ContainsAny(s, "<>&") && got != string(raw) {
			t.Fatalf("appendJSONQuoted(%q) = %q, want %q", s, got, string(raw))
		}
		var decoded string
		if err := json.Unmarshal([]byte(got), &decoded); err != nil {
			t.Fatalf("appendJSONQuoted(%q) produced invalid JSON %q: %v", s, got, err)
		}
		if decoded != s {
			t.Fatalf("appendJSONQuoted(%q) round-tripped to %q", s, decoded)
		}
	}
	const longSafe = "this is a long plain ascii literal with zero json escape sequences anywhere!"
	if allocs := testing.AllocsPerRun(200, func() {
		buf = appendJSONQuoted(buf[:0], longSafe)
	}); allocs != 0 {
		t.Fatalf("appendJSONQuoted allocated %.1f times/run, want 0", allocs)
	}
}

func TestRewriteLikeEscapeToBackslashLongAndEdgeCases(t *testing.T) {
	longNoOp := strings.Repeat("plain_segment_", 10)
	if got := rewriteLikeEscapeToBackslash(longNoOp, "!"); got != longNoOp {
		t.Fatalf("expected no-op rewrite for %q, got %q", longNoOp, got)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		_ = rewriteLikeEscapeToBackslash(longNoOp, "!")
	}); allocs != 0 {
		t.Fatalf("no-op long rewriteLikeEscapeToBackslash allocs = %.1f, want 0", allocs)
	}
	longRewrite := strings.Repeat("abc_", 25) + "!%def\\g"
	wantRewrite := strings.Repeat("abc_", 25) + `\%def\\g`
	if got := rewriteLikeEscapeToBackslash(longRewrite, "!"); got != wantRewrite {
		t.Fatalf("rewriteLikeEscapeToBackslash long = %q, want %q", got, wantRewrite)
	}
	// Stack-buffer fast path (<= 64 bytes) with ASCII and multi-byte escapes.
	if got := rewriteLikeEscapeToBackslash(`foo!%bar`, "!"); got != `foo\%bar` {
		t.Fatalf("got %q, want %q", got, `foo\%bar`)
	}
	if got := rewriteLikeEscapeToBackslash(`foo§!§_`, "§"); got != `foo\!\_` {
		t.Fatalf("got %q, want %q", got, `foo\!\_`)
	}
	if got := rewriteLikeEscapeToBackslash(`foo!`, "!"); got != `foo!` {
		t.Fatalf("got %q, want %q", got, `foo!`)
	}
}

func TestDistinctOnWarmZeroAllocs(t *testing.T) {
	const src = `SELECT DISTINCT ON (team, role) team, role, score FROM docs ORDER BY team, role, score DESC LIMIT 5`
	var p Parser
	var stmt Statement
	for range 2 {
		if err := p.ParseStatement(&stmt, src); err != nil {
			t.Fatalf("warm-up ParseStatement: %v", err)
		}
	}
	allocs := testing.AllocsPerRun(200, func() {
		if err := p.ParseStatement(&stmt, src); err != nil {
			t.Fatalf("ParseStatement: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warmed DISTINCT ON allocated %.1f times/run, want 0", allocs)
	}
}

func TestGenerateSeriesAndUnnestDerivedValues(t *testing.T) {
	cases := []struct {
		sql      string
		wantRows int
	}{
		{`SELECT x FROM generate_series(1, 5) AS g(x)`, 5},
		{`SELECT x FROM generate_series(5, 1, -2) AS g(x)`, 3},
		{`SELECT x FROM generate_series(5, 1) AS g(x)`, 0},
		{`SELECT x FROM generate_series(3, 3) AS g(x)`, 1},
		{`SELECT a, b, ord FROM UNNEST(ARRAY['x', 'y', 'z'], ARRAY[1, 2]) WITH ORDINALITY AS u(a, b, ord)`, 3},
	}
	for _, tc := range cases {
		var p Parser
		var stmt Statement
		if err := p.ParseStatement(&stmt, tc.sql); err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		rows := stmt.Select.From[0].Query.Set.Root.Values.Rows
		if len(rows) != tc.wantRows {
			t.Fatalf("%s: got %d rows, want %d", tc.sql, len(rows), tc.wantRows)
		}
	}
}

func TestReversedNumericComparisonFoldsToExprCompare(t *testing.T) {
	var p Parser
	var stmt SelectStmt
	if err := p.Parse(&stmt, `SELECT id FROM docs WHERE 10 < score`); err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if stmt.Where == nil || stmt.Where.Kind != ExprCompare || stmt.Where.Op != OpGt {
		t.Fatalf("got Where = %+v, want ExprCompare OpGt", stmt.Where)
	}
	if stmt.Where.Value.Kind != OperandNumber || stmt.Where.Value.Text != "10" {
		t.Fatalf("got Value = %+v, want OperandNumber 10", stmt.Where.Value)
	}
	// Verify AppendSelect round-trips the folded comparison cleanly.
	var buf [128]byte
	printed, err := AppendSelect(buf[:0], &stmt)
	if err != nil {
		t.Fatalf("AppendSelect: %v", err)
	}
	var reparsed SelectStmt
	if err := p.Parse(&reparsed, string(printed)); err != nil {
		t.Fatalf("reparse %q: %v", printed, err)
	}
	if reparsed.Where == nil || reparsed.Where.Kind != ExprCompare || reparsed.Where.Op != OpGt {
		t.Fatalf("reparsed Where = %+v, want ExprCompare OpGt", reparsed.Where)
	}
}

func TestSameScalarExprChecksCastHintAndSubqueryIdentity(t *testing.T) {
	i4 := &ScalarExpr{Kind: ScalarCast, Cast: ScalarCastNumeric, CastHint: ScalarCastHintInt4}
	i8 := &ScalarExpr{Kind: ScalarCast, Cast: ScalarCastNumeric, CastHint: ScalarCastHintInt8}
	if SameScalarExpr(i4, i8) {
		t.Fatal("SameScalarExpr treated int4 and int8 casts as equal")
	}
	if !SameScalarExpr(i4, &ScalarExpr{Kind: ScalarCast, Cast: ScalarCastNumeric, CastHint: ScalarCastHintInt4}) {
		t.Fatal("SameScalarExpr rejected identical int4 casts")
	}
	sub1 := &ScalarExpr{Kind: ScalarSubquery}
	sub2 := &ScalarExpr{Kind: ScalarSubquery}
	if SameScalarExpr(sub1, sub2) {
		t.Fatal("SameScalarExpr treated distinct ScalarSubquery nodes as equal")
	}
	if !SameScalarExpr(sub1, sub1) {
		t.Fatal("SameScalarExpr rejected identical ScalarSubquery pointer")
	}
}

func TestArrayLiteralBoundsAndNesting(t *testing.T) {
	var p Parser
	var stmt SelectStmt
	var b strings.Builder
	b.WriteString("SELECT id FROM docs WHERE a = ANY(ARRAY[")
	for i := range maxClauseItems + 1 {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('1')
	}
	b.WriteString("])")
	if err := p.Parse(&stmt, b.String()); err == nil {
		t.Fatal("expected rejection for oversized ANY(ARRAY[...])")
	}

	b.Reset()
	b.WriteString("SELECT ARRAY[")
	for i := range maxClauseItems + 1 {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('1')
	}
	b.WriteString("] FROM docs")
	if err := p.Parse(&stmt, b.String()); err == nil {
		t.Fatal("expected rejection for oversized scalar ARRAY[...]")
	}

	if err := p.Parse(&stmt, "SELECT ARRAY[ARRAY[1, 2], ARRAY[3, 4]] FROM docs"); err != nil {
		t.Fatalf("nested ARRAY[...] failed: %v", err)
	}
	outer := stmt.Columns[0].Scalar
	if outer == nil || outer.Kind != ScalarFunc || len(outer.Whens) != 2 {
		t.Fatalf("unexpected outer ARRAY AST: %+v", outer)
	}
	for i, w := range outer.Whens {
		if w.Result == nil || w.Result.Kind != ScalarFunc || len(w.Result.Whens) != 2 {
			t.Fatalf("unexpected inner ARRAY[%d] AST: %+v", i, w.Result)
		}
	}
}

func TestPrintMalformedASTNoPanic(t *testing.T) {
	if _, _, _, ok := numberSeries([]SetValuesRow{{Values: nil}}); ok {
		t.Fatal("numberSeries accepted empty row")
	}
	if _, _, ok := (&ScalarExpr{
		Kind: ScalarCase,
		Whens: []ScalarWhen{{
			Predicate: &Expr{Kind: ExprNot},
			Result:    &ScalarExpr{Kind: ScalarLiteral, Value: Operand{Kind: OperandBool, Bool: true}},
		}},
		Else: &ScalarExpr{Kind: ScalarLiteral, Value: Operand{Kind: OperandBool, Bool: false}},
	}).booleanTest(); ok {
		t.Fatal("booleanTest accepted malformed ExprNot")
	}
	if (&Expr{Kind: ExprScalarCompare}).sharedNode() != (sharedKey{}) {
		t.Fatal("sharedNode accepted nil ScalarLeft")
	}
	var buf [64]byte
	for name, where := range map[string]*Expr{
		"not_empty":     {Kind: ExprNot},
		"between_short": {Kind: ExprBetween, Path: &PathExpr{Source: 0, Segments: []Segment{{Key: "x"}}}},
	} {
		stmt := &SelectStmt{
			Columns: []ResultColumn{{Path: &PathExpr{Source: 0, Segments: []Segment{{Key: "x"}}}}},
			From:    []TableRef{{Kind: RelationTable, Name: "t", Alias: "t"}},
			Where:   where,
		}
		if _, err := AppendSelect(buf[:0], stmt); err == nil {
			t.Fatalf("AppendSelect(%s) succeeded, want UnprintableError", name)
		}
	}
	negOrder := &SelectStmt{
		Columns: []ResultColumn{{Path: &PathExpr{Source: 0, Segments: []Segment{{Key: "x"}}}}},
		From:    []TableRef{{Kind: RelationTable, Name: "t", Alias: "t"}},
		OrderBy: []OrderTerm{{Output: -1}},
	}
	if _, err := AppendSelect(buf[:0], negOrder); err == nil {
		t.Fatal("AppendSelect(negative ORDER BY output) succeeded, want UnprintableError")
	}
}
