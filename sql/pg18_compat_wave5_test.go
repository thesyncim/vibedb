package sql

import (
	"errors"
	"strings"
	"testing"
)

func TestPG18Wave5DistinctOnCaretFloatLiteralsAndTrim(t *testing.T) {
	// DISTINCT ON mismatch caret points at the offending DISTINCT ON key on line 1.
	const q = "SELECT DISTINCT ON (string4, ten) string4, two, ten\n   FROM onek\n   ORDER BY string4 using <, two using <, ten using <;"
	_, err := Parse(q)
	var pe *ParseError
	if !errors.As(err, &pe) || !strings.Contains(pe.Msg, "SELECT DISTINCT ON expressions must match initial ORDER BY expressions") {
		t.Fatalf("unexpected error: %v", err)
	}
	wantPos := strings.Index(q, "ten)")
	if pe.Pos != wantPos {
		t.Fatalf("DISTINCT ON error pos = %d, want %d (%q)", pe.Pos, wantPos, q[pe.Pos:])
	}

	// float8 / float4 typed-string constants and functional casts both parse cleanly.
	sel, err := Parse(`SELECT sqrt(float8 '64'), power(float8 '144', float8 '0.5'), float4 '3.5', float8(42)`)
	if err != nil {
		t.Fatalf("parse float typed constants: %v", err)
	}
	if sel.Columns[3].Scalar.Kind != ScalarCast || !sel.Columns[3].Scalar.FunctionalCast {
		t.Fatalf("expected functional float8 cast, got %+v", sel.Columns[3].Scalar)
	}

	// VALUES preserves TypedConstant for float typed-string constants.
	sel, err = Parse(`SELECT x FROM (VALUES (float8 '-infinity'), (float8 '0')) AS t(x)`)
	if err != nil {
		t.Fatalf("parse VALUES float8 typed constant: %v", err)
	}
	v0 := sel.From[0].Query.Set.Root.Values.Rows[0].Values[0]
	if !v0.TypedConstant || v0.Cast != ScalarCastNumeric || v0.Operand.Text != "-infinity" {
		t.Fatalf("unexpected VALUES float8 cell: %+v", v0)
	}

	// TRIM([BOTH|LEADING|TRAILING] [chars] FROM str) lowers to btrim/ltrim/rtrim.
	for _, tc := range []struct {
		sql      string
		wantFunc string
		wantArgs int
	}{
		{`SELECT TRIM(BOTH FROM '  a  ')`, "btrim", 1},
		{`SELECT TRIM(LEADING FROM '  a  ')`, "ltrim", 1},
		{`SELECT TRIM(TRAILING FROM '  a  ')`, "rtrim", 1},
		{`SELECT TRIM(BOTH 'x' FROM 'xax')`, "btrim", 2},
		{`SELECT TRIM(LEADING 'x' FROM 'xax')`, "ltrim", 2},
		{`SELECT TRIM(TRAILING 'x' FROM 'xax')`, "rtrim", 2},
		{`SELECT TRIM(FROM '  a  ')`, "btrim", 1},
		{`SELECT TRIM('x' FROM 'xax')`, "btrim", 2},
		{`SELECT TRIM('  a  ')`, "trim", 1},
	} {
		parsed, err := Parse(tc.sql)
		if err != nil {
			t.Fatalf("parse %s: %v", tc.sql, err)
		}
		fn := parsed.Columns[0].Scalar
		if fn == nil || fn.Kind != ScalarFunc || fn.Value.Text != tc.wantFunc || len(fn.Whens) != tc.wantArgs {
			t.Fatalf("%s: got %+v, want func=%s argc=%d", tc.sql, fn, tc.wantFunc, tc.wantArgs)
		}
	}
}
