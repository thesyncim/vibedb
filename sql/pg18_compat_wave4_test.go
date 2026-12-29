package sql

import "testing"

func TestPG18Wave4SyntaxAndEscapes(t *testing.T) {
	// Octal escape in E'...' string literal (\002 -> byte 0x02).
	sel, err := Parse(`SELECT parse_ident(E'"c".X XXXX\002XXXXXX')`)
	if err != nil {
		t.Fatalf("parse octal E-string: %v", err)
	}
	arg := sel.Columns[0].Scalar.Whens[0].Result
	want := "\"c\".X XXXX\x02XXXXXX"
	if arg.Value.Text != want {
		t.Fatalf("octal E-string = %q, want %q", arg.Value.Text, want)
	}

	// FROM parse_ident(...) AS a lowers to a 1-row derived SELECT.
	sel, err = Parse(`SELECT length(a[1]), length(a[2]) FROM parse_ident('foo.boo') AS a`)
	if err != nil {
		t.Fatalf("parse FROM parse_ident: %v", err)
	}
	if len(sel.From) != 1 || sel.From[0].Kind != RelationDerived || sel.From[0].Alias != "a" {
		t.Fatalf("unexpected FROM ref: %+v", sel.From)
	}

	// Functional float8()/float4() casts preserve FunctionalCast flag.
	sel, err = Parse(`SELECT float8(q1), float4(q2) FROM int8_tbl`)
	if err != nil {
		t.Fatalf("parse float8/float4 casts: %v", err)
	}
	for i, wantHint := range []ScalarCastHint{ScalarCastHintFloat8, ScalarCastHintFloat4} {
		expr := sel.Columns[i].Scalar
		if expr == nil || expr.Kind != ScalarCast || expr.CastHint != wantHint || !expr.FunctionalCast {
			t.Fatalf("col %d: got %+v, want functional cast hint %v", i, expr, wantHint)
		}
	}

	// Bitwise operators &, |, #, ~ parse cleanly.
	sel, err = Parse(`SELECT q1 & q2 AS "and", q1 | q2 AS "or", q1 # q2 AS "xor", ~q1 AS "not" FROM int8_tbl`)
	if err != nil {
		t.Fatalf("parse bitwise ops: %v", err)
	}
	if sel.Columns[3].Scalar == nil || sel.Columns[3].Scalar.Op != ScalarBitNot {
		t.Fatalf("expected ScalarBitNot for ~q1, got %+v", sel.Columns[3].Scalar)
	}
	if printed, err := AppendSelect(nil, sel); err != nil || len(printed) == 0 {
		t.Fatalf("print bitwise ops: %q, %v", printed, err)
	}

	// UPDATE preserves unquoted default alias case for table-qualified WHERE.
	stmt, err := ParseStatement(`UPDATE CASE_TBL SET i = 1 FROM CASE2_TBL b WHERE b.j = -CASE_TBL.i`)
	if err != nil {
		t.Fatalf("parse UPDATE CASE_TBL: %v", err)
	}
	if stmt.Update.Table != "case_tbl" || stmt.Update.Filter.From[0].Alias != "CASE_TBL" {
		t.Fatalf("UPDATE ref = (%q, %q), want (case_tbl, CASE_TBL)",
			stmt.Update.Table, stmt.Update.Filter.From[0].Alias)
	}

	// random() parses as a built-in scalar function.
	if _, err := Parse(`SELECT random(), floor(random())`); err != nil {
		t.Fatalf("parse random(): %v", err)
	}
}
