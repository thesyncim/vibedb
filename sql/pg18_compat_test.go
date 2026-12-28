package sql

import "testing"

func TestParenBooleanPredicateIsTests(t *testing.T) {
	cases := []string{
		`SELECT id FROM t WHERE (val > 0) IS NULL`,
		`SELECT id FROM t WHERE (val > 0) IS NOT NULL`,
		`SELECT id FROM t WHERE (val > 0) IS TRUE`,
		`SELECT id FROM t WHERE (val > 0) IS NOT TRUE`,
		`SELECT id FROM t WHERE (val > 0) IS FALSE`,
		`SELECT id FROM t WHERE (val > 0) IS NOT FALSE`,
		`SELECT id FROM t WHERE (val > 0) IS UNKNOWN`,
		`SELECT id FROM t WHERE (val > 0) IS NOT UNKNOWN`,
		`SELECT id FROM t WHERE (a = 1 AND b = 2) IS NULL`,
		`SELECT id FROM t WHERE ((val > 0)) IS NOT FALSE`,
		`SELECT id FROM t WHERE (val IS NULL) IS FALSE`,
	}
	for _, src := range cases {
		stmt, err := Parse(src)
		if err != nil {
			t.Errorf("Parse(%q) failed: %v", src, err)
			continue
		}
		if stmt.Where == nil {
			t.Errorf("Parse(%q) produced nil WHERE", src)
		}
	}
}

func TestBindColumnTypesArraySubscriptRewrite(t *testing.T) {
	stmt, err := ParseStatement(`SELECT id, tags[1] AS first_elem, tags[0] AS zero_elem, tags[4] FROM p WHERE tags[1] = 1 AND tags[2] IS NULL`)
	if err != nil {
		t.Fatal(err)
	}
	if err := BindColumnTypes(stmt.Select, func(table, pointer string) SQLType {
		if table == "p" && pointer == "/tags" {
			return SQLTypeArray
		}
		return SQLTypeUnknown
	}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		col := stmt.Select.Columns[i]
		if col.Scalar == nil || col.Scalar.Kind != ScalarBinary || col.Scalar.Op != ScalarSubscript {
			t.Fatalf("col[%d] = %+v, want ScalarSubscript", i, col)
		}
	}
	if got := stmt.Select.Columns[3].Alias; got != "tags" {
		t.Fatalf("unaliased subscript alias = %q, want %q", got, "tags")
	}
	if stmt.Select.Where == nil || len(stmt.Select.Where.Kids) != 2 {
		t.Fatalf("unexpected WHERE: %+v", stmt.Select.Where)
	}
	if k := stmt.Select.Where.Kids[0]; k.Kind != ExprScalarCompare || k.ScalarLeft == nil || k.ScalarLeft.Op != ScalarSubscript {
		t.Fatalf("WHERE[0] = %+v, want ExprScalarCompare over ScalarSubscript", k)
	}
	if k := stmt.Select.Where.Kids[1]; k.Kind != ExprScalarIsNull || k.ScalarLeft == nil || k.ScalarLeft.Op != ScalarSubscript {
		t.Fatalf("WHERE[1] = %+v, want ExprScalarIsNull over ScalarSubscript", k)
	}

	// Untyped/JSON columns must keep 0-based JSON Pointer path syntax untouched.
	jstmt, err := ParseStatement(`SELECT doc[0] FROM j`)
	if err != nil {
		t.Fatal(err)
	}
	if err := BindColumnTypes(jstmt.Select, func(table, pointer string) SQLType {
		if table == "j" && pointer == "/doc" {
			return SQLTypeJSONB
		}
		return SQLTypeUnknown
	}); err != nil {
		t.Fatal(err)
	}
	if jstmt.Select.Columns[0].Scalar != nil || jstmt.Select.Columns[0].Path == nil || jstmt.Select.Columns[0].Path.Spec() != "/doc/0" {
		t.Fatalf("jsonb subscript was unexpectedly rewritten: %+v", jstmt.Select.Columns[0])
	}
}
