package sql

import (
	"strings"
	"testing"
)

func TestPG18Wave3NameTypedConstantAndArrayCast(t *testing.T) {
	stmt, err := Parse(`SELECT name 'name string' = name 'name string' AS "True"`)
	if err != nil {
		t.Fatalf("parse name typed constant: %v", err)
	}
	if stmt.Where != nil || len(stmt.Columns) != 1 || stmt.Columns[0].Alias != "True" {
		t.Fatalf("unexpected name statement shape: %+v", stmt)
	}

	stmt, err = Parse(`SELECT parse_ident('foo.boo[]', strict => false), parse_ident('a.b')::name[]`)
	if err != nil {
		t.Fatalf("parse parse_ident calls: %v", err)
	}
	if len(stmt.Columns[0].Scalar.Whens) != 2 {
		t.Fatalf("expected 2 args for parse_ident named arg, got %d", len(stmt.Columns[0].Scalar.Whens))
	}
	if stmt.Columns[1].Scalar.Cast != ScalarCastArray || stmt.Columns[1].Scalar.CastHint != ScalarCastHintName {
		t.Fatalf("expected ::name[] cast hint, got cast=%v hint=%v", stmt.Columns[1].Scalar.Cast, stmt.Columns[1].Scalar.CastHint)
	}
	printed, err := AppendSelect(nil, stmt)
	if err != nil {
		t.Fatalf("print parse_ident: %v", err)
	}
	if !strings.Contains(string(printed), "::name[]") {
		t.Fatalf("printed SQL missing ::name[]: %s", printed)
	}
}

func TestPG18Wave3OrderByUsingAndDistinctOn(t *testing.T) {
	stmt, err := Parse(`SELECT DISTINCT ON (a) a, b, c FROM t ORDER BY a USING <, b USING >, c USING <`)
	if err != nil {
		t.Fatalf("parse ORDER BY USING: %v", err)
	}
	if len(stmt.OrderBy) != 3 {
		t.Fatalf("expected 3 ORDER BY terms, got %d", len(stmt.OrderBy))
	}
	if stmt.OrderBy[0].Desc || !stmt.OrderBy[1].Desc || stmt.OrderBy[2].Desc {
		t.Fatalf("unexpected Desc flags: %+v %+v %+v", stmt.OrderBy[0].Desc, stmt.OrderBy[1].Desc, stmt.OrderBy[2].Desc)
	}

	_, err = Parse(`SELECT DISTINCT ON (a, c) a, b, c FROM t ORDER BY a USING <, b USING <, c USING <`)
	if err == nil || !strings.Contains(err.Error(), "SELECT DISTINCT ON expressions must match initial ORDER BY expressions") {
		t.Fatalf("expected DISTINCT ON mismatch error, got %v", err)
	}
}

func TestPG18Wave3GenerateSeriesCastLiterals(t *testing.T) {
	stmt, err := Parse(`SELECT * FROM generate_series('+4567890123456789'::int8, '+4567890123456799'::int8, 2)`)
	if err != nil {
		t.Fatalf("parse generate_series cast args: %v", err)
	}
	rows := stmt.From[0].Query.Set.Root.Values.Rows
	if len(rows) != 6 {
		t.Fatalf("expected 6 generated rows, got %d", len(rows))
	}
	if rows[0].Values[0].Operand.Text != "4567890123456789" || rows[5].Values[0].Operand.Text != "4567890123456799" {
		t.Fatalf("unexpected range endpoints: %q .. %q", rows[0].Values[0].Operand.Text, rows[5].Values[0].Operand.Text)
	}

	_, err = Parse(`SELECT * FROM generate_series('+4567890123456789'::int8, '+4567890123456799'::int8, 0)`)
	if err == nil || !strings.Contains(err.Error(), "step size cannot equal zero") {
		t.Fatalf("expected step size error, got %v", err)
	}
}
