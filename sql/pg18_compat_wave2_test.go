package sql

import (
	"errors"
	"strings"
	"testing"
)

func TestPG18Wave2CharAndQCharParsing(t *testing.T) {
	stmt, err := Parse(`SELECT char 'c' = char 'c' AS true`)
	if err != nil {
		t.Fatalf("parse char typed constant: %v", err)
	}
	if stmt.Where != nil || len(stmt.Columns) != 1 || stmt.Columns[0].Alias != "true" {
		t.Fatalf("unexpected char statement shape: %+v", stmt)
	}

	stmt, err = Parse(`SELECT 'a'::"char", '\377'::"char"::text, 'a'::text::"char"`)
	if err != nil {
		t.Fatalf("parse quoted char casts: %v", err)
	}
	if stmt.Columns[0].Scalar.CastHint != ScalarCastHintQChar || stmt.Columns[0].Scalar.CastTypeName() != "char" {
		t.Fatalf("col[0] hint=%v name=%q, want QChar/char", stmt.Columns[0].Scalar.CastHint, stmt.Columns[0].Scalar.CastTypeName())
	}
	if stmt.Columns[1].Scalar.CastHint != ScalarCastHintNone || stmt.Columns[1].Scalar.CastTypeName() != "text" {
		t.Fatalf("col[1] hint=%v name=%q, want None/text", stmt.Columns[1].Scalar.CastHint, stmt.Columns[1].Scalar.CastTypeName())
	}
	if stmt.Columns[2].Scalar.CastHint != ScalarCastHintQChar || stmt.Columns[2].Scalar.CastTypeName() != "char" {
		t.Fatalf("col[2] hint=%v name=%q, want QChar/char", stmt.Columns[2].Scalar.CastHint, stmt.Columns[2].Scalar.CastTypeName())
	}
	printedBytes, err := AppendSelect(nil, stmt)
	if err != nil {
		t.Fatalf("print quoted char casts: %v", err)
	}
	printed := string(printedBytes)
	if !strings.Contains(printed, `::"char"`) {
		t.Fatalf("printed SQL missing quoted char cast: %s", printed)
	}
}

func TestPG18Wave2ShiftValuesAndAliases(t *testing.T) {
	stmt, err := Parse(`SELECT (-1::int2<<15)::text, ((-1::int2<<15)+1::int2)::text, (16>>2)`)
	if err != nil {
		t.Fatalf("parse shift expressions: %v", err)
	}
	printedBytes, err := AppendSelect(nil, stmt)
	if err != nil {
		t.Fatalf("print shift expressions: %v", err)
	}
	printed := string(printedBytes)
	if !strings.Contains(printed, "<<") || !strings.Contains(printed, ">>") {
		t.Fatalf("printed SQL missing shift operators: %s", printed)
	}

	stmt, err = Parse(`SELECT x, x::int2 FROM (VALUES (-2.5::float8), (0.5::float8)) t(x)`)
	if err != nil {
		t.Fatalf("parse VALUES float8 cast: %v", err)
	}
	rows := stmt.From[0].Query.Set.Root.Values.Rows
	if got := rows[0].Values[0].Operand.Type; got != SQLTypeFloat8 {
		t.Fatalf("VALUES float8 operand type = %v, want SQLTypeFloat8", got)
	}

	stmt, err = Parse(`SELECT a, b, gcd(a, b), lcm(a, b) FROM (VALUES ((-2147483648)::int4, 1::int4)) AS v(a, b)`)
	if err != nil {
		t.Fatalf("parse VALUES parenthesized cast: %v", err)
	}
	if got := stmt.From[0].Query.Set.Root.Values.Rows[0].Values[0].Operand.Type; got != SQLTypeInt4 {
		t.Fatalf("VALUES int4 operand type = %v, want SQLTypeInt4", got)
	}

	stmt, err = Parse(`SELECT * FROM int2_tbl AS f(a, b)`)
	if err != nil {
		t.Fatalf("parse table alias list: %v", err)
	}
	if stmt.From[0].ColumnAliasCount != 2 {
		t.Fatalf("table ColumnAliasCount = %d, want 2", stmt.From[0].ColumnAliasCount)
	}

	stmt, err = Parse(`SELECT * FROM (TABLE int2_tbl) AS s (a, b)`)
	if err != nil {
		t.Fatalf("parse derived TABLE alias list: %v", err)
	}
	if stmt.From[0].ColumnAliasCount != 2 {
		t.Fatalf("derived TABLE ColumnAliasCount = %d, want 2", stmt.From[0].ColumnAliasCount)
	}
}

func TestPG18Wave2IntegerLiteralErrors(t *testing.T) {
	_, err := Parse(`SELECT int2 '0b'`)
	if err == nil || !strings.Contains(err.Error(), `invalid input syntax for type smallint: "0b"`) {
		t.Fatalf("int2 '0b' error = %v", err)
	}
	_, err = Parse(`SELECT int2 '0b1000000000000000'`)
	var outOfRange *IntegerRangeError
	if !errors.As(err, &outOfRange) {
		t.Fatalf("int2 overflow error type = %T %v, want *IntegerRangeError", err, err)
	}
	if outOfRange.Msg != `value "0b1000000000000000" is out of range for type smallint` {
		t.Fatalf("int2 overflow msg = %q", outOfRange.Msg)
	}
}
