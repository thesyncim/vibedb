package query

import (
	"errors"
	"reflect"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func TestPG18Wave9FloatUnaryAbsAndSpecialMath(t *testing.T) {
	got := evalPG18Wave3Rows(t, `SELECT -('Infinity'::float8), -('-Infinity'::float8), -('NaN'::float8), abs('-Infinity'::float8), abs('NaN'::float8), abs('-0'::float8)`)
	if want := [][]string{{"-Infinity", "Infinity", "NaN", "Infinity", "NaN", "0"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("unary/abs special floats = %q, want %q", got, want)
	}

	got = evalPG18Wave3Rows(t, `SELECT ceil('Infinity'::float8), floor('-Infinity'::float8), round('NaN'::float8), trunc('-Infinity'::float8), sqrt('Infinity'::float8), sqrt('NaN'::float8)`)
	if want := [][]string{{"Infinity", "-Infinity", "NaN", "-Infinity", "Infinity", "NaN"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ceil/floor/round/trunc/sqrt special = %q, want %q", got, want)
	}

	got = evalPG18Wave3Rows(t, `SELECT sign('Infinity'::float8), sign('-Infinity'::float8), sign('NaN'::float8), ln('Infinity'::float8), ln('NaN'::float8), log10('Infinity'::float8), log10('NaN'::float8)`)
	if want := [][]string{{"1", "-1", "NaN", "Infinity", "NaN", "Infinity", "NaN"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("sign/ln/log10 special = %q, want %q", got, want)
	}

	// Untyped big integers in gcd/lcm promote to int8 instead of failing int4 range.
	got = evalPG18Wave3Rows(t, `SELECT gcd(10000000000, 5000000000), lcm(10000000000, 5000000000)`)
	if want := [][]string{{"5000000000", "10000000000"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("gcd/lcm big untyped = %q, want %q", got, want)
	}

	// Domain/range errors keep exact PG SQLSTATEs and messages.
	for _, tc := range []struct {
		sql   string
		state string
		msg   string
	}{
		{`SELECT sqrt('-Infinity'::float8)`, "22003", "input is out of range"},
		{`SELECT sqrt(-1)`, "22003", "input is out of range"},
		{`SELECT sind('Infinity'::float8)`, "22003", "input is out of range"},
		{`SELECT cosd('-Infinity'::float8)`, "22003", "input is out of range"},
		{`SELECT tand('Infinity'::float8)`, "22003", "input is out of range"},
		{`SELECT asind(2)`, "22003", "input is out of range"},
		{`SELECT acosd(-2)`, "22003", "input is out of range"},
		{`SELECT sinh(1000)`, "22003", "value out of range: overflow"},
		{`SELECT cosh(1000)`, "22003", "value out of range: overflow"},
		{`SELECT lgamma(float8 '0')`, "22003", "value out of range: overflow"},
	} {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			t.Fatalf("prepare %s: %v", tc.sql, err)
		}
		var exec Exec
		_, err = stmt.RunInto(&exec, FromSegment(nil), nil)
		stmt.Release()
		if !errors.Is(err, ErrScalarNumericRange) {
			t.Fatalf("%s: expected ErrScalarNumericRange unwrap, got %T %v", tc.sql, err, err)
		}
		var st interface{ SQLState() string }
		if !errors.As(err, &st) || st.SQLState() != tc.state || err.Error() != tc.msg {
			t.Fatalf("%s: got (%v, %q), want (%s, %q)", tc.sql, err, err.Error(), tc.state, tc.msg)
		}
	}
}

func TestPG18Wave9CastFloatRangeArrayAndSubscript(t *testing.T) {
	// Numeric-to-float4/float8 overflow must raise ScalarFloatRangeError instead
	// of silently becoming Infinity or ScalarInvalidTextError.
	for _, sql := range []string{
		`SELECT CAST(1e100::float8 AS float4)`,
		`SELECT CAST(1e400 AS float8)`,
	} {
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatalf("prepare %s: %v", sql, err)
		}
		var exec Exec
		_, err = stmt.RunInto(&exec, FromSegment(nil), nil)
		stmt.Release()
		var fr *ScalarFloatRangeError
		if !errors.As(err, &fr) {
			t.Fatalf("%s: got %T %v, want *ScalarFloatRangeError", sql, err, err)
		}
	}

	// Non-finite float8 casts to float4 preserve Infinity/NaN.
	got := evalPG18Wave3Rows(t, `SELECT CAST('Infinity'::float8 AS float4), CAST('-Infinity'::float8 AS float4), CAST('NaN'::float8 AS float4)`)
	if want := [][]string{{"Infinity", "-Infinity", "NaN"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("non-finite float8->float4 = %q, want %q", got, want)
	}

	// Malformed array literals with leading, trailing, or empty unquoted elements.
	for _, bad := range []string{"{a,}", "{,a}", "{a,,b}", `{"a",}`, "{a, }"} {
		stmt, err := PrepareStatement(`SELECT CAST(? AS text[])`)
		if err != nil {
			t.Fatalf("prepare array cast: %v", err)
		}
		var exec Exec
		_, err = stmt.RunInto(&exec, FromSegment(nil), []any{bad})
		stmt.Release()
		if !errors.Is(err, ErrScalarInvalidText) {
			t.Fatalf("CAST(%q AS text[]): got %T %v, want ErrScalarInvalidText", bad, err, err)
		}
	}

	// Large 64-bit array subscript must not wrap on 32-bit architectures.
	var arena []byte
	arrVal := statementScalarValue{Value: toSScalar(scalar{kind: kindContainer, raw: []byte(`["first","second"]`)})}
	idxVal := statementScalarValue{Value: toSScalar(scalar{kind: kindNumber, isInt: true, ival: (1 << 32) + 1})}
	sub, err := evalScalarSubscript(arrVal, idxVal, &arena)
	if err != nil || sub.Value.Kind != kindNull {
		t.Fatalf("evalScalarSubscript(large idx) = (%+v, %v), want NULL", sub, err)
	}

	// Grouped queries with computed scalar WHERE work via stageGroupedScalarPredicate;
	// direct prepareScalar bypass still fails closed with FeatureNotSupportedError.
	docs := []string{
		`{"g":"a","x":2,"y":3}`,
		`{"g":"a","x":1,"y":1}`,
		`{"g":"b","x":5,"y":1}`,
	}
	res := mustRunScalarSQL(t, docs, `SELECT g, COUNT(*) FROM docs WHERE x + y >= 5 GROUP BY g ORDER BY g`)
	if res.RowCount != 2 || res.Columns[0].Cells[0].String() != `"a"` || res.Columns[1].Cells[0].String() != "1" ||
		res.Columns[0].Cells[1].String() != `"b"` || res.Columns[1].Cells[1].String() != "1" {
		t.Fatalf("grouped scalar WHERE unexpected result: rows=%d", res.RowCount)
	}
	res = mustRunScalarSQL(t, docs, `SELECT COUNT(*) FROM docs WHERE 1 = 0`)
	if res.RowCount != 1 || res.Columns[0].Cells[0].String() != "0" {
		t.Fatalf("ungrouped COUNT(*) WHERE 1=0 = rows=%d", res.RowCount)
	}

	parsed, err := sqlast.Parse(`SELECT g, COUNT(*) FROM docs WHERE x + y >= 5 GROUP BY g`)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	direct := &Statement{text: `SELECT g, COUNT(*) FROM docs WHERE x + y >= 5 GROUP BY g`, tree: parsed}
	err = direct.prepareScalar(false)
	var unsupported *sqlast.FeatureNotSupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("direct prepareScalar guard: got %T %v, want *sqlast.FeatureNotSupportedError", err, err)
	}
}
