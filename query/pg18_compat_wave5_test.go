package query

import (
	"errors"
	"reflect"
	"testing"
)

func TestPG18Wave5FloatSpecialMathAndDomainErrors(t *testing.T) {
	got := evalPG18Wave3Rows(t, `SELECT 'Infinity'::float4 + 100.0, 'Infinity'::float4 / 'Infinity'::float4, '42'::float4 / 'Infinity'::float4, 'nan'::float8 / '0'::float8`)
	if want := [][]string{{"Infinity", "NaN", "0", "NaN"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("special float arithmetic = %q, want %q", got, want)
	}

	got = evalPG18Wave3Rows(t, `SELECT exp('inf'::float8), exp('-inf'::float8), exp('nan'::float8), power(float8 '1', float8 'NaN'), power(float8 'NaN', float8 '0'), power(float8 '-1', float8 'inf')`)
	if want := [][]string{{"Infinity", "0", "NaN", "1", "1", "1"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("exp/power special = %q, want %q", got, want)
	}

	got = evalPG18Wave3Rows(t, `SELECT sind(30), cosd(60), tand(45), asind(0.5), acosd(0.5), atan2d(10, 0), tanh('inf'::float8), gamma(float8 '5'), erf(float8 '0')`)
	if want := [][]string{{"0.5", "0.5", "1", "30", "60", "90", "1", "24", "0"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("math funcs = %q, want %q", got, want)
	}

	// Domain/range errors keep ErrScalarNumericRange unwrap while providing PG SQLSTATE and message.
	for _, tc := range []struct {
		sql   string
		state string
		msg   string
	}{
		{`SELECT power(float8 '0', float8 '-inf')`, "2201F", "zero raised to a negative power is undefined"},
		{`SELECT ln(0)`, "2201E", "cannot take logarithm of zero"},
		{`SELECT ln(-1)`, "2201E", "cannot take logarithm of a negative number"},
		{`SELECT acosh(float8 '-infinity')`, "22003", "input is out of range"},
		{`SELECT atanh(float8 'infinity')`, "22003", "input is out of range"},
		{`SELECT gamma(float8 '-infinity')`, "22003", "value out of range: overflow"},
	} {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			t.Fatalf("prepare %s: %v", tc.sql, err)
		}
		var exec Exec
		if _, err := stmt.RunInto(&exec, FromSegment(nil), nil); err == nil {
			t.Fatalf("%s: expected error", tc.sql)
		} else {
			if !errors.Is(err, ErrScalarNumericRange) {
				t.Fatalf("%s: expected ErrScalarNumericRange unwrap, got %T %v", tc.sql, err, err)
			}
			var st interface{ SQLState() string }
			if !errors.As(err, &st) || st.SQLState() != tc.state || err.Error() != tc.msg {
				t.Fatalf("%s: got (%v, %q), want (%s, %q)", tc.sql, err, err.Error(), tc.state, tc.msg)
			}
		}
	}

	// Out-of-range float cast returns ScalarFloatRangeError.
	stmt, err := PrepareStatement(`SELECT '1e400'::float4`)
	if err != nil {
		t.Fatalf("prepare float4 range: %v", err)
	}
	var exec Exec
	if _, err := stmt.RunInto(&exec, FromSegment(nil), nil); err == nil {
		t.Fatalf("expected ScalarFloatRangeError")
	} else {
		var fr *ScalarFloatRangeError
		if !errors.As(err, &fr) {
			t.Fatalf("got %T %v, want *ScalarFloatRangeError", err, err)
		}
	}
}
