package query

import (
	"errors"
	"math"
	"reflect"
	"strconv"
	"testing"
)

func TestPG18Wave4Eval(t *testing.T) {
	// float4 rounds through float32 and int8 cast preserves float32 value.
	got := evalPG18Wave3Rows(t, `SELECT CAST(4567890123456789::int8 AS float4), CAST('36854775807.0'::float4 AS int8)`)
	if want := [][]string{{"4.56789e+15", "36854775808"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("float4 round = %q, want %q", got, want)
	}

	// Functional float8() cast.
	got = evalPG18Wave3Rows(t, `SELECT float8(4567890123456789::int8)`)
	if want := [][]string{{"4.567890123456789e+15"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("float8(q1) = %q, want %q", got, want)
	}

	// OID cast range check.
	stmt, err := PrepareStatement(`SELECT CAST(4567890123456789::int8 AS oid)`)
	if err != nil {
		t.Fatalf("prepare OID cast: %v", err)
	}
	var exec Exec
	if _, err := stmt.RunInto(&exec, FromSegment(nil), nil); err == nil {
		t.Fatalf("expected OID out of range error")
	} else {
		var oe *OIDRangeError
		if !errors.As(err, &oe) || oe.SQLState() != "22003" || oe.Error() != "OID out of range" {
			t.Fatalf("unexpected OID error: %v (%T)", err, err)
		}
	}

	// Bitwise operators &, |, #, ~ on int8.
	got = evalPG18Wave3Rows(t, `SELECT 123::int8 & 456::int8, 123::int8 | 456::int8, 123::int8 # 456::int8, ~123::int8`)
	if want := [][]string{{"72", "507", "435", "-124"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("bitwise int8 = %q, want %q", got, want)
	}

	// random() returns a float in [0, 1).
	raw := evalPG18Wave3Rows(t, `SELECT random()`)
	if len(raw) != 1 || len(raw[0]) != 1 {
		t.Fatalf("random() rows = %q", raw)
	}
	f, err := strconv.ParseFloat(raw[0][0], 64)
	if err != nil || math.IsNaN(f) || f < 0 || f >= 1 {
		t.Fatalf("random() = %q (err=%v), want [0, 1)", raw[0][0], err)
	}
}
