package sql

import (
	"testing"
	"time"
)

func TestClassifyTimestampSQLTypePrecisionVariants(t *testing.T) {
	cases := []struct {
		input string
		want  TimestampTypeKind
	}{
		{"TIMESTAMP", TimestampTypeNoTZ},
		{"timestamp", TimestampTypeNoTZ},
		{"TIMESTAMP(3)", TimestampTypeNoTZ},
		{"TIMESTAMP(0)", TimestampTypeNoTZ},
		{"TIMESTAMP(6) WITHOUT TIME ZONE", TimestampTypeNoTZ},
		{"TIMESTAMP(0) WITHOUT TIME ZONE", TimestampTypeNoTZ},
		{"TIMESTAMP WITHOUT TIME ZONE", TimestampTypeNoTZ},
		{"timestamp ( 3 ) without time zone", TimestampTypeNoTZ},
		{"TIMESTAMPTZ", TimestampTypeWithTZ},
		{"timestamptz", TimestampTypeWithTZ},
		{"TIMESTAMPTZ(6)", TimestampTypeWithTZ},
		{"TIMESTAMPTZ(0)", TimestampTypeWithTZ},
		{"TIMESTAMP WITH TIME ZONE", TimestampTypeWithTZ},
		{"TIMESTAMP(6) WITH TIME ZONE", TimestampTypeWithTZ},
		{"timestamp ( 3 ) with time zone", TimestampTypeWithTZ},
		{"TIME", TimestampTypeNone},
		{"TIME WITH TIME ZONE", TimestampTypeNone},
		{"TIMETZ", TimestampTypeNone},
		{"DATE", TimestampTypeNone},
		{"TEXT", TimestampTypeNone},
		{"TIMESTAMP()", TimestampTypeNone},
		{"TIMESTAMP(abc)", TimestampTypeNone},
		{"TIMESTAMPTZ WITH TIME ZONE", TimestampTypeNone},
	}
	for _, tc := range cases {
		if got := ClassifyTimestampSQLType(tc.input); got != tc.want {
			t.Fatalf("ClassifyTimestampSQLType(%q) = %v, want %v", tc.input, got, tc.want)
		}
	}
}

func TestParseAndCanonicalizeTimestampOffsetSemantics(t *testing.T) {
	// TIMESTAMPTZ shifts offset to UTC.
	gotTZ, ok := CanonicalizeTimestamptzUTC("2024-06-01 14:30:00+02:00")
	if !ok || gotTZ != "2024-06-01T12:30:00.000000Z" {
		t.Fatalf("CanonicalizeTimestamptzUTC(+02:00) = (%q, %v), want 2024-06-01T12:30:00.000000Z", gotTZ, ok)
	}
	// TIMESTAMP WITHOUT TIME ZONE discards offset and keeps wall-clock time.
	gotNoTZ, ok := CanonicalizeTimestampNoTZ("2024-06-01 14:30:00+02:00")
	if !ok || gotNoTZ != "2024-06-01T14:30:00.000000Z" {
		t.Fatalf("CanonicalizeTimestampNoTZ(+02:00) = (%q, %v), want 2024-06-01T14:30:00.000000Z", gotNoTZ, ok)
	}
	parsedNoTZ, ok := ParseTimestampNoTZ("2024-06-01T14:30:00.123456-05:00")
	wantNoTZ := time.Date(2024, 6, 1, 14, 30, 0, 123456000, time.UTC)
	if !ok || !parsedNoTZ.Equal(wantNoTZ) {
		t.Fatalf("ParseTimestampNoTZ(-05:00) = (%v, %v), want %v", parsedNoTZ, ok, wantNoTZ)
	}
	// Unparseable inputs must fail.
	for _, bad := range []string{"", "garbage", "inf", "infinity x", "2024-13-45", "12345"} {
		if _, ok := CanonicalizeTimestamptzUTC(bad); ok {
			t.Fatalf("CanonicalizeTimestamptzUTC(%q) succeeded, want false", bad)
		}
		if _, ok := CanonicalizeTimestampNoTZ(bad); ok {
			t.Fatalf("CanonicalizeTimestampNoTZ(%q) succeeded, want false", bad)
		}
	}
	for in, want := range map[string]string{"infinity": "infinity", " +Infinity ": "infinity", "-INFINITY": "-infinity"} {
		for _, kind := range []TimestampTypeKind{TimestampTypeNoTZ, TimestampTypeWithTZ} {
			if got, ok := CanonicalizeTimestampForKind(in, kind); !ok || got != want {
				t.Errorf("CanonicalizeTimestampForKind(%q, %d) = (%q, %v), want %s", in, kind, got, ok, want)
			}
		}
	}
}

func TestParserTimestampCastFoldOperatorAndKindGating(t *testing.T) {
	// Comparison with ::timestamptz folds to UTC-shifted canonical ExprCompare.
	stTZ, err := ParseStatement(`SELECT id FROM events WHERE occurred_at >= '2024-06-01 14:30:00+02:00'::timestamptz`)
	if err != nil {
		t.Fatalf("parse timestamptz compare: %v", err)
	}
	if stTZ.Select.Where == nil || stTZ.Select.Where.Kind != ExprCompare ||
		stTZ.Select.Where.Value.Text != "2024-06-01T12:30:00.000000Z" {
		t.Fatalf("timestamptz compare where = %+v, want canonical UTC shifted value", stTZ.Select.Where)
	}

	// Comparison with ::timestamp with time zone also shifts offset to UTC.
	stWTZ, err := ParseStatement(`SELECT id FROM events WHERE occurred_at >= '2024-06-01 14:30:00+02:00'::timestamp with time zone`)
	if err != nil {
		t.Fatalf("parse timestamp with time zone compare: %v", err)
	}
	if stWTZ.Select.Where == nil || stWTZ.Select.Where.Kind != ExprCompare ||
		stWTZ.Select.Where.Value.Text != "2024-06-01T12:30:00.000000Z" {
		t.Fatalf("timestamp with time zone compare where = %+v, want canonical UTC shifted value", stWTZ.Select.Where)
	}

	// Comparison with ::timestamp (no-tz) discards offset per PostgreSQL semantics.
	stNoTZ, err := ParseStatement(`SELECT id FROM events WHERE local_ts >= '2024-06-01 14:30:00+02:00'::timestamp`)
	if err != nil {
		t.Fatalf("parse timestamp no-tz compare: %v", err)
	}
	if stNoTZ.Select.Where == nil || stNoTZ.Select.Where.Kind != ExprCompare ||
		stNoTZ.Select.Where.Value.Text != "2024-06-01T14:30:00.000000Z" {
		t.Fatalf("timestamp no-tz compare where = %+v, want wall-clock stripped value", stNoTZ.Select.Where)
	}

	// Non-comparison operators (e.g. LIKE) must NOT fold via compareWithScalarRight.
	stLike, err := ParseStatement(`SELECT id FROM events WHERE occurred_at LIKE '2024-06-01%'`)
	if err != nil {
		t.Fatalf("parse LIKE: %v", err)
	}
	if stLike.Select.Where == nil || stLike.Select.Where.Kind != ExprLike ||
		stLike.Select.Where.Value.Text != "2024-06-01%" {
		t.Fatalf("LIKE where = %+v, want unmodified ExprLike", stLike.Select.Where)
	}
}

func TestCanonicalTimestampCivilRangeAndYearOverflow(t *testing.T) {
	invalidCanonical := []string{
		"2024-13-45T25:61:61.000000Z",
		"2024-00-10T00:00:00.000000Z",
		"2024-01-00T00:00:00.000000Z",
		"2024-02-30T00:00:00.000000Z",
		"2023-02-29T00:00:00.000000Z", // non-leap year
		"1900-02-29T00:00:00.000000Z", // century non-leap year
		"2024-04-31T00:00:00.000000Z",
		"2024-01-01T24:00:00.000000Z",
		"2024-01-01T00:60:00.000000Z",
		"2024-01-01T00:00:60.000000Z",
	}
	for _, s := range invalidCanonical {
		if IsCanonicalTimestamptzString(s) {
			t.Errorf("IsCanonicalTimestamptzString(%q) = true, want false", s)
		}
		if IsCanonicalTimestamptzASCII([]byte(s)) {
			t.Errorf("IsCanonicalTimestamptzASCII(%q) = true, want false", s)
		}
		if got, ok := CanonicalizeTimestamptzUTC(s); ok {
			t.Errorf("CanonicalizeTimestamptzUTC(%q) = (%q, true), want false", s, got)
		}
		if got, ok := CanonicalizeTimestampNoTZ(s); ok {
			t.Errorf("CanonicalizeTimestampNoTZ(%q) = (%q, true), want false", s, got)
		}
	}

	validCanonical := []string{
		"2024-02-29T23:59:59.999999Z", // leap year
		"2000-02-29T00:00:00.000000Z", // 400-year leap year
		"0000-01-01T00:00:00.000000Z",
		"9999-12-31T23:59:59.999999Z",
	}
	for _, s := range validCanonical {
		if !IsCanonicalTimestamptzString(s) || !IsCanonicalTimestamptzASCII([]byte(s)) {
			t.Errorf("expected valid canonical timestamp %q", s)
		}
		if got, ok := CanonicalizeTimestamptzUTC(s); !ok || got != s {
			t.Errorf("CanonicalizeTimestamptzUTC(%q) = (%q, %v), want (%q, true)", s, got, ok, s)
		}
	}

	// Year overflow after UTC shift must be rejected to preserve 27-byte bytewise order.
	for _, overflow := range []string{
		"9999-12-31T23:59:59-01:00", // shifts to year 10000
		"0000-01-01T00:00:00+01:00", // shifts to year -1
	} {
		if got, ok := CanonicalizeTimestamptzUTC(overflow); ok {
			t.Errorf("CanonicalizeTimestamptzUTC(%q) = (%q, true), want false (year overflow)", overflow, got)
		}
	}
	// NoTZ strips offsets instead of shifting, so both stay within 0000..9999.
	if got, ok := CanonicalizeTimestampNoTZ("9999-12-31T23:59:59-01:00"); !ok || got != "9999-12-31T23:59:59.000000Z" {
		t.Errorf("CanonicalizeTimestampNoTZ max boundary = (%q, %v)", got, ok)
	}
	if got, ok := CanonicalizeTimestampNoTZ("0000-01-01T00:00:00+01:00"); !ok || got != "0000-01-01T00:00:00.000000Z" {
		t.Errorf("CanonicalizeTimestampNoTZ min boundary = (%q, %v)", got, ok)
	}
}

func TestTypedHeadTimestampWithAndWithoutTimeZone(t *testing.T) {
	// 1. SELECT list typed-head constants.
	stSel, err := ParseStatement(`SELECT TIMESTAMP WITH TIME ZONE '2024-06-01 14:30:00+02:00', TIMESTAMP WITHOUT TIME ZONE '2024-06-01 14:30:00+02:00'`)
	if err != nil {
		t.Fatalf("parse SELECT typed-head timestamps: %v", err)
	}
	if len(stSel.Select.Columns) != 2 {
		t.Fatalf("columns = %d, want 2", len(stSel.Select.Columns))
	}
	c0 := stSel.Select.Columns[0].Scalar
	c1 := stSel.Select.Columns[1].Scalar
	if c0 == nil || c0.Kind != ScalarCast || c0.CastHint != ScalarCastHintTimestamptz || c0.Left == nil || c0.Left.Value.Text != "2024-06-01T12:30:00.000000Z" {
		t.Fatalf("TIMESTAMP WITH TIME ZONE select scalar = %+v, want HintTimestamptz + 12:30Z", c0)
	}
	if c1 == nil || c1.Kind != ScalarCast || c1.CastHint != ScalarCastHintTimestamp || c1.Left == nil || c1.Left.Value.Text != "2024-06-01T14:30:00.000000Z" {
		t.Fatalf("TIMESTAMP WITHOUT TIME ZONE select scalar = %+v, want HintTimestamp + 14:30Z", c1)
	}

	// 2. WHERE comparison RHS & LHS + IN list.
	stWhere, err := ParseStatement(`SELECT id FROM events WHERE ts >= TIMESTAMP WITH TIME ZONE '2024-06-01 14:30:00+02:00' AND local_ts IN (TIMESTAMP WITHOUT TIME ZONE '2024-06-01 14:30:00+02:00')`)
	if err != nil {
		t.Fatalf("parse WHERE typed-head timestamps: %v", err)
	}
	if stWhere.Select.Where == nil || len(stWhere.Select.Where.Kids) != 2 {
		t.Fatalf("where = %+v", stWhere.Select.Where)
	}
	if got := stWhere.Select.Where.Kids[0].Value.Text; got != "2024-06-01T12:30:00.000000Z" {
		t.Fatalf("WHERE >= TIMESTAMP WITH TIME ZONE got %q, want 2024-06-01T12:30:00.000000Z", got)
	}
	if len(stWhere.Select.Where.Kids[1].List) != 1 || stWhere.Select.Where.Kids[1].List[0].Text != "2024-06-01T14:30:00.000000Z" {
		t.Fatalf("WHERE IN TIMESTAMP WITHOUT TIME ZONE got %+v", stWhere.Select.Where.Kids[1].List)
	}

	// 3. VALUES set expression.
	stVals, err := ParseStatement(`VALUES (TIMESTAMP WITH TIME ZONE '2024-06-01 14:30:00+02:00', TIMESTAMP WITHOUT TIME ZONE '2024-06-01 14:30:00+02:00')`)
	if err != nil {
		t.Fatalf("parse VALUES typed-head timestamps: %v", err)
	}
	if stVals.Select.Set == nil || stVals.Select.Set.Root == nil || stVals.Select.Set.Root.Values == nil || len(stVals.Select.Set.Root.Values.Rows) != 1 {
		t.Fatalf("VALUES AST = %+v", stVals.Select.Set)
	}
	row := stVals.Select.Set.Root.Values.Rows[0].Values
	if row[0].Operand.Text != "2024-06-01T12:30:00.000000Z" || row[1].Operand.Text != "2024-06-01T14:30:00.000000Z" {
		t.Fatalf("VALUES operands = (%q, %q)", row[0].Operand.Text, row[1].Operand.Text)
	}
}
