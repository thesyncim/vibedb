package query

import (
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibeexpr/pginput"
)

func TestIntervalArithUnit(t *testing.T) {
	var arena []byte
	for _, tc := range []struct {
		name string
		a, b string
		sub  bool
		want string
	}{
		{"add_same_hours", "1 hour", "2 hours", false, "03:00:00"},
		{"sub_same_hours", "5 hours", "2 hours", true, "03:00:00"},
		{"add_component_wise_no_carry", "1 year 2 mons 3 days 04:05:06", "10 mons 29 days 20:00:00", false, "2 years 32 days 24:05:06"},
		{"sub_to_zero", "1 year 2 mons 3 days 04:05:06", "1 year 2 mons 3 days 04:05:06", true, "00:00:00"},
		{"add_negative_day_pos_time", "-1 day", "2 hours", false, "-1 days +02:00:00"},
		{"sub_to_negative", "1 day", "2 days", true, "-1 days"},
		{"add_negative_times", "-2 hours", "-30 minutes", false, "-02:30:00"},
		{"add_micros", "0.5 seconds", "0.75 seconds", false, "00:00:01.25"},
		{"sub_micros_negative", "00:00:00.000001", "00:00:00.000002", true, "-00:00:00.000001"},
		{"add_exceeds_time_duration", "2000000 hours", "2000000 hours", false, "4000000:00:00"},
		{"sub_exceeds_time_duration", "-2000000 hours", "2000000 hours", true, "-4000000:00:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			arena = arena[:0]
			got, ok, err := sqlscalar.EvalIntervalBinary(&arena, tc.a, tc.b, tc.sub)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !ok {
				t.Fatalf("expected ok=true")
			}
			if got.Kind != kindString || got.SVal != tc.want {
				t.Fatalf("got %q, want %q", got.SVal, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name string
		in   string
		want string
	}{
		{"pos_to_neg", "1 year 2 mons 3 days 04:05:06", "-1 years -2 mons -3 days -04:05:06"},
		{"neg_to_pos", "-1 years -2 mons -3 days -04:05:06", "1 year 2 mons 3 days 04:05:06"},
		{"mixed_signs", "1 year -2 days 03:00:00", "-1 years +2 days -03:00:00"},
		{"zero", "00:00:00", "00:00:00"},
		{"large_hours", "2000000 hours", "-2000000:00:00"},
	} {
		t.Run("neg_"+tc.name, func(t *testing.T) {
			arena = arena[:0]
			got, ok, err := sqlscalar.EvalIntervalUnary(&arena, tc.in, true)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !ok {
				t.Fatalf("expected ok=true")
			}
			if got.Kind != kindString || got.SVal != tc.want {
				t.Fatalf("got %q, want %q", got.SVal, tc.want)
			}
		})
	}

	// Unary plus canonicalizes valid intervals.
	arena = arena[:0]
	if got, ok, err := sqlscalar.EvalIntervalUnary(&arena, "3 hours 15 minutes", false); err != nil || !ok || got.SVal != "03:15:00" {
		t.Fatalf("unary +: got %q ok=%v err=%v, want 03:15:00", got.SVal, ok, err)
	}

	// Overflow checks (SQLSTATE 22008).
	maxMonths := string(pginput.AppendInterval(nil, pginput.Interval{Months: math.MaxInt32}))
	minMonths := string(pginput.AppendInterval(nil, pginput.Interval{Months: math.MinInt32}))
	maxDays := string(pginput.AppendInterval(nil, pginput.Interval{Days: math.MaxInt32}))
	minDays := string(pginput.AppendInterval(nil, pginput.Interval{Days: math.MinInt32}))
	// 1600000000 hours = 5.76e18 us (valid int64), doubling overflows int64 micros.
	halfMaxMicros := "1600000000 hours"
	halfMinMicros := "-1600000000 hours"

	require22008 := func(t *testing.T, name string, ok bool, err error) {
		t.Helper()
		if !ok || err == nil {
			t.Fatalf("%s: expected overflow error (ok=true, err!=nil), got ok=%v err=%v", name, ok, err)
		}
		var coded interface{ SQLState() string }
		if !errors.As(err, &coded) || coded.SQLState() != "22008" {
			t.Fatalf("%s: err=%v, want SQLSTATE 22008", name, err)
		}
		if !errors.Is(err, ErrScalarNumericRange) {
			t.Fatalf("%s: err=%v, want ErrScalarNumericRange unwrap", name, err)
		}
	}

	for _, tc := range []struct {
		name string
		a, b string
		sub  bool
	}{
		{"add_months_overflow", maxMonths, "1 mon", false},
		{"sub_months_underflow", minMonths, "1 mon", true},
		{"add_days_overflow", maxDays, "1 day", false},
		{"sub_days_underflow", minDays, "1 day", true},
		{"add_micros_overflow", halfMaxMicros, halfMaxMicros, false},
		{"sub_micros_underflow", halfMinMicros, halfMaxMicros, true},
	} {
		arena = arena[:0]
		_, ok, err := sqlscalar.EvalIntervalBinary(&arena, tc.a, tc.b, tc.sub)
		require22008(t, tc.name, ok, err)
	}

	for _, tc := range []struct {
		name string
		in   string
	}{
		{"neg_min_months", minMonths},
		{"neg_min_days", minDays},
	} {
		arena = arena[:0]
		_, ok, err := sqlscalar.EvalIntervalUnary(&arena, tc.in, true)
		require22008(t, tc.name, ok, err)
	}

	if _, ok, err := sqlscalar.EvalIntervalBinary(&arena, "not an interval", "1 day", false); ok || err != nil {
		t.Fatalf("invalid left: got ok=%v err=%v, want false, nil", ok, err)
	}
	if _, ok, err := sqlscalar.EvalIntervalUnary(&arena, "not an interval", true); ok || err != nil {
		t.Fatalf("invalid neg: got ok=%v err=%v, want false, nil", ok, err)
	}
}
