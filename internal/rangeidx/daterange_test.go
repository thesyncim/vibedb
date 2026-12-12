package rangeidx

import (
	"errors"
	"testing"
	"time"
)

func TestCivilDateRoundtripAgainstStdlibTime(t *testing.T) {
	// Verify every day from 1899-01-01 through 2101-12-31 (covers 1900 non-leap,
	// 1970 epoch, 2000 quadricentennial leap, 2100 non-leap).
	start := time.Date(1899, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2101, 12, 31, 0, 0, 0, 0, time.UTC)
	for cur := start; !cur.After(end); cur = cur.AddDate(0, 0, 1) {
		wantDays := int32(cur.Unix() / 86400)
		gotDays, err := DaysFromDate(cur.Year(), int(cur.Month()), cur.Day())
		if err != nil {
			t.Fatalf("DaysFromDate(%v): %v", cur, err)
		}
		if gotDays != wantDays {
			t.Fatalf("DaysFromDate(%v) = %d, want %d", cur, gotDays, wantDays)
		}
		y, m, d := DateFromDays(gotDays)
		if y != cur.Year() || m != int(cur.Month()) || d != cur.Day() {
			t.Fatalf("DateFromDays(%d) = %04d-%02d-%02d, want %v", gotDays, y, m, d, cur.Format("2006-01-02"))
		}
	}

	// Verify extreme boundary dates (0001-01-01, 9999-12-31, negative/extended years).
	extremes := []struct {
		s    string
		y, m int
		d    int
	}{
		{"0001-01-01", 1, 1, 1},
		{"1969-12-31", 1969, 12, 31},
		{"1970-01-01", 1970, 1, 1},
		{"2000-02-29", 2000, 2, 29},
		{"2024-02-29", 2024, 2, 29},
		{"9999-12-31", 9999, 12, 31},
		{"-0044-03-15", -44, 3, 15},
		{"12345-06-07", 12345, 6, 7},
	}
	var buf [32]byte
	for _, tc := range extremes {
		days, err := ParseDate([]byte(tc.s))
		if err != nil {
			t.Fatalf("ParseDate(%q): %v", tc.s, err)
		}
		y, m, d := DateFromDays(days)
		if y != tc.y || m != tc.m || d != tc.d {
			t.Fatalf("DateFromDays(ParseDate(%q)) = (%d,%d,%d), want (%d,%d,%d)", tc.s, y, m, d, tc.y, tc.m, tc.d)
		}
		formatted := string(FormatDateAppend(buf[:0], days))
		if formatted != tc.s {
			t.Fatalf("FormatDateAppend(%q) = %q, want %q", tc.s, formatted, tc.s)
		}
	}

	// Invalid dates must fail closed.
	invalid := []string{
		"", "2024-02-30", "2023-02-29", "1900-02-29", "2024-00-10", "2024-13-01",
		"2024-04-31", "2024-01-00", "2024/01/01", "2024-1-1", "abcd-01-01",
	}
	for _, s := range invalid {
		if _, err := ParseDate([]byte(s)); err == nil {
			t.Errorf("ParseDate(%q) succeeded, want error", s)
		}
	}
}

func TestParseAndFormatDateRangePGParity(t *testing.T) {
	cases := []struct {
		input string
		want  string
		empty bool
		loInf bool
		hiInf bool
	}{
		{"[2020-01-01,2024-06-30)", "[2020-01-01,2024-06-30)", false, false, false},
		{"[2020-01-01,2024-06-30]", "[2020-01-01,2024-07-01)", false, false, false},
		{"(2020-01-01,2024-06-30)", "[2020-01-02,2024-06-30)", false, false, false},
		{"(2020-01-01,2024-06-30]", "[2020-01-02,2024-07-01)", false, false, false},
		{"[2020-01-01,2020-01-01]", "[2020-01-01,2020-01-02)", false, false, false},
		{"[2020-01-01,2020-01-01)", "empty", true, false, false},
		{"(2020-01-01,2020-01-01]", "empty", true, false, false},
		{"(2020-01-01,2020-01-01)", "empty", true, false, false},
		{"(2020-01-01,2020-01-02)", "empty", true, false, false},
		{"[2020-01-01,)", "[2020-01-01,)", false, false, true},
		{"[2020-01-01,]", "[2020-01-01,)", false, false, true},
		{"(2020-01-01,)", "[2020-01-02,)", false, false, true},
		{"(,2024-06-30)", "(,2024-06-30)", false, true, false},
		{"[,2024-06-30]", "(,2024-07-01)", false, true, false},
		{"(,)", "(,)", false, true, true},
		{"[,]", "(,)", false, true, true},
		{"empty", "empty", true, false, false},
		{"  EMPTY  ", "empty", true, false, false},
		{" [ \"2020-01-01\" , \"2024-06-30\" ) ", "[2020-01-01,2024-06-30)", false, false, false},
		{"[-infinity,2024-06-30)", "(,2024-06-30)", false, true, false},
		{"[2020-01-01,infinity)", "[2020-01-01,)", false, false, true},
		{"(-infinity,+infinity)", "(,)", false, true, true},
		{"(-infinity,-infinity)", "empty", true, false, false},
		{"(infinity,infinity)", "empty", true, false, false},
	}

	var buf [64]byte
	for _, tc := range cases {
		r, err := ParseDateRange([]byte(tc.input))
		if err != nil {
			t.Fatalf("ParseDateRange(%q): %v", tc.input, err)
		}
		if r.IsEmpty() != tc.empty {
			t.Errorf("ParseDateRange(%q).IsEmpty() = %v, want %v", tc.input, r.IsEmpty(), tc.empty)
		}
		if r.LowerInf() != tc.loInf {
			t.Errorf("ParseDateRange(%q).LowerInf() = %v, want %v", tc.input, r.LowerInf(), tc.loInf)
		}
		if r.UpperInf() != tc.hiInf {
			t.Errorf("ParseDateRange(%q).UpperInf() = %v, want %v", tc.input, r.UpperInf(), tc.hiInf)
		}
		got := string(FormatAppend(buf[:0], r))
		if got != tc.want {
			t.Errorf("FormatAppend(ParseDateRange(%q)) = %q, want %q", tc.input, got, tc.want)
		}
		// Re-parsing canonical form must yield bit-exact DateRange.
		r2, err := ParseDateRange([]byte(got))
		if err != nil || r2 != r {
			t.Errorf("roundtrip ParseDateRange(%q) = (%v, %v), want (%v, nil)", got, r2, err, r)
		}
	}

	// Error cases.
	errCases := []struct {
		input string
		want  error
	}{
		{"", ErrInvalidDateRange},
		{"[]", ErrInvalidDateRange},
		{"[2020-01-01]", ErrInvalidDateRange},
		{"[2020-01-01,2021-01-01,2022-01-01)", ErrInvalidDateRange},
		{"{2020-01-01,2021-01-01}", ErrInvalidDateRange},
		{"[2024-06-30,2020-01-01)", ErrInvertedRange},
		{"[2024-06-30,2020-01-01]", ErrInvertedRange},
		{"[infinity,2024-06-30)", ErrInvertedRange},
		{"[2024-06-30,-infinity)", ErrInvertedRange},
		{"[\"\",\"\"]", ErrInvalidDate},
		{"[\"2020-01-01,2021-01-01)", ErrInvalidDateRange},
	}
	for _, tc := range errCases {
		_, err := ParseDateRange([]byte(tc.input))
		if !errors.Is(err, tc.want) {
			t.Errorf("ParseDateRange(%q) err = %v, want %v", tc.input, err, tc.want)
		}
	}
}

func TestDateRangePredicatesAndSetOps(t *testing.T) {
	mustParse := func(s string) DateRange {
		t.Helper()
		r, err := ParseDateRange([]byte(s))
		if err != nil {
			t.Fatalf("ParseDateRange(%q): %v", s, err)
		}
		return r
	}
	mustDay := func(s string) int32 {
		t.Helper()
		d, err := ParseDate([]byte(s))
		if err != nil {
			t.Fatalf("ParseDate(%q): %v", s, err)
		}
		return d
	}

	r1 := mustParse("[2020-01-01,2022-01-01)")
	r2 := mustParse("[2022-01-01,2024-01-01)")
	r3 := mustParse("[2021-06-01,2023-06-01)")
	rInfLo := mustParse("(,2020-01-01)")
	rInfHi := mustParse("[2024-01-01,)")
	rAll := mustParse("(,)")
	rEmpty := EmptyRange

	// ContainsPoint
	if !r1.ContainsPoint(mustDay("2020-01-01")) || !r1.ContainsPoint(mustDay("2021-12-31")) {
		t.Fatal("r1 should contain endpoints [2020-01-01, 2021-12-31]")
	}
	if r1.ContainsPoint(mustDay("2019-12-31")) || r1.ContainsPoint(mustDay("2022-01-01")) {
		t.Fatal("r1 should not contain outside days")
	}
	if rEmpty.ContainsPoint(0) || rEmpty.ContainsPoint(mustDay("2020-01-01")) {
		t.Fatal("empty range must not contain any point")
	}
	if !rAll.ContainsPoint(mustDay("2020-01-01")) || !rAll.ContainsPoint(MinFiniteDay) || !rAll.ContainsPoint(MaxFiniteDay) {
		t.Fatal("(,) must contain all finite days")
	}

	// Overlaps (&&)
	if r1.Overlaps(r2) || r2.Overlaps(r1) {
		t.Fatal("adjacent ranges must not overlap")
	}
	if !r1.Overlaps(r3) || !r3.Overlaps(r2) {
		t.Fatal("r3 must overlap both r1 and r2")
	}
	if rEmpty.Overlaps(rAll) || rAll.Overlaps(rEmpty) || rEmpty.Overlaps(rEmpty) {
		t.Fatal("empty range must never overlap")
	}

	// Adjacent (-|-)
	if !r1.Adjacent(r2) || !r2.Adjacent(r1) {
		t.Fatal("r1 and r2 must be adjacent")
	}
	if !rInfLo.Adjacent(r1) || !r2.Adjacent(rInfHi) {
		t.Fatal("unbounded ranges should be adjacent to matching boundary")
	}
	if r1.Adjacent(r3) || rEmpty.Adjacent(r1) || rEmpty.Adjacent(rEmpty) || rAll.Adjacent(rAll) {
		t.Fatal("unexpected adjacency")
	}

	// StrictlyLeft / StrictlyRight
	if !r1.StrictlyLeft(r2) || !r2.StrictlyRight(r1) {
		t.Fatal("r1 << r2 and r2 >> r1 should be true")
	}
	if !rInfLo.StrictlyLeft(r1) || !rInfHi.StrictlyRight(r2) {
		t.Fatal("unbounded << / >> check failed")
	}
	if r1.StrictlyLeft(r3) || rEmpty.StrictlyLeft(r1) || rAll.StrictlyLeft(rInfHi) {
		t.Fatal("unexpected strictly left")
	}

	// ContainsRange / ContainedBy
	if !rAll.ContainsRange(r1) || !r1.ContainedBy(rAll) {
		t.Fatal("(,) must contain r1")
	}
	if !r1.ContainsRange(rEmpty) || !rEmpty.ContainsRange(rEmpty) || !rEmpty.ContainedBy(r1) {
		t.Fatal("every range must contain empty")
	}
	if rEmpty.ContainsRange(r1) || r1.ContainsRange(rAll) {
		t.Fatal("unexpected containment")
	}

	// Union & Intersect
	u, err := r1.Union(r2)
	if err != nil || u != mustParse("[2020-01-01,2024-01-01)") {
		t.Fatalf("r1 + r2 = (%v, %v)", u, err)
	}
	if _, err := rInfLo.Union(rInfHi); !errors.Is(err, ErrNonContiguousUnion) {
		t.Fatalf("non-contiguous union err = %v, want ErrNonContiguousUnion", err)
	}
	uEmpty, err := r1.Union(rEmpty)
	if err != nil || uEmpty != r1 {
		t.Fatalf("r1 + empty = (%v, %v)", uEmpty, err)
	}
	inter := r1.Intersect(r3)
	if inter != mustParse("[2021-06-01,2022-01-01)") {
		t.Fatalf("r1 * r3 = %v", inter)
	}
	if r1.Intersect(r2) != EmptyRange {
		t.Fatalf("r1 * r2 should be empty")
	}

	// ExclusionViolationError SQLSTATE
	ev := &ExclusionViolationError{ConflictDocID: 42, Existing: r1, Incoming: r3}
	if ev.SQLState() != "23P01" {
		t.Fatalf("SQLState() = %q, want 23P01", ev.SQLState())
	}
	if ev.Error() == "" {
		t.Fatal("Error() should be non-empty")
	}
}
