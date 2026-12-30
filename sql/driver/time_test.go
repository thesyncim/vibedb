package driver

import (
	"testing"
	"time"
)

func TestTimeModifiersAndRounding(t *testing.T) {
	cases := []struct {
		sqlType string
		kind    typedColumnKind
		dim     int
		typmod  int64
	}{
		{"TIME", typedTime, 0, -1},
		{"TIMETZ", typedTimeTZ, 0, -1},
		{"TIME(0)", typedTime, 1, 0},
		{"TIME(2)", typedTime, 3, 2},
		{"TIME(6)", typedTime, 7, 6},
		{"TIMETZ(2)", typedTimeTZ, 3, 2},
		{"TIMETZ(4)", typedTimeTZ, 5, 4},
	}
	for _, tc := range cases {
		kind, dim := classifyTypedSQLType(tc.sqlType)
		if kind != tc.kind || dim != tc.dim {
			t.Errorf("classifyTypedSQLType(%q) = (%v, %d), want (%v, %d)", tc.sqlType, kind, dim, tc.kind, tc.dim)
		}
		if got := typeModifier(tc.sqlType); got != tc.typmod {
			t.Errorf("typeModifier(%q) = %d, want %d", tc.sqlType, got, tc.typmod)
		}
	}

	now := time.Date(2024, 3, 10, 12, 0, 0, 0, time.UTC)
	colTime2 := &typedColumn{key: "f1", kind: typedTime, dim: 3}
	colTimeTZ2 := &typedColumn{key: "f1", kind: typedTimeTZ, dim: 3}

	okCases := []struct {
		col  *typedColumn
		in   string
		want string
	}{
		{colTime2, "23:59:59.994", "23:59:59.99"},
		{colTime2, "23:59:59.995", "24:00:00"},
		{colTime2, "23:59:59.9999999", "24:00:00"},
		{colTime2, "23:59:60", "24:00:00"},
		{colTime2, "24:00:00", "24:00:00"},
		{colTime2, "2003-03-07 15:36:39 America/New_York", "15:36:39"},
		{colTimeTZ2, "2003-03-07 15:36:39 America/New_York", "15:36:39-05"},
		{colTimeTZ2, "2003-07-07 15:36:39 America/New_York", "15:36:39-04"},
		{colTimeTZ2, "23:59:59.995 PDT", "24:00:00-07"},
	}
	for _, tc := range okCases {
		got, err := appendCanonicalDateTime(nil, tc.col, tc.in, now)
		if err != nil {
			t.Errorf("%v(%q) err = %v", tc.col.kind, tc.in, err)
			continue
		}
		if string(got) != tc.want {
			t.Errorf("%v(%q) = %q, want %q", tc.col.kind, tc.in, got, tc.want)
		}
	}

	errCases := []struct {
		col      *typedColumn
		in       string
		wantCode string
	}{
		{colTime2, "15:36:39 America/New_York", "22007"},
		{colTimeTZ2, "15:36:39 America/New_York", "22007"},
		{colTime2, "24:00:00.01", "22008"},
		{colTime2, "23:59:60.01", "22008"},
		{colTime2, "24:01:00", "22008"},
		{colTime2, "25:00:00", "22008"},
	}
	for _, tc := range errCases {
		_, err := appendCanonicalDateTime(nil, tc.col, tc.in, now)
		if err == nil {
			t.Errorf("%v(%q) succeeded, want %s", tc.col.kind, tc.in, tc.wantCode)
			continue
		}
		se, ok := err.(interface{ SQLState() string })
		if !ok || se.SQLState() != tc.wantCode {
			t.Errorf("%v(%q) err = %v, want SQLSTATE %s", tc.col.kind, tc.in, err, tc.wantCode)
		}
	}
}
