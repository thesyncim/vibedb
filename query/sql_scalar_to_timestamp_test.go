package query

import (
	"errors"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"testing"
	"time"
)

// The expected values were read from PostgreSQL 16 with TimeZone = UTC:
//
//	SELECT to_timestamp(<input>::double precision)
func TestTimestampFromEpochSecondsMatchesPostgreSQL(t *testing.T) {
	for _, tc := range []struct {
		secs float64
		want string
	}{
		{0, "1970-01-01T00:00:00Z"},
		{1.5, "1970-01-01T00:00:01.5Z"},
		{-1.25, "1969-12-31T23:59:58.75Z"},
		{1700000000, "2023-11-14T22:13:20Z"},
		{1700000000.5, "2023-11-14T22:13:20.5Z"},
		{1700000000.123456, "2023-11-14T22:13:20.123456Z"},
		// Half a microsecond away from two representable instants.
		{0.0000005, "1970-01-01T00:00:00Z"},
		{1.9999995, "1970-01-01T00:00:02Z"},
		{-0.0000015, "1969-12-31T23:59:59.999998Z"},
		{1700000000.1234565, "2023-11-14T22:13:20.123456Z"},
		// The first instant the engine represents.
		{-62135596800, "0001-01-01T00:00:00Z"},
	} {
		got, err := sqlscalar.TimestampFromEpochSeconds(tc.secs)
		if err != nil {
			t.Errorf("sqlscalar.TimestampFromEpochSeconds(%v): %v", tc.secs, err)
			continue
		}
		if s := got.Format(time.RFC3339Nano); s != tc.want {
			t.Errorf("sqlscalar.TimestampFromEpochSeconds(%v) = %s, want %s", tc.secs, s, tc.want)
		}
	}
}

// PostgreSQL represents years before 1 and after 9999, and infinite
// timestamps; this engine's timestamps are RFC 3339 text and stop at both.
func TestTimestampFromEpochSecondsRejectsUnrepresentable(t *testing.T) {
	for _, secs := range []float64{
		-62135596801,        // 0001-12-31 23:59:59 BC in PostgreSQL
		253402300800,        // 10000-01-01 00:00:00 in PostgreSQL
		253402300799.999999, // rounds to the same instant as a double
		1e18, -1e18,
	} {
		if got, err := sqlscalar.TimestampFromEpochSeconds(secs); !errors.Is(err, ErrScalarNumericRange) {
			t.Errorf("sqlscalar.TimestampFromEpochSeconds(%v) = %v, %v; want a range error", secs, got, err)
		}
	}
	// The last representable instant is accepted.
	got, err := sqlscalar.TimestampFromEpochSeconds(253402300799)
	if err != nil || got.Format(time.RFC3339Nano) != "9999-12-31T23:59:59Z" {
		t.Errorf("sqlscalar.TimestampFromEpochSeconds(253402300799) = %v, %v; want 9999-12-31T23:59:59Z", got, err)
	}
}
