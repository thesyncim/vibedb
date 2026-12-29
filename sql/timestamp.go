package sql

import (
	"time"

	"github.com/thesyncim/vibeexpr/sqldatetime"
)

// CanonicalTimestamptzLayout is the single fixed-width UTC microsecond
// representation used for stored TIMESTAMP and TIMESTAMPTZ values so bytewise
// index ordering, range scans, ORDER BY, derived tables, CTEs, casts, and
// pgwire binary/text decoding agree unconditionally across whole seconds and
// fractional microseconds.
const CanonicalTimestamptzLayout = sqldatetime.CanonicalTimestamptzLayout

// TimestampTypeKind classifies a SQL column or cast type as non-timestamp,
// TIMESTAMP WITHOUT TIME ZONE, or TIMESTAMPTZ (TIMESTAMP WITH TIME ZONE).
type TimestampTypeKind = sqldatetime.TimestampTypeKind

const (
	TimestampTypeNone   = sqldatetime.TimestampTypeNone
	TimestampTypeNoTZ   = sqldatetime.TimestampTypeNoTZ
	TimestampTypeWithTZ = sqldatetime.TimestampTypeWithTZ
)

// ClassifyTimestampSQLType classifies sqlType into TimestampTypeNone,
// TimestampTypeNoTZ, or TimestampTypeWithTZ while ignoring optional precision
// modifiers such as TIMESTAMP(3), TIMESTAMPTZ(6), TIMESTAMP(6) WITH TIME ZONE,
// or TIMESTAMP(0) WITHOUT TIME ZONE.
func ClassifyTimestampSQLType(sqlType string) TimestampTypeKind {
	return sqldatetime.ClassifyTimestampSQLType(sqlType)
}

// ParseTimestamp parses s using the unified set of SQL timestamp layouts.
// Returns the parsed time and true on success.
func ParseTimestamp(s string) (time.Time, bool) {
	return sqldatetime.ParseTimestamp(s)
}

// ParseTimestampNoTZ parses s using PostgreSQL TIMESTAMP WITHOUT TIME ZONE
// semantics: any timezone offset suffix is discarded rather than shifted to UTC.
func ParseTimestampNoTZ(s string) (time.Time, bool) {
	return sqldatetime.ParseTimestampNoTZ(s)
}

// ParseTimestampWithTime parses s using the unified SQL timestamp layouts,
// excluding date-only strings.
func ParseTimestampWithTime(s string) (time.Time, bool) {
	return sqldatetime.ParseTimestampWithTime(s)
}

// IsCanonicalTimestamptzString reports whether s already matches
// CanonicalTimestamptzLayout with a valid civil date and wall-clock time.
func IsCanonicalTimestamptzString(s string) bool {
	return sqldatetime.IsCanonicalTimestamptzString(s)
}

// IsCanonicalTimestamptzASCII reports whether raw already matches
// CanonicalTimestamptzLayout with a valid civil date and wall-clock time.
func IsCanonicalTimestamptzASCII(raw []byte) bool {
	return sqldatetime.IsCanonicalTimestamptzASCII(raw)
}

// FormatCanonicalTimestamptzUTC formats t in fixed-width UTC microseconds.
func FormatCanonicalTimestamptzUTC(t time.Time) string {
	return sqldatetime.FormatCanonicalTimestamptzUTC(t)
}

// AppendCanonicalTimestamptzUTC appends t formatted in fixed-width UTC
// microseconds ("YYYY-MM-DDTHH:MM:SS.uuuuuuZ") to dst without heap allocations.
func AppendCanonicalTimestamptzUTC(dst []byte, t time.Time) []byte {
	return sqldatetime.AppendCanonicalTimestamptzUTC(dst, t)
}

// InfiniteTimestamp returns the canonical spelling of PostgreSQL's infinite
// timestamps and dates. As text, -infinity sorts before every canonical
// timestamp and infinity after them.
func InfiniteTimestamp(s string) (string, bool) {
	return sqldatetime.InfiniteTimestamp(s)
}

func canonicalizeTimestamp(s string, noTZ bool) (string, bool) {
	if IsCanonicalTimestamptzString(s) {
		return s, true
	}
	var (
		t  time.Time
		ok bool
	)
	if noTZ {
		t, ok = ParseTimestampNoTZ(s)
	} else {
		t, ok = ParseTimestamp(s)
	}
	if !ok {
		return InfiniteTimestamp(s)
	}
	utc := t.UTC()
	if y := utc.Year(); y < 0 || y > 9999 {
		return "", false
	}
	var buf [len(CanonicalTimestamptzLayout)]byte
	return string(AppendCanonicalTimestamptzUTC(buf[:0], utc)), true
}

// CanonicalizeTimestamptzUTC parses s and returns its fixed-width UTC
// microsecond spelling (shifting any timezone offset to UTC). Results whose
// UTC year falls outside [0000, 9999] are rejected so the 27-byte fixed-width
// bytewise-orderable invariant always holds. If s is already canonical, it
// returns s without allocating.
func CanonicalizeTimestamptzUTC(s string) (string, bool) {
	return canonicalizeTimestamp(s, false)
}

// CanonicalizeTimestampNoTZ parses s using PostgreSQL TIMESTAMP WITHOUT TIME
// ZONE semantics (discarding any timezone offset rather than shifting to UTC)
// and returns its fixed-width microsecond spelling. Results whose year falls
// outside [0000, 9999] are rejected. If s is already canonical, it returns s
// without allocating.
func CanonicalizeTimestampNoTZ(s string) (string, bool) {
	return canonicalizeTimestamp(s, true)
}

// CanonicalizeTimestampForKind canonicalizes s according to kind
// (TimestampTypeWithTZ shifts offset to UTC; TimestampTypeNoTZ discards offset).
func CanonicalizeTimestampForKind(s string, kind TimestampTypeKind) (string, bool) {
	if kind == TimestampTypeNoTZ {
		return CanonicalizeTimestampNoTZ(s)
	}
	return CanonicalizeTimestamptzUTC(s)
}
