package sql

import (
	"strings"
	"time"
)

// CanonicalTimestamptzLayout is the single fixed-width UTC microsecond
// representation used for stored TIMESTAMP and TIMESTAMPTZ values so bytewise
// index ordering, range scans, ORDER BY, derived tables, CTEs, casts, and
// pgwire binary/text decoding agree unconditionally across whole seconds and
// fractional microseconds.
const CanonicalTimestamptzLayout = "2006-01-02T15:04:05.000000Z"

var unifiedTimestampLayouts = [...]string{
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02T15:04:05.999999999-07",
	"2006-01-02T15:04:05-07",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02T15:04:05",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05Z07:00",
	"2006-01-02 15:04:05.999999999-07",
	"2006-01-02 15:04:05-07",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02 15:04:05",
	"2006-01-02",
}

// TimestampTypeKind classifies a SQL column or cast type as non-timestamp,
// TIMESTAMP WITHOUT TIME ZONE, or TIMESTAMPTZ (TIMESTAMP WITH TIME ZONE).
type TimestampTypeKind uint8

const (
	TimestampTypeNone TimestampTypeKind = iota
	TimestampTypeNoTZ
	TimestampTypeWithTZ
)

// ClassifyTimestampSQLType classifies sqlType into TimestampTypeNone,
// TimestampTypeNoTZ, or TimestampTypeWithTZ while ignoring optional precision
// modifiers such as TIMESTAMP(3), TIMESTAMPTZ(6), TIMESTAMP(6) WITH TIME ZONE,
// or TIMESTAMP(0) WITHOUT TIME ZONE.
func ClassifyTimestampSQLType(sqlType string) TimestampTypeKind {
	s := strings.TrimSpace(sqlType)
	if len(s) < len("TIMESTAMP") {
		return TimestampTypeNone
	}
	if !equalFoldASCII(s[:len("TIMESTAMP")], "TIMESTAMP") {
		return TimestampTypeNone
	}
	rest := s[len("TIMESTAMP"):]
	hasTZ := false
	if len(rest) >= 2 && equalFoldASCII(rest[:2], "TZ") {
		hasTZ = true
		rest = rest[2:]
	}
	// Strip optional whitespace and precision modifier "(n)".
	rest = strings.TrimSpace(rest)
	if len(rest) > 0 && rest[0] == '(' {
		closeIdx := strings.IndexByte(rest, ')')
		if closeIdx < 0 {
			return TimestampTypeNone
		}
		// Ensure precision modifier contains only digits and whitespace.
		inner := strings.TrimSpace(rest[1:closeIdx])
		if inner == "" {
			return TimestampTypeNone
		}
		for i := 0; i < len(inner); i++ {
			if inner[i] < '0' || inner[i] > '9' {
				return TimestampTypeNone
			}
		}
		rest = strings.TrimSpace(rest[closeIdx+1:])
	}
	if rest == "" {
		if hasTZ {
			return TimestampTypeWithTZ
		}
		return TimestampTypeNoTZ
	}
	if hasTZ {
		return TimestampTypeNone
	}
	// Accept WITH TIME ZONE / WITHOUT TIME ZONE with arbitrary internal whitespace.
	fields := strings.Fields(rest)
	if len(fields) == 3 && equalFoldASCII(fields[1], "TIME") && equalFoldASCII(fields[2], "ZONE") {
		if equalFoldASCII(fields[0], "WITH") {
			return TimestampTypeWithTZ
		}
		if equalFoldASCII(fields[0], "WITHOUT") {
			return TimestampTypeNoTZ
		}
	}
	return TimestampTypeNone
}

// ParseTimestamp parses s using the unified SQL timestamp layout table
// (RFC3339, ISO-8601 with/without timezone and short offsets, PostgreSQL
// space-separated timestamps, and ISO dates). Any timezone offset is preserved
// on the returned time.Time so calling .UTC() shifts the instant to UTC
// (PostgreSQL TIMESTAMPTZ semantics).
func ParseTimestamp(s string) (time.Time, bool) {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) < 10 {
		return time.Time{}, false
	}
	for i := range unifiedTimestampLayouts {
		if t, err := time.Parse(unifiedTimestampLayouts[i], trimmed); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// ParseTimestampNoTZ parses s using PostgreSQL TIMESTAMP WITHOUT TIME ZONE
// semantics: any timezone offset suffix in s is ignored/discarded rather than
// shifting the wall-clock date/time to UTC. The resulting wall-clock instant is
// returned in time.UTC.
func ParseTimestampNoTZ(s string) (time.Time, bool) {
	t, ok := ParseTimestamp(s)
	if !ok {
		return time.Time{}, false
	}
	y, mo, d := t.Date()
	h, mi, se := t.Clock()
	return time.Date(y, mo, d, h, mi, se, t.Nanosecond(), time.UTC), true
}

// ParseTimestampWithTime parses s using the unified timestamp layouts excluding
// date-only strings (for timestamp ± interval arithmetic where bare dates are
// not promoted unless explicitly typed).
func ParseTimestampWithTime(s string) (time.Time, bool) {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) < 19 {
		return time.Time{}, false
	}
	for i := 0; i < len(unifiedTimestampLayouts)-1; i++ {
		if t, err := time.Parse(unifiedTimestampLayouts[i], trimmed); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func daysInGregorianMonth(year, month int) int {
	switch month {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if (year%4 == 0 && year%100 != 0) || year%400 == 0 {
			return 29
		}
		return 28
	default:
		return 0
	}
}

func isValidCivilDateTime(year, month, day, hour, minute, second int) bool {
	if year < 0 || year > 9999 {
		return false
	}
	if month < 1 || month > 12 {
		return false
	}
	if day < 1 || day > daysInGregorianMonth(year, month) {
		return false
	}
	return hour >= 0 && hour <= 23 && minute >= 0 && minute <= 59 && second >= 0 && second <= 59
}

// IsCanonicalTimestamptzString reports whether s is already in exact
// CanonicalTimestamptzLayout ("YYYY-MM-DDTHH:MM:SS.uuuuuuZ") with a valid
// Gregorian civil date and wall-clock time.
func IsCanonicalTimestamptzString(s string) bool {
	if len(s) != len(CanonicalTimestamptzLayout) {
		return false
	}
	if s[4] != '-' || s[7] != '-' || s[10] != 'T' || s[13] != ':' || s[16] != ':' || s[19] != '.' || s[26] != 'Z' {
		return false
	}
	for i := 0; i < len(s); i++ {
		switch i {
		case 4, 7, 10, 13, 16, 19, 26:
			continue
		default:
			if s[i] < '0' || s[i] > '9' {
				return false
			}
		}
	}
	year := int(s[0]-'0')*1000 + int(s[1]-'0')*100 + int(s[2]-'0')*10 + int(s[3]-'0')
	month := int(s[5]-'0')*10 + int(s[6]-'0')
	day := int(s[8]-'0')*10 + int(s[9]-'0')
	hour := int(s[11]-'0')*10 + int(s[12]-'0')
	minute := int(s[14]-'0')*10 + int(s[15]-'0')
	second := int(s[17]-'0')*10 + int(s[18]-'0')
	return isValidCivilDateTime(year, month, day, hour, minute, second)
}

// IsCanonicalTimestamptzASCII reports whether raw is already in exact
// CanonicalTimestamptzLayout ("YYYY-MM-DDTHH:MM:SS.uuuuuuZ") with a valid
// Gregorian civil date and wall-clock time.
func IsCanonicalTimestamptzASCII(raw []byte) bool {
	if len(raw) != len(CanonicalTimestamptzLayout) {
		return false
	}
	if raw[4] != '-' || raw[7] != '-' || raw[10] != 'T' || raw[13] != ':' || raw[16] != ':' || raw[19] != '.' || raw[26] != 'Z' {
		return false
	}
	for i, b := range raw {
		switch i {
		case 4, 7, 10, 13, 16, 19, 26:
			continue
		default:
			if b < '0' || b > '9' {
				return false
			}
		}
	}
	year := int(raw[0]-'0')*1000 + int(raw[1]-'0')*100 + int(raw[2]-'0')*10 + int(raw[3]-'0')
	month := int(raw[5]-'0')*10 + int(raw[6]-'0')
	day := int(raw[8]-'0')*10 + int(raw[9]-'0')
	hour := int(raw[11]-'0')*10 + int(raw[12]-'0')
	minute := int(raw[14]-'0')*10 + int(raw[15]-'0')
	second := int(raw[17]-'0')*10 + int(raw[18]-'0')
	return isValidCivilDateTime(year, month, day, hour, minute, second)
}

// FormatCanonicalTimestamptzUTC formats t in fixed-width UTC microseconds.
func FormatCanonicalTimestamptzUTC(t time.Time) string {
	return t.UTC().Truncate(time.Microsecond).Format(CanonicalTimestamptzLayout)
}

// AppendCanonicalTimestamptzUTC appends t formatted in fixed-width UTC microseconds to dst.
func AppendCanonicalTimestamptzUTC(dst []byte, t time.Time) []byte {
	return t.UTC().Truncate(time.Microsecond).AppendFormat(dst, CanonicalTimestamptzLayout)
}

// InfiniteTimestamp returns the stored form of PostgreSQL's infinite
// timestamps and dates. As text, -infinity sorts before every canonical
// timestamp and infinity after them.
func InfiniteTimestamp(s string) (string, bool) {
	s = strings.TrimSpace(s)
	switch {
	case equalFoldASCII(s, "infinity"), equalFoldASCII(s, "+infinity"):
		return "infinity", true
	case equalFoldASCII(s, "-infinity"):
		return "-infinity", true
	}
	return "", false
}

// CanonicalizeTimestamptzUTC parses s and returns its fixed-width UTC
// microsecond spelling (shifting any timezone offset to UTC). Results whose
// UTC year falls outside [0000, 9999] are rejected so the 27-byte fixed-width
// bytewise-orderable invariant always holds. If s is already canonical, it
// returns s without allocating.
func CanonicalizeTimestamptzUTC(s string) (string, bool) {
	if IsCanonicalTimestamptzString(s) {
		return s, true
	}
	t, ok := ParseTimestamp(s)
	if !ok {
		return InfiniteTimestamp(s)
	}
	utc := t.UTC().Truncate(time.Microsecond)
	if y := utc.Year(); y < 0 || y > 9999 {
		return "", false
	}
	return utc.Format(CanonicalTimestamptzLayout), true
}

// CanonicalizeTimestampNoTZ parses s using PostgreSQL TIMESTAMP WITHOUT TIME
// ZONE semantics (discarding any timezone offset rather than shifting to UTC)
// and returns its fixed-width microsecond spelling. Results whose year falls
// outside [0000, 9999] are rejected. If s is already canonical, it returns s
// without allocating.
func CanonicalizeTimestampNoTZ(s string) (string, bool) {
	if IsCanonicalTimestamptzString(s) {
		return s, true
	}
	t, ok := ParseTimestampNoTZ(s)
	if !ok {
		return InfiniteTimestamp(s)
	}
	utc := t.UTC().Truncate(time.Microsecond)
	if y := utc.Year(); y < 0 || y > 9999 {
		return "", false
	}
	return utc.Format(CanonicalTimestamptzLayout), true
}

// CanonicalizeTimestampForKind canonicalizes s according to kind
// (TimestampTypeWithTZ shifts offset to UTC; TimestampTypeNoTZ discards offset).
func CanonicalizeTimestampForKind(s string, kind TimestampTypeKind) (string, bool) {
	if kind == TimestampTypeNoTZ {
		return CanonicalizeTimestampNoTZ(s)
	}
	return CanonicalizeTimestamptzUTC(s)
}
