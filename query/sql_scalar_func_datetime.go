package query

import (
	"fmt"
	"math"
	"time"

	"github.com/thesyncim/vibedb/internal/pginput"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func equalFoldASCII(a, lower string) bool {
	if len(a) != len(lower) {
		return false
	}
	for i := 0; i < len(a); i++ {
		c := a[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lower[i] {
			return false
		}
	}
	return true
}

func appendISODate(dst []byte, t time.Time) []byte {
	y, m, d := t.Date()
	if y >= 0 && y <= 9999 {
		return append(dst,
			byte('0'+y/1000), byte('0'+(y/100)%10), byte('0'+(y/10)%10), byte('0'+y%10),
			'-',
			byte('0'+int(m)/10), byte('0'+int(m)%10),
			'-',
			byte('0'+d/10), byte('0'+d%10),
		)
	}
	return t.AppendFormat(dst, "2006-01-02")
}

func (r *statementScalar) evalDateTimeNonStrictFunc(
	name string,
	argIdx []int32,
	argc int,
	arena *[]byte,
) (statementScalarValue, error) {
	switch name {
	case "now", "transaction_timestamp", "statement_timestamp", "clock_timestamp":
		if argc != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: %s takes no arguments", ErrScalarType, name)
		}
		var at time.Time
		switch name {
		case "statement_timestamp":
			at = microsTime(r.clock.Statement)
		case "clock_timestamp":
			at = time.Now()
			if r.clock.Submitted != 0 {
				at = microsTime(r.clock.Submitted)
			}
		default:
			at = microsTime(r.clock.Transaction)
		}
		start := len(*arena)
		*arena = appendCanonicalTimestampUTC(*arena, at)
		return arenaStringValue(arena, start), nil
	case "current_timestamp", "localtimestamp", "current_time", "localtime":
		now, err := r.sqlValueFuncNow(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		switch name {
		case "current_time":
			*arena = appendPGTimeOfDay(*arena, now, true)
		case "localtime":
			*arena = appendPGTimeOfDay(*arena, now, false)
		default:
			// The session time zone is UTC, so LOCALTIMESTAMP's wall clock
			// and CURRENT_TIMESTAMP's instant share one canonical spelling;
			// the node's timestamp kind tells them apart.
			*arena = appendCanonicalTimestampUTC(*arena, now)
		}
		return arenaStringValue(arena, start), nil
	case "current_date":
		if argc != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: current_date takes no arguments", ErrScalarType)
		}
		start := len(*arena)
		*arena = appendISODate(*arena, microsTime(r.clock.Transaction))
		return arenaStringValue(arena, start), nil
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}

func (r *statementScalar) evalDateTimeFunc(
	name string,
	argIdx []int32,
	argc int,
	arena *[]byte,
) (statementScalarValue, error) {
	switch name {
	case "to_timestamp":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: to_timestamp takes 1 argument, seconds since 1970-01-01 00:00:00 UTC; to_timestamp(text, text) is not supported", ErrScalarType)
		}
		if r.values[argIdx[0]].isNull() {
			return nullScalarValue(), nil
		}
		secs, err := requireNumberArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		tm, err := timestampFromEpochSeconds(secs)
		if err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		*arena = appendCanonicalTimestampUTC(*arena, tm)
		return arenaStringValue(arena, start), nil
	case "date_trunc":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: date_trunc requires 2 arguments", ErrScalarType)
		}
		field, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		tsStr, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		tm, err := parseFlexibleTimestamp(tsStr)
		infinite, isInfinite := "", false
		if err != nil {
			if infinite, isInfinite = sqlast.InfiniteTimestamp(tsStr); !isInfinite {
				return statementScalarValue{}, fmt.Errorf("%w: %v", ErrScalarInvalidText, err)
			}
		}
		tm = tm.UTC()
		var trunc time.Time
		switch len(field) {
		case 3:
			if equalFoldASCII(field, "day") {
				trunc = time.Date(tm.Year(), tm.Month(), tm.Day(), 0, 0, 0, 0, time.UTC)
			} else {
				return statementScalarValue{}, fmt.Errorf("%w: unsupported date_trunc field %q", ErrScalarInvalidText, field)
			}
		case 4:
			if equalFoldASCII(field, "year") {
				trunc = time.Date(tm.Year(), 1, 1, 0, 0, 0, 0, time.UTC)
			} else if equalFoldASCII(field, "hour") {
				trunc = time.Date(tm.Year(), tm.Month(), tm.Day(), tm.Hour(), 0, 0, 0, time.UTC)
			} else {
				return statementScalarValue{}, fmt.Errorf("%w: unsupported date_trunc field %q", ErrScalarInvalidText, field)
			}
		case 5:
			if equalFoldASCII(field, "month") {
				trunc = time.Date(tm.Year(), tm.Month(), 1, 0, 0, 0, 0, time.UTC)
			} else {
				return statementScalarValue{}, fmt.Errorf("%w: unsupported date_trunc field %q", ErrScalarInvalidText, field)
			}
		case 6:
			if equalFoldASCII(field, "minute") {
				trunc = time.Date(tm.Year(), tm.Month(), tm.Day(), tm.Hour(), tm.Minute(), 0, 0, time.UTC)
			} else if equalFoldASCII(field, "second") {
				trunc = time.Date(tm.Year(), tm.Month(), tm.Day(), tm.Hour(), tm.Minute(), tm.Second(), 0, time.UTC)
			} else {
				return statementScalarValue{}, fmt.Errorf("%w: unsupported date_trunc field %q", ErrScalarInvalidText, field)
			}
		default:
			return statementScalarValue{}, fmt.Errorf("%w: unsupported date_trunc field %q", ErrScalarInvalidText, field)
		}
		if isInfinite {
			return statementScalarValue{value: scalar{kind: kindString, sval: infinite}}, nil
		}
		start := len(*arena)
		*arena = appendCanonicalTimestampUTC(*arena, trunc)
		return arenaStringValue(arena, start), nil
	case "extract":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: extract requires 2 arguments", ErrScalarType)
		}
		field, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		tsStr, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		tm, err := parseFlexibleTimestamp(tsStr)
		if err != nil {
			return statementScalarValue{}, fmt.Errorf("%w: %v", ErrScalarInvalidText, err)
		}
		tm = tm.UTC()
		switch len(field) {
		case 3:
			if equalFoldASCII(field, "day") {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Day())}}, nil
			} else if equalFoldASCII(field, "dow") {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Weekday())}}, nil
			} else if equalFoldASCII(field, "doy") {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.YearDay())}}, nil
			}
		case 4:
			if equalFoldASCII(field, "year") {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Year())}}, nil
			} else if equalFoldASCII(field, "hour") {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Hour())}}, nil
			}
		case 5:
			if equalFoldASCII(field, "month") {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Month())}}, nil
			} else if equalFoldASCII(field, "epoch") {
				out := float64(tm.Unix()) + float64(tm.Nanosecond())/1e9
				return statementScalarValue{value: arenaFloatScalar(arena, out)}, nil
			}
		case 6:
			if equalFoldASCII(field, "minute") {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Minute())}}, nil
			} else if equalFoldASCII(field, "second") {
				return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: int64(tm.Second())}}, nil
			}
		}
		return statementScalarValue{}, fmt.Errorf("%w: unsupported extract field %q", ErrScalarInvalidText, field)
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}

// canonicalTimestampLayout uses fixed-width 6-digit UTC microseconds so
// string-ordered comparisons, range scans, and ORDER BY agree with temporal
// ordering (unlike RFC3339Nano, where "...00Z" sorts after "...00.5Z").
func appendCanonicalTimestampUTC(dst []byte, tm time.Time) []byte {
	return sqlast.AppendCanonicalTimestamptzUTC(dst, tm)
}

// addPGInterval adds years, months, days, and sub-day duration to ts using
// PostgreSQL's month-end clamping semantics (e.g. Jan 31 + 1 month = Feb 28
// rather than Go's time.AddDate overflow to Mar 3).
func addPGInterval(ts time.Time, years, months, days int, dur time.Duration) time.Time {
	if years != 0 || months != 0 {
		y := ts.Year() + years
		m := int(ts.Month()) - 1 + months
		q := m / 12
		r := m % 12
		if r < 0 {
			r += 12
			q--
		}
		y += q
		targetMonth := time.Month(r + 1)
		lastDay := time.Date(y, targetMonth+1, 0, 0, 0, 0, 0, time.UTC).Day()
		d := ts.Day()
		if d > lastDay {
			d = lastDay
		}
		ts = time.Date(y, targetMonth, d, ts.Hour(), ts.Minute(), ts.Second(), ts.Nanosecond(), ts.Location())
	}
	if days != 0 {
		ts = ts.AddDate(0, 0, days)
	}
	if dur != 0 {
		ts = ts.Add(dur)
	}
	return ts
}

func evalTimestampIntervalArith(arena *[]byte, tsStr, intervalStr string, subtract bool) (scalar, bool) {
	ts, hasTime, ok := parseTimestampForArith(tsStr)
	if !ok {
		// An infinite timestamp stays the same whatever is added to it.
		if infinite, ok := sqlast.InfiniteTimestamp(tsStr); ok {
			_, _, _, _, ok = parsePGInterval(intervalStr)
			return scalar{kind: kindString, sval: infinite}, ok
		}
		if infinite, ok := sqlast.InfiniteTimestamp(intervalStr); ok && !subtract {
			_, _, _, _, ok = parsePGInterval(tsStr)
			return scalar{kind: kindString, sval: infinite}, ok
		}
		if !subtract {
			// Support commutative INTERVAL + TIMESTAMP addition.
			if ts2, hasTime2, ok2 := parseTimestampForArith(intervalStr); ok2 {
				years, months, days, dur, iok := parsePGInterval(tsStr)
				if iok {
					res := addPGInterval(ts2, years, months, days, dur)
					start := len(*arena)
					if !hasTime2 && dur == 0 {
						*arena = appendISODate(*arena, res)
					} else {
						*arena = appendCanonicalTimestampUTC(*arena, res)
					}
					return scalar{kind: kindString, sval: byteview.String((*arena)[start:len(*arena):len(*arena)])}, true
				}
			}
		}
		return scalar{}, false
	}
	years, months, days, dur, ok := parsePGInterval(intervalStr)
	if !ok {
		return scalar{}, false
	}
	if subtract {
		years, months, days, dur = -years, -months, -days, -dur
	}
	res := addPGInterval(ts, years, months, days, dur)
	start := len(*arena)
	if !hasTime && dur == 0 {
		*arena = appendISODate(*arena, res)
	} else {
		*arena = appendCanonicalTimestampUTC(*arena, res)
	}
	return scalar{kind: kindString, sval: byteview.String((*arena)[start:len(*arena):len(*arena)])}, true
}

func parseTimestampForArith(s string) (time.Time, bool, bool) {
	s = trimRightSpaceFast(trimLeftSpaceFast(s))
	if t, ok := sqlast.ParseTimestampWithTime(s); ok {
		return t, true, true
	}
	if t, err := time.Parse("2006-01-02", s); err == nil {
		return t, false, true
	}
	return time.Time{}, false, false
}

// parsePGInterval reads interval text with PostgreSQL's interval input
// function. Months and days stay apart from the clock part; years fold into
// months, as PostgreSQL stores them.
func parsePGInterval(s string) (years, months, days int, dur time.Duration, ok bool) {
	iv, err := pginput.ParseInterval(s)
	if err != nil || iv.Micros > math.MaxInt64/1000 || iv.Micros < math.MinInt64/1000 {
		return 0, 0, 0, 0, false
	}
	return 0, int(iv.Months), int(iv.Days), time.Duration(iv.Micros) * time.Microsecond, true
}

const (
	// postgresEpochUnixSeconds is 2000-01-01 00:00:00 UTC, the epoch
	// PostgreSQL counts timestamps from.
	postgresEpochUnixSeconds = 946684800
	// minTimestampUnixMicros and endTimestampUnixMicros bound the timestamps
	// the engine represents: 0001-01-01 00:00:00 UTC up to, and not
	// including, 10000-01-01 00:00:00 UTC.
	minTimestampUnixMicros = -62135596800 * 1_000_000
	endTimestampUnixMicros = 253402300800 * 1_000_000
)

// timestampFromEpochSeconds converts seconds since 1970-01-01 00:00:00 UTC to
// a UTC timestamp the way PostgreSQL's to_timestamp(double precision) does:
// the value is shifted to the 2000-01-01 epoch and then rounded to the nearest
// microsecond, ties to even. The shift comes first because it decides how the
// floating-point product rounds.
func timestampFromEpochSeconds(secs float64) (time.Time, error) {
	// Bound the input before converting, so the product below cannot overflow
	// int64. NaN fails both comparisons and is rejected here too.
	if !(secs >= -62135596801 && secs <= 253402300801) {
		return time.Time{}, fmt.Errorf("%w: timestamp out of range", ErrScalarNumericRange)
	}
	micros := int64(math.RoundToEven((secs-postgresEpochUnixSeconds)*1e6)) + postgresEpochUnixSeconds*1_000_000
	if micros < minTimestampUnixMicros || micros >= endTimestampUnixMicros {
		return time.Time{}, fmt.Errorf("%w: timestamp out of range", ErrScalarNumericRange)
	}
	return time.UnixMicro(micros).UTC(), nil
}

func parseFlexibleTimestamp(s string) (time.Time, error) {
	if t, ok := sqlast.ParseTimestamp(s); ok {
		return t, nil
	}
	return time.Time{}, fmt.Errorf("cannot parse timestamp %q", s)
}

// sqlValueFuncNow returns the transaction start for CURRENT_TIME,
// CURRENT_TIMESTAMP, LOCALTIME and LOCALTIMESTAMP, rounded to the optional
// precision the way PostgreSQL's AdjustTimestampForTypmod rounds: half away
// from zero, with precisions above 6 reduced to microseconds.
func (r *statementScalar) sqlValueFuncNow(name string, argIdx []int32) (time.Time, error) {
	now := microsTime(r.clock.Transaction)
	switch len(argIdx) {
	case 0:
		return now.Truncate(time.Microsecond), nil
	case 1:
	default:
		return time.Time{}, fmt.Errorf("%w: %s takes at most one precision", ErrScalarType, name)
	}
	p, err := requireNumberArg(name, r.values[argIdx[0]])
	if err != nil {
		return time.Time{}, err
	}
	if p < 0 || p != math.Trunc(p) {
		return time.Time{}, fmt.Errorf("%w: %s precision must be a non-negative integer", ErrScalarType, name)
	}
	if p >= 6 {
		return now.Truncate(time.Microsecond), nil
	}
	unit := time.Second
	for i := 0; i < int(p); i++ {
		unit /= 10
	}
	return now.Truncate(time.Microsecond).Round(unit), nil
}

// appendPGTimeOfDay appends t's UTC time of day in PostgreSQL's TIME output
// format: HH:MM:SS, then the fractional seconds with trailing zeros removed,
// then "+00" for TIME WITH TIME ZONE in the UTC session zone.
func appendPGTimeOfDay(dst []byte, t time.Time, withTZ bool) []byte {
	t = t.UTC()
	dst = appendTwoDigits(dst, t.Hour())
	dst = append(dst, ':')
	dst = appendTwoDigits(dst, t.Minute())
	dst = append(dst, ':')
	dst = appendTwoDigits(dst, t.Second())
	if us := t.Nanosecond() / 1000; us != 0 {
		var frac [6]byte
		for i := 5; i >= 0; i-- {
			frac[i] = byte('0' + us%10)
			us /= 10
		}
		n := 6
		for n > 0 && frac[n-1] == '0' {
			n--
		}
		dst = append(dst, '.')
		dst = append(dst, frac[:n]...)
	}
	if withTZ {
		dst = append(dst, "+00"...)
	}
	return dst
}

func appendTwoDigits(dst []byte, v int) []byte {
	return append(dst, byte('0'+v/10), byte('0'+v%10))
}
