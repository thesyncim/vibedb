package pginput

import (
	"time"

	"github.com/thesyncim/vibedb/internal/fastconv"
)

// Error is a PostgreSQL input-function failure carrying its SQLSTATE. Values
// are shared sentinels, so a caller compares with errors.Is and formats its
// own message around the rejected text, as PostgreSQL's errors quote it.
type Error struct {
	code, msg string
}

func (e *Error) Error() string    { return e.msg }
func (e *Error) SQLState() string { return e.code }

var (
	// ErrDateTimeSyntax is invalid_datetime_format (22007): text that is
	// not a date, time or interval at all.
	ErrDateTimeSyntax = &Error{"22007", "invalid input syntax"}
	// ErrDateTimeField is datetime_field_overflow (22008): a well-formed
	// value with a field out of range, such as month 13 or 25:00.
	ErrDateTimeField = &Error{"22008", "date/time field value out of range"}
	// ErrDateRange is datetime_field_overflow (22008) for a date outside
	// the supported range.
	ErrDateRange = &Error{"22008", "date out of range"}
	// ErrTimeZoneRange is invalid_time_zone_displacement_value (22009).
	ErrTimeZoneRange = &Error{"22009", "time zone displacement out of range"}
	// ErrIntervalRange is interval_field_overflow (22015).
	ErrIntervalRange = &Error{"22015", "interval field value out of range"}
)

// Supported civil years. PostgreSQL's date reaches 4713 BC to 5874897 AD;
// stored dates here are fixed-width ISO text so byte order is date order,
// which holds for years 1 through 9999.
const (
	MinDateYear = 1
	MaxDateYear = 9999
)

// MaxTimeMicros is 24:00:00, the largest PostgreSQL TIME value.
const MaxTimeMicros = 24 * 3600 * 1_000_000

// maxZoneSeconds is PostgreSQL's TZDISP_LIMIT: 15:59:59.
const maxZoneSeconds = 15*3600 + 59*60 + 59

// DateSpecial classifies the non-finite and relative date inputs.
type DateSpecial uint8

const (
	DateFinite DateSpecial = iota
	DateInfinity
	DateNegInfinity
)

// Date is a parsed DATE.
type Date struct {
	Year, Month, Day int
	Special          DateSpecial
}

// dateTime collects the fields PostgreSQL's DecodeDateTime fills.
type dateTime struct {
	hasDate          bool
	year, month, day int
	yearDigits       int
	bc               bool
	hasTime          bool
	micros           int64
	hasZone          bool
	zone             int // seconds east of UTC
	meridian         int // 0 none, 1 AM, 2 PM
	special          DateSpecial
	relativeDays     int
	relative         bool
	now              bool
}

// ParseDate parses PostgreSQL DATE input with DateStyle ISO, MDY: ISO and
// year-first dates with -, / or . separators, month/day/year, textual months
// ("Jan 5, 2024", "5-Jan-2024"), compact YYYYMMDD and YYMMDD, an optional
// time and zone (validated, then ignored), AD/BC, and epoch, infinity,
// -infinity, today, tomorrow, yesterday and now. now is the clock's UTC date.
func ParseDate(text string, now time.Time) (Date, error) {
	dt, err := decodeDateTime(text, false)
	if err != nil {
		return Date{}, err
	}
	switch {
	case dt.special != DateFinite:
		return Date{Special: dt.special}, nil
	case dt.relative || dt.now:
		y, m, d := now.UTC().AddDate(0, 0, dt.relativeDays).Date()
		return Date{Year: y, Month: int(m), Day: d}, nil
	case !dt.hasDate:
		return Date{}, ErrDateTimeSyntax
	}
	return finishDate(dt)
}

// UTC epoch bounds for years [MinDateYear, MaxDateYear] (0001-01-01..9999-12-31).
const (
	minDateUnixSec int64 = -62135596800
	maxDateUnixSec int64 = 253402300799
)

// daysFromCivil returns the number of days since 1970-01-01 using fastconv's
// branchless civil-to-days algorithm.
func daysFromCivil(y, m, d int) int64 {
	return int64(fastconv.FastDaysFromCivil(y, m, d))
}

// ParseTimestamp parses PostgreSQL TIMESTAMP (withZone false) or TIMESTAMP
// WITH TIME ZONE input: [ParseDate]'s forms with an optional time, rounded to
// microseconds. TIMESTAMP ignores a zone; TIMESTAMP WITH TIME ZONE applies
// it, and reads input without one in the UTC session zone. The result is UTC.
func ParseTimestamp(text string, withZone bool, now time.Time) (time.Time, DateSpecial, error) {
	dt, err := decodeDateTime(text, false)
	if err != nil {
		return time.Time{}, 0, err
	}
	var days int64
	switch {
	case dt.special != DateFinite:
		return time.Time{}, dt.special, nil
	case dt.now:
		return now.UTC().Truncate(time.Microsecond), DateFinite, nil
	case dt.relative:
		y, m, d := now.UTC().AddDate(0, 0, dt.relativeDays).Date()
		days = daysFromCivil(y, int(m), d)
	case !dt.hasDate:
		return time.Time{}, 0, ErrDateTimeSyntax
	default:
		d, err := finishDate(dt)
		if err != nil {
			return time.Time{}, 0, err
		}
		days = daysFromCivil(d.Year, d.Month, d.Day)
	}
	totalMicros := dt.micros
	if withZone && dt.hasZone {
		totalMicros -= int64(dt.zone) * 1_000_000
	}
	sec := days*86400 + totalMicros/1_000_000
	remMicros := totalMicros % 1_000_000
	if remMicros < 0 {
		remMicros += 1_000_000
		sec--
	}
	if sec < minDateUnixSec || sec > maxDateUnixSec {
		return time.Time{}, 0, ErrDateRange
	}
	return time.Unix(sec, remMicros*1000).UTC(), DateFinite, nil
}

func finishDate(dt dateTime) (Date, error) {
	y := dt.year
	if dt.yearDigits <= 2 && !dt.bc {
		// PostgreSQL's two-digit year rule.
		if y < 70 {
			y += 2000
		} else {
			y += 1900
		}
	}
	if y == 0 || dt.month < 1 || dt.month > 12 || dt.day < 1 || dt.day > daysIn(y, dt.month) {
		return Date{}, ErrDateTimeField
	}
	if dt.bc || y < MinDateYear || y > MaxDateYear {
		return Date{}, ErrDateRange
	}
	return Date{Year: y, Month: dt.month, Day: dt.day}, nil
}

// AppendDate appends d in PostgreSQL's ISO output form.
func AppendDate(dst []byte, d Date) []byte {
	switch d.Special {
	case DateInfinity:
		return append(dst, "infinity"...)
	case DateNegInfinity:
		return append(dst, "-infinity"...)
	}
	pHi := (d.Year / 100 % 100) * 2
	pLo := (d.Year % 100) * 2
	pM := (d.Month % 100) * 2
	pD := (d.Day % 100) * 2
	buf := [10]byte{
		fastconv.DigitPairs[pHi], fastconv.DigitPairs[pHi+1],
		fastconv.DigitPairs[pLo], fastconv.DigitPairs[pLo+1],
		'-',
		fastconv.DigitPairs[pM], fastconv.DigitPairs[pM+1],
		'-',
		fastconv.DigitPairs[pD], fastconv.DigitPairs[pD+1],
	}
	return append(dst, buf[:]...)
}

// ParseTime parses PostgreSQL TIME (withZone false) or TIME WITH TIME ZONE
// input. It returns microseconds since midnight, rounded to microseconds, and
// the zone in seconds east of UTC (zero, the UTC session zone, when absent).
// TIME accepts and ignores a zone and a leading date, as PostgreSQL does.
func ParseTime(text string, withZone bool, now time.Time) (micros int64, zone int, err error) {
	dt, err := decodeDateTime(text, true)
	if err != nil {
		return 0, 0, err
	}
	if dt.special != DateFinite || dt.relative {
		return 0, 0, ErrDateTimeSyntax
	}
	if dt.now {
		t := now.UTC()
		return int64(t.Hour()*3600+t.Minute()*60+t.Second())*1_000_000 + int64(t.Nanosecond()/1000), 0, nil
	}
	if !dt.hasTime {
		return 0, 0, ErrDateTimeSyntax
	}
	if dt.hasDate {
		if _, err := finishDate(dt); err != nil && err != ErrDateRange {
			return 0, 0, err
		}
	}
	if withZone {
		zone = dt.zone
	}
	return dt.micros, zone, nil
}

// AppendTime appends a TIME (or, withZone, TIME WITH TIME ZONE) value in
// PostgreSQL's output form: HH:MM:SS, the fractional seconds without trailing
// zeros, then the zone as +HH, +HH:MM or +HH:MM:SS.
func AppendTime(dst []byte, micros int64, zone int, withZone bool) []byte {
	secs := micros / 1_000_000
	dst = append2(dst, int(secs/3600))
	dst = append(dst, ':')
	dst = append2(dst, int(secs/60%60))
	dst = append(dst, ':')
	dst = append2(dst, int(secs%60))
	dst = AppendFraction(dst, micros%1_000_000)
	if withZone {
		dst = AppendZone(dst, zone)
	}
	return dst
}

// AppendFraction appends ".ffffff" with trailing zeros removed, or nothing.
func AppendFraction(dst []byte, us int64) []byte {
	if us == 0 {
		return dst
	}
	u := uint32(us)
	hi := u / 10000
	rem := u - hi*10000
	mid := (rem * 5243) >> 19 // exact for rem in [0, 9999]
	lo := rem - mid*100
	p0, p1, p2 := hi*2, mid*2, lo*2
	frac := [7]byte{
		'.',
		fastconv.DigitPairs[p0], fastconv.DigitPairs[p0+1],
		fastconv.DigitPairs[p1], fastconv.DigitPairs[p1+1],
		fastconv.DigitPairs[p2], fastconv.DigitPairs[p2+1],
	}
	n := 7
	for frac[n-1] == '0' {
		n--
	}
	return append(dst, frac[:n]...)
}

// AppendZone appends a zone offset in PostgreSQL's output form.
func AppendZone(dst []byte, zone int) []byte {
	sign := byte('+')
	if zone < 0 {
		sign, zone = '-', -zone
	}
	dst = append(dst, sign)
	dst = append2(dst, zone/3600)
	if m, s := zone/60%60, zone%60; m != 0 || s != 0 {
		dst = append(dst, ':')
		dst = append2(dst, m)
		if s != 0 {
			dst = append(dst, ':')
			dst = append2(dst, s)
		}
	}
	return dst
}

func append2(dst []byte, v int) []byte {
	p := (v % 100) * 2
	return append(dst, fastconv.DigitPairs[p], fastconv.DigitPairs[p+1])
}
