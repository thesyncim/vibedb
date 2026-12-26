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

// decodeDateTime splits text into fields and assigns each the way
// PostgreSQL's ParseDateTime/DecodeDateTime do for the date and time types.
// preferTime selects how an undelimited 4- or 6-digit number reads: HHMM[SS]
// for the time types, YYMMDD for date.
func parse2Digits(s string) int {
	_ = s[1]
	a, b := s[0]-'0', s[1]-'0'
	if a > 9 || b > 9 {
		return -1
	}
	return int(a)*10 + int(b)
}

func parse4Digits(s string) int {
	v, ok := swarParse4Digits(loadU32LE(s, 0))
	if !ok {
		return -1
	}
	return v
}

func finishISOClock(dt *dateTime, hh, mm, ss int, rest string) bool {
	var frac int64
	if len(rest) > 0 && rest[0] == '.' {
		if len(rest) >= 7 && (len(rest) == 7 || !isDigit(rest[7])) {
			hi := parse4Digits(rest[1:5])
			lo := parse2Digits(rest[5:7])
			if hi < 0 || lo < 0 {
				return false
			}
			frac = int64(hi*100 + lo)
			rest = rest[7:]
		} else {
			i := 1
			fracDigits := 0
			roundUp := false
			for i < len(rest) && isDigit(rest[i]) {
				if fracDigits < 6 {
					frac = frac*10 + int64(rest[i]-'0')
					fracDigits++
				} else if fracDigits == 6 {
					roundUp = rest[i] >= '5'
					fracDigits++
				}
				i++
			}
			if i == 1 {
				return false
			}
			for fracDigits < 6 {
				frac *= 10
				fracDigits++
			}
			if roundUp {
				frac++
			}
			rest = rest[i:]
		}
	}
	if err := dt.setClock(hh, mm, ss, frac, true); err != nil {
		return false
	}
	if rest == "" {
		return true
	}
	if len(rest) == 1 && (rest[0] == 'Z' || rest[0] == 'z') {
		dt.hasZone = true
		return true
	}
	if rest[0] != '+' && rest[0] != '-' {
		return false
	}
	z, err := parseZoneOffset(rest)
	if err != nil {
		return false
	}
	dt.hasZone, dt.zone = true, z
	return true
}

func decodeISOTimeFast(s string) (dateTime, bool) {
	var dt dateTime
	if len(s) < 8 || s[2] != ':' || s[5] != ':' {
		return dt, false
	}
	hh, mm, ss := parse2Digits(s[:2]), parse2Digits(s[3:5]), parse2Digits(s[6:8])
	if hh < 0 || mm < 0 || ss < 0 {
		return dt, false
	}
	if !finishISOClock(&dt, hh, mm, ss, s[8:]) {
		return dateTime{}, false
	}
	return dt, true
}

func decodeISOFast(s string) (dateTime, bool) {
	var dt dateTime
	if len(s) < 10 || s[4] != '-' || s[7] != '-' {
		return dt, false
	}
	y, m, d := parse4Digits(s[:4]), parse2Digits(s[5:7]), parse2Digits(s[8:10])
	if y < 0 || m < 0 || d < 0 {
		return dt, false
	}
	dt.hasDate, dt.year, dt.month, dt.day, dt.yearDigits = true, y, m, d, 4
	if len(s) == 10 {
		return dt, true
	}
	if len(s) < 19 || (s[10] != ' ' && s[10] != 'T' && s[10] != 't') || s[13] != ':' || s[16] != ':' {
		return dt, false
	}
	hh, mm, ss := parse2Digits(s[11:13]), parse2Digits(s[14:16]), parse2Digits(s[17:19])
	if hh < 0 || mm < 0 || ss < 0 {
		return dt, false
	}
	if !finishISOClock(&dt, hh, mm, ss, s[19:]) {
		return dateTime{}, false
	}
	return dt, true
}

func decodeDateTime(text string, preferTime bool) (dateTime, error) {
	var dt dateTime
	s := trimSpace(text)
	if s == "" {
		return dt, ErrDateTimeSyntax
	}
	if preferTime {
		if fast, ok := decodeISOTimeFast(s); ok {
			return fast, nil
		}
	}
	if fast, ok := decodeISOFast(s); ok {
		return fast, nil
	}
	switch {
	case equalFoldASCII(s, "infinity"), equalFoldASCII(s, "+infinity"):
		dt.special = DateInfinity
		return dt, nil
	case equalFoldASCII(s, "-infinity"):
		dt.special = DateNegInfinity
		return dt, nil
	}
	// Loose numbers are held until their role is known (day or year beside
	// a month name).
	var loose [3]int
	var looseDigits [3]int
	nLoose := 0
	monthByName := 0
	for len(s) > 0 {
		var field string
		field, s = nextDateTimeField(s)
		if field == "" {
			continue
		}
		c := field[0]
		switch {
		case isDigit(c):
			// ISO "2024-01-05T10:11:12[zone]".
			if t := indexByte(field, 'T', 't'); t > 0 && !dt.hasDate && hasDateSeparator(field[:t]) {
				if err := dt.setNumericDate(field[:t]); err != nil {
					return dt, err
				}
				if err := dt.setTimeWithZone(field[t+1:]); err != nil {
					return dt, err
				}
				continue
			}
			if indexByte(field, ':', ':') >= 0 {
				if err := dt.setTimeWithZone(field); err != nil {
					return dt, err
				}
				continue
			}
			if hasDateSeparator(field) {
				if dt.hasDate {
					return dt, ErrDateTimeSyntax
				}
				if err := dt.setNumericDate(field); err != nil {
					return dt, err
				}
				continue
			}
			if !allDigits(field) {
				return dt, ErrDateTimeSyntax
			}
			switch {
			case len(field) == 8 && !dt.hasDate:
				dt.setCompactDate(field)
			case len(field) == 6 && !preferTime && !dt.hasDate:
				dt.setCompactDate(field)
			case (len(field) == 6 || len(field) == 4) && !dt.hasTime && (preferTime || dt.hasDate):
				dt.hasTime = true
				h, m, sec := atoi(field[:2]), atoi(field[2:4]), 0
				if len(field) == 6 {
					sec = atoi(field[4:])
				}
				if err := dt.setClock(h, m, sec, 0, false); err != nil {
					return dt, err
				}
			default:
				if nLoose == len(loose) || len(field) > 9 {
					return dt, ErrDateTimeSyntax
				}
				loose[nLoose], looseDigits[nLoose] = atoi(field), len(field)
				nLoose++
			}
		case c == '+' || c == '-':
			if !dt.hasTime || dt.hasZone {
				return dt, ErrDateTimeSyntax
			}
			z, err := parseZoneOffset(field)
			if err != nil {
				return dt, err
			}
			dt.hasZone, dt.zone = true, z
		case isAlpha(c):
			// "Jan-05-2024" and "05-Jan-2024" arrive split by the
			// field scanner only at spaces, so handle dashed text dates.
			if hasDateSeparator(field) {
				if dt.hasDate {
					return dt, ErrDateTimeSyntax
				}
				if err := dt.setTextDate(field); err != nil {
					return dt, err
				}
				continue
			}
			if m := monthNumber(field); m != 0 {
				if monthByName != 0 || dt.hasDate {
					return dt, ErrDateTimeSyntax
				}
				monthByName = m
				continue
			}
			switch {
			case equalFoldASCII(field, "am"), equalFoldASCII(field, "a.m."):
				dt.meridian = 1
			case equalFoldASCII(field, "pm"), equalFoldASCII(field, "p.m."):
				dt.meridian = 2
			case equalFoldASCII(field, "ad"):
			case equalFoldASCII(field, "bc"):
				dt.bc = true
			case equalFoldASCII(field, "z"), equalFoldASCII(field, "zulu"),
				equalFoldASCII(field, "utc"), equalFoldASCII(field, "gmt"):
				if dt.hasZone {
					return dt, ErrDateTimeSyntax
				}
				dt.hasZone = true
			case equalFoldASCII(field, "allballs"):
				dt.hasTime, dt.micros = true, 0
			case equalFoldASCII(field, "epoch"):
				dt.hasDate, dt.year, dt.month, dt.day, dt.yearDigits = true, 1970, 1, 1, 4
				dt.hasTime = true
			case equalFoldASCII(field, "now"):
				dt.now = true
			case equalFoldASCII(field, "today"):
				dt.relative = true
			case equalFoldASCII(field, "tomorrow"):
				dt.relative, dt.relativeDays = true, 1
			case equalFoldASCII(field, "yesterday"):
				dt.relative, dt.relativeDays = true, -1
			default:
				return dt, ErrDateTimeSyntax
			}
		default:
			return dt, ErrDateTimeSyntax
		}
	}
	if monthByName != 0 {
		if dt.hasDate || nLoose != 2 {
			return dt, ErrDateTimeSyntax
		}
		// The number that can only be a year is the year; otherwise
		// month name, day, year (DateStyle MDY).
		yi := 1
		if looseDigits[0] > 2 || loose[0] > 31 {
			yi = 0
		}
		dt.hasDate = true
		dt.month = monthByName
		dt.year, dt.yearDigits = loose[yi], looseDigits[yi]
		dt.day = loose[1-yi]
	} else if nLoose != 0 {
		return dt, ErrDateTimeSyntax
	}
	if dt.meridian != 0 {
		if !dt.hasTime {
			return dt, ErrDateTimeSyntax
		}
		h := dt.micros / 3_600_000_000
		if h < 1 || h > 12 {
			return dt, ErrDateTimeField
		}
		if dt.meridian == 1 && h == 12 {
			dt.micros -= 12 * 3_600_000_000
		} else if dt.meridian == 2 && h != 12 {
			dt.micros += 12 * 3_600_000_000
		}
	}
	return dt, nil
}

// nextDateTimeField returns the next whitespace- or comma-delimited field.
// A zone sign directly after a time ("10:11+02") stays in the time field.
func nextDateTimeField(s string) (string, string) {
	for len(s) > 0 && (isSpace(s[0]) || s[0] == ',') {
		s = s[1:]
	}
	i := 0
	for i < len(s) && !isSpace(s[i]) && s[i] != ',' {
		i++
	}
	return s[:i], s[i:]
}

func hasDateSeparator(s string) bool {
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '-', '/', '.':
			return true
		case ':':
			return false
		}
	}
	return false
}

// setNumericDate assigns a delimited all-numeric date: year first when the
// first part has more than two digits, otherwise month/day/year.
func (dt *dateTime) setNumericDate(s string) error {
	var parts [3]string
	n := 0
	start := 0
	sep := byte(0)
	for i := 0; i <= len(s); i++ {
		if i < len(s) && s[i] != '-' && s[i] != '/' && s[i] != '.' {
			continue
		}
		if i < len(s) {
			if sep == 0 {
				sep = s[i]
			} else if s[i] != sep {
				return ErrDateTimeSyntax
			}
		}
		if n == 3 {
			return ErrDateTimeSyntax
		}
		parts[n] = s[start:i]
		n++
		start = i + 1
	}
	if n != 3 {
		return ErrDateTimeSyntax
	}
	if !allDigits(parts[0]) || !allDigits(parts[2]) {
		return ErrDateTimeSyntax
	}
	if !allDigits(parts[1]) {
		m := monthNumber(parts[1])
		if m == 0 {
			return ErrDateTimeSyntax
		}
		return dt.setTextDateParts(parts[0], m, parts[2])
	}
	if len(parts[0]) > 9 || len(parts[1]) > 2 || len(parts[2]) > 9 {
		return ErrDateTimeSyntax
	}
	dt.hasDate = true
	if len(parts[0]) > 2 {
		dt.year, dt.yearDigits = atoi(parts[0]), len(parts[0])
		dt.month, dt.day = atoi(parts[1]), atoi(parts[2])
		return nil
	}
	dt.month, dt.day = atoi(parts[0]), atoi(parts[1])
	dt.year, dt.yearDigits = atoi(parts[2]), len(parts[2])
	return nil
}

// setTextDate assigns "Jan-05-2024", "05-Jan-2024" or "2024-Jan-05" style
// fields whose first part is the month name.
func (dt *dateTime) setTextDate(s string) error {
	var parts [3]string
	n, start := 0, 0
	for i := 0; i <= len(s); i++ {
		if i < len(s) && s[i] != '-' && s[i] != '/' && s[i] != '.' {
			continue
		}
		if n == 3 {
			return ErrDateTimeSyntax
		}
		parts[n] = s[start:i]
		n++
		start = i + 1
	}
	if n != 3 {
		return ErrDateTimeSyntax
	}
	m := monthNumber(parts[0])
	if m == 0 || !allDigits(parts[1]) || !allDigits(parts[2]) {
		return ErrDateTimeSyntax
	}
	return dt.setTextDateParts(parts[1], m, parts[2])
}

// setTextDateParts assigns a month name with two numbers: the one that can
// only be a year (more than two digits, or above 31) is the year.
func (dt *dateTime) setTextDateParts(a string, month int, b string) error {
	if len(a) > 9 || len(b) > 9 || a == "" || b == "" {
		return ErrDateTimeSyntax
	}
	dt.hasDate, dt.month = true, month
	if len(a) > 2 || atoi(a) > 31 {
		dt.year, dt.yearDigits, dt.day = atoi(a), len(a), atoi(b)
	} else {
		dt.day, dt.year, dt.yearDigits = atoi(a), atoi(b), len(b)
	}
	return nil
}

func (dt *dateTime) setCompactDate(s string) {
	dt.hasDate = true
	yl := len(s) - 4
	dt.year, dt.yearDigits = atoi(s[:yl]), yl
	dt.month, dt.day = atoi(s[yl:yl+2]), atoi(s[yl+2:])
}

// setTimeWithZone assigns "H:M[:S[.f]]" followed by an optional attached
// zone: Z, +HH, +HHMM, +HH:MM or +HH:MM:SS.
func (dt *dateTime) setTimeWithZone(s string) error {
	if dt.hasTime {
		return ErrDateTimeSyntax
	}
	end := 0
	for end < len(s) && (isDigit(s[end]) || s[end] == ':' || s[end] == '.') {
		end++
	}
	clock, rest := s[:end], s[end:]
	if err := dt.setClockText(clock); err != nil {
		return err
	}
	if rest == "" {
		return nil
	}
	if equalFoldASCII(rest, "z") {
		dt.hasZone = true
		return nil
	}
	if rest[0] != '+' && rest[0] != '-' {
		return ErrDateTimeSyntax
	}
	z, err := parseZoneOffset(rest)
	if err != nil {
		return err
	}
	dt.hasZone, dt.zone = true, z
	return nil
}

func (dt *dateTime) setClockText(s string) error {
	var nums [3]int
	n := 0
	frac := int64(0)
	fracDigits := 0
	roundUp := false
	i := 0
	for {
		j := i
		for j < len(s) && isDigit(s[j]) {
			j++
		}
		if j == i || j-i > 2 && n > 0 || j-i > 9 {
			return ErrDateTimeSyntax
		}
		if n == 3 {
			return ErrDateTimeSyntax
		}
		nums[n] = atoi(s[i:j])
		n++
		i = j
		if i == len(s) {
			break
		}
		if s[i] == '.' {
			if n < 2 {
				return ErrDateTimeSyntax
			}
			i++
			start := i
			for i < len(s) && isDigit(s[i]) {
				if fracDigits < 6 {
					frac = frac*10 + int64(s[i]-'0')
					fracDigits++
				} else if fracDigits == 6 {
					// Round half up on the seventh digit, as rint does
					// for the values PostgreSQL's parser produces.
					roundUp = s[i] >= '5'
					fracDigits++
				}
				i++
			}
			if i == start || i != len(s) {
				return ErrDateTimeSyntax
			}
			break
		}
		if s[i] != ':' {
			return ErrDateTimeSyntax
		}
		i++
	}
	if n < 2 {
		return ErrDateTimeSyntax
	}
	for fracDigits < 6 {
		frac *= 10
		fracDigits++
	}
	if roundUp {
		frac++
	}
	dt.hasTime = true
	return dt.setClock(nums[0], nums[1], nums[2], frac, true)
}

func (dt *dateTime) setClock(h, m, s int, frac int64, _ bool) error {
	// PostgreSQL allows second 60 (a leap second) and 24:00:00, and rolls
	// rounding up to 24:00:00; anything past it is out of range.
	if h < 0 || h > 24 || m < 0 || m > 59 || s < 0 || s > 60 {
		return ErrDateTimeField
	}
	micros := (int64(h)*3600+int64(m)*60+int64(s))*1_000_000 + frac
	if micros > MaxTimeMicros {
		return ErrDateTimeField
	}
	dt.hasTime, dt.micros = true, micros
	return nil
}

// parseZoneOffset parses a signed numeric zone: +H, +HH, +HHMM, +HH:MM,
// +HH:MM:SS or +HHMMSS.
func parseZoneOffset(s string) (int, error) {
	neg := s[0] == '-'
	s = s[1:]
	if len(s) == 5 && s[2] == ':' {
		h, m := parse2Digits(s[:2]), parse2Digits(s[3:5])
		if h < 0 || m < 0 {
			return 0, ErrDateTimeSyntax
		}
		if m > 59 {
			return 0, ErrDateTimeField
		}
		z := h*3600 + m*60
		if z > maxZoneSeconds {
			return 0, ErrTimeZoneRange
		}
		if neg {
			return -z, nil
		}
		return z, nil
	}
	var h, m, sec int
	switch {
	case s == "":
		return 0, ErrDateTimeSyntax
	case indexByte(s, ':', ':') >= 0:
		var nums [3]int
		n := 0
		for len(s) > 0 {
			j := 0
			for j < len(s) && isDigit(s[j]) {
				j++
			}
			if j == 0 || j > 2 || n == 3 {
				return 0, ErrDateTimeSyntax
			}
			nums[n] = atoi(s[:j])
			n++
			s = s[j:]
			if len(s) > 0 {
				if s[0] != ':' || len(s) == 1 {
					return 0, ErrDateTimeSyntax
				}
				s = s[1:]
			}
		}
		h, m, sec = nums[0], nums[1], nums[2]
	case !allDigits(s):
		return 0, ErrDateTimeSyntax
	case len(s) <= 2:
		h = atoi(s)
	case len(s) == 4:
		h, m = atoi(s[:2]), atoi(s[2:])
	case len(s) == 6:
		h, m, sec = atoi(s[:2]), atoi(s[2:4]), atoi(s[4:])
	default:
		return 0, ErrDateTimeSyntax
	}
	if m > 59 || sec > 59 {
		return 0, ErrDateTimeField
	}
	z := h*3600 + m*60 + sec
	if z > maxZoneSeconds {
		return 0, ErrTimeZoneRange
	}
	if neg {
		z = -z
	}
	return z, nil
}

// monthNumber recognizes a full month name, its three-letter abbreviation,
// or "sept", as PostgreSQL's datetktbl does.
func monthNumber(s string) int {
	if len(s) < 3 {
		return 0
	}
	switch s[0] | 0x20 {
	case 'j':
		if len(s) == 3 {
			if equalFoldASCII(s, "jan") {
				return 1
			}
			if equalFoldASCII(s, "jun") {
				return 6
			}
			if equalFoldASCII(s, "jul") {
				return 7
			}
			return 0
		}
		if equalFoldASCII(s, "january") {
			return 1
		}
		if equalFoldASCII(s, "june") {
			return 6
		}
		if equalFoldASCII(s, "july") {
			return 7
		}
	case 'f':
		if (len(s) == 3 && equalFoldASCII(s, "feb")) || equalFoldASCII(s, "february") {
			return 2
		}
	case 'm':
		if (len(s) == 3 && equalFoldASCII(s, "mar")) || equalFoldASCII(s, "march") {
			return 3
		}
		if (len(s) == 3 && equalFoldASCII(s, "may")) || equalFoldASCII(s, "may") {
			return 5
		}
	case 'a':
		if (len(s) == 3 && equalFoldASCII(s, "apr")) || equalFoldASCII(s, "april") {
			return 4
		}
		if (len(s) == 3 && equalFoldASCII(s, "aug")) || equalFoldASCII(s, "august") {
			return 8
		}
	case 's':
		if (len(s) == 3 && equalFoldASCII(s, "sep")) || equalFoldASCII(s, "sept") || equalFoldASCII(s, "september") {
			return 9
		}
	case 'o':
		if (len(s) == 3 && equalFoldASCII(s, "oct")) || equalFoldASCII(s, "october") {
			return 10
		}
	case 'n':
		if (len(s) == 3 && equalFoldASCII(s, "nov")) || equalFoldASCII(s, "november") {
			return 11
		}
	case 'd':
		if (len(s) == 3 && equalFoldASCII(s, "dec")) || equalFoldASCII(s, "december") {
			return 12
		}
	}
	return 0
}

func daysIn(year, month int) int {
	switch month {
	case 2:
		if year%4 == 0 && (year%100 != 0 || year%400 == 0) {
			return 29
		}
		return 28
	case 4, 6, 9, 11:
		return 30
	}
	return 31
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }
func isAlpha(c byte) bool { return c|0x20 >= 'a' && c|0x20 <= 'z' }

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !isDigit(s[i]) {
			return false
		}
	}
	return true
}

func atoi(s string) int {
	n := 0
	for i := 0; i < len(s); i++ {
		n = n*10 + int(s[i]-'0')
	}
	return n
}

func indexByte(s string, a, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == a || s[i] == b {
			return i
		}
	}
	return -1
}

func append2(dst []byte, v int) []byte {
	p := (v % 100) * 2
	return append(dst, fastconv.DigitPairs[p], fastconv.DigitPairs[p+1])
}

func append4(dst []byte, v int) []byte {
	pHi := (v / 100 % 100) * 2
	pLo := (v % 100) * 2
	return append(dst,
		fastconv.DigitPairs[pHi], fastconv.DigitPairs[pHi+1],
		fastconv.DigitPairs[pLo], fastconv.DigitPairs[pLo+1],
	)
}
