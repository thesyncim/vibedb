package pginput

import (
	"math"
	"strconv"
)

// Interval is a PostgreSQL interval: months, days and microseconds kept
// apart, since none converts exactly into another.
type Interval struct {
	Months int32
	Days   int32
	Micros int64
}

const (
	usPerSec    = 1_000_000
	usPerMinute = 60 * usPerSec
	usPerHour   = 60 * usPerMinute
	usPerDay    = 24 * usPerHour
	daysPerMon  = 30
	monsPerYear = 12
)

type intervalUnit uint8

const (
	unitNone intervalUnit = iota
	unitMicrosecond
	unitMillisecond
	unitSecond
	unitMinute
	unitHour
	unitDay
	unitWeek
	unitMonth
	unitYear
	unitDecade
	unitCentury
	unitMillennium
	unitAgo // only as the field to the right: a bare number there is invalid
)

// Field masks, as PostgreSQL's DTK_M bits, catch a unit given twice.
const (
	maskMicro uint16 = 1 << iota
	maskMilli
	maskSecond
	maskMinute
	maskHour
	maskDay
	maskWeek
	maskMonth
	maskYear
	maskDecade
	maskCentury
	maskMillennium
	maskTime = maskHour | maskMinute | maskSecond | maskMilli | maskMicro
)

var unitMasks = [...]uint16{
	unitMicrosecond: maskMicro, unitMillisecond: maskMilli, unitSecond: maskSecond,
	unitMinute: maskMinute, unitHour: maskHour, unitDay: maskDay, unitWeek: maskWeek,
	unitMonth: maskMonth, unitYear: maskYear, unitDecade: maskDecade,
	unitCentury: maskCentury, unitMillennium: maskMillennium,
}

// intervalAcc accumulates with PostgreSQL's overflow rules: months and days
// are 32-bit, microseconds 64-bit.
type intervalAcc struct {
	months, days, micros int64
	bad                  bool
}

func (a *intervalAcc) addMicros(val int64, frac float64, scale int64) {
	if val != 0 {
		if hi, lo := mulOverflow(val, scale); hi {
			a.bad = true
		} else {
			a.micros = addOverflow(a.micros, lo, &a.bad)
		}
	}
	if frac != 0 {
		f := math.RoundToEven(frac * float64(scale))
		if math.Abs(f) >= 9.2e18 {
			a.bad = true
			return
		}
		a.micros = addOverflow(a.micros, int64(f), &a.bad)
	}
}

func (a *intervalAcc) addFracDays(frac float64, scale int64) {
	if frac == 0 {
		return
	}
	frac *= float64(scale)
	extra := int64(frac)
	a.days = addOverflow(a.days, extra, &a.bad)
	a.addMicros(0, frac-float64(extra), usPerDay)
}

func (a *intervalAcc) addUnit(u intervalUnit, val int64, frac float64) {
	switch u {
	case unitMicrosecond:
		a.addMicros(val, frac, 1)
	case unitMillisecond:
		a.addMicros(val, frac, 1000)
	case unitSecond:
		a.addMicros(val, frac, usPerSec)
	case unitMinute:
		a.addMicros(val, frac, usPerMinute)
	case unitHour:
		a.addMicros(val, frac, usPerHour)
	case unitDay:
		a.days = addOverflow(a.days, val, &a.bad)
		a.addMicros(0, frac, usPerDay)
	case unitWeek:
		if ov, days := mulOverflow(val, 7); ov {
			a.bad = true
		} else {
			a.days = addOverflow(a.days, days, &a.bad)
		}
		a.addFracDays(frac, 7)
	case unitMonth:
		a.months = addOverflow(a.months, val, &a.bad)
		a.addFracDays(frac, daysPerMon)
	case unitYear, unitDecade, unitCentury, unitMillennium:
		scale := int64(monsPerYear)
		switch u {
		case unitDecade:
			scale = 10 * monsPerYear
		case unitCentury:
			scale = 100 * monsPerYear
		case unitMillennium:
			scale = 1000 * monsPerYear
		}
		if ov, mons := mulOverflow(val, scale); ov {
			a.bad = true
		} else {
			a.months = addOverflow(a.months, mons, &a.bad)
		}
		a.months = addOverflow(a.months, int64(math.RoundToEven(frac*float64(scale))), &a.bad)
	}
	if a.months > math.MaxInt32 || a.months < math.MinInt32 || a.days > math.MaxInt32 || a.days < math.MinInt32 {
		a.bad = true
	}
}

func (a *intervalAcc) result(negate bool) (Interval, error) {
	if a.bad || a.months > math.MaxInt32 || a.months < math.MinInt32 ||
		a.days > math.MaxInt32 || a.days < math.MinInt32 {
		return Interval{}, ErrIntervalRange
	}
	iv := Interval{Months: int32(a.months), Days: int32(a.days), Micros: a.micros}
	if negate {
		if iv.Months == math.MinInt32 || iv.Days == math.MinInt32 || iv.Micros == math.MinInt64 {
			return Interval{}, ErrIntervalRange
		}
		iv.Months, iv.Days, iv.Micros = -iv.Months, -iv.Days, -iv.Micros
	}
	return iv, nil
}

type intervalField struct {
	text  string
	alpha bool
}

// maxIntervalFields is PostgreSQL's MAXDATEFIELDS.
const maxIntervalFields = 25

// ParseInterval parses PostgreSQL interval input with IntervalStyle
// postgres: unit phrases ("1 year 2 mons 3 days", "1.5 hours", "10s"),
// "@" and a trailing "ago", year-month "1-2", times "04:05:06", the SQL
// standard "1 2:03:04", and ISO 8601 ("P1Y2M3DT4H5M6S", "P0001-02-03T04:05:06").
// Fields read right to left as PostgreSQL's DecodeInterval reads them: a
// bare number takes the unit to its right, seconds when there is none, and
// days left of a time or an hour count.
func ParseInterval(text string) (Interval, error) {
	s := trimSpace(text)
	if len(s) > 0 && (s[0] == 'P' || s[0] == 'p') {
		return parseISOInterval(s[1:])
	}
	var fields [maxIntervalFields]intervalField
	n := 0
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case isSpace(c) || c == '@':
			i++
			continue
		case n == maxIntervalFields:
			return Interval{}, ErrDateTimeSyntax
		case isAlpha(c):
			j := i
			for j < len(s) && isAlpha(s[j]) {
				j++
			}
			fields[n] = intervalField{text: s[i:j], alpha: true}
			n++
			i = j
		case isDigit(c) || c == '.' || c == '+' || c == '-':
			j := i + 1
			if c == '+' || c == '-' {
				// "- 1 day": a lone sign applies to the next number.
				for j < len(s) && isSpace(s[j]) {
					j++
				}
				if j == len(s) || !(isDigit(s[j]) || s[j] == '.') {
					return Interval{}, ErrDateTimeSyntax
				}
			}
			for j < len(s) && (isDigit(s[j]) || s[j] == '.' || s[j] == ':' || s[j] == '-') {
				j++
			}
			fields[n] = intervalField{text: s[i:j]}
			n++
			i = j
		default:
			return Interval{}, ErrDateTimeSyntax
		}
	}
	var acc intervalAcc
	var mask uint16
	typ := unitNone
	pendingUnit := false
	negate := false
	for i := n - 1; i >= 0; i-- {
		f := fields[i]
		if f.alpha {
			if pendingUnit {
				return Interval{}, ErrDateTimeSyntax
			}
			if equalFoldASCII(f.text, "ago") {
				if i != n-1 {
					return Interval{}, ErrDateTimeSyntax
				}
				negate, typ = true, unitAgo
				continue
			}
			u := intervalUnitOf(f.text)
			if u == unitNone {
				return Interval{}, ErrDateTimeSyntax
			}
			typ, pendingUnit = u, true
			continue
		}
		pendingUnit = false
		num, neg := f.text, false
		if num[0] == '+' || num[0] == '-' {
			neg = num[0] == '-'
			num = trimSpace(num[1:])
		}
		switch {
		case indexByte(num, ':', ':') >= 0:
			if mask&maskTime != 0 {
				return Interval{}, ErrDateTimeSyntax
			}
			us, err := parseIntervalTime(num)
			if err != nil {
				return Interval{}, err
			}
			if neg {
				us = -us
			}
			acc.addMicros(us, 0, 1)
			mask |= maskTime
			typ = unitDay
		case indexByte(num, '-', '-') >= 0:
			dash := indexByte(num, '-', '-')
			y, m := num[:dash], num[dash+1:]
			if !allDigits(y) || !allDigits(m) || len(y) > 9 || len(m) > 9 || mask&(maskYear|maskMonth) != 0 {
				return Interval{}, ErrDateTimeSyntax
			}
			months := int64(atoi(y))*monsPerYear + int64(atoi(m))
			if neg {
				months = -months
			}
			acc.addUnit(unitMonth, months, 0)
			mask |= maskYear | maskMonth
			typ = unitDay
		default:
			if typ == unitAgo {
				return Interval{}, ErrDateTimeSyntax
			}
			if typ == unitNone {
				typ = unitSecond
			}
			val, frac, err := parseIntervalNumber(num)
			if err != nil {
				return Interval{}, err
			}
			if neg {
				val, frac = -val, -frac
			}
			m := unitMasks[typ]
			if mask&m != 0 {
				return Interval{}, ErrDateTimeSyntax
			}
			mask |= m
			acc.addUnit(typ, val, frac)
			if typ == unitHour {
				typ = unitDay
			}
		}
	}
	if pendingUnit || mask == 0 {
		return Interval{}, ErrDateTimeSyntax
	}
	return acc.result(negate)
}

var intervalPow10 = [...]float64{
	1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
}

// parseIntervalNumber splits "123.456" into its integer part and fraction.
func parseIntervalNumber(s string) (int64, float64, error) {
	n := len(s)
	if n == 0 {
		return 0, 0, ErrDateTimeSyntax
	}
	var val int64
	i := 0
	for i < n {
		c := s[i]
		d := c - '0'
		if d > 9 {
			break
		}
		if val > (math.MaxInt64-9)/10 {
			return 0, 0, ErrIntervalRange
		}
		val = val*10 + int64(d)
		i++
	}
	if i == n {
		return val, 0, nil
	}
	if s[i] != '.' {
		return 0, 0, ErrDateTimeSyntax
	}
	ipLen := i
	i++
	fpStart := i
	if ipLen == 0 && fpStart == n {
		return 0, 0, ErrDateTimeSyntax
	}
	if fpLen := n - fpStart; fpLen <= 15 {
		var fi uint64
		for ; i < n; i++ {
			d := s[i] - '0'
			if d > 9 {
				return 0, 0, ErrDateTimeSyntax
			}
			fi = fi*10 + uint64(d)
		}
		if fpLen == 0 {
			return val, 0, nil
		}
		// Both fi < 10^15 and 10^fpLen <= 10^15 are exact in float64, so
		// IEEE-754 division is bit-exact against strconv.ParseFloat.
		return val, float64(fi) / intervalPow10[fpLen], nil
	}
	fp := s[fpStart:]
	if !allDigits(fp) {
		return 0, 0, ErrDateTimeSyntax
	}
	f, err := strconv.ParseFloat("0."+fp, 64)
	if err != nil {
		return 0, 0, ErrDateTimeSyntax
	}
	return val, f, nil
}

// parseIntervalTime parses H:M[:S[.f]] with unbounded hours, or M:S.f when
// two fields end in a fraction, as PostgreSQL's DecodeTime does.
func parseIntervalTime(s string) (int64, error) {
	var parts [3]string
	n, start := 0, 0
	for i := 0; i <= len(s); i++ {
		if i < len(s) && s[i] != ':' {
			continue
		}
		if n == 3 {
			return 0, ErrDateTimeSyntax
		}
		parts[n] = s[start:i]
		n++
		start = i + 1
	}
	if n < 2 {
		return 0, ErrDateTimeSyntax
	}
	if n == 2 && indexByte(parts[1], '.', '.') >= 0 {
		parts[0], parts[1], parts[2] = "0", parts[0], parts[1]
		n = 3
	}
	if !allDigits(parts[0]) || !allDigits(parts[1]) || len(parts[0]) > 9 {
		return 0, ErrDateTimeSyntax
	}
	h, m := int64(atoi(parts[0])), int64(atoi(parts[1]))
	var sec int64
	var frac float64
	if n == 3 {
		v, f, err := parseIntervalNumber(parts[2])
		if err != nil {
			return 0, err
		}
		sec, frac = v, f
	}
	if m > 59 || sec > 60 {
		return 0, ErrDateTimeField
	}
	return h*usPerHour + m*usPerMinute + sec*usPerSec + int64(math.RoundToEven(frac*usPerSec)), nil
}

// parseISOInterval parses the text after "P": designators
// ([nY][nM][nW][nD][T[nH][nM][nS]], signed and fractional numbers allowed)
// or the alternative format YYYY-MM-DDTHH:MM:SS.
func parseISOInterval(s string) (Interval, error) {
	if s == "" {
		return Interval{}, ErrDateTimeSyntax
	}
	var acc intervalAcc
	datePart := true
	for len(s) > 0 {
		if s[0] == 'T' || s[0] == 't' {
			if !datePart {
				return Interval{}, ErrDateTimeSyntax
			}
			datePart = false
			s = s[1:]
			continue
		}
		j := 0
		if s[0] == '+' || s[0] == '-' {
			j = 1
		}
		for j < len(s) && (isDigit(s[j]) || s[j] == '.') {
			j++
		}
		numText := s[:j]
		if numText == "" || numText == "+" || numText == "-" {
			return Interval{}, ErrDateTimeSyntax
		}
		val, frac, err := parseSignedIntervalNumber(numText)
		if err != nil {
			return Interval{}, err
		}
		s = s[j:]
		unit := byte(0)
		if len(s) > 0 {
			unit = s[0] | 0x20
		}
		if datePart {
			switch unit {
			case 'y':
				acc.addUnit(unitYear, val, frac)
			case 'm':
				acc.addUnit(unitMonth, val, frac)
			case 'w':
				acc.addUnit(unitWeek, val, frac)
			case 'd':
				acc.addUnit(unitDay, val, frac)
			case '-', 0, 't':
				// Alternative format: YYYY[-MM[-DD]].
				acc.addUnit(unitYear, val, frac)
				if unit == '-' {
					s = s[1:]
					if s, err = isoAltField(s, &acc, unitMonth, '-'); err != nil {
						return Interval{}, err
					}
					if len(s) > 0 && s[0] == '-' {
						s = s[1:]
						if s, err = isoAltField(s, &acc, unitDay, 0); err != nil {
							return Interval{}, err
						}
					}
				}
				continue
			default:
				return Interval{}, ErrDateTimeSyntax
			}
		} else {
			switch unit {
			case 'h':
				acc.addUnit(unitHour, val, frac)
			case 'm':
				acc.addUnit(unitMinute, val, frac)
			case 's':
				acc.addUnit(unitSecond, val, frac)
			case ':', 0:
				// Alternative format: HH[:MM[:SS]].
				acc.addUnit(unitHour, val, frac)
				if unit == ':' {
					s = s[1:]
					if s, err = isoAltField(s, &acc, unitMinute, ':'); err != nil {
						return Interval{}, err
					}
					if len(s) > 0 && s[0] == ':' {
						s = s[1:]
						if s, err = isoAltField(s, &acc, unitSecond, 0); err != nil {
							return Interval{}, err
						}
					}
				}
				continue
			default:
				return Interval{}, ErrDateTimeSyntax
			}
		}
		s = s[1:]
	}
	return acc.result(false)
}

func isoAltField(s string, acc *intervalAcc, u intervalUnit, next byte) (string, error) {
	j := 0
	for j < len(s) && (isDigit(s[j]) || s[j] == '.') {
		j++
	}
	val, frac, err := parseIntervalNumber(s[:j])
	if err != nil {
		return "", err
	}
	acc.addUnit(u, val, frac)
	s = s[j:]
	dateUnit := u == unitMonth || u == unitDay
	if len(s) > 0 && s[0] != next && !(dateUnit && (s[0] == 'T' || s[0] == 't')) {
		return "", ErrDateTimeSyntax
	}
	return s, nil
}

func parseSignedIntervalNumber(s string) (int64, float64, error) {
	neg := s[0] == '-'
	if s[0] == '+' || s[0] == '-' {
		s = s[1:]
	}
	val, frac, err := parseIntervalNumber(s)
	if neg {
		val, frac = -val, -frac
	}
	return val, frac, err
}

func intervalUnitOf(w string) intervalUnit {
	switch len(w) {
	case 1:
		switch w[0] | 0x20 {
		case 's':
			return unitSecond
		case 'm':
			return unitMinute
		case 'h':
			return unitHour
		case 'd':
			return unitDay
		case 'w':
			return unitWeek
		case 'y':
			return unitYear
		case 'c':
			return unitCentury
		}
		return unitNone
	case 2:
		switch w[0] | 0x20 {
		case 'u':
			if (w[1] | 0x20) == 's' {
				return unitMicrosecond
			}
		case 'm':
			if (w[1] | 0x20) == 's' {
				return unitMillisecond
			}
		case 'h':
			if (w[1] | 0x20) == 'r' {
				return unitHour
			}
		case 'y':
			if (w[1] | 0x20) == 'r' {
				return unitYear
			}
		}
		return unitNone
	case 3:
		switch {
		case equalFoldASCII(w, "day"):
			return unitDay
		case equalFoldASCII(w, "mon"):
			return unitMonth
		case equalFoldASCII(w, "sec"):
			return unitSecond
		case equalFoldASCII(w, "min"):
			return unitMinute
		case equalFoldASCII(w, "hrs"):
			return unitHour
		case equalFoldASCII(w, "yrs"):
			return unitYear
		case equalFoldASCII(w, "dec"):
			return unitDecade
		case equalFoldASCII(w, "mil"):
			return unitMillennium
		}
		return unitNone
	case 4:
		switch {
		case equalFoldASCII(w, "days"):
			return unitDay
		case equalFoldASCII(w, "mons"):
			return unitMonth
		case equalFoldASCII(w, "year"):
			return unitYear
		case equalFoldASCII(w, "hour"):
			return unitHour
		case equalFoldASCII(w, "week"):
			return unitWeek
		case equalFoldASCII(w, "mins"):
			return unitMinute
		case equalFoldASCII(w, "secs"):
			return unitSecond
		case equalFoldASCII(w, "usec"):
			return unitMicrosecond
		case equalFoldASCII(w, "msec"):
			return unitMillisecond
		case equalFoldASCII(w, "decs"):
			return unitDecade
		case equalFoldASCII(w, "cent"):
			return unitCentury
		case equalFoldASCII(w, "mils"):
			return unitMillennium
		}
		return unitNone
	case 5:
		switch {
		case equalFoldASCII(w, "years"):
			return unitYear
		case equalFoldASCII(w, "hours"):
			return unitHour
		case equalFoldASCII(w, "month"):
			return unitMonth
		case equalFoldASCII(w, "weeks"):
			return unitWeek
		case equalFoldASCII(w, "usecs"):
			return unitMicrosecond
		case equalFoldASCII(w, "msecs"):
			return unitMillisecond
		}
		return unitNone
	case 6:
		switch {
		case equalFoldASCII(w, "months"):
			return unitMonth
		case equalFoldASCII(w, "minute"):
			return unitMinute
		case equalFoldASCII(w, "second"):
			return unitSecond
		case equalFoldASCII(w, "decade"):
			return unitDecade
		}
		return unitNone
	case 7:
		switch {
		case equalFoldASCII(w, "minutes"):
			return unitMinute
		case equalFoldASCII(w, "seconds"):
			return unitSecond
		case equalFoldASCII(w, "decades"):
			return unitDecade
		case equalFoldASCII(w, "century"):
			return unitCentury
		}
		return unitNone
	}
	for _, e := range intervalUnitWords {
		if len(w) == len(e.word) && equalFoldASCII(w, e.word) {
			return e.unit
		}
	}
	return unitNone
}

// intervalUnitWords is PostgreSQL's deltatktbl.
var intervalUnitWords = [...]struct {
	word string
	unit intervalUnit
}{
	{"us", unitMicrosecond}, {"usec", unitMicrosecond}, {"usecs", unitMicrosecond},
	{"useconds", unitMicrosecond}, {"microsecon", unitMicrosecond},
	{"microsecond", unitMicrosecond}, {"microseconds", unitMicrosecond},
	{"ms", unitMillisecond}, {"msec", unitMillisecond}, {"msecs", unitMillisecond},
	{"mseconds", unitMillisecond}, {"millisecon", unitMillisecond},
	{"millisecond", unitMillisecond}, {"milliseconds", unitMillisecond},
	{"sec", unitSecond}, {"secs", unitSecond}, {"second", unitSecond}, {"seconds", unitSecond},
	{"min", unitMinute}, {"mins", unitMinute}, {"minute", unitMinute}, {"minutes", unitMinute},
	{"hr", unitHour}, {"hrs", unitHour}, {"hour", unitHour}, {"hours", unitHour},
	{"day", unitDay}, {"days", unitDay},
	{"week", unitWeek}, {"weeks", unitWeek},
	{"mon", unitMonth}, {"mons", unitMonth}, {"month", unitMonth}, {"months", unitMonth},
	{"yr", unitYear}, {"yrs", unitYear}, {"year", unitYear}, {"years", unitYear},
	{"dec", unitDecade}, {"decs", unitDecade}, {"decade", unitDecade}, {"decades", unitDecade},
	{"cent", unitCentury}, {"century", unitCentury}, {"centuries", unitCentury},
	{"mil", unitMillennium}, {"mils", unitMillennium}, {"millennium", unitMillennium},
	{"millennia", unitMillennium},
}

// AppendInterval appends iv in PostgreSQL's IntervalStyle postgres output:
// "1 year 2 mons 3 days 04:05:06.5", "-1 days +02:00:00", "00:00:00".
func AppendInterval(dst []byte, iv Interval) []byte {
	years, mons := iv.Months/monsPerYear, iv.Months%monsPerYear
	isZero, isBefore := true, false
	part := func(v int64, unit string) {
		if v == 0 {
			return
		}
		if !isZero {
			dst = append(dst, ' ')
		}
		if isBefore && v > 0 {
			dst = append(dst, '+')
		}
		dst = strconv.AppendInt(dst, v, 10)
		dst = append(dst, ' ')
		dst = append(dst, unit...)
		if v != 1 {
			dst = append(dst, 's')
		}
		isBefore, isZero = v < 0, false
	}
	part(int64(years), "year")
	part(int64(mons), "mon")
	part(int64(iv.Days), "day")
	if isZero || iv.Micros != 0 {
		us := iv.Micros
		minus := us < 0
		var mag uint64
		if minus {
			mag = uint64(-(us + 1)) + 1
		} else {
			mag = uint64(us)
		}
		if !isZero {
			dst = append(dst, ' ')
		}
		if minus {
			dst = append(dst, '-')
		} else if isBefore {
			dst = append(dst, '+')
		}
		hours := mag / usPerHour
		if hours < 10 {
			dst = append(dst, '0')
		}
		dst = strconv.AppendUint(dst, hours, 10)
		dst = append(dst, ':')
		dst = append2(dst, int(mag/usPerMinute%60))
		dst = append(dst, ':')
		dst = append2(dst, int(mag/usPerSec%60))
		dst = AppendFraction(dst, int64(mag%usPerSec))
	}
	return dst
}

func mulOverflow(a, b int64) (bool, int64) {
	if a == 0 || b == 0 {
		return false, 0
	}
	c := a * b
	if c/b != a || (a == -1 && b == math.MinInt64) || (b == -1 && a == math.MinInt64) {
		return true, 0
	}
	return false, c
}

func addOverflow(a, b int64, bad *bool) int64 {
	c := a + b
	if (c > a) != (b > 0) {
		*bad = true
	}
	return c
}
