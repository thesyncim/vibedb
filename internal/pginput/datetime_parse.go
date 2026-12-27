package pginput

import "github.com/thesyncim/vibedb/internal/textscan"

// decodeDateTime splits text into fields and assigns each the way
// PostgreSQL's ParseDateTime/DecodeDateTime do for the date and time types.
// preferTime selects how an undelimited 4- or 6-digit number reads: HHMM[SS]
// for the time types, YYMMDD for date.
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
		case textscan.IsDigit(c):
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
				if err := dt.setClock(h, m, sec, 0); err != nil {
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
		case textscan.IsAlpha(c):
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
	for len(s) > 0 && (textscan.IsSpace(s[0]) || s[0] == ',') {
		s = s[1:]
	}
	i := 0
	for i < len(s) && !textscan.IsSpace(s[i]) && s[i] != ',' {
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
	for end < len(s) && (textscan.IsDigit(s[end]) || s[end] == ':' || s[end] == '.') {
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
		for j < len(s) && textscan.IsDigit(s[j]) {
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
			for i < len(s) && textscan.IsDigit(s[i]) {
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
	return dt.setClock(nums[0], nums[1], nums[2], frac)
}

func (dt *dateTime) setClock(h, m, s int, frac int64) error {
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
			for j < len(s) && textscan.IsDigit(s[j]) {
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
		if equalFoldASCII(s, "may") {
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

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !textscan.IsDigit(s[i]) {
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
