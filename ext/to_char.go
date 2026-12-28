package ext

// ParsedDateTime holds calendar, wall-clock, and timezone components parsed
// from an ISO-8601 date or timestamp string with 0 B/op, 0 allocs/op.
type ParsedDateTime struct {
	Year      int
	Month     int // 1..12
	Day       int // 1..31
	Hour      int // 0..23
	Minute    int // 0..59
	Second    int // 0..59
	Microsec  int // 0..999999
	Weekday   int // 0=Sunday .. 6=Saturday
	HasTZ     bool
	TZOffsetS int // signed offset seconds from UTC when HasTZ
	TZIsUTC   bool
}

var (
	monthsTitlePadded = [13]string{
		"",
		"January  ", "February ", "March    ", "April    ",
		"May      ", "June     ", "July     ", "August   ",
		"September", "October  ", "November ", "December ",
	}
	monthsTitle = [13]string{
		"",
		"January", "February", "March", "April",
		"May", "June", "July", "August",
		"September", "October", "November", "December",
	}
	monthsUpperPadded = [13]string{
		"",
		"JANUARY  ", "FEBRUARY ", "MARCH    ", "APRIL    ",
		"MAY      ", "JUNE     ", "JULY     ", "AUGUST   ",
		"SEPTEMBER", "OCTOBER  ", "NOVEMBER ", "DECEMBER ",
	}
	monthsUpper = [13]string{
		"",
		"JANUARY", "FEBRUARY", "MARCH", "APRIL",
		"MAY", "JUNE", "JULY", "AUGUST",
		"SEPTEMBER", "OCTOBER", "NOVEMBER", "DECEMBER",
	}
	monthsLowerPadded = [13]string{
		"",
		"january  ", "february ", "march    ", "april    ",
		"may      ", "june     ", "july     ", "august   ",
		"september", "october  ", "november ", "december ",
	}
	monthsLower = [13]string{
		"",
		"january", "february", "march", "april",
		"may", "june", "july", "august",
		"september", "october", "november", "december",
	}
	monTitle = [13]string{"", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"}
	monUpper = [13]string{"", "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"}
	monLower = [13]string{"", "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"}

	daysTitlePadded = [7]string{
		"Sunday   ", "Monday   ", "Tuesday  ", "Wednesday", "Thursday ", "Friday   ", "Saturday ",
	}
	daysTitle = [7]string{
		"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday",
	}
	daysUpperPadded = [7]string{
		"SUNDAY   ", "MONDAY   ", "TUESDAY  ", "WEDNESDAY", "THURSDAY ", "FRIDAY   ", "SATURDAY ",
	}
	daysUpper = [7]string{
		"SUNDAY", "MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY",
	}
	daysLowerPadded = [7]string{
		"sunday   ", "monday   ", "tuesday  ", "wednesday", "thursday ", "friday   ", "saturday ",
	}
	daysLower = [7]string{
		"sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday",
	}
	dyTitle = [7]string{"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"}
	dyUpper = [7]string{"SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"}
	dyLower = [7]string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}
)

// ParseDateTime parses an ISO-8601 date or timestamp
// (`YYYY-MM-DD`, `YYYY-MM-DD[T ]HH:MM:SS[.frac][Z|±HH[:MM]]`) with 0 B/op, 0 allocs/op.
func ParseDateTime(b []byte) (ParsedDateTime, error) {
	b = trimASCIISpace(b)
	if len(b) < 10 || b[4] != '-' || b[7] != '-' {
		return ParsedDateTime{}, errInvalidText("invalid input syntax for type timestamp/date")
	}
	y, okY := parse4Digits(b[0:4])
	m, okM := parse2Digits(b[5:7])
	d, okD := parse2Digits(b[8:10])
	if !okY || !okM || !okD || m < 1 || m > 12 || d < 1 || d > daysInMonth(y, m) {
		return ParsedDateTime{}, errInvalidText("date/timestamp value out of range")
	}
	days := civilToDays(y, m, d)
	// 1970-01-01 was Thursday (4).
	wd := int((int64(days) + 4) % 7)
	if wd < 0 {
		wd += 7
	}
	dt := ParsedDateTime{
		Year:    y,
		Month:   m,
		Day:     d,
		Weekday: wd,
	}
	if len(b) == 10 {
		return dt, nil
	}
	if b[10] != 'T' && b[10] != 't' && b[10] != ' ' {
		return ParsedDateTime{}, errInvalidText("invalid date/time separator in timestamp")
	}
	pos := 11
	if len(b) < pos+8 || b[pos+2] != ':' || b[pos+5] != ':' {
		return ParsedDateTime{}, errInvalidText("invalid time component in timestamp")
	}
	hr, okH := parse2Digits(b[pos : pos+2])
	mi, okMi := parse2Digits(b[pos+3 : pos+5])
	sec, okS := parse2Digits(b[pos+6 : pos+8])
	if !okH || !okMi || !okS || hr > 23 || mi > 59 || sec > 59 {
		return ParsedDateTime{}, errInvalidText("time value out of range in timestamp")
	}
	dt.Hour, dt.Minute, dt.Second = hr, mi, sec
	pos += 8

	// Optional fractional seconds (.1 to .9 digits).
	if pos < len(b) && b[pos] == '.' {
		pos++
		fracStart := pos
		us := 0
		digits := 0
		for pos < len(b) && b[pos] >= '0' && b[pos] <= '9' {
			if digits < 6 {
				us = us*10 + int(b[pos]-'0')
			}
			digits++
			pos++
		}
		if pos == fracStart {
			return ParsedDateTime{}, errInvalidText("expected fractional digits after '.' in timestamp")
		}
		for digits < 6 {
			us *= 10
			digits++
		}
		dt.Microsec = us
	}

	// Optional timezone suffix: Z / z / +HH / +HHMM / +HH:MM / -HH / -HHMM / -HH:MM.
	if pos < len(b) {
		switch b[pos] {
		case 'Z', 'z':
			pos++
			dt.HasTZ = true
			dt.TZIsUTC = true
		case '+', '-':
			sign := 1
			if b[pos] == '-' {
				sign = -1
			}
			pos++
			if pos+2 > len(b) {
				return ParsedDateTime{}, errInvalidText("invalid timezone offset in timestamp")
			}
			tzH, ok1 := parse2Digits(b[pos : pos+2])
			if !ok1 || tzH > 23 {
				return ParsedDateTime{}, errInvalidText("timezone hour out of range")
			}
			pos += 2
			tzM := 0
			if pos < len(b) {
				if b[pos] == ':' {
					pos++
				}
				if pos+2 > len(b) {
					return ParsedDateTime{}, errInvalidText("invalid timezone minute in timestamp")
				}
				var ok2 bool
				tzM, ok2 = parse2Digits(b[pos : pos+2])
				if !ok2 || tzM > 59 {
					return ParsedDateTime{}, errInvalidText("timezone minute out of range")
				}
				pos += 2
			}
			dt.HasTZ = true
			dt.TZOffsetS = sign * (tzH*3600 + tzM*60)
			dt.TZIsUTC = dt.TZOffsetS == 0
		default:
			return ParsedDateTime{}, errInvalidText("unexpected trailing characters in timestamp")
		}
	}
	if pos != len(b) {
		return ParsedDateTime{}, errInvalidText("unexpected trailing characters in timestamp")
	}
	return dt, nil
}

func hasPrefixBytes(s []byte, p string) bool {
	if len(s) < len(p) {
		return false
	}
	for i := 0; i < len(p); i++ {
		if s[i] != p[i] {
			return false
		}
	}
	return true
}

func hasPrefixFoldASCII(s []byte, upper string) bool {
	if len(s) < len(upper) {
		return false
	}
	for i := 0; i < len(upper); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != upper[i] {
			return false
		}
	}
	return true
}

func appendTwoDigits(dst []byte, v int, fm bool) []byte {
	if fm && v < 10 {
		return append(dst, byte('0'+v))
	}
	return append(dst, byte('0'+v/10), byte('0'+v%10))
}

func appendFourDigits(dst []byte, v int) []byte {
	if v < 0 {
		v = 0
	}
	return append(dst,
		byte('0'+(v/1000)%10),
		byte('0'+(v/100)%10),
		byte('0'+(v/10)%10),
		byte('0'+v%10),
	)
}

func appendThreeDigits(dst []byte, v int) []byte {
	return append(dst,
		byte('0'+(v/100)%10),
		byte('0'+(v/10)%10),
		byte('0'+v%10),
	)
}

// AppendToChar formats an ISO-8601 date or timestamp input according to a
// PostgreSQL to_char template directly into dst with 0 B/op, 0 allocs/op.
//
// Supported tokens: YYYY, YY, MM, DD, HH24, HH12, HH, MI, SS, MS, US,
// Month/MONTH/month, Mon/MON/mon, Day/DAY/day, Dy/DY/dy, AM/PM/am/pm, TZ/tz,
// FM/fm fill-mode prefix, and double-quoted literal spans "...".
func AppendToChar(dst, input, format []byte) ([]byte, error) {
	dt, err := ParseDateTime(input)
	if err != nil {
		return dst, err
	}
	return AppendToCharParsed(dst, dt, format), nil
}

// AppendToCharParsed formats an already-parsed ParsedDateTime directly into dst
// with 0 B/op, 0 allocs/op.
func AppendToCharParsed(dst []byte, dt ParsedDateTime, format []byte) []byte {
	n := len(format)
	for i := 0; i < n; {
		// Double-quoted literal text emitted verbatim.
		if format[i] == '"' {
			i++
			for i < n {
				if format[i] == '\\' && i+1 < n {
					i++
					dst = append(dst, format[i])
					i++
					continue
				}
				if format[i] == '"' {
					i++
					break
				}
				dst = append(dst, format[i])
				i++
			}
			continue
		}

		// Optional FM / fm fill-mode prefix (suppresses padding for the next token).
		fm := false
		if hasPrefixFoldASCII(format[i:], "FM") {
			fm = true
			i += 2
			if i >= n {
				break
			}
		}

		rem := format[i:]
		switch {
		case hasPrefixFoldASCII(rem, "YYYY"):
			dst = appendFourDigits(dst, dt.Year)
			i += 4
		case hasPrefixFoldASCII(rem, "HH24"):
			dst = appendTwoDigits(dst, dt.Hour, fm)
			i += 4
		case hasPrefixFoldASCII(rem, "HH12"):
			h := dt.Hour % 12
			if h == 0 {
				h = 12
			}
			dst = appendTwoDigits(dst, h, fm)
			i += 4
		case hasPrefixBytes(rem, "MONTH"):
			if fm {
				dst = append(dst, monthsUpper[dt.Month]...)
			} else {
				dst = append(dst, monthsUpperPadded[dt.Month]...)
			}
			i += 5
		case hasPrefixBytes(rem, "Month"):
			if fm {
				dst = append(dst, monthsTitle[dt.Month]...)
			} else {
				dst = append(dst, monthsTitlePadded[dt.Month]...)
			}
			i += 5
		case hasPrefixBytes(rem, "month"):
			if fm {
				dst = append(dst, monthsLower[dt.Month]...)
			} else {
				dst = append(dst, monthsLowerPadded[dt.Month]...)
			}
			i += 5
		case hasPrefixBytes(rem, "MON"):
			dst = append(dst, monUpper[dt.Month]...)
			i += 3
		case hasPrefixBytes(rem, "Mon"):
			dst = append(dst, monTitle[dt.Month]...)
			i += 3
		case hasPrefixBytes(rem, "mon"):
			dst = append(dst, monLower[dt.Month]...)
			i += 3
		case hasPrefixBytes(rem, "DAY"):
			if fm {
				dst = append(dst, daysUpper[dt.Weekday]...)
			} else {
				dst = append(dst, daysUpperPadded[dt.Weekday]...)
			}
			i += 3
		case hasPrefixBytes(rem, "Day"):
			if fm {
				dst = append(dst, daysTitle[dt.Weekday]...)
			} else {
				dst = append(dst, daysTitlePadded[dt.Weekday]...)
			}
			i += 3
		case hasPrefixBytes(rem, "day"):
			if fm {
				dst = append(dst, daysLower[dt.Weekday]...)
			} else {
				dst = append(dst, daysLowerPadded[dt.Weekday]...)
			}
			i += 3
		case hasPrefixBytes(rem, "DY"):
			dst = append(dst, dyUpper[dt.Weekday]...)
			i += 2
		case hasPrefixBytes(rem, "Dy"):
			dst = append(dst, dyTitle[dt.Weekday]...)
			i += 2
		case hasPrefixBytes(rem, "dy"):
			dst = append(dst, dyLower[dt.Weekday]...)
			i += 2
		case hasPrefixFoldASCII(rem, "YY"):
			dst = appendTwoDigits(dst, dt.Year%100, fm)
			i += 2
		case hasPrefixFoldASCII(rem, "MM"):
			dst = appendTwoDigits(dst, dt.Month, fm)
			i += 2
		case hasPrefixFoldASCII(rem, "DD"):
			dst = appendTwoDigits(dst, dt.Day, fm)
			i += 2
		case hasPrefixFoldASCII(rem, "HH"):
			h := dt.Hour % 12
			if h == 0 {
				h = 12
			}
			dst = appendTwoDigits(dst, h, fm)
			i += 2
		case hasPrefixFoldASCII(rem, "MI"):
			dst = appendTwoDigits(dst, dt.Minute, fm)
			i += 2
		case hasPrefixFoldASCII(rem, "SS"):
			dst = appendTwoDigits(dst, dt.Second, fm)
			i += 2
		case hasPrefixFoldASCII(rem, "MS"):
			dst = appendThreeDigits(dst, dt.Microsec/1000)
			i += 2
		case hasPrefixFoldASCII(rem, "US"):
			dst = appendThreeDigits(dst, dt.Microsec/1000)
			dst = appendThreeDigits(dst, dt.Microsec%1000)
			i += 2
		case hasPrefixBytes(rem, "AM"), hasPrefixBytes(rem, "PM"):
			if dt.Hour < 12 {
				dst = append(dst, 'A', 'M')
			} else {
				dst = append(dst, 'P', 'M')
			}
			i += 2
		case hasPrefixBytes(rem, "am"), hasPrefixBytes(rem, "pm"):
			if dt.Hour < 12 {
				dst = append(dst, 'a', 'm')
			} else {
				dst = append(dst, 'p', 'm')
			}
			i += 2
		case hasPrefixBytes(rem, "TZ"):
			dst = appendTZToken(dst, dt, false)
			i += 2
		case hasPrefixBytes(rem, "tz"):
			dst = appendTZToken(dst, dt, true)
			i += 2
		default:
			dst = append(dst, format[i])
			i++
		}
	}
	return dst
}

func appendTZToken(dst []byte, dt ParsedDateTime, lower bool) []byte {
	if !dt.HasTZ {
		return dst
	}
	if dt.TZIsUTC {
		if lower {
			return append(dst, "utc"...)
		}
		return append(dst, "UTC"...)
	}
	off := dt.TZOffsetS
	sign := byte('+')
	if off < 0 {
		sign = '-'
		off = -off
	}
	h := off / 3600
	m := (off % 3600) / 60
	return append(dst, sign, byte('0'+h/10), byte('0'+h%10), ':', byte('0'+m/10), byte('0'+m%10))
}

func evalToChar(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 || args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("to_char expects (date/timestamp text, format text)")
	}
	out, err := AppendToChar(dst, args[0].Bytes, args[1].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	return out, KindText, false, nil
}

func evalBatchToChar(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 2 {
		return errInvalidArg("batch to_char expects 2 text columns")
	}
	dtCol, fmtCol := &inputs[0], &inputs[1]
	est := rows * 16
	if fmtCol.Broadcast && rows > 0 {
		est = rows * (len(fmtCol.BytesAt(0)) + 8)
	}
	out.ResetBytes(KindText, rows, est)
	for i := 0; i < rows; i++ {
		if dtCol.IsNull(i) || fmtCol.IsNull(i) {
			out.Nulls[i] = true
			out.Offsets[i+1] = int32(len(out.Bytes))
			continue
		}
		var err error
		out.Bytes, err = AppendToChar(out.Bytes, dtCol.BytesAt(i), fmtCol.BytesAt(i))
		if err != nil {
			return err
		}
		out.Offsets[i+1] = int32(len(out.Bytes))
	}
	return nil
}

func registerToChar() {
	defaultRegistry.MustRegister(&Extension{
		Name:        "pg_compat_format",
		Version:     "1.0",
		Comment:     "PostgreSQL compatible date/timestamp formatting (to_char)",
		Schema:      "public",
		Relocatable: true,
		ScalarFuncs: []ScalarFuncDef{
			{
				Name:       "to_char",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalToChar),
			},
		},
		BatchFuncs: []BatchFuncDef{
			{
				Name:       "to_char",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindText,
				Func:       BatchFuncFunc(evalBatchToChar),
			},
		},
	})
}
