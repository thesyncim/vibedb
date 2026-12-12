package ext

// DateRange represents a PostgreSQL canonical discrete DATERANGE in half-open
// form [Lower, Upper), where Lower and Upper are signed days since 1970-01-01.
// Value type with zero pointers: all parsing, canonicalization, predicates, and
// formatting execute with 0 B/op, 0 allocs/op.
type DateRange struct {
	Lower    int32 // inclusive lower bound (valid when !Empty && !LowerInf)
	Upper    int32 // exclusive upper bound (valid when !Empty && !UpperInf)
	Empty    bool
	LowerInf bool
	UpperInf bool
}

// isLeapYear reports whether Gregorian year y is a leap year.
func isLeapYear(y int) bool {
	return (y%4 == 0 && y%100 != 0) || y%400 == 0
}

// daysInMonth returns the exact number of days in month m (1..12) of year y.
func daysInMonth(y, m int) int {
	switch m {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if isLeapYear(y) {
			return 29
		}
		return 28
	default:
		return 0
	}
}

// civilToDays converts a Gregorian date (year, month 1..12, day 1..31) to
// signed days since 1970-01-01 using Howard Hinnant's exact O(1) algorithm.
func civilToDays(y, m, d int) int32 {
	if m <= 2 {
		y--
	}
	era := y / 400
	if y < 0 && y%400 != 0 {
		era--
	}
	yoe := y - era*400 // [0, 399]
	mp := m - 3
	if m <= 2 {
		mp = m + 9
	}
	doy := (153*mp+2)/5 + d - 1                // [0, 365]
	doe := yoe*365 + yoe/4 - yoe/100 + doy     // [0, 146096]
	return int32(era*146097 + doe - 719468)
}

// daysToCivil converts signed days since 1970-01-01 back to Gregorian (y, m, d).
func daysToCivil(z int32) (y, m, d int) {
	zz := int64(z) + 719468
	era := zz / 146097
	if zz < 0 && zz%146097 != 0 {
		era--
	}
	doe := zz - era*146097                                     // [0, 146096]
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365     // [0, 399]
	yr := yoe + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)                   // [0, 365]
	mp := (5*doy + 2) / 153                                    // [0, 11]
	day := doy - (153*mp+2)/5 + 1                              // [1, 31]
	mon := mp + 3
	if mp >= 10 {
		mon = mp - 9
	}
	if mon <= 2 {
		yr++
	}
	return int(yr), int(mon), int(day)
}

func trimASCIISpace(b []byte) []byte {
	for len(b) > 0 && (b[0] == ' ' || b[0] == '\t' || b[0] == '\n' || b[0] == '\r') {
		b = b[1:]
	}
	for len(b) > 0 && (b[len(b)-1] == ' ' || b[len(b)-1] == '\t' || b[len(b)-1] == '\n' || b[len(b)-1] == '\r') {
		b = b[:len(b)-1]
	}
	return b
}

func parse2Digits(b []byte) (int, bool) {
	if len(b) < 2 || b[0] < '0' || b[0] > '9' || b[1] < '0' || b[1] > '9' {
		return 0, false
	}
	return int(b[0]-'0')*10 + int(b[1]-'0'), true
}

func parse4Digits(b []byte) (int, bool) {
	hi, ok1 := parse2Digits(b)
	if !ok1 {
		return 0, false
	}
	lo, ok2 := parse2Digits(b[2:])
	if !ok2 {
		return 0, false
	}
	return hi*100 + lo, true
}

// ParseISODate parses a strict ISO-8601 date YYYY-MM-DD (ignoring surrounding
// ASCII whitespace) into signed days since 1970-01-01 with 0 B/op, 0 allocs/op.
func ParseISODate(b []byte) (int32, error) {
	b = trimASCIISpace(b)
	if len(b) != 10 || b[4] != '-' || b[7] != '-' {
		return 0, errInvalidText("invalid input syntax for type date: expected YYYY-MM-DD")
	}
	y, okY := parse4Digits(b[0:4])
	m, okM := parse2Digits(b[5:7])
	d, okD := parse2Digits(b[8:10])
	if !okY || !okM || !okD || m < 1 || m > 12 || d < 1 || d > daysInMonth(y, m) {
		return 0, errInvalidText("date value out of range or invalid calendar date")
	}
	return civilToDays(y, m, d), nil
}

// AppendISODate appends days formatted as canonical YYYY-MM-DD directly into
// dst with 0 B/op, 0 allocs/op.
func AppendISODate(dst []byte, days int32) []byte {
	y, m, d := daysToCivil(days)
	var buf [10]byte
	if y < 0 {
		y = 0
	}
	buf[0] = byte('0' + (y/1000)%10)
	buf[1] = byte('0' + (y/100)%10)
	buf[2] = byte('0' + (y/10)%10)
	buf[3] = byte('0' + y%10)
	buf[4] = '-'
	buf[5] = byte('0' + m/10)
	buf[6] = byte('0' + m%10)
	buf[7] = '-'
	buf[8] = byte('0' + d/10)
	buf[9] = byte('0' + d%10)
	return append(dst, buf[:]...)
}

// NewDateRange constructs a canonical half-open DateRange from optional lower
// and upper dates and PostgreSQL bound flags ("[]", "[)", "(]", "()").
func NewDateRange(lower int32, lowerInf bool, upper int32, upperInf bool, lowerInc, upperInc bool) (DateRange, error) {
	if !lowerInf && !upperInf && lower > upper {
		return DateRange{}, &Error{
			Code:    SQLStateDataException,
			Message: "range lower bound must be less than or equal to range upper bound",
			Err:     ErrInvalidArgument,
		}
	}
	lo := lower
	hi := upper
	if !lowerInf && !lowerInc {
		lo++
	}
	if !upperInf && upperInc {
		hi++
	}
	if !lowerInf && !upperInf && lo >= hi {
		return DateRange{Empty: true}, nil
	}
	return DateRange{
		Lower:    lo,
		Upper:    hi,
		LowerInf: lowerInf,
		UpperInf: upperInf,
	}, nil
}

// ParseDateRange parses a PostgreSQL DATERANGE literal ("empty",
// "[YYYY-MM-DD,YYYY-MM-DD)", "[YYYY-MM-DD,YYYY-MM-DD]", "[YYYY-MM-DD,)",
// "(,YYYY-MM-DD)", "(,)") and canonicalizes discrete bounds to [lower, upper)
// with 0 B/op, 0 allocs/op.
func ParseDateRange(b []byte) (DateRange, error) {
	b = trimASCIISpace(b)
	if len(b) == 0 {
		return DateRange{}, errInvalidText("malformed range literal: empty input")
	}
	if equalFoldASCIIBytes(b, "empty") {
		return DateRange{Empty: true}, nil
	}
	if len(b) < 3 {
		return DateRange{}, errInvalidText("malformed range literal")
	}
	var lowerInc, upperInc bool
	switch b[0] {
	case '[':
		lowerInc = true
	case '(':
		lowerInc = false
	default:
		return DateRange{}, errInvalidText("malformed range literal: must start with '[' or '('")
	}
	switch b[len(b)-1] {
	case ']':
		upperInc = true
	case ')':
		upperInc = false
	default:
		return DateRange{}, errInvalidText("malformed range literal: must end with ']' or ')'")
	}
	inner := b[1 : len(b)-1]
	comma := -1
	for i := 0; i < len(inner); i++ {
		if inner[i] == ',' {
			if comma >= 0 {
				return DateRange{}, errInvalidText("malformed range literal: multiple commas")
			}
			comma = i
		}
	}
	if comma < 0 {
		return DateRange{}, errInvalidText("malformed range literal: missing comma")
	}

	loRaw := stripOptionalQuotes(trimASCIISpace(inner[:comma]))
	hiRaw := stripOptionalQuotes(trimASCIISpace(inner[comma+1:]))

	var loDay, hiDay int32
	var loInf, hiInf bool
	if len(loRaw) == 0 || equalFoldASCIIBytes(loRaw, "-infinity") {
		loInf = true
	} else {
		d, err := ParseISODate(loRaw)
		if err != nil {
			return DateRange{}, err
		}
		loDay = d
	}
	if len(hiRaw) == 0 || equalFoldASCIIBytes(hiRaw, "infinity") {
		hiInf = true
	} else {
		d, err := ParseISODate(hiRaw)
		if err != nil {
			return DateRange{}, err
		}
		hiDay = d
	}
	return NewDateRange(loDay, loInf, hiDay, hiInf, lowerInc, upperInc)
}

func stripOptionalQuotes(b []byte) []byte {
	if len(b) >= 2 && b[0] == '"' && b[len(b)-1] == '"' {
		return b[1 : len(b)-1]
	}
	return b
}

// AppendCanonical appends r's PostgreSQL canonical text representation
// ("empty", "[YYYY-MM-DD,YYYY-MM-DD)", "[YYYY-MM-DD,)", "(,YYYY-MM-DD)", "(,)")
// directly into dst with 0 B/op, 0 allocs/op.
func (r DateRange) AppendCanonical(dst []byte) []byte {
	if r.Empty {
		return append(dst, "empty"...)
	}
	if r.LowerInf {
		dst = append(dst, '(')
	} else {
		dst = append(dst, '[')
		dst = AppendISODate(dst, r.Lower)
	}
	dst = append(dst, ',')
	if !r.UpperInf {
		dst = AppendISODate(dst, r.Upper)
	}
	return append(dst, ')')
}

// ContainsDate reports whether date day falls within r (r @> day).
func (r DateRange) ContainsDate(day int32) bool {
	if r.Empty {
		return false
	}
	if !r.LowerInf && day < r.Lower {
		return false
	}
	if !r.UpperInf && day >= r.Upper {
		return false
	}
	return true
}

// Overlaps reports whether r and other share at least one date (r && other).
func (r DateRange) Overlaps(other DateRange) bool {
	if r.Empty || other.Empty {
		return false
	}
	if !r.LowerInf && !other.UpperInf && r.Lower >= other.Upper {
		return false
	}
	if !other.LowerInf && !r.UpperInf && other.Lower >= r.Upper {
		return false
	}
	return true
}

// ContainsRange reports whether r completely contains other (r @> other).
// Matches PostgreSQL: every range (including empty) contains the empty range.
func (r DateRange) ContainsRange(other DateRange) bool {
	if other.Empty {
		return true
	}
	if r.Empty {
		return false
	}
	if !r.LowerInf {
		if other.LowerInf || r.Lower > other.Lower {
			return false
		}
	}
	if !r.UpperInf {
		if other.UpperInf || r.Upper < other.Upper {
			return false
		}
	}
	return true
}

func evalDateRangeCtor(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) < 2 || len(args) > 3 {
		return dst, KindNull, false, errInvalidArg("daterange expects 2 or 3 arguments")
	}
	lowerInc, upperInc := true, false // PostgreSQL default: "[)"
	if len(args) == 3 {
		if args[2].IsNull() {
			return dst, KindNull, true, nil
		}
		if args[2].Kind != KindText {
			return dst, KindNull, false, errInvalidArg("daterange bounds argument must be text")
		}
		b := args[2].Bytes
		if len(b) != 2 || (b[0] != '[' && b[0] != '(') || (b[1] != ']' && b[1] != ')') {
			return dst, KindNull, false, errInvalidText("range bounds must be one of '[]', '[)', '(]', '()'")
		}
		lowerInc = b[0] == '['
		upperInc = b[1] == ']'
	}

	var loDay, hiDay int32
	var loInf, hiInf bool
	if args[0].IsNull() {
		loInf = true
	} else {
		if args[0].Kind != KindText {
			return dst, KindNull, false, errInvalidArg("daterange lower bound must be text or NULL")
		}
		d, err := ParseISODate(args[0].Bytes)
		if err != nil {
			return dst, KindNull, false, err
		}
		loDay = d
	}
	if args[1].IsNull() {
		hiInf = true
	} else {
		if args[1].Kind != KindText {
			return dst, KindNull, false, errInvalidArg("daterange upper bound must be text or NULL")
		}
		d, err := ParseISODate(args[1].Bytes)
		if err != nil {
			return dst, KindNull, false, err
		}
		hiDay = d
	}
	r, err := NewDateRange(loDay, loInf, hiDay, hiInf, lowerInc, upperInc)
	if err != nil {
		return dst, KindNull, false, err
	}
	return r.AppendCanonical(dst), KindText, false, nil
}

func evalDateRangeLower(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("lower expects 1 daterange text argument")
	}
	r, err := ParseDateRange(args[0].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	if r.Empty || r.LowerInf {
		return dst, KindNull, true, nil
	}
	return AppendISODate(dst, r.Lower), KindText, false, nil
}

func evalDateRangeUpper(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("upper expects 1 daterange text argument")
	}
	r, err := ParseDateRange(args[0].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	if r.Empty || r.UpperInf {
		return dst, KindNull, true, nil
	}
	return AppendISODate(dst, r.Upper), KindText, false, nil
}

func evalDateRangeLowerInf(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("lower_inf expects 1 daterange text argument")
	}
	r, err := ParseDateRange(args[0].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	return AppendBool(dst, !r.Empty && r.LowerInf), KindBool, false, nil
}

func evalDateRangeUpperInf(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("upper_inf expects 1 daterange text argument")
	}
	r, err := ParseDateRange(args[0].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	return AppendBool(dst, !r.Empty && r.UpperInf), KindBool, false, nil
}

func evalDateRangeIsEmpty(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("isempty expects 1 daterange text argument")
	}
	r, err := ParseDateRange(args[0].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	return AppendBool(dst, r.Empty), KindBool, false, nil
}

func evalDateRangeContainsDate(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 || args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("daterange_contains_date expects (daterange, date) text arguments")
	}
	r, err := ParseDateRange(args[0].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	d, err := ParseISODate(args[1].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	return AppendBool(dst, r.ContainsDate(d)), KindBool, false, nil
}

func evalDateRangeOverlaps(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 || args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("daterange_overlaps expects 2 daterange text arguments")
	}
	r1, err := ParseDateRange(args[0].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	r2, err := ParseDateRange(args[1].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	return AppendBool(dst, r1.Overlaps(r2)), KindBool, false, nil
}

func evalDateRangeContainsRange(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 || args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("daterange_contains_range expects 2 daterange text arguments")
	}
	r1, err := ParseDateRange(args[0].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	r2, err := ParseDateRange(args[1].Bytes)
	if err != nil {
		return dst, KindNull, false, err
	}
	return AppendBool(dst, r1.ContainsRange(r2)), KindBool, false, nil
}

func evalBatchDateRangeContainsDate(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 2 {
		return errInvalidArg("batch daterange_contains_date expects 2 columns")
	}
	rc, dc := &inputs[0], &inputs[1]
	dst := out.ResetBool(rows)

	var broadcastDay int32
	if dc.Broadcast && rows > 0 && !dc.IsNull(0) {
		var err error
		broadcastDay, err = ParseISODate(dc.BytesAt(0))
		if err != nil {
			return err
		}
	}
	for i := 0; i < rows; i++ {
		if rc.IsNull(i) || dc.IsNull(i) {
			out.Nulls[i] = true
			continue
		}
		r, err := ParseDateRange(rc.BytesAt(i))
		if err != nil {
			return err
		}
		d := broadcastDay
		if !dc.Broadcast {
			d, err = ParseISODate(dc.BytesAt(i))
			if err != nil {
				return err
			}
		}
		dst[i] = r.ContainsDate(d)
	}
	return nil
}

func evalBatchDateRangeOverlaps(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 2 {
		return errInvalidArg("batch daterange_overlaps expects 2 columns")
	}
	a, b := &inputs[0], &inputs[1]
	dst := out.ResetBool(rows)

	var broadcastB DateRange
	if b.Broadcast && rows > 0 && !b.IsNull(0) {
		var err error
		broadcastB, err = ParseDateRange(b.BytesAt(0))
		if err != nil {
			return err
		}
	}
	for i := 0; i < rows; i++ {
		if a.IsNull(i) || b.IsNull(i) {
			out.Nulls[i] = true
			continue
		}
		r1, err := ParseDateRange(a.BytesAt(i))
		if err != nil {
			return err
		}
		r2 := broadcastB
		if !b.Broadcast {
			r2, err = ParseDateRange(b.BytesAt(i))
			if err != nil {
				return err
			}
		}
		dst[i] = r1.Overlaps(r2)
	}
	return nil
}

func init() {
	Register(&Extension{
		Name:        "daterange",
		Version:     "1.0",
		Comment:     "PostgreSQL canonical ISO-8601 DATERANGE operations",
		Schema:      "public",
		Relocatable: true,
		ScalarFuncs: []ScalarFuncDef{
			{
				Name:       "daterange",
				MinArgs:    2,
				MaxArgs:    3,
				ReturnKind: KindText,
				Strict:     false,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDateRangeCtor),
			},
			{
				Name:       "lower",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDateRangeLower),
			},
			{
				Name:       "upper",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDateRangeUpper),
			},
			{
				Name:       "lower_inf",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindBool,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDateRangeLowerInf),
			},
			{
				Name:       "upper_inf",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindBool,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDateRangeUpperInf),
			},
			{
				Name:       "isempty",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindBool,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDateRangeIsEmpty),
			},
			{
				Name:       "daterange_contains_date",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindBool,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDateRangeContainsDate),
			},
			{
				Name:       "daterange_overlaps",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindBool,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDateRangeOverlaps),
			},
			{
				Name:       "daterange_contains_range",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindBool,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDateRangeContainsRange),
			},
		},
		BatchFuncs: []BatchFuncDef{
			{
				Name:       "daterange_contains_date",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindBool,
				Func:       BatchFuncFunc(evalBatchDateRangeContainsDate),
			},
			{
				Name:       "daterange_overlaps",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindBool,
				Func:       BatchFuncFunc(evalBatchDateRangeOverlaps),
			},
		},
	})
}
