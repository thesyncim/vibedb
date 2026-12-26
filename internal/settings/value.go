package settings

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// SQLSTATE codes a settings error carries.
const (
	SQLStateInvalidParameterValue  = "22023"
	SQLStateUndefinedObject        = "42704"
	SQLStateInvalidName            = "42602"
	SQLStateCantChangeRuntimeParam = "55P02"
	SQLStateInsufficientPrivilege  = "42501"
)

// Error is a settings refusal with its PostgreSQL SQLSTATE.
type Error struct {
	Code    string
	Message string
	Hint    string
}

func (e *Error) Error() string { return e.Message }

// SQLState returns the PostgreSQL error code.
func (e *Error) SQLState() string { return e.Code }

func invalidValue(s *Setting, raw, hint string) *Error {
	return &Error{
		Code:    SQLStateInvalidParameterValue,
		Message: fmt.Sprintf("invalid value for parameter %q: %q", s.Name, raw),
		Hint:    hint,
	}
}

// Value is a parsed setting value. Only the field of the setting's Kind is
// meaningful: Int for bool (0 or 1), integer and enum (the index into Enum),
// Real for real, Str for string. Text is always the canonical text form.
type Value struct {
	Int  int64
	Real float64
	Str  string
	Text string
}

// Bool returns a bool setting's value.
func (v Value) Bool() bool { return v.Int != 0 }

// Parse validates raw against s and returns its typed value. Quotes around raw
// are stripped, as SET accepts both quoted and bare values.
func (s *Setting) Parse(raw string) (Value, error) {
	text := trimQuotes(raw)
	var v Value
	switch s.Kind {
	case KindBool:
		b, ok := ParseBool(text)
		if !ok {
			return Value{}, &Error{
				Code:    SQLStateInvalidParameterValue,
				Message: fmt.Sprintf("parameter %q requires a Boolean value", s.Name),
			}
		}
		if b {
			v.Int, v.Text = 1, "on"
		} else {
			v.Text = "off"
		}
	case KindInt:
		n, err := s.parseInt(raw, strings.TrimSpace(text))
		if err != nil {
			return Value{}, err
		}
		v.Int, v.Text = n, s.FormatInt(n)
	case KindReal:
		f, err := strconv.ParseFloat(strings.TrimSpace(text), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return Value{}, invalidValue(s, raw, "")
		}
		if f < s.Min || f > s.Max {
			return Value{}, outOfRange(s, strconv.FormatFloat(f, 'g', -1, 64),
				strconv.FormatFloat(s.Min, 'g', -1, 64), strconv.FormatFloat(s.Max, 'g', -1, 64))
		}
		v.Real, v.Text = f, strconv.FormatFloat(f, 'g', -1, 64)
	case KindEnum:
		t := strings.TrimSpace(text)
		idx := -1
		for i, e := range s.Enum {
			if strings.EqualFold(e, t) {
				idx = i
				break
			}
		}
		if idx < 0 {
			return Value{}, invalidValue(s, raw, "Available values: "+strings.Join(s.Enum, ", ")+".")
		}
		v.Int, v.Text = int64(idx), s.Enum[idx]
	default:
		v.Str, v.Text = text, text
	}
	if s.Check != nil {
		if err := s.Check(v); err != nil {
			return Value{}, err
		}
	}
	return v, nil
}

// MustDefault returns the parsed boot value of s.
func (s *Setting) MustDefault() Value {
	v, err := s.Parse(s.Default)
	if err != nil {
		panic("settings: invalid default for " + s.Name + ": " + err.Error())
	}
	return v
}

// ParseBool accepts PostgreSQL's Boolean spellings.
func ParseBool(text string) (bool, bool) {
	trimmed := strings.TrimSpace(text)
	if len(trimmed) == 0 || len(trimmed) > 5 {
		return false, false
	}
	var buf [5]byte
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		buf[i] = c
	}
	switch string(buf[:len(trimmed)]) {
	case "on", "true", "yes", "1", "t", "y":
		return true, true
	case "off", "false", "no", "0", "f", "n", "of":
		return false, true
	}
	return false, false
}

func outOfRange(s *Setting, got, lo, hi string) *Error {
	return &Error{
		Code: SQLStateInvalidParameterValue,
		Message: fmt.Sprintf("%s%s is outside the valid range for parameter %q (%s .. %s)",
			got, unitSuffix(s.Unit), s.Name, lo, hi),
	}
}

func unitSuffix(u Unit) string {
	if u == UnitNone {
		return ""
	}
	return " " + u.String()
}

// timeUnits and memoryUnits give each accepted unit's size in the smallest
// base (milliseconds, bytes).
type unitSpec struct {
	name  string
	scale float64
}

var timeUnits = []unitSpec{
	{"us", 0.001}, {"ms", 1}, {"s", 1000}, {"min", 60000}, {"h", 3600000}, {"d", 86400000},
}

var memoryUnits = []unitSpec{
	{"B", 1}, {"kB", 1 << 10}, {"MB", 1 << 20}, {"GB", 1 << 30}, {"TB", 1 << 40},
}

func (u Unit) specs() (list []unitSpec, fold bool) {
	if u.isTime() {
		return timeUnits, false
	}
	if u.isMemory() {
		return memoryUnits, true
	}
	return nil, false
}

func (u Unit) baseScale() float64 {
	switch u {
	case UnitSecond:
		return 1000
	case UnitKilobyte:
		return 1024
	}
	return 1
}

func (s *Setting) parseInt(raw, text string) (int64, error) {
	split := 0
	for split < len(text) {
		c := text[split]
		if c >= '0' && c <= '9' || c == '.' || (c == '-' || c == '+') && split == 0 {
			split++
			continue
		}
		break
	}
	num, unit := text[:split], strings.TrimSpace(text[split:])
	f, err := strconv.ParseFloat(num, 64)
	if num == "" || err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, invalidValue(s, raw, unitHint(s.Unit))
	}
	if unit != "" {
		specs, fold := s.Unit.specs()
		scale, ok := 0.0, false
		for _, spec := range specs {
			if unit == spec.name || fold && strings.EqualFold(unit, spec.name) {
				scale, ok = spec.scale/s.Unit.baseScale(), true
				break
			}
		}
		if !ok {
			return 0, invalidValue(s, raw, unitHint(s.Unit))
		}
		f *= scale
	}
	// PostgreSQL rounds a fractional value to the nearest base unit.
	f = math.Round(f)
	if f < s.Min || f > s.Max {
		return 0, outOfRange(s, strconv.FormatFloat(f, 'f', -1, 64),
			strconv.FormatFloat(s.Min, 'f', -1, 64), strconv.FormatFloat(s.Max, 'f', -1, 64))
	}
	return int64(f), nil
}

func unitHint(u Unit) string {
	switch {
	case u.isTime():
		return `Valid units for this parameter are "us", "ms", "s", "min", "h", and "d".`
	case u.isMemory():
		return `Valid units for this parameter are "B", "kB", "MB", "GB", and "TB".`
	}
	return ""
}

// FormatInt renders an integer value of s the way SHOW does: in the largest
// unit that represents it exactly.
func (s *Setting) FormatInt(n int64) string {
	if n <= 0 || s.Unit == UnitNone {
		return strconv.FormatInt(n, 10)
	}
	base := s.Unit.baseScale()
	val := float64(n) * base
	specs, _ := s.Unit.specs()
	for i := len(specs) - 1; i >= 0; i-- {
		spec := specs[i]
		if spec.scale >= base && math.Mod(val, spec.scale) == 0 {
			return strconv.FormatFloat(val/spec.scale, 'f', -1, 64) + spec.name
		}
	}
	return strconv.FormatInt(n, 10) + s.Unit.String()
}

// Bytes converts an integer memory value of s to bytes, saturating.
func (s *Setting) Bytes(n int64) int64 {
	if s.Unit == UnitKilobyte {
		if n > math.MaxInt64/1024 {
			return math.MaxInt64
		}
		return n * 1024
	}
	return n
}

// Millis converts an integer time value of s to milliseconds, saturating.
func (s *Setting) Millis(n int64) int64 {
	if s.Unit == UnitSecond {
		if n > math.MaxInt64/1000 {
			return math.MaxInt64
		}
		return n * 1000
	}
	return n
}

// BaseText renders n in the setting's base unit, as pg_settings.setting does.
func (s *Setting) BaseText(v Value) string {
	switch s.Kind {
	case KindInt:
		return strconv.FormatInt(v.Int, 10)
	}
	return v.Text
}

// SQLHint returns the PostgreSQL hint, if any.
func (e *Error) SQLHint() string { return e.Hint }

// SQLStateConfigurationLimitExceeded is PostgreSQL's configuration_limit_exceeded,
// the code of temp_file_limit and of every operator limit that has no more
// specific PostgreSQL code.
const SQLStateConfigurationLimitExceeded = "53400"

// LimitError reports work refused because it would exceed an operator limit.
// What names the quantity, as in PostgreSQL's "temporary file size exceeds
// temp_file_limit (1024kB)".
type LimitError struct {
	What    string
	Setting string
	Limit   string
	Code    string
}

func (e *LimitError) Error() string {
	return e.What + " exceeds " + e.Setting + " (" + e.Limit + ")"
}

// SQLState returns the error's code, 53400 unless set.
func (e *LimitError) SQLState() string {
	if e.Code == "" {
		return SQLStateConfigurationLimitExceeded
	}
	return e.Code
}

// Exceeded builds the LimitError for setting s at limit n (in s's unit).
func (s *Setting) Exceeded(what string, n int64) *LimitError {
	return &LimitError{What: what, Setting: s.Name, Limit: s.FormatInt(n)}
}
