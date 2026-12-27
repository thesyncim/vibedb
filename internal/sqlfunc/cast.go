package sqlfunc

import (
	"bytes"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/textscan"
)

type castTarget uint8

const (
	castText castTarget = iota
	castInt
	castBigInt
	castFloat8
	castBool
	castBytes
	castArray
)

func parseCastTarget(typeName string) (castTarget, error) {
	// Zero-alloc fast path for common scalar types (case-insensitive ASCII).
	trimmed := strings.TrimSpace(typeName)
	switch {
	case strings.EqualFold(trimmed, "text"), strings.EqualFold(trimmed, "varchar"), strings.EqualFold(trimmed, "char"),
		strings.EqualFold(trimmed, "character"), strings.EqualFold(trimmed, "bpchar"), strings.EqualFold(trimmed, "name"),
		strings.EqualFold(trimmed, "citext"), strings.EqualFold(trimmed, "regdictionary"),
		strings.EqualFold(trimmed, "json"), strings.EqualFold(trimmed, "jsonb"):
		return castText, nil
	case strings.EqualFold(trimmed, "int"), strings.EqualFold(trimmed, "int4"), strings.EqualFold(trimmed, "integer"),
		strings.EqualFold(trimmed, "int2"), strings.EqualFold(trimmed, "smallint"):
		return castInt, nil
	case strings.EqualFold(trimmed, "bigint"), strings.EqualFold(trimmed, "int8"):
		return castBigInt, nil
	case strings.EqualFold(trimmed, "float8"), strings.EqualFold(trimmed, "float"), strings.EqualFold(trimmed, "float4"),
		strings.EqualFold(trimmed, "real"), strings.EqualFold(trimmed, "numeric"), strings.EqualFold(trimmed, "decimal"):
		return castFloat8, nil
	case strings.EqualFold(trimmed, "boolean"), strings.EqualFold(trimmed, "bool"):
		return castBool, nil
	case strings.EqualFold(trimmed, "bytea"):
		return castBytes, nil
	}
	t := strings.ToLower(trimmed)
	// Strip length/precision modifier e.g. varchar(255), numeric(10,2).
	if idx := strings.IndexByte(t, '('); idx >= 0 {
		suffix := ""
		if end := strings.LastIndexByte(t, ')'); end > idx {
			suffix = strings.TrimSpace(t[end+1:])
		}
		t = strings.TrimSpace(t[:idx]) + suffix
	}
	if strings.HasSuffix(t, "[]") {
		return castArray, nil
	}
	// Collapse internal whitespace (e.g., "double   precision").
	t = strings.Join(strings.Fields(t), " ")
	switch t {
	case "text", "varchar", "character varying", "char", "character", "bpchar", "name", "citext", "regdictionary", "json", "jsonb":
		return castText, nil
	case "int", "int4", "integer", "int2", "smallint":
		return castInt, nil
	case "bigint", "int8":
		return castBigInt, nil
	case "float8", "double precision", "float", "float4", "real", "numeric", "decimal":
		return castFloat8, nil
	case "boolean", "bool":
		return castBool, nil
	case "bytea":
		return castBytes, nil
	default:
		return castText, fmt.Errorf("%w: unsupported cast target type %q", ErrCompile, typeName)
	}
}

func requireTextOrArrayBytes(v Value) ([]byte, error) {
	switch v.Kind {
	case KindText, KindArray, KindBytes:
		return v.Bytes, nil
	default:
		return nil, fmt.Errorf("%w: expected text or array, got %s", ErrTypeMismatch, v.Kind)
	}
}

func requireTextBytes(v Value, s *EvalScratch) ([]byte, error) {
	switch v.Kind {
	case KindText, KindBytes, KindArray:
		return v.Bytes, nil
	case KindInt64:
		start := len(s.arena)
		s.arena = strconv.AppendInt(s.arena, v.Int64, 10)
		return s.arena[start:], nil
	case KindFloat64:
		start := len(s.arena)
		s.arena = strconv.AppendFloat(s.arena, v.Float, 'g', -1, 64)
		return s.arena[start:], nil
	case KindBool:
		if v.Bool {
			return trueBytes, nil
		}
		return falseBytes, nil
	default:
		return nil, fmt.Errorf("%w: cannot convert %s to text", ErrTypeMismatch, v.Kind)
	}
}

var (
	trueBytes  = []byte("true")
	falseBytes = []byte("false")
)

func appendValueAsTextBounded(dst []byte, v Value, startLen int) ([]byte, error) {
	switch v.Kind {
	case KindText, KindBytes, KindArray:
		if len(dst)-startLen+len(v.Bytes) > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return append(dst, v.Bytes...), nil
	case KindInt64:
		dst = strconv.AppendInt(dst, v.Int64, 10)
		if len(dst)-startLen > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return dst, nil
	case KindFloat64:
		dst = strconv.AppendFloat(dst, v.Float, 'g', -1, 64)
		if len(dst)-startLen > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return dst, nil
	case KindBool:
		if v.Bool {
			dst = append(dst, "true"...)
		} else {
			dst = append(dst, "false"...)
		}
		if len(dst)-startLen > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return dst, nil
	default:
		return dst, fmt.Errorf("%w: cannot convert %s to text", ErrTypeMismatch, v.Kind)
	}
}

func evalCast(v Value, target castTarget, s *EvalScratch) (Value, error) {
	if v.Kind == KindNull {
		return NullValue(), nil
	}
	switch target {
	case castText:
		switch v.Kind {
		case KindText:
			return v, nil
		case KindBytes, KindArray:
			return TextValue(v.Bytes), nil
		default:
			start := len(s.arena)
			var err error
			s.arena, err = appendValueAsTextBounded(s.arena, v, start)
			if err != nil {
				return NullValue(), err
			}
			return TextValue(s.arena[start:]), nil
		}
	case castInt:
		n, err := valueAsInt64(v)
		if err != nil {
			return NullValue(), err
		}
		if n < math.MinInt32 || n > math.MaxInt32 {
			return NullValue(), &blockError{"22003", fmt.Errorf("%w: integer out of range: %d", ErrRuntime, n)}
		}
		return Int64Value(n), nil
	case castBigInt:
		n, err := valueAsInt64(v)
		if err != nil {
			return NullValue(), err
		}
		return Int64Value(n), nil
	case castFloat8:
		f, err := valueAsFloat64(v)
		if err != nil {
			return NullValue(), err
		}
		return Float64Value(f), nil
	case castBool:
		b, err := valueAsBool(v)
		if err != nil {
			return NullValue(), err
		}
		return BoolValue(b), nil
	case castBytes:
		switch v.Kind {
		case KindBytes, KindText, KindArray:
			return BytesValue(v.Bytes), nil
		default:
			start := len(s.arena)
			var err error
			s.arena, err = appendValueAsTextBounded(s.arena, v, start)
			if err != nil {
				return NullValue(), err
			}
			return BytesValue(s.arena[start:]), nil
		}
	case castArray:
		switch v.Kind {
		case KindArray, KindText, KindBytes:
			return ArrayValue(v.Bytes), nil
		default:
			return NullValue(), fmt.Errorf("%w: cannot cast %s to array", ErrTypeMismatch, v.Kind)
		}
	default:
		return NullValue(), fmt.Errorf("%w: unknown cast target", ErrRuntime)
	}
}

func valueAsInt64(v Value) (int64, error) {
	switch v.Kind {
	case KindInt64:
		return v.Int64, nil
	case KindFloat64:
		if math.IsNaN(v.Float) || math.IsInf(v.Float, 0) {
			return 0, fmt.Errorf("%w: cannot convert %v to int64", ErrTypeMismatch, v.Float)
		}
		r := math.Round(v.Float)
		if r < float64(math.MinInt64) || r >= float64(math.MaxInt64) {
			return 0, fmt.Errorf("%w: float out of int64 range", ErrRuntime)
		}
		return int64(r), nil
	case KindBool:
		if v.Bool {
			return 1, nil
		}
		return 0, nil
	case KindText, KindBytes:
		return parseInt64Bytes(v.Bytes)
	default:
		return 0, fmt.Errorf("%w: cannot convert %s to int64", ErrTypeMismatch, v.Kind)
	}
}

func valueAsFloat64(v Value) (float64, error) {
	switch v.Kind {
	case KindFloat64:
		return v.Float, nil
	case KindInt64:
		return float64(v.Int64), nil
	case KindText, KindBytes:
		return parseFloat64Bytes(v.Bytes)
	default:
		return 0, fmt.Errorf("%w: cannot convert %s to float64", ErrTypeMismatch, v.Kind)
	}
}

func valueAsBool(v Value) (bool, error) {
	switch v.Kind {
	case KindBool:
		return v.Bool, nil
	case KindInt64:
		return v.Int64 != 0, nil
	case KindText, KindBytes:
		s := trimASCIISpace(v.Bytes)
		switch {
		case textscan.EqualFoldUpper(s, "TRUE"), textscan.EqualFoldUpper(s, "T"),
			textscan.EqualFoldUpper(s, "YES"), textscan.EqualFoldUpper(s, "Y"),
			textscan.EqualFoldUpper(s, "ON"), textscan.EqualFoldUpper(s, "1"):
			return true, nil
		case textscan.EqualFoldUpper(s, "FALSE"), textscan.EqualFoldUpper(s, "F"),
			textscan.EqualFoldUpper(s, "NO"), textscan.EqualFoldUpper(s, "N"),
			textscan.EqualFoldUpper(s, "OFF"), textscan.EqualFoldUpper(s, "0"):
			return false, nil
		default:
			return false, fmt.Errorf("%w: invalid boolean literal %q", ErrTypeMismatch, string(v.Bytes))
		}
	default:
		return false, fmt.Errorf("%w: cannot convert %s to bool", ErrTypeMismatch, v.Kind)
	}
}

func parseInt64Bytes(raw []byte) (int64, error) {
	s := trimASCIISpace(raw)
	if len(s) == 0 {
		return 0, fmt.Errorf("%w: invalid integer syntax %q", ErrTypeMismatch, string(raw))
	}
	neg := false
	i := 0
	if s[0] == '-' {
		neg = true
		i = 1
	} else if s[0] == '+' {
		i = 1
	}
	if i >= len(s) {
		return 0, fmt.Errorf("%w: invalid integer syntax %q", ErrTypeMismatch, string(raw))
	}
	var limit uint64 = math.MaxInt64
	if neg {
		limit = math.MaxInt64 + 1
	}
	var acc uint64
	for ; i < len(s); i++ {
		c := s[i]
		if !textscan.IsDigit(c) {
			return 0, fmt.Errorf("%w: invalid integer syntax %q", ErrTypeMismatch, string(raw))
		}
		d := uint64(c - '0')
		if acc > (limit-d)/10 {
			return 0, fmt.Errorf("%w: integer out of range %q", ErrRuntime, string(raw))
		}
		acc = acc*10 + d
	}
	if neg {
		if acc == math.MaxInt64+1 {
			return math.MinInt64, nil
		}
		return -int64(acc), nil
	}
	return int64(acc), nil
}

func parseFloat64Bytes(raw []byte) (float64, error) {
	s := trimASCIISpace(raw)
	if len(s) == 0 {
		return 0, fmt.Errorf("%w: invalid float syntax %q", ErrTypeMismatch, string(raw))
	}
	// Fast zero-alloc decimal parser for common forms like -123.456.
	if f, ok := parseSimpleDecimalFloat(s); ok {
		return f, nil
	}
	f, err := strconv.ParseFloat(string(s), 64)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid float syntax %q", ErrTypeMismatch, string(raw))
	}
	return f, nil
}

// parseSimpleDecimalFloat parses plain decimal floats (up to 15 significant
// digits, no exponent) without allocating or touching strconv.ParseFloat.
func parseSimpleDecimalFloat(s []byte) (float64, bool) {
	i := 0
	neg := false
	if s[0] == '-' {
		neg = true
		i = 1
	} else if s[0] == '+' {
		i = 1
	}
	if i >= len(s) {
		return 0, false
	}
	var mant uint64
	sigDigits := 0
	seenDot := false
	seenDigit := false
	fracDigits := 0
	for ; i < len(s); i++ {
		c := s[i]
		if c == '.' {
			if seenDot {
				return 0, false
			}
			seenDot = true
			continue
		}
		if !textscan.IsDigit(c) {
			return 0, false
		}
		seenDigit = true
		if mant != 0 || c != '0' {
			sigDigits++
			if sigDigits > 15 {
				return 0, false
			}
		}
		mant = mant*10 + uint64(c-'0')
		if seenDot {
			fracDigits++
			if fracDigits > 15 {
				return 0, false
			}
		}
	}
	if !seenDigit {
		return 0, false
	}
	f := float64(mant)
	if fracDigits > 0 {
		f /= pow10Table[fracDigits]
	}
	if neg {
		f = -f
	}
	return f, true
}

var pow10Table = [16]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7,
	1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
}

// compareValues compares two non-NULL Values. Returns -1, 0, or 1.
func compareValues(a, b Value) (int, error) {
	if a.Kind == b.Kind {
		switch a.Kind {
		case KindInt64:
			if a.Int64 < b.Int64 {
				return -1, nil
			}
			if a.Int64 > b.Int64 {
				return 1, nil
			}
			return 0, nil
		case KindFloat64:
			return compareFloat64(a.Float, b.Float), nil
		case KindBool:
			if a.Bool == b.Bool {
				return 0, nil
			}
			if !a.Bool {
				return -1, nil
			}
			return 1, nil
		case KindText, KindBytes, KindArray:
			return bytes.Compare(a.Bytes, b.Bytes), nil
		}
	}
	// Numeric cross-comparison.
	if (a.Kind == KindInt64 || a.Kind == KindFloat64) && (b.Kind == KindInt64 || b.Kind == KindFloat64) {
		af := a.Float
		if a.Kind == KindInt64 {
			af = float64(a.Int64)
		}
		bf := b.Float
		if b.Kind == KindInt64 {
			bf = float64(b.Int64)
		}
		return compareFloat64(af, bf), nil
	}
	// Text/Array/Bytes cross-comparison.
	if (a.Kind == KindText || a.Kind == KindArray || a.Kind == KindBytes) &&
		(b.Kind == KindText || b.Kind == KindArray || b.Kind == KindBytes) {
		return bytes.Compare(a.Bytes, b.Bytes), nil
	}
	return 0, fmt.Errorf("%w: cannot compare %s and %s", ErrTypeMismatch, a.Kind, b.Kind)
}

func compareFloat64(a, b float64) int {
	// PostgreSQL orders NaN == NaN and NaN > all finite/infinite values.
	aNaN := math.IsNaN(a)
	bNaN := math.IsNaN(b)
	if aNaN && bNaN {
		return 0
	}
	if aNaN {
		return 1
	}
	if bNaN {
		return -1
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}
