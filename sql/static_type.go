package sql

import "strconv"

// SQLType is the static SQL type of a scalar expression, resolved before
// execution the way PostgreSQL's parse analysis resolves operator and
// function result types. It is a property of the expression, never of a
// runtime value: a NUMERIC column holding 20 is numeric, and 10/4 divides as
// integers because both operands are int4, not because both values happen to
// be whole.
type SQLType uint8

const (
	SQLTypeUnknown SQLType = iota
	SQLTypeBool
	SQLTypeInt2
	SQLTypeInt4
	SQLTypeInt8
	SQLTypeNumeric
	SQLTypeFloat4
	SQLTypeFloat8
	SQLTypeText
	SQLTypeBPChar
	// The declared date/time, uuid and bytea column types. Their stored
	// spelling is the type's PostgreSQL output form, so a value is TEXT at
	// run time; the static type fixes ordering, aggregate resolution and
	// the result type.
	SQLTypeTimestamp
	SQLTypeTimestampTZ
	SQLTypeDate
	SQLTypeTime
	SQLTypeTimeTZ
	SQLTypeInterval
	SQLTypeUUID
	SQLTypeBytea
	SQLTypeJSON
	SQLTypeJSONB
	SQLTypeArray
	SQLTypeName
)

// HasExtremes reports whether PostgreSQL 16 defines min and max over the
// type (pg_aggregate). Boolean, uuid and bytea have none, so min(x) is
// 42883 undefined_function there. An unknown (schemaless) argument keeps
// the engine's JSON ordering.
func (t SQLType) HasExtremes() bool {
	switch t {
	case SQLTypeBool, SQLTypeUUID, SQLTypeBytea:
		return false
	}
	return true
}

// IsDateTime reports the types whose input reads the clock for words such as
// 'now' and 'today'.
func (t SQLType) IsDateTime() bool {
	switch t {
	case SQLTypeDate, SQLTypeTimestamp, SQLTypeTimestampTZ, SQLTypeTime, SQLTypeTimeTZ:
		return true
	}
	return false
}

// IsInteger reports int2, int4, and int8, whose arithmetic is range
// checked.
func (t SQLType) IsInteger() bool { return t >= SQLTypeInt2 && t <= SQLTypeInt8 }

// IsFloat reports float4 and float8.
func (t SQLType) IsFloat() bool { return t == SQLTypeFloat4 || t == SQLTypeFloat8 }

// IsNumeric reports every type in PostgreSQL's numeric category.
func (t SQLType) IsNumeric() bool { return t >= SQLTypeInt2 && t <= SQLTypeFloat8 }

// String answers PostgreSQL's format_type spelling, or "unknown".
func (t SQLType) String() string {
	switch t {
	case SQLTypeBool:
		return "boolean"
	case SQLTypeInt2:
		return "smallint"
	case SQLTypeInt4:
		return "integer"
	case SQLTypeInt8:
		return "bigint"
	case SQLTypeNumeric:
		return "numeric"
	case SQLTypeFloat4:
		return "real"
	case SQLTypeFloat8:
		return "double precision"
	case SQLTypeText:
		return "text"
	case SQLTypeBPChar:
		return "bpchar"
	case SQLTypeTimestamp:
		return "timestamp without time zone"
	case SQLTypeTimestampTZ:
		return "timestamp with time zone"
	case SQLTypeDate:
		return "date"
	case SQLTypeTime:
		return "time without time zone"
	case SQLTypeTimeTZ:
		return "time with time zone"
	case SQLTypeInterval:
		return "interval"
	case SQLTypeUUID:
		return "uuid"
	case SQLTypeBytea:
		return "bytea"
	case SQLTypeJSON:
		return "json"
	case SQLTypeJSONB:
		return "jsonb"
	case SQLTypeArray:
		return "array"
	case SQLTypeName:
		return "name"
	default:
		return "unknown"
	}
}

// PGNameMaxBytes is PostgreSQL's NAMEDATALEN - 1 (63 bytes).
const PGNameMaxBytes = 63

// TruncatePGName truncates s to at most 63 bytes without splitting a multi-byte
// UTF-8 sequence, matching PostgreSQL's namestrcpy / pg_mbcliplen behavior.
func TruncatePGName(s string) string {
	if len(s) <= PGNameMaxBytes {
		return s
	}
	end := PGNameMaxBytes
	for end > 0 && (s[end]&0xC0) == 0x80 {
		end--
	}
	return s[:end]
}

// TruncatePGNameBytes truncates b to at most 63 bytes without splitting a
// multi-byte UTF-8 sequence.
func TruncatePGNameBytes(b []byte) []byte {
	if len(b) <= PGNameMaxBytes {
		return b
	}
	end := PGNameMaxBytes
	for end > 0 && (b[end]&0xC0) == 0x80 {
		end--
	}
	return b[:end]
}

// IntegerBounds returns the inclusive range of an integer type.
func (t SQLType) IntegerBounds() (lo, hi int64) {
	switch t {
	case SQLTypeInt2:
		return -1 << 15, 1<<15 - 1
	case SQLTypeInt4:
		return -1 << 31, 1<<31 - 1
	default:
		return -1 << 63, 1<<63 - 1
	}
}

// NumberLiteralType types an unadorned numeric constant as PostgreSQL's
// scanner and make_const do: digits only is int4 when it fits 32 bits, int8
// when it fits 64 bits, and numeric otherwise; a fraction or an exponent is
// always numeric. text is the exact source spelling, optionally signed.
func NumberLiteralType(text string) SQLType {
	if text == "" {
		return SQLTypeUnknown
	}
	digits := text
	if digits[0] == '-' || digits[0] == '+' {
		digits = digits[1:]
	}
	if digits == "" {
		return SQLTypeUnknown
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return SQLTypeNumeric
		}
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return SQLTypeNumeric
	}
	if value >= -1<<31 && value <= 1<<31-1 {
		return SQLTypeInt4
	}
	return SQLTypeInt8
}

// CastType is the static type a CAST produces. Numeric casts carry their
// exact target in CastHint; the other closed domains map directly.
func CastType(target ScalarCastTarget, hint ScalarCastHint) SQLType {
	switch target {
	case ScalarCastBoolean:
		return SQLTypeBool
	case ScalarCastText:
		// Temporal casts are text-stored values whose hint names the type.
		switch hint {
		case ScalarCastHintNone, ScalarCastHintOther, ScalarCastHintQChar:
			return SQLTypeText
		case ScalarCastHintBPChar:
			return SQLTypeBPChar
		case ScalarCastHintName:
			return SQLTypeName
		case ScalarCastHintTimestamp:
			return SQLTypeTimestamp
		case ScalarCastHintTimestamptz:
			return SQLTypeTimestampTZ
		case ScalarCastHintInterval:
			return SQLTypeInterval
		}
		return SQLTypeUnknown
	case ScalarCastNumeric:
		switch hint {
		case ScalarCastHintInt2:
			return SQLTypeInt2
		case ScalarCastHintInt4:
			return SQLTypeInt4
		case ScalarCastHintInt8:
			return SQLTypeInt8
		case ScalarCastHintFloat4:
			return SQLTypeFloat4
		case ScalarCastHintFloat8:
			return SQLTypeFloat8
		default:
			return SQLTypeNumeric
		}
	case ScalarCastJSON:
		if hint == ScalarCastHintJSONB {
			return SQLTypeJSONB
		}
		return SQLTypeUnknown
	default:
		return SQLTypeUnknown
	}
}

// ArithmeticType resolves the result type of + - * / % over two numeric
// operand types with PostgreSQL's operator catalog: two integers use the
// wider integer operator (int2 op int2 is int2, any int8 makes int8);
// integer with numeric is numeric; anything with a float is float8 (float4
// with float4 stays float4). An unknown operand makes the result unknown, so
// schemaless values keep exact-decimal semantics.
func ArithmeticType(left, right SQLType) SQLType {
	if !left.IsNumeric() || !right.IsNumeric() {
		return SQLTypeUnknown
	}
	switch {
	case left.IsInteger() && right.IsInteger():
		return max(left, right)
	case left == SQLTypeFloat4 && right == SQLTypeFloat4:
		return SQLTypeFloat4
	case left.IsFloat() || right.IsFloat():
		return SQLTypeFloat8
	default:
		return SQLTypeNumeric
	}
}

// NegateType is unary minus/plus: the operand's own type.
func NegateType(operand SQLType) SQLType {
	if operand.IsNumeric() || operand == SQLTypeInterval {
		return operand
	}
	return SQLTypeUnknown
}

// AggregateType is the result type of a reduction over an argument of the
// given type, from pg_aggregate: COUNT is int8; SUM over int2/int4 is int8,
// over int8 or numeric is numeric, over a float is float8 (float4 stays
// float4); AVG over any integer or numeric is numeric and over a float is
// float8; MIN and MAX keep the argument type.
func AggregateType(agg AggKind, arg SQLType) SQLType {
	switch agg {
	case AggCount:
		return SQLTypeInt8
	case AggSum:
		switch arg {
		case SQLTypeInt2, SQLTypeInt4:
			return SQLTypeInt8
		case SQLTypeInt8, SQLTypeNumeric:
			return SQLTypeNumeric
		case SQLTypeFloat4, SQLTypeFloat8:
			return arg
		}
	case AggAvg:
		switch {
		case arg.IsInteger() || arg == SQLTypeNumeric:
			return SQLTypeNumeric
		case arg.IsFloat():
			return SQLTypeFloat8
		}
	case AggMin, AggMax:
		return arg
	case AggBoolAnd, AggBoolOr:
		return SQLTypeBool
	case AggStringAgg:
		return SQLTypeText
	case AggArrayAgg:
		return SQLTypeArray
	}
	return SQLTypeUnknown
}
