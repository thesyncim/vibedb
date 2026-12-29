package query

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibeexpr/sqldecimal"
	"github.com/thesyncim/vibeexpr/sqljson"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

var ErrScalarInvalidText = errors.New("query: invalid text representation")

// ScalarInvalidTextError is intentionally value-redacting: CAST input may be
// application data, so neither database/sql nor pgwire should echo it into a
// log or ErrorResponse. Pos identifies the authored CAST, not a byte inside
// the runtime value.
type ScalarInvalidTextError struct {
	Pos    int
	Target string
}

func (e *ScalarInvalidTextError) Error() string {
	return fmt.Sprintf("query: invalid text representation for CAST AS %s at byte %d: %v",
		e.Target, e.Pos, ErrScalarInvalidText)
}
func (e *ScalarInvalidTextError) Unwrap() error { return ErrScalarInvalidText }
func (e *ScalarInvalidTextError) Position() int { return e.Pos }

func (r *statementScalar) evalCast(
	node *statementScalarNode,
	left statementScalarValue,
	arena *[]byte,
	budget *aggregateBudget,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
) (statementScalarValue, error) {
	if left.value.kind == kindNull {
		return statementScalarValue{value: scalar{kind: kindNull}}, nil
	}
	switch node.cast {
	case sqlast.ScalarCastText, sqlast.ScalarCastVector:
		sourceNode := &r.nodes[node.left]
		if left.value.kind == kindNumber && node.cast == sqlast.ScalarCastText {
			if sourceNode.sqlType.IsFloat() {
				if v, ok := scalarNumberToFloat64(left.value); ok {
					res := pgFloatTypedResult(arena, v, sourceNode.sqlType == sqlast.SQLTypeFloat4)
					return statementScalarValue{value: scalar{kind: kindString, sval: byteview.String(res.value.num)}}, nil
				}
			} else if len(left.value.num) > 0 && hasASCIIExponentBytes(left.value.num) {
				start := len(*arena)
				*arena = AppendPositionalNumber(*arena, left.value.num)
				return arenaStringValue(arena, start), nil
			}
		}
		if node.cast == sqlast.ScalarCastText && left.value.kind == kindContainer &&
			len(left.value.raw) > 0 && left.value.raw[0] == '[' &&
			sourceNode.sqlType == sqlast.SQLTypeArray {
			start := len(*arena)
			if out, ok := appendJSONArrayAsPGArray(*arena, left.value.raw); ok {
				*arena = out
				return arenaStringValue(arena, start), nil
			}
			*arena = (*arena)[:start]
		}
		out := castScalarText(left)
		if node.cast == sqlast.ScalarCastText && node.isQChar && out.value.kind == kindString {
			start := len(*arena)
			*arena = appendPGQChar(*arena, out.value.sval)
			return arenaStringValue(arena, start), nil
		}
		if node.cast == sqlast.ScalarCastText && node.sqlType == sqlast.SQLTypeBPChar && out.value.kind == kindString {
			s := out.value.sval
			if n := int(node.typeMod); n > 0 {
				s = truncateRunes(s, n)
			}
			s = trimRightASCIISpace(s)
			return statementScalarValue{value: scalar{kind: kindString, sval: s}}, nil
		}
		if node.cast == sqlast.ScalarCastText && node.sqlType == sqlast.SQLTypeName && out.value.kind == kindString {
			s := sqlast.TruncatePGName(out.value.sval)
			return statementScalarValue{value: scalar{kind: kindString, sval: s}}, nil
		}
		if node.isTimestamp && out.value.kind == kindString {
			var parsed time.Time
			var ok bool
			if node.timestampKind == sqlast.TimestampTypeNoTZ {
				parsed, ok = sqlast.ParseTimestampNoTZ(out.value.sval)
			} else {
				parsed, ok = sqlast.ParseTimestamp(out.value.sval)
			}
			if ok {
				start := len(*arena)
				*arena = sqlast.AppendCanonicalTimestamptzUTC(*arena, parsed)
				return arenaStringValue(arena, start), nil
			}
			if infinite, ok := sqlast.InfiniteTimestamp(out.value.sval); ok {
				return statementScalarValue{value: scalar{kind: kindString, sval: infinite}}, nil
			}
		}
		return out, nil
	case sqlast.ScalarCastBoolean:
		if left.value.kind == kindNumber && left.value.isInt {
			var source sqlast.SQLType
			if node.left >= 0 && int(node.left) < len(r.nodes) {
				source = r.nodes[node.left].sqlType
			}
			if source == sqlast.SQLTypeInt4 || source == sqlast.SQLTypeInt2 {
				return statementScalarValue{value: scalar{kind: kindBool, bval: left.value.ival != 0}}, nil
			}
		}
		return castScalarBoolean(node.pos, left)
	case sqlast.ScalarCastNumeric:
		if node.isOID {
			return r.castScalarOID(node, left)
		}
		if node.sqlType == sqlast.SQLTypeFloat4 || node.sqlType == sqlast.SQLTypeFloat8 {
			return castScalarFloat(node, left, arena)
		}
		if node.sqlType.IsInteger() {
			var source sqlast.SQLType
			if node.left >= 0 && int(node.left) < len(r.nodes) {
				source = r.nodes[node.left].sqlType
			}
			return r.castScalarInteger(node, left, source)
		}
		return r.castScalarNumeric(node.pos, left, arena, budget)
	case sqlast.ScalarCastJSON:
		return castScalarJSON(node.pos, left, node.isJSONB, arena, intermediate, intermediateCharge)
	case sqlast.ScalarCastArray:
		out, err := castScalarArray(node.pos, left, arena, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		if node.isName && out.value.kind == kindContainer && len(out.value.raw) > 0 && out.value.raw[0] == '[' {
			start := len(*arena)
			if truncated, ok := truncateJSONStringArrayNames(*arena, out.value.raw); ok {
				*arena = truncated
				return arenaJSONValue(arena, start), nil
			}
			*arena = (*arena)[:start]
		}
		return out, nil
	default:
		return statementScalarValue{}, fmt.Errorf("query: invalid scalar CAST target %d", node.cast)
	}
}

// OIDRangeError matches PostgreSQL's SQLSTATE 22003 "OID out of range".
type OIDRangeError struct{}

func (e *OIDRangeError) Error() string    { return "OID out of range" }
func (e *OIDRangeError) SQLState() string { return "22003" }

func (r *statementScalar) castScalarOID(node *statementScalarNode, left statementScalarValue) (statementScalarValue, error) {
	var v int64
	switch left.value.kind {
	case kindString:
		n, err := pginput.Integer(left.value.sval, 64, nil)
		if err == pginput.ErrIntegerRange || (err == nil && (n < 0 || n > math.MaxUint32)) {
			return statementScalarValue{}, &OIDRangeError{}
		}
		if err != nil {
			return statementScalarValue{}, &ScalarInvalidTextError{Pos: node.pos, Target: "OID"}
		}
		v = n
	case kindNumber:
		if left.value.isInt {
			v = left.value.ival
		} else {
			n, ok := r.decimal.roundToInt64(left.value.num, false)
			if !ok {
				return statementScalarValue{}, &OIDRangeError{}
			}
			v = n
		}
		if v < 0 || v > math.MaxUint32 {
			return statementScalarValue{}, &OIDRangeError{}
		}
	default:
		return statementScalarValue{}, &ScalarTypeError{
			Pos: node.pos, Operation: "cast to oid", Left: valueTypeOfScalar(left.value), Right: TypeAny,
		}
	}
	return statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: v}}, nil
}

func castScalarFloat(node *statementScalarNode, left statementScalarValue, arena *[]byte) (statementScalarValue, error) {
	isFloat4 := node.sqlType == sqlast.SQLTypeFloat4
	target := "DOUBLE PRECISION"
	bits := 64
	if isFloat4 {
		target = "REAL"
		bits = 32
	}
	var f float64
	switch left.value.kind {
	case kindNumber:
		if !left.value.isInt {
			if _, ferr := strconv.ParseFloat(byteview.String(left.value.num), bits); errors.Is(ferr, strconv.ErrRange) {
				return statementScalarValue{}, &ScalarFloatRangeError{Pos: node.pos, Type: node.sqlType}
			}
		}
		var ok bool
		f, ok = scalarFloat64(left.value)
		if !ok {
			return statementScalarValue{}, &ScalarInvalidTextError{Pos: node.pos, Target: target}
		}
		if isFloat4 && !math.IsInf(f, 0) && math.IsInf(float64(float32(f)), 0) {
			return statementScalarValue{}, &ScalarFloatRangeError{Pos: node.pos, Type: node.sqlType}
		}
	case kindString:
		trimmed := strings.TrimSpace(left.value.sval)
		ok, err := pginput.Float(trimmed, bits, nil)
		if err != nil {
			return statementScalarValue{}, err
		}
		if !ok {
			if _, ferr := strconv.ParseFloat(trimmed, bits); errors.Is(ferr, strconv.ErrRange) {
				return statementScalarValue{}, &ScalarFloatRangeError{Pos: node.pos, Type: node.sqlType}
			}
			return statementScalarValue{}, &ScalarInvalidTextError{Pos: node.pos, Target: target}
		}
		f, err = strconv.ParseFloat(trimmed, 64)
		if err != nil && !errors.Is(err, strconv.ErrRange) {
			return statementScalarValue{}, &ScalarInvalidTextError{Pos: node.pos, Target: target}
		}
	default:
		return statementScalarValue{}, &ScalarTypeError{
			Pos: node.pos, Operation: "cast to " + node.sqlType.String(), Left: valueTypeOfScalar(left.value), Right: TypeAny,
		}
	}
	return pgFloatTypedResult(arena, f, isFloat4), nil
}

// ScalarFloatRangeError reports an out-of-range real/double precision literal cast.
type ScalarFloatRangeError struct {
	Pos  int
	Type sqlast.SQLType
}

func (e *ScalarFloatRangeError) Error() string {
	return fmt.Sprintf("query: %s out of range at byte %d: %v", e.Type, e.Pos, ErrScalarNumericRange)
}
func (e *ScalarFloatRangeError) Unwrap() error { return ErrScalarNumericRange }
func (e *ScalarFloatRangeError) Position() int { return e.Pos }

func appendPGQChar(dst []byte, s string) []byte {
	var b byte
	if len(s) >= 4 && s[0] == '\\' &&
		s[1] >= '0' && s[1] <= '3' &&
		s[2] >= '0' && s[2] <= '7' &&
		s[3] >= '0' && s[3] <= '7' {
		b = (s[1]-'0')<<6 | (s[2]-'0')<<3 | (s[3] - '0')
	} else if len(s) > 0 {
		b = s[0]
	}
	if b == 0 {
		return dst
	}
	if b >= 0x20 && b <= 0x7e {
		return append(dst, b)
	}
	return append(dst, '\\', '0'+(b>>6), '0'+((b>>3)&7), '0'+(b&7))
}

func castScalarText(left statementScalarValue) statementScalarValue {
	if left.value.kind == kindString {
		return left
	}
	var text string
	switch left.value.kind {
	case kindBool:
		text = "false"
		if left.value.bval {
			text = "true"
		}
	case kindNumber:
		text = byteview.String(left.value.num)
	default:
		text = byteview.String(left.value.raw)
	}
	return statementScalarValue{value: scalar{kind: kindString, sval: text}}
}

func castScalarBoolean(pos int, left statementScalarValue) (statementScalarValue, error) {
	if left.value.kind == kindBool {
		return left, nil
	}
	if left.value.kind != kindString {
		return statementScalarValue{}, &ScalarTypeError{
			Pos: pos, Operation: "cast to boolean", Left: valueTypeOfScalar(left.value), Right: TypeAny,
		}
	}
	value, ok := pginput.Boolean(left.value.sval)
	if !ok {
		return statementScalarValue{}, &ScalarInvalidTextError{Pos: pos, Target: "BOOLEAN"}
	}
	return statementScalarValue{value: scalar{kind: kindBool, bval: value}}, nil
}

func (r *statementScalar) castScalarNumeric(
	pos int,
	left statementScalarValue,
	arena *[]byte,
	budget *aggregateBudget,
) (statementScalarValue, error) {
	var number []byte
	switch left.value.kind {
	case kindNumber:
		number = left.value.num
	case kindString:
		var ok bool
		*arena, number, ok = appendSQLNumeric(*arena, left.value.sval)
		if !ok {
			return statementScalarValue{}, &ScalarInvalidTextError{Pos: pos, Target: "NUMERIC"}
		}
	default:
		return statementScalarValue{}, &ScalarTypeError{
			Pos: pos, Operation: "cast to numeric", Left: valueTypeOfScalar(left.value), Right: TypeAny,
		}
	}
	start := len(*arena)
	var err error
	*arena, _, err = r.decimal.binary(sqlScalarAdd, number, zeroNumberBytes, pos, *arena, budget)
	if err != nil {
		return statementScalarValue{}, scalarCastNumericError(pos, err)
	}
	return statementScalarValue{value: classifyComputedNumber((*arena)[start:])}, nil
}

func scalarCastNumericError(pos int, err error) error {
	var bounded *ScalarNumericRangeError
	if errors.As(err, &bounded) {
		return &ScalarNumericRangeError{
			Pos: pos, Operation: "cast to numeric", Requested: bounded.Requested, Limit: bounded.Limit,
		}
	}
	var budget *ScalarAggregateBudgetError
	if errors.As(err, &budget) {
		return &ScalarAggregateBudgetError{Pos: pos, Operation: "cast to numeric", Err: budget.Err}
	}
	return err
}

func castScalarJSON(
	pos int,
	left statementScalarValue,
	canonicalJSONB bool,
	arena *[]byte,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
) (statementScalarValue, error) {
	// exact marks a value already admitted by CAST AS JSON. In particular, a
	// JSON string's semantic scalar kind is kindString, but casting json to json
	// is identity: reparsing its decoded contents as SQL text would reject
	// CAST(CAST('"x"' AS JSON) AS JSON) and lose authored escapes.
	if left.exact && !canonicalJSONB {
		return left, nil
	}
	if left.value.kind != kindString {
		if canonicalJSONB && left.value.kind == kindContainer && len(left.value.raw) > 0 {
			start := len(*arena)
			*arena = appendCanonicalJSONB(*arena, left.value.raw)
			end := len(*arena)
			raw := (*arena)[start:end:end]
			value := scalar{kind: kindContainer, raw: raw}
			return statementScalarValue{value: value, cell: cellFromScalar(value), exact: true}, nil
		}
		return left, nil
	}
	text := trimSQLSpace(left.value.sval)
	rawText := byteview.Bytes(text)
	if len(rawText) == 0 || vibejson.Validate(rawText) != nil {
		return statementScalarValue{}, &ScalarInvalidTextError{Pos: pos, Target: "JSON"}
	}
	charge := saturatedProduct(int64(len(rawText)), 2)
	if err := intermediate.reserve("scalar CAST JSON workspace", charge); err != nil {
		return statementScalarValue{}, err
	}
	*intermediateCharge = saturatedBytes(*intermediateCharge, charge)

	// Copy the exact JSON spelling into this row's arena, then reserve enough
	// capacity for worst-case string unescaping before classifying it. The
	// second append is capacity-only and is discarded; reconstructing raw by
	// offsets keeps it valid if either append grows the arena.
	start := len(*arena)
	if canonicalJSONB {
		*arena = appendCanonicalJSONB(*arena, rawText)
	} else {
		*arena = append(*arena, rawText...)
	}
	end := len(*arena)
	if cap(*arena)-end < len(rawText) {
		*arena = append(*arena, rawText...)
		*arena = (*arena)[:end]
	}
	raw := (*arena)[start:end:end]
	value := classifyRawInto(vibejson.RawValue{Src: raw}, arena)
	return statementScalarValue{value: value, cell: cellFromScalar(value), exact: true}, nil
}

// castScalarArray converts a PostgreSQL array text literal ('{}', '{a,b}',
// '{"a,b","c\"d"}') or JSON array text ('[]', '["a","b"]') into a JSON array
// value stored in *arena with zero heap allocations on warm runs.
func castScalarArray(
	pos int,
	left statementScalarValue,
	arena *[]byte,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
) (statementScalarValue, error) {
	if left.value.kind == kindContainer && len(left.value.raw) > 0 && left.value.raw[0] == '[' {
		return left, nil
	}
	if left.value.kind != kindString {
		return statementScalarValue{}, &ScalarTypeError{
			Pos: pos, Operation: "cast to array", Left: valueTypeOfScalar(left.value), Right: TypeAny,
		}
	}
	text := trimSQLSpace(left.value.sval)
	if len(text) < 2 {
		return statementScalarValue{}, &ScalarInvalidTextError{Pos: pos, Target: "ARRAY"}
	}
	// Accept JSON array syntax directly when already formatted as '[...]'.
	if text[0] == '[' && text[len(text)-1] == ']' {
		return castScalarJSON(pos, left, false, arena, intermediate, intermediateCharge)
	}
	if text[0] != '{' || text[len(text)-1] != '}' {
		return statementScalarValue{}, &ScalarInvalidTextError{Pos: pos, Target: "ARRAY"}
	}
	charge := saturatedProduct(int64(len(text))+2, 2)
	if err := intermediate.reserve("scalar CAST ARRAY workspace", charge); err != nil {
		return statementScalarValue{}, err
	}
	*intermediateCharge = saturatedBytes(*intermediateCharge, charge)

	inner := text[1 : len(text)-1]
	start := len(*arena)
	badArray := func() (statementScalarValue, error) {
		*arena = (*arena)[:start]
		return statementScalarValue{}, &ScalarInvalidTextError{Pos: pos, Target: "ARRAY"}
	}
	*arena = append(*arena, '[')
	if len(trimSQLSpace(inner)) > 0 {
		first := true
		for i := 0; i < len(inner); {
			if !first {
				*arena = append(*arena, ',')
			}
			first = false
			for i < len(inner) && isASCIISpace(inner[i]) {
				i++
			}
			if i >= len(inner) {
				return badArray()
			}
			if inner[i] == '"' {
				i++
				*arena = append(*arena, '"')
				closed := false
				for i < len(inner) {
					c := inner[i]
					if c == '\\' && i+1 < len(inner) {
						i++
						c = inner[i]
						*arena = appendJSONEscapedByte(*arena, c)
						i++
						continue
					}
					if c == '"' {
						i++
						closed = true
						break
					}
					*arena = appendJSONEscapedByte(*arena, c)
					i++
				}
				if !closed {
					return badArray()
				}
				*arena = append(*arena, '"')
				for i < len(inner) && isASCIISpace(inner[i]) {
					i++
				}
				if i < len(inner) {
					if inner[i] != ',' || i+1 >= len(inner) {
						return badArray()
					}
					i++
				}
				continue
			}
			elemStart := i
			for i < len(inner) && inner[i] != ',' {
				i++
			}
			elem := trimSQLSpace(inner[elemStart:i])
			if len(elem) == 0 {
				return badArray()
			}
			if i < len(inner) && inner[i] == ',' {
				i++
				if i >= len(inner) {
					return badArray()
				}
			}
			if len(elem) == 4 &&
				(elem[0]|0x20) == 'n' && (elem[1]|0x20) == 'u' &&
				(elem[2]|0x20) == 'l' && (elem[3]|0x20) == 'l' {
				*arena = append(*arena, "null"...)
			} else {
				*arena = append(*arena, '"')
				for k := 0; k < len(elem); k++ {
					*arena = appendJSONEscapedByte(*arena, elem[k])
				}
				*arena = append(*arena, '"')
			}
		}
	}
	*arena = append(*arena, ']')
	end := len(*arena)
	raw := (*arena)[start:end:end]
	value := classifyRawInto(vibejson.RawValue{Src: raw}, arena)
	return statementScalarValue{value: value, cell: cellFromScalar(value), exact: true}, nil
}

func appendJSONEscapedByte(dst []byte, c byte) []byte {
	return sqljson.AppendEscapedByte(dst, c)
}

// evalScalarSubscript evaluates PostgreSQL 1-based array subscripting expr[idx]
// over JSON arrays (or PostgreSQL array text literals) with zero allocations.
func evalScalarSubscript(
	left, right statementScalarValue,
	arena *[]byte,
) (statementScalarValue, error) {
	if left.isNull() || right.isNull() {
		return nullScalarValue(), nil
	}
	var idx int64
	switch {
	case right.value.kind == kindNumber && right.value.isInt:
		idx = right.value.ival
	case right.value.kind == kindNumber && len(right.value.num) > 0:
		v, ok := parseASCIIInt64(right.value.num)
		if !ok {
			return nullScalarValue(), nil
		}
		idx = v
	default:
		return statementScalarValue{}, &ScalarTypeError{
			Operation: "array subscript",
			Left:      valueTypeOfScalar(left.value),
			Right:     valueTypeOfScalar(right.value),
		}
	}
	if idx < 1 {
		return nullScalarValue(), nil
	}
	raw := left.value.raw
	if len(raw) == 0 && (left.direct || left.exact) {
		raw = left.cell.raw
	}
	if len(raw) == 0 && left.value.kind == kindString {
		s := trimSQLSpace(left.value.sval)
		if len(s) >= 2 && s[0] == '[' && s[len(s)-1] == ']' {
			raw = byteview.Bytes(s)
		}
	}
	if len(raw) < 2 || raw[0] != '[' {
		return nullScalarValue(), nil
	}
	target := idx - 1
	var found vibejson.RawValue
	hasFound := false
	_ = vibejson.EachArray(raw, func(i int, elem vibejson.RawValue) error {
		if int64(i) == target {
			found = elem
			hasFound = true
		}
		return nil
	})
	if !hasFound || len(found.Src) == 0 {
		return nullScalarValue(), nil
	}
	val := classifyRawInto(found, arena)
	return statementScalarValue{value: val, cell: cellFromScalar(val), exact: val.kind == kindContainer}, nil
}

func trimSQLSpace(text string) string {
	return sqldecimal.TrimSQLSpace(text)
}

// appendSQLNumeric accepts the exact decimal grammar SQL users expect from a
// text cast (optional sign, either side of '.', optional exponent), and emits
// a JSON-number spelling for the executor's exact decimal kernel. It strips
// only syntax JSON forbids: a leading plus, redundant integer leading zeroes,
// and an empty fractional side in "1.". No value passes through float64.
func appendSQLNumeric(dst []byte, text string) ([]byte, []byte, bool) {
	return sqldecimal.AppendSQLNumeric(dst, text)
}
