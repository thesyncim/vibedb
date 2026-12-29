package query

import (
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/internal/pginput"
	sqlast "github.com/thesyncim/vibedb/sql"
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
					start := len(*arena)
					if sourceNode.sqlType == sqlast.SQLTypeFloat4 {
						*arena = pginput.AppendFloat4(*arena, float32(v))
					} else {
						*arena = pginput.AppendFloat8(*arena, v)
					}
					return arenaStringValue(arena, start), nil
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
		if node.cast == sqlast.ScalarCastText && node.sqlType == sqlast.SQLTypeBPChar && out.value.kind == kindString {
			s := out.value.sval
			if n := int(node.typeMod); n > 0 {
				s = truncateRunes(s, n)
			}
			s = trimRightASCIISpace(s)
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
		return castScalarArray(node.pos, left, arena, intermediate, intermediateCharge)
	default:
		return statementScalarValue{}, fmt.Errorf("query: invalid scalar CAST target %d", node.cast)
	}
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
				*arena = (*arena)[:start]
				return statementScalarValue{}, &ScalarInvalidTextError{Pos: pos, Target: "ARRAY"}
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
					*arena = (*arena)[:start]
					return statementScalarValue{}, &ScalarInvalidTextError{Pos: pos, Target: "ARRAY"}
				}
				*arena = append(*arena, '"')
				for i < len(inner) && isASCIISpace(inner[i]) {
					i++
				}
				if i < len(inner) {
					if inner[i] != ',' {
						*arena = (*arena)[:start]
						return statementScalarValue{}, &ScalarInvalidTextError{Pos: pos, Target: "ARRAY"}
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
			if i < len(inner) && inner[i] == ',' {
				i++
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
	switch c {
	case '"':
		return append(dst, '\\', '"')
	case '\\':
		return append(dst, '\\', '\\')
	case '\b':
		return append(dst, '\\', 'b')
	case '\f':
		return append(dst, '\\', 'f')
	case '\n':
		return append(dst, '\\', 'n')
	case '\r':
		return append(dst, '\\', 'r')
	case '\t':
		return append(dst, '\\', 't')
	default:
		if c < 0x20 {
			const hex = "0123456789abcdef"
			return append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0x0f])
		}
		return append(dst, c)
	}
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
	target := int(idx - 1)
	var found vibejson.RawValue
	hasFound := false
	_ = vibejson.EachArray(raw, func(i int, elem vibejson.RawValue) error {
		if i == target {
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
	start, end := 0, len(text)
	for start < end && isASCIISpace(text[start]) {
		start++
	}
	for end > start && isASCIISpace(text[end-1]) {
		end--
	}
	return text[start:end]
}

// appendSQLNumeric accepts the exact decimal grammar SQL users expect from a
// text cast (optional sign, either side of '.', optional exponent), and emits
// a JSON-number spelling for the executor's exact decimal kernel. It strips
// only syntax JSON forbids: a leading plus, redundant integer leading zeroes,
// and an empty fractional side in "1.". No value passes through float64.
func appendSQLNumeric(dst []byte, text string) ([]byte, []byte, bool) {
	text = trimSQLSpace(text)
	if len(text) == 0 {
		return dst, nil, false
	}
	i, negative := 0, false
	if text[i] == '+' || text[i] == '-' {
		negative = text[i] == '-'
		i++
	}
	intStart := i
	for i < len(text) && text[i] >= '0' && text[i] <= '9' {
		i++
	}
	intEnd := i
	fracStart, fracEnd := i, i
	if i < len(text) && text[i] == '.' {
		i++
		fracStart = i
		for i < len(text) && text[i] >= '0' && text[i] <= '9' {
			i++
		}
		fracEnd = i
	}
	if intStart == intEnd && fracStart == fracEnd {
		return dst, nil, false
	}
	expStart, expEnd := i, i
	if i < len(text) && (text[i] == 'e' || text[i] == 'E') {
		expStart = i
		i++
		if i < len(text) && (text[i] == '+' || text[i] == '-') {
			i++
		}
		digits := i
		for i < len(text) && text[i] >= '0' && text[i] <= '9' {
			i++
		}
		if i == digits {
			return dst, nil, false
		}
		expEnd = i
	}
	if i != len(text) {
		return dst, nil, false
	}

	start := len(dst)
	if negative {
		dst = append(dst, '-')
	}
	for intEnd-intStart > 1 && text[intStart] == '0' {
		intStart++
	}
	if intStart == intEnd {
		dst = append(dst, '0')
	} else {
		dst = append(dst, text[intStart:intEnd]...)
	}
	if fracStart != fracEnd {
		dst = append(dst, '.')
		dst = append(dst, text[fracStart:fracEnd]...)
	}
	if expEnd != expStart {
		dst = append(dst, text[expStart:expEnd]...)
	}
	return dst, dst[start:len(dst):len(dst)], true
}
