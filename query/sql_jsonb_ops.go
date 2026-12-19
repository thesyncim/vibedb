package query

import (
	"fmt"
	"math"
	"strconv"
	"time"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

func isJSONReturningFunc(name string) bool {
	switch name {
	case "json_build_object", "jsonb_build_object",
		"json_build_array", "jsonb_build_array",
		"to_json", "to_jsonb",
		"json_extract_path", "jsonb_extract_path",
		"json_strip_nulls", "jsonb_strip_nulls",
		"json_set", "jsonb_set":
		return true
	default:
		return false
	}
}

func isTimestampReturningFunc(name string) bool {
	return timestampReturningFuncKind(name) != sqlast.TimestampTypeNone
}

func timestampReturningFuncKind(name string) sqlast.TimestampTypeKind {
	switch name {
	case "now", "current_timestamp", "transaction_timestamp",
		"clock_timestamp", "statement_timestamp",
		"to_timestamp", "make_timestamptz":
		return sqlast.TimestampTypeWithTZ
	case "make_timestamp", "localtimestamp":
		return sqlast.TimestampTypeNoTZ
	default:
		return sqlast.TimestampTypeNone
	}
}

func firstNonSpaceByte(raw []byte) byte {
	for _, b := range raw {
		if !isASCIISpace(b) {
			return b
		}
	}
	return 0
}

// evalJSONBConcat implements PostgreSQL 16 JSONB concatenation (jsonb || jsonb):
//   - object || object: shallow merge (right keys overwrite left keys)
//   - array || array: concatenate elements
//   - array || non-array: append element to array
//   - non-array || array: prepend element to array
//   - non-array || non-array (not both objects): 2-element array [left, right]
func evalJSONBConcat(
	left, right statementScalarValue,
	arena *[]byte,
	intermediate *intermediateBudget,
	charge *int64,
) (statementScalarValue, error) {
	const resource = "scalar jsonb concatenation workspace"
	leftRaw, err := scalarJSONBytesBounded(left, arena, intermediate, charge, resource)
	if err != nil {
		return statementScalarValue{}, err
	}
	rightRaw, err := scalarJSONBytesBounded(right, arena, intermediate, charge, resource)
	if err != nil {
		return statementScalarValue{}, err
	}
	lf := firstNonSpaceByte(leftRaw)
	rf := firstNonSpaceByte(rightRaw)

	if lf == '{' && rf == '{' {
		type kv struct {
			k string
			v vibejson.RawValue
		}
		var merged []kv
		indexByKey := make(map[string]int)
		var outNeed int64 = 2
		const entryOverhead int64 = 64

		addEntry := func(k string, v vibejson.RawValue) error {
			if idx, exists := indexByKey[k]; exists {
				// Overwrite in place, preserving key position and accounting any size delta.
				oldLen := int64(len(merged[idx].v.Bytes()))
				newLen := int64(len(v.Bytes()))
				if newLen > oldLen {
					outNeed = saturatedBytes(outNeed, newLen-oldLen)
				}
				merged[idx].v = v
				return nil
			}
			if err := reserveScalarArena(intermediate, charge, arena, entryOverhead, resource); err != nil {
				return err
			}
			indexByKey[k] = len(merged)
			merged = append(merged, kv{k: k, v: v})
			entryBytes := saturatedBytes(saturatedBytes(jsonStringEncodedLen(k), int64(len(v.Bytes()))), 2)
			outNeed = saturatedBytes(outNeed, entryBytes)
			return nil
		}

		if err := vibejson.EachObject(leftRaw, func(k string, v vibejson.RawValue) error {
			return addEntry(k, v)
		}); err != nil {
			return statementScalarValue{}, fmt.Errorf("%w: invalid jsonb object: %v", ErrScalarInvalidText, err)
		}
		if err := vibejson.EachObject(rightRaw, func(k string, v vibejson.RawValue) error {
			return addEntry(k, v)
		}); err != nil {
			return statementScalarValue{}, fmt.Errorf("%w: invalid jsonb object: %v", ErrScalarInvalidText, err)
		}

		if err := reserveScalarArena(intermediate, charge, arena, outNeed, resource); err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		*arena = append(*arena, '{')
		for i, e := range merged {
			if i > 0 {
				*arena = append(*arena, ',')
			}
			*arena = appendJSONString(*arena, e.k)
			*arena = append(*arena, ':')
			*arena = append(*arena, e.v.Bytes()...)
		}
		*arena = append(*arena, '}')
		return arenaJSONValueBounded(arena, start, intermediate, charge, resource)
	}

	need := saturatedBytes(saturatedBytes(int64(len(leftRaw)), int64(len(rightRaw))), 8)
	if err := reserveScalarArena(intermediate, charge, arena, need, resource); err != nil {
		return statementScalarValue{}, err
	}
	start := len(*arena)
	*arena = append(*arena, '[')
	wrote := false
	appendVal := func(v []byte) {
		if wrote {
			*arena = append(*arena, ',')
		}
		*arena = append(*arena, v...)
		wrote = true
	}
	if lf == '[' {
		if err := vibejson.EachArray(leftRaw, func(_ int, v vibejson.RawValue) error {
			appendVal(v.Bytes())
			return nil
		}); err != nil {
			return statementScalarValue{}, fmt.Errorf("%w: invalid jsonb array: %v", ErrScalarInvalidText, err)
		}
	} else {
		appendVal(leftRaw)
	}
	if rf == '[' {
		if err := vibejson.EachArray(rightRaw, func(_ int, v vibejson.RawValue) error {
			appendVal(v.Bytes())
			return nil
		}); err != nil {
			return statementScalarValue{}, fmt.Errorf("%w: invalid jsonb array: %v", ErrScalarInvalidText, err)
		}
	} else {
		appendVal(rightRaw)
	}
	*arena = append(*arena, ']')
	return arenaJSONValueBounded(arena, start, intermediate, charge, resource)
}

// evalJSONBDelete implements PostgreSQL 16 JSONB subtraction:
//   - jsonb_array - integer: deletes the 0-based (or negative from end) element
//   - jsonb_object - text: deletes the named key
//   - jsonb_array - text: deletes all matching string elements
//   - jsonb - text[]: deletes all named keys (object) or matching string elements (array)
func evalJSONBDelete(
	pos int,
	left, right statementScalarValue,
	arena *[]byte,
	intermediate *intermediateBudget,
	charge *int64,
) (statementScalarValue, error) {
	const resource = "scalar jsonb delete workspace"
	leftRaw, err := scalarJSONBytesBounded(left, arena, intermediate, charge, resource)
	if err != nil {
		return statementScalarValue{}, err
	}
	lf := firstNonSpaceByte(leftRaw)
	if lf != '[' && lf != '{' {
		return statementScalarValue{}, &ScalarTypeError{
			Pos: pos, Operation: "subtraction",
			Left: valueTypeOfScalar(left.value), Right: valueTypeOfScalar(right.value),
		}
	}

	need := saturatedBytes(int64(len(leftRaw)), 4)
	if err := reserveScalarArena(intermediate, charge, arena, need, resource); err != nil {
		return statementScalarValue{}, err
	}

	switch right.value.kind {
	case kindNumber:
		if lf != '[' {
			return statementScalarValue{}, &ScalarTypeError{
				Pos: pos, Operation: "subtraction",
				Left: valueTypeOfScalar(left.value), Right: valueTypeOfScalar(right.value),
			}
		}
		var idx int64
		if right.value.isInt {
			idx = right.value.ival
		} else {
			n, err := requireInt64Arg("-", right)
			if err != nil {
				return statementScalarValue{}, &ScalarTypeError{
					Pos: pos, Operation: "subtraction",
					Left: valueTypeOfScalar(left.value), Right: valueTypeOfScalar(right.value),
				}
			}
			idx = n
		}
		var count int64
		if err := vibejson.EachArray(leftRaw, func(_ int, _ vibejson.RawValue) error {
			count++
			return nil
		}); err != nil {
			return statementScalarValue{}, fmt.Errorf("%w: invalid jsonb array: %v", ErrScalarInvalidText, err)
		}
		target := idx
		if target < 0 {
			target = count + target
		}
		start := len(*arena)
		*arena = append(*arena, '[')
		wrote := false
		if err := vibejson.EachArray(leftRaw, func(i int, v vibejson.RawValue) error {
			if int64(i) == target {
				return nil
			}
			if wrote {
				*arena = append(*arena, ',')
			}
			*arena = append(*arena, v.Bytes()...)
			wrote = true
			return nil
		}); err != nil {
			return statementScalarValue{}, fmt.Errorf("%w: invalid jsonb array: %v", ErrScalarInvalidText, err)
		}
		*arena = append(*arena, ']')
		return arenaJSONValueBounded(arena, start, intermediate, charge, resource)

	case kindString:
		return evalJSONBDeleteKeys(lf, leftRaw, map[string]struct{}{right.value.sval: {}}, arena, intermediate, charge, resource)

	case kindContainer:
		rightRaw, err := scalarJSONBytesBounded(right, arena, intermediate, charge, resource)
		if err != nil {
			return statementScalarValue{}, err
		}
		if firstNonSpaceByte(rightRaw) != '[' {
			return statementScalarValue{}, &ScalarTypeError{
				Pos: pos, Operation: "subtraction",
				Left: valueTypeOfScalar(left.value), Right: valueTypeOfScalar(right.value),
			}
		}
		keys := make(map[string]struct{})
		var keyBuf []byte
		if err := vibejson.EachArray(rightRaw, func(_ int, v vibejson.RawValue) error {
			if v.Kind() == document.Null {
				return nil
			}
			if v.Kind() != document.String {
				return ErrScalarType
			}
			var ok bool
			var decErr error
			keyBuf, ok, decErr = v.AppendText(keyBuf[:0])
			if !ok || decErr != nil {
				return ErrScalarType
			}
			keys[string(keyBuf)] = struct{}{}
			return nil
		}); err != nil {
			return statementScalarValue{}, &ScalarTypeError{
				Pos: pos, Operation: "subtraction",
				Left: valueTypeOfScalar(left.value), Right: valueTypeOfScalar(right.value),
			}
		}
		return evalJSONBDeleteKeys(lf, leftRaw, keys, arena, intermediate, charge, resource)

	default:
		return statementScalarValue{}, &ScalarTypeError{
			Pos: pos, Operation: "subtraction",
			Left: valueTypeOfScalar(left.value), Right: valueTypeOfScalar(right.value),
		}
	}
}

func evalJSONBDeleteKeys(
	lf byte,
	leftRaw []byte,
	keys map[string]struct{},
	arena *[]byte,
	intermediate *intermediateBudget,
	charge *int64,
	resource string,
) (statementScalarValue, error) {
	if lf == '{' {
		// Reserve accurately for re-escaped keys + values before writing into arena.
		var outNeed int64 = 2
		if err := vibejson.EachObject(leftRaw, func(k string, v vibejson.RawValue) error {
			if _, drop := keys[k]; drop {
				return nil
			}
			outNeed = saturatedBytes(outNeed, saturatedBytes(saturatedBytes(jsonStringEncodedLen(k), int64(len(v.Bytes()))), 2))
			return nil
		}); err != nil {
			return statementScalarValue{}, fmt.Errorf("%w: invalid jsonb object: %v", ErrScalarInvalidText, err)
		}
		if err := reserveScalarArena(intermediate, charge, arena, outNeed, resource); err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		*arena = append(*arena, '{')
		wrote := false
		if err := vibejson.EachObject(leftRaw, func(k string, v vibejson.RawValue) error {
			if _, drop := keys[k]; drop {
				return nil
			}
			if wrote {
				*arena = append(*arena, ',')
			}
			*arena = appendJSONString(*arena, k)
			*arena = append(*arena, ':')
			*arena = append(*arena, v.Bytes()...)
			wrote = true
			return nil
		}); err != nil {
			return statementScalarValue{}, fmt.Errorf("%w: invalid jsonb object: %v", ErrScalarInvalidText, err)
		}
		*arena = append(*arena, '}')
		return arenaJSONValueBounded(arena, start, intermediate, charge, resource)
	}

	start := len(*arena)
	*arena = append(*arena, '[')
	wrote := false
	var elemBuf []byte
	if err := vibejson.EachArray(leftRaw, func(_ int, v vibejson.RawValue) error {
		if v.Kind() == document.String {
			var ok bool
			var decErr error
			elemBuf, ok, decErr = v.AppendText(elemBuf[:0])
			if ok && decErr == nil {
				if _, drop := keys[string(elemBuf)]; drop {
					return nil
				}
			}
		}
		if wrote {
			*arena = append(*arena, ',')
		}
		*arena = append(*arena, v.Bytes()...)
		wrote = true
		return nil
	}); err != nil {
		return statementScalarValue{}, fmt.Errorf("%w: invalid jsonb array: %v", ErrScalarInvalidText, err)
	}
	*arena = append(*arena, ']')
	return arenaJSONValueBounded(arena, start, intermediate, charge, resource)
}

func scalarNumberToFloat64(v scalar) (float64, bool) {
	if v.kind != kindNumber {
		return 0, false
	}
	if v.isInt {
		return float64(v.ival), true
	}
	f, err := strconv.ParseFloat(byteview.String(v.num), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

// evalIntervalScale scales a PostgreSQL interval string by factor (multiply)
// or divides it directly by factor (divide=true, matching PostgreSQL's
// interval_div so e.g. INTERVAL '49 days' / 49 yields exact 1 day instead of
// losing precision through 49 * (1.0/49)). Sub-day duration is rounded to
// PostgreSQL's microsecond interval resolution.
func evalIntervalScale(arena *[]byte, intervalStr string, factor float64, divide bool) (scalar, bool) {
	if math.IsNaN(factor) || math.IsInf(factor, 0) {
		return scalar{}, false
	}
	if divide && factor == 0 {
		return scalar{}, false
	}
	years, months, days, dur, ok := parsePGInterval(intervalStr)
	if !ok {
		return scalar{}, false
	}

	var totalMonthsF, totalDaysF, durF float64
	if divide {
		totalMonthsF = float64(years*12+months) / factor
	} else {
		totalMonthsF = float64(years*12+months) * factor
	}
	if math.IsNaN(totalMonthsF) || math.IsInf(totalMonthsF, 0) ||
		totalMonthsF > float64(math.MaxInt32) || totalMonthsF < float64(math.MinInt32) {
		return scalar{}, false
	}
	totalMonths := math.Trunc(totalMonthsF)
	fracMonths := totalMonthsF - totalMonths

	if divide {
		totalDaysF = float64(days)/factor + fracMonths*30.0
	} else {
		totalDaysF = float64(days)*factor + fracMonths*30.0
	}
	if math.IsNaN(totalDaysF) || math.IsInf(totalDaysF, 0) ||
		totalDaysF > float64(math.MaxInt32) || totalDaysF < float64(math.MinInt32) {
		return scalar{}, false
	}
	totalDays := math.Trunc(totalDaysF)
	fracDays := totalDaysF - totalDays

	if divide {
		durF = float64(dur)/factor + fracDays*float64(24*time.Hour)
	} else {
		durF = float64(dur)*factor + fracDays*float64(24*time.Hour)
	}
	const maxDurUsec = float64(math.MaxInt64 / int64(time.Microsecond))
	usecF := math.Round(durF / float64(time.Microsecond))
	if math.IsNaN(usecF) || math.IsInf(usecF, 0) || usecF > maxDurUsec || usecF < -maxDurUsec {
		return scalar{}, false
	}

	scaledTotalMonths := int(totalMonths)
	scaledYears := scaledTotalMonths / 12
	scaledMonths := scaledTotalMonths % 12
	scaledDays := int(totalDays)
	scaledDur := time.Duration(int64(usecF)) * time.Microsecond
	return formatPGIntervalScalar(arena, scaledYears, scaledMonths, scaledDays, scaledDur), true
}

func formatPGIntervalScalar(arena *[]byte, years, months, days int, dur time.Duration) scalar {
	start := len(*arena)
	wrote := false
	appendPart := func(val int64, unit string) {
		if wrote {
			*arena = append(*arena, ' ')
		}
		*arena = strconv.AppendInt(*arena, val, 10)
		*arena = append(*arena, ' ')
		*arena = append(*arena, unit...)
		wrote = true
	}
	if years != 0 {
		appendPart(int64(years), "years")
	}
	if months != 0 {
		appendPart(int64(months), "months")
	}
	if days != 0 {
		appendPart(int64(days), "days")
	}
	if dur != 0 {
		switch {
		case dur%time.Second == 0:
			appendPart(int64(dur/time.Second), "seconds")
		case dur%time.Millisecond == 0:
			appendPart(int64(dur/time.Millisecond), "milliseconds")
		default:
			appendPart(int64(dur/time.Microsecond), "microseconds")
		}
	}
	if !wrote {
		*arena = append(*arena, "0 seconds"...)
	}
	return scalar{kind: kindString, sval: byteview.String((*arena)[start:len(*arena):len(*arena)])}
}
