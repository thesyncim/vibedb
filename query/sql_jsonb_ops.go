package query

import (
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pginput"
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
		const (
			concatStackCap = 64
			concatHashSize = 128 // power of two, >= 2*concatStackCap
			concatHashMask = concatHashSize - 1
		)
		var (
			mergedStack [concatStackCap]kv
			hashStack   [concatHashSize]uint16 // 1-based index into merged, 0 = empty
			merged      = mergedStack[:0]
			useMap      bool
			indexByKey  bytemap.Table[uint32]
			outNeed     int64 = 2
		)
		const entryOverhead int64 = 64

		hashKey := func(k string) uint32 {
			h := uint32(2166136261)
			for i := 0; i < len(k); i++ {
				h ^= uint32(k[i])
				h *= 16777619
			}
			h ^= h >> 16
			return h
		}

		addEntry := func(k string, v vibejson.RawValue) error {
			idx := -1
			if useMap {
				if existing, exists := indexByKey.GetString(k); exists {
					idx = int(existing)
				}
			} else if len(merged) >= 8 {
				slot := hashKey(k) & concatHashMask
				for {
					entry := hashStack[slot]
					if entry == 0 {
						break
					}
					if merged[entry-1].k == k {
						idx = int(entry - 1)
						break
					}
					slot = (slot + 1) & concatHashMask
				}
			} else {
				for i := range merged {
					if merged[i].k == k {
						idx = i
						break
					}
				}
			}
			if idx >= 0 {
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
			pos := len(merged)
			merged = append(merged, kv{k: k, v: v})
			if useMap {
				indexByKey.PutString(k, uint32(pos))
			} else if len(merged) > concatStackCap {
				useMap = true
				indexByKey.Reserve(len(merged) * 2)
				for i := range merged {
					indexByKey.PutString(merged[i].k, uint32(i))
				}
			} else if len(merged) == 8 {
				for i := range merged {
					slot := hashKey(merged[i].k) & concatHashMask
					for hashStack[slot] != 0 {
						slot = (slot + 1) & concatHashMask
					}
					hashStack[slot] = uint16(i + 1)
				}
			} else if len(merged) > 8 {
				slot := hashKey(k) & concatHashMask
				for hashStack[slot] != 0 {
					slot = (slot + 1) & concatHashMask
				}
				hashStack[slot] = uint16(pos + 1)
			}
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
		target := idx
		if target < 0 {
			var count int64
			if err := vibejson.EachArray(leftRaw, func(_ int, _ vibejson.RawValue) error {
				count++
				return nil
			}); err != nil {
				return statementScalarValue{}, fmt.Errorf("%w: invalid jsonb array: %v", ErrScalarInvalidText, err)
			}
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
		ks := jsonbKeySet{single: right.value.sval, hasSingle: true}
		return evalJSONBDeleteKeys(lf, leftRaw, &ks, arena, intermediate, charge, resource)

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
		var ks jsonbKeySet
		var keyStack [64]byte
		keyBuf := keyStack[:0]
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
			ks.addBytes(keyBuf)
			return nil
		}); err != nil {
			return statementScalarValue{}, &ScalarTypeError{
				Pos: pos, Operation: "subtraction",
				Left: valueTypeOfScalar(left.value), Right: valueTypeOfScalar(right.value),
			}
		}
		return evalJSONBDeleteKeys(lf, leftRaw, &ks, arena, intermediate, charge, resource)

	default:
		return statementScalarValue{}, &ScalarTypeError{
			Pos: pos, Operation: "subtraction",
			Left: valueTypeOfScalar(left.value), Right: valueTypeOfScalar(right.value),
		}
	}
}

type jsonbInlineKey struct {
	off uint16
	len uint16
}

type jsonbKeySet struct {
	single     string
	hasSingle  bool
	inlineBuf  [256]byte
	inlineUsed int
	inlineKeys [16]jsonbInlineKey
	inlineLen  int
	inlineHash [32]uint8 // 1-based index into inlineKeys, 0 = empty (used when inlineLen > 4)
	useSet     bool
	set        bytemap.Set
}

func jsonbKeyHash(b []byte) uint32 {
	h := uint32(2166136261)
	for i := 0; i < len(b); i++ {
		h ^= uint32(b[i])
		h *= 16777619
	}
	return h ^ (h >> 16)
}

func jsonbKeyHashString(s string) uint32 {
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h ^ (h >> 16)
}

func (ks *jsonbKeySet) addBytes(b []byte) {
	if !ks.useSet {
		if ks.hasBytes(b) {
			return
		}
		if ks.inlineLen < len(ks.inlineKeys) && ks.inlineUsed+len(b) <= len(ks.inlineBuf) {
			off := ks.inlineUsed
			copy(ks.inlineBuf[off:], b)
			ks.inlineUsed += len(b)
			idx := ks.inlineLen
			ks.inlineKeys[idx] = jsonbInlineKey{off: uint16(off), len: uint16(len(b))}
			ks.inlineLen++
			if ks.inlineLen == 5 {
				for i := range ks.inlineLen {
					e := ks.inlineKeys[i]
					slot := jsonbKeyHash(ks.inlineBuf[e.off:e.off+e.len]) & 31
					for ks.inlineHash[slot] != 0 {
						slot = (slot + 1) & 31
					}
					ks.inlineHash[slot] = uint8(i + 1)
				}
			} else if ks.inlineLen > 5 {
				slot := jsonbKeyHash(b) & 31
				for ks.inlineHash[slot] != 0 {
					slot = (slot + 1) & 31
				}
				ks.inlineHash[slot] = uint8(idx + 1)
			}
			return
		}
		ks.useSet = true
		ks.set.Reserve(ks.inlineLen + 8)
		for i := range ks.inlineLen {
			e := ks.inlineKeys[i]
			ks.set.Add(ks.inlineBuf[e.off : e.off+e.len])
		}
	}
	ks.set.Add(b)
}

func (ks *jsonbKeySet) empty() bool {
	return !ks.hasSingle && ks.inlineLen == 0 && !ks.useSet
}

func (ks *jsonbKeySet) hasString(k string) bool {
	if ks.hasSingle {
		return ks.single == k
	}
	if ks.useSet {
		return ks.set.HasString(k)
	}
	if ks.inlineLen >= 5 {
		slot := jsonbKeyHashString(k) & 31
		for {
			entry := ks.inlineHash[slot]
			if entry == 0 {
				return false
			}
			e := ks.inlineKeys[entry-1]
			if len(k) == int(e.len) && string(ks.inlineBuf[e.off:e.off+e.len]) == k {
				return true
			}
			slot = (slot + 1) & 31
		}
	}
	for i := range ks.inlineLen {
		e := ks.inlineKeys[i]
		if len(k) == int(e.len) && string(ks.inlineBuf[e.off:e.off+e.len]) == k {
			return true
		}
	}
	return false
}

func (ks *jsonbKeySet) hasBytes(b []byte) bool {
	if ks.hasSingle {
		return ks.single == byteview.String(b)
	}
	if ks.useSet {
		return ks.set.Has(b)
	}
	if ks.inlineLen >= 5 {
		slot := jsonbKeyHash(b) & 31
		for {
			entry := ks.inlineHash[slot]
			if entry == 0 {
				return false
			}
			e := ks.inlineKeys[entry-1]
			if len(b) == int(e.len) && string(ks.inlineBuf[e.off:e.off+e.len]) == byteview.String(b) {
				return true
			}
			slot = (slot + 1) & 31
		}
	}
	for i := range ks.inlineLen {
		e := ks.inlineKeys[i]
		if len(b) == int(e.len) && string(ks.inlineBuf[e.off:e.off+e.len]) == byteview.String(b) {
			return true
		}
	}
	return false
}

func evalJSONBDeleteKeys(
	lf byte,
	leftRaw []byte,
	keys *jsonbKeySet,
	arena *[]byte,
	intermediate *intermediateBudget,
	charge *int64,
	resource string,
) (statementScalarValue, error) {
	if lf == '{' {
		// Single-pass emit: evalJSONBDelete already reserved len(leftRaw)+4,
		// which covers standard RFC 8259 objects. Track remaining slack and
		// charge any re-escaping expansion before appending.
		slack := saturatedBytes(int64(len(leftRaw)), 4) - 2
		start := len(*arena)
		*arena = append(*arena, '{')
		wrote := false
		var budgetErr error
		if err := vibejson.EachObject(leftRaw, func(k string, v vibejson.RawValue) error {
			if keys.hasString(k) {
				return nil
			}
			entryNeed := saturatedBytes(saturatedBytes(jsonStringEncodedLen(k), int64(len(v.Bytes()))), 2)
			if entryNeed > slack {
				grow := entryNeed - slack
				if err := reserveScalarArena(intermediate, charge, arena, grow, resource); err != nil {
					budgetErr = err
					return err
				}
				slack += grow
			}
			slack -= entryNeed
			if wrote {
				*arena = append(*arena, ',')
			}
			*arena = appendJSONString(*arena, k)
			*arena = append(*arena, ':')
			*arena = append(*arena, v.Bytes()...)
			wrote = true
			return nil
		}); err != nil {
			*arena = (*arena)[:start]
			if budgetErr != nil {
				return statementScalarValue{}, budgetErr
			}
			return statementScalarValue{}, fmt.Errorf("%w: invalid jsonb object: %v", ErrScalarInvalidText, err)
		}
		*arena = append(*arena, '}')
		return arenaJSONValueBounded(arena, start, intermediate, charge, resource)
	}

	start := len(*arena)
	*arena = append(*arena, '[')
	wrote := false
	hasKeys := !keys.empty()
	var elemStack [64]byte
	elemBuf := elemStack[:0]
	if err := vibejson.EachArray(leftRaw, func(_ int, v vibejson.RawValue) error {
		if hasKeys && v.Kind() == document.String {
			var ok bool
			var decErr error
			elemBuf, ok, decErr = v.AppendText(elemBuf[:0])
			if ok && decErr == nil && keys.hasBytes(elemBuf) {
				return nil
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
	*arena = pginput.AppendInterval(*arena, pginput.Interval{
		Months: int32(years*12 + months),
		Days:   int32(days),
		Micros: int64(dur / time.Microsecond),
	})
	return scalar{kind: kindString, sval: byteview.String((*arena)[start:len(*arena):len(*arena)])}
}
