package durable

import (
	"bytes"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func fieldNameFromKeyToken(fieldKey []byte) []byte {
	if len(fieldKey) >= 4 && fieldKey[0] == '"' && fieldKey[len(fieldKey)-1] == ':' && fieldKey[len(fieldKey)-2] == '"' {
		return fieldKey[1 : len(fieldKey)-2]
	}
	return nil
}

func applyFieldDeltaInt64(oldVal int64, op FieldDeltaOp, operand int64) (int64, bool) {
	newVal := operand
	if op&FieldDeltaSetInt64 == 0 {
		newVal += oldVal
		if (oldVal^newVal)&(operand^newVal) < 0 {
			return 0, false
		}
	}
	if bits := op >> fieldDeltaBitsShift; bits != 0 {
		if spare := 64 - bits; newVal<<spare>>spare != newVal {
			return 0, false
		}
	}
	return newVal, true
}

// mutateIntFieldRow applies op to fieldKey on either a pure native VRT1 binary
// tuple (via 1-instruction fixed-offset PatchTypedTupleInt64InPlace, zero length
// change) or a canonical JSON object (via spliceCanonicalJSONIntField).
func (c *Table) mutateIntFieldRow(
	dst, oldRaw, fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
	schema *TypedTupleSchema,
) (out []byte, newVal int64, unchanged bool, ok bool) {
	if schema != nil && IsTypedTuple(oldRaw) {
		colIdx := schema.ColumnIndexBytes(fieldNameFromKeyToken(fieldKey))
		if colIdx < 0 {
			return dst, 0, false, false
		}
		oldVal, isNull, rok := ReadTypedTupleInt64(oldRaw, schema, colIdx)
		if !rok || isNull {
			return dst, 0, false, false
		}
		newVal, ok = applyFieldDeltaInt64(oldVal, op, operand)
		if !ok {
			return dst, 0, false, false
		}
		if newVal == oldVal {
			return dst, newVal, true, true
		}
		if cap(dst) < len(oldRaw) {
			dst = make([]byte, len(oldRaw))
		} else {
			dst = dst[:len(oldRaw)]
		}
		copy(dst, oldRaw)
		didPatch, patchErr := PatchTypedTupleInt64InPlace(dst, schema, colIdx, newVal)
		if patchErr != nil || !didPatch {
			return dst, 0, false, false
		}
		return dst, newVal, false, true
	}
	if cap(dst) < len(oldRaw)+24 {
		dst = make([]byte, 0, len(oldRaw)+24)
	}
	return spliceCanonicalJSONIntField(dst[:0], oldRaw, fieldKey, op, operand)
}

func findCanonicalJSONIntFieldSpan(doc, fieldKey []byte) (valStart, valEnd int, oldVal int64, ok bool) {
	n := len(doc)
	if n < 2 || doc[0] != '{' || doc[n-1] != '}' {
		return 0, 0, 0, false
	}
	i := 1
	for i < n-1 {
		keyEnd, _, valid := storeio.ScanJSONString(doc, i, n, false)
		if !valid || keyEnd >= n || doc[keyEnd] != ':' {
			return 0, 0, 0, false
		}
		valStart = keyEnd + 1
		if bytes.Equal(doc[i:valStart], fieldKey) {
			valEnd = valStart
			if valEnd >= n {
				return 0, 0, 0, false
			}
			if doc[valEnd] == '-' {
				valEnd++
			}
			digitsStart := valEnd
			for valEnd < n && doc[valEnd] >= '0' && doc[valEnd] <= '9' {
				valEnd++
			}
			if valEnd == digitsStart || valEnd >= n {
				return 0, 0, 0, false
			}
			// Reject floats, exponents, strings, booleans, nulls, or trailing tokens.
			if doc[valEnd] != ',' && doc[valEnd] != '}' {
				return 0, 0, 0, false
			}
			// Reject leading zeros (e.g. 00, -01).
			if valEnd-digitsStart > 1 && doc[digitsStart] == '0' {
				return 0, 0, 0, false
			}
			oldVal, ok = parseStrictInt64ASCII(doc[valStart:valEnd])
			if !ok {
				return 0, 0, 0, false
			}
			return valStart, valEnd, oldVal, true
		}
		// Skip non-matching value cleanly (strings with escapes, nested objects/arrays, scalars).
		next := storeio.SkipJSONValue(doc, valStart, n, false)
		if next < 0 || next >= n {
			return 0, 0, 0, false
		}
		if doc[next] == ',' {
			i = next + 1
			continue
		}
		return 0, 0, 0, false
	}
	return 0, 0, 0, false
}

func parseCanonicalJSONIntFieldValue(doc, fieldKey []byte) (int64, bool) {
	_, _, oldVal, ok := findCanonicalJSONIntFieldSpan(doc, fieldKey)
	return oldVal, ok
}

// spliceCanonicalJSONIntField locates top-level fieldKey (formatted `"name":`)
// inside a canonical JSON object, applies op to its base-10 signed int64 token,
// and appends the updated canonical object into dst with zero allocations.
// Returns spliced=false for any non-object, nested key collision, non-integer
// literal, malformed escape, or checked int64 overflow.
func spliceCanonicalJSONIntField(
	dst, doc, fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
) (out []byte, newVal int64, unchanged bool, spliced bool) {
	valStart, valEnd, oldVal, ok := findCanonicalJSONIntFieldSpan(doc, fieldKey)
	if !ok {
		return dst, 0, false, false
	}
	if newVal, ok = applyFieldDeltaInt64(oldVal, op, operand); !ok {
		return dst, 0, false, false
	}
	if newVal == oldVal {
		return dst, newVal, true, true
	}
	dst = append(dst, doc[:valStart]...)
	dst = strconv.AppendInt(dst, newVal, 10)
	dst = append(dst, doc[valEnd:]...)
	return dst, newVal, false, true
}

func parseStrictInt64ASCII(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if len(b) == 1 {
			return 0, false
		}
	}
	var u uint64
	const maxPos = uint64(math.MaxInt64)
	const maxNeg = uint64(math.MaxInt64) + 1
	for ; i < len(b); i++ {
		d := b[i] - '0'
		if d > 9 {
			return 0, false
		}
		if u > (maxNeg-uint64(d))/10 {
			return 0, false
		}
		u = u*10 + uint64(d)
	}
	if neg {
		if u > maxNeg {
			return 0, false
		}
		if u == maxNeg {
			return math.MinInt64, true
		}
		return -int64(u), true
	}
	if u > maxPos {
		return 0, false
	}
	return int64(u), true
}
