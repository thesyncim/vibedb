package durable

import "github.com/thesyncim/vibecodec/fielddelta"

func fieldNameFromKeyToken(fieldKey []byte) []byte {
	return fielddelta.FieldNameFromKeyToken(fieldKey)
}

func applyFieldDeltaInt64(oldVal int64, op FieldDeltaOp, operand int64) (int64, bool) {
	return fielddelta.ApplyInt64(oldVal, uint8(op), operand)
}

// mutateIntFieldRow applies op to fieldKey on either a pure native VRT1 binary
// tuple (via 1-instruction fixed-offset PatchTypedTupleInt64InPlace, zero length
// change) or a canonical JSON object (via fielddelta.SpliceCanonicalJSONIntField).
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
	return fielddelta.SpliceCanonicalJSONIntField(dst[:0], oldRaw, fieldKey, uint8(op), operand)
}

func parseCanonicalJSONIntFieldValue(doc, fieldKey []byte) (int64, bool) {
	return fielddelta.ParseCanonicalJSONIntFieldValue(doc, fieldKey)
}

func spliceCanonicalJSONIntField(
	dst, doc, fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
) (out []byte, newVal int64, unchanged bool, spliced bool) {
	return fielddelta.SpliceCanonicalJSONIntField(dst, doc, fieldKey, uint8(op), operand)
}

func parseStrictInt64ASCII(b []byte) (int64, bool) {
	return fielddelta.ParseStrictInt64ASCII(b)
}
