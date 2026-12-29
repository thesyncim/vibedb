package storeio

// CommonPrimaryUnifiedReplacement is one final same-key overlay value offered
// to the native checkpoint patcher. Key and Value are borrowed for the
// call; Slot is the posting-stable slot already owned by the key.
//
// Stamp is the row's new version. It must be nonzero exactly when the leaf is
// a stamped compact stripe; a same-value rewrite with a new stamp still
// patches the stamp section.
type CommonPrimaryUnifiedReplacement struct {
	Key         []byte
	Value       []byte
	Stamp       RowStamp
	ScalarPatch CommonPrimaryUnifiedScalarPatch
	Slot        uint8
}

const commonPrimaryUnifiedScalarPatchValid = uint8(1 << 7)

// CommonPrimaryUnifiedScalarPatch is a compact, opaque admission certificate
// for either an exact admitted templated row or one dictionary-neutral scalar
// replacement in that row. Its six bytes fit the existing tail padding in a
// durable overlay record. canonicalOffset and canonicalLength always name the
// replacement spelling. The other coordinates are leaf-class-specific: a
// compact stripe records the changed hole ordinal and old scalar spelling
// length. The high bit of bodyLength is the validity bit.
//
// Values are intentionally constructible only by an admitted-leaf verifier.
// A zero or damaged value is declined by the strict parallel planner; the
// broader serial planner can still re-enter its complete generic proof.
type CommonPrimaryUnifiedScalarPatch struct {
	bodyOffset      uint16
	canonicalOffset uint16
	bodyLength      uint8
	canonicalLength uint8
}

func (c CommonPrimaryUnifiedScalarPatch) valid() bool {
	return c.bodyLength&commonPrimaryUnifiedScalarPatchValid != 0
}

func (c CommonPrimaryUnifiedScalarPatch) exact() bool {
	return c.valid() &&
		c.bodyLength == commonPrimaryUnifiedScalarPatchValid &&
		c.bodyOffset == 0 && c.canonicalOffset == 0 &&
		c.canonicalLength == 0
}

func (c CommonPrimaryUnifiedScalarPatch) oldBodyLength() int {
	return int(c.bodyLength &^ commonPrimaryUnifiedScalarPatchValid)
}

// unifiedScalarPatchValueClass classifies one changed canonical hole in one
// pass. Scalar is exactly the dictionary-neutral int/bool/null set; cost is its
// admitted non-dictionary token width. Keeping both answers together avoids
// reparsing decimal integers for cost, dictionary eligibility, and compact
// certificate admission.
func unifiedScalarPatchValueClass(value []byte) (cost int, scalar bool) {
	switch len(value) {
	case 4:
		if string(value) == "true" || string(value) == "null" {
			return 1, true
		}
	case 5:
		if string(value) == "false" {
			return 1, true
		}
	}
	if integer, ok := CanonicalIntValue(value); ok {
		return 1 + zigzagVarintLen(integer), true
	}
	if len(value) <= unifiedTokenShortMax {
		return 1 + len(value), false
	}
	return 1 + unifiedTokenUvarintLen(uint32(len(value))) + len(value), false
}

// unifiedPrimaryPatchValueDelta is one dictionary-eligible spelling whose
// frequency a replacement changes.
type unifiedPrimaryPatchValueDelta struct {
	value string
	delta int
}
