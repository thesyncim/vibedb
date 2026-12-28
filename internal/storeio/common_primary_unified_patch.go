package storeio

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

var (
	unifiedPatchTrue  = []byte("true")
	unifiedPatchFalse = []byte("false")
	unifiedPatchNull  = []byte("null")
)

// CommonPrimaryUnifiedReplacement is one final same-key overlay value offered
// to the native class-5 checkpoint patcher. Key and Value are borrowed for the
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
// unified row records its encoded body token, while a compact stripe records
// the changed hole ordinal and old scalar spelling length. The high bit of
// bodyLength is the validity bit.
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

func unifiedScalarPatchToken(tag byte) bool {
	return tag == unifiedTokenTrue || tag == unifiedTokenFalse ||
		tag == unifiedTokenNull || tag == unifiedTokenInt
}

func appendUnifiedScalarPatchValue(dst, value []byte) ([]byte, bool) {
	switch {
	case bytes.Equal(value, unifiedPatchTrue):
		return append(dst, unifiedTokenTrue), true
	case bytes.Equal(value, unifiedPatchFalse):
		return append(dst, unifiedTokenFalse), true
	case bytes.Equal(value, unifiedPatchNull):
		return append(dst, unifiedTokenNull), true
	default:
		integer, integerOK := CanonicalIntValue(value)
		if !integerOK {
			return dst, false
		}
		dst = append(dst, unifiedTokenInt)
		return AppendZigzagVarint(dst, integer), true
	}
}

// unifiedPrimaryPatchValueDelta is one dictionary-eligible spelling whose
// frequency a replacement changes. The string is a read-only view into either
// the admitted leaf or the caller's replacement arena, both of which remain
// stable for the complete patch call.
type unifiedPrimaryPatchValueDelta struct {
	value string
	delta int
}

// PatchStableReplacementKeepsExtent is the allocation-free admission
// certificate for a single native class-5 replacement. It proves the same
// local invariants as PatchPlanStableReplacements without copying the page,
// sealing a checksum, or running a leaf-wide dictionary census. The narrower
// result deliberately rejects every changed dictionary-eligible spelling;
// integer, bool, null, and equal-cost shape-stable changes can therefore prove
// that the current physical extent remains sufficient using only the selected
// row.
//
// indexStorage and spanStorage are caller-owned fixed scratch. Insufficient
// capacity declines the certificate rather than allocating or weakening the
// proof.
func (v *CommonPrimaryUnifiedLeafView) PatchStableReplacementKeepsExtent(
	replacement CommonPrimaryUnifiedReplacement,
	indexStorage []vibejson.IndexEntry,
	workspace *CanonicalWorkspace,
	spanStorage []UnifiedTokenSpan,
) (bool, error) {
	if v == nil || len(replacement.Key) == 0 ||
		len(replacement.Value) == 0 || workspace == nil ||
		cap(indexStorage) == 0 || cap(spanStorage) == 0 {
		return false, nil
	}
	newIndex, err := vibejson.BuildIndex(
		replacement.Value, indexStorage[:cap(indexStorage)],
	)
	if errors.Is(err, document.ErrIndexFull) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	canonical, indexed := CanonicalSpanIndexOf(
		newIndex, workspace, spanStorage,
	)
	if !indexed {
		return false, nil
	}
	return v.PatchStableCanonicalReplacementKeepsExtent(
		replacement.Key, replacement.Slot, canonical,
		indexStorage, workspace,
	)
}

// PatchStableCanonicalReplacementScalarPatch derives the compact fold
// certificate directly from the scalar spans already built by concurrent
// canonical admission. It accepts only templated existing-key rows whose new
// value is byte-exact to the admitted base or changes exactly one integer,
// bool, or null hole. Those spellings never participate in the unified
// dictionary, so changing their encoded width cannot invalidate the admitted
// template or dictionary plan.
//
// keepsExtent retains the deliberately stricter mutation-time reservation
// proof used by the overlay: it is true only when both the encoded body cost
// and canonical trivial-content cost are unchanged. The returned patch remains
// useful to a later fold when a width changes; that fold checks the complete
// bucket's aggregate extent before publication. resolved is true whenever the
// admitted templated row was fully checked, even if the update is not compact-
// scalar-certifiable; callers can then use keepsExtent without repeating the
// same key, slot, template, and token walk through the generic admission proof.
func (v *CommonPrimaryUnifiedLeafView) PatchStableCanonicalReplacementScalarPatch(
	key []byte,
	slot uint8,
	canonical CanonicalSpanIndex,
) (
	patch CommonPrimaryUnifiedScalarPatch,
	keepsExtent bool,
	resolved bool,
	err error,
) {
	if v == nil || len(key) == 0 || !canonical.valid ||
		len(canonical.canonical) == 0 {
		return CommonPrimaryUnifiedScalarPatch{}, false, false, nil
	}
	rank := v.env.LowerBound(key)
	if rank >= v.env.Len() {
		return CommonPrimaryUnifiedScalarPatch{}, false, false, nil
	}
	admittedKey, valueStart, valueEnd, boundsOK := v.env.keyBounds(rank)
	if !boundsOK || !bytes.Equal(admittedKey, key) ||
		v.env.rankOverflow(rank) {
		return CommonPrimaryUnifiedScalarPatch{}, false, false, nil
	}
	slots, slotsOK := v.env.rankSlots()
	if !slotsOK || slots[rank] != slot {
		return CommonPrimaryUnifiedScalarPatch{}, false, false, nil
	}
	oldBody := v.env.payload[valueStart:valueEnd:valueEnd]
	if len(oldBody) == 0 {
		return CommonPrimaryUnifiedScalarPatch{}, false, false,
			ErrCommonPrimaryLeafCorrupt
	}
	if oldBody[0] == unifiedRowTrivial {
		return CommonPrimaryUnifiedScalarPatch{}, false, false, nil
	}
	templateID := int(oldBody[0])
	if templateID >= v.templateCount {
		return CommonPrimaryUnifiedScalarPatch{}, false, false,
			ErrCommonPrimaryLeafCorrupt
	}
	spans := canonical.spans
	entry := v.admittedTemplateEntry(templateID)
	if !unifiedMatchesTemplate(canonical.canonical, spans, entry) {
		return CommonPrimaryUnifiedScalarPatch{}, false, true, nil
	}

	cursor := 1
	oldCanonicalBytes := len(entry.static)
	genericStable := true
	scalarEligible := true
	scalarChanged := false
	var integer [24]byte
	for hole := range spans {
		tokenStart := cursor
		oldValue, next, tokenOK := v.patchTokenValue(
			oldBody, cursor, integer[:0],
		)
		if !tokenOK {
			return CommonPrimaryUnifiedScalarPatch{}, false, false,
				ErrCommonPrimaryLeafCorrupt
		}
		cursor = next
		oldCanonicalBytes += len(oldValue)
		span := spans[hole]
		newValue := canonical.canonical[span.Start:span.End]
		if bytes.Equal(oldValue, newValue) {
			continue
		}
		oldTokenCost, oldScalar := unifiedScalarPatchValueClass(oldValue)
		newTokenCost, newScalar := unifiedScalarPatchValueClass(newValue)
		if oldTokenCost != newTokenCost || !oldScalar || !newScalar {
			genericStable = false
		}
		if !scalarEligible {
			if !genericStable {
				return CommonPrimaryUnifiedScalarPatch{}, false, true, nil
			}
			continue
		}
		if scalarChanged || !unifiedScalarPatchToken(oldBody[tokenStart]) ||
			!oldScalar || !newScalar {
			patch = CommonPrimaryUnifiedScalarPatch{}
			scalarEligible = false
			if !genericStable {
				// The original fixed-extent proof declines at this same first
				// unstable spelling. With no compact certificate still possible,
				// the rest of the row cannot change either answer.
				return CommonPrimaryUnifiedScalarPatch{}, false, true, nil
			}
			continue
		}
		oldTokenBytes := next - tokenStart
		canonicalBytes := int(span.End - span.Start)
		if tokenStart > int(^uint16(0)) ||
			int(span.Start) > int(^uint16(0)) ||
			oldTokenBytes <= 0 || oldTokenBytes >=
			int(commonPrimaryUnifiedScalarPatchValid) ||
			canonicalBytes <= 0 || canonicalBytes > int(^uint8(0)) {
			patch = CommonPrimaryUnifiedScalarPatch{}
			scalarEligible = false
			continue
		}
		patch = CommonPrimaryUnifiedScalarPatch{
			bodyOffset:      uint16(tokenStart),
			canonicalOffset: uint16(span.Start),
			bodyLength: commonPrimaryUnifiedScalarPatchValid |
				uint8(oldTokenBytes),
			canonicalLength: uint8(canonicalBytes),
		}
		scalarChanged = true
	}
	if cursor != len(oldBody) {
		return CommonPrimaryUnifiedScalarPatch{}, false, false,
			ErrCommonPrimaryLeafCorrupt
	}
	if scalarEligible && !scalarChanged {
		patch.bodyLength = commonPrimaryUnifiedScalarPatchValid
	}
	canonicalDelta := len(canonical.canonical) - oldCanonicalBytes
	return patch, genericStable && canonicalDelta == 0, true, nil
}

// PatchStableCanonicalReplacementKeepsExtent is the spanned sibling of
// PatchStableReplacementKeepsExtent. canonical must be the opaque certificate
// returned for the exact replacement value by CanonicalSpanIndexOf or
// AppendCanonicalIndexedSpans. It consumes those already-validated spans and
// therefore avoids rebuilding a tape over a newly rendered canonical value.
//
// indexStorage remains fixed scratch for the admitted old trivial row, when
// one exists. The certificate retains the caller's span capacity after its
// new-value prefix for that old-row comparison; insufficient space declines
// rather than allocating.
func (v *CommonPrimaryUnifiedLeafView) PatchStableCanonicalReplacementKeepsExtent(
	key []byte,
	slot uint8,
	canonical CanonicalSpanIndex,
	indexStorage []vibejson.IndexEntry,
	workspace *CanonicalWorkspace,
) (bool, error) {
	if v == nil || len(key) == 0 || !canonical.valid ||
		len(canonical.canonical) == 0 || workspace == nil ||
		cap(indexStorage) == 0 {
		return false, nil
	}
	rank := v.env.LowerBound(key)
	if rank >= v.env.Len() {
		return false, nil
	}
	admittedKey, valueStart, valueEnd, boundsOK := v.env.keyBounds(rank)
	if !boundsOK || !bytes.Equal(admittedKey, key) ||
		v.env.rankOverflow(rank) {
		return false, nil
	}
	slots, slotsOK := v.env.rankSlots()
	if !slotsOK || slots[rank] != slot {
		return false, nil
	}
	buildIndex := func(src []byte) (vibejson.Index, bool, error) {
		index, err := vibejson.BuildIndex(
			src, indexStorage[:cap(indexStorage)],
		)
		if errors.Is(err, document.ErrIndexFull) {
			return vibejson.Index{}, false, nil
		}
		if err != nil {
			return vibejson.Index{}, false, err
		}
		return index, true, nil
	}
	replacementValue := canonical.canonical
	spans := canonical.spans
	newSpanCount := len(spans)
	oldBody := v.env.payload[valueStart:valueEnd:valueEnd]
	if len(oldBody) == 0 {
		return false, ErrCommonPrimaryLeafCorrupt
	}
	changedValueStable := func(oldValue, newValue []byte) bool {
		if bytes.Equal(oldValue, newValue) {
			return true
		}
		return unifiedTypedTokenCost(oldValue) ==
			unifiedTypedTokenCost(newValue) &&
			!unifiedDictionaryEligible(oldValue) &&
			!unifiedDictionaryEligible(newValue)
	}

	if oldBody[0] == unifiedRowTrivial {
		oldCanonical := oldBody[1:]
		if len(oldCanonical) != len(replacementValue) {
			return false, nil
		}
		oldIndex, oldIndexed, indexErr := buildIndex(oldCanonical)
		if indexErr != nil || !oldIndexed {
			return false, indexErr
		}
		if len(oldIndex.Entries) > cap(spans)-newSpanCount {
			return false, nil
		}
		spans = appendHoleSpans(spans, oldIndex)
		newSpans := spans[:newSpanCount]
		oldSpans := spans[newSpanCount:]
		if !unifiedSameStaticShape(
			oldCanonical, oldSpans, replacementValue, newSpans,
		) {
			return false, nil
		}
		oldCost, newCost := 0, 0
		for i := range newSpans {
			oldValue := oldCanonical[oldSpans[i].Start:oldSpans[i].End]
			newValue := replacementValue[newSpans[i].Start:newSpans[i].End]
			if !changedValueStable(oldValue, newValue) {
				return false, nil
			}
			oldCost += unifiedTypedTokenCost(oldValue)
			newCost += unifiedTypedTokenCost(newValue)
		}
		return oldCost == newCost, nil
	}

	templateID := int(oldBody[0])
	if templateID >= v.templateCount {
		return false, ErrCommonPrimaryLeafCorrupt
	}
	newSpans := spans[:newSpanCount]
	entry := v.admittedTemplateEntry(templateID)
	if !unifiedMatchesTemplate(replacementValue, newSpans, entry) {
		return false, nil
	}
	cursor := 1
	oldCanonicalBytes := len(entry.static)
	oldCost, newCost := 0, 0
	var integer [24]byte
	for hole := range newSpans {
		oldValue, next, tokenOK := v.patchTokenValue(
			oldBody, cursor, integer[:0],
		)
		if !tokenOK {
			return false, ErrCommonPrimaryLeafCorrupt
		}
		cursor = next
		newValue := replacementValue[newSpans[hole].Start:newSpans[hole].End]
		if !changedValueStable(oldValue, newValue) {
			return false, nil
		}
		oldCanonicalBytes += len(oldValue)
		oldCost += unifiedTypedTokenCost(oldValue)
		newCost += unifiedTypedTokenCost(newValue)
	}
	return cursor == len(oldBody) &&
		oldCanonicalBytes == len(replacementValue) &&
		oldCost == newCost, nil
}

func (b *UnifiedPrimaryLeafBuilder) addPatchValue(value []byte, delta int) {
	if !unifiedDictionaryEligible(value) {
		return
	}
	spelling := byteview.String(value)
	for i := range b.patchValues {
		if b.patchValues[i].value == spelling {
			b.patchValues[i].delta += delta
			return
		}
	}
	b.patchValues = append(b.patchValues, unifiedPrimaryPatchValueDelta{
		value: spelling, delta: delta,
	})
}

// PatchPlanStableReplacements is the native class-5 checkpoint fast path.
// It preserves an admitted leaf's template and dictionary sections while
// replacing same-key, same-shape inline row bodies. Equal-width bodies retain
// the original copy-and-patch path and are byte-identical to a complete
// EncodeBest fold for the previously accepted subset, except for the requested
// generation. When an encoded body changes width, the record heap and its
// succinct boundaries are rebuilt inside the same physical extent.
//
// The acceptance certificate is mechanically sound:
//
//   - no insert, delete, overflow, slot change, or shape change;
//   - canonical integers and the one-byte typed spellings are globally
//     dictionary-ineligible, so width-changing integers never alter the
//     admitted dictionary;
//   - if another scalar changes, one exact leaf census plus the complete delta
//     set must reproduce the admitted dictionary candidate order and IDs;
//   - aggregate encoded growth must fit the admitted physical extent.
//
// A variable-width result deliberately preserves the admitted physical plan;
// a fresh EncodeBest fold is allowed to reconsider template amortization or a
// smaller extent and therefore need not be byte-identical. Both images render
// the same canonical rows.
//
// Any input outside that proof returns ok=false without publishing dst. The
// ordinary full planner remains the complete fallback.
