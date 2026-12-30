package storeio

import "github.com/thesyncim/vibecodec/primaryleaf"

// CommonPrimaryUnifiedReplacement is one final same-key overlay value offered
// to the native checkpoint patcher. Key and Value are borrowed for the
// call; Slot is the posting-stable slot already owned by the key.
type CommonPrimaryUnifiedReplacement = primaryleaf.CommonPrimaryUnifiedReplacement

const commonPrimaryUnifiedScalarPatchValid = uint8(1 << 7)

// CommonPrimaryUnifiedScalarPatch is a compact, opaque admission certificate
// for either an exact admitted templated row or one dictionary-neutral scalar
// replacement in that row.
type CommonPrimaryUnifiedScalarPatch = primaryleaf.CommonPrimaryUnifiedScalarPatch

// unifiedScalarPatchValueClass classifies one changed canonical hole in one
// pass.
func unifiedScalarPatchValueClass(value []byte) (cost int, scalar bool) {
	return primaryleaf.ScalarPatchValueClass(value)
}

// unifiedPrimaryPatchValueDelta is one dictionary-eligible spelling whose
// frequency a replacement changes.
type unifiedPrimaryPatchValueDelta = primaryleaf.PrimaryPatchValueDelta
