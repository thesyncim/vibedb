package storeio

// LeafMayHaveKey reports whether any shape in v may contain JSON field key.
// Delegates directly to github.com/thesyncim/vibecodec/compactleaf.
func (v *CompactPrimaryStripeView) LeafMayHaveKey(key []byte) bool {
	if v == nil || !v.hasTableDict || v.dict == nil || v.shapeCount == 0 {
		return true
	}
	cv := v.toCompactLeafView()
	return cv.LeafMayHaveKey(key)
}
