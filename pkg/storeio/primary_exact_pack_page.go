package storeio

import "github.com/thesyncim/vibecodec/primaryexact"

// EncodePrimaryExactPackPage seals one raw or LZ4 pack payload in the common
// page envelope.
func EncodePrimaryExactPackPage(dst []byte, storeID [16]byte, generation, logicalID uint64, pack []byte) ([]byte, error) {
	out, err := primaryexact.EncodePackPage(dst, storeID, generation, logicalID, pack)
	return out, mapPrimaryExactErr(err)
}

// OpenPrimaryExactPackPage validates the envelope and opens the pack using the
// caller's prepared decoder. Member views follow the decoder's borrow lifetime.
func OpenPrimaryExactPackPage(src []byte, expected PageRef, bounds PrimaryExactIndexBounds, decoder *PrimaryExactPackDecoder) error {
	if decoder == nil {
		return primaryExactCorrupt("pack reference")
	}
	return mapPrimaryExactErr(primaryexact.OpenPackPage(src, toFramePageRef(expected), toExactBounds(bounds), &decoder.inner))
}

// ValidatePrimaryExactPackPageLoaded validates an already CRC-verified exact
// pack payload during PageCache admission using the caller's prepared decoder.
func ValidatePrimaryExactPackPageLoaded(header PageHeader, payload []byte, expected PageRef, bounds PrimaryExactIndexBounds, decoder *PrimaryExactPackDecoder) error {
	if decoder == nil {
		return primaryExactCorrupt("pack reference")
	}
	return mapPrimaryExactErr(primaryexact.ValidatePackPageLoaded(
		toFramePageHeader(header), payload, toFramePageRef(expected), toExactBounds(bounds), &decoder.inner,
	))
}

// PrimaryExactInventoryView wraps primaryexact.InventoryView.
type PrimaryExactInventoryView struct {
	inner primaryexact.InventoryView
}

// ValidatePrimaryExactInventoryPageLoaded validates an already CRC-verified
// exact inventory payload during PageCache admission.
func ValidatePrimaryExactInventoryPageLoaded(header PageHeader, payload []byte, expected PageRef, bounds PrimaryExactIndexBounds) error {
	return mapPrimaryExactErr(primaryexact.ValidateInventoryPageLoaded(
		toFramePageHeader(header), payload, toFramePageRef(expected), toExactBounds(bounds),
	))
}

func (v PrimaryExactInventoryView) Len() int      { return v.inner.Len() }
func (v PrimaryExactInventoryView) Next() PageRef { return fromFramePageRef(v.inner.Next()) }
func (v PrimaryExactInventoryView) Entry(i uint32) (PageRef, bool) {
	ref, ok := v.inner.Entry(i)
	if !ok {
		return PageRef{}, false
	}
	return fromFramePageRef(ref), true
}
