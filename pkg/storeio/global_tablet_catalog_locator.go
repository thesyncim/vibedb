package storeio

import (
	"encoding/binary"
	"fmt"
	"math/bits"
	"slices"
)

// BuildGlobalTabletCatalogLocatorEntries converts the exact locator emitted by
// EncodeSegmentedTabletRouter into the sorted entries required by the durable
// global-tablet locator. Deriving both representations from the encoded bytes
// keeps byte-packed anchor-page boundaries authoritative.
func BuildGlobalTabletCatalogLocatorEntries(
	locator []byte,
	leaves []SegmentedTabletRouterLeaf,
) ([]GlobalTabletCatalogLocatorEntry, error) {
	return BuildGlobalTabletCatalogLocatorEntriesInto(nil, locator, leaves)
}

// BuildGlobalTabletCatalogLocatorEntriesInto reuses dst for the sorted locator
// entries. The caller may reuse the buffer after encoding the locator page.
func BuildGlobalTabletCatalogLocatorEntriesInto(dst []GlobalTabletCatalogLocatorEntry, locator []byte, leaves []SegmentedTabletRouterLeaf) ([]GlobalTabletCatalogLocatorEntry, error) {
	if len(locator) != SegmentedTabletRouterLocatorBytes || len(leaves) == 0 ||
		len(leaves) > TabletLocalIdentityLocalCount {
		return nil, fmt.Errorf(
			"%w: segmented global locator geometry", ErrInvalidWrite,
		)
	}

	entries := slices.Grow(dst[:0], len(leaves))[:len(leaves)]
	var used [TabletLocalIdentityLocalCount / 64]uint64
	for _, leaf := range leaves {
		if leaf.LocalID >= TabletLocalIdentityLocalCount {
			return nil, fmt.Errorf(
				"%w: segmented global locator LocalID", ErrInvalidWrite,
			)
		}
		word, bit := leaf.LocalID>>6, uint64(1)<<(leaf.LocalID&63)
		if used[word]&bit != 0 {
			return nil, fmt.Errorf(
				"%w: duplicate segmented global locator LocalID", ErrInvalidWrite,
			)
		}
		used[word] |= bit
	}
	rank := 0
	for w, mask := range used {
		base := uint16(w << 6)
		for mask != 0 {
			tz := bits.TrailingZeros64(mask)
			mask &= mask - 1
			localID := base | uint16(tz)
			code := binary.LittleEndian.Uint16(locator[int(localID)*2:])
			pageID := uint8(code >> 8)
			if code == segmentedTabletRouterEmpty ||
				pageID >= SegmentedTabletRouterMaxPages {
				return nil, fmt.Errorf(
					"%w: segmented global locator position", ErrInvalidWrite,
				)
			}
			entries[rank] = GlobalTabletCatalogLocatorEntry{
				LocalID: localID,
				PageID:  pageID,
				RowSlot: uint8(code),
				State:   GlobalTabletCatalogLocatorLive,
			}
			rank++
		}
	}
	return entries, nil
}

func EncodeGlobalTabletCatalogLocator(
	dst []byte, header PageHeader, bounds GlobalTabletCatalogBounds,
	tabletID uint32, reuseFloor uint64,
	entries []GlobalTabletCatalogLocatorEntry,
) ([]byte, error) {
	logicalID, ok := GlobalTabletCatalogLocatorLogicalID(tabletID)
	payloadLength := GlobalTabletCatalogLocatorHeader + globalTabletCatalogPackedBytes
	if !ok || len(dst) < GlobalTabletCatalogLocatorBytes ||
		header.LogicalID != logicalID ||
		header.Kind != PagePrimaryLocator ||
		header.PageSize != GlobalTabletCatalogLocatorBytes ||
		header.PayloadLength != uint32(payloadLength) ||
		header.Generation == 0 || header.Generation >= uint64(1)<<48 ||
		header.StoreID != bounds.StoreID ||
		header.Generation > bounds.SelectedRootGeneration ||
		reuseFloor > header.Generation || !bounds.valid() ||
		header.LogicalID >= bounds.NextLogicalID {
		return nil, fmt.Errorf("%w: compact locator identity", ErrInvalidWrite)
	}
	payload, err := InitPage(dst[:GlobalTabletCatalogLocatorBytes], header)
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[0:4], globalTabletCatalogLocatorVersion)
	binary.LittleEndian.PutUint32(payload[4:8], tabletID)
	binary.LittleEndian.PutUint64(payload[16:24], reuseFloor)
	packed := payload[GlobalTabletCatalogLocatorHeader:]
	var live, retired uint16
	var previous uint16
	for at, entry := range entries {
		if entry.LocalID >= TabletLocalIdentityLocalCount ||
			at != 0 && entry.LocalID <= previous ||
			entry.PageID >= SegmentedTabletRouterMaxPages ||
			entry.State != GlobalTabletCatalogLocatorLive &&
				entry.State != GlobalTabletCatalogLocatorRetired {
			return nil, fmt.Errorf("%w: compact locator entry", ErrInvalidWrite)
		}
		code := uint16(entry.State)<<12 |
			uint16(entry.PageID)<<8 | uint16(entry.RowSlot)
		globalTabletCatalogPut14(packed, entry.LocalID, code)
		if entry.State == GlobalTabletCatalogLocatorLive {
			live++
		} else {
			retired++
		}
		previous = entry.LocalID
	}
	binary.LittleEndian.PutUint16(payload[8:10], live)
	binary.LittleEndian.PutUint16(payload[10:12], retired)
	if _, err := sealInitializedPage(dst[:GlobalTabletCatalogLocatorBytes]); err != nil {
		return nil, err
	}
	return dst[:GlobalTabletCatalogLocatorBytes], nil
}

// EncodeGlobalTabletCatalogLocatorPage is the durable-transaction entry point
// for a rebuilt locator page. It derives the exact page header (logical ID and
// payload length) for tabletID so the durable structural split/merge writer
// need not repeat the private packed-locator geometry, and encodes entries into
// dst, which must be one freshly allocated GlobalTabletCatalogLocatorBytes page.
func EncodeGlobalTabletCatalogLocatorPage(
	dst []byte, storeID [16]byte, generation uint64,
	tabletID uint32, reuseFloor uint64,
	bounds GlobalTabletCatalogBounds,
	entries []GlobalTabletCatalogLocatorEntry,
) ([]byte, error) {
	logicalID, ok := GlobalTabletCatalogLocatorLogicalID(tabletID)
	if !ok {
		return nil, fmt.Errorf(
			"%w: locator page tablet identity", ErrInvalidWrite,
		)
	}
	return EncodeGlobalTabletCatalogLocator(
		dst,
		PageHeader{
			StoreID: storeID, Generation: generation, LogicalID: logicalID,
			PageSize: GlobalTabletCatalogLocatorBytes,
			PayloadLength: GlobalTabletCatalogLocatorHeader +
				globalTabletCatalogPackedBytes,
			Kind: PagePrimaryLocator,
		},
		bounds, tabletID, reuseFloor, entries,
	)
}

func OpenGlobalTabletCatalogLocator(
	src []byte, expected PageRef, bounds GlobalTabletCatalogBounds,
) (GlobalTabletCatalogLocatorView, error) {
	header, payload, err := OpenPage(src)
	if err != nil {
		return GlobalTabletCatalogLocatorView{}, globalTabletCatalogCorrupt("locator header")
	}
	return openGlobalTabletCatalogLocatorPayload(header, payload, src[:header.PageSize], expected, bounds)
}

// ValidateGlobalTabletCatalogLocatorLoaded validates an already CRC-verified
// locator payload during PageCache admission.
func ValidateGlobalTabletCatalogLocatorLoaded(
	header PageHeader, payload []byte, expected PageRef, bounds GlobalTabletCatalogBounds,
) error {
	if header.PayloadLength != uint32(len(payload)) {
		return globalTabletCatalogCorrupt("locator header")
	}
	_, err := openGlobalTabletCatalogLocatorPayload(header, payload, nil, expected, bounds)
	return err
}

func openGlobalTabletCatalogLocatorPayload(
	header PageHeader, payload, image []byte, expected PageRef, bounds GlobalTabletCatalogBounds,
) (GlobalTabletCatalogLocatorView, error) {
	var view GlobalTabletCatalogLocatorView
	if !globalTabletCatalogHeaderMatchesRef(header, expected, bounds) ||
		header.Kind != PagePrimaryLocator ||
		len(payload) != GlobalTabletCatalogLocatorHeader+
			globalTabletCatalogPackedBytes ||
		binary.LittleEndian.Uint32(payload[0:4]) != globalTabletCatalogLocatorVersion ||
		!allZero(payload[12:16]) || !allZero(payload[24:GlobalTabletCatalogLocatorHeader]) {
		return view, globalTabletCatalogCorrupt("locator header")
	}
	tabletID := binary.LittleEndian.Uint32(payload[4:8])
	logicalID, ok := GlobalTabletCatalogLocatorLogicalID(tabletID)
	reuseFloor := binary.LittleEndian.Uint64(payload[16:24])
	if !ok || header.LogicalID != logicalID || reuseFloor > header.Generation {
		return GlobalTabletCatalogLocatorView{},
			globalTabletCatalogCorrupt("locator identity")
	}
	view = GlobalTabletCatalogLocatorView{
		image: image, packed: payload[GlobalTabletCatalogLocatorHeader:],
		header: header, ref: expected, tabletID: tabletID,
		live:       binary.LittleEndian.Uint16(payload[8:10]),
		retired:    binary.LittleEndian.Uint16(payload[10:12]),
		reuseFloor: reuseFloor,
		bounds:     bounds,
	}
	var live, retired uint16
	for localID := range uint16(TabletLocalIdentityLocalCount) {
		code := globalTabletCatalogGet14(view.packed, localID)
		state := GlobalTabletCatalogLocatorState(code >> 12)
		switch state {
		case GlobalTabletCatalogLocatorEmpty:
			if code&0x0fff != 0 {
				return GlobalTabletCatalogLocatorView{},
					globalTabletCatalogCorrupt("non-canonical empty locator")
			}
		case GlobalTabletCatalogLocatorLive:
			live++
		case GlobalTabletCatalogLocatorRetired:
			retired++
		default:
			return GlobalTabletCatalogLocatorView{},
				globalTabletCatalogCorrupt("reserved locator state")
		}
	}
	if live != view.live || retired != view.retired {
		return GlobalTabletCatalogLocatorView{},
			globalTabletCatalogCorrupt("locator cardinality")
	}
	return view, nil
}

func (v *GlobalTabletCatalogLocatorView) Resolve(
	localID uint16,
) (pageID, rowSlot uint8, state GlobalTabletCatalogLocatorState) {
	if v == nil || len(v.image) == 0 || localID >= TabletLocalIdentityLocalCount {
		return 0, 0, GlobalTabletCatalogLocatorEmpty
	}
	code := globalTabletCatalogGet14(v.packed, localID)
	return uint8(code >> 8 & 0x0f), uint8(code), GlobalTabletCatalogLocatorState(code >> 12)
}
