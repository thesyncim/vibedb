package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
)

const (
	primaryExactVersion         = DevelopmentFormatVersion
	primaryExactRootHeaderBytes = 16
	primaryExactRootEntryBytes  = 8 + PageRefSize
	// fileFormatMaxExactIndexes bounds the physical exact-index count so one
	// PageSize root always carries every per-index catalog reference.
	fileFormatMaxExactIndexes = 64

	primaryExactCatalogHeaderBytes = 16
	// primaryExactCatalogEntryFixedBytes is one level-0 record without its
	// routing prefix: PageRef, first tile, flags, prefix length, member.
	primaryExactCatalogEntryFixedBytes = PageRefSize + 4 + 1 + 1 + 2
	// PrimaryExactCatalogPrefixBytes caps the routing prefix of a leaf's
	// first term stored in its catalog entry. The prefix routes multi-TB
	// probes without opening leaves; resident probes route through the
	// admitted views, so a truncated prefix costs nothing today.
	PrimaryExactCatalogPrefixBytes = 40

	// PrimaryExactCatalogPiece marks a leaf that is one stripe piece of a
	// giant term (a single-term leaf produced by the rule-2 cutter path);
	// PrimaryExactCatalogRunCut marks a leaf whose first term satisfies the
	// rule-1 run-cut predicate. Both are pure functions of leaf content,
	// re-derivable and cross-checked at Open; they are stored so segment
	// boundaries need no trial estimation on the open path.
	PrimaryExactCatalogPiece  = uint8(1)
	PrimaryExactCatalogRunCut = uint8(2)
	primaryExactCatalogFlags  = PrimaryExactCatalogPiece | PrimaryExactCatalogRunCut
)

// ErrPrimaryExactIndexCorrupt reports a malformed ordered-primary exact index
// page, reference catalog, or posting that fails self-describing admission.
var ErrPrimaryExactIndexCorrupt = errors.New("vibedb: corrupt ordered-primary exact index")

// PrimaryExactIndexBounds are the publication bounds shared by the root and
// leaf envelopes. IndexCount is the canonical physical index count.
type PrimaryExactIndexBounds struct {
	StoreID           [16]byte
	Generation        uint64
	FileEnd           uint64
	NextLogicalID     uint64
	AllocationQuantum uint32
	MaxPageSize       uint32
	IndexCount        uint32
}

func (b PrimaryExactIndexBounds) valid() bool {
	return b.StoreID != ([16]byte{}) && b.Generation != 0 &&
		b.FileEnd != 0 && b.NextLogicalID != 0 &&
		b.AllocationQuantum >= physicalPageQuantum &&
		b.MaxPageSize >= b.AllocationQuantum && b.IndexCount != 0
}

// EncodePrimaryExactLeafPage wraps one already canonical IndexTermLeaf in the
// common page envelope. encoded is exactly AppendIndexTermLeaf output.
func EncodePrimaryExactLeafPage(
	dst []byte, storeID [16]byte, generation, logicalID uint64,
	encoded []byte,
) ([]byte, error) {
	if len(encoded) < indexTermLeafHeaderBytes ||
		len(encoded) > IndexTermLeafMaxBytes {
		return nil, fmt.Errorf("%w: term leaf length", ErrInvalidWrite)
	}
	header := PageHeader{
		StoreID: storeID, Generation: generation, LogicalID: logicalID,
		PageSize: uint32(len(dst)), PayloadLength: uint32(len(encoded)),
		Kind: PagePrimaryExactLeaf,
	}
	payload, err := InitPage(dst, header)
	if err != nil {
		return nil, err
	}
	copy(payload, encoded)
	page := dst
	if _, err := sealInitializedPage(page); err != nil {
		return nil, err
	}
	return page, nil
}

// OpenPrimaryExactLeafPage validates the common envelope and returns the exact
// capacity-clipped IndexTermLeaf bytes. The term codec performs semantic
// admission separately because it requires the selected primary live masks.
func OpenPrimaryExactLeafPage(
	src []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) ([]byte, error) {
	if !validPrimaryExactRef(expected, PagePrimaryExactLeaf, bounds) {
		return nil, primaryExactCorrupt("leaf reference")
	}
	header, payload, err := OpenPage(src)
	if err != nil {
		return nil, primaryExactCorrupt("leaf envelope")
	}
	return openPrimaryExactLeafPagePayload(header, payload, expected, bounds)
}

// ValidatePrimaryExactLeafPageLoaded validates an already CRC-verified exact
// leaf payload during PageCache admission.
func ValidatePrimaryExactLeafPageLoaded(
	header PageHeader, payload []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) error {
	if !validPrimaryExactRef(expected, PagePrimaryExactLeaf, bounds) {
		return primaryExactCorrupt("leaf reference")
	}
	if header.PayloadLength != uint32(len(payload)) {
		return primaryExactCorrupt("leaf envelope")
	}
	_, err := openPrimaryExactLeafPagePayload(header, payload, expected, bounds)
	return err
}

func openPrimaryExactLeafPagePayload(
	header PageHeader, payload []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) ([]byte, error) {
	if header.StoreID != bounds.StoreID ||
		header.Generation != expected.Generation ||
		header.LogicalID != expected.LogicalID ||
		header.PageSize != expected.Length ||
		header.Kind != PagePrimaryExactLeaf ||
		len(payload) < indexTermLeafHeaderBytes ||
		len(payload) > IndexTermLeafMaxBytes {
		return nil, primaryExactCorrupt("leaf envelope")
	}
	return payload[:len(payload):len(payload)], nil
}

// PrimaryExactRootEntry is one physical index's row in the exact root:
// how many term leaves the index spans and the reference of its ordered
// catalog. LeafCount == 0 names an empty physical index (zero Catalog).
type PrimaryExactRootEntry struct {
	Catalog   PageRef
	LeafCount uint32
}

// EncodePrimaryExactRootPage writes the canonical physical-index-id to
// term-leaf-catalog mapping. Record order is the physical ID, so aliases
// never duplicate bytes.
func EncodePrimaryExactRootPage(
	dst []byte, storeID [16]byte, generation, logicalID uint64,
	entries []PrimaryExactRootEntry,
) ([]byte, error) {
	payloadBytes := primaryExactRootHeaderBytes +
		len(entries)*primaryExactRootEntryBytes
	if len(entries) == 0 || len(entries) > fileFormatMaxExactIndexes ||
		payloadBytes > len(dst)-PageHeaderSize-PageTrailerSize {
		return nil, fmt.Errorf("%w: exact root size", ErrInvalidWrite)
	}
	header := PageHeader{
		StoreID: storeID, Generation: generation, LogicalID: logicalID,
		PageSize: uint32(len(dst)), PayloadLength: uint32(payloadBytes),
		Kind: PagePrimaryExactRoot,
	}
	payload, err := InitPage(dst, header)
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[0:4], primaryExactVersion)
	binary.LittleEndian.PutUint32(payload[4:8], uint32(len(entries)))
	for i, entry := range entries {
		if entry.LeafCount == 0 != (entry.Catalog == (PageRef{})) ||
			entry.Catalog != (PageRef{}) &&
				entry.Catalog.Kind != PagePrimaryExactCatalog {
			return nil, fmt.Errorf("%w: exact catalog entry", ErrInvalidWrite)
		}
		at := primaryExactRootHeaderBytes + i*primaryExactRootEntryBytes
		binary.LittleEndian.PutUint32(payload[at:at+4], entry.LeafCount)
		encodePageRef(payload[at+8:at+8+PageRefSize], entry.Catalog)
	}
	page := dst
	if _, err := sealInitializedPage(page); err != nil {
		return nil, err
	}
	return page, nil
}

// PrimaryExactRootView is a validated exact root: per physical index, the
// leaf count and catalog reference. Non-zero catalog refs are unique; their
// order is the canonical physical index ID, not allocation order.
type PrimaryExactRootView struct {
	payload []byte
	count   uint32
}

func OpenPrimaryExactRootPage(
	src []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) (PrimaryExactRootView, error) {
	if !bounds.valid() || bounds.IndexCount > fileFormatMaxExactIndexes ||
		!validPrimaryExactRef(expected, PagePrimaryExactRoot, bounds) {
		return PrimaryExactRootView{}, primaryExactCorrupt("root reference")
	}
	header, payload, err := OpenPage(src)
	if err != nil {
		return PrimaryExactRootView{}, primaryExactCorrupt("root envelope")
	}
	return openPrimaryExactRootPagePayload(header, payload, expected, bounds, true)
}

// ValidatePrimaryExactRootPageLoaded validates an already CRC-verified exact
// root payload during PageCache admission without copying payload bytes.
func ValidatePrimaryExactRootPageLoaded(
	header PageHeader, payload []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) error {
	if !bounds.valid() || bounds.IndexCount > fileFormatMaxExactIndexes ||
		!validPrimaryExactRef(expected, PagePrimaryExactRoot, bounds) {
		return primaryExactCorrupt("root reference")
	}
	if header.PayloadLength != uint32(len(payload)) {
		return primaryExactCorrupt("root envelope")
	}
	_, err := openPrimaryExactRootPagePayload(header, payload, expected, bounds, false)
	return err
}

func openPrimaryExactRootPagePayload(
	header PageHeader, payload []byte, expected PageRef, bounds PrimaryExactIndexBounds, detach bool,
) (PrimaryExactRootView, error) {
	if header.StoreID != bounds.StoreID ||
		header.Generation != expected.Generation ||
		header.LogicalID != expected.LogicalID ||
		header.PageSize != expected.Length ||
		header.Kind != PagePrimaryExactRoot ||
		len(payload) != primaryExactRootHeaderBytes+
			int(bounds.IndexCount)*primaryExactRootEntryBytes ||
		binary.LittleEndian.Uint32(payload[0:4]) != primaryExactVersion ||
		binary.LittleEndian.Uint32(payload[4:8]) != bounds.IndexCount ||
		!allZero(payload[8:primaryExactRootHeaderBytes]) {
		return PrimaryExactRootView{}, primaryExactCorrupt("root envelope")
	}
	view := PrimaryExactRootView{payload: payload, count: bounds.IndexCount}
	for i := uint32(0); i < bounds.IndexCount; i++ {
		entry, ok := view.Entry(i)
		if !ok {
			return PrimaryExactRootView{}, primaryExactCorrupt("root catalog")
		}
		if entry.LeafCount == 0 {
			continue
		}
		if !validPrimaryExactRef(
			entry.Catalog, PagePrimaryExactCatalog, bounds,
		) || entry.Catalog.LogicalID == expected.LogicalID ||
			entry.Catalog.Offset == expected.Offset {
			return PrimaryExactRootView{}, primaryExactCorrupt("root catalog")
		}
		for previousID := uint32(0); previousID < i; previousID++ {
			previous, ok := view.Entry(previousID)
			if !ok {
				return PrimaryExactRootView{}, primaryExactCorrupt("root catalog")
			}
			if previous.Catalog != (PageRef{}) &&
				(previous.Catalog.LogicalID == entry.Catalog.LogicalID ||
					previous.Catalog.Offset == entry.Catalog.Offset) {
				return PrimaryExactRootView{}, primaryExactCorrupt("root catalog")
			}
		}
	}
	if detach {
		// Detach from src: callers release the page lease before walking
		// catalogs, and a tiny cache can recycle the root buffer under the view.
		view.payload = append([]byte(nil), payload...)
	}
	return view, nil
}

func (v PrimaryExactRootView) Len() int { return int(v.count) }

// Entry returns one physical index's catalog row. ok is false for an
// out-of-range index or a non-canonical record.
func (v PrimaryExactRootView) Entry(index uint32) (PrimaryExactRootEntry, bool) {
	if index >= v.count {
		return PrimaryExactRootEntry{}, false
	}
	at := primaryExactRootHeaderBytes + int(index)*primaryExactRootEntryBytes
	record := v.payload[at : at+primaryExactRootEntryBytes]
	leafCount := binary.LittleEndian.Uint32(record[0:4])
	if !allZero(record[4:8]) || !pageRefReservedZero(record[8:8+PageRefSize]) {
		return PrimaryExactRootEntry{}, false
	}
	catalog := decodePageRef(record[8 : 8+PageRefSize])
	if leafCount == 0 != (catalog == (PageRef{})) {
		return PrimaryExactRootEntry{}, false
	}
	return PrimaryExactRootEntry{Catalog: catalog, LeafCount: leafCount}, true
}

// PrimaryExactCatalogEntry is one ordered term-leaf reference in a level-0
// catalog page: the durable pack or singleton leaf, the member ordinal inside
// a pack (zero for a singleton leaf page), the first posting tile of its
// first term (pieces of one giant term share the term and ascend by tile),
// the content-derived piece/run-cut flags, and a routing prefix of the first
// term's canonical bytes (truncated to PrimaryExactCatalogPrefixBytes).
type PrimaryExactCatalogEntry struct {
	LegacyCuts bool // decoded from the level-zero catalog header
	Leaf       PageRef
	Member     uint16
	FirstTile  uint32
	Flags      uint8
	Prefix     []byte
}

// PrimaryExactCatalogEntryBytes is the encoded size of one level-0 entry.
func PrimaryExactCatalogEntryBytes(prefixLen int) int {
	return primaryExactCatalogEntryFixedBytes + prefixLen
}

func validPrimaryExactCatalogLeaf(ref PageRef, member uint16, bounds PrimaryExactIndexBounds) bool {
	switch ref.Kind {
	case PagePrimaryExactPack:
		return member < uint16(PrimaryExactPackMaxMembers) &&
			validPrimaryExactRef(ref, PagePrimaryExactPack, bounds)
	case PagePrimaryExactLeaf:
		return member == 0 && validPrimaryExactRef(ref, PagePrimaryExactLeaf, bounds)
	default:
		return false
	}
}

// EncodePrimaryExactCatalogLeafPage writes one level-0 catalog page: ordered
// term-leaf entries for one physical index (or one child's slice of them).
func EncodePrimaryExactCatalogLeafPage(
	dst []byte, storeID [16]byte, generation, logicalID uint64,
	entries []PrimaryExactCatalogEntry,
) ([]byte, error) {
	payloadBytes := primaryExactCatalogHeaderBytes
	shared := false
	for i := range entries {
		if len(entries[i].Prefix) > PrimaryExactCatalogPrefixBytes ||
			entries[i].Flags&^primaryExactCatalogFlags != 0 ||
			(entries[i].Leaf.Kind != PagePrimaryExactPack &&
				entries[i].Leaf.Kind != PagePrimaryExactLeaf) ||
			entries[i].Leaf.Kind == PagePrimaryExactPack &&
				int(entries[i].Member) >= PrimaryExactPackMaxMembers ||
			entries[i].Leaf.Kind == PagePrimaryExactLeaf && entries[i].Member != 0 {
			return nil, fmt.Errorf("%w: exact catalog entry", ErrInvalidWrite)
		}
		payloadBytes += PrimaryExactCatalogEntryBytes(len(entries[i].Prefix))
		if i > 0 && entries[i].Leaf == entries[i-1].Leaf && entries[i].Leaf.Kind == PagePrimaryExactPack {
			shared = true
			payloadBytes -= PageRefSize
		}
	}
	if len(entries) == 0 ||
		payloadBytes > len(dst)-PageHeaderSize-PageTrailerSize {
		return nil, fmt.Errorf("%w: exact catalog size", ErrInvalidWrite)
	}
	header := PageHeader{
		StoreID: storeID, Generation: generation, LogicalID: logicalID,
		PageSize: uint32(len(dst)), PayloadLength: uint32(payloadBytes),
		Kind: PagePrimaryExactCatalog,
	}
	payload, err := InitPage(dst, header)
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[0:4], primaryExactVersion)
	payload[4] = 0 // level 0
	payload[6] = 1 // wide term runs
	if shared {
		payload[5] = 1
	}
	binary.LittleEndian.PutUint32(payload[8:12], uint32(len(entries)))
	at := primaryExactCatalogHeaderBytes
	for i := range entries {
		entry := &entries[i]
		same := shared && i > 0 && entry.Leaf.Kind == PagePrimaryExactPack && entries[i-1].Leaf == entry.Leaf
		if !shared {
			encodePageRef(payload[at:at+PageRefSize], entry.Leaf)
			at += PageRefSize
		}
		binary.LittleEndian.PutUint32(payload[at:at+4], entry.FirstTile)
		payload[at+4] = entry.Flags
		payload[at+5] = uint8(len(entry.Prefix))
		binary.LittleEndian.PutUint16(payload[at+6:at+8], entry.Member)
		copy(payload[at+8:], entry.Prefix)
		if same {
			payload[at+4] |= catalogRepeatPack
		}
		at += 8 + len(entry.Prefix)
		if shared && !same {
			encodePageRef(payload[at:at+PageRefSize], entry.Leaf)
			at += PageRefSize
		}
	}
	page := dst
	if _, err := sealInitializedPage(page); err != nil {
		return nil, err
	}
	return page, nil
}

// EncodePrimaryExactCatalogIndexPage writes one level-1 catalog page: the
// ordered level-0 children of a physical index too large for one extent.
func EncodePrimaryExactCatalogIndexPage(
	dst []byte, storeID [16]byte, generation, logicalID uint64,
	children []PageRef,
) ([]byte, error) {
	payloadBytes := primaryExactCatalogHeaderBytes + len(children)*PageRefSize
	if len(children) < 2 ||
		payloadBytes > len(dst)-PageHeaderSize-PageTrailerSize {
		return nil, fmt.Errorf("%w: exact catalog size", ErrInvalidWrite)
	}
	header := PageHeader{
		StoreID: storeID, Generation: generation, LogicalID: logicalID,
		PageSize: uint32(len(dst)), PayloadLength: uint32(payloadBytes),
		Kind: PagePrimaryExactCatalog,
	}
	payload, err := InitPage(dst, header)
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[0:4], primaryExactVersion)
	payload[4] = 1 // level 1
	binary.LittleEndian.PutUint32(payload[8:12], uint32(len(children)))
	for i, child := range children {
		if child.Kind != PagePrimaryExactCatalog {
			return nil, fmt.Errorf("%w: exact catalog child", ErrInvalidWrite)
		}
		encodePageRef(
			payload[primaryExactCatalogHeaderBytes+i*PageRefSize:], child,
		)
	}
	page := dst
	if _, err := sealInitializedPage(page); err != nil {
		return nil, err
	}
	return page, nil
}

// PrimaryExactCatalogView is one validated catalog page of either level.
type PrimaryExactCatalogView struct {
	payload []byte
	count   uint32
	level   uint8
}

func OpenPrimaryExactCatalogPage(
	src []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) (PrimaryExactCatalogView, error) {
	if !bounds.valid() ||
		!validPrimaryExactRef(expected, PagePrimaryExactCatalog, bounds) {
		return PrimaryExactCatalogView{}, primaryExactCorrupt("catalog reference")
	}
	header, payload, err := OpenPage(src)
	if err != nil {
		return PrimaryExactCatalogView{}, primaryExactCorrupt("catalog envelope")
	}
	return openPrimaryExactCatalogPagePayload(header, payload, expected, bounds)
}

// ValidatePrimaryExactCatalogPageLoaded validates an already CRC-verified exact
// catalog payload during PageCache admission.
func ValidatePrimaryExactCatalogPageLoaded(
	header PageHeader, payload []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) error {
	if !bounds.valid() ||
		!validPrimaryExactRef(expected, PagePrimaryExactCatalog, bounds) {
		return primaryExactCorrupt("catalog reference")
	}
	if header.PayloadLength != uint32(len(payload)) {
		return primaryExactCorrupt("catalog envelope")
	}
	_, err := openPrimaryExactCatalogPagePayload(header, payload, expected, bounds)
	return err
}

func openPrimaryExactCatalogPagePayload(
	header PageHeader, payload []byte, expected PageRef, bounds PrimaryExactIndexBounds,
) (PrimaryExactCatalogView, error) {
	if header.StoreID != bounds.StoreID ||
		header.Generation != expected.Generation ||
		header.LogicalID != expected.LogicalID ||
		header.PageSize != expected.Length ||
		header.Kind != PagePrimaryExactCatalog ||
		len(payload) < primaryExactCatalogHeaderBytes ||
		binary.LittleEndian.Uint32(payload[0:4]) != primaryExactVersion ||
		payload[4] > 1 || payload[5] > 1 || payload[6] > 1 || payload[4] != 0 && (payload[5] != 0 || payload[6] != 0) || payload[7] != 0 ||
		!allZero(payload[12:primaryExactCatalogHeaderBytes]) {
		return PrimaryExactCatalogView{}, primaryExactCorrupt("catalog envelope")
	}
	view := PrimaryExactCatalogView{
		payload: payload,
		count:   binary.LittleEndian.Uint32(payload[8:12]),
		level:   payload[4],
	}
	if view.count == 0 {
		return PrimaryExactCatalogView{}, primaryExactCorrupt("catalog empty")
	}
	if view.level == 1 {
		if len(payload) != primaryExactCatalogHeaderBytes+
			int(view.count)*PageRefSize || view.count < 2 {
			return PrimaryExactCatalogView{}, primaryExactCorrupt("catalog children")
		}
		for i := uint32(0); i < view.count; i++ {
			child, ok := view.Child(i)
			if !ok || !validPrimaryExactRef(
				child, PagePrimaryExactCatalog, bounds,
			) || child.LogicalID == expected.LogicalID {
				return PrimaryExactCatalogView{}, primaryExactCorrupt("catalog children")
			}
		}
		return view, nil
	}
	// Level 0: sequential variable-length entries; validate shape, pack or
	// singleton-leaf references, member ordinals, and prefix ordering. Prefixes
	// are truncated, so ordering is enforced as non-decreasing by prefix
	// bytes with strictly increasing first tiles between full-key
	// (untruncated) duplicates — one giant term's stripe pieces. The online
	// Open path cross-checks every prefix, tile, and flag against the admitted
	// leaf content itself.
	at := primaryExactCatalogHeaderBytes
	var previousPrefix []byte
	previousTile := uint32(0)
	previousFull := false
	var prev PageRef
	for i := uint32(0); i < view.count; i++ {
		entry, next, ok := view.readCatalogEntry(at, prev)
		if !ok || !validPrimaryExactCatalogLeaf(entry.Leaf, entry.Member, bounds) {
			return PrimaryExactCatalogView{}, primaryExactCorrupt("catalog entry")
		}
		prev, at = entry.Leaf, next
		prefix, tile := entry.Prefix, entry.FirstTile
		prefixLen := len(prefix)
		full := prefixLen < PrimaryExactCatalogPrefixBytes
		if i != 0 {
			switch bytes.Compare(previousPrefix, prefix) {
			case 1:
				return PrimaryExactCatalogView{}, primaryExactCorrupt("catalog order")
			case 0:
				if previousFull && full && tile <= previousTile {
					return PrimaryExactCatalogView{}, primaryExactCorrupt("catalog order")
				}
			}
		}
		previousPrefix, previousTile, previousFull = prefix, tile, full
	}
	if at != len(payload) {
		return PrimaryExactCatalogView{}, primaryExactCorrupt("catalog length")
	}
	return view, nil
}

func (v PrimaryExactCatalogView) Level() uint8 { return v.level }
func (v PrimaryExactCatalogView) Len() int     { return int(v.count) }

// Child returns one level-1 child reference.
func (v PrimaryExactCatalogView) Child(index uint32) (PageRef, bool) {
	if v.level != 1 || index >= v.count {
		return PageRef{}, false
	}
	at := primaryExactCatalogHeaderBytes + int(index)*PageRefSize
	if !pageRefReservedZero(v.payload[at : at+PageRefSize]) {
		return PageRef{}, false
	}
	return decodePageRef(v.payload[at : at+PageRefSize]), true
}

// ForEachEntry streams a validated level-0 page's entries in order. The
// entry's Prefix borrows the page for the duration of the callback.
func (v PrimaryExactCatalogView) ForEachEntry(
	fn func(entry PrimaryExactCatalogEntry) error,
) error {
	if v.level != 0 {
		return primaryExactCorrupt("catalog level")
	}
	at := primaryExactCatalogHeaderBytes
	var prev PageRef
	for i := uint32(0); i < v.count; i++ {
		entry, next, ok := v.readCatalogEntry(at, prev)
		if !ok {
			return primaryExactCorrupt("catalog entry")
		}
		if err := fn(entry); err != nil {
			return err
		}
		prev, at = entry.Leaf, next
	}
	return nil
}

func validPrimaryExactRef(
	ref PageRef, kind PageKind, bounds PrimaryExactIndexBounds,
) bool {
	if !bounds.valid() || ref.Kind != kind ||
		!validPageExtentSize(kind, ref.Length) ||
		ref.Length < bounds.AllocationQuantum ||
		ref.Length > bounds.MaxPageSize ||
		ref.Length%bounds.AllocationQuantum != 0 ||
		ref.Generation == 0 || ref.Generation > bounds.Generation ||
		ref.LogicalID == 0 ||
		ref.LogicalID >= bounds.NextLogicalID {
		return false
	}
	layout, err := MutableStoreLayout(bounds.AllocationQuantum)
	length := uint64(ref.Length)
	return err == nil && ref.Offset >= layout.DataStart &&
		ref.Offset%uint64(bounds.AllocationQuantum) == 0 &&
		length <= bounds.FileEnd && ref.Offset <= bounds.FileEnd-length
}

func primaryExactCorrupt(what string) error {
	return fmt.Errorf("%w: %s", ErrPrimaryExactIndexCorrupt, what)
}

// VisitPrimaryLeafPostingRows enumerates one indexed compact stripe in lexical
// order. Dense stripes use rank as the posting slot. Explicit stripes
// preserve slot IDs when keys change rank.
func VisitPrimaryLeafPostingRows(
	page []byte, storeID [16]byte, bucket BucketID,
	bounds CommonPrimaryLeafBounds, scratch []byte,
	fn func(slot uint8, key, raw []byte, overflow bool) error,
) ([]byte, error) {
	stripe, err := OpenPostingStripe(page, storeID, bucket)
	if err != nil {
		return scratch, err
	}
	return stripe.VisitPostingRows(scratch, fn)
}

// VisitPostingRows visits a validated posting stripe in lexical order.
func (stripe *CompactPrimaryStripeView) VisitPostingRows(scratch []byte, fn func(uint8, []byte, []byte, bool) error) ([]byte, error) {
	if stripe == nil || stripe.Len() > CommonPrimaryLeafWideSlots {
		return scratch, primaryExactCorrupt("compact indexed leaf")
	}
	var err error
	for rank := 0; rank < stripe.Len(); rank++ {
		slot, ok := stripe.PostingSlot(rank)
		if !ok {
			return scratch, primaryExactCorrupt("compact posting slot")
		}
		scratch, err = stripe.visitPostingRow(rank, slot, scratch, fn)
		if err != nil {
			return scratch, err
		}
	}
	return scratch, nil
}

// OpenPostingStripe checks the indexed leaf identity and posting slot bound.
// Its view borrows the admitted page until the caller releases the page.
func OpenPostingStripe(page []byte, storeID [16]byte, bucket BucketID) (CompactPrimaryStripeView, error) {
	header, headerOK := decodePageHeader(page)
	if !headerOK || int(header.PageSize) != len(page) ||
		PageHeaderSize+int(header.PayloadLength)+PageTrailerSize > len(page) {
		return CompactPrimaryStripeView{}, primaryExactCorrupt("compact indexed leaf")
	}
	payloadEnd := PageHeaderSize + int(header.PayloadLength)
	payload := page[PageHeaderSize:payloadEnd:payloadEnd]
	if PrimaryLeafClassPayload(payload) != CommonPrimaryLeafCompact {
		return CompactPrimaryStripeView{}, primaryExactCorrupt("non-compact leaf")
	}
	stripe, ok := AdmittedCachedCompactPrimaryStripe(header, payload, storeID, bucket)
	if !ok || stripe.Len() > CommonPrimaryLeafWideSlots {
		return CompactPrimaryStripeView{}, primaryExactCorrupt("compact indexed leaf")
	}
	return stripe, nil
}

// VisitPrimaryLeafSelectedPostingRows materializes only the stable slots named
// by selected. It first maps occupied hash slots to lexical ranks, then visits
// those ranks in order. Sparse exact-index scans therefore do O(matches) row
// decoding and rendering instead of reconstructing every document in each
// touched bucket. Dead and absent bits are ignored.
func VisitPrimaryLeafSelectedPostingRows(
	page []byte, storeID [16]byte, bucket BucketID,
	bounds CommonPrimaryLeafBounds, selected [4]uint64, scratch []byte,
	fn func(slot uint8, key, raw []byte, overflow bool) error,
) ([]byte, error) {
	stripe, err := OpenPostingStripe(page, storeID, bucket)
	if err != nil {
		return scratch, err
	}
	return stripe.VisitSelectedPostingRows(selected, scratch, fn)
}

// VisitSelectedPostingRows visits a selection in lexical order. A singleton
// needs one rank lookup and no mask inversion or per-row selection checks.
func (stripe *CompactPrimaryStripeView) VisitSelectedPostingRows(selected [4]uint64, scratch []byte, fn func(uint8, []byte, []byte, bool) error) ([]byte, error) {
	if stripe == nil || stripe.Len() > CommonPrimaryLeafWideSlots {
		return scratch, primaryExactCorrupt("compact indexed leaf")
	}
	// Dense stripes use rank as the posting ID. Iterate only set bits,
	// preserving lexical order without a scan of all live rows.
	if len(stripe.slots) == 0 {
		for i, word := range selected {
			for ; word != 0; word &= word - 1 {
				rank := i*64 + bits.TrailingZeros64(word)
				if rank >= stripe.Len() {
					return scratch, nil
				}
				var err error
				scratch, err = stripe.visitPostingRow(rank, uint8(rank), scratch, fn)
				if err != nil {
					return scratch, err
				}
			}
		}
		return scratch, nil
	}
	slot := -1
	for i, word := range selected {
		if word == 0 {
			continue
		}
		if slot >= 0 || word&(word-1) != 0 {
			slot = -2
			break
		}
		slot = i*64 + bits.TrailingZeros64(word)
	}
	if slot == -1 {
		return scratch, nil
	}
	if slot >= 0 {
		rank, ok := stripe.RankAtSlot(uint8(slot))
		if !ok {
			return scratch, nil
		}
		return stripe.visitPostingRow(rank, uint8(slot), scratch, fn)
	}
	for rank, id := range stripe.slots {
		if selected[id>>6]&(uint64(1)<<(id&63)) == 0 {
			continue
		}
		var err error
		scratch, err = stripe.visitPostingRow(rank, id, scratch, fn)
		if err != nil {
			return scratch, err
		}
	}
	return scratch, nil
}

func (stripe *CompactPrimaryStripeView) visitPostingRow(rank int, id uint8, scratch []byte, fn func(uint8, []byte, []byte, bool) error) ([]byte, error) {
	scratch, ok := stripe.AppendKey(scratch[:0], rank)
	if !ok {
		return scratch, primaryExactCorrupt("compact posting key")
	}
	end := len(scratch)
	scratch, overflow, ok := stripe.AppendRawValue(scratch, rank)
	if !ok {
		return scratch, primaryExactCorrupt("compact posting row")
	}
	return scratch, fn(id, scratch[:end], scratch[end:], overflow)
}

// Level-zero layout 1 puts the reference after the prefix and elides it
// for successive members of the same pack. Layout 0 keeps the original
// reference-first records. Each page starts with its own full identity.
const catalogRepeatPack = byte(0x80)

func (v PrimaryExactCatalogView) readCatalogEntry(at int, prev PageRef) (PrimaryExactCatalogEntry, int, bool) {
	var entry PrimaryExactCatalogEntry
	raw := v.payload
	shared := raw[5] == 1
	entry.LegacyCuts = raw[6] == 0
	if !shared {
		if len(raw)-at < PageRefSize || !pageRefReservedZero(raw[at:at+PageRefSize]) {
			return entry, at, false
		}
		entry.Leaf = decodePageRef(raw[at : at+PageRefSize])
		at += PageRefSize
	}
	if len(raw)-at < 8 {
		return entry, at, false
	}
	entry.FirstTile = binary.LittleEndian.Uint32(raw[at:])
	entry.Flags = raw[at+4]
	n := int(raw[at+5])
	entry.Member = binary.LittleEndian.Uint16(raw[at+6:])
	at += 8
	if n > PrimaryExactCatalogPrefixBytes || n > len(raw)-at {
		return entry, at, false
	}
	entry.Prefix = raw[at : at+n : at+n]
	at += n
	if shared {
		if entry.Flags&catalogRepeatPack != 0 {
			if prev.Kind != PagePrimaryExactPack {
				return entry, at, false
			}
			entry.Leaf = prev
			entry.Flags &^= catalogRepeatPack
		} else {
			if len(raw)-at < PageRefSize || !pageRefReservedZero(raw[at:at+PageRefSize]) {
				return entry, at, false
			}
			entry.Leaf = decodePageRef(raw[at : at+PageRefSize])
			at += PageRefSize
		}
	}
	return entry, at, entry.Flags&^primaryExactCatalogFlags == 0
}
