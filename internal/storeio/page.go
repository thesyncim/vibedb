package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	// PageHeaderSize is the fixed, architecture-independent prefix shared by
	// every attached-Store page.
	PageHeaderSize = 64
	// PageTrailerSize stores CRC32C and its complement at the end of the
	// physical page. Keeping the trailer fixed makes the payload naturally
	// aligned and lets checksum code consume one contiguous prefix.
	PageTrailerSize = 8

	pageMagic   = "SJPAGE00"
	pageVersion = uint16(DevelopmentFormatVersion)
)

// ErrPageCorrupt reports a malformed, truncated, or checksum-invalid common
// Store page.
var ErrPageCorrupt = errors.New("vibedb: corrupt Store page")

// DevelopmentFormatVersion is zero for every on-disk schema while the format
// is unreleased. Layout changes edit schema zero in place and obsolete images
// fail closed; there are no compatibility decoders or per-schema versions.
const DevelopmentFormatVersion = uint32(0)

// PageKind identifies the pointer-free payload schema inside a common page.
// Values are durable format identifiers, not Go type ordinals.
type PageKind uint8

const (
	// PageOverflow is a continuation extent for a document or value too large
	// for one home page; the home page holds a PageRef into this chain.
	PageOverflow PageKind = iota + 1
	// PageIndexPosting is a packed posting-list page used by the in-memory heap
	// store's query-time index (see store/store_index_packed.go and
	// posting_page.go).
	PageIndexPosting
	// PageFreeImage and PageFreeDelta carry the free set as a base image plus a
	// chain of per-commit diffs.
	PageFreeImage
	// PageFreeDelta is one per-commit free-set diff in the image-plus-delta
	// chain described above.
	PageFreeDelta
	// PageFreeIndex names the image's segments so a fold rewrites only the
	// segments a commit touched; see free_index.go.
	PageFreeIndex
	// PageCatalogSegment carries the self-describing, canonical Store catalog.
	// It is deliberately distinct from every query accelerator: reopening a
	// file must select this decoder from the durable kind, never by guessing
	// from payload bytes.
	PageCatalogSegment
	// The hybrid primary is one durable graph, but each independently cached
	// schema has its own kind. Readers therefore select exactly one decoder from
	// the common header; no byte probing or legacy fallback is permitted.
	//
	// PagePrimaryCatalog is the graph root: the exact lexical catalog whose
	// leaves name each macro-tablet's root PageRef, suitable for
	// StateRoot.PrimaryRoot.
	PagePrimaryCatalog
	// PagePrimaryLocator is a tablet's local-ID locator page, mapping a stable
	// BucketID to the current leaf page and slot holding it.
	PagePrimaryLocator
	// PageTabletRoute is a tablet's segmented route block over its leaves.
	PageTabletRoute
	// PagePrimaryAnchor is a tablet's lexical anchor map: immutable interval
	// fences that route to stable BucketIDs.
	PagePrimaryAnchor
	// PagePrimaryLeaf is a primary leaf holding the ordered key/value records.
	PagePrimaryLeaf
	// PagePrimaryExactRoot names the immutable physical exact-index structure
	// built beside an ordered primary graph: per physical index, the leaf
	// count and the reference of its ordered term-leaf catalog.
	// PagePrimaryExactLeaf wraps one canonical IndexTermLeaf byte stream in
	// the common page envelope; a physical index spans an ordered set of such
	// leaves produced by the deterministic content-defined cutter.
	// PagePrimaryExactCatalog is one catalog page of that set: a level-0 page
	// carries ordered (pack or leaf ref, member ordinal, first tile, flags,
	// first-term prefix) entries, and a level-1 page carries ordered level-0
	// child references, bounding the catalog tree at depth two.
	PagePrimaryExactRoot
	PagePrimaryExactLeaf
	PagePrimaryExactCatalog
	// PagePrimaryExactPack stores one or more canonical exact-index leaves.
	// PagePrimaryExactInventory is the authoritative sorted enumeration of
	// unique physical packs reachable from an exact-index root.
	PagePrimaryExactPack
	PagePrimaryExactInventory
	// PageMigrationExactRun is an unreachable, authenticated external-sort run
	// used only while constructing a replacement exact-index generation.
	PageMigrationExactRun
	// PageMigrationStagingChain is an immutable backward link over the exact
	// extents incrementally reserved by one online generation migration.
	PageMigrationStagingChain
	// PageMigrationPadding authenticates unused tail quanta in a staging
	// extent. Making slack self-describing lets crash cleanup retire it without
	// trusting zero-filled or filesystem-specific sparse bytes.
	PageMigrationPadding
	// PageMigrationRetirementList is one page of an online migration's
	// retirement list: the extents that become free once its target is
	// installed. The list is written while the migration still owns every
	// extent it names and is the only input retirement reads.
	PageMigrationRetirementList
)

// PageHeader is the decoded identity of one immutable physical page. StoreID
// prevents cross-file grafting, LogicalID remains stable across copy-on-write
// replacement, and Generation identifies the version of that logical page.
// PayloadLength excludes the fixed header, zero padding, and checksum trailer.
type PageHeader struct {
	StoreID       [16]byte
	Generation    uint64
	LogicalID     uint64
	PageSize      uint32
	PayloadLength uint32
	Kind          PageKind
}

// matchesRef compares the identity fields carried in both the page and its
// reference. The reference's offset is checked separately against file bounds.
func (h *PageHeader) matchesRef(ref PageRef) bool {
	return h.LogicalID == ref.LogicalID && h.Generation == ref.Generation &&
		h.PageSize == ref.Length && h.Kind == ref.Kind
}

func (h *PageHeader) matches(storeID [16]byte, ref PageRef) bool {
	return h.StoreID == storeID && h.matchesRef(ref)
}

// InitPage clears one caller-owned physical page, writes its canonical header,
// and returns the exact payload window for the caller to fill. The returned
// slice aliases dst. Call SealPage only after filling it. No allocation is
// performed.
func InitPage(dst []byte, header PageHeader) ([]byte, error) {
	return header.initPage(dst, true)
}

// initPageAroundPayload is InitPage for an encoder that overwrites every
// payload byte before sealing: it writes the whole header, reserved bytes
// included, and zeroes only the padding between the payload and the trailer,
// so each byte of the page is written once. The returned window aliases dst
// and still holds whatever dst held; sealing it before the caller has filled
// all of it makes those bytes durable.
func initPageAroundPayload(dst []byte, header PageHeader) ([]byte, error) {
	return header.initPage(dst, false)
}

func (h *PageHeader) initPage(dst []byte, clearPayload bool) ([]byte, error) {
	if err := h.validate(); err != nil {
		return nil, err
	}
	if uint64(len(dst)) < uint64(h.PageSize) {
		return nil, fmt.Errorf("%w: page buffer has %d bytes, need %d", ErrInvalidWrite, len(dst), h.PageSize)
	}
	page := dst[:int(h.PageSize)]
	end := PageHeaderSize + int(h.PayloadLength)
	if clearPayload {
		clear(page)
	} else {
		clear(page[end : len(page)-PageTrailerSize])
	}
	h.writeTo(page)
	return page[PageHeaderSize:end:end], nil
}

// writeTo writes every byte of the canonical header, the reserved
// ranges as zero.
func (h *PageHeader) writeTo(page []byte) {
	copy(page[0:8], pageMagic)
	binary.LittleEndian.PutUint16(page[8:10], pageVersion)
	binary.LittleEndian.PutUint16(page[10:12], PageHeaderSize)
	page[12] = byte(h.Kind)
	clear(page[13:16])
	binary.LittleEndian.PutUint32(page[16:20], h.PageSize)
	binary.LittleEndian.PutUint32(page[20:24], h.PayloadLength)
	binary.LittleEndian.PutUint64(page[24:32], h.Generation)
	binary.LittleEndian.PutUint64(page[32:40], h.LogicalID)
	copy(page[40:56], h.StoreID[:])
	clear(page[56:PageHeaderSize])
}

// SealPage validates a page initialized by InitPage and writes its CRC32C
// trailer. Bytes outside the declared payload must remain zero, preventing
// stale buffer contents from becoming durable or leaking into deterministic
// images. No allocation is performed.
func SealPage(page []byte) (uint32, error) {
	return sealPage(page, true)
}

// sealInitializedPage is the internal fast path for encoders that call
// InitPage and write only through its capacity-clipped payload. InitPage has
// already cleared the padding, so rescanning it would add a second full-page
// pass without strengthening that construction path.
func sealInitializedPage(page []byte) (uint32, error) {
	return sealPage(page, false)
}

func sealPage(page []byte, validatePadding bool) (uint32, error) {
	header, ok := decodePageHeader(page)
	if !ok || uint64(len(page)) < uint64(header.PageSize) {
		return 0, fmt.Errorf("%w: invalid page header", ErrInvalidWrite)
	}
	page = page[:int(header.PageSize)]
	payloadEnd := PageHeaderSize + int(header.PayloadLength)
	trailer := len(page) - PageTrailerSize
	if !pageReservedZero(page) ||
		validatePadding && !allZero(page[payloadEnd:trailer]) {
		return 0, fmt.Errorf("%w: non-zero page reserved bytes or padding", ErrInvalidWrite)
	}
	checksum := PageChecksum(page[:trailer])
	binary.LittleEndian.PutUint32(page[trailer:trailer+4], checksum)
	binary.LittleEndian.PutUint32(page[trailer+4:], ^checksum)
	return checksum, nil
}

// CopyPageWithGeneration copies a validated page image into dst, updates its
// Generation header field, and re-seals its page checksum.
func CopyPageWithGeneration(dst, src []byte, generation uint64) error {
	if _, _, err := OpenPage(src); err != nil {
		return err
	}
	if len(dst) != len(src) || generation == 0 || generation >= uint64(1)<<48 {
		return ErrInvalidWrite
	}
	copy(dst, src)
	binary.LittleEndian.PutUint64(dst[24:32], generation)
	_, err := SealPage(dst)
	return err
}

// OpenPage verifies and decodes one physical page, returning a capacity-clipped
// payload view that borrows src. Unknown kinds, non-canonical reserved
// bytes, impossible lengths, and checksum failures are rejected before a
// payload byte is trusted. Padding is checksum-covered but deliberately not
// scanned a second time; InitPage and SealPage enforce zero padding on writers,
// and the clipped view makes padding inaccessible to readers. No allocation is
// performed on success.
func OpenPage(src []byte) (PageHeader, []byte, error) {
	header, ok := decodePageHeader(src)
	if !ok || uint64(len(src)) < uint64(header.PageSize) {
		return PageHeader{}, nil, fmt.Errorf("%w: header", ErrPageCorrupt)
	}
	page := src[:int(header.PageSize)]
	payloadEnd := PageHeaderSize + int(header.PayloadLength)
	trailer := len(page) - PageTrailerSize
	checksum := binary.LittleEndian.Uint32(page[trailer : trailer+4])
	if binary.LittleEndian.Uint32(page[trailer+4:]) != ^checksum ||
		PageChecksum(page[:trailer]) != checksum {
		return PageHeader{}, nil, fmt.Errorf("%w: checksum", ErrPageCorrupt)
	}
	if !pageReservedZero(page) {
		return PageHeader{}, nil, fmt.Errorf("%w: reserved bytes", ErrPageCorrupt)
	}
	return header, page[PageHeaderSize:payloadEnd:payloadEnd], nil
}

func pageReservedZero(page []byte) bool {
	return page[13]|page[14]|page[15] == 0 &&
		binary.LittleEndian.Uint64(page[56:PageHeaderSize]) == 0
}

func decodePageHeader(src []byte) (PageHeader, bool) {
	if len(src) < PageHeaderSize || string(src[0:8]) != pageMagic ||
		binary.LittleEndian.Uint16(src[8:10]) != pageVersion ||
		binary.LittleEndian.Uint16(src[10:12]) != PageHeaderSize {
		return PageHeader{}, false
	}
	header := PageHeader{
		Kind:          PageKind(src[12]),
		PageSize:      binary.LittleEndian.Uint32(src[16:20]),
		PayloadLength: binary.LittleEndian.Uint32(src[20:24]),
		Generation:    binary.LittleEndian.Uint64(src[24:32]),
		LogicalID:     binary.LittleEndian.Uint64(src[32:40]),
	}
	copy(header.StoreID[:], src[40:56])
	return header, header.validate() == nil
}

func (h *PageHeader) validate() error {
	if h.StoreID == ([16]byte{}) || h.Generation == 0 || h.LogicalID == 0 {
		return fmt.Errorf("%w: zero page identity", ErrInvalidWrite)
	}
	if !validPageKind(h.Kind) {
		return fmt.Errorf("%w: page kind", ErrInvalidWrite)
	}
	if !validPageExtentSize(h.Kind, h.PageSize) ||
		uint64(h.PayloadLength) > uint64(h.PageSize)-PageHeaderSize-PageTrailerSize {
		return fmt.Errorf("%w: page or payload size", ErrInvalidWrite)
	}
	return nil
}

// validPageExtentSize keeps metadata and value formats without complete typed
// support on the power-of-two allocation geometry. Primary document and
// overflow extents have end-to-end exact-quantum allocation, validation,
// caching, retirement, and recovery support.
func validPageExtentSize(kind PageKind, size uint32) bool {
	if validPhysicalPageSize(size) {
		return true
	}
	switch kind {
	case PageOverflow, PagePrimaryLeaf, PagePrimaryExactPack, PagePrimaryExactInventory:
		return size >= physicalPageQuantum && size%physicalPageQuantum == 0
	default:
		return false
	}
}

func validPageKind(kind PageKind) bool {
	return kind >= PageOverflow && kind <= PageMigrationRetirementList
}
