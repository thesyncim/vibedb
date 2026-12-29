package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
)

// The segmented tablet router is the production-candidate form of the 18/12
// primary routing experiment. One tablet has a 4 KiB root, an exact 8 KiB
// LocalID locator, and at most sixteen independently replaceable 8 KiB common
// PagePrimaryAnchor pages. A locator value is (stable page ID << 8) | stable
// row slot. Lexical ranks are a separate permutation inside each anchor page.
//
// The leaf handle is eighteen bytes:
//
//	u48 absolute offset in 8-byte units
//	u48 generation
//	u16 exact length minus one
//	4-byte zone
//
// Exact length is needed for byte-packed cold leaves. LogicalID is derived from
// BucketID and Kind is fixed by the tablet root, so neither is duplicated.
const (
	SegmentedTabletRouterRootBytes       = 4 << 10
	SegmentedTabletRouterLocatorBytes    = 8 << 10
	SegmentedTabletRouterAnchorPageBytes = 8 << 10
	SegmentedTabletRouterMaxPages        = 16
	SegmentedTabletRouterRowsPerPage     = 256
	SegmentedTabletRouterHandleBytes     = 18

	// Logical IDs form one explicit, disjoint durable namespace. Every possible
	// 30-bit leaf identity comes first, followed by every possible
	// (18-bit tablet, 4-bit stable anchor-page) identity. The remaining hybrid
	// primary bands follow; dynamically allocated overflow, indexes, and
	// configuration pages start only after that complete shared namespace.
	SegmentedTabletRouterLeafLogicalIDBase     = PrimaryLeafLogicalIDBase
	SegmentedTabletRouterLeafLogicalIDLimit    = PrimaryLeafLogicalIDLimit
	SegmentedTabletRouterAnchorLogicalIDBase   = PrimaryAnchorLogicalIDBase
	SegmentedTabletRouterAnchorLogicalIDLimit  = PrimaryAnchorLogicalIDLimit
	SegmentedTabletRouterFirstDynamicLogicalID = PrimaryFirstDynamicLogicalID

	segmentedTabletRouterRootHeaderBytes = 64
	segmentedTabletRouterRootRefBytes    = 13
	segmentedTabletRouterRootRefsAt      = segmentedTabletRouterRootHeaderBytes
	segmentedTabletRouterRootRanksAt     = segmentedTabletRouterRootRefsAt + SegmentedTabletRouterMaxPages*segmentedTabletRouterRootRefBytes
	segmentedTabletRouterRootOffsetsAt   = segmentedTabletRouterRootRanksAt + SegmentedTabletRouterMaxPages
	segmentedTabletRouterRootKeysAt      = segmentedTabletRouterRootOffsetsAt + (SegmentedTabletRouterMaxPages+1)*2
	segmentedTabletRouterRootTrailerAt   = SegmentedTabletRouterRootBytes - 8
	// The common page header owns StoreID, logical identity, generation,
	// physical size, kind, flags, and checksum. The anchor payload repeats
	// none of them: its eight-byte header is count, key bytes, common-prefix
	// width, head width, and two reserved zero bytes.
	segmentedTabletRouterAnchorPayloadHeaderBytes = 8
	segmentedTabletRouterAnchorRanksAt            = PageHeaderSize +
		segmentedTabletRouterAnchorPayloadHeaderBytes
	segmentedTabletRouterAnchorLocalIDsAt   = segmentedTabletRouterAnchorRanksAt + SegmentedTabletRouterRowsPerPage
	segmentedTabletRouterAnchorHandlesAt    = segmentedTabletRouterAnchorLocalIDsAt + SegmentedTabletRouterRowsPerPage*2
	segmentedTabletRouterAnchorOffsetsAt    = segmentedTabletRouterAnchorHandlesAt + SegmentedTabletRouterRowsPerPage*SegmentedTabletRouterHandleBytes
	segmentedTabletRouterAnchorKeysAt       = segmentedTabletRouterAnchorOffsetsAt + (SegmentedTabletRouterRowsPerPage+1)*2
	segmentedTabletRouterAnchorTrailerAt    = SegmentedTabletRouterAnchorPageBytes - PageTrailerSize
	segmentedTabletRouterAnchorPayloadBytes = SegmentedTabletRouterAnchorPageBytes -
		PageHeaderSize - PageTrailerSize
	segmentedTabletRouterAnchorKeyCapacity = segmentedTabletRouterAnchorTrailerAt - segmentedTabletRouterAnchorKeysAt

	segmentedTabletRouterRestart   = 16
	segmentedTabletRouterEmpty     = uint16(0xffff)
	segmentedTabletRouterVersion   = DevelopmentFormatVersion
	segmentedTabletRouterRootMagic = "STRROOT0"
)

var (
	// ErrSegmentedTabletRouterCorrupt reports that a router image failed
	// checksum or structural admission and must not be routed against.
	ErrSegmentedTabletRouterCorrupt = errors.New(
		"vibedb: corrupt segmented tablet router image",
	)
	// ErrSegmentedTabletRouterNoSpace reports that the image cannot admit
	// another route entry.
	ErrSegmentedTabletRouterNoSpace = errors.New(
		"vibedb: segmented tablet router image has no space",
	)
	// ErrSegmentedTabletRouterNotFound reports that no bucket routes the queried
	// key.
	ErrSegmentedTabletRouterNotFound = errors.New(
		"vibedb: segmented tablet router bucket not found",
	)
)

// SegmentedTabletRouterHeader is the root identity. AnchorKind identifies
// the fixed 8 KiB routing pages; LeafKind identifies the exact-length handles.
type SegmentedTabletRouterHeader struct {
	StoreID    [16]byte
	TabletID   uint32
	Generation uint64
	AnchorKind PageKind
	LeafKind   PageKind
}

// SegmentedTabletRouterLeaf is canonical encoder input. Leaves must be in
// strict lexical fence order. The first fence must be empty and denotes
// negative infinity. LocalID is stable and unique inside the tablet.
type SegmentedTabletRouterLeaf struct {
	LocalID uint16
	Fence   []byte
	Ref     PageRef
	Zone    BucketZone
}

// SegmentedTabletRouterRoute is a complete resident route. Hash is carried
// through to the ordered hash leaf, avoiding a second primary-key hash.
type SegmentedTabletRouterRoute struct {
	Bucket  BucketID
	Hash    uint64
	PageID  uint8
	RowSlot uint8
	Ref     PageRef
	Zone    BucketZone
}

type segmentedTabletRouterAnchorView struct {
	image      []byte
	ranks      []byte
	localIDs   []byte
	handles    []byte
	offsets    []byte
	keys       []byte
	heads      []byte
	headValid  []byte
	tabletID   uint32
	generation uint64
	pageID     uint8
	count      uint16
	common     uint8
	headBytes  uint8
	leafKind   PageKind
}

// SegmentedTabletRouterView borrows all checksum-admitted images. The fixed
// array avoids heap allocation and makes posting-driven page selection direct.
type SegmentedTabletRouterView struct {
	root        []byte
	locator     []byte
	pages       [SegmentedTabletRouterMaxPages]segmentedTabletRouterAnchorView
	rootRefs    []byte
	rootRanks   []byte
	rootOffsets []byte
	rootKeys    []byte
	storeID     [16]byte
	tabletID    uint32
	generation  uint64
	pageCount   uint8
	anchorKind  PageKind
	leafKind    PageKind
}

// SegmentedTabletRouterCursor walks current leaves in lexical order without
// following sibling pointers. Returned key-independent routes are exact.
type SegmentedTabletRouterCursor struct {
	view     *SegmentedTabletRouterView
	pageRank uint8
	rowRank  uint16
	valid    bool
}

// SegmentedTabletRouterCOWResult reports the exact immutable rewrite set.
type SegmentedTabletRouterCOWResult struct {
	Root       []byte
	AnchorPage []byte
	PageID     uint8
	Bytes      int
}

// SegmentedTabletRouterSplitResult reports one structural split. Locator,
// root, and both output anchor pages form one atomic publication unit.
type SegmentedTabletRouterSplitResult struct {
	Root        []byte
	Locator     []byte
	LeftPage    []byte
	RightPage   []byte
	LeftPageID  uint8
	RightPageID uint8
	Bytes       int
}

// SegmentedTabletRouterLeafSplitResult reports the localized persistent
// rewrite set for inserting the right half of one split leaf. A non-full
// source anchor rewrites one anchor; a full source anchor rewrites it and one
// newly appended stable anchor page. Locator and root are always rewritten.
type SegmentedTabletRouterLeafSplitResult struct {
	Root        []byte
	Locator     []byte
	LeftPage    []byte
	RightPage   []byte
	LeftPageID  uint8
	RightPageID uint8
	PageCount   uint8
	Bytes       int
}

// SegmentedTabletRouterLeafPartitionResult reports a localized replacement of
// one anchor row by several rows. The locator, selected anchor, and tablet root
// are one immutable publication unit.
type SegmentedTabletRouterLeafPartitionResult struct {
	Root    []byte
	Locator []byte
	Page    []byte
	PageID  uint8
	Bytes   int
}

// SegmentedTabletRouterLeafRemoveResult reports the localized persistent
// rewrite set for removing one leaf from a non-singleton anchor. The stable
// anchor page remains allocated; only that anchor, its dense locator, and the
// segmented root are rewritten.
type SegmentedTabletRouterLeafRemoveResult struct {
	Root      []byte
	Locator   []byte
	Page      []byte
	PageID    uint8
	LocalID   uint16
	PageCount uint8
	Bytes     int
}

type segmentedTabletRouterFence struct {
	a, b, c []byte
}

func (f segmentedTabletRouterFence) length() int {
	return len(f.a) + len(f.b) + len(f.c)
}

func (f segmentedTabletRouterFence) at(index int) byte {
	if index < len(f.a) {
		return f.a[index]
	}
	index -= len(f.a)
	if index < len(f.b) {
		return f.b[index]
	}
	return f.c[index-len(f.b)]
}

func (f segmentedTabletRouterFence) copyTo(dst []byte, from int) int {
	n := 0
	if from < len(f.a) {
		n += copy(dst[n:], f.a[from:])
		from = 0
	} else {
		from -= len(f.a)
	}
	if from < len(f.b) {
		n += copy(dst[n:], f.b[from:])
		from = 0
	} else {
		from -= len(f.b)
	}
	if from < len(f.c) {
		n += copy(dst[n:], f.c[from:])
	}
	return n
}

func segmentedTabletRouterFencePrefix(
	left, right segmentedTabletRouterFence,
) int {
	limit := min(left.length(), right.length())
	for at := range limit {
		if left.at(at) != right.at(at) {
			return at
		}
	}
	return limit
}

func validTabletGeneration(gen uint64) bool {
	return gen != 0 && gen < uint64(1)<<48
}

func claimLocalID(used *[TabletLocalIdentityLocalCount / 64]uint64, localID uint16) bool {
	word, bit := localID>>6, uint64(1)<<(localID&63)
	if used[word]&bit != 0 {
		return false
	}
	used[word] |= bit
	return true
}

func segmentedTabletAnchorCommonPrefix(count int, fenceAt func(int) segmentedTabletRouterFence) int {
	first := fenceAt(0)
	common := first.length()
	for rank := 1; rank < count; rank++ {
		common = min(common, segmentedTabletRouterFencePrefix(first, fenceAt(rank)))
	}
	return min(common, 255)
}

func segmentedTabletAnchorFenceStep(
	rank int, fence, restart segmentedTabletRouterFence, common int,
) (shared, suffix int, nextRestart segmentedTabletRouterFence) {
	if rank%segmentedTabletRouterRestart == 0 {
		nextRestart = fence
	} else {
		nextRestart = restart
		shared = max(0, segmentedTabletRouterFencePrefix(restart, fence)-common)
	}
	return shared, fence.length() - common - shared, nextRestart
}

func segmentedTabletRouterChooseHeadBytes(dataBytes, count int) int {
	const validBytes = SegmentedTabletRouterRowsPerPage / 8
	for _, candidate := range [...]int{4, 2, 1} {
		if dataBytes+count*candidate+validBytes <= segmentedTabletRouterAnchorKeyCapacity {
			return candidate
		}
	}
	return 0
}

func segmentedTabletRouterCompareFenceSuffixKey(restartPrefix, suffix, key []byte) int {
	if len(restartPrefix) != 0 {
		if len(key) == 0 {
			return 1
		}
		if order := bytes.Compare(restartPrefix[:min(len(restartPrefix), len(key))], key[:min(len(restartPrefix), len(key))]); order != 0 {
			return order
		}
		if len(restartPrefix) > len(key) {
			return 1
		}
		key = key[len(restartPrefix):]
	}
	return bytes.Compare(suffix, key)
}

func segmentedTabletRouterCompareFences(
	left, right segmentedTabletRouterFence,
) int {
	limit := min(left.length(), right.length())
	for at := range limit {
		if left.at(at) < right.at(at) {
			return -1
		}
		if left.at(at) > right.at(at) {
			return 1
		}
	}
	return left.length() - right.length()
}

// TabletLayout borrows the ordered leaves through encoding. A writer may fill
// in page references after allocation. Local IDs and fences must stay fixed.
type TabletLayout struct {
	leaves []SegmentedTabletRouterLeaf
	ends   [SegmentedTabletRouterMaxPages]int
	count  int
}

// PlanTabletLayout computes the anchor boundaries once for budgeting,
// allocation and encoding. The zero value cannot encode a tablet.
func PlanTabletLayout(leaves []SegmentedTabletRouterLeaf) (TabletLayout, error) {
	ends, count, err := PlanSegmentedTabletRouterAnchors(leaves)
	if err != nil {
		return TabletLayout{}, err
	}
	return TabletLayout{leaves: leaves, ends: ends, count: count}, nil
}

func (l *TabletLayout) PageCount() int { return l.count }

// Both bulk builders assign local IDs in lexical order. Derive their
// coordinates from the actual page breaks, including short anchor pages.
func (l *TabletLayout) fillOrderedLocators(dst []GlobalTabletCatalogLocatorEntry) {
	first := 0
	for page, end := range l.ends[:l.count] {
		for rank := first; rank < end; rank++ {
			dst[rank] = GlobalTabletCatalogLocatorEntry{LocalID: l.leaves[rank].LocalID, PageID: uint8(page), RowSlot: uint8(rank - first), State: GlobalTabletCatalogLocatorLive}
		}
		first = end
	}
}

// The locator and anchor ID arrays both use 0xffff for an empty slot.
func fillEmptyTabletIDs(dst []byte) {
	for len(dst) >= 8 {
		binary.LittleEndian.PutUint64(dst, ^uint64(0))
		dst = dst[8:]
	}
	for i := range dst {
		dst[i] = 0xff
	}
}

func SegmentedTabletRouterLeafLogicalID(bucket BucketID) (uint64, bool) {
	if uint32(bucket) >= PrimaryBucketIDLimit {
		return 0, false
	}
	return SegmentedTabletRouterLeafLogicalIDBase + uint64(bucket), true
}

// SegmentedTabletRouterAnchorLogicalID derives the collision-free durable
// logical ID for one stable anchor-page identity.
func SegmentedTabletRouterAnchorLogicalID(
	tabletID uint32, pageID uint8,
) (uint64, bool) {
	if tabletID >= TabletLocalIdentityTabletCount ||
		pageID >= SegmentedTabletRouterMaxPages {
		return 0, false
	}
	ordinal := uint64(tabletID)*SegmentedTabletRouterMaxPages +
		uint64(pageID)
	return SegmentedTabletRouterAnchorLogicalIDBase + ordinal, true
}

// segmentedTabletRouterAnchorLogicalID is the terse internal form used only
// after geometry has already been validated.
func segmentedTabletRouterAnchorLogicalID(
	tabletID uint32, pageID uint8,
) uint64 {
	logicalID, _ := SegmentedTabletRouterAnchorLogicalID(tabletID, pageID)
	return logicalID
}

// SegmentedTabletRouterIsDynamicLogicalID reports whether id is available
// to tablet roots, catalogs, indexes, and other non-derived logical pages.
func SegmentedTabletRouterIsDynamicLogicalID(id uint64) bool {
	return id >= SegmentedTabletRouterFirstDynamicLogicalID
}
