package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"unsafe"
)

// The global tablet catalog closes the two durable routing links:
//
//   - an exact lexical catalog whose leaves name TabletRoot PageRefs; and
//   - independently cacheable tablet roots and 14-bit local-ID locators.
//
// The normal catalog has two levels. A rare third level is available for
// adversarial 256-byte separators. With the conservative no-prefix-sharing
// bound, an 8 KiB node admits at least 28 children and the 64 KiB root admits
// at least 235. Three levels therefore cover 235*28*28 = 184,240 tablets,
// above the 174,000-tablet 100-billion-document design bound. The exact writer
// still measures every real image and fails closed on overflow.
//
// Every view borrows one admitted image. There is no Go object per tablet:
// the resident object is one catalog root, while catalog branches/leaves,
// tablet roots, locators, and anchor pages are ordinary cache frames.
const (
	GlobalTabletCatalogRootBytes              = 64 << 10
	GlobalTabletCatalogSingleRootBytes        = 4096
	GlobalTabletCatalogNodeBytes              = 8 << 10
	GlobalTabletCatalogTabletBytes            = 8 << 10
	GlobalTabletCatalogLocatorBytes           = 8 << 10
	GlobalTabletCatalogHandleBytes            = 12
	GlobalTabletCatalogNodePayloadHeaderBytes = 32
	GlobalTabletCatalogLocatorHeader          = 32
	GlobalTabletCatalogRootHeader             = 64

	GlobalTabletCatalogMaxLeafPages   = 1 << 13
	GlobalTabletCatalogMaxBranchPages = 1 << 9
	// GlobalTabletCatalogMinimumNodeFanout is the exact lower bound for an
	// 8 KiB catalog node with adversarial 255-byte separators.
	GlobalTabletCatalogMinimumNodeFanout = 28

	GlobalTabletCatalogLeafLogicalIDBase        = PrimaryLeafLogicalIDBase
	GlobalTabletCatalogLeafLogicalIDLimit       = PrimaryLeafLogicalIDLimit
	GlobalTabletCatalogAnchorLogicalIDBase      = PrimaryAnchorLogicalIDBase
	GlobalTabletCatalogAnchorLogicalIDLimit     = PrimaryAnchorLogicalIDLimit
	GlobalTabletCatalogTabletRootLogicalIDBase  = PrimaryTabletRootLogicalIDBase
	GlobalTabletCatalogTabletRootLogicalIDLimit = PrimaryTabletRootLogicalIDLimit
	GlobalTabletCatalogLocatorLogicalIDBase     = PrimaryLocatorLogicalIDBase
	GlobalTabletCatalogLocatorLogicalIDLimit    = PrimaryLocatorLogicalIDLimit
	GlobalTabletCatalogLeafPageLogicalIDBase    = PrimaryCatalogLeafLogicalIDBase
	GlobalTabletCatalogLeafPageLogicalIDLimit   = PrimaryCatalogLeafLogicalIDLimit
	GlobalTabletCatalogBranchPageLogicalIDBase  = PrimaryCatalogBranchLogicalIDBase
	GlobalTabletCatalogBranchPageLogicalIDLimit = PrimaryCatalogBranchLogicalIDLimit
	GlobalTabletCatalogRootLogicalID            = PrimaryCatalogRootLogicalID
	GlobalTabletCatalogFirstDynamicLogicalID    = PrimaryFirstDynamicLogicalID

	globalTabletCatalogNodeVersion    = DevelopmentFormatVersion
	globalTabletCatalogLocatorVersion = DevelopmentFormatVersion
	globalTabletCatalogRootVersion    = DevelopmentFormatVersion
	globalTabletCatalogPackedBits     = 14
	globalTabletCatalogPackedBytes    = TabletLocalIdentityLocalCount * globalTabletCatalogPackedBits / 8
)

var (
	// ErrGlobalTabletCatalogCorrupt reports that a catalog page failed checksum
	// or structural admission and must not be routed against.
	ErrGlobalTabletCatalogCorrupt = errors.New(
		"vibedb: corrupt global tablet catalog page",
	)
	// ErrGlobalTabletCatalogNoSpace reports that a node cannot admit another
	// child; the builder must add a level or split.
	ErrGlobalTabletCatalogNoSpace = errors.New(
		"vibedb: global tablet catalog page has no space",
	)
)

// GlobalTabletCatalogNodeLevel identifies the exact child identity derived
// from a node row. A leaf names tablet roots; a branch names leaf pages; a root
// names either leaves (normal two-level form) or branches (rare three-level
// form).
type GlobalTabletCatalogNodeLevel uint8

const (
	GlobalTabletCatalogLeaf GlobalTabletCatalogNodeLevel = iota
	GlobalTabletCatalogBranch
	GlobalTabletCatalogRoot
)

// GlobalTabletCatalogNodeHeader is construction metadata. Page Kind is the
// outer common-page discriminator. Child Kind and fixed ChildLength make every
// packed child handle recoverable without storing duplicate logical IDs.
type GlobalTabletCatalogNodeHeader struct {
	StoreID    [16]byte
	Generation uint64
	LogicalID  uint64
	PageID     uint32
	Level      GlobalTabletCatalogNodeLevel
	Bounds     GlobalTabletCatalogBounds
	// RootChildLevel is Leaf in the normal two-level tree and Branch in the
	// rare adversarial three-level tree. It is ignored below the root.
	RootChildLevel GlobalTabletCatalogNodeLevel
	Kind           PageKind
	ChildKind      PageKind
	ChildLength    uint32
}

// GlobalTabletCatalogNodeEntry is one exact lexical floor and child. Floor
// zero must be empty. Subsequent floors are shortest exact separators.
type GlobalTabletCatalogNodeEntry struct {
	Floor []byte
	ID    uint32
	Ref   PageRef
}

// GlobalTabletCatalogNodeView borrows one common page, its exact front-coded
// floor map, and its packed physical handles.
type GlobalTabletCatalogNodeView struct {
	image       []byte
	payload     []byte
	handles     []byte
	heads       []byte
	floors      TabletAnchorMapView
	header      PageHeader
	level       GlobalTabletCatalogNodeLevel
	childLevel  GlobalTabletCatalogNodeLevel
	pageID      uint32
	childKind   PageKind
	childLength uint32
	headBytes   uint8
	bounds      GlobalTabletCatalogBounds
}

// GlobalTabletCatalogNodeRoute is the next cache acquisition. ID is a
// TabletID at a leaf, a leaf-page ID at a branch, or the selected child ID at
// a root.
type GlobalTabletCatalogNodeRoute struct {
	ID      uint32
	Ordinal uint16
	Ref     PageRef
}

// GlobalTabletCatalogNodeHandleRewrite is one child replacement in a batched
// immutable node rewrite. IDs have the same level-dependent meaning as
// GlobalTabletCatalogNodeRoute.ID.
type GlobalTabletCatalogNodeHandleRewrite struct {
	ID  uint32
	Ref PageRef
}

// GlobalTabletCatalogNodeSplitResult is the canonical two-node image and the
// exact floor its parent must insert for Right.
type GlobalTabletCatalogNodeSplitResult struct {
	Left          []byte
	Right         []byte
	PromotedFloor []byte
}

// GlobalTabletCatalogRootPromotion is the canonical three-level image created
// when a two-level root can no longer name another catalog leaf directly.
type GlobalTabletCatalogRootPromotion struct {
	Root        []byte
	LeftBranch  []byte
	RightBranch []byte
}

// GlobalTabletCatalogNodeCursor walks the tablet entries of one catalog node in
// lexical fence order, layering a TabletAnchorMapCursor over the node's borrowed
// view. It never follows child PageRefs.
type GlobalTabletCatalogNodeCursor struct {
	node   *GlobalTabletCatalogNodeView
	cursor TabletAnchorMapCursor
}

// GlobalTabletCatalogLocatorState occupies the high two bits of each packed
// 14-bit locator. The low twelve bits are pageID:4,rowSlot:8. Retired preserves
// the last location for validation/debugging; reuse remains conservatively
// gated by the selecting snapshot generation.
type GlobalTabletCatalogLocatorState uint8

const (
	GlobalTabletCatalogLocatorEmpty GlobalTabletCatalogLocatorState = iota
	GlobalTabletCatalogLocatorLive
	GlobalTabletCatalogLocatorRetired
	globalTabletCatalogLocatorReserved
)

// GlobalTabletCatalogLocatorEntry is one locator row: a LocalID and the anchor
// page and row slot it currently resolves to, plus the slot's lifecycle State.
type GlobalTabletCatalogLocatorEntry struct {
	LocalID uint16
	PageID  uint8
	RowSlot uint8
	State   GlobalTabletCatalogLocatorState
}

// GlobalTabletCatalogLocatorView is a borrowed, allocation-free read view over
// one admitted locator image. It resolves a tablet's LocalIDs to their current
// anchor page and slot and aliases the page bytes for the lease's lifetime.
type GlobalTabletCatalogLocatorView struct {
	image      []byte
	packed     []byte
	header     PageHeader
	ref        PageRef
	tabletID   uint32
	live       uint16
	retired    uint16
	reuseFloor uint64
	bounds     GlobalTabletCatalogBounds
}

// GlobalTabletCatalogTabletRootView is an independently admitted 8 KiB
// wrapper around the proven segmented-root codec. The wrapper's common-page
// checksum binds a complete, discoverable locator PageRef to that root.
type GlobalTabletCatalogTabletRootView struct {
	image   []byte
	payload []byte
	header  PageHeader
	inner   globalTabletCatalogSegmentedRootView
	locator PageRef
	bounds  GlobalTabletCatalogBounds
}

// This compact root-only view deliberately excludes the full segmented router's
// [16]anchor-view array. A cached tablet root therefore retains borrowed byte
// slices and scalars only; selected anchor views exist only for selected cache
// frames and cannot create a per-tablet heap/object graph.
type globalTabletCatalogSegmentedRootView struct {
	root        []byte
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

// GlobalTabletCatalogAnchorRoute pairs an anchor page's stable page ID within
// its tablet with that page's current physical PageRef.
type GlobalTabletCatalogAnchorRoute struct {
	PageID uint8
	Ref    PageRef
}

// GlobalTabletCatalogAnchorHandleRewrite is one stable anchor-row leaf
// replacement. A checkpoint may combine several rows from one anchor page
// into one immutable after-image.
type GlobalTabletCatalogAnchorHandleRewrite struct {
	Route SegmentedTabletRouterRoute
	Ref   PageRef
}

// GlobalTabletCatalogAnchorRefRewrite is one anchor-page replacement in a
// tablet root.
type GlobalTabletCatalogAnchorRefRewrite struct {
	PageID uint8
	Ref    PageRef
}

// GlobalTabletCatalogAnchorView is a borrowed view binding one tablet anchor
// page to its locator page and tablet identity, so a lexical route and its
// LocalID resolution share one admitted image.
type GlobalTabletCatalogAnchorView struct {
	page     segmentedTabletRouterAnchorView
	ref      PageRef
	locator  PageRef
	tabletID uint32
}

// GlobalTabletCatalogLeafSplitPlan is the exact geometry decision for one
// localized leaf split. Its details remain opaque so callers cannot invent a
// row-count plan that diverges from the encoded fence layout.
type GlobalTabletCatalogLeafSplitPlan struct {
	splitRank     uint16
	newAnchor     bool
	tabletRebuild bool
}

// NeedsNewAnchor reports whether the localized plan adds one stable anchor ID.
func (p GlobalTabletCatalogLeafSplitPlan) NeedsNewAnchor() bool {
	return p.newAnchor
}

// RequiresTabletRebuild reports that the edit cannot remain localized. This
// includes a full sixteen-anchor root and any prospective split whose two
// encoded halves or additional root floor cannot be represented exactly.
func (p GlobalTabletCatalogLeafSplitPlan) RequiresTabletRebuild() bool {
	return p.tabletRebuild
}

// GlobalTabletCatalogLeafPartitionPlan is the exact geometry decision for a
// bounded replacement of one leaf by several lexical leaves in its existing
// anchor page. The caller supplies the canonical right-hand fences; this plan
// only certifies that the selected page can encode the complete replacement.
// A page overflow deliberately reports RequiresTabletRebuild so callers retain
// the existing whole-tablet fallback.
type GlobalTabletCatalogLeafPartitionPlan struct {
	replacementCount uint16
	tabletRebuild    bool
}

// RequiresTabletRebuild reports that the selected anchor cannot encode the
// complete partition without changing its stable page geometry.
func (p GlobalTabletCatalogLeafPartitionPlan) RequiresTabletRebuild() bool {
	return p.tabletRebuild
}

// ReplacementCount returns the number of output leaves in the partition.
func (p GlobalTabletCatalogLeafPartitionPlan) ReplacementCount() int {
	return int(p.replacementCount)
}

// GlobalTabletCatalogCatalogBounds is the computed geometry of a catalog tree
// for a given tablet count and worst-case fence width: fanouts, page and level
// counts, and the COW, disk, and resident byte budgets. The builder uses it to
// size the catalog and fail closed before it exceeds MaximumTablets.
type GlobalTabletCatalogCatalogBounds struct {
	Tablets        uint64
	MaxFenceBytes  int
	LeafFanout     int
	RootFanout     int
	LeafPages      uint64
	BranchPages    uint64
	Levels         int
	PointPages     int
	COWBytes       uint64
	DiskBytes      uint64
	ResidentBytes  uint64
	MaximumTablets uint64
}

// GlobalTabletCatalogBounds is snapshot-owned admission context. StoreID
// lets common-page admission reject checksum-valid cross-Store grafts,
// SelectedRootGeneration rejects references born after the selecting snapshot,
// FileEnd rejects out-of-file references, and NextLogicalID bounds the
// allocated logical namespace. PageRef itself has no StoreID, so raw
// non-common-page acquisition must retain this Store context until admission.
type GlobalTabletCatalogBounds struct {
	StoreID                [16]byte
	SelectedRootGeneration uint64
	FileEnd                uint64
	NextLogicalID          uint64
}

func GlobalTabletCatalogAnchorLogicalID(tabletID uint32, pageID uint8) (uint64, bool) {
	if tabletID >= TabletLocalIdentityTabletCount ||
		pageID >= SegmentedTabletRouterMaxPages {
		return 0, false
	}
	return GlobalTabletCatalogAnchorLogicalIDBase +
		uint64(tabletID)*SegmentedTabletRouterMaxPages + uint64(pageID), true
}

func GlobalTabletCatalogTabletRootLogicalID(tabletID uint32) (uint64, bool) {
	if tabletID >= TabletLocalIdentityTabletCount {
		return 0, false
	}
	return GlobalTabletCatalogTabletRootLogicalIDBase + uint64(tabletID), true
}

func GlobalTabletCatalogLocatorLogicalID(tabletID uint32) (uint64, bool) {
	if tabletID >= TabletLocalIdentityTabletCount {
		return 0, false
	}
	return GlobalTabletCatalogLocatorLogicalIDBase + uint64(tabletID), true
}

func GlobalTabletCatalogCatalogLeafLogicalID(pageID uint32) (uint64, bool) {
	if pageID >= GlobalTabletCatalogMaxLeafPages {
		return 0, false
	}
	return GlobalTabletCatalogLeafPageLogicalIDBase + uint64(pageID), true
}

func GlobalTabletCatalogCatalogBranchLogicalID(pageID uint32) (uint64, bool) {
	if pageID >= GlobalTabletCatalogMaxBranchPages {
		return 0, false
	}
	return GlobalTabletCatalogBranchPageLogicalIDBase + uint64(pageID), true
}

// GlobalTabletCatalogWorstCaseFanout returns a universal lower bound for
// valid floors no longer than maxFenceBytes. It charges two front-code bytes,
// the complete fence, offset/bucket metadata, one packed handle, both schema
// envelopes, and checks the real anchor-map geometry at every candidate count.
func GlobalTabletCatalogWorstCaseFanout(pageBytes, maxFenceBytes int) int {
	if pageBytes < GlobalTabletCatalogNodePayloadHeaderBytes+PageHeaderSize+PageTrailerSize ||
		maxFenceBytes <= 0 || maxFenceBytes > int(^uint16(0)) {
		return 0
	}
	for count := 1; count <= TabletAnchorMapMaxFences; count++ {
		fences := count - 1
		// A zero common prefix and no restart sharing is a valid upper bound
		// on the exact codec, independent of the corpus.
		keyBytes := fences * (2 + maxFenceBytes)
		if keyBytes > int(^uint16(0)) {
			return count - 1
		}
		mapBytes := tabletAnchorMapImageBytes(fences, 0, keyBytes)
		payload := GlobalTabletCatalogNodePayloadHeaderBytes + mapBytes +
			count*GlobalTabletCatalogHandleBytes
		if payload > pageBytes-PageHeaderSize-PageTrailerSize {
			return count - 1
		}
	}
	return TabletAnchorMapMaxFences
}

// GlobalTabletCatalogCatalogGeometry computes the guaranteed catalog shape
// at a fence-length bound. PointPages includes the resident root so callers can
// also read the number of cache misses as PointPages-1.
func GlobalTabletCatalogCatalogGeometry(
	tablets uint64, maxFenceBytes int,
) (GlobalTabletCatalogCatalogBounds, bool) {
	leafFanout := GlobalTabletCatalogWorstCaseFanout(
		GlobalTabletCatalogNodeBytes, maxFenceBytes,
	)
	rootFanout := GlobalTabletCatalogWorstCaseFanout(
		GlobalTabletCatalogRootBytes, maxFenceBytes,
	)
	if tablets == 0 || leafFanout == 0 || rootFanout == 0 {
		return GlobalTabletCatalogCatalogBounds{}, false
	}
	leafPages := (tablets + uint64(leafFanout) - 1) / uint64(leafFanout)
	bounds := GlobalTabletCatalogCatalogBounds{
		Tablets: tablets, MaxFenceBytes: maxFenceBytes,
		LeafFanout: leafFanout, RootFanout: rootFanout,
		LeafPages: leafPages, Levels: 2, PointPages: 2,
		COWBytes: GlobalTabletCatalogRootBytes +
			GlobalTabletCatalogNodeBytes,
		ResidentBytes: GlobalTabletCatalogRootBytes,
		MaximumTablets: uint64(rootFanout) * uint64(leafFanout) *
			uint64(leafFanout),
	}
	if leafPages > uint64(rootFanout) {
		bounds.BranchPages =
			(leafPages + uint64(leafFanout) - 1) / uint64(leafFanout)
		bounds.Levels = 3
		bounds.PointPages = 3
		bounds.COWBytes += GlobalTabletCatalogNodeBytes
		if bounds.BranchPages > uint64(rootFanout) {
			return GlobalTabletCatalogCatalogBounds{}, false
		}
	}
	bounds.DiskBytes = GlobalTabletCatalogRootBytes +
		(bounds.LeafPages+bounds.BranchPages)*GlobalTabletCatalogNodeBytes
	return bounds, true
}

// A single child has an empty fence, so its root fits one allocation
// quantum. Grow to the full root on the first child insertion.
func primaryCatalogRootExtent(children int) uint32 {
	if children == 1 {
		return GlobalTabletCatalogSingleRootBytes
	}
	return GlobalTabletCatalogRootBytes
}

func globalTabletCatalogNodePageBytes(
	level GlobalTabletCatalogNodeLevel,
) (int, error) {
	switch level {
	case GlobalTabletCatalogLeaf, GlobalTabletCatalogBranch:
		return GlobalTabletCatalogNodeBytes, nil
	case GlobalTabletCatalogRoot:
		return GlobalTabletCatalogRootBytes, nil
	default:
		return 0, fmt.Errorf("%w: catalog node level", ErrInvalidWrite)
	}
}

func globalTabletCatalogChooseHeadBytes(
	entries []GlobalTabletCatalogNodeEntry, spare int,
) int {
	for _, width := range [...]int{4, 2, 1} {
		if spare < len(entries)*width {
			continue
		}
		valid := true
		for at := 1; at < len(entries); at++ {
			if len(entries[at].Floor) < width {
				valid = false
				break
			}
		}
		if valid {
			return width
		}
	}
	return 0
}

func globalTabletCatalogHeadMatches(
	head []byte, width int, parts ...[]byte,
) bool {
	at := 0
	for _, part := range parts {
		for _, value := range part {
			if at == width {
				return true
			}
			if head[at] != value {
				return false
			}
			at++
		}
	}
	return at == width
}

func globalTabletCatalogNodeIdentity(
	level GlobalTabletCatalogNodeLevel, pageID uint32,
) (uint64, uint32, bool) {
	switch level {
	case GlobalTabletCatalogLeaf:
		if pageID >= GlobalTabletCatalogMaxLeafPages {
			return 0, 0, false
		}
		id, _ := GlobalTabletCatalogCatalogLeafLogicalID(pageID)
		return id, GlobalTabletCatalogTabletBytes, true
	case GlobalTabletCatalogBranch:
		if pageID >= GlobalTabletCatalogMaxBranchPages {
			return 0, 0, false
		}
		id, _ := GlobalTabletCatalogCatalogBranchLogicalID(pageID)
		return id, GlobalTabletCatalogNodeBytes, true
	case GlobalTabletCatalogRoot:
		if pageID != 0 {
			return 0, 0, false
		}
		// The root may point directly to leaves or to rare branches. The
		// length is identical; child logical derivation uses the encoded level.
		return GlobalTabletCatalogRootLogicalID, GlobalTabletCatalogNodeBytes, true
	default:
		return 0, 0, false
	}
}

func globalTabletCatalogChildLevel(
	level, requested GlobalTabletCatalogNodeLevel,
) (GlobalTabletCatalogNodeLevel, bool) {
	switch level {
	case GlobalTabletCatalogLeaf, GlobalTabletCatalogBranch:
		return GlobalTabletCatalogLeaf, true
	case GlobalTabletCatalogRoot:
		if requested == GlobalTabletCatalogLeaf ||
			requested == GlobalTabletCatalogBranch {
			return requested, true
		}
		return 0, false
	default:
		return 0, false
	}
}

func globalTabletCatalogNodeBucket(
	level, childLevel GlobalTabletCatalogNodeLevel, id uint32,
) (BucketID, bool) {
	switch level {
	case GlobalTabletCatalogLeaf:
		bucket, ok := MakeTabletLocalIdentityBucket(id, 0)
		return BucketID(bucket), ok
	case GlobalTabletCatalogBranch:
		return BucketID(id), id < GlobalTabletCatalogMaxLeafPages
	case GlobalTabletCatalogRoot:
		if childLevel == GlobalTabletCatalogLeaf {
			return BucketID(id), id < GlobalTabletCatalogMaxLeafPages
		}
		return BucketID(id), childLevel == GlobalTabletCatalogBranch &&
			id < GlobalTabletCatalogMaxBranchPages
	default:
		return 0, false
	}
}

func globalTabletCatalogNodeID(
	level, childLevel GlobalTabletCatalogNodeLevel, bucket BucketID,
) (uint32, bool) {
	switch level {
	case GlobalTabletCatalogLeaf:
		tabletID, localID, ok := SplitTabletLocalIdentityBucket(uint32(bucket))
		return tabletID, ok && localID == 0
	case GlobalTabletCatalogBranch:
		id := uint32(bucket)
		return id, id < GlobalTabletCatalogMaxLeafPages
	case GlobalTabletCatalogRoot:
		id := uint32(bucket)
		if childLevel == GlobalTabletCatalogLeaf {
			return id, id < GlobalTabletCatalogMaxLeafPages
		}
		return id, childLevel == GlobalTabletCatalogBranch &&
			id < GlobalTabletCatalogMaxBranchPages
	default:
		return 0, false
	}
}

func globalTabletCatalogChildLogicalID(
	level, childLevel GlobalTabletCatalogNodeLevel, id uint32,
) (uint64, bool) {
	switch level {
	case GlobalTabletCatalogLeaf:
		return GlobalTabletCatalogTabletRootLogicalID(id)
	case GlobalTabletCatalogBranch:
		return GlobalTabletCatalogCatalogLeafLogicalID(id)
	case GlobalTabletCatalogRoot:
		if childLevel == GlobalTabletCatalogLeaf {
			return GlobalTabletCatalogCatalogLeafLogicalID(id)
		}
		if childLevel == GlobalTabletCatalogBranch {
			return GlobalTabletCatalogCatalogBranchLogicalID(id)
		}
		return 0, false
	default:
		return 0, false
	}
}

func globalTabletCatalogValidatePackedRef(
	ref PageRef, logicalID uint64, kind PageKind, length uint32,
	selectingGeneration uint64, bounds GlobalTabletCatalogBounds,
) error {
	if ref.Offset == 0 || ref.Offset&4095 != 0 ||
		ref.Offset>>3 >= uint64(1)<<48 ||
		ref.LogicalID != logicalID || ref.Generation == 0 ||
		ref.Generation >= uint64(1)<<48 ||
		ref.Generation > selectingGeneration || ref.Length != length ||
		ref.Kind != kind ||
		!bounds.contains(ref) {
		return fmt.Errorf("%w: packed catalog reference", ErrInvalidWrite)
	}
	return nil
}

func globalTabletCatalogValidateFullRef(
	ref PageRef, logicalID uint64, kind PageKind, length int,
	selectingGeneration uint64, bounds GlobalTabletCatalogBounds,
) error {
	if ref.Offset == 0 || ref.Offset&4095 != 0 ||
		ref.LogicalID != logicalID || ref.Generation == 0 ||
		ref.Generation >= uint64(1)<<48 ||
		ref.Generation > selectingGeneration ||
		ref.Length != uint32(length) || ref.Kind != kind || !bounds.contains(ref) {
		return fmt.Errorf("%w: full tablet reference", ErrInvalidWrite)
	}
	return nil
}

func globalTabletCatalogEncodePackedRef(dst []byte, ref PageRef) {
	segmentedTabletRouterPutUint48(dst, ref.Offset>>3)
	segmentedTabletRouterPutUint48(dst[6:], ref.Generation)
}

func globalTabletCatalogHeaderMatchesRef(
	header PageHeader, ref PageRef, bounds GlobalTabletCatalogBounds,
) bool {
	return ref.Offset != 0 && ref.Offset&4095 == 0 &&
		header.StoreID == bounds.StoreID &&
		header.LogicalID == ref.LogicalID &&
		header.Generation == ref.Generation &&
		header.PageSize == ref.Length && header.Kind == ref.Kind && bounds.contains(ref)
}

func (b GlobalTabletCatalogBounds) valid() bool {
	return b.StoreID != ([16]byte{}) &&
		b.SelectedRootGeneration != 0 &&
		b.SelectedRootGeneration < uint64(1)<<48 &&
		b.FileEnd >= CommonPrimaryLeafNarrowBytes &&
		b.NextLogicalID >= GlobalTabletCatalogFirstDynamicLogicalID
}

func (b GlobalTabletCatalogBounds) contains(ref PageRef) bool {
	length := uint64(ref.Length)
	return b.valid() && ref.LogicalID != 0 &&
		ref.LogicalID < b.NextLogicalID &&
		ref.Generation != 0 &&
		ref.Generation <= b.SelectedRootGeneration &&
		length != 0 && length <= b.FileEnd &&
		ref.Offset <= b.FileEnd-length
}

func (b GlobalTabletCatalogBounds) extends(previous GlobalTabletCatalogBounds) bool {
	return b.valid() && previous.valid() &&
		b.StoreID == previous.StoreID &&
		b.SelectedRootGeneration >= previous.SelectedRootGeneration &&
		b.FileEnd >= previous.FileEnd &&
		b.NextLogicalID >= previous.NextLogicalID
}

func globalTabletCatalogPut14(dst []byte, localID uint16, code uint16) {
	bit := int(localID) * globalTabletCatalogPackedBits
	at, shift := bit>>3, uint(bit&7)
	val := uint32(code & 0x3fff)
	mask := ^(uint32(0x3fff) << shift)
	if at+4 <= len(dst) {
		word := binary.LittleEndian.Uint32(dst[at:])
		binary.LittleEndian.PutUint32(dst[at:], word&mask|val<<shift)
		return
	}
	word := uint32(binary.LittleEndian.Uint16(dst[at:]))
	binary.LittleEndian.PutUint16(dst[at:], uint16(word&mask|val<<shift))
}

func globalTabletCatalogGet14(src []byte, localID uint16) uint16 {
	bit := int(localID) * globalTabletCatalogPackedBits
	at, shift := bit>>3, uint(bit&7)
	if at+4 <= len(src) {
		return uint16(binary.LittleEndian.Uint32(src[at:])>>shift) & 0x3fff
	}
	return (binary.LittleEndian.Uint16(src[at:]) >> shift) & 0x3fff
}

func globalTabletCatalogCorrupt(detail string) error {
	return fmt.Errorf("%w: %s", ErrGlobalTabletCatalogCorrupt, detail)
}

func globalTabletCatalogSlicesOverlap(left, right []byte) bool {
	if len(left) == 0 || len(right) == 0 {
		return false
	}
	leftStart := uintptr(unsafe.Pointer(unsafe.SliceData(left)))
	rightStart := uintptr(unsafe.Pointer(unsafe.SliceData(right)))
	return leftStart < rightStart+uintptr(len(right)) &&
		rightStart < leftStart+uintptr(len(left))
}
