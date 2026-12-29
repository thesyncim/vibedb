package storeio

import (
	"encoding/binary"

	"github.com/thesyncim/vibecodec/tablet"
)

const (
	SegmentedTabletRouterRootBytes       = tablet.SegmentedTabletRouterRootBytes
	SegmentedTabletRouterLocatorBytes    = tablet.SegmentedTabletRouterLocatorBytes
	SegmentedTabletRouterAnchorPageBytes = tablet.SegmentedTabletRouterAnchorPageBytes
	SegmentedTabletRouterMaxPages        = tablet.SegmentedTabletRouterMaxPages
	SegmentedTabletRouterRowsPerPage     = tablet.SegmentedTabletRouterRowsPerPage
	SegmentedTabletRouterHandleBytes     = tablet.SegmentedTabletRouterHandleBytes

	SegmentedTabletRouterLeafLogicalIDBase     = PrimaryLeafLogicalIDBase
	SegmentedTabletRouterLeafLogicalIDLimit    = PrimaryLeafLogicalIDLimit
	SegmentedTabletRouterAnchorLogicalIDBase   = PrimaryAnchorLogicalIDBase
	SegmentedTabletRouterAnchorLogicalIDLimit  = PrimaryAnchorLogicalIDLimit
	SegmentedTabletRouterFirstDynamicLogicalID = PrimaryFirstDynamicLogicalID
)

var (
	ErrSegmentedTabletRouterCorrupt  = tablet.ErrSegmentedTabletRouterCorrupt
	ErrSegmentedTabletRouterNoSpace  = tablet.ErrSegmentedTabletRouterNoSpace
	ErrSegmentedTabletRouterNotFound = tablet.ErrSegmentedTabletRouterNotFound
)

type SegmentedTabletRouterHeader struct {
	StoreID    [16]byte
	TabletID   uint32
	Generation uint64
	AnchorKind PageKind
	LeafKind   PageKind
}

func (h SegmentedTabletRouterHeader) toTablet() tablet.SegmentedTabletRouterHeader {
	return tablet.SegmentedTabletRouterHeader{
		StoreID:    h.StoreID,
		TabletID:   h.TabletID,
		Generation: h.Generation,
		AnchorKind: tablet.PageKind(h.AnchorKind),
		LeafKind:   tablet.PageKind(h.LeafKind),
	}
}

type SegmentedTabletRouterLeaf struct {
	LocalID uint16
	Fence   []byte
	Ref     PageRef
	Zone    BucketZone
}

type SegmentedTabletRouterRoute struct {
	Bucket  BucketID
	Hash    uint64
	PageID  uint8
	RowSlot uint8
	Ref     PageRef
	Zone    BucketZone
}

type SegmentedTabletRouterView struct {
	inner tablet.SegmentedTabletRouterView
}

type SegmentedTabletRouterCursor struct {
	inner tablet.SegmentedTabletRouterCursor
}

type SegmentedTabletRouterCOWResult = tablet.SegmentedTabletRouterCOWResult
type SegmentedTabletRouterSplitResult = tablet.SegmentedTabletRouterSplitResult
type SegmentedTabletRouterLeafSplitResult = tablet.SegmentedTabletRouterLeafSplitResult
type SegmentedTabletRouterLeafPartitionResult = tablet.SegmentedTabletRouterLeafPartitionResult
type SegmentedTabletRouterLeafRemoveResult = tablet.SegmentedTabletRouterLeafRemoveResult

type TabletLayout struct {
	inner  tablet.TabletLayout
	leaves []SegmentedTabletRouterLeaf
	ends   [SegmentedTabletRouterMaxPages]int
	count  int
}

type TabletFencePages struct {
	inner tablet.TabletFencePages
}

func (t *TabletFencePages) Plan(leaves []SegmentedTabletRouterLeaf) {
	t.inner.Plan(toTabletLeaves(leaves))
}

func (t *TabletFencePages) Add(fence []byte) { t.inner.Add(fence) }
func (t *TabletFencePages) Fits() bool       { return t.inner.Fits() }

func PlanTabletLayout(leaves []SegmentedTabletRouterLeaf) (TabletLayout, error) {
	ends, count, err := PlanSegmentedTabletRouterAnchors(leaves)
	if err != nil {
		return TabletLayout{}, err
	}
	l, err := tablet.PlanTabletLayout(toTabletLeaves(leaves))
	return TabletLayout{inner: l, leaves: leaves, ends: ends, count: count}, mapTabletErr(err)
}

func (l *TabletLayout) PageCount() int { return l.count }

func (l *TabletLayout) fillOrderedLocators(dst []GlobalTabletCatalogLocatorEntry) {
	first := 0
	for page, end := range l.ends[:l.count] {
		for rank := first; rank < end; rank++ {
			dst[rank] = GlobalTabletCatalogLocatorEntry{
				LocalID: l.leaves[rank].LocalID, PageID: uint8(page),
				RowSlot: uint8(rank - first), State: GlobalTabletCatalogLocatorLive,
			}
		}
		first = end
	}
}

func segmentedTabletRouterSeal(image []byte, trailer int) {
	checksum := PageChecksum(image[:trailer])
	binary.LittleEndian.PutUint32(image[trailer:trailer+4], checksum)
	binary.LittleEndian.PutUint32(image[trailer+4:trailer+8], ^checksum)
}

func segmentedTabletRouterChecksumOK(image []byte, trailer int) bool {
	checksum := binary.LittleEndian.Uint32(image[trailer : trailer+4])
	return binary.LittleEndian.Uint32(image[trailer+4:trailer+8]) ==
		^checksum && PageChecksum(image[:trailer]) == checksum
}

func (l *TabletLayout) Encode(
	rootDst, locatorDst, pageDst []byte,
	header SegmentedTabletRouterHeader,
	anchorRefs []PageRef,
) (root, locator, pages []byte, pageCount int, err error) {
	root, locator, pages, pageCount, err = l.inner.Encode(
		rootDst, locatorDst, pageDst, header.toTablet(), toTabletRefs(anchorRefs),
	)
	return root, locator, pages, pageCount, mapTabletErr(err)
}

func EncodeSegmentedTabletRouter(
	rootDst, locatorDst, pageDst []byte,
	header SegmentedTabletRouterHeader,
	anchorRefs []PageRef,
	leaves []SegmentedTabletRouterLeaf,
) (root, locator, pages []byte, pageCount int, err error) {
	root, locator, pages, pageCount, err = tablet.EncodeSegmentedTabletRouter(
		rootDst, locatorDst, pageDst, header.toTablet(), toTabletRefs(anchorRefs), toTabletLeaves(leaves),
	)
	return root, locator, pages, pageCount, mapTabletErr(err)
}

func PlanSegmentedTabletRouterAnchors(leaves []SegmentedTabletRouterLeaf) (ends [SegmentedTabletRouterMaxPages]int, count int, err error) {
	ends, count, err = tablet.PlanSegmentedTabletRouterAnchors(toTabletLeaves(leaves))
	return ends, count, mapTabletErr(err)
}

func TabletFitsCuts(leaves []SegmentedTabletRouterLeaf, cut func(rank int) (leaves, longest int)) bool {
	return tablet.TabletFitsCuts(toTabletLeaves(leaves), cut)
}

func OpenSegmentedTabletRouter(root, locator, anchorPages []byte) (SegmentedTabletRouterView, error) {
	v, err := tablet.OpenSegmentedTabletRouter(root, locator, anchorPages)
	return SegmentedTabletRouterView{inner: v}, err
}

func (v *SegmentedTabletRouterView) Route(seed [16]byte, key []byte) SegmentedTabletRouterRoute {
	return fromTabletSegmentedRoute(v.inner.Route(seed, key))
}

func (v *SegmentedTabletRouterView) RouteHashed(hash uint64, key []byte) SegmentedTabletRouterRoute {
	return fromTabletSegmentedRoute(v.inner.RouteHashed(hash, key))
}

func (v *SegmentedTabletRouterView) ResolveBucketID(bucket BucketID) (PageRef, BucketZone, bool) {
	ref, zone, ok := v.inner.ResolveBucketID(tablet.BucketID(bucket))
	return fromTabletRef(ref), BucketZone(zone), ok
}

func (v *SegmentedTabletRouterView) LowerBound(target []byte) SegmentedTabletRouterCursor {
	return SegmentedTabletRouterCursor{inner: v.inner.LowerBound(target)}
}

func (c *SegmentedTabletRouterCursor) Route(hash uint64) (SegmentedTabletRouterRoute, bool) {
	r, ok := c.inner.Route(hash)
	return fromTabletSegmentedRoute(r), ok
}

func (c *SegmentedTabletRouterCursor) Next() bool {
	return c.inner.Next()
}

func (v *SegmentedTabletRouterView) RewriteHandle(
	rootDst, pageDst []byte, generation uint64, bucket BucketID,
	leafRef PageRef, zone BucketZone, anchorRef PageRef,
) (SegmentedTabletRouterCOWResult, error) {
	res, err := v.inner.RewriteHandle(
		rootDst, pageDst, generation, tablet.BucketID(bucket),
		toTabletRef(leafRef), tablet.BucketZone(zone), toTabletRef(anchorRef),
	)
	return res, mapTabletErr(err)
}

func (v *SegmentedTabletRouterView) SplitAnchorPage(
	rootDst, locatorDst, leftDst, rightDst []byte,
	generation uint64,
	pageID, newPageID uint8,
	splitRank int,
	leftRef, rightRef PageRef,
) (SegmentedTabletRouterSplitResult, error) {
	res, err := v.inner.SplitAnchorPage(
		rootDst, locatorDst, leftDst, rightDst,
		generation, pageID, newPageID, splitRank,
		toTabletRef(leftRef), toTabletRef(rightRef),
	)
	return res, mapTabletErr(err)
}

func SegmentedTabletRouterLeafLogicalID(bucket BucketID) (uint64, bool) {
	return tablet.SegmentedTabletRouterLeafLogicalID(tablet.BucketID(bucket))
}

func SegmentedTabletRouterAnchorLogicalID(tabletID uint32, pageID uint8) (uint64, bool) {
	return tablet.SegmentedTabletRouterAnchorLogicalID(tabletID, pageID)
}

func SegmentedTabletRouterIsDynamicLogicalID(id uint64) bool {
	return tablet.SegmentedTabletRouterIsDynamicLogicalID(id)
}
