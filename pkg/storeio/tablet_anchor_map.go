package storeio

import "github.com/thesyncim/vibecodec/tablet"

const (
	TabletAnchorMapHeaderSize       = tablet.TabletAnchorMapHeaderSize
	TabletAnchorMapAcceleratorSlots = tablet.TabletAnchorMapAcceleratorSlots
	TabletAnchorMapRestart          = tablet.TabletAnchorMapRestart
	TabletAnchorMapTrailerSize      = tablet.TabletAnchorMapTrailerSize
	TabletAnchorMapMaxFences        = tablet.TabletAnchorMapMaxFences
)

var (
	// ErrTabletAnchorMapCorrupt reports that an anchor-map image failed
	// checksum or structural admission; a rejected image must never be routed.
	ErrTabletAnchorMapCorrupt = tablet.ErrTabletAnchorMapCorrupt
	// ErrTabletAnchorMapScratch reports that ApplyBatch was handed a scratch
	// buffer too small to stage the edited fence set.
	ErrTabletAnchorMapScratch = tablet.ErrTabletAnchorMapScratch
)

// TabletAnchorMapHeader is the stable identity of one immutable macro
// tablet routing image.
type TabletAnchorMapHeader = tablet.TabletAnchorMapHeader

// TabletAnchorMapAnchor is one right-hand interval fence and the stable
// bucket entered at that fence.
type TabletAnchorMapAnchor struct {
	Fence  []byte
	Bucket BucketID
}

// TabletAnchorMapEditOperation names the structural change one canonical edit
// applies to a fence.
type TabletAnchorMapEditOperation = tablet.TabletAnchorMapEditOperation

const (
	TabletAnchorMapInsert  = tablet.TabletAnchorMapInsert
	TabletAnchorMapDelete  = tablet.TabletAnchorMapDelete
	TabletAnchorMapReplace = tablet.TabletAnchorMapReplace
)

// TabletAnchorMapEdit is one canonical structural edit.
type TabletAnchorMapEdit struct {
	Operation TabletAnchorMapEditOperation
	Fence     []byte
	Bucket    BucketID
}

// TabletAnchorMapRoute carries the hash needed by the ordered leaf.
type TabletAnchorMapRoute struct {
	Bucket  BucketID
	Hash    uint64
	Ordinal uint16
}

// TabletAnchorMapView borrows one checksum- and structure-admitted image.
type TabletAnchorMapView = tablet.TabletAnchorMapView

// TabletAnchorMapCursor walks stable bucket identities in lexical interval order.
type TabletAnchorMapCursor struct {
	inner tablet.TabletAnchorMapCursor
}

func EncodeTabletAnchorMap(
	dst []byte,
	header TabletAnchorMapHeader,
	firstBucket BucketID,
	anchors []TabletAnchorMapAnchor,
) ([]byte, error) {
	var stack [16]tablet.TabletAnchorMapAnchor
	var converted []tablet.TabletAnchorMapAnchor
	if len(anchors) <= len(stack) {
		converted = stack[:len(anchors)]
	} else {
		converted = make([]tablet.TabletAnchorMapAnchor, len(anchors))
	}
	for i, a := range anchors {
		converted[i] = tablet.TabletAnchorMapAnchor{
			Fence:  a.Fence,
			Bucket: tablet.BucketID(a.Bucket),
		}
	}
	out, err := tablet.EncodeTabletAnchorMap(dst, header, tablet.BucketID(firstBucket), converted)
	return out, mapTabletErr(err)
}

func OpenTabletAnchorMap(src []byte) (TabletAnchorMapView, error) {
	return tablet.OpenTabletAnchorMap(src)
}

func AdmittedTabletAnchorMap(src []byte) TabletAnchorMapView {
	return tablet.AdmittedTabletAnchorMap(src)
}

func ShortestTabletAnchorMapFence(dst, leftMax, rightMin []byte) ([]byte, error) {
	out, err := tablet.ShortestTabletAnchorMapFence(dst, leftMax, rightMin)
	return out, mapTabletErr(err)
}

func ComposeTabletAnchorBucketID(tabletID uint32, localID uint16, localBits uint8) (BucketID, bool) {
	b, ok := tablet.ComposeTabletAnchorBucketID(tabletID, localID, localBits)
	return BucketID(b), ok
}

func SplitTabletAnchorBucketID(bucket BucketID, localBits uint8) (tabletID uint32, localID uint16, ok bool) {
	return tablet.SplitTabletAnchorBucketID(tablet.BucketID(bucket), localBits)
}

func (c *TabletAnchorMapCursor) Bucket() (BucketID, bool) {
	b, ok := c.inner.Bucket()
	return BucketID(b), ok
}

func (c *TabletAnchorMapCursor) Ordinal() (int, bool) {
	return c.inner.Ordinal()
}

func (c *TabletAnchorMapCursor) Next() bool {
	return c.inner.Next()
}

// tabletAnchorMapApplyBatch adapts storeio edits for tablet.TabletAnchorMapView.ApplyBatch.
func tabletAnchorMapApplyBatch(
	v TabletAnchorMapView,
	dst, scratch []byte,
	generation uint64,
	edits []TabletAnchorMapEdit,
) ([]byte, error) {
	var stack [8]tablet.TabletAnchorMapEdit
	var converted []tablet.TabletAnchorMapEdit
	if len(edits) <= len(stack) {
		converted = stack[:len(edits)]
	} else {
		converted = make([]tablet.TabletAnchorMapEdit, len(edits))
	}
	for i, e := range edits {
		converted[i] = tablet.TabletAnchorMapEdit{
			Operation: e.Operation,
			Fence:     e.Fence,
			Bucket:    tablet.BucketID(e.Bucket),
		}
	}
	out, err := v.ApplyBatch(dst, scratch, generation, converted)
	return out, mapTabletErr(err)
}
