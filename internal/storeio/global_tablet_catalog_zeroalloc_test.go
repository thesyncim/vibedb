package storeio

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestGlobalTabletCatalogAppendFenceAtZeroAllocs(t *testing.T) {
	header, leaves, anchorRefs := segmentedTabletRouterTestInputs(t, 3072)
	header.StoreID = globalTabletCatalogTestStoreID
	bounds := globalTabletCatalogTestBounds
	bounds.SelectedRootGeneration = header.Generation
	root, _, anchors, _, err := EncodeSegmentedTabletRouter(
		make([]byte, SegmentedTabletRouterRootBytes),
		make([]byte, SegmentedTabletRouterLocatorBytes),
		make([]byte, 12*SegmentedTabletRouterAnchorPageBytes),
		header, anchorRefs, leaves,
	)
	if err != nil {
		t.Fatal(err)
	}
	locatorLogical, _ := GlobalTabletCatalogLocatorLogicalID(header.TabletID)
	locatorRef := globalTabletCatalogTestRef(
		1<<20, locatorLogical, header.Generation,
		GlobalTabletCatalogLocatorBytes, PagePrimaryLocator,
	)
	tabletLogical, _ := GlobalTabletCatalogTabletRootLogicalID(header.TabletID)
	tabletRef := globalTabletCatalogTestRef(
		2<<20, tabletLogical, header.Generation,
		GlobalTabletCatalogTabletBytes, PageTabletRoute,
	)
	tabletImage, err := EncodeGlobalTabletCatalogTabletRoot(
		make([]byte, GlobalTabletCatalogTabletBytes),
		PageHeader{
			StoreID:    globalTabletCatalogTestStoreID,
			Generation: header.Generation, LogicalID: tabletLogical,
			PageSize: GlobalTabletCatalogTabletBytes,
			PayloadLength: GlobalTabletCatalogRootHeader +
				SegmentedTabletRouterRootBytes,
			Kind: tabletRef.Kind,
		},
		bounds, locatorRef, root,
	)
	if err != nil {
		t.Fatal(err)
	}
	tablet, err := OpenGlobalTabletCatalogTabletRoot(tabletImage, tabletRef, bounds)
	if err != nil {
		t.Fatal(err)
	}
	key := leaves[1536].Fence
	selected, ok := tablet.RouteAnchor(key)
	if !ok {
		t.Fatal("select anchor")
	}
	start := int(selected.PageID) * SegmentedTabletRouterAnchorPageBytes
	anchor, err := OpenGlobalTabletCatalogAnchor(
		anchors[start:start+SegmentedTabletRouterAnchorPageBytes],
		&tablet, selected.PageID,
	)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 0, 512)
	want, ok := anchor.FenceAt(1)
	if !ok {
		t.Fatal("FenceAt failed")
	}
	got, ok := anchor.AppendFenceAt(buf[:0], 1)
	if !ok || !bytes.Equal(got, want) {
		t.Fatalf("AppendFenceAt mismatch ok=%v got=%x want=%x", ok, got, want)
	}
	if a := testing.AllocsPerRun(200, func() {
		var ok2 bool
		got, ok2 = anchor.AppendFenceAt(buf[:0], 1)
		if !ok2 || len(got) != len(want) {
			panic("AppendFenceAt failed")
		}
	}); a != 0 {
		t.Fatalf("AppendFenceAt allocated %v times warm, want 0", a)
	}
}

func TestGlobalTabletCatalogRewriteHandleZeroAllocs(t *testing.T) {
	view := globalTabletCatalogBenchmarkNode(t, GlobalTabletCatalogLeaf, 0, 256)
	id := uint32(128)
	var key [4]byte
	binary.BigEndian.PutUint32(key[:], id)
	route := view.Route(key[:])
	rep := route.Ref
	rep.Offset += 1 << 30
	rep.Generation = 101
	dst := make([]byte, len(view.image))
	if a := testing.AllocsPerRun(100, func() {
		img, err := view.RewriteHandle(dst, 101, globalTabletCatalogTestBounds, id, rep)
		if err != nil || len(img) != len(view.image) {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("RewriteHandle allocated %v times warm, want 0", a)
	}
}
