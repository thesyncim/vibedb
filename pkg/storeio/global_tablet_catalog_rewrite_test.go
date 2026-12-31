package storeio

import (
	"sync"
	"testing"
)

func catalogRewriteRound(t testing.TB) func() {
	t.Helper()
	image, _ := buildPrimaryGraphTestImage(t, 10_000)
	root := image.node(t, image.root.PrimaryRoot)
	leaf := image.catalogLeaf(t, nil)
	leafRoute := root.Route(nil)
	tabletRoute := leaf.Route(nil)
	tablet := image.tablet(t, tabletRoute.Ref)
	anchorRoute, ok := tablet.AnchorAt(0)
	if !ok {
		t.Fatal("missing anchor")
	}
	anchor := image.anchor(t, tablet, anchorRoute)
	bounds := image.bounds
	bounds.SelectedRootGeneration++
	gen := bounds.SelectedRootGeneration
	next := func(ref PageRef) PageRef {
		ref.Generation = gen
		return ref
	}
	var updates [2]GlobalTabletCatalogAnchorHandleRewrite
	for i := range updates {
		route, ok := anchor.RouteAt(i, 0)
		if !ok {
			t.Fatalf("missing row %d", i)
		}
		updates[i] = GlobalTabletCatalogAnchorHandleRewrite{Route: route, Ref: next(route.Ref)}
	}
	refs := []GlobalTabletCatalogAnchorRefRewrite{{PageID: anchorRoute.PageID, Ref: next(anchorRoute.Ref)}}
	tablets := []GlobalTabletCatalogNodeHandleRewrite{{ID: tabletRoute.ID, Ref: next(tabletRoute.Ref)}}
	children := []GlobalTabletCatalogNodeHandleRewrite{{ID: leafRoute.ID, Ref: next(leafRoute.Ref)}}
	anchorDst := make([]byte, SegmentedTabletRouterAnchorPageBytes)
	tabletDst := make([]byte, SegmentedTabletRouterRootBytes)
	leafDst := make([]byte, GlobalTabletCatalogNodeBytes)
	rootDst := make([]byte, GlobalTabletCatalogRootBytes)
	round := func() {
		if _, err := tablet.RewriteAnchorHandles(anchorDst, gen, updates[:], refs[0].Ref, anchor); err != nil {
			t.Fatal(err)
		}
		if _, err := tablet.RewriteAnchorRefs(tabletDst, gen, refs); err != nil {
			t.Fatal(err)
		}
		if _, err := leaf.RewriteHandles(leafDst, gen, bounds, tablets); err != nil {
			t.Fatal(err)
		}
		if _, err := root.RewriteHandles(rootDst, gen, bounds, children); err != nil {
			t.Fatal(err)
		}
	}
	round()
	updatedRoot, err := OpenGlobalTabletCatalogNode(rootDst[:image.root.PrimaryRoot.Length], next(image.root.PrimaryRoot), bounds)
	if err != nil {
		t.Fatal(err)
	}
	updatedLeaf, err := OpenGlobalTabletCatalogNode(leafDst, updatedRoot.Route(nil).Ref, bounds)
	if err != nil {
		t.Fatal(err)
	}
	locator, ok := tablet.LocatorRef()
	if !ok {
		t.Fatal("missing locator")
	}
	wrapped, err := EncodeGlobalTabletCatalogTabletRoot(make([]byte, GlobalTabletCatalogTabletBytes), PageHeader{
		StoreID: bounds.StoreID, Generation: gen, LogicalID: tabletRoute.Ref.LogicalID,
		PageSize: GlobalTabletCatalogTabletBytes, PayloadLength: GlobalTabletCatalogRootHeader + SegmentedTabletRouterRootBytes,
		Kind: PageTabletRoute,
	}, bounds, locator, tabletDst)
	if err != nil {
		t.Fatal(err)
	}
	updatedTablet, err := OpenGlobalTabletCatalogTabletRoot(wrapped, updatedLeaf.Route(nil).Ref, bounds)
	if err != nil {
		t.Fatal(err)
	}
	updatedAnchor, err := OpenGlobalTabletCatalogAnchor(anchorDst, &updatedTablet, anchorRoute.PageID)
	if err != nil {
		t.Fatal(err)
	}
	for i, update := range updates {
		if route, ok := updatedAnchor.RouteAt(i, 0); !ok || route.Ref != update.Ref {
			t.Fatalf("row %d got %+v, want %+v", i, route.Ref, update.Ref)
		}
	}
	return round
}

func BenchmarkGlobalTabletCatalogRewrite(b *testing.B) {
	round := catalogRewriteRound(b)
	b.ReportAllocs()
	for b.Loop() {
		round()
	}
}

func TestGlobalTabletCatalogRewriteZeroAlloc(t *testing.T) {
	if got := testing.AllocsPerRun(30, catalogRewriteRound(t)); got != 0 {
		t.Fatalf("got %g allocations per catalog rewrite, want zero", got)
	}
}

func TestGlobalTabletCatalogRewriteBatch(t *testing.T) {
	bounds := GlobalTabletCatalogBounds{
		StoreID: format0StoreID, SelectedRootGeneration: 1, FileEnd: 1 << 24,
		NextLogicalID: GlobalTabletCatalogFirstDynamicLogicalID,
	}
	id, _ := GlobalTabletCatalogCatalogLeafLogicalID(0)
	ref := PageRef{Offset: 2 << 20, LogicalID: id, Generation: 1, Length: GlobalTabletCatalogNodeBytes, Kind: PagePrimaryCatalog}
	var entries [17]GlobalTabletCatalogNodeEntry
	var changes [17]GlobalTabletCatalogNodeHandleRewrite
	for i := range entries {
		childID, _ := GlobalTabletCatalogTabletRootLogicalID(uint32(i))
		child := PageRef{Offset: uint64(i+2) << 16, LogicalID: childID, Generation: 1, Length: GlobalTabletCatalogTabletBytes, Kind: PageTabletRoute}
		entries[i] = GlobalTabletCatalogNodeEntry{ID: uint32(i), Ref: child}
		if i > 0 {
			entries[i].Floor = []byte{byte(i)}
		}
		child.Generation = 2
		changes[i] = GlobalTabletCatalogNodeHandleRewrite{ID: uint32(i), Ref: child}
	}
	src, err := EncodeGlobalTabletCatalogNode(make([]byte, ref.Length), GlobalTabletCatalogNodeHeader{
		StoreID: bounds.StoreID, Generation: 1, LogicalID: id, Level: GlobalTabletCatalogLeaf, Bounds: bounds,
		Kind: ref.Kind, ChildKind: PageTabletRoute, ChildLength: GlobalTabletCatalogTabletBytes,
	}, entries[:])
	if err != nil {
		t.Fatal(err)
	}
	node, err := OpenGlobalTabletCatalogNode(src, ref, bounds)
	if err != nil {
		t.Fatal(err)
	}
	ref.Generation = 2
	bounds.SelectedRootGeneration = 2
	dst := make([]byte, ref.Length)
	rewrite := func(n int) {
		if _, err := node.RewriteHandles(dst, 2, bounds, changes[:n]); err != nil {
			t.Fatal(err)
		}
	}
	if got := testing.AllocsPerRun(30, func() { rewrite(16) }); got != 0 {
		t.Fatalf("got %g allocations for 16 children, want zero", got)
	}
	for _, n := range []int{2, 16, 17} {
		rewrite(n)
		view, err := OpenGlobalTabletCatalogNode(dst, ref, bounds)
		if err != nil {
			t.Fatal(err)
		}
		for i := range entries {
			want := entries[i].Ref
			if i < n {
				want = changes[i].Ref
			}
			if got, ok := view.RouteAt(i); !ok || got.Ref != want {
				t.Fatalf("%d rewrites, child %d got %+v, want %+v", n, i, got.Ref, want)
			}
		}
	}
}

func TestGlobalTabletCatalogRewriteBounds(t *testing.T) {
	var node GlobalTabletCatalogNodeView
	var tablet GlobalTabletCatalogTabletRootView
	var anchor GlobalTabletCatalogAnchorView
	if _, err := node.RewriteHandles(nil, 2, GlobalTabletCatalogBounds{}, make([]GlobalTabletCatalogNodeHandleRewrite, maxTabletNodeRewrites+1)); err != ErrInvalidWrite {
		t.Fatalf("oversized child batch got %v", err)
	}
	if _, err := tablet.RewriteAnchorHandles(nil, 2, make([]GlobalTabletCatalogAnchorHandleRewrite, SegmentedTabletRouterRowsPerPage+1), PageRef{}, &anchor); err != ErrInvalidWrite {
		t.Fatalf("oversized row batch got %v", err)
	}
	if _, err := tablet.RewriteAnchorRefs(nil, 2, make([]GlobalTabletCatalogAnchorRefRewrite, SegmentedTabletRouterMaxPages+1)); err != ErrInvalidWrite {
		t.Fatalf("oversized anchor batch got %v", err)
	}
}

func TestGlobalTabletCatalogRewriteLease(t *testing.T) {
	// Only the conversion belongs to storeio. The codec also keeps an
	// ordinal list for batches greater than sixteen.
	var changes [17]GlobalTabletCatalogNodeHandleRewrite
	for i := range changes {
		changes[i].ID = uint32(i + 1)
	}
	if got := testing.AllocsPerRun(30, func() {
		var scratch tabletNodeRewrites
		defer scratch.release()
		batch, ok := scratch.convert(changes[:])
		if !ok || batch[16].ID != changes[16].ID {
			t.Fatal("large batch lost last child")
		}
	}); got != 0 {
		t.Fatalf("got %g large conversion allocations, want zero", got)
	}
	var one, two tabletNodeRewrites
	defer one.release()
	defer two.release()
	a, ok := one.convert(changes[:])
	if !ok {
		t.Fatal("first lease unavailable")
	}
	changes[16].ID = 99
	b, ok := two.convert(changes[:])
	if !ok || a[16].ID != 17 || b[16].ID != 99 {
		t.Fatal("overlapping leases share converted children")
	}
	one.release()
	if one.large != nil || b[16].ID != 99 {
		t.Fatal("release retained a lease or invalidated another batch")
	}
}

func TestGlobalTabletCatalogRewriteConcurrent(t *testing.T) {
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Go(func() {
			var changes [17]GlobalTabletCatalogNodeHandleRewrite
			for i := range 100 {
				want := uint32(worker*100 + i)
				changes[16].ID = want
				var scratch tabletNodeRewrites
				batch, ok := scratch.convert(changes[:])
				valid := ok && batch[16].ID == want
				scratch.release()
				if !valid {
					t.Error("concurrent batch changed during borrow")
					return
				}
			}
		})
	}
	wg.Wait()
}
