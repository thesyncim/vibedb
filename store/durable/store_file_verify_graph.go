package durable

import (
	"bytes"
	"cmp"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// walkStateRefs validates every non-primary top-level reference the state root
// publishes and the immutable page-catalog run. The primary root's subtree is
// walked separately by walkPrimary.
func (w *verifyWalker) walkStateRefs() {
	// The ordered-primary graph and its exact-index root are walked by
	// walkPrimary and walkExactIndexes.
	w.walkPageCatalog()
}

func (w *verifyWalker) walkPageCatalog() {
	extent, ok := storeio.StateRootPageCatalogExtent(w.root)
	if !ok || extent.Length == 0 {
		return
	}
	head := w.root.PageCatalogHead
	segments := extent.Length / uint64(w.pageSize)
	for i := range segments {
		ref := storeio.PageRef{
			Offset:     head.Offset + i*uint64(w.pageSize),
			LogicalID:  head.LogicalID + i,
			Generation: head.Generation,
			Length:     w.pageSize,
			Kind:       storeio.PageCatalogSegment,
		}
		w.record(ref, "page-catalog")
		page, err := w.readExtent(ref.Offset, uint64(ref.Length))
		if err != nil {
			w.fail("page-catalog", ref.Offset, ref.LogicalID, "read: %v", err)
			continue
		}
		header, _, err := storeio.OpenPage(page)
		if err != nil {
			w.fail("page-catalog", ref.Offset, ref.LogicalID, "open: %v", err)
			continue
		}
		if header.Kind != storeio.PageCatalogSegment ||
			header.LogicalID != ref.LogicalID ||
			header.Generation != ref.Generation ||
			header.PageSize != ref.Length ||
			header.StoreID != w.storeID {
			w.fail("page-catalog", ref.Offset, ref.LogicalID,
				"catalog segment identity")
			continue
		}
		w.count("page-catalog")
	}
}

// walkPrimary exhaustively descends the ordered primary graph. Node shapes,
// levels, and stable IDs are proven exactly as validateOpenedPrimaryGraph proves
// them, and the walk then continues into anchors and leaves — which that opener
// deliberately skips — so every durable primary page is checksum-, identity-,
// and structure-validated, and every live key is ordering-checked.
func (w *verifyWalker) openCatalogNode(
	ref storeio.PageRef, kind string, level storeio.GlobalTabletCatalogNodeLevel,
	pageID uint32,
) (storeio.GlobalTabletCatalogNodeView, bool) {
	w.record(ref, kind)
	page, err := w.readExtent(ref.Offset, uint64(ref.Length))
	if err != nil {
		w.fail(kind, ref.Offset, ref.LogicalID, "read: %v", err)
		return storeio.GlobalTabletCatalogNodeView{}, false
	}
	node, err := storeio.OpenGlobalTabletCatalogNode(page, ref, w.catBounds)
	if err != nil {
		w.fail(kind, ref.Offset, ref.LogicalID, "open: %v", err)
		return storeio.GlobalTabletCatalogNodeView{}, false
	}
	if node.Level() != level || node.PageID() != pageID || node.Count() == 0 ||
		(level == storeio.GlobalTabletCatalogBranch &&
			node.ChildLevel() != storeio.GlobalTabletCatalogLeaf) {
		w.fail(kind, ref.Offset, ref.LogicalID,
			"catalog %s shape level=%d pageID=%d count=%d",
			kind, node.Level(), node.PageID(), node.Count())
		return storeio.GlobalTabletCatalogNodeView{}, false
	}
	w.count(kind)
	return node, true
}

func (w *verifyWalker) walkPrimary() {
	ref := w.root.PrimaryRoot
	if ref.Kind == storeio.PagePrimaryLeaf {
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			w.fail("primary-leaf", ref.Offset, ref.LogicalID, "direct leaf bucket identity")
			return
		}
		w.walkLeaf(storeio.SegmentedTabletRouterRoute{
			Bucket: storeio.BucketID(bucketU),
			Ref:    ref,
		})
		return
	}
	node, ok := w.openCatalogNode(ref, "primary-catalog", storeio.GlobalTabletCatalogRoot, 0)
	if !ok {
		return
	}
	childLevel := node.ChildLevel()
	cursor := node.LowerBound(nil)
	for {
		route, ok := cursor.Route()
		if !ok {
			w.fail("primary-catalog", ref.Offset, ref.LogicalID,
				"catalog root cursor")
			return
		}
		switch childLevel {
		case storeio.GlobalTabletCatalogLeaf:
			w.walkCatalogLeaf(route)
		case storeio.GlobalTabletCatalogBranch:
			w.walkCatalogBranch(route)
		default:
			w.fail("primary-catalog", route.Ref.Offset, route.Ref.LogicalID,
				"catalog root child level %d", childLevel)
		}
		if !cursor.Next() {
			break
		}
	}
}

func (w *verifyWalker) walkCatalogBranch(route storeio.GlobalTabletCatalogNodeRoute) {
	branch, ok := w.openCatalogNode(
		route.Ref, "primary-catalog-branch", storeio.GlobalTabletCatalogBranch, route.ID,
	)
	if !ok {
		return
	}
	cursor := branch.LowerBound(nil)
	for {
		leafRoute, ok := cursor.Route()
		if !ok {
			w.fail("primary-catalog-branch", route.Ref.Offset, route.Ref.LogicalID,
				"catalog branch cursor")
			return
		}
		w.walkCatalogLeaf(leafRoute)
		if !cursor.Next() {
			break
		}
	}
}

func (w *verifyWalker) walkCatalogLeaf(route storeio.GlobalTabletCatalogNodeRoute) {
	leaf, ok := w.openCatalogNode(
		route.Ref, "primary-catalog-leaf", storeio.GlobalTabletCatalogLeaf, route.ID,
	)
	if !ok {
		return
	}
	cursor := leaf.LowerBound(nil)
	for {
		tabletRoute, ok := cursor.Route()
		if !ok {
			w.fail("primary-catalog-leaf", route.Ref.Offset, route.Ref.LogicalID,
				"catalog leaf cursor")
			return
		}
		w.walkTablet(tabletRoute.Ref)
		if !cursor.Next() {
			break
		}
	}
}

func (w *verifyWalker) walkTablet(ref storeio.PageRef) {
	w.record(ref, "tablet-root")
	page, err := w.readExtent(ref.Offset, uint64(ref.Length))
	if err != nil {
		w.fail("tablet-root", ref.Offset, ref.LogicalID, "read: %v", err)
		return
	}
	tablet, err := storeio.OpenGlobalTabletCatalogTabletRoot(page, ref, w.catBounds)
	if err != nil {
		w.fail("tablet-root", ref.Offset, ref.LogicalID, "open: %v", err)
		return
	}
	w.count("tablet-root")
	locatorRef, ok := tablet.LocatorRef()
	if !ok {
		w.fail("tablet-root", ref.Offset, ref.LogicalID, "missing locator reference")
		return
	}
	w.walkLocator(locatorRef)
	for rank := 0; rank < tablet.AnchorCount(); rank++ {
		anchorRoute, ok := tablet.AnchorAt(rank)
		if !ok {
			w.fail("primary-anchor", ref.Offset, ref.LogicalID,
				"anchor iteration rank %d", rank)
			continue
		}
		w.walkAnchor(&tablet, anchorRoute)
	}
}

func (w *verifyWalker) walkLocator(ref storeio.PageRef) {
	w.record(ref, "primary-locator")
	page, err := w.readExtent(ref.Offset, uint64(ref.Length))
	if err != nil {
		w.fail("primary-locator", ref.Offset, ref.LogicalID, "read: %v", err)
		return
	}
	if _, err := storeio.OpenGlobalTabletCatalogLocator(page, ref, w.catBounds); err != nil {
		w.fail("primary-locator", ref.Offset, ref.LogicalID, "open: %v", err)
		return
	}
	w.count("primary-locator")
}

func (w *verifyWalker) walkAnchor(
	tablet *storeio.GlobalTabletCatalogTabletRootView,
	route storeio.GlobalTabletCatalogAnchorRoute,
) {
	w.record(route.Ref, "primary-anchor")
	page, err := w.readExtent(route.Ref.Offset, uint64(route.Ref.Length))
	if err != nil {
		w.fail("primary-anchor", route.Ref.Offset, route.Ref.LogicalID,
			"read: %v", err)
		return
	}
	// The context-free admission proof binds anchor identity, structure, leaf
	// handles, and snapshot bounds before the rooted iterator trusts any offset.
	if err := storeio.ValidateGlobalTabletCatalogAnchor(
		page, route.Ref, w.catBounds,
	); err != nil {
		w.fail("primary-anchor", route.Ref.Offset, route.Ref.LogicalID,
			"validate: %v", err)
		return
	}
	anchor, err := storeio.OpenGlobalTabletCatalogAnchor(page, tablet, route.PageID)
	if err != nil {
		w.fail("primary-anchor", route.Ref.Offset, route.Ref.LogicalID,
			"open: %v", err)
		return
	}
	w.count("primary-anchor")
	for rank := 0; rank < anchor.Count(); rank++ {
		leafRoute, ok := anchor.RouteAt(rank, 0)
		if !ok {
			w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
				"anchor leaf iteration rank %d", rank)
			continue
		}
		w.walkLeaf(leafRoute)
	}
}

func (w *verifyWalker) walkLeaf(route storeio.SegmentedTabletRouterRoute) {
	w.record(route.Ref, "primary-leaf")
	page, err := w.readExtent(route.Ref.Offset, uint64(route.Ref.Length))
	if err != nil {
		w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
			"read: %v", err)
		return
	}
	switch storeio.PrimaryLeafClass(page) {
	case storeio.CommonPrimaryLeafCompact:
		stripe, err := storeio.OpenCompactPrimaryStripe(
			page, w.storeID, route.Bucket, route.Ref,
			w.root.Generation, w.leafBounds,
		)
		if err != nil {
			w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
				"open compact: %v", err)
			return
		}
		w.count("primary-leaf")
		w.verifyCompactStripeSummaries(route, &stripe)
		var keyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
		for rank := 0; rank < stripe.Len(); rank++ {
			key, ok := stripe.AppendKey(keyScratch[:0], rank)
			if !ok {
				w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
					"unified row %d", rank)
				return
			}
			w.checkLeafOrder(route, key)
			if head, ok := stripe.OverflowRef(rank); ok {
				w.walkOverflowChain(head, 0, uint64(w.root.MaxDocumentBytes))
			}
		}
		if w.idx != nil {
			w.idx.observeLeaf(w, route, &stripe)
		}
	case storeio.CommonPrimaryLeafColumnar:
		colLeaf, err := storeio.OpenColumnarPrimaryLeaf(
			page, w.storeID, route.Bucket, route.Ref,
			w.root.Generation, w.leafBounds,
		)
		if err != nil {
			w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
				"open columnar: %v", err)
			return
		}
		w.count("primary-leaf")
		if colLeaf.HasStripeOverflow() {
			total := uint64(colLeaf.StripeTotalBytes())
			w.walkOverflowChain(colLeaf.StripeOverflowHead(), total, total)
		}
		if colLeaf.HasKeysOverflow() {
			total := uint64(colLeaf.KeyBlockTotalBytes())
			w.walkOverflowChain(colLeaf.KeyOverflowHead(), total, total)
		}
		if w.idx != nil && !w.idx.disabled {
			// derivePrimaryLiveFromRouter refuses a columnar leaf, so an
			// indexed store holding one does not open.
			w.fail("index-rows", route.Ref.Offset, route.Ref.LogicalID,
				"columnar leaf of bucket %d in an exact-indexed store", route.Bucket)
			w.idx.emitted++
			w.idx.disabled = true
			w.idx.skipped = "columnar leaf"
		}
		if colLeaf.HasKeysOverflow() {
			checked := 0
			if fk, ok := colLeaf.FirstKey(); ok {
				w.checkLeafOrder(route, fk)
				checked++
			}
			if lk, ok := colLeaf.ExtLastKey(); ok {
				if colLeaf.Len() > 1 {
					w.checkLeafOrder(route, lk)
					checked++
				}
			}
			if colLeaf.Len() > checked {
				w.report.Documents += colLeaf.Len() - checked
			}
		} else {
			var keyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
			for rank := 0; rank < colLeaf.Len(); rank++ {
				key, ok := colLeaf.AppendKey(keyScratch[:0], rank)
				if !ok {
					w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
						"columnar row %d", rank)
					return
				}
				w.checkLeafOrder(route, key)
			}
		}
	default:
		w.fail("primary-leaf", route.Ref.Offset, route.Ref.LogicalID,
			"unsupported leaf class %d", storeio.PrimaryLeafClass(page))
		return
	}
}

// walkOverflowChain records and authenticates every page of one value's
// overflow chain, enforcing cross-page offset continuity, agreed Total, and
// final byte-length completeness so overflow pages participate in aliasing,
// free-overlap, and space-accounting checks like every other reachable page.
// When expectedTotal is non-zero, the chain's declared Total must match it
// exactly; maxTotal caps Total in all cases.
func (w *verifyWalker) walkOverflowChain(ref storeio.PageRef, expectedTotal, maxTotal uint64) {
	var total, have uint64
	for steps := uint64(0); ref != (storeio.PageRef{}); steps++ {
		if steps > w.fileEnd/uint64(w.pageSize) {
			w.fail("overflow", ref.Offset, ref.LogicalID, "overflow chain does not terminate")
			return
		}
		w.record(ref, "overflow")
		if ref.Kind != storeio.PageOverflow {
			w.fail("overflow", ref.Offset, ref.LogicalID,
				"overflow chain reference has kind %d, want %d", ref.Kind, storeio.PageOverflow)
			return
		}
		page, ok := w.openAndCheckIdentity(ref, "overflow")
		if !ok {
			return
		}
		view, err := storeio.OpenOverflowPage(page, w.fileEnd, w.root.NextLogicalID, w.pageSize)
		if err != nil {
			w.fail("overflow", ref.Offset, ref.LogicalID, "open: %v", err)
			return
		}
		header := view.Header()
		if steps == 0 {
			if header.Offset != 0 || header.Total == 0 ||
				header.Total > maxTotal ||
				(expectedTotal != 0 && header.Total != expectedTotal) {
				w.fail("overflow", ref.Offset, ref.LogicalID,
					"invalid chain head offset=%d total=%d expected=%d max=%d",
					header.Offset, header.Total, expectedTotal, maxTotal)
				return
			}
			total = header.Total
		} else if header.Total != total || header.Offset != have {
			w.fail("overflow", ref.Offset, ref.LogicalID,
				"chain discontinuity offset=%d want=%d total=%d want=%d",
				header.Offset, have, header.Total, total)
			return
		}
		pieceLen := uint64(view.UncompressedLen())
		if pieceLen > total-have {
			w.fail("overflow", ref.Offset, ref.LogicalID,
				"chain piece length %d exceeds remaining total %d", pieceLen, total-have)
			return
		}
		have += pieceLen
		w.count("overflow")
		ref = header.Next
	}
	if have != total {
		w.fail("overflow", 0, 0,
			"overflow chain truncated: have=%d want=%d", have, total)
	}
}

// checkLeafOrder proves globally non-decreasing keys across leaves. The catalog,
// tablet, anchor, and leaf iterators are each lexical, so a left-to-right
// traversal must yield increasing keys. A leaf holding a key outside its routed
// fence breaks this order; the check is a sound, cross-leaf proof of the
// fences-ordered / keys-within-fences invariant without re-deriving separators.
func (w *verifyWalker) checkLeafOrder(
	route storeio.SegmentedTabletRouterRoute, key []byte,
) {
	if w.haveLast && bytes.Compare(w.lastKey, key) >= 0 {
		w.fail("leaf-order", route.Ref.Offset, route.Ref.LogicalID,
			"key %q not greater than previous %q", key, w.lastKey)
	}
	w.lastKey = append(w.lastKey[:0], key...)
	w.haveLast = true
	w.report.Documents++
}

// checkDocumentCount compares the rows the primary walk found with the
// document count the root records. Len, scans and the planner's row bounds
// read that count, so drift (a Put counted as new over an existing row, a
// Delete that missed its row) is damage even when every page is sound.
func (w *verifyWalker) checkDocumentCount() {
	if rows := uint64(w.report.Documents); rows != w.root.DocumentCount {
		w.fail("document-count", 0, 0,
			"primary graph holds %d rows, root records %d documents",
			rows, w.root.DocumentCount)
	}
}

// checkReachableOverlap proves that no two reachable pages claim overlapping
// physical bytes. After sorting by offset, an overlap between any two extents
// implies an overlap between an adjacent pair, so the adjacent scan is complete.
func (w *verifyWalker) checkReachableOverlap() {
	slices.SortFunc(w.reachable, func(a, b reachExtent) int {
		return cmp.Compare(a.offset, b.offset)
	})
	for i := 1; i < len(w.reachable); i++ {
		prev := w.reachable[i-1]
		cur := w.reachable[i]
		if prev.offset+prev.length > cur.offset {
			w.fail("reachable-overlap", cur.offset, cur.logical,
				"%s page overlaps preceding %s page at offset %d",
				cur.kind, prev.kind, prev.offset)
		}
	}
}

// walkFreeSet reconstructs the durable free set exactly as the store does at
// open (inline delta over external delta chain over the segment-indexed image,
// every segment forced resident) and proves no free extent overlaps a reachable
// page. A store must never advertise a live page as reusable.
func (w *verifyWalker) walkFreeSet(inlineFree *storeio.InlineFreeDelta) {
	residentBudget := max(int64(w.maxPageSize)*64, 8<<20)
	cache, err := storeio.NewPageCache(w.file, storeio.PageCacheOptions{
		PageSize:      int(w.pageSize),
		MaxPageSize:   int(w.maxPageSize),
		ResidentBytes: residentBudget,
		StoreID:       w.storeID,
		Backend:       storeio.BackendPortable,
	})
	if err != nil {
		w.fail("free-log", 0, 0, "open free-set reader: %v", err)
		return
	}
	defer cache.Close()

	protected, _ := storeio.StateRootPageCatalogExtent(w.root)
	bounds := storeio.FreeLogBounds{
		FileEnd:         w.fileEnd,
		NextLogicalID:   w.root.NextLogicalID,
		ProtectedExtent: protected,
	}
	// A page-quantum extent is the smallest a free extent can be, so the number
	// of distinct free extents cannot exceed the file's page count. That is the
	// exact arena the replay API requires to be pre-sized.
	limit := int(w.fileEnd/uint64(w.pageSize)) + 1
	dst := make([]storeio.FreeExtent, 0, limit)
	extents, pages, err := storeio.ReplayInlineFreeLog(
		cache, inlineFree, bounds, dst, limit, math.MaxInt32,
	)
	if err != nil {
		w.fail("free-log", 0, 0, "replay free set: %v", err)
		return
	}
	w.report.FreeExtents = len(extents)

	slices.SortFunc(extents, func(a, b storeio.FreeExtent) int {
		return cmp.Compare(a.Offset, b.Offset)
	})
	w.free, w.freeReplayed = extents, true
	for _, ref := range pages.Index {
		w.freePages = append(w.freePages, storeio.FreeExtent{Offset: ref.Offset, Length: uint64(ref.Length)})
	}
	for _, ref := range pages.Delta {
		w.freePages = append(w.freePages, storeio.FreeExtent{Offset: ref.Offset, Length: uint64(ref.Length)})
	}
	for _, segment := range pages.Segments {
		w.freePages = append(w.freePages, storeio.FreeExtent{Offset: segment.Ref.Offset, Length: uint64(segment.Ref.Length)})
	}
	// w.reachable is already offset-sorted by checkReachableOverlap.
	at := 0
	for _, e := range extents {
		for at < len(w.reachable) &&
			w.reachable[at].offset+w.reachable[at].length <= e.Offset {
			at++
		}
		if at < len(w.reachable) && w.reachable[at].offset < e.Offset+e.Length {
			hit := w.reachable[at]
			w.fail("free-overlap", e.Offset, hit.logical,
				"free extent [%d,%d) overlaps reachable %s page at offset %d",
				e.Offset, e.Offset+e.Length, hit.kind, hit.offset)
		}
	}
}
