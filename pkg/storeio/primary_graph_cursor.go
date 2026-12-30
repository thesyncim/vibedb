package storeio

import (
	"bytes"
	"fmt"
)

const primaryGraphCatalogDepth = 3

// One compact restart block contains at most this many distinct shapes. Most
// log-like leaves have one shape; a leaf with more shapes remains correct via
// the compact view's bounded random-rank fallback.
const primaryGraphSequentialShapeSlots = compactStreamRestart

type primaryGraphCatalogPathEntry struct {
	ref        PageRef
	level      GlobalTabletCatalogNodeLevel
	childLevel GlobalTabletCatalogNodeLevel
	ordinal    uint16
}

// PrimaryGraphCursor walks one snapshot-selected ordered primary graph.
//
// Successors are reconstructed exclusively from catalog ordinals, tablet
// anchor ranks, and anchor row ranks rooted at the supplied catalog reference.
// Physical sibling references are never consulted. The cursor is
// single-owner, must not be copied after first use, and should be closed when
// iteration stops early.
type PrimaryGraphCursor struct {
	cache      *PageCache
	root       PageRef
	bounds     GlobalTabletCatalogBounds
	leafBounds CommonPrimaryLeafBounds
	lower      []byte
	upper      []byte
	prefix     []byte
	source     PrimaryLeafSource // in place of cache and root

	path  [primaryGraphCatalogDepth]primaryGraphCatalogPathEntry
	depth int

	tabletLease PageLease
	tablet      GlobalTabletCatalogTabletRootView
	anchorRank  int
	anchorLease PageLease
	anchor      GlobalTabletCatalogAnchorView
	rowRank     int
	leafLease   PageLease
	leaf        CompactPrimaryStripeView
	row         int
	shapeBlock  int
	shapeSeen   [primaryGraphSequentialShapeSlots]uint8

	spliceScratch []byte
	// accumulate, when set, receives inline rows appended to its tail so a
	// caller can keep them without a second copy.
	accumulate *[]byte

	// drainedRows counts the rows of every leaf an unbounded drain
	// (visitAllInline) finished, so a full scan can check it against the
	// root's document count at one addition per leaf.
	drainedRows uint64

	leafBucket BucketID
	// keysOnly skips value reconstruction, including overflow chains, and
	// passes a nil value to the visitor.
	keysOnly bool
	// unread moves between leaves without reading them; see SkipLeaves.
	unread bool
	done   bool
}

// InitPrimaryGraphCursor is the zero-allocation initializer for callers that
// keep the cursor in their own stack frame. dst must not be copied until it
// has been closed because its page leases are single-owner values.
func InitPrimaryGraphCursor(
	dst *PrimaryGraphCursor, cache *PageCache, root PageRef,
	bounds GlobalTabletCatalogBounds, leafBounds CommonPrimaryLeafBounds,
	lower, upper []byte,
) error {
	if dst == nil {
		return fmt.Errorf("%w: nil primary graph cursor", ErrInvalidWrite)
	}
	*dst = PrimaryGraphCursor{
		cache: cache, root: root, bounds: bounds, leafBounds: leafBounds,
		lower: lower, upper: upper, shapeBlock: -1, done: true,
	}
	if err := dst.validate(); err != nil {
		return err
	}
	if len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return nil
	}
	if root.Kind == PagePrimaryLeaf {
		bucketU, ok := MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			return fmt.Errorf("%w: direct primary cursor leaf identity", ErrGlobalTabletCatalogCorrupt)
		}
		if err := dst.openLeaf(SegmentedTabletRouterRoute{Bucket: BucketID(bucketU), Ref: root}, true); err != nil {
			dst.Close()
			return err
		}
		dst.done = false
		return nil
	}
	tabletRef, err := dst.openCatalog(lower)
	if err != nil {
		dst.Close()
		return err
	}
	if err := dst.openTablet(tabletRef, lower, true); err != nil {
		dst.Close()
		return err
	}
	dst.done = false
	return nil
}

// InitPrimaryGraphCursorFrom initializes an unbounded cursor at the first row
// at or above seek, or at the first row when seek is empty. Unlike a cursor
// with a lower bound it can stop inside a leaf, so an overlay-aware scan can
// merge the leaf's edits.
func InitPrimaryGraphCursorFrom(
	dst *PrimaryGraphCursor, cache *PageCache, root PageRef,
	bounds GlobalTabletCatalogBounds, leafBounds CommonPrimaryLeafBounds,
	seek []byte,
) error {
	if err := InitPrimaryGraphCursor(dst, cache, root, bounds, leafBounds, seek, nil); err != nil {
		return err
	}
	dst.lower = nil
	return nil
}

// PrimaryLeafSource lists the leaves of a primary graph in key order, for a
// reader whose leaves are not all reachable from one root.
type PrimaryLeafSource interface {
	// PrimaryLeaf pins the leaf at rank. It returns a zero lease past the end.
	PrimaryLeaf(rank int) (PageLease, BucketID, error)
}

// InitPrimaryGraphCursorOver is InitPrimaryGraphCursorFrom over the leaves of
// source from rank on, where the first one covers seek.
func InitPrimaryGraphCursorOver(
	dst *PrimaryGraphCursor, source PrimaryLeafSource, rank int,
	storeID [16]byte, seek []byte,
) error {
	*dst = PrimaryGraphCursor{
		bounds: GlobalTabletCatalogBounds{StoreID: storeID},
		source: source, rowRank: rank, lower: seek, shapeBlock: -1,
	}
	if err := dst.openSourceLeaf(true); err != nil {
		dst.Close()
		return err
	}
	dst.lower = nil
	return nil
}

func (c *PrimaryGraphCursor) openSourceLeaf(lowerBound bool) error {
	lease, bucket, err := c.source.PrimaryLeaf(c.rowRank)
	if err != nil {
		return err
	}
	if lease.Page() == nil {
		c.done = true
		return nil
	}
	return c.installLeaf(lease, bucket, lowerBound)
}

// TakeLeaf hands the cursor's pin on its current leaf to the caller, who
// releases it.
func (c *PrimaryGraphCursor) TakeLeaf() PageLease {
	lease := c.leafLease
	c.leafLease = PageLease{}
	return lease
}

// InitPrimaryGraphPrefixCursor is the zero-allocation prefix initializer.
func InitPrimaryGraphPrefixCursor(
	dst *PrimaryGraphCursor, cache *PageCache, root PageRef,
	bounds GlobalTabletCatalogBounds, leafBounds CommonPrimaryLeafBounds,
	prefix []byte,
) error {
	if err := InitPrimaryGraphCursor(dst, cache, root, bounds, leafBounds, prefix, nil); err != nil {
		return err
	}
	dst.prefix = prefix
	return nil
}

func (c *PrimaryGraphCursor) validate() error {
	if c.cache == nil ||
		(c.root.Kind != PagePrimaryCatalog && c.root.Kind != PagePrimaryLeaf) ||
		!c.bounds.valid() || c.leafBounds.FileEnd != c.bounds.FileEnd ||
		c.leafBounds.NextLogicalID != c.bounds.NextLogicalID ||
		c.leafBounds.AllocationQuantum == 0 {
		return fmt.Errorf("%w: primary graph cursor bounds", ErrInvalidWrite)
	}
	return nil
}

func (c *PrimaryGraphCursor) admittedCatalog(ref PageRef) (PageLease, GlobalTabletCatalogNodeView, error) {
	lease, err := c.cache.Acquire(ref)
	if err != nil {
		return PageLease{}, GlobalTabletCatalogNodeView{}, err
	}
	return lease, AdmittedGlobalTabletCatalogNode(lease.Page(), c.bounds), nil
}

func (c *PrimaryGraphCursor) openCatalog(key []byte) (PageRef, error) {
	ref := c.root
	for {
		lease, view, err := c.admittedCatalog(ref)
		if err != nil {
			return PageRef{}, err
		}
		if c.depth == 0 {
			if view.Level() != GlobalTabletCatalogRoot {
				lease.Release()
				return PageRef{}, fmt.Errorf("%w: primary cursor catalog root", ErrGlobalTabletCatalogCorrupt)
			}
		} else if view.Level() != c.path[c.depth-1].childLevel {
			lease.Release()
			return PageRef{}, fmt.Errorf("%w: primary cursor catalog level", ErrGlobalTabletCatalogCorrupt)
		}
		nodeCursor := view.LowerBound(key)
		route, routeOK := nodeCursor.Route()
		if !routeOK || route.Ref == (PageRef{}) || c.depth == len(c.path) {
			lease.Release()
			return PageRef{}, fmt.Errorf("%w: primary cursor catalog route", ErrGlobalTabletCatalogCorrupt)
		}
		c.path[c.depth] = primaryGraphCatalogPathEntry{
			ref: ref, level: view.Level(), childLevel: view.ChildLevel(), ordinal: route.Ordinal,
		}
		c.depth++
		level := view.Level()
		lease.Release()
		if level == GlobalTabletCatalogLeaf {
			return route.Ref, nil
		}
		ref = route.Ref
	}
}

func (c *PrimaryGraphCursor) openTablet(ref PageRef, key []byte, lowerBound bool) error {
	c.releaseTablet()
	lease, err := c.cache.Acquire(ref)
	if err != nil {
		return err
	}
	tablet := AdmittedGlobalTabletCatalogTabletRoot(lease.Page(), c.bounds)
	var anchorRoute GlobalTabletCatalogAnchorRoute
	var ok bool
	if lowerBound {
		anchorRoute, ok = tablet.RouteAnchor(key)
	} else {
		anchorRoute, ok = tablet.AnchorAt(0)
	}
	if !ok {
		lease.Release()
		return fmt.Errorf("%w: primary cursor tablet anchor", ErrGlobalTabletCatalogCorrupt)
	}
	anchorRank := 0
	if lowerBound {
		for ; anchorRank < tablet.AnchorCount(); anchorRank++ {
			if candidate, candidateOK := tablet.AnchorAt(anchorRank); candidateOK && candidate.PageID == anchorRoute.PageID {
				break
			}
		}
		if anchorRank == tablet.AnchorCount() {
			lease.Release()
			return fmt.Errorf("%w: primary cursor anchor rank", ErrGlobalTabletCatalogCorrupt)
		}
	}
	c.tabletLease = lease
	c.tablet = tablet
	c.anchorRank = anchorRank
	return c.openAnchor(anchorRoute, key, lowerBound)
}

func (c *PrimaryGraphCursor) openAnchor(route GlobalTabletCatalogAnchorRoute, key []byte, lowerBound bool) error {
	c.releaseAnchor()
	lease, err := c.cache.Acquire(route.Ref)
	if err != nil {
		return err
	}
	anchor := AdmittedGlobalTabletCatalogAnchor(lease.Page(), &c.tablet, route.PageID)
	rowRank := 0
	var leafRoute SegmentedTabletRouterRoute
	var ok bool
	if lowerBound {
		rowRank, leafRoute, ok = anchor.LowerBound(key)
	} else {
		leafRoute, ok = anchor.RouteAt(0, 0)
	}
	if !ok {
		lease.Release()
		return fmt.Errorf("%w: primary cursor anchor row", ErrGlobalTabletCatalogCorrupt)
	}
	c.anchorLease = lease
	c.anchor = anchor
	c.rowRank = rowRank
	return c.openLeaf(leafRoute, lowerBound)
}

func (c *PrimaryGraphCursor) openLeaf(route SegmentedTabletRouterRoute, lowerBound bool) error {
	c.leafLease.Release()
	if c.unread {
		return nil
	}
	lease, err := c.cache.Acquire(route.Ref)
	if err != nil {
		return err
	}
	return c.installLeaf(lease, route.Bucket, lowerBound)
}

func (c *PrimaryGraphCursor) installLeaf(lease PageLease, bucket BucketID, lowerBound bool) error {
	c.leafLease = lease
	// The lease pins the immutable frame. Reuse its key validation across
	// range, projection and reduction cursors, retaining identity checks.
	view, ok := c.leafLease.CompactPrimaryStripe(c.bounds.StoreID, bucket)
	if !ok {
		return fmt.Errorf("%w: compact primary leaf", ErrCommonPrimaryLeafCorrupt)
	}
	c.leaf = view
	c.leafBucket = bucket
	c.shapeBlock = -1
	if lowerBound {
		c.row = view.FirstRankFrom(c.lower)
	} else {
		c.row = 0
	}
	return nil
}

// NextLeaf releases the current leaf and selects its rooted lexical successor.
// It reports nil at end; CurrentUnifiedLeaf then returns ok=false.
func (c *PrimaryGraphCursor) NextLeaf() error {
	if c == nil || c.done {
		return nil
	}
	if err := c.advanceLeaf(); err != nil {
		c.Close()
		return err
	}
	return nil
}

// SkipLeaves moves the cursor n leaves on without reading any, and further if
// the leaf there has no lower key of its own. It returns that leaf's lower key
// in dst's storage, or false when no such leaf is left. No earlier leaf holds a
// key at or above it. Afterwards only SkipLeaves and Close may be called.
func (c *PrimaryGraphCursor) SkipLeaves(n int, dst []byte) ([]byte, bool, error) {
	c.unread = true
	dst = dst[:0]
	for !c.done {
		if step := min(n, c.anchor.Count()-c.rowRank) - 1; step > 0 {
			c.rowRank += step
			n -= step
		}
		if err := c.advanceLeaf(); err != nil {
			c.Close()
			return dst, false, err
		}
		if n--; n > 0 || c.done {
			continue
		}
		var ok bool
		if dst, ok = c.anchor.AppendFenceAt(dst[:0], c.rowRank); !ok {
			c.Close()
			return dst, false, fmt.Errorf("%w: primary cursor leaf fence", ErrGlobalTabletCatalogCorrupt)
		}
		if len(dst) != 0 {
			return dst, true, nil
		}
	}
	return dst, false, nil
}

func (c *PrimaryGraphCursor) advanceLeaf() error {
	c.leafLease.Release()
	if c.source != nil {
		c.rowRank++
		return c.openSourceLeaf(false)
	}
	if c.root.Kind == PagePrimaryLeaf {
		c.done = true
		return nil
	}
	if c.rowRank+1 < c.anchor.Count() {
		c.rowRank++
		route, ok := c.anchor.RouteAt(c.rowRank, 0)
		if !ok {
			return fmt.Errorf("%w: primary cursor leaf successor", ErrGlobalTabletCatalogCorrupt)
		}
		return c.openLeaf(route, false)
	}
	c.releaseAnchor()
	if c.anchorRank+1 < c.tablet.AnchorCount() {
		c.anchorRank++
		route, ok := c.tablet.AnchorAt(c.anchorRank)
		if !ok {
			return fmt.Errorf("%w: primary cursor anchor successor", ErrGlobalTabletCatalogCorrupt)
		}
		return c.openAnchor(route, nil, false)
	}
	c.releaseTablet()
	tabletRef, ok, err := c.nextTablet()
	if err != nil {
		return err
	}
	if !ok {
		c.done = true
		return nil
	}
	return c.openTablet(tabletRef, nil, false)
}

func (c *PrimaryGraphCursor) nextTablet() (PageRef, bool, error) {
	for level := c.depth - 1; level >= 0; level-- {
		entry := &c.path[level]
		lease, view, err := c.admittedCatalog(entry.ref)
		if err != nil {
			return PageRef{}, false, err
		}
		if view.Level() != entry.level || view.ChildLevel() != entry.childLevel || int(entry.ordinal) >= view.Count() {
			lease.Release()
			return PageRef{}, false, fmt.Errorf("%w: primary cursor successor path", ErrGlobalTabletCatalogCorrupt)
		}
		if int(entry.ordinal)+1 >= view.Count() {
			lease.Release()
			continue
		}
		entry.ordinal++
		route, routeOK := view.RouteAt(int(entry.ordinal))
		nodeLevel, childLevel := view.Level(), view.ChildLevel()
		lease.Release()
		if !routeOK {
			return PageRef{}, false, fmt.Errorf("%w: primary cursor successor route", ErrGlobalTabletCatalogCorrupt)
		}
		c.depth = level + 1
		if nodeLevel == GlobalTabletCatalogLeaf {
			return route.Ref, true, nil
		}
		ref, expected := route.Ref, childLevel
		for {
			childLease, child, childErr := c.admittedCatalog(ref)
			if childErr != nil {
				return PageRef{}, false, childErr
			}
			if child.Level() != expected || c.depth == len(c.path) {
				childLease.Release()
				return PageRef{}, false, fmt.Errorf("%w: primary cursor successor descent", ErrGlobalTabletCatalogCorrupt)
			}
			first, firstOK := child.RouteAt(0)
			c.path[c.depth] = primaryGraphCatalogPathEntry{
				ref: ref, level: child.Level(), childLevel: child.ChildLevel(), ordinal: 0,
			}
			c.depth++
			childNodeLevel := child.Level()
			expected = child.ChildLevel()
			childLease.Release()
			if !firstOK {
				return PageRef{}, false, fmt.Errorf("%w: primary cursor successor child", ErrGlobalTabletCatalogCorrupt)
			}
			if childNodeLevel == GlobalTabletCatalogLeaf {
				return first.Ref, true, nil
			}
			ref = first.Ref
		}
	}
	return PageRef{}, false, nil
}

func (c *PrimaryGraphCursor) releaseAnchor() {
	c.leafLease.Release()
	c.leafBucket = 0
	c.leaf = CompactPrimaryStripeView{}
	c.row = 0
	c.anchorLease.Release()
	c.anchor = GlobalTabletCatalogAnchorView{}
	c.rowRank = 0
}

func (c *PrimaryGraphCursor) releaseTablet() {
	c.releaseAnchor()
	c.tabletLease.Release()
	c.tablet = GlobalTabletCatalogTabletRootView{}
	c.anchorRank = 0
}

// Close releases the current leaf, anchor, and tablet leases. It is
// idempotent.
func (c *PrimaryGraphCursor) Close() {
	if c == nil {
		return
	}
	c.releaseTablet()
	c.done = true
}

// AdoptSpliceScratch seeds the cursor's document-reconstruction buffer with a
// caller-retained slice. A unified leaf reconstructs each row into this buffer,
// and a fresh cursor would grow it from nil on the first such row of the scan;
// seeding it from a buffer the caller keeps across scans makes a warm ordered
// scan render into retained capacity instead. Call it after
// InitPrimaryGraphCursor, which resets the cursor. ReleaseSpliceScratch returns
// the possibly-grown buffer for the caller to retain for the next scan.
func (c *PrimaryGraphCursor) AdoptSpliceScratch(buf []byte) {
	c.spliceScratch = buf[:0]
}

// ReleaseSpliceScratch returns the cursor's document-reconstruction buffer so
// the caller can retain its grown capacity across scans.
func (c *PrimaryGraphCursor) ReleaseSpliceScratch() []byte {
	return c.spliceScratch
}

// findSteps is how many leaves Find passes before it looks a key up from the
// root.
const findSteps = 2

// Find moves to the row with key, which is no less than the key of the call
// before, and appends its document to dst. overflow names the document instead
// when the leaf doesn't hold it. again asks for a new cursor that begins at key.
func (c *PrimaryGraphCursor) Find(dst, key []byte) (document []byte, overflow PageRef, found, again bool, err error) {
	for step := 0; ; step++ {
		if c.done {
			return dst, PageRef{}, false, false, nil
		}
		rows := c.leaf.Len()
		if at, ok := c.leaf.FindKey(key); ok {
			if ref, out := c.leaf.OverflowRef(at); out {
				return dst, ref, true, false, nil
			}
			if document, ok = c.leaf.AppendValue(dst, at); !ok {
				return dst, PageRef{}, false, false, ErrCommonPrimaryLeafCorrupt
			}
			return document, PageRef{}, true, false, nil
		}
		if rows != 0 {
			var ok bool
			if c.spliceScratch, ok = c.leaf.AppendKey(c.spliceScratch[:0], rows-1); !ok {
				return dst, PageRef{}, false, false, ErrCommonPrimaryLeafCorrupt
			}
			if bytes.Compare(key, c.spliceScratch) < 0 {
				return dst, PageRef{}, false, false, nil
			}
		}
		if step == findSteps {
			return dst, PageRef{}, false, true, nil
		}
		if err := c.advanceLeaf(); err != nil {
			return dst, PageRef{}, false, false, err
		}
	}
}
