package storeio

import (
	"github.com/thesyncim/vibecodec/tablet"
	"github.com/thesyncim/vibemem/scratchlease"
)

const (
	GlobalTabletCatalogRootBytes              = tablet.GlobalTabletCatalogRootBytes
	GlobalTabletCatalogSingleRootBytes        = tablet.GlobalTabletCatalogSingleRootBytes
	GlobalTabletCatalogNodeBytes              = tablet.GlobalTabletCatalogNodeBytes
	GlobalTabletCatalogTabletBytes            = tablet.GlobalTabletCatalogTabletBytes
	GlobalTabletCatalogLocatorBytes           = tablet.GlobalTabletCatalogLocatorBytes
	GlobalTabletCatalogHandleBytes            = tablet.GlobalTabletCatalogHandleBytes
	GlobalTabletCatalogNodePayloadHeaderBytes = tablet.GlobalTabletCatalogNodePayloadHeaderBytes
	GlobalTabletCatalogLocatorHeader          = tablet.GlobalTabletCatalogLocatorHeader
	GlobalTabletCatalogRootHeader             = tablet.GlobalTabletCatalogRootHeader

	GlobalTabletCatalogMaxLeafPages      = tablet.GlobalTabletCatalogMaxLeafPages
	GlobalTabletCatalogMaxBranchPages    = tablet.GlobalTabletCatalogMaxBranchPages
	GlobalTabletCatalogMinimumNodeFanout = tablet.GlobalTabletCatalogMinimumNodeFanout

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
	globalTabletCatalogPackedBytes              = TabletLocalIdentityLocalCount * 14 / 8
)

var (
	ErrGlobalTabletCatalogCorrupt = tablet.ErrGlobalTabletCatalogCorrupt
	ErrGlobalTabletCatalogNoSpace = tablet.ErrGlobalTabletCatalogNoSpace
)

type GlobalTabletCatalogNodeLevel = tablet.GlobalTabletCatalogNodeLevel

const (
	GlobalTabletCatalogLeaf   = tablet.GlobalTabletCatalogLeaf
	GlobalTabletCatalogBranch = tablet.GlobalTabletCatalogBranch
	GlobalTabletCatalogRoot   = tablet.GlobalTabletCatalogRoot
)

type GlobalTabletCatalogNodeHeader struct {
	StoreID        [16]byte
	Generation     uint64
	LogicalID      uint64
	PageID         uint32
	Level          GlobalTabletCatalogNodeLevel
	Bounds         GlobalTabletCatalogBounds
	RootChildLevel GlobalTabletCatalogNodeLevel
	Kind           PageKind
	ChildKind      PageKind
	ChildLength    uint32
}

func (h GlobalTabletCatalogNodeHeader) toTablet() tablet.GlobalTabletCatalogNodeHeader {
	return tablet.GlobalTabletCatalogNodeHeader{
		StoreID:        h.StoreID,
		Generation:     h.Generation,
		LogicalID:      h.LogicalID,
		PageID:         h.PageID,
		Level:          h.Level,
		Bounds:         toTabletBounds(h.Bounds),
		RootChildLevel: h.RootChildLevel,
		Kind:           tablet.PageKind(h.Kind),
		ChildKind:      tablet.PageKind(h.ChildKind),
		ChildLength:    h.ChildLength,
	}
}

type GlobalTabletCatalogNodeEntry struct {
	Floor []byte
	ID    uint32
	Ref   PageRef
}

type GlobalTabletCatalogNodeRoute struct {
	ID      uint32
	Ordinal uint16
	Ref     PageRef
}

type GlobalTabletCatalogNodeHandleRewrite struct {
	ID  uint32
	Ref PageRef
}

type GlobalTabletCatalogNodeSplitResult = tablet.GlobalTabletCatalogNodeSplitResult
type GlobalTabletCatalogRootPromotion = tablet.GlobalTabletCatalogRootPromotion

type GlobalTabletCatalogNodeView struct {
	inner tablet.GlobalTabletCatalogNodeView
}

type GlobalTabletCatalogNodeCursor struct {
	inner tablet.GlobalTabletCatalogNodeCursor
}

type GlobalTabletCatalogLocatorState = tablet.GlobalTabletCatalogLocatorState

const (
	GlobalTabletCatalogLocatorEmpty   = tablet.GlobalTabletCatalogLocatorEmpty
	GlobalTabletCatalogLocatorLive    = tablet.GlobalTabletCatalogLocatorLive
	GlobalTabletCatalogLocatorRetired = tablet.GlobalTabletCatalogLocatorRetired
)

type GlobalTabletCatalogLocatorEntry = tablet.GlobalTabletCatalogLocatorEntry

type GlobalTabletCatalogLocatorView struct {
	inner tablet.GlobalTabletCatalogLocatorView
}

type GlobalTabletCatalogTabletRootView struct {
	inner tablet.GlobalTabletCatalogTabletRootView
}

type GlobalTabletCatalogAnchorRoute struct {
	PageID uint8
	Ref    PageRef
}

type GlobalTabletCatalogAnchorHandleRewrite struct {
	Route SegmentedTabletRouterRoute
	Ref   PageRef
}

type GlobalTabletCatalogAnchorRefRewrite struct {
	PageID uint8
	Ref    PageRef
}

type GlobalTabletCatalogAnchorView struct {
	inner tablet.GlobalTabletCatalogAnchorView
}

type GlobalTabletCatalogLeafSplitPlan = tablet.GlobalTabletCatalogLeafSplitPlan
type GlobalTabletCatalogLeafPartitionPlan = tablet.GlobalTabletCatalogLeafPartitionPlan
type GlobalTabletCatalogCatalogBounds = tablet.GlobalTabletCatalogCatalogBounds

type GlobalTabletCatalogBounds struct {
	StoreID                [16]byte
	SelectedRootGeneration uint64
	FileEnd                uint64
	NextLogicalID          uint64
}

func (b GlobalTabletCatalogBounds) valid() bool {
	return toTabletBounds(b).Valid()
}

func GlobalTabletCatalogAnchorLogicalID(tabletID uint32, pageID uint8) (uint64, bool) {
	return tablet.GlobalTabletCatalogAnchorLogicalID(tabletID, pageID)
}

func GlobalTabletCatalogTabletRootLogicalID(tabletID uint32) (uint64, bool) {
	return tablet.GlobalTabletCatalogTabletRootLogicalID(tabletID)
}

func GlobalTabletCatalogLocatorLogicalID(tabletID uint32) (uint64, bool) {
	return tablet.GlobalTabletCatalogLocatorLogicalID(tabletID)
}

func GlobalTabletCatalogCatalogLeafLogicalID(pageID uint32) (uint64, bool) {
	return tablet.GlobalTabletCatalogCatalogLeafLogicalID(pageID)
}

func GlobalTabletCatalogCatalogBranchLogicalID(pageID uint32) (uint64, bool) {
	return tablet.GlobalTabletCatalogCatalogBranchLogicalID(pageID)
}

func GlobalTabletCatalogWorstCaseFanout(pageBytes, maxFenceBytes int) int {
	return tablet.GlobalTabletCatalogWorstCaseFanout(pageBytes, maxFenceBytes)
}

func GlobalTabletCatalogCatalogGeometry(tablets uint64, maxFenceBytes int) (GlobalTabletCatalogCatalogBounds, bool) {
	return tablet.GlobalTabletCatalogCatalogGeometry(tablets, maxFenceBytes)
}

func PrimaryCatalogRootExtent(children int) uint32 {
	return tablet.PrimaryCatalogRootExtent(children)
}

func primaryCatalogRootExtent(children int) uint32 {
	return tablet.PrimaryCatalogRootExtent(children)
}

func toTabletNodeEntries(entries []GlobalTabletCatalogNodeEntry) []tablet.GlobalTabletCatalogNodeEntry {
	if len(entries) == 0 {
		return nil
	}
	out := make([]tablet.GlobalTabletCatalogNodeEntry, len(entries))
	for i, e := range entries {
		out[i] = tablet.GlobalTabletCatalogNodeEntry{Floor: e.Floor, ID: e.ID, Ref: toTabletRef(e.Ref)}
	}
	return out
}

// A root is the largest possible node, and each child needs at least a
// handle. Reserve one batch at setup. Concurrent large edits can grow the
// pool on demand, with at most eight idle batches retained.
const maxTabletNodeRewrites = GlobalTabletCatalogRootBytes / GlobalTabletCatalogHandleBytes

type largeTabletNodeRewrites [maxTabletNodeRewrites]tablet.GlobalTabletCatalogNodeHandleRewrite

var (
	catalogRewriteScratch    scratchlease.Pool[largeTabletNodeRewrites]
	firstCatalogRewriteBatch largeTabletNodeRewrites
)

func init() {
	catalogRewriteScratch.Put(&firstCatalogRewriteBatch)
}

// The codec borrows the converted batch for a single call. Its result refers
// only to caller-owned pages, so the lease ends on both success and failure.
type tabletNodeRewrites struct {
	small [16]tablet.GlobalTabletCatalogNodeHandleRewrite
	large *largeTabletNodeRewrites
}

func (b *tabletNodeRewrites) convert(rewrites []GlobalTabletCatalogNodeHandleRewrite) ([]tablet.GlobalTabletCatalogNodeHandleRewrite, bool) {
	if len(rewrites) > maxTabletNodeRewrites {
		return nil, false
	}
	out := b.small[:]
	if len(rewrites) > len(out) {
		b.large = catalogRewriteScratch.Get()
		if b.large == nil {
			b.large = new(largeTabletNodeRewrites)
		}
		out = b.large[:]
	}
	out = out[:len(rewrites):len(rewrites)]
	for i, r := range rewrites {
		out[i] = tablet.GlobalTabletCatalogNodeHandleRewrite{ID: r.ID, Ref: toTabletRef(r.Ref)}
	}
	return out, true
}

func (b *tabletNodeRewrites) release() {
	if b.large != nil {
		// Every converted field is a scalar. The next borrower overwrites
		// the entire visible prefix, and no caller references are retained.
		catalogRewriteScratch.Put(b.large)
		b.large = nil
	}
}

func toTabletSegmentedRoute(r SegmentedTabletRouterRoute) tablet.SegmentedTabletRouterRoute {
	return tablet.SegmentedTabletRouterRoute{
		Bucket:  tablet.BucketID(r.Bucket),
		Hash:    r.Hash,
		PageID:  r.PageID,
		RowSlot: r.RowSlot,
		Ref:     toTabletRef(r.Ref),
		Zone:    tablet.BucketZone(r.Zone),
	}
}

func EncodeGlobalTabletCatalogNode(dst []byte, header GlobalTabletCatalogNodeHeader, entries []GlobalTabletCatalogNodeEntry) ([]byte, error) {
	out, err := tablet.EncodeGlobalTabletCatalogNode(dst, header.toTablet(), toTabletNodeEntries(entries))
	return out, mapTabletErr(err)
}

func OpenGlobalTabletCatalogNode(src []byte, expected PageRef, bounds GlobalTabletCatalogBounds) (GlobalTabletCatalogNodeView, error) {
	v, err := tablet.OpenGlobalTabletCatalogNode(src, toTabletRef(expected), toTabletBounds(bounds))
	return GlobalTabletCatalogNodeView{inner: v}, err
}

func ValidateGlobalTabletCatalogNodeLoaded(header PageHeader, payload []byte, expected PageRef, bounds GlobalTabletCatalogBounds) error {
	return tablet.ValidateGlobalTabletCatalogNodeLoaded(toTabletHeader(header), payload, toTabletRef(expected), toTabletBounds(bounds))
}

func AdmittedGlobalTabletCatalogNode(src []byte, bounds GlobalTabletCatalogBounds) GlobalTabletCatalogNodeView {
	return GlobalTabletCatalogNodeView{inner: tablet.AdmittedGlobalTabletCatalogNode(src, toTabletBounds(bounds))}
}

func AdmittedCachedGlobalTabletCatalogNode(header PageHeader, payload []byte, bounds GlobalTabletCatalogBounds) (GlobalTabletCatalogNodeView, bool) {
	v, ok := tablet.AdmittedCachedGlobalTabletCatalogNode(toTabletHeader(header), payload, toTabletBounds(bounds))
	return GlobalTabletCatalogNodeView{inner: v}, ok
}

func (v *GlobalTabletCatalogNodeView) Level() GlobalTabletCatalogNodeLevel {
	return v.inner.Level()
}

func (v *GlobalTabletCatalogNodeView) ChildLevel() GlobalTabletCatalogNodeLevel {
	return v.inner.ChildLevel()
}

func (v *GlobalTabletCatalogNodeView) PageID() uint32 {
	return v.inner.PageID()
}

func (v *GlobalTabletCatalogNodeView) Header() PageHeader {
	return fromTabletHeader(v.inner.Header())
}

func (v *GlobalTabletCatalogNodeView) Count() int {
	return v.inner.Count()
}

func GlobalTabletCatalogNextNodeIDs(cache *PageCache, root PageRef, bounds GlobalTabletCatalogBounds) (nextLeaf, nextBranch uint32, err error) {
	if cache == nil {
		return 0, 0, ErrGlobalTabletCatalogCorrupt
	}
	return tablet.GlobalTabletCatalogNextNodeIDs(toTabletPageFetcher(cache), toTabletRef(root), toTabletBounds(bounds))
}

func (v *GlobalTabletCatalogNodeView) Route(key []byte) GlobalTabletCatalogNodeRoute {
	r := v.inner.Route(key)
	return GlobalTabletCatalogNodeRoute{ID: r.ID, Ordinal: r.Ordinal, Ref: fromTabletRef(r.Ref)}
}

func (v *GlobalTabletCatalogNodeView) RouteAt(ordinal int) (GlobalTabletCatalogNodeRoute, bool) {
	r, ok := v.inner.RouteAt(ordinal)
	return GlobalTabletCatalogNodeRoute{ID: r.ID, Ordinal: r.Ordinal, Ref: fromTabletRef(r.Ref)}, ok
}

func (v *GlobalTabletCatalogNodeView) LowerBound(key []byte) GlobalTabletCatalogNodeCursor {
	return GlobalTabletCatalogNodeCursor{inner: v.inner.LowerBound(key)}
}

func (c *GlobalTabletCatalogNodeCursor) Route() (GlobalTabletCatalogNodeRoute, bool) {
	r, ok := c.inner.Route()
	return GlobalTabletCatalogNodeRoute{ID: r.ID, Ordinal: r.Ordinal, Ref: fromTabletRef(r.Ref)}, ok
}

func (c *GlobalTabletCatalogNodeCursor) Next() bool {
	return c.inner.Next()
}

func (v *GlobalTabletCatalogNodeView) RewriteHandle(dst []byte, generation uint64, bounds GlobalTabletCatalogBounds, id uint32, replacement PageRef) ([]byte, error) {
	out, err := v.inner.RewriteHandle(dst, generation, toTabletBounds(bounds), id, toTabletRef(replacement))
	return out, mapTabletErr(err)
}

func (v *GlobalTabletCatalogNodeView) RewriteHandleSameGeneration(dst []byte, generation uint64, bounds GlobalTabletCatalogBounds, id uint32, replacement PageRef) ([]byte, error) {
	out, err := v.inner.RewriteHandleSameGeneration(dst, generation, toTabletBounds(bounds), id, toTabletRef(replacement))
	return out, mapTabletErr(err)
}

func (v *GlobalTabletCatalogNodeView) RewriteHandles(dst []byte, generation uint64, bounds GlobalTabletCatalogBounds, rewrites []GlobalTabletCatalogNodeHandleRewrite) ([]byte, error) {
	if len(rewrites) == 1 {
		r := rewrites[0]
		return v.RewriteHandle(dst, generation, bounds, r.ID, r.Ref)
	}
	var scratch tabletNodeRewrites
	defer scratch.release()
	batch, ok := scratch.convert(rewrites)
	if !ok {
		return nil, ErrInvalidWrite
	}
	out, err := v.inner.RewriteHandles(dst, generation, toTabletBounds(bounds), batch)
	return out, mapTabletErr(err)
}

func (v *GlobalTabletCatalogNodeView) InsertChild(dst []byte, generation uint64, bounds GlobalTabletCatalogBounds, floor []byte, id uint32, ref PageRef) ([]byte, error) {
	out, err := v.inner.InsertChild(dst, generation, toTabletBounds(bounds), floor, id, toTabletRef(ref))
	return out, mapTabletErr(err)
}

func (v *GlobalTabletCatalogNodeView) InsertChildReplacing(dst []byte, generation uint64, bounds GlobalTabletCatalogBounds, floor []byte, id uint32, ref PageRef, rewrites []GlobalTabletCatalogNodeHandleRewrite) ([]byte, error) {
	var scratch tabletNodeRewrites
	defer scratch.release()
	batch, ok := scratch.convert(rewrites)
	if !ok {
		return nil, ErrInvalidWrite
	}
	out, err := v.inner.InsertChildReplacing(dst, generation, toTabletBounds(bounds), floor, id, toTabletRef(ref), batch)
	return out, mapTabletErr(err)
}

func (v *GlobalTabletCatalogNodeView) SplitInsertChildReplacing(leftDst, rightDst []byte, generation uint64, bounds GlobalTabletCatalogBounds, floor []byte, id uint32, ref PageRef, rewrites []GlobalTabletCatalogNodeHandleRewrite, rightPageID uint32) (GlobalTabletCatalogNodeSplitResult, error) {
	var scratch tabletNodeRewrites
	defer scratch.release()
	batch, ok := scratch.convert(rewrites)
	if !ok {
		return GlobalTabletCatalogNodeSplitResult{}, ErrInvalidWrite
	}
	res, err := v.inner.SplitInsertChildReplacing(leftDst, rightDst, generation, toTabletBounds(bounds), floor, id, toTabletRef(ref), batch, rightPageID)
	return res, mapTabletErr(err)
}

func (v *GlobalTabletCatalogNodeView) PromoteRootInsertChildReplacing(rootDst, leftBranchDst, rightBranchDst []byte, generation uint64, bounds GlobalTabletCatalogBounds, floor []byte, id uint32, ref PageRef, rewrites []GlobalTabletCatalogNodeHandleRewrite, leftBranchID uint32, leftBranchRef PageRef, rightBranchID uint32, rightBranchRef PageRef) (GlobalTabletCatalogRootPromotion, error) {
	var scratch tabletNodeRewrites
	defer scratch.release()
	batch, ok := scratch.convert(rewrites)
	if !ok {
		return GlobalTabletCatalogRootPromotion{}, ErrInvalidWrite
	}
	res, err := v.inner.PromoteRootInsertChildReplacing(rootDst, leftBranchDst, rightBranchDst, generation, toTabletBounds(bounds), floor, id, toTabletRef(ref), batch, leftBranchID, toTabletRef(leftBranchRef), rightBranchID, toTabletRef(rightBranchRef))
	return res, mapTabletErr(err)
}

func BuildGlobalTabletCatalogLocatorEntries(locator []byte, leaves []SegmentedTabletRouterLeaf) ([]GlobalTabletCatalogLocatorEntry, error) {
	out, err := tablet.BuildGlobalTabletCatalogLocatorEntries(locator, toTabletLeaves(leaves))
	return out, mapTabletErr(err)
}

func BuildGlobalTabletCatalogLocatorEntriesInto(dst []GlobalTabletCatalogLocatorEntry, locator []byte, leaves []SegmentedTabletRouterLeaf) ([]GlobalTabletCatalogLocatorEntry, error) {
	out, err := tablet.BuildGlobalTabletCatalogLocatorEntriesInto(dst, locator, toTabletLeaves(leaves))
	return out, mapTabletErr(err)
}

func EncodeGlobalTabletCatalogLocator(dst []byte, header PageHeader, bounds GlobalTabletCatalogBounds, tabletID uint32, reuseFloor uint64, entries []GlobalTabletCatalogLocatorEntry) ([]byte, error) {
	out, err := tablet.EncodeGlobalTabletCatalogLocator(dst, toTabletHeader(header), toTabletBounds(bounds), tabletID, reuseFloor, entries)
	return out, mapTabletErr(err)
}

func EncodeGlobalTabletCatalogLocatorPage(dst []byte, storeID [16]byte, generation uint64, tabletID uint32, reuseFloor uint64, bounds GlobalTabletCatalogBounds, entries []GlobalTabletCatalogLocatorEntry) ([]byte, error) {
	out, err := tablet.EncodeGlobalTabletCatalogLocatorPage(dst, storeID, generation, tabletID, reuseFloor, toTabletBounds(bounds), entries)
	return out, mapTabletErr(err)
}

func OpenGlobalTabletCatalogLocator(src []byte, expected PageRef, bounds GlobalTabletCatalogBounds) (GlobalTabletCatalogLocatorView, error) {
	v, err := tablet.OpenGlobalTabletCatalogLocator(src, toTabletRef(expected), toTabletBounds(bounds))
	return GlobalTabletCatalogLocatorView{inner: v}, err
}

func ValidateGlobalTabletCatalogLocatorLoaded(header PageHeader, payload []byte, expected PageRef, bounds GlobalTabletCatalogBounds) error {
	return tablet.ValidateGlobalTabletCatalogLocatorLoaded(toTabletHeader(header), payload, toTabletRef(expected), toTabletBounds(bounds))
}

func (v *GlobalTabletCatalogLocatorView) Resolve(localID uint16) (pageID, rowSlot uint8, state GlobalTabletCatalogLocatorState) {
	return v.inner.Resolve(localID)
}

func EncodeGlobalTabletCatalogTabletRoot(dst []byte, header PageHeader, bounds GlobalTabletCatalogBounds, locator PageRef, segmentedRoot []byte) ([]byte, error) {
	out, err := tablet.EncodeGlobalTabletCatalogTabletRoot(dst, toTabletHeader(header), toTabletBounds(bounds), toTabletRef(locator), segmentedRoot)
	return out, mapTabletErr(err)
}

func OpenGlobalTabletCatalogTabletRoot(src []byte, expected PageRef, bounds GlobalTabletCatalogBounds) (GlobalTabletCatalogTabletRootView, error) {
	v, err := tablet.OpenGlobalTabletCatalogTabletRoot(src, toTabletRef(expected), toTabletBounds(bounds))
	return GlobalTabletCatalogTabletRootView{inner: v}, err
}

func ValidateGlobalTabletCatalogTabletRootLoaded(header PageHeader, payload []byte, expected PageRef, bounds GlobalTabletCatalogBounds) error {
	return tablet.ValidateGlobalTabletCatalogTabletRootLoaded(toTabletHeader(header), payload, toTabletRef(expected), toTabletBounds(bounds))
}

func AdmittedGlobalTabletCatalogTabletRoot(src []byte, bounds GlobalTabletCatalogBounds) GlobalTabletCatalogTabletRootView {
	return GlobalTabletCatalogTabletRootView{inner: tablet.AdmittedGlobalTabletCatalogTabletRoot(src, toTabletBounds(bounds))}
}

func AdmittedCachedGlobalTabletCatalogTabletRoot(header PageHeader, payload []byte, bounds GlobalTabletCatalogBounds) (GlobalTabletCatalogTabletRootView, bool) {
	v, ok := tablet.AdmittedCachedGlobalTabletCatalogTabletRoot(toTabletHeader(header), payload, toTabletBounds(bounds))
	return GlobalTabletCatalogTabletRootView{inner: v}, ok
}

func (v *GlobalTabletCatalogTabletRootView) LocatorRef() (PageRef, bool) {
	ref, ok := v.inner.LocatorRef()
	return fromTabletRef(ref), ok
}

func (v *GlobalTabletCatalogTabletRootView) TabletID() uint32 {
	return v.inner.TabletID()
}

func (v *GlobalTabletCatalogTabletRootView) AnchorCount() int {
	return v.inner.AnchorCount()
}

func (v *GlobalTabletCatalogTabletRootView) AnchorAt(rank int) (GlobalTabletCatalogAnchorRoute, bool) {
	r, ok := v.inner.AnchorAt(rank)
	return GlobalTabletCatalogAnchorRoute{PageID: r.PageID, Ref: fromTabletRef(r.Ref)}, ok
}

func (v *GlobalTabletCatalogTabletRootView) RouteAnchor(key []byte) (GlobalTabletCatalogAnchorRoute, bool) {
	r, ok := v.inner.RouteAnchor(key)
	return GlobalTabletCatalogAnchorRoute{PageID: r.PageID, Ref: fromTabletRef(r.Ref)}, ok
}

func (v *GlobalTabletCatalogTabletRootView) RewriteHandle(rootDst, pageDst []byte, generation uint64, route SegmentedTabletRouterRoute, leafRef PageRef, zone BucketZone, anchorRef PageRef, anchor *GlobalTabletCatalogAnchorView) (SegmentedTabletRouterCOWResult, error) {
	res, err := v.inner.RewriteHandle(rootDst, pageDst, generation, toTabletSegmentedRoute(route), toTabletRef(leafRef), tablet.BucketZone(zone), toTabletRef(anchorRef), &anchor.inner)
	return res, mapTabletErr(err)
}

func (v *GlobalTabletCatalogTabletRootView) RewriteHandleSameGeneration(rootDst, pageDst []byte, generation uint64, route SegmentedTabletRouterRoute, leafRef PageRef, zone BucketZone, anchorRef PageRef, anchor *GlobalTabletCatalogAnchorView) (SegmentedTabletRouterCOWResult, error) {
	res, err := v.inner.RewriteHandleSameGeneration(rootDst, pageDst, generation, toTabletSegmentedRoute(route), toTabletRef(leafRef), tablet.BucketZone(zone), toTabletRef(anchorRef), &anchor.inner)
	return res, mapTabletErr(err)
}

func (v *GlobalTabletCatalogTabletRootView) RewriteAnchorHandles(pageDst []byte, generation uint64, rewrites []GlobalTabletCatalogAnchorHandleRewrite, anchorRef PageRef, anchor *GlobalTabletCatalogAnchorView) ([]byte, error) {
	// Each row can occur at most once. The codec returns a slice of pageDst
	// and finishes reading this call's scratch before it returns.
	if anchor == nil || len(rewrites) > SegmentedTabletRouterRowsPerPage {
		return nil, ErrInvalidWrite
	}
	var scratch [SegmentedTabletRouterRowsPerPage]tablet.GlobalTabletCatalogAnchorHandleRewrite
	conv := scratch[:len(rewrites)]
	for i, r := range rewrites {
		conv[i] = tablet.GlobalTabletCatalogAnchorHandleRewrite{Route: toTabletSegmentedRoute(r.Route), Ref: toTabletRef(r.Ref)}
	}
	out, err := v.inner.RewriteAnchorHandles(pageDst, generation, conv, toTabletRef(anchorRef), &anchor.inner)
	return out, mapTabletErr(err)
}

func (v *GlobalTabletCatalogTabletRootView) RewriteAnchorRefs(rootDst []byte, generation uint64, rewrites []GlobalTabletCatalogAnchorRefRewrite) ([]byte, error) {
	// One replacement per anchor page, borrowed until the codec returns.
	if len(rewrites) > SegmentedTabletRouterMaxPages {
		return nil, ErrInvalidWrite
	}
	var scratch [SegmentedTabletRouterMaxPages]tablet.GlobalTabletCatalogAnchorRefRewrite
	conv := scratch[:len(rewrites)]
	for i, r := range rewrites {
		conv[i] = tablet.GlobalTabletCatalogAnchorRefRewrite{PageID: r.PageID, Ref: toTabletRef(r.Ref)}
	}
	out, err := v.inner.RewriteAnchorRefs(rootDst, generation, conv)
	return out, mapTabletErr(err)
}

func (v *GlobalTabletCatalogTabletRootView) PlanLeafSplit(anchor *GlobalTabletCatalogAnchorView, route SegmentedTabletRouterRoute, rightFence []byte) (GlobalTabletCatalogLeafSplitPlan, error) {
	p, err := v.inner.PlanLeafSplit(&anchor.inner, toTabletSegmentedRoute(route), rightFence)
	return p, mapTabletErr(err)
}

func (v *GlobalTabletCatalogTabletRootView) InsertSplitLeaf(rootDst, locatorDst, leftDst, rightDst []byte, generation uint64, route SegmentedTabletRouterRoute, leftRef PageRef, rightLocalID uint16, rightFence []byte, rightRef PageRef, leftAnchorRef, rightAnchorRef PageRef, locator *GlobalTabletCatalogLocatorView, anchor *GlobalTabletCatalogAnchorView) (SegmentedTabletRouterLeafSplitResult, error) {
	res, err := v.inner.InsertSplitLeaf(rootDst, locatorDst, leftDst, rightDst, generation, toTabletSegmentedRoute(route), toTabletRef(leftRef), rightLocalID, rightFence, toTabletRef(rightRef), toTabletRef(leftAnchorRef), toTabletRef(rightAnchorRef), &locator.inner, &anchor.inner)
	return res, mapTabletErr(err)
}

func (v *GlobalTabletCatalogTabletRootView) PlanLeafPartition(anchor *GlobalTabletCatalogAnchorView, route SegmentedTabletRouterRoute, rightFences [][]byte) (GlobalTabletCatalogLeafPartitionPlan, error) {
	p, err := v.inner.PlanLeafPartition(&anchor.inner, toTabletSegmentedRoute(route), rightFences)
	return p, mapTabletErr(err)
}

func (v *GlobalTabletCatalogTabletRootView) InsertLeafPartition(rootDst, locatorDst, pageDst []byte, generation uint64, route SegmentedTabletRouterRoute, replacements []SegmentedTabletRouterLeaf, anchorRef PageRef, locator *GlobalTabletCatalogLocatorView, anchor *GlobalTabletCatalogAnchorView) (SegmentedTabletRouterLeafPartitionResult, error) {
	res, err := v.inner.InsertLeafPartition(rootDst, locatorDst, pageDst, generation, toTabletSegmentedRoute(route), toTabletLeaves(replacements), toTabletRef(anchorRef), &locator.inner, &anchor.inner)
	return res, mapTabletErr(err)
}

func (v *GlobalTabletCatalogTabletRootView) RemoveLeaf(rootDst, locatorDst, pageDst []byte, generation uint64, route SegmentedTabletRouterRoute, anchorRef PageRef, locator *GlobalTabletCatalogLocatorView, anchor *GlobalTabletCatalogAnchorView) (SegmentedTabletRouterLeafRemoveResult, error) {
	res, err := v.inner.RemoveLeaf(rootDst, locatorDst, pageDst, generation, toTabletSegmentedRoute(route), toTabletRef(anchorRef), &locator.inner, &anchor.inner)
	return res, mapTabletErr(err)
}

func ValidateGlobalTabletCatalogAnchor(src []byte, expected PageRef, bounds GlobalTabletCatalogBounds) error {
	return tablet.ValidateGlobalTabletCatalogAnchor(src, toTabletRef(expected), toTabletBounds(bounds))
}

func ValidateGlobalTabletCatalogAnchorLoaded(header PageHeader, payload []byte, expected PageRef, bounds GlobalTabletCatalogBounds) error {
	return tablet.ValidateGlobalTabletCatalogAnchorLoaded(toTabletHeader(header), payload, toTabletRef(expected), toTabletBounds(bounds))
}

func OpenGlobalTabletCatalogAnchor(src []byte, root *GlobalTabletCatalogTabletRootView, pageID uint8) (GlobalTabletCatalogAnchorView, error) {
	v, err := tablet.OpenGlobalTabletCatalogAnchor(src, &root.inner, pageID)
	return GlobalTabletCatalogAnchorView{inner: v}, err
}

func AdmittedGlobalTabletCatalogAnchor(src []byte, root *GlobalTabletCatalogTabletRootView, pageID uint8) GlobalTabletCatalogAnchorView {
	return GlobalTabletCatalogAnchorView{inner: tablet.AdmittedGlobalTabletCatalogAnchor(src, &root.inner, pageID)}
}

func (v *GlobalTabletCatalogAnchorView) RouteHashed(hash uint64, key []byte) (SegmentedTabletRouterRoute, bool) {
	r, ok := v.inner.RouteHashed(hash, key)
	return fromTabletSegmentedRoute(r), ok
}

func (v *GlobalTabletCatalogAnchorView) LowerBound(key []byte) (int, SegmentedTabletRouterRoute, bool) {
	rank, r, ok := v.inner.LowerBound(key)
	return rank, fromTabletSegmentedRoute(r), ok
}

func (v *GlobalTabletCatalogAnchorView) Count() int {
	return v.inner.Count()
}

func (v *GlobalTabletCatalogAnchorView) RouteAt(rank int, hash uint64) (SegmentedTabletRouterRoute, bool) {
	r, ok := v.inner.RouteAt(rank, hash)
	return fromTabletSegmentedRoute(r), ok
}

func (v *GlobalTabletCatalogAnchorView) AppendFenceAt(dst []byte, rank int) ([]byte, bool) {
	return v.inner.AppendFenceAt(dst, rank)
}

func (v *GlobalTabletCatalogAnchorView) FenceAt(rank int) ([]byte, bool) {
	return v.inner.FenceAt(rank)
}

func (v *GlobalTabletCatalogAnchorView) ResolveBucket(locator *GlobalTabletCatalogLocatorView, bucket BucketID) (PageRef, BucketZone, bool) {
	ref, zone, ok := v.inner.ResolveBucket(&locator.inner, tablet.BucketID(bucket))
	return fromTabletRef(ref), BucketZone(zone), ok
}
