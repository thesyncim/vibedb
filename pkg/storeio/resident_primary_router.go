package storeio

import (
	"github.com/thesyncim/vibecodec/tablet"
	"github.com/thesyncim/vibemem/pagecache"
	"sync/atomic"
	"time"
)

// pageCacheFrameHint is mutable cache-local acceleration beside the router's
// immutable routing payload. packed holds a one-based frame index in its low
// word and an exact-key-derived identity stamp in its high word.
type pageCacheFrameHint = pagecache.FrameHint

// ResidentPrimaryRouter wraps tablet.ResidentPrimaryRouter with PageCache
// frame-hint integration.
type ResidentPrimaryRouter struct {
	inner    *tablet.ResidentPrimaryRouter
	hints    []pageCacheFrameHint
	previous atomic.Pointer[ResidentPrimaryRouter]
}

// ResidentPrimaryRoute is the exact leaf selection returned by the resident
// router. Hash is carried into the ordered-hash leaf lookup.
type ResidentPrimaryRoute struct {
	Ref    PageRef
	Bucket BucketID
	Hash   uint64
	inner  tablet.ResidentPrimaryRoute
}

// Rank returns the route's lexical row ordinal in the router it came from.
func (r ResidentPrimaryRoute) Rank() int { return r.inner.Rank() }

func fromTabletPrimaryRoute(r tablet.ResidentPrimaryRoute) ResidentPrimaryRoute {
	return ResidentPrimaryRoute{
		Ref:    fromTabletRef(r.Ref),
		Bucket: BucketID(r.Bucket),
		Hash:   r.Hash,
		inner:  r,
	}
}

// ResidentPrimaryRankView flattens the router's rank-to-cell mapping for O(1)
// resolution.
type ResidentPrimaryRankView struct {
	inner tablet.ResidentPrimaryRankView
}

func (v ResidentPrimaryRankView) Len() int { return v.inner.Len() }

func (v ResidentPrimaryRankView) RouteAtRank(rank int, hash uint64) (ResidentPrimaryRoute, bool) {
	r, ok := v.inner.RouteAtRank(rank, hash)
	return fromTabletPrimaryRoute(r), ok
}

// ResidentPrimaryLeafSplit describes one leaf split inside SplitLeaves.
type ResidentPrimaryLeafSplit struct {
	Bucket      BucketID
	LeftRef     PageRef
	RightBucket BucketID
	RightFence  []byte
	RightRef    PageRef
}

// ResidentPrimaryTabletReplacement describes one complete tablet image for
// ReplaceTablets.
type ResidentPrimaryTabletReplacement struct {
	TabletID uint32
	Floor    []byte
	Leaves   []SegmentedTabletRouterLeaf
}

// TabletUpdates stages leaf-handle publications for a single tablet.
type TabletUpdates struct {
	inner tablet.TabletUpdates
}

func (u TabletUpdates) Publish() { u.inner.Publish() }

func wrapResidentPrimaryRouter(inner *tablet.ResidentPrimaryRouter) *ResidentPrimaryRouter {
	if inner == nil {
		return nil
	}
	return &ResidentPrimaryRouter{inner: inner, hints: make([]pageCacheFrameHint, inner.Len())}
}

func BuildResidentPrimaryRouter(
	cache *PageCache,
	root PageRef,
	bounds GlobalTabletCatalogBounds,
) (*ResidentPrimaryRouter, error) {
	if cache == nil {
		return nil, ErrGlobalTabletCatalogCorrupt
	}
	inner, err := tablet.BuildResidentPrimaryRouter(
		toTabletPageFetcher(cache), toTabletRef(root), toTabletBounds(bounds),
	)
	if err != nil {
		return nil, err
	}
	return wrapResidentPrimaryRouter(inner), nil
}

func (r *ResidentPrimaryRouter) Route(key []byte) (ResidentPrimaryRoute, bool) {
	if r == nil || r.inner == nil {
		return ResidentPrimaryRoute{}, false
	}
	rt, ok := r.inner.Route(key)
	return fromTabletPrimaryRoute(rt), ok
}

func (r *ResidentPrimaryRouter) RouteAtRank(rank int) (ResidentPrimaryRoute, bool) {
	if r == nil || r.inner == nil {
		return ResidentPrimaryRoute{}, false
	}
	rt, ok := r.inner.RouteAtRank(rank)
	return fromTabletPrimaryRoute(rt), ok
}

func (r *ResidentPrimaryRouter) ResolveBucketID(bucket BucketID) (ResidentPrimaryRoute, bool) {
	if r == nil || r.inner == nil {
		return ResidentPrimaryRoute{}, false
	}
	rt, ok := r.inner.ResolveBucketID(tablet.BucketID(bucket))
	return fromTabletPrimaryRoute(rt), ok
}

func (r *ResidentPrimaryRouter) CopyTabletLocalIDs(tabletID uint32, dst *[TabletLocalIdentityLocalCount / 64]uint64) bool {
	if r == nil || r.inner == nil {
		return false
	}
	return r.inner.CopyTabletLocalIDs(tabletID, dst)
}

func (r *ResidentPrimaryRouter) ResolveBucketFloor(bucket BucketID) (ResidentPrimaryRoute, []byte, bool) {
	if r == nil || r.inner == nil {
		return ResidentPrimaryRoute{}, nil, false
	}
	rt, floor, ok := r.inner.ResolveBucketFloor(tablet.BucketID(bucket))
	return fromTabletPrimaryRoute(rt), floor, ok
}

func (r *ResidentPrimaryRouter) Floor(route ResidentPrimaryRoute) []byte {
	if r == nil || r.inner == nil {
		return nil
	}
	return r.inner.Floor(route.inner)
}

func (r *ResidentPrimaryRouter) fence(rank int) []byte {
	rt, ok := r.RouteAtRank(rank)
	if !ok {
		return nil
	}
	return r.Floor(rt)
}

func (r *ResidentPrimaryRouter) Generation() uint64 {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.Generation()
}

func (r *ResidentPrimaryRouter) BoundsGeneration() uint64 {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.BoundsGeneration()
}

func (r *ResidentPrimaryRouter) TabletPrivateSince(tabletID uint32) uint64 {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.TabletPrivateSince(tabletID)
}

func (r *ResidentPrimaryRouter) PreviousTabletRouter(tabletID uint32) *ResidentPrimaryRouter {
	if r == nil || r.inner == nil {
		return nil
	}
	prev := r.previous.Load()
	if prev != nil && prev.inner == r.inner.PreviousTabletRouter(tabletID) {
		return prev
	}
	if p := r.inner.PreviousTabletRouter(tabletID); p != nil {
		return wrapResidentPrimaryRouter(p)
	}
	return nil
}

func (r *ResidentPrimaryRouter) RotateTabletRouter(old *ResidentPrimaryRouter, tabletID uint32) {
	if r == nil || r.inner == nil {
		return
	}
	var oldInner *tablet.ResidentPrimaryRouter
	if old != nil {
		oldInner = old.inner
	}
	r.inner.RotateTabletRouter(oldInner, tabletID)
	r.previous.Store(old)
}

func (r *ResidentPrimaryRouter) NextTabletID() (uint32, bool) {
	if r == nil || r.inner == nil {
		return 0, false
	}
	return r.inner.NextTabletID()
}

func (r *ResidentPrimaryRouter) AdvanceGeneration(generation uint64) {
	if r == nil || r.inner == nil {
		return
	}
	r.inner.AdvanceGeneration(generation)
}

func (r *ResidentPrimaryRouter) MarkEmpty(route ResidentPrimaryRoute) bool {
	if r == nil || r.inner == nil {
		return false
	}
	return r.inner.MarkEmpty(route.inner)
}

func (r *ResidentPrimaryRouter) ClearEmpty(route ResidentPrimaryRoute) bool {
	if r == nil || r.inner == nil {
		return false
	}
	return r.inner.ClearEmpty(route.inner)
}

func (r *ResidentPrimaryRouter) AcquireLeaf(cache *PageCache, route ResidentPrimaryRoute) (PageLease, error) {
	if cache == nil {
		return PageLease{}, ErrPageCacheReference
	}
	rank := route.inner.Rank()
	if r == nil || rank < 0 || rank >= len(r.hints) {
		return cache.Acquire(route.Ref)
	}
	return cache.acquireFrameHinted(route.Ref, &r.hints[rank])
}

func (r *ResidentPrimaryRouter) Len() int {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.Len()
}

func (r *ResidentPrimaryRouter) ResidentBytes() int {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.ResidentBytes()
}

func (r *ResidentPrimaryRouter) SplitLeafPartitionAllocationUpperBound(replacementCount, addedFenceBytes int) (uint64, bool) {
	if r == nil || r.inner == nil {
		return 0, false
	}
	return r.inner.SplitLeafPartitionAllocationUpperBound(replacementCount, addedFenceBytes)
}

func (r *ResidentPrimaryRouter) BuildDuration() time.Duration {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.BuildDuration()
}

func (r *ResidentPrimaryRouter) BuildRankView() ResidentPrimaryRankView {
	if r == nil || r.inner == nil {
		return ResidentPrimaryRankView{}
	}
	return ResidentPrimaryRankView{inner: r.inner.BuildRankView()}
}

func (r *ResidentPrimaryRouter) PrepareTabletUpdates(tabletID uint32, leaves []SegmentedTabletRouterLeaf, generation uint64) (TabletUpdates, bool) {
	if r == nil || r.inner == nil {
		return TabletUpdates{}, false
	}
	u, ok := r.inner.PrepareTabletUpdates(tabletID, toTabletLeaves(leaves), generation)
	return TabletUpdates{inner: u}, ok
}

func (r *ResidentPrimaryRouter) PrepareTabletRange(tabletID uint32, leaves []SegmentedTabletRouterLeaf, first, end int, generation uint64) (TabletUpdates, bool) {
	if r == nil || r.inner == nil {
		return TabletUpdates{}, false
	}
	u, ok := r.inner.PrepareTabletRange(tabletID, toTabletLeaves(leaves), first, end, generation)
	return TabletUpdates{inner: u}, ok
}

func (r *ResidentPrimaryRouter) CanUpdateLeaf(route ResidentPrimaryRoute, next PageRef, generation uint64) bool {
	if r == nil || r.inner == nil {
		return false
	}
	return r.inner.CanUpdateLeaf(route.inner, toTabletRef(next), generation)
}

func (r *ResidentPrimaryRouter) UpdateLeaf(route ResidentPrimaryRoute, next PageRef, generation uint64) {
	if r == nil || r.inner == nil {
		return
	}
	r.inner.UpdateLeaf(route.inner, toTabletRef(next), generation)
}

func (r *ResidentPrimaryRouter) SplitLeaf(route ResidentPrimaryRoute, leftRef PageRef, rightBucket BucketID, rightFence []byte, rightRef PageRef, generation uint64) (*ResidentPrimaryRouter, error) {
	next, err := r.inner.SplitLeaf(route.inner, toTabletRef(leftRef), tablet.BucketID(rightBucket), rightFence, toTabletRef(rightRef), generation)
	if err != nil {
		return nil, mapTabletErr(err)
	}
	return wrapResidentPrimaryRouter(next), nil
}

func (r *ResidentPrimaryRouter) SplitLeaves(splits []ResidentPrimaryLeafSplit, generation uint64) (*ResidentPrimaryRouter, error) {
	conv := make([]tablet.ResidentPrimaryLeafSplit, len(splits))
	for i, s := range splits {
		conv[i] = tablet.ResidentPrimaryLeafSplit{
			Bucket:      tablet.BucketID(s.Bucket),
			LeftRef:     toTabletRef(s.LeftRef),
			RightBucket: tablet.BucketID(s.RightBucket),
			RightFence:  s.RightFence,
			RightRef:    toTabletRef(s.RightRef),
		}
	}
	next, err := r.inner.SplitLeaves(conv, generation)
	if err != nil {
		return nil, mapTabletErr(err)
	}
	return wrapResidentPrimaryRouter(next), nil
}

func (r *ResidentPrimaryRouter) SplitLeafPartition(route ResidentPrimaryRoute, replacements []SegmentedTabletRouterLeaf, generation uint64) (*ResidentPrimaryRouter, error) {
	next, err := r.inner.SplitLeafPartition(route.inner, toTabletLeaves(replacements), generation)
	if err != nil {
		return nil, mapTabletErr(err)
	}
	return wrapResidentPrimaryRouter(next), nil
}

func (r *ResidentPrimaryRouter) RemoveLeaf(route ResidentPrimaryRoute, generation uint64) (*ResidentPrimaryRouter, error) {
	next, err := r.inner.RemoveLeaf(route.inner, generation)
	if err != nil {
		return nil, mapTabletErr(err)
	}
	return wrapResidentPrimaryRouter(next), nil
}

func (r *ResidentPrimaryRouter) ReplaceTablets(oldTabletID uint32, tablets []ResidentPrimaryTabletReplacement, generation uint64) (*ResidentPrimaryRouter, error) {
	conv := make([]tablet.ResidentPrimaryTabletReplacement, len(tablets))
	for i, t := range tablets {
		conv[i] = tablet.ResidentPrimaryTabletReplacement{
			TabletID: t.TabletID,
			Floor:    t.Floor,
			Leaves:   toTabletLeaves(t.Leaves),
		}
	}
	next, err := r.inner.ReplaceTablets(oldTabletID, conv, generation)
	if err != nil {
		return nil, mapTabletErr(err)
	}
	return wrapResidentPrimaryRouter(next), nil
}
