package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
	"sync/atomic"
	"time"
	"unsafe"
)

const residentPrimaryRouterWords = 4

// ResidentPrimaryRouter is an allocation-free point router built from one
// published primary graph. Its persistent tree shares untouched routing blocks
// and coherent leaf-handle cells across structural images; its bucket index
// provides bounded stable-identity lookup without scanning the tree.
//
// generation is the state-root generation reflected by the mutable handles.
// A snapshot selecting an older generation must use the rooted page-walk
// resolver instead of this newest-generation acceleration.
type ResidentPrimaryRouter struct {
	storeID [16]byte
	// fences, rows, and empty are temporary graph-walk staging owned only while
	// BuildResidentPrimaryRouter constructs the persistent representation.
	fences          []byte
	rows            []uint64
	empty           []atomic.Uint32
	hints           []pageCacheFrameHint
	searchKeys      []uint64
	searchTops      []uint64
	version         atomic.Uint64
	buildNS         int64
	generation      atomic.Uint64
	bounds          uint64 // the generation of the leaf boundaries
	tree            *residentRouteNode
	buckets         *residentBucketIndex
	treeBytes       int
	floorEntry      residentRouteEntry
	firstRealFence  []byte
	firstRealPacked uint64
	// Only a complete replacement creates fresh cells for every leaf of
	// this tablet. Other structural operations share cells with older trees.
	replacedAt     uint64
	replacedTablet uint32
	// The serialized writer can retain one displaced image. Only the
	// replaced tablet differs. All other cells are shared between the two.
	previous *ResidentPrimaryRouter
}

// buildSearchKeys remains a staging-fixture compatibility hook. The
// persistent tree builds its packed routing summaries in buildPersistentTree.
func (r *ResidentPrimaryRouter) buildSearchKeys() {}

// pageCacheFrameHint is mutable cache-local acceleration beside the router's
// immutable routing payload. packed holds a one-based frame index in its low
// word and an exact-key-derived identity stamp in its high word.
type pageCacheFrameHint struct {
	packed atomic.Uint64
}

// ResidentPrimaryRoute is the exact leaf selection returned by the resident
// router. Hash is carried into the ordered-hash leaf lookup.
type ResidentPrimaryRoute struct {
	Ref    PageRef
	Bucket BucketID
	Hash   uint64
	rank   uint32
	cell   *residentRouteCell
}

// Rank returns the route's lexical row ordinal in the router it came from.
func (r ResidentPrimaryRoute) Rank() int { return int(r.rank) }

// ResidentPrimaryTabletReplacement describes one complete tablet image for
// ReplaceTablets. Leaves use tablet-local floors; Floor is the tablet's global
// catalog floor and replaces the empty floor of Leaves[0].
type ResidentPrimaryTabletReplacement struct {
	TabletID uint32
	Floor    []byte
	Leaves   []SegmentedTabletRouterLeaf
}

// BuildResidentPrimaryRouter walks a fully validated published primary graph
// once and copies only its lexical fences and current leaf handles.
func BuildResidentPrimaryRouter(
	cache *PageCache,
	root PageRef,
	bounds GlobalTabletCatalogBounds,
) (*ResidentPrimaryRouter, error) {
	started := time.Now()
	if cache == nil || root == (PageRef{}) || !bounds.valid() {
		return nil, fmt.Errorf("%w: resident primary build bounds",
			ErrGlobalTabletCatalogCorrupt)
	}
	router := &ResidentPrimaryRouter{storeID: bounds.StoreID}
	if root.Kind == PagePrimaryLeaf {
		if !bounds.contains(root) ||
			root.LogicalID != PrimaryLeafLogicalIDBase ||
			root.Length < CommonPrimaryLeafNarrowBytes ||
			root.Length > CommonPrimaryLeafMaxExtentBytes ||
			root.Length%physicalPageQuantum != 0 {
			return nil, fmt.Errorf("%w: direct primary leaf bounds",
				ErrGlobalTabletCatalogCorrupt)
		}
		bucketU, ok := MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			return nil, fmt.Errorf("%w: direct primary leaf identity",
				ErrGlobalTabletCatalogCorrupt)
		}
		router.rows = append(router.rows,
			0,
			root.Offset,
			root.Generation,
			uint64(root.Length)|uint64(uint32(bucketU))<<32,
		)
	} else if err := router.walkCatalog(cache, root, bounds, nil); err != nil {
		return nil, err
	}
	if router.Len() == 0 || len(router.fence(0)) != 0 {
		return nil, fmt.Errorf("%w: empty resident primary router",
			ErrGlobalTabletCatalogCorrupt)
	}
	router.empty = make([]atomic.Uint32, len(router.rows)/residentPrimaryRouterWords)
	router.buildPersistentTree()
	if router.buckets == nil {
		return nil, fmt.Errorf("%w: resident bucket index", ErrGlobalTabletCatalogCorrupt)
	}
	router.fences = nil
	router.rows = nil
	router.empty = nil
	router.generation.Store(bounds.SelectedRootGeneration)
	router.bounds = bounds.SelectedRootGeneration
	router.buildNS = time.Since(started).Nanoseconds()
	return router, nil
}

// packLexicalWindow packs up to eight bytes big-endian with zero padding, so
// unsigned comparison of two windows matches bytes.Compare whenever the
// windows differ; equal windows require the exact compare.
func packLexicalWindow(b []byte) uint64 {
	if len(b) >= 8 {
		return binary.BigEndian.Uint64(b)
	}
	var window uint64
	shift := uint(56)
	if len(b) >= 4 {
		window = uint64(binary.BigEndian.Uint32(b)) << 32
		b = b[4:]
		shift = 24
	}
	for _, c := range b {
		window |= uint64(c) << shift
		shift -= 8
	}
	return window
}

func (r *ResidentPrimaryRouter) walkCatalog(
	cache *PageCache,
	ref PageRef,
	bounds GlobalTabletCatalogBounds,
	inheritedFloor []byte,
) error {
	lease, err := cache.Acquire(ref)
	if err != nil {
		return err
	}
	node := AdmittedGlobalTabletCatalogNode(lease.Page(), bounds)
	cursor := node.LowerBound(nil)
	for ordinal := 0; ; ordinal++ {
		route, ok := cursor.Route()
		if !ok {
			lease.Release()
			return fmt.Errorf("%w: resident catalog cursor",
				ErrGlobalTabletCatalogCorrupt)
		}
		floor := inheritedFloor
		if ordinal != 0 {
			common, prefix, suffix := node.floors.fenceParts(ordinal - 1)
			floor = make([]byte, 0, len(common)+len(prefix)+len(suffix))
			floor = append(floor, common...)
			floor = append(floor, prefix...)
			floor = append(floor, suffix...)
		}
		switch node.Level() {
		case GlobalTabletCatalogLeaf:
			if err := r.walkTablet(cache, route.Ref, bounds, floor); err != nil {
				lease.Release()
				return err
			}
		case GlobalTabletCatalogRoot, GlobalTabletCatalogBranch:
			if err := r.walkCatalog(cache, route.Ref, bounds, floor); err != nil {
				lease.Release()
				return err
			}
		default:
			lease.Release()
			return fmt.Errorf("%w: resident catalog level",
				ErrGlobalTabletCatalogCorrupt)
		}
		if !cursor.Next() {
			break
		}
	}
	lease.Release()
	return nil
}

func (r *ResidentPrimaryRouter) walkTablet(
	cache *PageCache,
	ref PageRef,
	bounds GlobalTabletCatalogBounds,
	tabletFloor []byte,
) error {
	tabletLease, err := cache.Acquire(ref)
	if err != nil {
		return err
	}
	tablet := AdmittedGlobalTabletCatalogTabletRoot(tabletLease.Page(), bounds)
	leafRank := 0
	for anchorRank := 0; anchorRank < tablet.AnchorCount(); anchorRank++ {
		anchorRoute, ok := tablet.AnchorAt(anchorRank)
		if !ok {
			tabletLease.Release()
			return fmt.Errorf("%w: resident anchor route",
				ErrGlobalTabletCatalogCorrupt)
		}
		anchorLease, acquireErr := cache.Acquire(anchorRoute.Ref)
		if acquireErr != nil {
			tabletLease.Release()
			return acquireErr
		}
		anchor := AdmittedGlobalTabletCatalogAnchor(
			anchorLease.Page(), &tablet, anchorRoute.PageID,
		)
		for rank := 0; rank < anchor.Count(); rank++ {
			route, routeOK := anchor.RouteAt(rank, 0)
			fence, fenceOK := anchor.page.fenceAtChecked(rank)
			if !routeOK || !fenceOK {
				anchorLease.Release()
				tabletLease.Release()
				return fmt.Errorf("%w: resident anchor row",
					ErrSegmentedTabletRouterCorrupt)
			}
			var fenceBytes uint64
			if leafRank == 0 {
				fenceBytes = uint64(len(tabletFloor))
			} else {
				var sizeOK bool
				fenceBytes, sizeOK = checkedSizeAdd(
					uint64(len(fence.a)),
					uint64(len(fence.b)),
					uint64(^uint32(0)),
				)
				if sizeOK {
					fenceBytes, sizeOK = checkedSizeAdd(
						fenceBytes,
						uint64(len(fence.c)),
						uint64(^uint32(0)),
					)
				}
				if !sizeOK {
					anchorLease.Release()
					tabletLease.Release()
					return fmt.Errorf("%w: resident fence arena",
						ErrSegmentedTabletRouterCorrupt)
				}
			}
			fenceLimit := uint64(^uint32(0))
			if intLimit := uint64(maxIntValue); intLimit < fenceLimit {
				fenceLimit = intLimit
			}
			if _, sizeOK := checkedSizeAdd(
				uint64(len(r.fences)), fenceBytes, fenceLimit,
			); !sizeOK {
				anchorLease.Release()
				tabletLease.Release()
				return fmt.Errorf("%w: resident fence arena",
					ErrSegmentedTabletRouterCorrupt)
			}
			start := len(r.fences)
			if leafRank == 0 {
				r.fences = append(r.fences, tabletFloor...)
			} else {
				r.fences = append(r.fences, fence.a...)
				r.fences = append(r.fences, fence.b...)
				r.fences = append(r.fences, fence.c...)
			}
			staged := len(r.rows) / residentPrimaryRouterWords
			if staged != 0 &&
				bytes.Compare(r.flatFence(staged-1), r.fences[start:]) >= 0 {
				anchorLease.Release()
				tabletLease.Release()
				return fmt.Errorf("%w: resident fence order",
					ErrSegmentedTabletRouterCorrupt)
			}
			r.rows = append(r.rows,
				uint64(uint32(start))|uint64(uint32(len(r.fences)))<<32,
				route.Ref.Offset,
				route.Ref.Generation,
				uint64(route.Ref.Length)|uint64(uint32(route.Bucket))<<32,
			)
			leafRank++
		}
		anchorLease.Release()
	}
	tabletLease.Release()
	if leafRank == 0 {
		return fmt.Errorf("%w: resident empty tablet",
			ErrSegmentedTabletRouterCorrupt)
	}
	return nil
}

// Route hashes key once, confirms its exact lexical interval, and returns the
// current leaf handle. It allocates no memory.
func (r *ResidentPrimaryRouter) Route(key []byte) (ResidentPrimaryRoute, bool) {
	if r == nil || r.tree == nil || r.Len() == 0 {
		return ResidentPrimaryRoute{}, false
	}
	hash := KeyHashBytes(r.storeID, key)
	packed := packLexicalWindow(key)
	if packed < r.firstRealPacked || packed == r.firstRealPacked && bytes.Compare(key, r.firstRealFence) < 0 {
		return residentCellRoute(r.floorEntry, 0, hash)
	}
	entry, rank, ok := r.tree.floorWithWindow(key, packed)
	if !ok {
		return ResidentPrimaryRoute{}, false
	}
	return residentCellRoute(entry, rank, hash)
}

// RouteAtRank returns the leaf route stored at one router row, reading its
// current mutable handle under the version seqlock. rank is the lexical row
// ordinal, not a bucket identity, so it is stable regardless of local-ID
// contiguity. It is the ordered-enumeration entry the exact-index build and
// live-slot derivation walk every leaf through.
func (r *ResidentPrimaryRouter) RouteAtRank(rank int) (ResidentPrimaryRoute, bool) {
	if r == nil || r.tree == nil || rank < 0 || rank >= r.Len() {
		return ResidentPrimaryRoute{}, false
	}
	entry, ok := r.tree.at(rank)
	if !ok {
		return ResidentPrimaryRoute{}, false
	}
	return residentCellRoute(entry, rank, 0)
}

// ResolveBucketID maps a stable BucketID to its current lexical rank.
// Consecutive IDs in a single block already encode that rank.
func (r *ResidentPrimaryRouter) ResolveBucketID(
	bucket BucketID,
) (ResidentPrimaryRoute, bool) {
	if r == nil {
		return ResidentPrimaryRoute{}, false
	}
	if r.buckets != nil {
		entry, ok := r.buckets.lookup(bucket)
		if !ok {
			return ResidentPrimaryRoute{}, false
		}
		if r.buckets.dense != nil {
			return residentCellRoute(entry, int(bucket), 0)
		}
		_, rank, ok := r.tree.floor(entry.fence)
		if !ok {
			return ResidentPrimaryRoute{}, false
		}
		current, ok := r.tree.at(rank)
		if !ok || current.cell != entry.cell {
			return ResidentPrimaryRoute{}, false
		}
		return residentCellRoute(entry, rank, 0)
	}
	return ResidentPrimaryRoute{}, false
}

// CopyTabletLocalIDs copies the live local-ID bitmap for tabletID into dst.
// The router's radix index is immutable after publication, so the copy needs
// no lock and does not expose the router's backing storage to the caller.
func (r *ResidentPrimaryRouter) CopyTabletLocalIDs(
	tabletID uint32,
	dst *[TabletLocalIdentityLocalCount / 64]uint64,
) bool {
	if dst == nil {
		return false
	}
	clear(dst[:])
	if r == nil || r.buckets == nil {
		return false
	}
	locals, ok := r.buckets.tabletLocals(tabletID)
	if !ok || locals == nil {
		return false
	}
	*dst = locals.words
	return true
}

// ResolveBucketFloor returns one coherent mutable leaf handle together with
// its immutable lexical floor. A snapshot may use the handle directly when
// its generation is not newer than the captured state; otherwise the floor is
// the coordinate for a rooted fallback.
func (r *ResidentPrimaryRouter) ResolveBucketFloor(
	bucket BucketID,
) (ResidentPrimaryRoute, []byte, bool) {
	route, ok := r.ResolveBucketID(bucket)
	if !ok {
		return ResidentPrimaryRoute{}, nil, false
	}
	return route, r.fence(int(route.rank)), true
}

// Floor returns the smallest key that route's leaf can hold, nil for the
// first leaf.
func (r *ResidentPrimaryRouter) Floor(route ResidentPrimaryRoute) []byte {
	return r.fence(int(route.rank))
}

// Generation reports the state-root generation represented by the current
// mutable leaf handles.
func (r *ResidentPrimaryRouter) Generation() uint64 {
	if r == nil {
		return 0
	}
	return r.generation.Load()
}

// BoundsGeneration is the generation that set the leaf boundaries. A reader at
// it or a later one finds every row of its cut under the leaves of r.
func (r *ResidentPrimaryRouter) BoundsGeneration() uint64 { return r.bounds }

// TabletUpdates borrows the caller's leaves until publication. The serialized
// writer keeps the tree and leaf descriptors stable across durable admission.
func (r *ResidentPrimaryRouter) TabletPrivateSince(tablet uint32) uint64 {
	if r == nil || r.replacedTablet != tablet {
		return 0
	}
	return r.replacedAt
}

// PreviousTabletRouter is writer-only. The caller must fence readers of
// the displaced image before publishing changes to it.
func (r *ResidentPrimaryRouter) PreviousTabletRouter(tablet uint32) *ResidentPrimaryRouter {
	if r.TabletPrivateSince(tablet) == 0 {
		return nil
	}
	return r.previous
}

// RotateTabletRouter installs a single-tablet replacement with unchanged
// boundaries. Call only after admission, while snapshot acquisition is
// fenced. Sever the old link first so rotations never form a chain.
func (r *ResidentPrimaryRouter) RotateTabletRouter(old *ResidentPrimaryRouter, tablet uint32) {
	old.previous = nil
	r.previous = old
	r.replacedAt = r.Generation()
	r.replacedTablet = tablet
}

func (set *residentTabletLocalSet) count() int {
	count := 0
	for _, word := range set.words {
		count += bits.OnesCount64(word)
	}
	return count
}

// NextTabletID returns the first never-issued monotonic tablet identity above
// every tablet represented by this immutable router. Durable reopen rebuilds
// the same high-water directly from the authenticated graph, so a separate
// mutable allocator record is unnecessary and crashed structural attempts do
// not make an identity reusable.
func (r *ResidentPrimaryRouter) NextTabletID() (uint32, bool) {
	if r == nil || r.Len() == 0 {
		return 0, false
	}
	maximum, ok := r.buckets.max()
	if !ok {
		return 0, false
	}
	high, _, ok := SplitTabletLocalIdentityBucket(uint32(maximum))
	if !ok {
		return 0, false
	}
	if high+1 >= TabletLocalIdentityTabletCount {
		return 0, false
	}
	return high + 1, true
}

// AdvanceGeneration records a canonical-frame mutation whose stable leaf
// handle did not change.
func (r *ResidentPrimaryRouter) AdvanceGeneration(generation uint64) {
	// version is exclusively the row-handle seqlock. No ref word changes here,
	// so perturbing it would make concurrent routes retry without protecting any
	// additional state; readers that require a stable generation sample the
	// independent generation atomic explicitly.
	r.generation.Store(generation)
}

// MarkEmpty records one phase-7 empty leaf for session-local accounting.
func (r *ResidentPrimaryRouter) MarkEmpty(
	route ResidentPrimaryRoute,
) bool {
	if r != nil && route.cell != nil {
		entry, ok := r.tree.at(int(route.rank))
		if !ok || entry.cell != route.cell {
			return false
		}
		return route.cell.empty.CompareAndSwap(0, 1)
	}
	return r != nil && int(route.rank) < len(r.empty) &&
		r.empty[route.rank].CompareAndSwap(0, 1)
}

// ClearEmpty clears a session-local empty marker when an insertion refills the
// same routed leaf.
func (r *ResidentPrimaryRouter) ClearEmpty(
	route ResidentPrimaryRoute,
) bool {
	if r != nil && route.cell != nil {
		entry, ok := r.tree.at(int(route.rank))
		if !ok || entry.cell != route.cell {
			return false
		}
		return route.cell.empty.CompareAndSwap(1, 0)
	}
	return r != nil && int(route.rank) < len(r.empty) &&
		r.empty[route.rank].CompareAndSwap(1, 0)
}

// AcquireLeaf pins route's selected leaf, consulting its per-router frame hint
// before the cache table. A stale hint is harmless: PageCache rechecks the
// complete PageRef identity while holding the frame's existing pin lock.
func (r *ResidentPrimaryRouter) AcquireLeaf(
	cache *PageCache,
	route ResidentPrimaryRoute,
) (PageLease, error) {
	if cache == nil {
		return PageLease{}, ErrPageCacheReference
	}
	if route.cell != nil {
		return cache.acquireFrameHinted(route.Ref, &route.cell.hint)
	}
	if r == nil || int(route.rank) >= len(r.hints) {
		return cache.Acquire(route.Ref)
	}
	return cache.acquireFrameHinted(route.Ref, &r.hints[route.rank])
}

func (r *ResidentPrimaryRouter) fence(rank int) []byte {
	if r.tree != nil {
		e, ok := r.tree.at(rank)
		if ok {
			return e.fence
		}
		return nil
	}
	word := r.rows[rank*residentPrimaryRouterWords]
	return r.fences[uint32(word):uint32(word>>32)]
}

func (r *ResidentPrimaryRouter) Len() int {
	if r == nil {
		return 0
	}
	if r.tree != nil {
		return r.tree.total
	}
	return len(r.rows) / residentPrimaryRouterWords
}

// ResidentBytes estimates this image's logical footprint, including reachable
// tree and bucket-index nodes plus cell and fence payloads. It excludes unused
// capacity retained by shared arenas and images held separately by snapshots.
func (r *ResidentPrimaryRouter) ResidentBytes() int {
	if r == nil {
		return 0
	}
	if r.tree != nil {
		return r.treeBytes + r.buckets.retainedBytes()
	}
	limit := uint64(maxIntValue)
	total := uint64(cap(r.fences))
	terms := [5][2]uint64{
		{uint64(cap(r.rows)), 8},
		{uint64(cap(r.hints)), 8},
		{uint64(cap(r.searchKeys)), 8},
		{uint64(cap(r.searchTops)), 8},
		{uint64(cap(r.empty)), 4},
	}
	for _, term := range terms {
		bytes, ok := checkedSizeMul(term[0], term[1], limit)
		if ok {
			total, ok = checkedSizeAdd(total, bytes, limit)
		}
		if !ok {
			return maxIntValue
		}
	}
	return int(total)
}

// SplitLeafPartitionAllocationUpperBound returns a conservative bound for the
// temporary and retained allocations made by SplitLeafPartition when it
// replaces one route with replacementCount routes. addedFenceBytes is the
// total owned fence payload supplied for the right-hand replacement routes;
// the copied source/leftmost fence is covered by the complete current-image
// allowance. The bound charges a complete current image, every persistent
// bucket-index path copied by the delete and K inserts, and K newly owned route
// entries/fences plus bounded tree packing scratch. It intentionally does not
// report the new image's ResidentBytes delta: snapshots may retain the previous
// immutable root while the new image is live.
func (r *ResidentPrimaryRouter) SplitLeafPartitionAllocationUpperBound(
	replacementCount, addedFenceBytes int,
) (uint64, bool) {
	if r == nil || replacementCount < 2 || addedFenceBytes < 0 {
		return 0, false
	}
	limit := uint64(maxIntValue)
	bound := uint64(r.ResidentBytes())
	add := func(value uint64) bool {
		if value > limit-bound {
			return false
		}
		bound += value
		return true
	}
	mulAdd := func(count uint64, size uintptr) bool {
		if size != 0 && count > limit/uint64(size) {
			return false
		}
		return add(count * uint64(size))
	}

	// A BucketID is 32 bits and the radix consumes four bits per level, so its
	// maximum path is eight branches. delete(source) followed by set(each
	// replacement) path-copies that maximum radix path and the tablet-local
	// bitmap/leaf at the affected depths. Charging
	// that full path per operation also bounds transient intermediate indexes.
	indexOps := uint64(replacementCount) + 1
	indexPathBytes := uint64(8)*uint64(unsafe.Sizeof(residentBucketBranch{})) +
		uint64(unsafe.Sizeof(residentTabletLocalSet{})) +
		uint64(unsafe.Sizeof(residentBucketLeaf{})) +
		uint64(unsafe.Sizeof(residentBucketIndex{}))
	if indexPathBytes != 0 && indexOps > limit/indexPathBytes ||
		!add(indexOps*indexPathBytes) {
		return 0, false
	}

	// A sparse edit or the first block split expands the dense directory
	// into seven shared branch levels and one terminal per 16 entries.
	if r.buckets != nil && r.buckets.dense != nil {
		terminals := uint64((r.buckets.count + 15) / 16)
		if !mulAdd(7+terminals, unsafe.Sizeof(residentBucketBranch{})) ||
			!mulAdd(terminals, unsafe.Sizeof(residentBucketLeaf{})) ||
			!add(uint64(unsafe.Sizeof(residentTabletLocalSet{}))) {
			return 0, false
		}
	}

	// The new route cells and entry/fence headers are distinct from the old
	// image. New leaf blocks and branch levels are bounded by the number of
	// replacement entries, rounded up at each fixed tree fanout.
	if !mulAdd(uint64(replacementCount), unsafe.Sizeof(residentRouteCell{})) ||
		!mulAdd(uint64(replacementCount), unsafe.Sizeof(residentRouteEntry{})) ||
		!mulAdd(uint64(replacementCount), unsafe.Sizeof(SegmentedTabletRouterLeaf{})) ||
		!add(uint64(addedFenceBytes)) {
		return 0, false
	}
	leafBlocks := (uint64(replacementCount) + residentRouteBlockSize - 1) /
		residentRouteBlockSize
	if !mulAdd(leafBlocks,
		unsafe.Sizeof(residentRouteNode{})+
			uintptr(residentRouteBlockSize)*unsafe.Sizeof(residentRouteEntry{})+
			uintptr(residentRouteBlockSize)*unsafe.Sizeof(uint64(0))) {
		return 0, false
	}
	for branches := leafBlocks; branches > 1; {
		branches = (branches + residentRouteFanout - 1) / residentRouteFanout
		if !mulAdd(branches,
			unsafe.Sizeof(residentRouteNode{})+
				uintptr(residentRouteFanout)*unsafe.Sizeof((*residentRouteNode)(nil))+
				uintptr(residentRouteFanout)*unsafe.Sizeof(int(0))+
				uintptr(residentRouteFanout)*unsafe.Sizeof(uint64(0))) {
			return 0, false
		}
	}
	// The resident tree fanout is 64 and a leaf block covers 128 entries. A
	// uint32 route cardinality needs at most ceil(log_64(ceil(2^32/128))) = 5
	// branch levels. Two fresh nodes per level conservatively cover path copying
	// and a split at each possible level.
	// Rebalancing at the previous image's fanout boundary can add a fresh parent
	// even when the small replacement itself needs one leaf block.
	branchSize := unsafe.Sizeof(residentRouteNode{}) +
		uintptr(residentRouteFanout)*unsafe.Sizeof((*residentRouteNode)(nil)) +
		uintptr(residentRouteFanout)*unsafe.Sizeof(int(0)) +
		uintptr(residentRouteFanout)*unsafe.Sizeof(uint64(0))
	if !mulAdd(10, branchSize) {
		return 0, false
	}
	// replaceRange also holds one routed-entry scratch slice and a
	// bounded path of child pointers while it packs the changed tree image.
	if !mulAdd(uint64(replacementCount)+residentRouteBlockSize, unsafe.Sizeof(residentRouteEntry{})) ||
		!mulAdd(uint64(8*residentRouteFanout), unsafe.Sizeof((*residentRouteNode)(nil))) {
		return 0, false
	}
	return bound, true
}

// BuildDuration reports the wall time spent walking and packing the graph,
// including PageCache acquisitions made by the Open-time build.
func (r *ResidentPrimaryRouter) BuildDuration() time.Duration {
	if r == nil {
		return 0
	}
	return time.Duration(r.buildNS)
}
