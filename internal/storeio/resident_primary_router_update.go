package storeio

import (
	"bytes"
	"fmt"
	"math/bits"
	"time"
)

type TabletUpdates struct {
	router     *ResidentPrimaryRouter
	leaves     []SegmentedTabletRouterLeaf
	generation uint64
	start      int
}

// PrepareTabletUpdates validates the complete tablet before any cell changes.
// Only the first bucket needs a radix lookup. Consecutive ranks must match
// all remaining buckets and local floors, including across tree blocks.
func (r *ResidentPrimaryRouter) PrepareTabletUpdates(tablet uint32, leaves []SegmentedTabletRouterLeaf, generation uint64) (TabletUpdates, bool) {
	return r.PrepareTabletRange(tablet, leaves, 0, len(leaves), generation)
}

// PrepareTabletRange validates [first,end) within a complete tablet. The
// writer must have copied the prefix and suffix unchanged from this root.
func (r *ResidentPrimaryRouter) PrepareTabletRange(tablet uint32, leaves []SegmentedTabletRouterLeaf, first, end int, generation uint64) (TabletUpdates, bool) {
	if first < 0 || first >= end || end > len(leaves) {
		return TabletUpdates{}, false
	}
	if r == nil || r.tree == nil || r.buckets == nil || len(leaves) == 0 || generation <= r.Generation() || generation >= 1<<48 || len(leaves[0].Fence) != 0 {
		return TabletUpdates{}, false
	}
	locals, ok := r.buckets.tabletLocals(tablet)
	if !ok || locals.count() != len(leaves) {
		return TabletUpdates{}, false
	}
	base, ok := MakeTabletLocalIdentityBucket(tablet, uint32(leaves[0].LocalID))
	if !ok {
		return TabletUpdates{}, false
	}
	head, ok := r.ResolveBucketID(BucketID(base))
	if !ok {
		return TabletUpdates{}, false
	}
	start := int(head.rank)
	firstChange, limit := 0, 0
	for i := first; i < end; i++ {
		leaf := leaves[i]
		bucket, made := MakeTabletLocalIdentityBucket(tablet, uint32(leaf.LocalID))
		if !made || segmentedTabletRouterValidateLeafRef(leaf.Ref, BucketID(bucket), PagePrimaryLeaf, generation) != nil {
			return TabletUpdates{}, false
		}
		entry, found := r.tree.at(start + i)
		if !found || (i > 0 && !bytes.Equal(leaf.Fence, entry.fence)) {
			return TabletUpdates{}, false
		}
		route, valid := residentCellRoute(entry, start+i, 0)
		if !valid || route.Bucket != BucketID(bucket) || route.Ref.LogicalID != leaf.Ref.LogicalID {
			return TabletUpdates{}, false
		}
		if route.Ref != leaf.Ref {
			if limit == 0 {
				firstChange = i
			}
			limit = i + 1
		}
	}
	return TabletUpdates{router: r, leaves: leaves[firstChange:limit], generation: generation, start: start + firstChange}, true
}

// Publish installs a validated tablet after admission with readers fenced.
// Preserve the cache hints of untouched leaves. Advance the generation once.
func (u TabletUpdates) Publish() {
	for i, leaf := range u.leaves {
		route, _ := u.router.RouteAtRank(u.start + i)
		if route.Ref != leaf.Ref {
			route.installLeaf(leaf.Ref)
		}
	}
	u.router.generation.Store(u.generation)
}

// CanUpdateLeaf validates one serialized-writer, non-structural handle update
// before the corresponding write transaction is published.
func (r *ResidentPrimaryRouter) CanUpdateLeaf(
	route ResidentPrimaryRoute,
	next PageRef,
	generation uint64,
) bool {
	if r == nil || route.cell == nil || int(route.rank) >= r.Len() ||
		generation <= r.Generation() ||
		next == (PageRef{}) || next.Kind != PagePrimaryLeaf ||
		next.Generation > generation {
		return false
	}

	entry, member := r.tree.at(int(route.rank))
	if !member || entry.cell != route.cell {
		return false
	}
	current, ok := residentCellRoute(entry, int(route.rank), route.Hash)
	return ok && current.Ref == route.Ref && current.Bucket == route.Bucket && next.LogicalID == route.Ref.LogicalID
}

// UpdateLeaf installs one already-validated COW handle and advances the
// reflected state generation. The table's single writer calls this after
// committer admission and before publishing the matching visible state.
func (r *ResidentPrimaryRouter) UpdateLeaf(
	route ResidentPrimaryRoute,
	next PageRef,
	generation uint64,
) {
	if r == nil || route.cell == nil {
		return
	}
	route.installLeaf(next)
	r.generation.Store(generation)
}

func (route ResidentPrimaryRoute) installLeaf(next PageRef) {
	meta := uint64(next.Length) | uint64(uint32(route.Bucket))<<32
	route.cell.seq.Add(1)
	route.cell.offset.Store(next.Offset)
	route.cell.generation.Store(next.Generation)
	route.cell.meta.Store(meta)
	route.cell.seq.Add(1)
	route.cell.hint.packed.Store(0)
}

// SplitLeaf path-copies the affected routing block and its ancestors. It does
// no page-cache acquisition or graph walk, and the old image remains valid.
func (r *ResidentPrimaryRouter) SplitLeaf(
	route ResidentPrimaryRoute,
	leftRef PageRef,
	rightBucket BucketID,
	rightFence []byte,
	rightRef PageRef,
	generation uint64,
) (*ResidentPrimaryRouter, error) {
	started := time.Now()
	if r == nil || generation <= r.Generation() || generation >= uint64(1)<<48 {
		return nil, fmt.Errorf("%w: resident split identity", ErrInvalidWrite)
	}
	next, err := r.splitLeaf(route, leftRef, rightBucket, rightFence, rightRef, generation)
	if err != nil {
		return nil, err
	}
	next.buildNS = time.Since(started).Nanoseconds()
	return next, nil
}

// ResidentPrimaryLeafSplit is one leaf's replacement in SplitLeaves.
type ResidentPrimaryLeafSplit struct {
	Bucket      BucketID
	LeftRef     PageRef
	RightBucket BucketID
	RightFence  []byte
	RightRef    PageRef
}

// SplitLeaves applies several splits as one generation. Each edit copies only
// its own path, so the cost follows the number of splits and not the number of
// leaves in the tablets they touch. RightFence must stay immutable. generation
// is that of the new leaves. When r is ahead of it, the caller advances the
// result before it publishes it.
func (r *ResidentPrimaryRouter) SplitLeaves(
	splits []ResidentPrimaryLeafSplit, generation uint64,
) (*ResidentPrimaryRouter, error) {
	started := time.Now()
	if r == nil || len(splits) == 0 || generation >= uint64(1)<<48 {
		return nil, fmt.Errorf("%w: resident split identity", ErrInvalidWrite)
	}
	next := r
	for i := range splits {
		split := &splits[i]
		// Earlier splits shift the ranks of the leaves after them.
		route, ok := next.ResolveBucketID(split.Bucket)
		if !ok {
			return nil, fmt.Errorf("%w: resident split route", ErrInvalidWrite)
		}
		var err error
		if next, err = next.splitLeaf(
			route, split.LeftRef, split.RightBucket, split.RightFence, split.RightRef, generation,
		); err != nil {
			return nil, err
		}
	}
	next.buildNS = time.Since(started).Nanoseconds()
	return next, nil
}

func (r *ResidentPrimaryRouter) splitLeaf(
	route ResidentPrimaryRoute,
	leftRef PageRef,
	rightBucket BucketID,
	rightFence []byte,
	rightRef PageRef,
	generation uint64,
) (*ResidentPrimaryRouter, error) {
	if int(route.rank) >= r.Len() || len(rightFence) == 0 ||
		segmentedTabletRouterValidateLeafRef(leftRef, route.Bucket, PagePrimaryLeaf, generation) != nil ||
		segmentedTabletRouterValidateLeafRef(rightRef, rightBucket, PagePrimaryLeaf, generation) != nil {
		return nil, fmt.Errorf("%w: resident split identity", ErrInvalidWrite)
	}
	current, ok := r.RouteAtRank(int(route.rank))
	if !ok || current.Ref != route.Ref || current.Bucket != route.Bucket ||
		bytes.Compare(r.fence(int(route.rank)), rightFence) >= 0 ||
		int(route.rank)+1 < r.Len() && bytes.Compare(rightFence, r.fence(int(route.rank)+1)) >= 0 {
		return nil, fmt.Errorf("%w: resident split route", ErrInvalidWrite)
	}
	if _, exists := r.buckets.lookup(rightBucket); exists {
		return nil, fmt.Errorf("%w: resident split bucket", ErrInvalidWrite)
	}
	if uint64(len(r.fences)) > uint64(maxIntValue-len(rightFence)) ||
		r.Len() == maxIntValue/residentPrimaryRouterWords {
		return nil, fmt.Errorf("%w: resident split capacity", ErrInvalidWrite)
	}
	// The old fence is immutable and already owned by the router.
	left := newResidentRouteEntry(nil, leftRef, route.Bucket)
	left.fence = r.fence(int(route.rank))
	right := newResidentRouteEntry(rightFence, rightRef, rightBucket)
	return r.replacePersistent(int(route.rank), []residentRouteEntry{left, right}, generation), nil
}

// SplitLeafPartition builds the next immutable resident routing image by
// replacing one leaf with several already validated lexical leaves. The old
// router remains valid for readers that loaded it before the table's
// atomic pointer swap; this method performs no page-cache acquisition or graph
// walk.
func (r *ResidentPrimaryRouter) SplitLeafPartition(
	route ResidentPrimaryRoute,
	replacements []SegmentedTabletRouterLeaf,
	generation uint64,
) (*ResidentPrimaryRouter, error) {
	started := time.Now()
	if r == nil || int(route.rank) >= r.Len() || len(replacements) < 2 ||
		generation <= r.Generation() || generation >= uint64(1)<<48 {
		return nil, fmt.Errorf("%w: resident partition identity", ErrInvalidWrite)
	}
	sourceRank := int(route.rank)
	current, ok := r.RouteAtRank(sourceRank)
	if !ok || current.Ref != route.Ref || current.Bucket != route.Bucket {
		return nil, fmt.Errorf("%w: resident partition route", ErrInvalidWrite)
	}
	tabletID, sourceLocalID, ok := SplitTabletLocalIdentityBucket(
		uint32(route.Bucket),
	)
	if !ok || replacements[0].LocalID != uint16(sourceLocalID) {
		return nil, fmt.Errorf("%w: resident partition source", ErrInvalidWrite)
	}
	residentSourceFence := r.fence(sourceRank)
	// Borrow the tablet-local identity set instead of rescanning every
	// resident leaf for each replacement. Same-tablet leaves occupy one
	// contiguous rank range (tablet-major build order, enforced by
	// ReplaceTablets), so a prior leaf exists exactly when the immediate
	// predecessor belongs to this tablet.
	var used [TabletLocalIdentityLocalCount / 64]uint64
	selectedTabletHasPriorLeaf := false
	if locals, found := r.buckets.tabletLocals(tabletID); found {
		used = locals.words
		used[sourceLocalID>>6] &^= uint64(1) << (sourceLocalID & 63)
		if sourceRank > 0 {
			old, _ := r.RouteAtRank(sourceRank - 1)
			oldTablet, _, valid := SplitTabletLocalIdentityBucket(uint32(old.Bucket))
			selectedTabletHasPriorLeaf = valid && oldTablet == tabletID
		}
	}
	// A tablet's first persistent leaf has an empty local floor, while the
	// resident router stores the catalog's global tablet floor. Preserve the
	// resident floor in the global splice and accept an empty replacement floor
	// only when this is the selected tablet's first resident leaf. Non-first
	// local fences must already equal their global resident fence.
	if len(replacements[0].Fence) != 0 {
		if !bytes.Equal(replacements[0].Fence, residentSourceFence) {
			return nil, fmt.Errorf("%w: resident partition source fence", ErrInvalidWrite)
		}
	} else if selectedTabletHasPriorLeaf {
		return nil, fmt.Errorf("%w: resident partition local floor", ErrInvalidWrite)
	}
	previous := residentSourceFence
	for rank, replacement := range replacements {
		globalFence := replacement.Fence
		if rank == 0 {
			globalFence = residentSourceFence
		}
		if replacement.LocalID >= TabletLocalIdentityLocalCount ||
			replacement.Ref.Generation != generation {
			return nil, fmt.Errorf("%w: resident partition leaf", ErrInvalidWrite)
		}
		bucket, bucketOK := MakeTabletLocalIdentityBucket(
			tabletID, uint32(replacement.LocalID),
		)
		if !bucketOK ||
			segmentedTabletRouterValidateLeafRef(
				replacement.Ref, BucketID(bucket), PagePrimaryLeaf, generation,
			) != nil {
			return nil, fmt.Errorf("%w: resident partition leaf", ErrInvalidWrite)
		}
		if rank > 0 {
			if len(replacement.Fence) == 0 ||
				bytes.Compare(previous, globalFence) >= 0 {
				return nil, fmt.Errorf("%w: resident partition fence", ErrInvalidWrite)
			}
		}
		if rank == 0 && replacement.LocalID != uint16(sourceLocalID) {
			return nil, fmt.Errorf("%w: resident partition source", ErrInvalidWrite)
		}
		word, bit := replacement.LocalID>>6, uint64(1)<<(replacement.LocalID&63)
		if used[word]&bit != 0 {
			return nil, fmt.Errorf("%w: resident partition LocalID", ErrInvalidWrite)
		}
		used[word] |= bit
		previous = globalFence
	}
	if sourceRank+1 < r.Len() &&
		bytes.Compare(previous, r.fence(sourceRank+1)) >= 0 {
		return nil, fmt.Errorf("%w: resident partition fence", ErrInvalidWrite)
	}
	newLen := r.Len() - 1 + len(replacements)
	if newLen <= 0 || newLen > maxIntValue/residentPrimaryRouterWords {
		return nil, fmt.Errorf("%w: resident partition capacity", ErrInvalidWrite)
	}
	repl := make([]residentRouteEntry, len(replacements))
	for i, x := range replacements {
		bucket, _ := MakeTabletLocalIdentityBucket(tabletID, uint32(x.LocalID))
		f := x.Fence
		if i == 0 {
			f = residentSourceFence
		}
		repl[i] = newResidentRouteEntry(f, x.Ref, BucketID(bucket))
	}
	next := r.replacePersistent(sourceRank, repl, generation)
	next.buildNS = time.Since(started).Nanoseconds()
	return next, nil
}

// RemoveLeaf builds the next immutable routing image by splicing one already
// published structural leaf removal into this router. The selected leaf's
// interval falls through to its lexical predecessor. Removing the global
// first leaf instead promotes its successor to the empty negative-infinity
// floor. The old router remains valid for concurrent readers.
func (r *ResidentPrimaryRouter) RemoveLeaf(
	route ResidentPrimaryRoute,
	generation uint64,
) (*ResidentPrimaryRouter, error) {
	started := time.Now()
	if r == nil || r.Len() <= 1 || int(route.rank) >= r.Len() ||
		generation <= r.Generation() || generation >= uint64(1)<<48 {
		return nil, fmt.Errorf("%w: resident remove identity", ErrInvalidWrite)
	}
	current, ok := r.RouteAtRank(int(route.rank))
	if !ok || current.Ref != route.Ref || current.Bucket != route.Bucket {
		return nil, fmt.Errorf("%w: resident remove route", ErrInvalidWrite)
	}
	if route.rank == 0 {
		successor, _ := r.tree.at(1)
		replacement := residentRouteEntry{fence: nil, cell: successor.cell}
		next := r.replacePersistentRange(0, 2, []residentRouteEntry{replacement}, generation)
		next.buildNS = time.Since(started).Nanoseconds()
		return next, nil
	}
	next := r.replacePersistent(int(route.rank), nil, generation)
	next.buildNS = time.Since(started).Nanoseconds()
	return next, nil
}

// ReplaceTablets atomically constructs a new routing image by replacing every
// route belonging to oldTabletID with one or more complete tablet images. Its
// work is bounded by the tablet identity space and the replacement leaves;
// routes outside that lexical range are structurally shared.
func (r *ResidentPrimaryRouter) ReplaceTablets(oldTabletID uint32, tablets []ResidentPrimaryTabletReplacement, generation uint64) (*ResidentPrimaryRouter, error) {
	started := time.Now()
	if r == nil || r.tree == nil || len(tablets) == 0 || generation <= r.Generation() || generation >= uint64(1)<<48 {
		return nil, fmt.Errorf("%w: resident tablet replacement", ErrInvalidWrite)
	}
	locals, ok := r.buckets.tabletLocals(oldTabletID)
	if !ok {
		return nil, fmt.Errorf("%w: resident tablet missing", ErrInvalidWrite)
	}
	start, end := r.Len(), -1
	count := 0
	for i := range locals.words {
		for word := locals.words[i]; word != 0; word &= word - 1 {
			local := uint32(i*64 + bits.TrailingZeros64(word))
			count++
			bucket, _ := MakeTabletLocalIdentityBucket(oldTabletID, local)
			entry, found := r.buckets.lookup(BucketID(bucket))
			if !found {
				return nil, fmt.Errorf("%w: resident tablet index", ErrInvalidWrite)
			}
			_, rank, found := r.tree.floor(entry.fence)
			if !found {
				return nil, fmt.Errorf("%w: resident tablet rank", ErrInvalidWrite)
			}
			start, end = min(start, rank), max(end, rank)
		}
	}
	if end < start || end-start+1 != count {
		return nil, fmt.Errorf("%w: resident tablet range", ErrInvalidWrite)
	}
	var first [1]residentRouteEntry
	repl := first[:0]
	var seenStack [16]uint32
	seenTablets := seenStack[:0]
	var used [TabletLocalIdentityLocalCount / 64]uint64
	for _, tablet := range tablets {
		if len(tablet.Leaves) == 0 {
			return nil, fmt.Errorf("%w: resident replacement tablet", ErrInvalidWrite)
		}
		for _, prevID := range seenTablets {
			if prevID == tablet.TabletID {
				return nil, fmt.Errorf("%w: resident replacement tablet", ErrInvalidWrite)
			}
		}
		seenTablets = append(seenTablets, tablet.TabletID)
		if tablet.TabletID != oldTabletID {
			if _, exists := r.buckets.tabletLocals(tablet.TabletID); exists {
				return nil, fmt.Errorf("%w: resident replacement tablet exists", ErrInvalidWrite)
			}
		}
		clear(used[:])
		floor := tablet.Floor
		if tablet.TabletID == oldTabletID && floor == nil {
			floor = r.fence(start)
		}
		for i, leaf := range tablet.Leaves {
			if i == 0 && len(leaf.Fence) != 0 {
				return nil, fmt.Errorf("%w: resident replacement floor", ErrInvalidWrite)
			}
			bucket, made := MakeTabletLocalIdentityBucket(tablet.TabletID, uint32(leaf.LocalID))
			if !made || segmentedTabletRouterValidateLeafRef(leaf.Ref, BucketID(bucket), PagePrimaryLeaf, generation) != nil {
				return nil, fmt.Errorf("%w: resident replacement leaf", ErrInvalidWrite)
			}
			word, bit := leaf.LocalID>>6, uint64(1)<<(leaf.LocalID&63)
			if used[word]&bit != 0 {
				return nil, fmt.Errorf("%w: resident replacement bucket", ErrInvalidWrite)
			}
			used[word] |= bit
			bucketID := BucketID(bucket)
			if _, exists := r.buckets.lookup(bucketID); exists && tablet.TabletID != oldTabletID {
				return nil, fmt.Errorf("%w: resident replacement bucket", ErrInvalidWrite)
			}
			fence := leaf.Fence
			if i == 0 {
				fence = floor
			}
			if len(repl) != 0 && bytes.Compare(repl[len(repl)-1].fence, fence) >= 0 {
				return nil, fmt.Errorf("%w: resident replacement order", ErrInvalidWrite)
			}
			repl = append(repl, newResidentRouteEntry(fence, leaf.Ref, bucketID))
		}
	}
	if !bytes.Equal(repl[0].fence, r.fence(start)) {
		return nil, fmt.Errorf("%w: resident replacement first floor", ErrInvalidWrite)
	}
	if start > 0 && bytes.Compare(r.fence(start-1), repl[0].fence) >= 0 || end+1 < r.Len() && bytes.Compare(repl[len(repl)-1].fence, r.fence(end+1)) >= 0 {
		return nil, fmt.Errorf("%w: resident replacement bounds", ErrInvalidWrite)
	}
	next := r.replacePersistentRange(start, end-start+1, repl, generation)
	if len(tablets) == 1 && tablets[0].TabletID == oldTabletID {
		next.replacedAt = generation
		next.replacedTablet = oldTabletID
	}
	next.buildNS = time.Since(started).Nanoseconds()
	return next, nil
}

// TabletPrivateSince is writer-only. It returns the generation that detached all routing
// cells of this tablet from older trees. Zero means no such proof.
