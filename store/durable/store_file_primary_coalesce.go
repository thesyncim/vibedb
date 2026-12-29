package durable

import (
	"errors"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	// PrimaryCoalesceFillNum and PrimaryCoalesceFillDen define the <35%
	// payload-to-extent utilization threshold for underfilled primary leaves.
	PrimaryCoalesceFillNum = 35
	PrimaryCoalesceFillDen = 100

	// primaryCoalescePairFitNum / Den cap combined payload for merging two
	// sub-max adjacent compact leaves at 7/8 (87.5%) of the 64 KiB max extent
	// so merged leaves retain headroom and do not immediately re-split.
	primaryCoalescePairFitNum = 7
	primaryCoalescePairFitDen = 8

	// primaryCoalesceExtentSlackBytes tolerates up to one discrete extent-class
	// rounding step (e.g. 12 KiB + 16 KiB -> 32 KiB, or 24 KiB + 32 KiB -> 64 KiB)
	// when coalescing adjacent sub-max leaves whose combined payload fits within
	// 7/8 of the 64 KiB max extent.
	primaryCoalesceExtentSlackBytes = 8 << 10

	// PrimaryCoalescePairsPerFlush caps inline synchronous leaf coalescing
	// work per flush/checkpoint cycle so delete bursts reclaim space smoothly
	// without stalling foreground writes.
	PrimaryCoalescePairsPerFlush = 2

	primaryCoalesceMaxSweepLimit = 4096
)

// PrimaryCoalesceStats summarizes work performed by a synchronous inline
// empty-leaf drop and underfilled adjacent-leaf coalescing pass.
type PrimaryCoalesceStats struct {
	EmptyDrops  uint64
	MergedPairs uint64
	BytesSaved  uint64
	Passes      uint64
	Skipped     uint64
}

// primaryCoalesceScratch holds reusable buffers for merging adjacent compact
// primary leaves without per-merge heap allocations.
// Owned exclusively by one goroutine via primaryCoalesceScratchPool while
// Table.writer is held.
type primaryCoalesceScratch struct {
	leftArena   []byte
	mergedRows  []storeio.CommonPrimaryLeafRecord
	finalLeaves []storeio.SegmentedTabletRouterLeaf
	keyBuf      []byte
	skipped     []uint64
	retired     [2]storeio.PageRef
}

var primaryCoalesceScratchPool = memlife.NewPool[primaryCoalesceScratch](nil, (*primaryCoalesceScratch).reset)

func (s *primaryCoalesceScratch) reset() bool {
	s.leftArena = memlife.ReuseBytes(s.leftArena, 2*storeio.CommonPrimaryLeafMaxExtentBytes)
	s.mergedRows = memlife.ResetSlice(s.mergedRows[:cap(s.mergedRows)], 2*storeio.CompactPrimaryStripeMaxRows)
	s.finalLeaves = memlife.ResetSlice(s.finalLeaves[:cap(s.finalLeaves)], storeio.TabletLocalIdentityLocalCount)
	s.keyBuf = memlife.ReuseBytes(s.keyBuf, storeio.CommonPrimaryLeafMaxExtentBytes)
	s.skipped = memlife.ReuseCap(s.skipped, primaryCoalesceMaxSweepLimit)
	s.retired = [2]storeio.PageRef{}
	return true
}

func coalescePairID(a, b storeio.BucketID) uint64 {
	if a > b {
		a, b = b, a
	}
	return (uint64(a) << 32) | uint64(b)
}

// coalescePairEligible reports whether two adjacent compact leaves in the same
// tablet are worth coalescing into one leaf: at least one is <35% underfilled
// (against its own extent or the 64 KiB max extent), or both are strictly below
// the 64 KiB max extent and their combined payload fits within 7/8 (56 KiB).
func coalescePairEligible(leftRows, leftPayload, leftExtent, rightRows, rightPayload, rightExtent int) bool {
	if leftRows <= 0 || rightRows <= 0 ||
		leftRows+rightRows > storeio.CompactPrimaryStripeMaxRows {
		return false
	}
	maxCombined := (storeio.CommonPrimaryLeafMaxExtentBytes * primaryCoalescePairFitNum) / primaryCoalescePairFitDen
	if leftPayload+rightPayload > maxCombined {
		return false
	}
	if primaryLeafIsCoalesceUnderfilled(leftRows, leftPayload, leftExtent) ||
		primaryLeafIsCoalesceUnderfilled(rightRows, rightPayload, rightExtent) {
		return true
	}
	return leftExtent < storeio.CommonPrimaryLeafMaxExtentBytes &&
		rightExtent < storeio.CommonPrimaryLeafMaxExtentBytes
}

// CoalesceUnderfilledLeaves synchronously drops empty primary leaves and merges
// up to maxPairs adjacent underfilled (<35% fill) sibling leaf pairs within the
// same tablet. Zero background goroutines and zero VACUUM are used.
//
// When maxPairs <= 0, PrimaryCoalescePairsPerFlush (K = 2) is applied.
// Safe to call concurrently with readers; serializes against writers via
// Table.writer.
func (c *Table) CoalesceUnderfilledLeaves(maxPairs int) (PrimaryCoalesceStats, error) {
	if c == nil {
		return PrimaryCoalesceStats{}, ErrClosed
	}
	if maxPairs <= 0 {
		maxPairs = PrimaryCoalescePairsPerFlush
	} else if maxPairs > primaryCoalesceMaxSweepLimit {
		maxPairs = primaryCoalesceMaxSweepLimit
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return PrimaryCoalesceStats{}, ErrClosed
	}
	return c.coalesceUnderfilledLocked(maxPairs, true)
}

// coalesceInlineAfterWriteLocked is the fast guarded hook invoked from
// structural batch topology completion. Pure insert workloads observe zero
// underfilled/empty leaves and return after one integer check with zero I/O,
// zero extra fsyncs, and zero allocations.
func (c *Table) coalesceInlineAfterWriteLocked() {
	if c == nil || c.closed || c.isColumnar() || c.primaryStructuralActive ||
		c.journalReplaying || c.deferTopologyRecycle || c.absorbOverlayOnStructural ||
		c.overlay().hasPending() || c.checkpointGroup.Load() != nil ||
		(c.primaryUnderfilledCount == 0 && c.primaryEmptyCount == 0) {
		return
	}
	_, _ = c.coalesceUnderfilledLocked(PrimaryCoalescePairsPerFlush, false)
}

// coalesceUnderfilledLocked runs up to maxPairs synchronous empty-leaf drops or
// adjacent underfilled-pair merges. The caller must hold c.writer.
func (c *Table) coalesceUnderfilledLocked(maxPairs int, flushPending bool) (PrimaryCoalesceStats, error) {
	var stats PrimaryCoalesceStats
	if c == nil || c.closed || c.isColumnar() || c.primaryStructuralActive ||
		c.checkpointGroup.Load() != nil || maxPairs <= 0 {
		return stats, nil
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return stats, nil
	}
	allowMerge := state.root.IndexCount == 0

	// Probe resident router first so clean tables return immediately with zero
	// pending flush and zero extra fsyncs.
	sc := primaryCoalesceScratchPool.Get()
	defer primaryCoalesceScratchPool.Put(sc)

	cand, found := c.findNextCoalesceCandidateLocked(0, allowMerge, sc)
	if !found {
		return stats, nil
	}
	if flushPending {
		if err := c.flushPendingForStructural(); err != nil {
			return stats, err
		}
		state = c.state.Load()
		if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
			return stats, nil
		}
	}

	prev := c.primaryStructuralActive
	c.primaryStructuralActive = true
	defer func() { c.primaryStructuralActive = prev }()

	maxAttempts := maxPairs * 4
	if maxAttempts < 16 {
		maxAttempts = 16
	}
	for ops, attempts := 0, 0; ops < maxPairs && attempts < maxAttempts; attempts++ {
		stats.Passes++
		state = c.state.Load()
		if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
			break
		}
		if ops > 0 || attempts > 0 || flushPending {
			cand, found = c.findNextCoalesceCandidateLocked(0, allowMerge, sc)
			if !found {
				break
			}
		}
		if cand.empty {
			if err := c.structuralRemoveEmptyPrimaryLeaf(cand.key); err != nil {
				stats.Skipped++
				sc.skipped = append(sc.skipped, cand.pairID)
				continue
			}
			stats.EmptyDrops++
			ops++
			sc.skipped = sc.skipped[:0]
			continue
		}

		merged, saved, err := c.mergeAdjacentLeafPairLocked(state, cand.key, sc)
		if err != nil {
			return stats, err
		}
		if !merged {
			stats.Skipped++
			sc.skipped = append(sc.skipped, cand.pairID)
			continue
		}
		stats.MergedPairs++
		stats.BytesSaved += saved
		ops++
		sc.skipped = sc.skipped[:0]
	}
	return stats, nil
}

type coalesceCandidate struct {
	empty  bool
	pairID uint64
	key    []byte
}

// primaryLeafIsCoalesceUnderfilled reports whether a non-empty compact primary
// leaf sits strictly below 35% payload utilization relative to either its own
// physical extent or CommonPrimaryLeafMaxExtentBytes (64 KiB).
func primaryLeafIsCoalesceUnderfilled(rows, payloadBytes, extentBytes int) bool {
	if rows <= 0 || extentBytes <= 0 || extentBytes > storeio.CommonPrimaryLeafMaxExtentBytes {
		return false
	}
	if uint64(payloadBytes)*PrimaryCoalesceFillDen < uint64(extentBytes)*PrimaryCoalesceFillNum {
		return true
	}
	return uint64(payloadBytes)*PrimaryCoalesceFillDen <
		uint64(storeio.CommonPrimaryLeafMaxExtentBytes)*PrimaryCoalesceFillNum
}

// findNextCoalesceCandidateLocked inspects the resident primary router without
// allocating to return an empty leaf immediately or the smallest-combined
// eligible adjacent pair (best-fit) so leaves coalesce evenly before pairing up
// toward the 64 KiB max extent.
func (c *Table) inspectCoalesceLeaf(
	router *storeio.ResidentPrimaryRouter,
	route storeio.ResidentPrimaryRoute,
) (rows, payload, extent int, ok bool) {
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return 0, 0, 0, false
	}
	stripe, admitted := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, route.Bucket,
	)
	if !admitted {
		lease.Release()
		return 0, 0, 0, false
	}
	rows = stripe.Len()
	payload = int(lease.Header().PayloadLength)
	extent = int(route.Ref.Length)
	lease.Release()
	return rows, payload, extent, true
}

func (c *Table) findNextCoalesceCandidateLocked(
	_ int,
	allowMerge bool,
	sc *primaryCoalesceScratch,
) (coalesceCandidate, bool) {
	router := c.primaryRouter.Load()
	if router == nil || router.Len() < 2 {
		return coalesceCandidate{}, false
	}
	total := router.Len()
	bestRank := -1
	bestCombined := math.MaxInt
	var bestPairID uint64
	for rank := 0; rank < total; rank++ {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			continue
		}
		rows, payload, extent, ok := c.inspectCoalesceLeaf(router, route)
		if !ok {
			continue
		}
		if rows == 0 {
			pid := coalescePairID(route.Bucket, route.Bucket)
			if slices.Contains(sc.skipped, pid) {
				continue
			}
			sc.keyBuf = c.appendCoalesceRouteKey(sc.keyBuf[:0], router, route)
			if len(sc.keyBuf) > 0 {
				return coalesceCandidate{empty: true, pairID: pid, key: sc.keyBuf}, true
			}
			continue
		}
		if allowMerge && (primaryLeafIsCoalesceUnderfilled(rows, payload, extent) ||
			extent < storeio.CommonPrimaryLeafMaxExtentBytes) {
			if combined, pid, ok := c.bestCoalesceableNeighborLocked(router, rank, total, route.Bucket, rows, payload, extent, sc.skipped); ok && combined < bestCombined {
				bestCombined = combined
				bestRank = rank
				bestPairID = pid
			}
		}
	}
	if bestRank < 0 {
		return coalesceCandidate{}, false
	}
	route, ok := router.RouteAtRank(bestRank)
	if !ok {
		return coalesceCandidate{}, false
	}
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return coalesceCandidate{}, false
	}
	defer lease.Release()
	stripe, admitted := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, route.Bucket,
	)
	if !admitted {
		return coalesceCandidate{}, false
	}
	key, ok := stripe.AppendKey(sc.keyBuf[:0], 0)
	if !ok || len(key) == 0 {
		return coalesceCandidate{}, false
	}
	sc.keyBuf = key
	return coalesceCandidate{empty: false, pairID: bestPairID, key: sc.keyBuf}, true
}

func (c *Table) appendCoalesceRouteKey(
	dst []byte,
	router *storeio.ResidentPrimaryRouter,
	route storeio.ResidentPrimaryRoute,
) []byte {
	if _, floor, ok := router.ResolveBucketFloor(route.Bucket); ok && len(floor) > 0 {
		return append(dst, floor...)
	}
	return append(dst, 0)
}

func (c *Table) bestCoalesceableNeighborLocked(
	router *storeio.ResidentPrimaryRouter,
	rank, total int,
	selfBucket storeio.BucketID,
	selfRows, selfPayload, selfExtent int,
	skipped []uint64,
) (int, uint64, bool) {
	bestCombined := math.MaxInt
	var bestPID uint64
	found := false
	for _, neighborRank := range [2]int{rank - 1, rank + 1} {
		if neighborRank < 0 || neighborRank >= total {
			continue
		}
		nr, ok := router.RouteAtRank(neighborRank)
		if !ok {
			continue
		}
		pid := coalescePairID(selfBucket, nr.Bucket)
		if slices.Contains(skipped, pid) {
			continue
		}
		nRows, nPayload, nExtent, ok := c.inspectCoalesceLeaf(router, nr)
		if !ok {
			continue
		}
		if coalescePairEligible(selfRows, selfPayload, selfExtent, nRows, nPayload, nExtent) {
			if sum := selfPayload + nPayload; sum < bestCombined {
				bestCombined = sum
				bestPID = pid
				found = true
			}
		}
	}
	return bestCombined, bestPID, found
}

// mergeAdjacentLeafPairLocked merges the underfilled compact leaf routed by
// keyBytes with its smaller adjacent sibling in the same tablet, reusing sc
// for zero per-merge slice allocations once warmed.
func (c *Table) mergeAdjacentLeafPairLocked(
	state *fileStoreState,
	keyBytes []byte,
	sc *primaryCoalesceScratch,
) (bool, uint64, error) {
	route, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return false, 0, nil
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(&path, state, keyBytes, route); err != nil {
		return false, 0, err
	}
	defer path.Release()

	current, err := c.enumeratePathTabletLeaves(&path)
	if err != nil {
		return false, 0, err
	}
	if len(current) < 2 {
		return false, 0, nil
	}
	sourceIndex := structuralIndexOfBucket(current, route.Bucket)
	if sourceIndex < 0 {
		return false, 0, storeio.ErrSegmentedTabletRouterCorrupt
	}

	var pairs [2][2]int
	pairCount := adjacentPairOrder(current, sourceIndex, &pairs)
	if pairCount == 0 {
		return false, 0, nil
	}
	var lastErr error
	for p := range pairCount {
		leftIdx, rightIdx := pairs[p][0], pairs[p][1]
		merged, saved, err := c.tryMergeAdjacentLeavesLocked(
			state, &path, current, leftIdx, rightIdx, sc,
		)
		if err != nil {
			lastErr = err
			break
		}
		if merged {
			return true, saved, nil
		}
	}
	return false, 0, lastErr
}

func (c *Table) tryMergeAdjacentLeavesLocked(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	current []structuralLeaf,
	leftIdx, rightIdx int,
	sc *primaryCoalesceScratch,
) (bool, uint64, error) {
	left := current[leftIdx]
	right := current[rightIdx]

	leftLease, err := c.cache.Acquire(left.ref)
	if err != nil {
		return false, 0, err
	}
	defer leftLease.Release()
	rightLease, err := c.cache.Acquire(right.ref)
	if err != nil {
		return false, 0, err
	}
	defer rightLease.Release()

	leftStripe, leftOK := storeio.AdmittedCachedCompactPrimaryStripe(
		leftLease.Header(), leftLease.Payload(), c.storeID, left.bucket,
	)
	rightStripe, rightOK := storeio.AdmittedCachedCompactPrimaryStripe(
		rightLease.Header(), rightLease.Payload(), c.storeID, right.bucket,
	)
	if !leftOK || !rightOK {
		return false, 0, nil
	}
	leftRowsCount := leftStripe.Len()
	rightRowsCount := rightStripe.Len()
	leftPayload := int(leftLease.Header().PayloadLength)
	rightPayload := int(rightLease.Header().PayloadLength)
	if !coalescePairEligible(
		leftRowsCount, leftPayload, int(left.ref.Length),
		rightRowsCount, rightPayload, int(right.ref.Length),
	) {
		return false, 0, nil
	}

	generation := state.root.Generation + 1
	var bytesSaved uint64
	commitErr := c.commitPrimaryStructural(
		state, path, structuralMerge,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			leftRows, renderErr := leftStripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
			if renderErr != nil {
				return nil, nil, nil, renderErr
			}
			sc.leftArena = sc.leftArena[:0]
			sc.mergedRows = sc.mergedRows[:0]
			for i := range leftRows {
				rec := leftRows[i]
				kStart := len(sc.leftArena)
				sc.leftArena = append(sc.leftArena, rec.Key...)
				rec.Key = sc.leftArena[kStart:len(sc.leftArena):len(sc.leftArena)]
				if !rec.Value.IsOverflow() {
					vStart := len(sc.leftArena)
					sc.leftArena = append(sc.leftArena, rec.Value.Inline...)
					rec.Value.Inline = sc.leftArena[vStart:len(sc.leftArena):len(sc.leftArena)]
				}
				sc.mergedRows = append(sc.mergedRows, rec)
			}
			rightRows, renderErr := rightStripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
			if renderErr != nil {
				return nil, nil, nil, renderErr
			}
			sc.mergedRows = append(sc.mergedRows, rightRows...)

			mergedRef, encErr := c.encodeStructuralLeaf(tx, generation, left.bucket, sc.mergedRows)
			if encErr != nil {
				if errors.Is(encErr, storeio.ErrCommonPrimaryLeafFull) {
					return nil, nil, nil, errPrimaryLeafMergeAborted
				}
				return nil, nil, nil, encErr
			}
			oldBytes := uint64(left.ref.Length) + uint64(right.ref.Length)
			if uint64(mergedRef.Length) > oldBytes+primaryCoalesceExtentSlackBytes {
				return nil, nil, nil, errPrimaryLeafMergeAborted
			}
			if uint64(mergedRef.Length) < oldBytes {
				bytesSaved = oldBytes - uint64(mergedRef.Length)
			}

			sc.finalLeaves = sc.finalLeaves[:0]
			for at := range current {
				if at == rightIdx {
					continue
				}
				ref := current[at].ref
				if at == leftIdx {
					ref = mergedRef
				}
				sc.finalLeaves = append(sc.finalLeaves, storeio.SegmentedTabletRouterLeaf{
					LocalID: current[at].localID,
					Fence:   current[at].fence,
					Ref:     ref,
					Zone:    current[at].zone,
				})
			}
			sc.retired[0] = left.ref
			sc.retired[1] = right.ref
			return sc.finalLeaves, sc.retired[:], nil, nil
		},
	)
	if errors.Is(commitErr, errPrimaryLeafMergeAborted) {
		return false, 0, nil
	}
	if commitErr != nil {
		return false, 0, commitErr
	}
	return true, bytesSaved, nil
}

// adjacentPairOrder returns candidate adjacent sibling pairs around sourceIndex
// ordered with the smaller neighbor first, so the caller can fall back to the
// other neighbor when the first is ineligible for coalescing.
func adjacentPairOrder(current []structuralLeaf, sourceIndex int, out *[2][2]int) int {
	hasLeft := sourceIndex > 0
	hasRight := sourceIndex+1 < len(current)
	if hasLeft && hasRight {
		if current[sourceIndex-1].ref.Length <= current[sourceIndex+1].ref.Length {
			out[0] = [2]int{sourceIndex - 1, sourceIndex}
			out[1] = [2]int{sourceIndex, sourceIndex + 1}
		} else {
			out[0] = [2]int{sourceIndex, sourceIndex + 1}
			out[1] = [2]int{sourceIndex - 1, sourceIndex}
		}
		return 2
	}
	if hasLeft {
		out[0] = [2]int{sourceIndex - 1, sourceIndex}
		return 1
	}
	if hasRight {
		out[0] = [2]int{sourceIndex, sourceIndex + 1}
		return 1
	}
	return 0
}
