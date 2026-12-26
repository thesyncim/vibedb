package durable

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// structuralRemoveEmptyPrimaryLeaf removes the routed leaf after its last row
// was deleted. Non-empty leaf compaction is handled by the unified fold/repack
// planner, which sees the canonical encoded size for the whole dirty leaf.
func (c *Table) structuralRemoveEmptyPrimaryLeaf(keyBytes []byte) error {
	empty, err := c.primaryLeafEmpty(keyBytes)
	if err != nil {
		return fmt.Errorf("inspect primary leaf: %w", err)
	}
	if !empty {
		return nil
	}
	if err := c.flushPendingForStructural(); err != nil {
		return fmt.Errorf("flush before empty-leaf reclaim: %w", err)
	}
	state := c.state.Load()
	if state == nil {
		return ErrClosed
	}
	route, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return err
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(
		&path, state, keyBytes, route,
	); err != nil {
		return fmt.Errorf("acquire empty-leaf path: %w", err)
	}
	defer path.Release()
	current, err := c.enumeratePathTabletLeaves(&path)
	if err != nil {
		return fmt.Errorf("enumerate empty-leaf tablet: %w", err)
	}
	sourceIndex := structuralIndexOfBucket(current, route.Bucket)
	if sourceIndex < 0 {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		path.leafLease.Header(), path.leafLease.Payload(), c.storeID, route.Bucket,
	)
	if !ok {
		return storeio.ErrCommonPrimaryLeafCorrupt
	}
	if stripe.Len() != 0 || len(current) <= 1 {
		return nil
	}
	if err := c.commitRemoveEmptyLeaf(
		state, &path, route, current, sourceIndex,
	); err != nil {
		return fmt.Errorf("remove empty primary leaf: %w", err)
	}
	c.removePrimaryEmptyLeaf()
	return nil
}

// primaryLeafEmpty checks the resident compact image plus its pending overlay
// without flushing. Most deletes leave a non-empty leaf and stop here.
func (c *Table) primaryLeafEmpty(keyBytes []byte) (bool, error) {
	logical, valid := c.writerLogicalView()
	if !valid {
		return false, storeio.ErrGenerationOrder
	}
	if logical.state == nil {
		return false, ErrClosed
	}
	state := logical.planningState()
	route, err := c.currentPrimaryResidentRoute(&state, keyBytes)
	if err != nil {
		return false, err
	}
	lease, err := c.primaryRouter.Load().AcquireLeaf(c.cache, route)
	if err != nil {
		return false, err
	}
	view, ok := lease.CompactPrimaryStripe(c.storeID, route.Bucket)
	if !ok {
		lease.Release()
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	sealedRows := view.Len()
	lease.Release()
	_, rowDelta := c.overlay().pendingBucketDeltas(route.Bucket)
	live := sealedRows + rowDelta
	if live < 0 {
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return live == 0, nil
}

// commitRemoveEmptyLeaf drops an empty leaf from the tablet, moving no rows and
// freeing its local ID. The new leftmost leaf inherits the empty tablet floor.
func (c *Table) commitRemoveEmptyLeaf(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	resident storeio.ResidentPrimaryRoute,
	current []structuralLeaf,
	sourceIndex int,
) error {
	return c.commitPrimaryStructural(
		state, path, structuralEmptyReclaim,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			// The emptied bucket vanishes; drop its (already empty) postings.
			c.structuralRepairPostingsHook(
				[]storeio.BucketID{current[sourceIndex].bucket},
			)
			if path.anchor.Count() > 1 {
				return nil, []storeio.PageRef{current[sourceIndex].ref},
					&primaryLocalizedLeafSplit{
						remove: true, resident: resident, route: path.leafRoute,
					}, nil
			}
			final := make(
				[]storeio.SegmentedTabletRouterLeaf, 0, len(current)-1,
			)
			for i := range current {
				if i == sourceIndex {
					continue
				}
				fence := current[i].fence
				if len(final) == 0 {
					fence = nil
				}
				final = append(final, storeio.SegmentedTabletRouterLeaf{
					LocalID: current[i].localID, Fence: fence,
					Ref: current[i].ref, Zone: current[i].zone,
				})
			}
			return final, []storeio.PageRef{current[sourceIndex].ref}, nil, nil
		},
	)
}

// primaryLeafIsUnderfilled reports whether a non-empty compact leaf that just
// shrank from deletes is below 37.5% payload utilization in the smallest (4 KiB)
// extent class, so two adjacent underfilled leaves combine into one <=75%-full
// 4 KiB leaf and strictly save physical space.
func primaryLeafIsUnderfilled(rows, payloadBytes, extentBytes int) bool {
	if rows <= 0 || extentBytes <= 0 || extentBytes > primaryLeafMergeMaxExtent {
		return false
	}
	return payloadBytes*8 <= extentBytes*3
}

// reclaimEmptyPrimaryLeavesLocked removes up to
// primaryLeafEmptyReclaimBudgetPerFold leaves that became empty during the
// preceding batch or overlay fold. Best-effort: a skipped or failed removal
// leaves the already-durable fold intact.
func (c *Table) reclaimEmptyPrimaryLeavesLocked() {
	count := c.primaryEmptyCount
	c.primaryEmptyCount = 0
	if count == 0 || c.closed || c.isColumnar() {
		return
	}
	prev := c.primaryStructuralActive
	c.primaryStructuralActive = true
	defer func() { c.primaryStructuralActive = prev }()
	for i := 0; i < count; i++ {
		key := c.primaryEmptyKeys[i]
		if len(key) == 0 {
			continue
		}
		_ = c.structuralRemoveEmptyPrimaryLeaf(key)
	}
}

func (c *Table) recordUnderfilledPrimaryLeafLocked(key []byte) {
	if len(key) == 0 || c.primaryUnderfilledCount >= primaryLeafMergeBudgetPerFold {
		return
	}
	slot := c.primaryUnderfilledCount
	c.primaryUnderfilledKeys[slot] = append(c.primaryUnderfilledKeys[slot][:0], key...)
	c.primaryUnderfilledCount++
}

// mergeUnderfilledPrimaryLeavesLocked performs at most
// primaryLeafMergeBudgetPerFold opportunistic inline sibling merges for leaves
// that just shrank below the underfill threshold during the preceding fold.
// Errors are best-effort: a skipped or failed merge leaves the already-durable
// fold intact.
func (c *Table) mergeUnderfilledPrimaryLeavesLocked() {
	count := c.primaryUnderfilledCount
	c.primaryUnderfilledCount = 0
	if count == 0 || c.closed || c.isColumnar() {
		return
	}
	if state := c.state.Load(); state != nil && state.root.IndexCount != 0 {
		// On indexed tables, every structural leaf merge re-encodes
		// and fsyncs all secondary exact indexes. Compact leaves already
		// shrink their physical extent class dynamically on rewrite, so
		// skip non-empty sibling merges here to avoid multi-index rebuild
		// stalls during delete churn.
		return
	}
	prev := c.primaryStructuralActive
	c.primaryStructuralActive = true
	defer func() { c.primaryStructuralActive = prev }()
	for i := 0; i < count; i++ {
		key := c.primaryUnderfilledKeys[i]
		if len(key) == 0 {
			continue
		}
		_, _ = c.structuralMergeUnderfilledPrimaryLeaf(key)
	}
}

// structuralMergeUnderfilledPrimaryLeaf merges the underfilled leaf routed by
// keyBytes with its smaller adjacent sibling in the same tablet when the
// combined rows fit cleanly into one leaf with strictly smaller physical extent
// than the two separate leaves. The caller holds writer and has already
// materialized and flushed the overlay.
func (c *Table) structuralMergeUnderfilledPrimaryLeaf(
	keyBytes []byte,
) (bool, error) {
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, ErrClosed
	}
	route, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return false, err
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(
		&path, state, keyBytes, route,
	); err != nil {
		return false, err
	}
	defer path.Release()
	current, err := c.enumeratePathTabletLeaves(&path)
	if err != nil {
		return false, err
	}
	if len(current) < 2 {
		return false, nil
	}
	sourceIndex := structuralIndexOfBucket(current, route.Bucket)
	if sourceIndex < 0 {
		return false, storeio.ErrSegmentedTabletRouterCorrupt
	}

	// Pick the smaller adjacent sibling in the same tablet.
	leftIdx, rightIdx := -1, -1
	if sourceIndex > 0 && sourceIndex+1 < len(current) {
		if current[sourceIndex-1].ref.Length <= current[sourceIndex+1].ref.Length {
			leftIdx, rightIdx = sourceIndex-1, sourceIndex
		} else {
			leftIdx, rightIdx = sourceIndex, sourceIndex+1
		}
	} else if sourceIndex > 0 {
		leftIdx, rightIdx = sourceIndex-1, sourceIndex
	} else {
		leftIdx, rightIdx = sourceIndex, sourceIndex+1
	}

	left := current[leftIdx]
	right := current[rightIdx]
	leftLease, err := c.cache.Acquire(left.ref)
	if err != nil {
		return false, err
	}
	defer leftLease.Release()
	rightLease, err := c.cache.Acquire(right.ref)
	if err != nil {
		return false, err
	}
	defer rightLease.Release()

	leftStripe, leftOK := leftLease.CompactPrimaryStripe(c.storeID, left.bucket)
	rightStripe, rightOK := rightLease.CompactPrimaryStripe(c.storeID, right.bucket)
	if !leftOK || !rightOK {
		return false, nil
	}
	leftRowsCount := leftStripe.Len()
	rightRowsCount := rightStripe.Len()
	if leftRowsCount == 0 || rightRowsCount == 0 ||
		leftRowsCount+rightRowsCount > storeio.CommonPrimaryLeafWideSlots {
		return false, nil
	}
	leftPayload := int(leftLease.Header().PayloadLength)
	rightPayload := int(rightLease.Header().PayloadLength)
	if !primaryLeafIsUnderfilled(leftRowsCount, leftPayload, int(left.ref.Length)) &&
		!primaryLeafIsUnderfilled(rightRowsCount, rightPayload, int(right.ref.Length)) {
		return false, nil
	}
	// Combined payload must stay comfortably below the max leaf extent (< 75%)
	// so we never merge two leaves only to trigger an immediate split.
	if leftPayload+rightPayload > (storeio.CommonPrimaryLeafMaxExtentBytes*3)/4 {
		return false, nil
	}

	generation := state.root.Generation + 1
	commitErr := c.commitPrimaryStructural(
		state, &path, structuralMerge,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			if c.primaryExactActive() {
				if err := c.captureStructuralOldLocked(
					left.bucket, leftLease.Page(),
					storeio.CommonPrimaryLeafBounds{
						FileEnd:           tx.FileEnd(),
						NextLogicalID:     tx.NextLogicalID(),
						AllocationQuantum: uint32(c.options.PageSize),
					},
				); err != nil {
					return nil, nil, nil, err
				}
				c.structuralExactOldReady = true
				c.structuralRepairPostingsHook([]storeio.BucketID{right.bucket})
			}

			leftRows, renderErr := leftStripe.RenderRecordsWithScratch(
				c.primaryLeafMutationScratch,
			)
			if renderErr != nil {
				return nil, nil, nil, renderErr
			}
			// Copy leftRows' keys and inline values out of c.primaryLeafMutationScratch
			// before reusing the scratch to render rightStripe.
			leftBytes := 0
			for i := range leftRows {
				leftBytes += len(leftRows[i].Key)
				if !leftRows[i].Value.IsOverflow() {
					leftBytes += len(leftRows[i].Value.Inline)
				}
			}
			var leftStack [4096]byte
			leftArena := leftStack[:0]
			if leftBytes > len(leftStack) {
				leftArena = make([]byte, 0, leftBytes)
			}
			mergedRows := c.structuralRows[:0]
			if cap(mergedRows) < leftRowsCount+rightRowsCount {
				mergedRows = make(
					[]storeio.CommonPrimaryLeafRecord, 0, leftRowsCount+rightRowsCount,
				)
			}
			defer func() {
				clear(mergedRows)
				c.structuralRows = mergedRows[:0]
			}()
			for i := range leftRows {
				rec := leftRows[i]
				kStart := len(leftArena)
				leftArena = append(leftArena, rec.Key...)
				rec.Key = leftArena[kStart:len(leftArena):len(leftArena)]
				if !rec.Value.IsOverflow() {
					vStart := len(leftArena)
					leftArena = append(leftArena, rec.Value.Inline...)
					rec.Value.Inline = leftArena[vStart:len(leftArena):len(leftArena)]
				}
				mergedRows = append(mergedRows, rec)
			}
			rightRows, renderErr := rightStripe.RenderRecordsWithScratch(
				c.primaryLeafMutationScratch,
			)
			if renderErr != nil {
				return nil, nil, nil, renderErr
			}
			mergedRows = append(mergedRows, rightRows...)

			mergedRef, encErr := c.encodeStructuralLeaf(
				tx, generation, left.bucket, mergedRows,
			)
			if encErr != nil {
				if errors.Is(encErr, storeio.ErrCommonPrimaryLeafFull) {
					return nil, nil, nil, errPrimaryLeafMergeAborted
				}
				return nil, nil, nil, encErr
			}
			// Only commit the merge when it strictly saves physical extent bytes.
			if uint64(mergedRef.Length) >= uint64(left.ref.Length)+uint64(right.ref.Length) {
				return nil, nil, nil, errPrimaryLeafMergeAborted
			}

			final := make(
				[]storeio.SegmentedTabletRouterLeaf, 0, len(current)-1,
			)
			for at := range current {
				if at == rightIdx {
					continue
				}
				ref := current[at].ref
				if at == leftIdx {
					ref = mergedRef
				}
				final = append(final, storeio.SegmentedTabletRouterLeaf{
					LocalID: current[at].localID, Fence: current[at].fence,
					Ref: ref, Zone: current[at].zone,
				})
			}
			return final, []storeio.PageRef{left.ref, right.ref}, nil, nil
		},
	)
	if errors.Is(commitErr, errPrimaryLeafMergeAborted) {
		return false, nil
	}
	if commitErr != nil {
		return false, commitErr
	}
	return true, nil
}
