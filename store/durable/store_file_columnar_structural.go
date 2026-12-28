package durable

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// structuralTxExceedsBudget reports whether staging stagedLeaves new leaves and
// retiring retiredLeaves old leaves with anchorPages router anchors would
// exceed the bounded WriteTransaction page or retired-extent allowance.
func (c *Table) structuralTxExceedsBudget(stagedLeaves, retiredLeaves, anchorPages int) bool {
	metadataPages := anchorPages + 2 + 12 +
		c.freeFoldLimit + storeio.FreeLogMaxIndexPages + storeio.FreeLogMaxDeltaPages
	return metadataPages > c.options.maxTransactionPages ||
		stagedLeaves > c.options.maxTransactionPages-metadataPages ||
		metadataPages > c.options.MaxRetiredExtents ||
		retiredLeaves > c.options.MaxRetiredExtents-metadataPages
}

// structuralSplitColumnarMacroTablet splits a saturated "VCSB" columnar tablet
// into two tablets, relocating up to half of its trailing leaves (bounded by
// the table's WriteTransaction page and retired-extent budgets) via
// zero-decode raw page re-stamping + CRC32C resealing and publishing both
// tablet roots atomically through one catalog/state-root generation.
func (c *Table) structuralSplitColumnarMacroTablet(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	current []structuralLeaf,
) error {
	if state == nil || path == nil || len(current) < 2 ||
		c.primaryNextTabletID >= storeio.TabletLocalIdentityTabletCount {
		c.primaryMacroSplitRequired.Add(1)
		return ErrPrimaryMacroSplitRequired
	}
	newTabletID := c.primaryNextTabletID
	// Reserve transaction pages and retirement slots for both routers
	// (2*(SegmentedTabletRouterMaxPages+2)), catalog path, state root, and
	// free-log maintenance so macro-splits never fail with ErrTooManyPages even
	// on 4096-leaf tablets or tight BufferCount/ResidentBytes configurations.
	macroMetadataPages := 2*(storeio.SegmentedTabletRouterMaxPages+2) + 12 +
		c.freeFoldLimit + storeio.FreeLogMaxIndexPages + storeio.FreeLogMaxDeltaPages
	maxSpill := min(
		c.options.maxTransactionPages-macroMetadataPages,
		c.options.MaxRetiredExtents-macroMetadataPages,
	)
	if maxSpill < 2 && len(current) >= 3 {
		maxSpill = 2
	}
	if maxSpill < 1 {
		maxSpill = 1
	}
	spillCount := min(len(current)/2, maxSpill)
	if spillCount < 1 {
		spillCount = 1
	}
	moveAt := len(current) - spillCount
	floor := bytes.Clone(current[moveAt].fence)
	if len(floor) == 0 {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}
	return c.commitPrimaryStructural(
		state, path, structuralMacroSplit,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			left := make([]storeio.SegmentedTabletRouterLeaf, 0, moveAt)
			for at := 0; at < moveAt; at++ {
				left = append(left, storeio.SegmentedTabletRouterLeaf{
					LocalID: current[at].localID,
					Fence:   current[at].fence,
					Ref:     current[at].ref,
					Zone:    current[at].zone,
				})
			}
			spillCount := len(current) - moveAt
			right := make([]storeio.SegmentedTabletRouterLeaf, 0, spillCount)
			retired := make([]storeio.PageRef, 0, spillCount)
			for rank := 0; rank < spillCount; rank++ {
				source := current[moveAt+rank]
				lease, err := c.cache.Acquire(source.ref)
				if err != nil {
					return nil, nil, nil, err
				}
				srcPage := lease.Page()
				if _, _, admitErr := admitColumnarPrimaryLeaf(lease.Header(), lease.Payload(), c.storeID, source.bucket); admitErr != nil {
					lease.Release()
					return nil, nil, nil, admitErr
				}
				if storeio.PrimaryLeafClass(srcPage) != storeio.CommonPrimaryLeafColumnar {
					lease.Release()
					return nil, nil, nil, storeio.ErrCommonPrimaryLeafCorrupt
				}
				bucketU, bucketOK := storeio.MakeTabletLocalIdentityBucket(
					newTabletID, uint32(rank),
				)
				if !bucketOK {
					lease.Release()
					return nil, nil, nil, ErrPrimaryMacroSplitRequired
				}
				newBucket := storeio.BucketID(bucketU)
				logicalID, logicalOK := storeio.CommonPrimaryLeafLogicalID(newBucket)
				if !logicalOK {
					lease.Release()
					return nil, nil, nil, storeio.ErrCommonPrimaryLeafCorrupt
				}
				txPage, allocErr := tx.Allocate(
					storeio.PagePrimaryLeaf, uint32(len(srcPage)), logicalID,
				)
				if allocErr != nil {
					lease.Release()
					return nil, nil, nil, allocErr
				}
				restampErr := storeio.RestampColumnarPrimaryLeafPage(
					txPage.Bytes(), srcPage, generation, newBucket,
				)
				lease.Release()
				if restampErr != nil {
					return nil, nil, nil, restampErr
				}
				if err := txPage.Stage(); err != nil {
					return nil, nil, nil, err
				}
				var leafFloor []byte
				if rank != 0 {
					leafFloor = source.fence
				}
				right = append(right, storeio.SegmentedTabletRouterLeaf{
					LocalID: uint16(rank),
					Fence:   leafFloor,
					Ref:     txPage.Ref(),
					Zone:    source.zone,
				})
				retired = append(retired, source.ref)
			}
			return left, retired, &primaryLocalizedLeafSplit{
				macro: &primaryMacroTabletSplit{
					tabletID: newTabletID,
					floor:    floor,
					leaves:   right,
				},
			}, nil
		},
	)
}

func columnarSchemasMatch(a, b *columnbatch.Batch) bool {
	if len(a.Cols) != len(b.Cols) {
		return false
	}
	for i := range a.Cols {
		if a.Cols[i].Type != b.Cols[i].Type || a.Cols[i].Scale != b.Cols[i].Scale {
			return false
		}
	}
	return true
}

// DeleteColumnarKeys removes the specified keys from a "VCSB" columnar
// table via COW leaf rewrites, retiring emptied leaves into the free log,
// updating DocumentCount, and triggering inline 25% tailReclaim when eligible.
// Returns the number of keys actually deleted.
func (c *Table) DeleteColumnarKeys(keys [][]byte) (int, error) {
	if c == nil {
		return 0, ErrClosed
	}
	if len(keys) == 0 {
		return 0, nil
	}
	sortedKeys, _, sortScratch := sortDedupeColumnarKeysPooled(keys)
	if sortScratch != nil {
		defer columnarSortScratchPool.Put(sortScratch)
	}

	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return 0, ErrClosed
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return 0, err
	}
	if err := c.flushPendingForStructural(); err != nil {
		return 0, err
	}

	totalDeleted := 0
	idx := 0
	chunkLimit := len(sortedKeys)
	for idx < len(sortedKeys) {
		state := c.state.Load()
		if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
			return totalDeleted, storeio.ErrGlobalTabletCatalogCorrupt
		}
		router := c.primaryRouter.Load()
		if router == nil {
			return totalDeleted, storeio.ErrSegmentedTabletRouterCorrupt
		}
		firstKey := sortedKeys[idx]
		route, ok := router.Route(firstKey)
		if !ok {
			return totalDeleted, storeio.ErrSegmentedTabletRouterCorrupt
		}
		var path filePrimaryMutationPath
		if err := c.acquirePrimaryRoutingPath(&path, state, firstKey, route); err != nil {
			return totalDeleted, err
		}
		tabletID := path.tabletID()

		endIdx := idx + 1
		for endIdx < len(sortedKeys) {
			r, rOK := router.Route(sortedKeys[endIdx])
			if !rOK {
				path.Release()
				return totalDeleted, storeio.ErrSegmentedTabletRouterCorrupt
			}
			tid, _, okSplit := storeio.SplitTabletLocalIdentityBucket(uint32(r.Bucket))
			if !okSplit || tid != tabletID {
				break
			}
			endIdx++
		}
		subEnd := min(endIdx, idx+chunkLimit)

		deleted, err := c.deleteColumnarTabletLocked(state, &path, sortedKeys[idx:subEnd])
		if errors.Is(err, storeio.ErrTooManyPages) {
			path.Release()
			if subEnd-idx > 1 {
				chunkLimit = (subEnd - idx) / 2
				continue
			}
			return totalDeleted, err
		}
		if errors.Is(err, ErrPrimaryMacroSplitRequired) ||
			errors.Is(err, storeio.ErrSegmentedTabletRouterNoSpace) {
			current, enumErr := c.enumeratePathTabletLeaves(&path)
			if enumErr != nil {
				path.Release()
				return totalDeleted, enumErr
			}
			if len(current) >= 2 {
				splitErr := c.structuralSplitColumnarMacroTablet(state, &path, current)
				path.Release()
				if splitErr != nil {
					return totalDeleted, splitErr
				}
				continue
			}
			path.Release()
			if subEnd-idx > 1 {
				chunkLimit = (subEnd - idx) / 2
				continue
			}
			return totalDeleted, err
		}
		path.Release()
		if err != nil {
			return totalDeleted, err
		}
		totalDeleted += deleted
		idx = subEnd
		if chunkLimit < len(sortedKeys) {
			chunkLimit = min(len(sortedKeys), max(chunkLimit*2, 1))
		}
	}

	if totalDeleted > 0 {
		c.reclaimTrailingSpaceLocked()
	}
	return totalDeleted, nil
}

func (c *Table) deleteColumnarTabletLocked(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	delKeys [][]byte,
) (int, error) {
	w := acquireColumnarRewrite()
	defer w.release()
	current, err := c.enumerateRewriteLeaves(path, &w.router)
	if err != nil {
		return 0, err
	}
	if len(current) == 0 {
		return 0, storeio.ErrSegmentedTabletRouterCorrupt
	}
	tabletID := path.tabletID()
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return 0, storeio.ErrGenerationOrder
	}

	usedLocal := initColumnarUsedLocal(current)
	allocLocalID := func() (uint16, storeio.BucketID, error) {
		return allocColumnarLocalID(tabletID, &usedLocal)
	}

	ranges := partitionColumnarKeysByFenceInto(w.rangesFor(len(current)), current, delKeys)

	existingBatch, keptBatch, splitBatch := &w.batches[0], &w.batches[1], &w.batches[2]

	var (
		totalDeleted  int
		retiredLeaves = w.retired[:0]
		newLeaves     = w.leaves[:0]
		stagedImages  = w.stagedLeaves[:0]
	)

	for lIdx, leaf := range current {
		r := ranges[lIdx]
		if r.start == r.end {
			newLeaves = append(newLeaves, storeio.SegmentedTabletRouterLeaf{
				LocalID: leaf.localID,
				Fence:   leaf.fence,
				Ref:     leaf.ref,
			})
			continue
		}

		lease, err := c.cache.Acquire(leaf.ref)
		if err != nil {
			return 0, err
		}
		view, empty, admitErr := admitColumnarPrimaryLeaf(lease.Header(), lease.Payload(), c.storeID, leaf.bucket)
		if admitErr != nil {
			lease.Release()
			return 0, admitErr
		}
		if empty {
			lease.Release()
			newLeaves = append(newLeaves, storeio.SegmentedTabletRouterLeaf{
				LocalID: leaf.localID,
				Fence:   leaf.fence,
				Ref:     leaf.ref,
			})
			continue
		}

		// Quick check: do any of delKeys[r.start:r.end] actually exist in this leaf?
		anyFound := false
		for d := r.start; d < r.end; d++ {
			if _, found := view.FindKey(delKeys[d]); found {
				anyFound = true
				break
			}
		}
		if !anyFound {
			lease.Release()
			newLeaves = append(newLeaves, storeio.SegmentedTabletRouterLeaf{
				LocalID: leaf.localID,
				Fence:   leaf.fence,
				Ref:     leaf.ref,
			})
			continue
		}

		if !w.decode(&view) {
			lease.Release()
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if err := view.DecodeInto(existingBatch); err != nil {
			lease.Release()
			return 0, err
		}
		lease.Release()

		// Filter out deleted keys.
		keptKeys := w.outputKeys(len(w.decoded))
		keptBatch.ResetSchemaFrom(existingBatch)
		d := r.start
		leafDeleted := 0
		for row := range w.decoded {
			for d < r.end && bytes.Compare(delKeys[d], w.decoded[row]) < 0 {
				d++
			}
			if d < r.end && bytes.Equal(delKeys[d], w.decoded[row]) {
				leafDeleted++
				d++
				continue
			}
			keptKeys = append(keptKeys, w.decoded[row])
			if err := keptBatch.AppendRowFrom(existingBatch, row); err != nil {
				return 0, err
			}
		}
		totalDeleted += leafDeleted
		retiredLeaves = append(retiredLeaves, leaf.ref)

		if len(keptKeys) == 0 {
			// Omit empty leaf (reclaimed); we ensure >= 1 leaf below.
			continue
		}

		encoded, err := encodeColumnarLeavesFitting(
			keptKeys, keptBatch, splitBatch,
			c.storeID, generation,
			leaf.bucket, leaf.localID, leaf.fence,
			allocLocalID, w,
		)
		if err != nil {
			return 0, err
		}
		for _, enc := range encoded {
			enc.position = len(newLeaves)
			stagedImages = append(stagedImages, enc)
			newLeaves = append(newLeaves, storeio.SegmentedTabletRouterLeaf{
				LocalID: enc.localID,
				Fence:   enc.fence,
			})
		}
	}

	if totalDeleted == 0 {
		return 0, nil
	}

	// Ensure the tablet retains at least one leaf (with empty floor fence).
	if len(newLeaves) == 0 {
		emptyBatch := columnbatch.GetBatch()
		defer columnbatch.PutBatch(emptyBatch)
		encPage, err := storeio.EncodeBestColumnarPrimaryLeaf(
			w.page[:],
			storeio.CommonPrimaryLeafHeader{
				StoreID:    c.storeID,
				Generation: generation,
				Bucket:     current[0].bucket,
			},
			nil, emptyBatch, &w.builder,
		)
		if err != nil {
			return 0, err
		}
		img := w.stage(encPage)
		stagedImages = append(stagedImages, columnarEncodedLeaf{
			bucket:  current[0].bucket,
			localID: current[0].localID,
			fence:   nil,
			image:   img,
		})
		newLeaves = append(newLeaves, storeio.SegmentedTabletRouterLeaf{
			LocalID: current[0].localID,
			Fence:   nil,
		})
	} else {
		// Leaf 0 MUST always have the empty floor fence.
		newLeaves[0].Fence = nil
	}

	layout, planErr := storeio.PlanTabletLayout(newLeaves)
	pageCount := layout.PageCount()
	if planErr != nil {
		return 0, planErr
	}
	if pageCount == 0 || pageCount > storeio.SegmentedTabletRouterMaxPages {
		return 0, ErrPrimaryMacroSplitRequired
	}
	if c.structuralTxExceedsBudget(len(stagedImages), len(retiredLeaves), pageCount) {
		return 0, storeio.ErrTooManyPages
	}

	plan := columnarStage{layout: layout, current: current, leaves: newLeaves, retired: retiredLeaves, images: stagedImages}
	err = c.commitPrimaryStructuralWithCountDelta(
		state, path, structuralEmptyReclaim, -int64(totalDeleted), w.page[:],
		&plan, nil, plan.stage,
	)
	if err != nil {
		return 0, err
	}
	return totalDeleted, nil
}
