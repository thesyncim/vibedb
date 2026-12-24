package durable

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// canMergePrimaryBatchColumns reports whether a leaf's changes can be merged
// into its stored columns. Exact indexes and tail lineages need the old rows.
func (c *Table) canMergePrimaryBatchColumns(
	state *fileStoreState, leaf *primaryBatchLeaf, stripe *storeio.CompactPrimaryStripeView,
) bool {
	return !primarySlotGeometryMaintained(state.root) && !c.primaryExactActive() &&
		c.primaryTailSplit == nil && !c.canSplitIndexedOverlay() &&
		(c.absorbOverlayOnCOW || !c.primaryUnifiedOverlay.pendingBucket(leaf.resident.Bucket)) &&
		storeio.CanMergeCompactPrimaryStripe(stripe, c.primaryUnifiedBuilder)
}

// mergePrimaryBatchColumns builds one leaf's new page from its stored
// columns, its waiting overlay rows and the batch's changes, without rendering
// a row. A key in both takes the batch's change. If the result doesn't fit one
// leaf, it returns the key to split at with errBatchLeafFull.
func (c *Table) mergePrimaryBatchColumns(
	baseGen uint64, leaf *primaryBatchLeaf, stripe *storeio.CompactPrimaryStripeView,
	bounds storeio.CommonPrimaryLeafBounds, maintainSlots bool,
) (splitKey []byte, err error) {
	leaf.columnMerged, c.structuralRows = true, c.structuralRows[:0]
	c.batchPrimaryChanges = c.batchPrimaryChanges[:0]
	c.batchPrimaryReplacements = c.batchPrimaryReplacements[:0]
	c.batchWaitingChanges = c.batchWaitingChanges[:0]
	overlay := c.primaryUnifiedOverlay
	if overlay.pendingBucket(leaf.resident.Bucket) {
		if c.batchWaitingChanges, err = overlay.appendBucketChanges(
			c.batchWaitingChanges, leaf.resident.Bucket, baseGen,
		); err != nil {
			return nil, err
		}
	}
	waiting := c.batchWaitingChanges
	absorbs := len(waiting) != 0
	_, waitingRows := overlay.pendingBucketDeltas(leaf.resident.Bucket)
	leaf.applied, leaf.docDelta, leaf.initialLen = 0, 0, stripe.Len()+waitingRows
	for at := leaf.mutationAt; at < leaf.mutationEnd; at++ {
		mutation := &c.batchPrimaryMutations[at]
		for len(waiting) != 0 && bytes.Compare(waiting[0].Key, mutation.key) < 0 {
			c.batchPrimaryChanges = append(c.batchPrimaryChanges, waiting[0])
			waiting = waiting[1:]
		}
		rank, stored := stripe.FindKey(mutation.key)
		found := stored
		if len(waiting) != 0 && bytes.Equal(waiting[0].Key, mutation.key) {
			if found = !waiting[0].Remove; !found && mutation.remove {
				// The row is already deleted, but its leaf still holds it.
				c.batchPrimaryChanges = append(c.batchPrimaryChanges, waiting[0])
			}
			waiting = waiting[1:]
		}
		if !found && mutation.remove {
			continue
		}
		mutation.found = found
		if stored {
			mutation.oldSlot, _ = stripe.PostingSlot(rank)
			if ref, overflow := stripe.OverflowRef(rank); overflow {
				if err := c.retirePrimaryBatchOverflow(ref, bounds); err != nil {
					return nil, err
				}
			} else if !mutation.remove && !mutation.stored.IsOverflow() {
				c.batchPrimaryReplacements = append(
					c.batchPrimaryReplacements,
					storeio.CommonPrimaryUnifiedReplacement{
						Key: mutation.key, Value: mutation.value, Slot: mutation.oldSlot,
					},
				)
			}
		}
		leaf.applied++
		if !found {
			leaf.docDelta++
		} else if mutation.remove {
			leaf.docDelta--
		}
		c.batchPrimaryChanges = append(c.batchPrimaryChanges, storeio.CompactPrimaryChange{
			Key: mutation.key, Value: mutation.stored, Remove: mutation.remove,
		})
	}
	c.batchPrimaryChanges = append(c.batchPrimaryChanges, waiting...)
	if leaf.applied == 0 && !absorbs {
		leaf.skip = true
		return nil, nil
	}
	leaf.finalLen = leaf.initialLen + leaf.docDelta
	leaf.frameGen = baseGen + 1
	// Patch only modified fixed-width bit-slots in place when every change is a
	// pure same-shape update that fits existing column bit widths (including
	// absorbed waiting rows and >1/8 leaf update ratios).
	if leaf.docDelta == 0 && len(c.batchPrimaryChanges) != 0 {
		image, rows, patched, err := storeio.TryPatchCompactLeafInPlace(
			c.primaryLeafScratch,
			storeio.CommonPrimaryLeafHeader{
				StoreID: c.storeID, Generation: leaf.frameGen, Bucket: leaf.resident.Bucket,
			},
			stripe, c.batchPrimaryChanges, c.primaryUnifiedBuilder,
		)
		c.primaryCompactColumnPatchAttempts.Add(1)
		if err != nil {
			return nil, err
		}
		if patched && rows == leaf.finalLen {
			c.primaryCompactColumnPatches.Add(1)
			c.keepPrimaryBatchLeafImage(leaf, stripe, image, nil)
			return nil, nil
		}
	}
	// A few updates that each change one value rewrite only those columns.
	if !absorbs && len(c.batchPrimaryReplacements) == leaf.applied && leaf.applied <= stripe.Len()/8 {
		image, patched, err := stripe.PatchCompactPrimaryStripeReplacements(
			c.primaryLeafScratch, leaf.frameGen, c.batchPrimaryReplacements, c.primaryUnifiedBuilder,
		)
		c.primaryCompactColumnPatchAttempts.Add(1)
		if err != nil {
			return nil, err
		}
		if patched {
			c.primaryCompactColumnPatches.Add(1)
			c.keepPrimaryBatchLeafImage(leaf, stripe, image, nil)
			return nil, nil
		}
	}
	maxRows := storeio.CompactPrimaryStripeMaxRows
	if maintainSlots {
		maxRows = storeio.CommonPrimaryLeafWideSlots
	}
	image, rows, err := storeio.MergeCompactPrimaryStripe(
		c.primaryLeafScratch,
		storeio.CommonPrimaryLeafHeader{
			StoreID: c.storeID, Generation: leaf.frameGen, Bucket: leaf.resident.Bucket,
		},
		stripe, c.batchPrimaryChanges, maxRows, c.primaryUnifiedBuilder,
	)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		c.primaryLeafSplitRequired.Add(1)
		c.batchPrimarySplitKey = append(
			c.batchPrimarySplitKey[:0], c.primaryUnifiedBuilder.MergedKey(leaf.finalLen/2)...,
		)
		return c.batchPrimarySplitKey, errBatchLeafFull
	}
	if err != nil {
		return nil, err
	}
	if rows != leaf.finalLen {
		return nil, storeio.ErrCommonPrimaryLeafCorrupt
	}
	c.keepPrimaryBatchLeafImage(leaf, stripe, image, c.primaryUnifiedBuilder.MergedKey(0))
	return nil, nil
}

// foldPrimaryColumns builds a checkpoint's image of one leaf from its stored
// columns and its waiting overlay rows. It reports false when the leaf needs
// its rows: for an exact index, for overflow chains that this checkpoint makes
// durable, or when the result doesn't fit.
func (c *Table) foldPrimaryColumns(
	base, visible *fileStoreState, source storeio.PageRef, page []byte,
	stripe *storeio.CompactPrimaryStripeView, bucket storeio.BucketID, generation uint64,
) (image []byte, rows int, firstKey []byte, ok bool, err error) {
	if stripe.HasOverflowRows() && source.Offset >= base.fileEnd ||
		!storeio.CanMergeCompactPrimaryStripe(stripe, c.primaryUnifiedBuilder) {
		return nil, 0, nil, false, nil
	}
	preserveSlots := primarySlotGeometryMaintained(visible.root) || c.primaryExactActive()
	header := stripe.Header()
	c.batchPrimaryChanges = c.batchPrimaryChanges[:0]
	var slotMatches bool
	if c.primaryUnifiedOverlay.pendingBucket(bucket) {
		if preserveSlots {
			c.batchPrimaryChanges, c.batchPrimaryReplacements, slotMatches, err =
				c.primaryUnifiedOverlay.appendBucketSlotPreservingChanges(
					c.batchPrimaryChanges, c.batchPrimaryReplacements[:0], stripe, bucket, generation,
				)
			if err != nil {
				return nil, 0, nil, false, err
			}
			if !slotMatches {
				return nil, 0, nil, false, nil
			}
			if len(c.batchPrimaryChanges) == 0 {
				image, err = restampPrimaryLeaf(c.primaryLeafScratch, page, header.Generation, generation)
				return image, stripe.Len(), nil, err == nil, err
			}
		} else {
			c.batchPrimaryChanges, err = c.primaryUnifiedOverlay.appendBucketChanges(
				c.batchPrimaryChanges, bucket, generation,
			)
			if err != nil {
				return nil, 0, nil, false, err
			}
		}
	} else {
		image, err = restampPrimaryLeaf(c.primaryLeafScratch, page, header.Generation, generation)
		return image, stripe.Len(), nil, err == nil, err
	}
	header.Generation = generation
	allInlinePuts := len(c.batchPrimaryChanges) != 0
	for i := range c.batchPrimaryChanges {
		if c.batchPrimaryChanges[i].Remove || c.batchPrimaryChanges[i].Value.IsOverflow() {
			allInlinePuts = false
			break
		}
	}
	if allInlinePuts {
		c.primaryCompactColumnPatchAttempts.Add(1)
		if patched, rows, ok, patchErr := storeio.TryPatchCompactLeafInPlace(
			c.primaryLeafScratch, header, stripe, c.batchPrimaryChanges, c.primaryUnifiedBuilder,
		); patchErr != nil {
			return nil, 0, nil, false, patchErr
		} else if ok {
			c.primaryCompactColumnPatches.Add(1)
			return patched, rows, nil, true, nil
		}
	}
	if preserveSlots {
		if generation > stripe.Header().Generation && len(c.batchPrimaryReplacements) > 0 {
			if patched, ok, patchErr := stripe.PatchCompactPrimaryStripeReplacements(
				c.primaryLeafScratch, generation, c.batchPrimaryReplacements, c.primaryUnifiedBuilder,
			); patchErr != nil {
				return nil, 0, nil, false, patchErr
			} else if ok {
				c.primaryCompactColumnPatches.Add(1)
				return patched, stripe.Len(), nil, true, nil
			}
		}
		return nil, 0, nil, false, nil
	}
	image, rows, err = storeio.MergeCompactPrimaryStripe(
		c.primaryLeafScratch, header, stripe, c.batchPrimaryChanges, storeio.CompactPrimaryStripeMaxRows, c.primaryUnifiedBuilder,
	)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		return nil, 0, nil, false, nil
	}
	if err != nil {
		return nil, 0, nil, false, err
	}
	return image, rows, c.primaryUnifiedBuilder.MergedKey(0), true, nil
}

// appendBucketSlotPreservingChanges collects sorted overlay changes when every
// change in bucket is an inline replacement of an existing non-overflow row in
// stripe whose overlay slot matches stripe's posting slot. Any insert, delete,
// overflow row, wide leaf, or slot mismatch returns ok=false with err=nil.
func (o *primaryUnifiedOverlay) appendBucketSlotPreservingChanges(
	dstChanges []storeio.CompactPrimaryChange,
	dstReps []storeio.CommonPrimaryUnifiedReplacement,
	stripe *storeio.CompactPrimaryStripeView,
	bucket storeio.BucketID,
	generation uint64,
) ([]storeio.CompactPrimaryChange, []storeio.CommonPrimaryUnifiedReplacement, bool, error) {
	if stripe == nil || stripe.Len() > storeio.CommonPrimaryLeafWideSlots {
		return dstChanges, dstReps, false, nil
	}
	var indexes [storeio.CommonPrimaryLeafWideSlots]uint16
	n, err := o.latestBucketRecords(&indexes, bucket, generation)
	if err != nil || n == 0 {
		return dstChanges, dstReps, n == 0, err
	}
	records := o.records
	arena := o.arena
	arenaLen := uint32(len(arena))
	for _, index := range indexes[:n] {
		record := &records[index]
		keyEnd, valueEnd := record.keyOffset+uint32(record.keyLen), record.valueOff+record.valueLen
		if keyEnd > arenaLen {
			return dstChanges, dstReps, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if record.kind != primaryUnifiedOverlayPut {
			return dstChanges, dstReps, false, nil
		}
		if valueEnd > arenaLen || record.valueLen == 0 {
			return dstChanges, dstReps, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		key := arena[record.keyOffset:keyEnd:keyEnd]
		rank, found := stripe.FindKey(key)
		if !found || stripe.IsOverflow(rank) {
			return dstChanges, dstReps, false, nil
		}
		baseSlot, slotOK := stripe.PostingSlot(rank)
		if !slotOK || baseSlot != record.slot {
			return dstChanges, dstReps, false, nil
		}
		value := arena[record.valueOff:valueEnd:valueEnd]
		var change storeio.CompactPrimaryChange
		change.Key = key
		change.Value.Inline = value
		dstChanges = append(dstChanges, change)
		dstReps = append(dstReps, storeio.CommonPrimaryUnifiedReplacement{
			Key: key, Value: value, Slot: baseSlot,
		})
	}
	return dstChanges, dstReps, true, nil
}

// appendBucketChanges appends the newest waiting row of each key of a leaf, in
// key order. The changes borrow the overlay's arena.
func (o *primaryUnifiedOverlay) appendBucketChanges(
	dst []storeio.CompactPrimaryChange, bucket storeio.BucketID, generation uint64,
) ([]storeio.CompactPrimaryChange, error) {
	var indexStack [storeio.CommonPrimaryLeafWideSlots]uint16
	indexes, err := o.appendLatestBucketRecords(indexStack[:0], bucket, generation)
	if err != nil {
		return dst, err
	}
	records := o.records
	arena := o.arena
	arenaLen := uint32(len(arena))
	for _, index := range indexes {
		record := &records[index]
		keyEnd, valueEnd := record.keyOffset+uint32(record.keyLen), record.valueOff+record.valueLen
		if keyEnd > arenaLen {
			return dst, storeio.ErrCommonPrimaryLeafCorrupt
		}
		change := storeio.CompactPrimaryChange{Key: arena[record.keyOffset:keyEnd:keyEnd]}
		switch record.kind {
		case primaryUnifiedOverlayPut:
			if valueEnd > arenaLen || record.valueLen == 0 {
				return dst, storeio.ErrCommonPrimaryLeafCorrupt
			}
			change.Value.Inline = arena[record.valueOff:valueEnd:valueEnd]
		case primaryUnifiedOverlayDelete:
			change.Remove = true
		default:
			return dst, storeio.ErrCommonPrimaryLeafCorrupt
		}
		dst = append(dst, change)
	}
	return dst, nil
}

// restampPrimaryLeaf copies a leaf's page to dst with a checkpoint's
// generation.
func restampPrimaryLeaf(dst, page []byte, from, generation uint64) ([]byte, error) {
	if from == generation {
		return dst[:copy(dst, page)], nil
	}
	return storeio.CloneCompactPrimaryStripeGeneration(dst, page, generation)
}
