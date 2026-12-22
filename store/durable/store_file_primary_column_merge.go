package durable

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// canMergePrimaryBatchColumns reports whether a leaf's changes can be merged
// into its stored columns. Exact indexes and tail lineages need the old rows,
// and waiting overlay rows name slots that a merge renumbers.
func (c *Table) canMergePrimaryBatchColumns(
	state *fileStoreState, leaf *primaryBatchLeaf, stripe *storeio.CompactPrimaryStripeView,
) bool {
	return !primarySlotGeometryMaintained(state.root) && !c.primaryExactActive() &&
		c.primaryTailSplit == nil && !c.canSplitIndexedOverlay() &&
		!(c.primaryUnifiedOverlay != nil && c.primaryUnifiedOverlay.pendingBucket(leaf.resident.Bucket)) &&
		storeio.CanMergeCompactPrimaryStripe(stripe, c.primaryUnifiedBuilder)
}

// mergePrimaryBatchColumns builds one leaf's new page from its stored columns
// and the batch's changes, without rendering a row. If the result doesn't fit
// one leaf, it returns the key to split at with errBatchLeafFull.
func (c *Table) mergePrimaryBatchColumns(
	baseGen uint64, leaf *primaryBatchLeaf, stripe *storeio.CompactPrimaryStripeView,
	bounds storeio.CommonPrimaryLeafBounds, maintainSlots bool,
) (splitKey []byte, err error) {
	leaf.columnMerged, c.structuralRows = true, c.structuralRows[:0]
	c.batchPrimaryChanges = c.batchPrimaryChanges[:0]
	c.batchPrimaryReplacements = c.batchPrimaryReplacements[:0]
	leaf.applied, leaf.docDelta, leaf.initialLen = 0, 0, stripe.Len()
	for at := leaf.mutationAt; at < leaf.mutationEnd; at++ {
		mutation := &c.batchPrimaryMutations[at]
		rank, found := stripe.FindKey(mutation.key)
		if !found && mutation.remove {
			continue
		}
		if found {
			mutation.found = true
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
	if leaf.applied == 0 {
		leaf.skip = true
		return nil, nil
	}
	leaf.finalLen = leaf.initialLen + leaf.docDelta
	leaf.frameGen = baseGen + 1
	// A few updates that each change one value rewrite only those columns.
	if len(c.batchPrimaryReplacements) == leaf.applied && leaf.applied <= stripe.Len()/8 {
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
	if primarySlotGeometryMaintained(visible.root) || c.primaryExactActive() ||
		stripe.HasOverflowRows() && source.Offset >= base.fileEnd ||
		!storeio.CanMergeCompactPrimaryStripe(stripe, c.primaryUnifiedBuilder) {
		return nil, 0, nil, false, nil
	}
	header := stripe.Header()
	c.batchPrimaryChanges = c.batchPrimaryChanges[:0]
	if c.primaryUnifiedOverlay.pendingBucket(bucket) {
		c.batchPrimaryChanges, err = c.primaryUnifiedOverlay.appendBucketChanges(
			c.batchPrimaryChanges, bucket, generation,
		)
		if err != nil {
			return nil, 0, nil, false, err
		}
	} else {
		image, err = restampPrimaryLeaf(c.primaryLeafScratch, page, header.Generation, generation)
		return image, stripe.Len(), nil, err == nil, err
	}
	header.Generation = generation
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

// appendBucketChanges appends the newest waiting row of each key of a leaf, in
// key order. The changes borrow the overlay's arena.
func (o *primaryUnifiedOverlay) appendBucketChanges(
	dst []storeio.CompactPrimaryChange, bucket storeio.BucketID, generation uint64,
) ([]storeio.CompactPrimaryChange, error) {
	var indexes [storeio.CommonPrimaryLeafWideSlots]uint16
	n, err := o.latestBucketRecords(&indexes, bucket, generation)
	if err != nil {
		return dst, err
	}
	for _, index := range indexes[:n] {
		record := &o.records[index]
		keyEnd, valueEnd := record.keyOffset+uint32(record.keyLen), record.valueOff+record.valueLen
		if keyEnd > uint32(len(o.arena)) {
			return dst, storeio.ErrCommonPrimaryLeafCorrupt
		}
		change := storeio.CompactPrimaryChange{Key: o.arena[record.keyOffset:keyEnd:keyEnd]}
		switch record.kind {
		case primaryUnifiedOverlayPut:
			if valueEnd > uint32(len(o.arena)) || record.valueLen == 0 {
				return dst, storeio.ErrCommonPrimaryLeafCorrupt
			}
			change.Value.Inline = o.arena[record.valueOff:valueEnd:valueEnd]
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
