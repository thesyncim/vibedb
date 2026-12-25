package durable

import (
	"bytes"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// A run is the waiting rows of one leaf that may need several leaves. Rows
// that keep arriving at the end of a table, or anywhere in one leaf, wait in
// the overlay, safe in the journal, and are encoded once: the next fold cuts
// them into full leaves. Without a run, each statement encodes the leaf again
// from the moment its rows no longer fit it uncompressed.

// runBatchRowsPerLeaf is how many rows a statement may add to each leaf it
// changes and still wait. A larger statement fills leaves of its own.
const runBatchRowsPerLeaf = storeio.CompactPrimaryStripeMaxRows / 4

const (
	// maxRuns bounds the leaves that a fold may have to cut.
	maxRuns = 8
	// runLeaves bounds the leaves of one run. No row of a run takes more than
	// half a leaf, so all leaves but the last are at least half full: runBytes
	// fills less than 29 of them, and rows without bytes at most three.
	runLeaves = 32
	runBytes  = 14 * (storeio.CommonPrimaryLeafMaxExtentBytes - storeio.PageHeaderSize - storeio.PageTrailerSize)
)

// runKeyBytes is the longest key a run admits, which bounds the fences between
// its leaves.
const runKeyBytes = 64

// canHoldRunLocked reports whether the table's leaves may outgrow one leaf
// while their rows wait.
func (c *Table) canHoldRunLocked(state *fileStoreState) bool {
	return c.useSyncPointCut() && !c.isColumnar() && c.checkpointGroup.Load() == nil &&
		!c.primaryBatchMaintainOverlaySlots(state.root)
}

// canCutRunLocked reports whether the tablet of bucket has room for the leaves
// of that many runs, whatever their fences. A fold can't move leaves to another tablet
// while rows wait on them, so the room has to be there before the rows are.
func (c *Table) canCutRunLocked(router *storeio.ResidentPrimaryRouter, bucket storeio.BucketID, runs int) bool {
	if c.structuralTxExceedsBudget(runLeaves, 1, storeio.SegmentedTabletRouterMaxPages) {
		return false
	}
	leaves, ok := c.ramSplitTabletLeaves(router, bucket)
	if !ok || len(leaves)+runs*runLeaves > storeio.TabletLocalIdentityLocalCount {
		return false
	}
	var fences storeio.TabletFenceBudget
	for i := range leaves {
		fences.Add(leaves[i].Fence)
	}
	var fence [runKeyBytes]byte
	for range runs * runLeaves {
		fences.Add(fence[:])
	}
	return fences.Fits()
}

// cutWaitingRunsLocked splits each leaf that holds a run into the leaves its
// rows need. The rows of other leaves keep waiting, so the caller must not let the
// new root reach the file before their fold.
func (c *Table) cutWaitingRunsLocked() error {
	overlay := c.overlay()
	runs := overlay.runs[:overlay.runCount]
	overlay.runCount = 0
	for _, bucket := range runs {
		key := overlay.pendingBucketKey(bucket)
		if key == nil {
			continue
		}
		if err := c.preparePrimaryBatchTopology(nil, nil, key); err != nil {
			return err
		}
	}
	return nil
}

// runAppends reports whether every row of merged that base lacks follows base.
func runAppends(base, merged []storeio.CommonPrimaryLeafRecord) bool {
	return len(merged) >= len(base) && (len(base) == 0 ||
		bytes.Equal(base[len(base)-1].Key, merged[len(base)-1].Key))
}

// planRunCuts cuts rows into full leaves and keeps what it encoded to size
// them. It returns the first key of each leaf after the first, and all keys.
func (c *Table) planRunCuts(rows []storeio.CommonPrimaryLeafRecord) (cuts, keys [][]byte, err error) {
	scratch := c.batchSplitScratch
	scratch.payloads, scratch.ends = scratch.payloads[:0], scratch.ends[:0]
	keys = slices.Grow(c.topologyUnionKeys[:0], len(rows))[:len(rows)]
	for i := range rows {
		keys[i] = rows[i].Key
	}
	cuts = c.topologyCuts[:0]
	planner := storeio.PlannerOver(c.primaryUnifiedBuilder)
	for at := 0; at < len(rows); {
		if at != 0 {
			cuts = append(cuts, rows[at].Key)
		}
		window := rows[at:min(at+storeio.CompactPrimaryStripeMaxRows, len(rows))]
		n, _, payload, err := planner.PlanUnplaced(window, storeio.CommonPrimaryLeafMaxExtentBytes)
		if err != nil {
			return nil, nil, err
		}
		scratch.payloads = append(scratch.payloads, payload...)
		scratch.ends = append(scratch.ends, len(scratch.payloads))
		at += n
	}
	c.topologyUnionKeys, c.topologyCuts = keys, cuts
	return cuts, keys, nil
}

// runPayload returns the leaf that planRunCuts encoded at rank.
func (c *Table) runPayload(rank int) []byte {
	scratch, start := c.batchSplitScratch, 0
	if rank != 0 {
		start = scratch.ends[rank-1]
	}
	return scratch.payloads[start:scratch.ends[rank]]
}

// pendingBucketKey returns the key of one waiting row of bucket, or nil.
func (o *primaryUnifiedOverlay) pendingBucketKey(bucket storeio.BucketID) []byte {
	if !o.pendingBucket(bucket) {
		return nil
	}
	slot, _ := o.bucketSlot(bucket)
	record := &o.records[o.buckets[slot].head.Load()-1]
	end := record.keyOffset + uint32(record.keyLen)
	return o.arena[record.keyOffset:end:end]
}

// mergeBucketRows appends base, in key order, with the waiting rows of bucket
// applied. The rows borrow base and the overlay.
func (o *primaryUnifiedOverlay) mergeBucketRows(
	dst, base []storeio.CommonPrimaryLeafRecord, bucket storeio.BucketID, generation uint64,
) ([]storeio.CommonPrimaryLeafRecord, error) {
	var stack [storeio.CommonPrimaryLeafWideSlots]uint16
	waiting, err := o.appendLatestBucketRecords(stack[:0], bucket, generation)
	if err != nil {
		return dst, err
	}
	for _, at := range waiting {
		record := &o.records[at]
		end := record.keyOffset + uint32(record.keyLen)
		key := o.arena[record.keyOffset:end:end]
		n := 0
		for n < len(base) && bytes.Compare(base[n].Key, key) < 0 {
			n++
		}
		dst = append(dst, base[:n]...)
		base = base[n:]
		if len(base) != 0 && bytes.Equal(base[0].Key, key) {
			base = base[1:]
		}
		if record.kind == primaryUnifiedOverlayDelete {
			continue
		}
		valueEnd := record.valueOff + record.valueLen
		dst = append(dst, storeio.CommonPrimaryLeafRecord{Key: key, Value: storeio.CommonPrimaryLeafValue{
			Inline: o.arena[record.valueOff:valueEnd:valueEnd],
		}})
	}
	dst = append(dst, base...)
	for i := range dst {
		dst[i].Slot = 0
	}
	return dst, nil
}
