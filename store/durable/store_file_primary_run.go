package durable

import (
	"bytes"
	"slices"

	"github.com/thesyncim/vibedb/pkg/storeio"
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
	// maxRuns bounds the leaves that a fold may have to cut, and maxRunLeaves
	// the leaves they turn into, which all stay in the cache until the fold.
	maxRuns      = 64
	maxRunLeaves = 256
	// runBytes and runRows bound one run, so that runLeavesOf is at most 38.
	runBytes = 14 * runPayload
	runRows  = 4 * storeio.CompactPrimaryStripeMaxRows
	// runPayload is what one leaf holds.
	runPayload = storeio.CommonPrimaryLeafMaxExtentBytes - storeio.PageHeaderSize - storeio.PageTrailerSize
)

// waitingRuns are the leaves that hold a run, with the leaves each may need and
// its longest key.
type waitingRuns struct {
	buckets [maxRuns]storeio.BucketID
	leaves  [maxRuns]uint8
	longest [maxRuns]uint8
	count   int
}

// runLeavesOf bounds the leaves of a run. No row of a run takes more than half
// a leaf, so a leaf before the last is at least half full of bytes or of rows.
func runLeavesOf(bytes, rows int) int {
	return 2*((bytes+runPayload-1)/runPayload) + 2*((rows+storeio.CompactPrimaryStripeMaxRows-1)/storeio.CompactPrimaryStripeMaxRows) + 2
}

// runKeyBytes is the longest key of a run.
const runKeyBytes = 64

// canHoldRunLocked reports whether the table's leaves may outgrow one leaf
// while their rows wait.
func (c *Table) canHoldRunLocked(state *fileStoreState) bool {
	return !c.awaitsParentsLocked() && c.takesRunsLocked(state)
}

// takesRunsLocked is canHoldRunLocked for a table without a leaf that waits for
// its parents. A leaf that filled up while one does would be rewritten, and wait
// for its parents in turn.
func (c *Table) takesRunsLocked(state *fileStoreState) bool {
	return c.takesSyncPointCuts() && !c.isColumnar() && c.checkpointGroup.Load() == nil &&
		!c.primaryBatchMaintainOverlaySlots(state.root)
}

// admitRunLocked adds a leaf to runs, for waiting rows that take up to bytes
// with the stored ones, and reports whether they may wait. The longest of their
// keys that is new to the run has keyBytes.
//
// A fold can't move leaves to another tablet while rows wait on them, so the
// tablet has to have room for the leaves of its runs before the rows wait.
func (c *Table) admitRunLocked(
	runs *waitingRuns, router *storeio.ResidentPrimaryRouter, bucket storeio.BucketID,
	stripe *storeio.CompactPrimaryStripeView, bytes, waiting, keyBytes int,
) bool {
	rows := stripe.Len() + max(waiting, 0)
	if bytes > runBytes || rows > runRows || keyBytes > runKeyBytes {
		return false
	}
	leaves := runLeavesOf(bytes, rows)
	at := slices.Index(runs.buckets[:runs.count], bucket)
	if at < 0 {
		if at = runs.count; at == maxRuns {
			return false
		}
		if keyBytes = max(keyBytes, c.longestKey(stripe)); keyBytes > runKeyBytes {
			return false
		}
	} else if keyBytes = max(keyBytes, int(runs.longest[at])); int(runs.leaves[at]) >= leaves &&
		int(runs.longest[at]) == keyBytes {
		return true
	}
	all := leaves
	for i := range runs.count {
		if i != at {
			all += int(runs.leaves[i])
		}
	}
	if all > maxRunLeaves || c.structuralTxExceedsBudget(leaves, 1, storeio.SegmentedTabletRouterMaxPages) {
		return false
	}
	tablet, ok := c.ramSplitTabletLeaves(router, bucket)
	if !ok {
		return false
	}
	id, _, _ := storeio.SplitTabletLocalIdentityBucket(uint32(bucket))
	if !storeio.TabletFitsCuts(tablet, func(rank int) (int, int) {
		u, _ := storeio.MakeTabletLocalIdentityBucket(id, uint32(tablet[rank].LocalID))
		if storeio.BucketID(u) == bucket {
			return leaves, keyBytes
		}
		if i := slices.Index(runs.buckets[:runs.count], storeio.BucketID(u)); i >= 0 {
			return int(runs.leaves[i]), int(runs.longest[i])
		}
		return 0, 0
	}) {
		return false
	}
	runs.buckets[at], runs.leaves[at], runs.longest[at] = bucket, uint8(leaves), uint8(keyBytes)
	runs.count = max(runs.count, at+1)
	return true
}

// longestKey is the length of the longest key of a stored leaf.
func (c *Table) longestKey(stripe *storeio.CompactPrimaryStripeView) int {
	longest := 0
	for row := range stripe.Len() {
		key, ok := stripe.AppendKey(c.runKeyScratch[:0], row)
		if !ok {
			return runKeyBytes + 1
		}
		c.runKeyScratch, longest = key, max(longest, len(key))
	}
	return longest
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
	var stack [storeio.CommonPrimaryLeafWideSlots]uint32
	indexes, wide := o.borrowFoldIndexes(stack[:0], bucket)
	if wide != nil {
		defer wideFoldIndexes.Put(wide)
	}
	waiting, err := o.appendLatestBucketRecords(indexes, bucket, generation)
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
