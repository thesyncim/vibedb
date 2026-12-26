package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
)

type columnarRowSource struct {
	batches []*columnbatch.Batch
	offsets []int // len == len(batches)+1, offsets[i] = total rows before batches[i]
	schema  *columnbatch.Batch
}

func (s *columnarRowSource) appendRowTo(dst *columnbatch.Batch, flatRow int) error {
	if len(s.batches) == 1 {
		return dst.AppendRowFrom(s.batches[0], flatRow)
	}
	// Binary search batch index (len(batches) is small, typically 1..16).
	lo, hi := 0, len(s.batches)-1
	for lo < hi {
		mid := int(uint(lo+hi+1) >> 1)
		if s.offsets[mid] <= flatRow {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return dst.AppendRowFrom(s.batches[lo], flatRow-s.offsets[lo])
}

// PutColumnarBatch upserts a batch of keyed typed rows directly into on-disk
// "VCSB" columnar primary leaves — zero JSON serialization, zero vibejson
// parsing. keys must have len(keys) == batch.Rows. Duplicate keys within a
// batch resolve last-write-wins. Existing keys are updated via COW; new keys
// are merged in sorted order and split across 4/8/12/16/24/32/48/64 KiB leaves.
func (c *Table) PutColumnarBatch(keys [][]byte, batch *columnbatch.Batch) error {
	if c == nil {
		return ErrClosed
	}
	if batch == nil {
		return columnbatch.ErrInvalidBatch
	}
	if len(keys) != batch.Rows {
		return fmt.Errorf("%w: keys=%d batch.Rows=%d", columnbatch.ErrInvalidBatch, len(keys), batch.Rows)
	}
	if batch.Rows == 0 {
		return nil
	}
	var single [1]*columnbatch.Batch
	single[0] = batch
	return c.PutColumnarBatches(keys, single[:])
}

// PutColumnarBatches upserts multiple typed column batches in bulk directly
// into on-disk "VCSB" columnar primary leaves, packing multiple full 64 KiB
// leaves per atomic COW structural transaction and avoiding rewrites of
// already-full tail leaves on sorted appends.
func (c *Table) PutColumnarBatches(keys [][]byte, batches []*columnbatch.Batch) error {
	if c == nil {
		return ErrClosed
	}
	if len(keys) == 0 {
		return nil
	}
	if len(batches) == 0 {
		return columnbatch.ErrInvalidBatch
	}
	var offsetsStack [17]int
	var offsets []int
	if len(batches)+1 <= len(offsetsStack) {
		offsets = offsetsStack[:len(batches)+1]
	} else {
		offsets = make([]int, len(batches)+1)
	}
	totalRows := 0
	var schemaBatch *columnbatch.Batch
	for bi, batch := range batches {
		if batch == nil {
			return columnbatch.ErrInvalidBatch
		}
		if batch.Rows < 0 || batch.Rows > columnbatch.MaxBatchRows {
			return columnbatch.ErrBoundsExceeded
		}
		if batch.Rows > math.MaxInt-totalRows {
			return columnbatch.ErrBoundsExceeded
		}
		for i := range batch.Cols {
			if !batch.Cols[i].Type.Valid() || batch.Cols[i].Rows != batch.Rows {
				return columnbatch.ErrInvalidColumn
			}
		}
		if schemaBatch == nil {
			schemaBatch = batch
		} else if !columnarSchemasMatch(schemaBatch, batch) {
			return ErrColumnarSchemaMismatch
		}
		offsets[bi] = totalRows
		totalRows += batch.Rows
	}
	offsets[len(batches)] = totalRows
	if len(keys) != totalRows {
		return fmt.Errorf("%w: keys=%d totalRows=%d", columnbatch.ErrInvalidBatch, len(keys), totalRows)
	}
	for i := range keys {
		if len(keys[i]) == 0 || len(keys[i]) > c.options.MaxKeyBytes || len(keys[i]) > storeio.CommonPrimaryLeafMaxKeyBytes {
			return ErrKeyTooLarge
		}
	}

	// Build strictly sorted, deduplicated (last-write-wins) row order.
	sortedKeys, sortedOrder := sortDedupeColumnarKeys(keys)
	src := columnarRowSource{
		batches: batches,
		offsets: offsets,
		schema:  schemaBatch,
	}

	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return err
	}
	if err := c.flushPendingForStructural(); err != nil {
		return err
	}

	// Apply incoming keys grouped by tablet so multi-tablet tables work
	// cleanly with one atomic structural transaction per affected tablet.
	// When a tablet reaches its local-ID or anchor-page ceiling, automatically
	// macro-split it into two balanced tablets and re-route remaining keys.
	idx := 0
	chunkLimit := len(sortedKeys)
	for idx < len(sortedKeys) {
		state := c.state.Load()
		if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		router := c.primaryRouter.Load()
		if router == nil {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		firstKey := sortedKeys[idx]
		route, ok := router.Route(firstKey)
		if !ok {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		var path filePrimaryMutationPath
		if err := c.acquirePrimaryRoutingPath(&path, state, firstKey, route); err != nil {
			return err
		}
		tabletID := path.tabletID()

		// Find how many consecutive sortedKeys belong to this tablet.
		endIdx := idx + 1
		for endIdx < len(sortedKeys) {
			r, rOK := router.Route(sortedKeys[endIdx])
			if !rOK {
				path.Release()
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			tid, _, okSplit := storeio.SplitTabletLocalIdentityBucket(uint32(r.Bucket))
			if !okSplit || tid != tabletID {
				break
			}
			endIdx++
		}
		subEnd := min(endIdx, idx+chunkLimit)

		err := c.putColumnarTabletLocked(
			state, &path,
			sortedKeys[idx:subEnd],
			sortedOrder.from(idx),
			&src,
		)
		// Each chunk is one structural transaction over an empty buffered
		// window, so a chunk the cache cannot place (no zone left for its next
		// extent) is relieved the same way as one over the page limit: a half
		// chunk stages about half the extents.
		if errors.Is(err, storeio.ErrTooManyPages) || errors.Is(err, errColumnarChunkTooLarge) ||
			errors.Is(err, storeio.ErrPageCachePinned) {
			path.Release()
			if subEnd-idx > 1 {
				chunkLimit = (subEnd - idx) / 2
				continue
			}
			return err
		}
		if errors.Is(err, ErrPrimaryMacroSplitRequired) ||
			errors.Is(err, storeio.ErrSegmentedTabletRouterNoSpace) {
			current, enumErr := c.enumeratePathTabletLeaves(&path)
			if enumErr != nil {
				path.Release()
				return enumErr
			}
			if len(current) >= 2 {
				splitErr := c.structuralSplitColumnarMacroTablet(state, &path, current)
				path.Release()
				if splitErr != nil {
					return splitErr
				}
				continue
			}
			path.Release()
			// Tablet has only 1 leaf yet this chunk produced more leaves than
			// fit in a single tablet; halve the chunk so the first half commits
			// and populates >= 2 leaves that can then macro-split cleanly.
			if subEnd-idx > 1 {
				chunkLimit = (subEnd - idx) / 2
				continue
			}
			return err
		}
		path.Release()
		if err != nil {
			return err
		}
		idx = subEnd
		if chunkLimit < len(sortedKeys) {
			chunkLimit = min(len(sortedKeys), max(chunkLimit*2, 1))
		}
	}

	c.reclaimTrailingSpaceLocked()
	return nil
}

// Sorted input maps directly into the caller's batches. Only unsorted
// input needs a permutation, even across tablet and leaf boundaries.
type columnarOrder struct {
	rows  []int
	start int
}

func (o columnarOrder) from(i int) columnarOrder { o.start += i; return o }
func (o columnarOrder) row(i int) int {
	if o.rows == nil {
		return o.start + i
	}
	return o.rows[o.start+i]
}

func sortDedupeColumnarKeys(keys [][]byte) ([][]byte, columnarOrder) {
	n := len(keys)
	alreadySorted := true
	for i := 1; i < n; i++ {
		if bytes.Compare(keys[i-1], keys[i]) >= 0 {
			alreadySorted = false
			break
		}
	}
	if alreadySorted {
		return keys, columnarOrder{}
	}
	order := make([]int, n)
	for i := range n {
		order[i] = i
	}

	slices.SortStableFunc(order, func(a, b int) int {
		return bytes.Compare(keys[a], keys[b])
	})
	// Deduplicate keeping last write (largest original index for equal keys).
	outKeys := make([][]byte, 0, n)
	outOrder := make([]int, 0, n)
	for _, rowIdx := range order {
		k := keys[rowIdx]
		if len(outKeys) > 0 && bytes.Equal(outKeys[len(outKeys)-1], k) {
			outOrder[len(outOrder)-1] = rowIdx
			continue
		}
		outKeys = append(outKeys, k)
		outOrder = append(outOrder, rowIdx)
	}
	return outKeys, columnarOrder{rows: outOrder}
}

// columnarStage owns the ordered edits for one tablet. Both put and delete
// copy untouched leaves in order. A replacement must pair each retired page
// with its original slot. A split or removal invalidates that correspondence.
type columnarStage struct {
	layout  storeio.TabletLayout
	current []structuralLeaf
	leaves  []storeio.SegmentedTabletRouterLeaf
	retired []storeio.PageRef
	images  []columnarEncodedLeaf
}

func (p *columnarStage) stage(tx *storeio.WriteTransaction) ([]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef, *primaryLocalizedLeafSplit, error) {
	last := -1
	for _, enc := range p.images {
		i := enc.position
		logicalID, ok := storeio.CommonPrimaryLeafLogicalID(enc.bucket)
		if !ok || i <= last || i >= len(p.leaves) || p.leaves[i].LocalID != enc.localID || p.leaves[i].Ref != (storeio.PageRef{}) {
			return nil, nil, nil, storeio.ErrCommonPrimaryLeafCorrupt
		}
		last = i
		page, err := tx.Allocate(storeio.PagePrimaryLeaf, uint32(len(enc.image)), logicalID)
		if err != nil {
			return nil, nil, nil, err
		}
		copy(page.Bytes(), enc.image)
		if err := page.Stage(); err != nil {
			return nil, nil, nil, err
		}
		p.leaves[i].Ref = page.Ref()
	}
	return p.leaves, p.retired, nil, nil
}

func (p *columnarStage) prepare(router *storeio.ResidentPrimaryRouter, tablet uint32, generation uint64) (storeio.TabletUpdates, bool) {
	if len(p.images) == 0 || len(p.current) != len(p.leaves) || len(p.retired) != len(p.images) {
		return storeio.TabletUpdates{}, false
	}
	first := p.images[0].position
	end := p.images[len(p.images)-1].position + 1
	if end-first == len(p.leaves) {
		return router.PrepareTabletUpdates(tablet, p.leaves, generation)
	}
	for j, enc := range p.images {
		old := p.current[enc.position]
		if old.ref != p.retired[j] || old.localID != enc.localID || !bytes.Equal(old.fence, enc.fence) {
			return storeio.TabletUpdates{}, false
		}
	}
	return router.PrepareTabletRange(tablet, p.leaves, first, end, generation)
}

type columnarEncodedLeaf struct {
	position int
	bucket   storeio.BucketID
	localID  uint16
	fence    []byte
	image    []byte
}

func (c *Table) putColumnarTabletLocked(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	inKeys [][]byte,
	inOrder columnarOrder,
	inSrc *columnarRowSource,
) error {
	w := acquireColumnarRewrite()
	defer w.release()
	current, err := c.enumerateRewriteLeaves(path, &w.router)
	if err != nil {
		return err
	}
	if len(current) == 0 {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	tabletID := path.tabletID()
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}

	// Track which localIDs are currently used in this tablet so splits can
	// allocate free localIDs cleanly without heap allocation.
	usedLocal := initColumnarUsedLocal(current)
	var (
		totalInserted int64
		retiredLeaves = w.retired[:0]
		newLeaves     = w.leaves[:0]
		stagedImages  = w.stagedLeaves[:0]
		splitAllocs   int
	)
	allocLocalID := func() (uint16, storeio.BucketID, error) {
		splitAllocs++
		if c.structuralTxExceedsBudget(len(stagedImages)+splitAllocs, len(retiredLeaves), 1) {
			return 0, 0, storeio.ErrTooManyPages
		}
		return allocColumnarLocalID(tabletID, &usedLocal)
	}

	// Partition incoming keys into the existing leaves of this tablet by fence.
	ranges := partitionColumnarKeysByFenceInto(w.rangesFor(len(current)), current, inKeys)

	existingBatch, mergedBatch, splitBatch := &w.batches[0], &w.batches[1], &w.batches[2]

	for lIdx, leaf := range current {
		r := ranges[lIdx]
		if r.start == r.end {
			// Leaf untouched by this batch: keep as-is.
			newLeaves = append(newLeaves, storeio.SegmentedTabletRouterLeaf{
				LocalID: leaf.localID,
				Fence:   leaf.fence,
				Ref:     leaf.ref,
			})
			continue
		}

		// Read and inspect existing leaf.
		lease, err := c.cache.Acquire(leaf.ref)
		if err != nil {
			return err
		}
		page := lease.Page()
		w.decoded = w.decoded[:0]
		existingBatch.Reset()
		tailAppendNoRewrite := false
		var tailLastKeyBuf [storeio.CommonPrimaryLeafMaxKeyBytes]byte
		var tailLastKey []byte

		view, empty, admitErr := admitColumnarPrimaryLeaf(lease.Header(), lease.Payload(), c.storeID, leaf.bucket)
		if admitErr != nil {
			lease.Release()
			return admitErr
		}
		if !empty {
			// Append-optimized fast path: if all incoming keys for this
			// leaf are strictly greater than the leaf's last key AND the
			// leaf is already >= 48 KiB (or >= 3072 rows), leave it
			// untouched (zero decode, zero COW rewrite) and emit brand-new
			// leaves right after it.
			if len(page) >= 48*1024 || view.Len() >= 3072 {
				var lk []byte
				var lkOK bool
				if view.HasKeysOverflow() {
					lk, lkOK = view.ExtLastKey()
				} else {
					lk, lkOK = view.AppendKey(tailLastKeyBuf[:0], view.Len()-1)
				}
				if lkOK && bytes.Compare(lk, inKeys[r.start]) < 0 {
					schemaOK := false
					if view.HasStripeOverflow() {
						// Wide overflow stripe header lives in PageOverflow; verify against
						// the table's immutable persisted ColumnarCols schema.
						if len(c.options.ColumnarCols) == len(inSrc.schema.Cols) {
							schemaOK = true
							for ci, spec := range c.options.ColumnarCols {
								if spec.Type != inSrc.schema.Cols[ci].Type || spec.Name != inSrc.schema.Cols[ci].Name {
									schemaOK = false
									break
								}
							}
						}
					} else {
						schemaOK = view.MatchesSchema(inSrc.schema)
					}
					if !schemaOK {
						lease.Release()
						return ErrColumnarSchemaMismatch
					}
					tailLastKey = append(tailLastKeyBuf[:0], lk...)
					tailAppendNoRewrite = true
				}
			}
			if !tailAppendNoRewrite {
				if !w.decode(&view) {
					lease.Release()
					return storeio.ErrCommonPrimaryLeafCorrupt
				}
				if err := view.DecodeInto(existingBatch); err != nil {
					lease.Release()
					return err
				}
				if !columnarSchemasMatch(existingBatch, inSrc.schema) {
					lease.Release()
					return ErrColumnarSchemaMismatch
				}
			}
		}
		lease.Release()

		splitAllocs = 0
		if tailAppendNoRewrite {
			// Keep existing full leaf completely untouched.
			newLeaves = append(newLeaves, storeio.SegmentedTabletRouterLeaf{
				LocalID: leaf.localID,
				Fence:   leaf.fence,
				Ref:     leaf.ref,
			})
			firstLocalID, firstBucket, allocErr := allocLocalID()
			if allocErr != nil {
				if errors.Is(allocErr, ErrPrimaryMacroSplitRequired) && len(inKeys) > 1 && len(stagedImages) > len(current) {
					return errColumnarChunkTooLarge
				}
				return allocErr
			}
			firstFence, fenceErr := w.fence(tailLastKey, inKeys[r.start])
			if fenceErr != nil {
				return fenceErr
			}
			encoded, inserted, encErr := mergeAndEncodeColumnarLeaf(
				nil, nil,
				inKeys[r.start:r.end], inOrder.from(r.start), inSrc,
				w.outputKeys(len(w.decoded)+(r.end-r.start)), mergedBatch, splitBatch,
				c.storeID, generation,
				firstBucket, firstLocalID, firstFence,
				allocLocalID, w,
			)
			if encErr != nil {
				if errors.Is(encErr, ErrPrimaryMacroSplitRequired) && len(inKeys) > 1 && len(stagedImages) > len(current) {
					return errColumnarChunkTooLarge
				}
				return encErr
			}
			totalInserted += int64(inserted)
			for _, enc := range encoded {
				enc.position = len(newLeaves)
				stagedImages = append(stagedImages, enc)
				newLeaves = append(newLeaves, storeio.SegmentedTabletRouterLeaf{
					LocalID: enc.localID,
					Fence:   enc.fence,
				})
			}
		} else {
			// Stream-merge existing rows with incoming rows in sorted order and
			// encode into 1 or more <= 64 KiB "VCSB" leaves (handling > MaxBatchRows
			// combined rows cleanly without hitting Batch row limits).
			encoded, inserted, err := mergeAndEncodeColumnarLeaf(
				w.decoded, existingBatch,
				inKeys[r.start:r.end], inOrder.from(r.start), inSrc,
				w.outputKeys(len(w.decoded)+(r.end-r.start)), mergedBatch, splitBatch,
				c.storeID, generation,
				leaf.bucket, leaf.localID, leaf.fence,
				allocLocalID, w,
			)
			if err != nil {
				if errors.Is(err, ErrPrimaryMacroSplitRequired) && len(inKeys) > 1 && len(stagedImages) > len(current) {
					return errColumnarChunkTooLarge
				}
				return err
			}
			totalInserted += int64(inserted)
			retiredLeaves = append(retiredLeaves, leaf.ref)
			for _, enc := range encoded {
				enc.position = len(newLeaves)
				stagedImages = append(stagedImages, enc)
				// Placeholder Ref; filled in during stage(tx).
				newLeaves = append(newLeaves, storeio.SegmentedTabletRouterLeaf{
					LocalID: enc.localID,
					Fence:   enc.fence,
				})
			}
		}
		// Bail out early if this chunk already exceeds the bounded transaction
		// page or retired-extent budget so PutColumnarBatches halves immediately.
		if c.structuralTxExceedsBudget(len(stagedImages), len(retiredLeaves), 1) {
			return storeio.ErrTooManyPages
		}
	}

	// Preflight bounded anchor-page geometry and exact transaction page budget
	// before opening a write transaction. Check transaction budget first so an
	// oversized chunk halves cleanly instead of macro-splitting an under-filled
	// tablet.
	if c.structuralTxExceedsBudget(len(stagedImages), len(retiredLeaves), 1) {
		return storeio.ErrTooManyPages
	}
	layout, planErr := storeio.PlanTabletLayout(newLeaves)
	pageCount := layout.PageCount()
	if planErr != nil {
		if errors.Is(planErr, storeio.ErrSegmentedTabletRouterNoSpace) &&
			len(inKeys) > 1 && len(stagedImages) > len(current) {
			return errColumnarChunkTooLarge
		}
		return planErr
	}
	if pageCount == 0 || pageCount > storeio.SegmentedTabletRouterMaxPages {
		if len(inKeys) > 1 && len(stagedImages) > len(current) {
			return errColumnarChunkTooLarge
		}
		return ErrPrimaryMacroSplitRequired
	}
	if c.structuralTxExceedsBudget(len(stagedImages), len(retiredLeaves), pageCount) {
		return storeio.ErrTooManyPages
	}

	plan := columnarStage{layout: layout, current: current, leaves: newLeaves, retired: retiredLeaves, images: stagedImages}
	return c.commitPrimaryStructuralWithCountDelta(
		state, path, structuralSplit, totalInserted, w.page[:],
		&plan, nil, plan.stage,
	)
}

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
	sortedKeys, _ := sortDedupeColumnarKeys(keys)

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
