package durable

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// ErrColumnarLeafMismatch reports an attempt to run a direct "VCSB" columnar
// operation against a collection containing non-empty "VCS1" document leaves.
var ErrColumnarLeafMismatch = errors.New("vibedb: collection contains non-columnar primary leaves")

// ErrColumnarSchemaMismatch reports an attempt to upsert rows whose column
// count or column types disagree with existing "VCSB" leaves in the collection.
var ErrColumnarSchemaMismatch = errors.New("vibedb: columnar batch schema mismatch")

// ScanColumnarInto streams every non-empty "VCSB" columnar primary leaf in
// sorted primary-key order, decoding ONLY the requested column indices
// (cols == nil for all columns; non-nil empty []int{} for row-count-only)
// directly into the reusable dst batch (0 allocs/op warm!), and invokes fn(dst)
// for each leaf.
//
// Reads observe an immutable generation pinned for the duration of the call
// (snapshot isolation). Zero JSON encoding or decoding is performed.
func (c *Collection) ScanColumnarInto(
	cols []int,
	dst *columnbatch.Batch,
	fn func(*columnbatch.Batch) error,
) error {
	if c == nil {
		return ErrClosed
	}
	if dst == nil {
		return columnbatch.ErrInvalidBatch
	}
	if fn == nil {
		return nil
	}
	if c.primaryUnifiedOverlay.hasPending() {
		return ErrColumnarLeafMismatch
	}
	if state, epoch, ok := c.enterPhysicalReadEpoch(); ok {
		defer epoch.Exit()
		if state.root.PrimaryRoot == (storeio.PageRef{}) {
			return nil
		}
		return c.scanColumnarAtState(state, cols, dst, fn)
	}
	var snap Snapshot
	if err := c.SnapshotInto(&snap); err != nil {
		return err
	}
	defer snap.Close()
	return snap.ScanColumnarInto(cols, dst, fn)
}

// ScanColumnarInto streams every non-empty "VCSB" columnar primary leaf in
// this Snapshot's pinned generation in sorted primary-key order, decoding ONLY
// the requested column indices directly into dst and invoking fn(dst).
func (s *Snapshot) ScanColumnarInto(
	cols []int,
	dst *columnbatch.Batch,
	fn func(*columnbatch.Batch) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if dst == nil {
		return columnbatch.ErrInvalidBatch
	}
	if fn == nil {
		return nil
	}
	if s.state.root.PrimaryRoot == (storeio.PageRef{}) {
		return nil
	}
	return s.collection.scanColumnarAtState(s.state, cols, dst, fn)
}

func (c *Collection) scanColumnarAtState(
	state *fileStoreState,
	cols []int,
	dst *columnbatch.Batch,
	fn func(*columnbatch.Batch) error,
) error {
	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	return c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		page := lease.Page()
		cls := storeio.PrimaryLeafClass(page)
		if cls == storeio.CommonPrimaryLeafCompact {
			stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
				lease.Header(), lease.Payload(), c.storeID, route.Bucket,
			)
			lease.Release()
			if !ok {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			if stripe.Len() == 0 {
				return nil
			}
			return ErrColumnarLeafMismatch
		}
		if cls != storeio.CommonPrimaryLeafColumnar {
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
			lease.Header(), lease.Payload(), c.storeID, route.Bucket,
		)
		if !ok {
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		if view.Len() == 0 {
			lease.Release()
			return nil
		}
		err = view.DecodeProjectedInto(dst, cols)
		lease.Release()
		if err != nil {
			return err
		}
		return fn(dst)
	})
}

func (c *Collection) walkPrimaryCatalogLeaves(
	rootRef storeio.PageRef,
	catBounds storeio.GlobalTabletCatalogBounds,
	visit func(storeio.SegmentedTabletRouterRoute) error,
) error {
	lease, err := c.cache.Acquire(rootRef)
	if err != nil {
		return err
	}
	node, err := storeio.OpenGlobalTabletCatalogNode(lease.Page(), rootRef, catBounds)
	if err != nil {
		lease.Release()
		return err
	}
	if node.Level() == storeio.GlobalTabletCatalogLeaf {
		err = c.walkPrimaryCatalogLeafNode(&node, catBounds, visit)
		lease.Release()
		return err
	}
	// Branch node: iterate child catalog leaves.
	cursor := node.LowerBound(nil)
	for {
		childRoute, ok := cursor.Route()
		if !ok {
			lease.Release()
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		if err := c.walkPrimaryCatalogLeaves(childRoute.Ref, catBounds, visit); err != nil {
			lease.Release()
			return err
		}
		if !cursor.Next() {
			break
		}
	}
	lease.Release()
	return nil
}

func (c *Collection) walkPrimaryCatalogLeafNode(
	leaf *storeio.GlobalTabletCatalogNodeView,
	catBounds storeio.GlobalTabletCatalogBounds,
	visit func(storeio.SegmentedTabletRouterRoute) error,
) error {
	cursor := leaf.LowerBound(nil)
	for {
		tabletRoute, ok := cursor.Route()
		if !ok {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		tLease, err := c.cache.Acquire(tabletRoute.Ref)
		if err != nil {
			return err
		}
		tablet, err := storeio.OpenGlobalTabletCatalogTabletRoot(tLease.Page(), tabletRoute.Ref, catBounds)
		if err != nil {
			tLease.Release()
			return err
		}
		anchorCount := tablet.AnchorCount()
		for aRank := 0; aRank < anchorCount; aRank++ {
			aRoute, ok := tablet.AnchorAt(aRank)
			if !ok {
				tLease.Release()
				return storeio.ErrGlobalTabletCatalogCorrupt
			}
			aLease, err := c.cache.Acquire(aRoute.Ref)
			if err != nil {
				tLease.Release()
				return err
			}
			anchor := storeio.AdmittedGlobalTabletCatalogAnchor(aLease.Page(), &tablet, aRoute.PageID)
			leafCount := anchor.Count()
			for lRank := 0; lRank < leafCount; lRank++ {
				lRoute, ok := anchor.RouteAt(lRank, 0)
				if !ok {
					aLease.Release()
					tLease.Release()
					return storeio.ErrGlobalTabletCatalogCorrupt
				}
				if err := visit(lRoute); err != nil {
					aLease.Release()
					tLease.Release()
					return err
				}
			}
			aLease.Release()
		}
		tLease.Release()
		if !cursor.Next() {
			break
		}
	}
	return nil
}

// GetColumnarInto performs a point lookup for key in a "VCSB" columnar
// collection using O(log N) routing + O(log N) zero-alloc restart-anchor
// FindKey, then decodes ONLY the requested column indices (cols == nil for all
// columns) for the matched row into dst (dst.Rows == 1 on hit).
func (c *Collection) GetColumnarInto(
	key []byte,
	cols []int,
	dst *columnbatch.Batch,
) (bool, error) {
	if c == nil {
		return false, ErrClosed
	}
	if dst == nil {
		return false, columnbatch.ErrInvalidBatch
	}
	if len(key) == 0 || len(key) > c.options.MaxKeyBytes {
		return false, nil
	}
	if c.primaryUnifiedOverlay.hasPending() {
		return false, ErrColumnarLeafMismatch
	}
	if state, epoch, ok := c.enterPhysicalReadEpoch(); ok {
		defer epoch.Exit()
		if state.root.PrimaryRoot == (storeio.PageRef{}) {
			return false, nil
		}
		return c.getColumnarAtState(state, key, cols, dst)
	}
	var snap Snapshot
	if err := c.SnapshotInto(&snap); err != nil {
		return false, err
	}
	defer snap.Close()
	return snap.GetColumnarInto(key, cols, dst)
}

// GetColumnarInto performs a snapshot-isolated point lookup for key in this
// Snapshot's pinned generation, decoding ONLY the requested columns for the
// matched row into dst.
func (s *Snapshot) GetColumnarInto(
	key []byte,
	cols []int,
	dst *columnbatch.Batch,
) (bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return false, ErrClosed
	}
	if dst == nil {
		return false, columnbatch.ErrInvalidBatch
	}
	if len(key) == 0 || len(key) > s.collection.options.MaxKeyBytes {
		return false, nil
	}
	if s.state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, nil
	}
	return s.collection.getColumnarAtState(s.state, key, cols, dst)
}

func (c *Collection) getColumnarAtState(
	state *fileStoreState,
	key []byte,
	cols []int,
	dst *columnbatch.Batch,
) (bool, error) {
	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	route, err := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, key)
	if err != nil {
		return false, err
	}
	lease, err := c.cache.Acquire(route.Ref)
	if err != nil {
		return false, err
	}
	defer lease.Release()

	page := lease.Page()
	cls := storeio.PrimaryLeafClass(page)
	if cls == storeio.CommonPrimaryLeafCompact {
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), lease.Payload(), c.storeID, route.Bucket,
		)
		if !ok {
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if stripe.Len() == 0 {
			return false, nil
		}
		return false, ErrColumnarLeafMismatch
	}
	if cls != storeio.CommonPrimaryLeafColumnar {
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
		lease.Header(), lease.Payload(), c.storeID, route.Bucket,
	)
	if !ok {
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	rowIdx, found := view.FindKey(key)
	if !found {
		return false, nil
	}
	if view.Len() == 1 {
		if err := view.DecodeProjectedInto(dst, cols); err != nil {
			return false, err
		}
		return true, nil
	}
	tmp := columnbatch.GetBatch()
	defer columnbatch.PutBatch(tmp)
	if err := view.DecodeProjectedInto(tmp, cols); err != nil {
		return false, err
	}
	if err := tmp.ExtractRowInto(dst, rowIdx); err != nil {
		return false, err
	}
	return true, nil
}

func (c *Collection) routeKeyInPrimaryRoot(
	rootRef storeio.PageRef,
	catBounds storeio.GlobalTabletCatalogBounds,
	key []byte,
) (storeio.SegmentedTabletRouterRoute, error) {
	curRef := rootRef
	for {
		lease, err := c.cache.Acquire(curRef)
		if err != nil {
			return storeio.SegmentedTabletRouterRoute{}, err
		}
		node, err := storeio.OpenGlobalTabletCatalogNode(lease.Page(), curRef, catBounds)
		if err != nil {
			lease.Release()
			return storeio.SegmentedTabletRouterRoute{}, err
		}
		child := node.Route(key)
		isLeaf := node.Level() == storeio.GlobalTabletCatalogLeaf
		lease.Release()
		if !isLeaf {
			curRef = child.Ref
			continue
		}
		tLease, err := c.cache.Acquire(child.Ref)
		if err != nil {
			return storeio.SegmentedTabletRouterRoute{}, err
		}
		tablet, err := storeio.OpenGlobalTabletCatalogTabletRoot(tLease.Page(), child.Ref, catBounds)
		if err != nil {
			tLease.Release()
			return storeio.SegmentedTabletRouterRoute{}, err
		}
		aRoute, ok := tablet.RouteAnchor(key)
		if !ok {
			tLease.Release()
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		aLease, err := c.cache.Acquire(aRoute.Ref)
		if err != nil {
			tLease.Release()
			return storeio.SegmentedTabletRouterRoute{}, err
		}
		anchor := storeio.AdmittedGlobalTabletCatalogAnchor(aLease.Page(), &tablet, aRoute.PageID)
		leafRoute, ok := anchor.RouteHashed(0, key)
		aLease.Release()
		tLease.Release()
		if !ok {
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		return leafRoute, nil
	}
}

// PutColumnarBatch upserts a batch of keyed typed rows directly into on-disk
// "VCSB" columnar primary leaves — zero JSON serialization, zero vibejson
// parsing. keys must have len(keys) == batch.Rows. Duplicate keys within a
// batch resolve last-write-wins. Existing keys are updated via COW; new keys
// are merged in sorted order and split across 4/8/12/16/24/32/48/64 KiB leaves.
func (c *Collection) PutColumnarBatch(keys [][]byte, batch *columnbatch.Batch) error {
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
	if batch.Rows > columnbatch.MaxBatchRows {
		return columnbatch.ErrBoundsExceeded
	}
	for i := range batch.Cols {
		if !batch.Cols[i].Type.Valid() || batch.Cols[i].Rows != batch.Rows {
			return columnbatch.ErrInvalidColumn
		}
	}
	for i := range keys {
		if len(keys[i]) == 0 || len(keys[i]) > c.options.MaxKeyBytes || len(keys[i]) > storeio.CommonPrimaryLeafMaxKeyBytes {
			return ErrKeyTooLarge
		}
	}

	// Build strictly sorted, deduplicated (last-write-wins) row order.
	sortedKeys, sortedOrder := sortDedupeColumnarKeys(keys)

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

	// Apply incoming keys grouped by tablet so multi-tablet collections work
	// cleanly with one atomic structural transaction per affected tablet.
	idx := 0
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
		tabletID := path.tablet.TabletID()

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

		err := c.putColumnarTabletLocked(
			state, &path,
			sortedKeys[idx:endIdx],
			sortedOrder[idx:endIdx],
			batch,
		)
		path.Release()
		if err != nil {
			return err
		}
		idx = endIdx
	}

	c.reclaimTrailingSpaceLocked()
	return nil
}

func sortDedupeColumnarKeys(keys [][]byte) ([][]byte, []int) {
	n := len(keys)
	alreadySorted := true
	for i := 1; i < n; i++ {
		if bytes.Compare(keys[i-1], keys[i]) >= 0 {
			alreadySorted = false
			break
		}
	}
	order := make([]int, n)
	for i := range n {
		order[i] = i
	}
	if alreadySorted {
		return keys, order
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
	return outKeys, outOrder
}

type columnarEncodedLeaf struct {
	bucket  storeio.BucketID
	localID uint16
	fence   []byte
	image   []byte
}

func (c *Collection) putColumnarTabletLocked(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	inKeys [][]byte,
	inOrder []int,
	inBatch *columnbatch.Batch,
) error {
	current, err := c.enumerateTabletLeaves(&path.tablet)
	if err != nil {
		return err
	}
	if len(current) == 0 {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	tabletID := path.tablet.TabletID()
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}

	// Track which localIDs are currently used in this tablet so splits can
	// allocate free localIDs cleanly.
	usedLocal := make([]bool, storeio.TabletLocalIdentityLocalCount)
	for _, leaf := range current {
		if int(leaf.localID) < len(usedLocal) {
			usedLocal[leaf.localID] = true
		}
	}
	allocLocalID := func() (uint16, storeio.BucketID, error) {
		for id := range usedLocal {
			if !usedLocal[id] {
				usedLocal[id] = true
				bucketU, ok := storeio.MakeTabletLocalIdentityBucket(tabletID, uint32(id))
				if !ok {
					return 0, 0, storeio.ErrSegmentedTabletRouterCorrupt
				}
				return uint16(id), storeio.BucketID(bucketU), nil
			}
		}
		return 0, 0, ErrPrimaryMacroSplitRequired
	}

	// Partition incoming keys into the existing leaves of this tablet by fence.
	type leafRange struct{ start, end int }
	ranges := make([]leafRange, len(current))
	kIdx := 0
	for lIdx := range current {
		ranges[lIdx].start = kIdx
		var nextFence []byte
		if lIdx+1 < len(current) {
			nextFence = current[lIdx+1].fence
		}
		for kIdx < len(inKeys) {
			if nextFence != nil && bytes.Compare(inKeys[kIdx], nextFence) >= 0 {
				break
			}
			kIdx++
		}
		ranges[lIdx].end = kIdx
	}

	var builder storeio.ColumnarPrimaryLeafBuilder
	pageScratch := make([]byte, storeio.CommonPrimaryLeafMaxExtentBytes)
	existingBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(existingBatch)
	mergedBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(mergedBatch)
	splitBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(splitBatch)

	var (
		existingKeys  [][]byte
		existingArena []byte
		mergedKeys    [][]byte
		totalInserted int64
		retiredLeaves []storeio.PageRef
		newLeaves     []storeio.SegmentedTabletRouterLeaf
		stagedImages  []columnarEncodedLeaf
	)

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

		// Read and decode existing leaf.
		lease, err := c.cache.Acquire(leaf.ref)
		if err != nil {
			return err
		}
		page := lease.Page()
		cls := storeio.PrimaryLeafClass(page)
		existingKeys = existingKeys[:0]
		existingArena = existingArena[:0]
		existingBatch.Reset()

		switch cls {
		case storeio.CommonPrimaryLeafCompact:
			stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
				lease.Header(), lease.Payload(), c.storeID, leaf.bucket,
			)
			lease.Release()
			if !ok {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			if stripe.Len() != 0 {
				return ErrColumnarLeafMismatch
			}
		case storeio.CommonPrimaryLeafColumnar:
			view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
				lease.Header(), lease.Payload(), c.storeID, leaf.bucket,
			)
			if !ok {
				lease.Release()
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			if view.Len() > 0 {
				var kOK bool
				existingKeys, existingArena, kOK = view.DecodeKeysInto(existingKeys, existingArena)
				if !kOK {
					lease.Release()
					return storeio.ErrCommonPrimaryLeafCorrupt
				}
				if err := view.DecodeInto(existingBatch); err != nil {
					lease.Release()
					return err
				}
				if !columnarSchemasMatch(existingBatch, inBatch) {
					lease.Release()
					return ErrColumnarSchemaMismatch
				}
			}
			lease.Release()
		default:
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}

		// Stream-merge existing rows with incoming rows in sorted order and
		// encode into 1 or more <= 64 KiB "VCSB" leaves (handling > MaxBatchRows
		// combined rows cleanly without hitting Batch row limits).
		encoded, inserted, err := mergeAndEncodeColumnarLeaf(
			existingKeys, existingBatch,
			inKeys[r.start:r.end], inOrder[r.start:r.end], inBatch,
			mergedKeys[:0], mergedBatch, splitBatch,
			c.storeID, generation,
			leaf.bucket, leaf.localID, leaf.fence,
			allocLocalID, pageScratch, &builder,
		)
		if err != nil {
			return err
		}
		totalInserted += int64(inserted)
		retiredLeaves = append(retiredLeaves, leaf.ref)
		for _, enc := range encoded {
			stagedImages = append(stagedImages, enc)
			// Placeholder Ref; filled in during stage(tx).
			newLeaves = append(newLeaves, storeio.SegmentedTabletRouterLeaf{
				LocalID: enc.localID,
				Fence:   enc.fence,
			})
		}
	}

	return c.commitPrimaryStructuralWithCountDelta(
		state, path, structuralSplit, totalInserted,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf,
			[]storeio.PageRef,
			*primaryLocalizedLeafSplit,
			error,
		) {
			stagedIdx := 0
			for i := range newLeaves {
				if newLeaves[i].Ref != (storeio.PageRef{}) {
					continue
				}
				enc := stagedImages[stagedIdx]
				stagedIdx++
				logicalID, ok := storeio.CommonPrimaryLeafLogicalID(enc.bucket)
				if !ok {
					return nil, nil, nil, storeio.ErrCommonPrimaryLeafCorrupt
				}
				txPage, err := tx.Allocate(
					storeio.PagePrimaryLeaf, uint32(len(enc.image)), logicalID,
				)
				if err != nil {
					return nil, nil, nil, err
				}
				copy(txPage.Bytes(), enc.image)
				if err := txPage.Stage(); err != nil {
					return nil, nil, nil, err
				}
				newLeaves[i].Ref = txPage.Ref()
			}
			return newLeaves, retiredLeaves, nil, nil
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

func mergeAndEncodeColumnarLeaf(
	oldKeys [][]byte,
	oldBatch *columnbatch.Batch,
	newKeys [][]byte,
	newOrder []int,
	newBatch *columnbatch.Batch,
	chunkKeys [][]byte,
	chunkBatch *columnbatch.Batch,
	splitBatch *columnbatch.Batch,
	storeID [16]byte,
	generation uint64,
	firstBucket storeio.BucketID,
	firstLocalID uint16,
	firstFence []byte,
	allocLocalID func() (uint16, storeio.BucketID, error),
	pageScratch []byte,
	builder *storeio.ColumnarPrimaryLeafBuilder,
) ([]columnarEncodedLeaf, int, error) {
	var out []columnarEncodedLeaf
	var prevLastKey []byte
	inserted := 0

	flushChunk := func() error {
		if len(chunkKeys) == 0 {
			return nil
		}
		var (
			bucket  storeio.BucketID
			localID uint16
			fence   []byte
			err     error
		)
		if len(out) == 0 {
			bucket = firstBucket
			localID = firstLocalID
			fence = firstFence
		} else {
			localID, bucket, err = allocLocalID()
			if err != nil {
				return err
			}
			fenceScratch := make([]byte, len(chunkKeys[0]))
			fence, err = storeio.ShortestPrimaryFence(fenceScratch, prevLastKey, chunkKeys[0])
			if err != nil {
				return err
			}
		}
		encoded, err := encodeColumnarLeavesFitting(
			chunkKeys, chunkBatch, splitBatch,
			storeID, generation,
			bucket, localID, fence,
			allocLocalID, pageScratch, builder,
		)
		if err != nil {
			return err
		}
		out = append(out, encoded...)
		prevLastKey = append(prevLastKey[:0], chunkKeys[len(chunkKeys)-1]...)
		chunkKeys = chunkKeys[:0]
		chunkBatch.ResetSchemaFrom(newBatch)
		return nil
	}

	chunkKeys = chunkKeys[:0]
	chunkBatch.ResetSchemaFrom(newBatch)
	i, j := 0, 0
	for i < len(oldKeys) || j < len(newKeys) {
		if chunkBatch.Rows == columnbatch.MaxBatchRows {
			if err := flushChunk(); err != nil {
				return nil, 0, err
			}
		}
		takeOld := false
		takeNew := false
		if i < len(oldKeys) && j < len(newKeys) {
			cmp := bytes.Compare(oldKeys[i], newKeys[j])
			if cmp < 0 {
				takeOld = true
			} else if cmp > 0 {
				takeNew = true
				inserted++
			} else {
				// Update existing key in place (replacement).
				takeNew = true
				i++
			}
		} else if i < len(oldKeys) {
			takeOld = true
		} else {
			takeNew = true
			inserted++
		}
		if takeOld {
			chunkKeys = append(chunkKeys, oldKeys[i])
			if err := chunkBatch.AppendRowFrom(oldBatch, i); err != nil {
				return nil, 0, err
			}
			i++
		} else if takeNew {
			chunkKeys = append(chunkKeys, newKeys[j])
			if err := chunkBatch.AppendRowFrom(newBatch, newOrder[j]); err != nil {
				return nil, 0, err
			}
			j++
		}
	}
	if err := flushChunk(); err != nil {
		return nil, 0, err
	}
	return out, inserted, nil
}

// encodeColumnarLeavesFitting encodes (keys, batch) into 1 or more <= 64 KiB
// "VCSB" leaf page images. The first leaf inherits firstBucket/firstLocalID/firstFence;
// any split right-hand leaves allocate fresh localIDs and compute shortest fences.
func encodeColumnarLeavesFitting(
	keys [][]byte,
	batch *columnbatch.Batch,
	splitBatch *columnbatch.Batch,
	storeID [16]byte,
	generation uint64,
	firstBucket storeio.BucketID,
	firstLocalID uint16,
	firstFence []byte,
	allocLocalID func() (uint16, storeio.BucketID, error),
	pageScratch []byte,
	builder *storeio.ColumnarPrimaryLeafBuilder,
) ([]columnarEncodedLeaf, error) {
	// Fast path: try encoding all rows into a single leaf.
	page, err := storeio.EncodeBestColumnarPrimaryLeaf(
		pageScratch,
		storeio.CommonPrimaryLeafHeader{
			StoreID:    storeID,
			Generation: generation,
			Bucket:     firstBucket,
		},
		keys, batch, builder,
	)
	if err == nil {
		img := make([]byte, len(page))
		copy(img, page)
		return []columnarEncodedLeaf{{
			bucket:  firstBucket,
			localID: firstLocalID,
			fence:   firstFence,
			image:   img,
		}}, nil
	}
	if !errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		return nil, err
	}
	if len(keys) <= 1 {
		return nil, storeio.ErrCommonPrimaryLeafFull
	}

	// Greedily pack maximal prefixes that fit within 64 KiB using binary search.
	var out []columnarEncodedLeaf
	start := 0
	for start < len(keys) {
		lo, hi := 1, len(keys)-start
		bestCount := 0
		var bestPage []byte
		for lo <= hi {
			mid := lo + (hi-lo)/2
			if err := batch.SliceRowsInto(splitBatch, start, start+mid); err != nil {
				return nil, err
			}
			var bucket storeio.BucketID
			if len(out) == 0 {
				bucket = firstBucket
			} else {
				// Use firstBucket temporarily for sizing; we'll re-header with
				// the real bucket once the split point is finalized.
				bucket = firstBucket
			}
			p, encErr := storeio.EncodeBestColumnarPrimaryLeaf(
				pageScratch,
				storeio.CommonPrimaryLeafHeader{
					StoreID:    storeID,
					Generation: generation,
					Bucket:     bucket,
				},
				keys[start:start+mid], splitBatch, builder,
			)
			if encErr == nil {
				bestCount = mid
				bestPage = p
				lo = mid + 1
			} else if errors.Is(encErr, storeio.ErrCommonPrimaryLeafFull) {
				hi = mid - 1
			} else {
				return nil, encErr
			}
		}
		if bestCount == 0 {
			return nil, storeio.ErrCommonPrimaryLeafFull
		}

		var (
			bucket  storeio.BucketID
			localID uint16
			fence   []byte
		)
		if len(out) == 0 {
			bucket = firstBucket
			localID = firstLocalID
			fence = firstFence
			// bestPage may have been overwritten by a failed larger probe;
			// re-encode the exact winning slice if needed.
			if err := batch.SliceRowsInto(splitBatch, start, start+bestCount); err != nil {
				return nil, err
			}
			bestPage, err = storeio.EncodeBestColumnarPrimaryLeaf(
				pageScratch,
				storeio.CommonPrimaryLeafHeader{
					StoreID:    storeID,
					Generation: generation,
					Bucket:     bucket,
				},
				keys[start:start+bestCount], splitBatch, builder,
			)
			if err != nil {
				return nil, err
			}
		} else {
			localID, bucket, err = allocLocalID()
			if err != nil {
				return nil, err
			}
			fenceScratch := make([]byte, len(keys[start]))
			fence, err = storeio.ShortestPrimaryFence(fenceScratch, keys[start-1], keys[start])
			if err != nil {
				return nil, err
			}
			if err := batch.SliceRowsInto(splitBatch, start, start+bestCount); err != nil {
				return nil, err
			}
			bestPage, err = storeio.EncodeBestColumnarPrimaryLeaf(
				pageScratch,
				storeio.CommonPrimaryLeafHeader{
					StoreID:    storeID,
					Generation: generation,
					Bucket:     bucket,
				},
				keys[start:start+bestCount], splitBatch, builder,
			)
			if err != nil {
				return nil, err
			}
		}
		img := make([]byte, len(bestPage))
		copy(img, bestPage)
		out = append(out, columnarEncodedLeaf{
			bucket:  bucket,
			localID: localID,
			fence:   fence,
			image:   img,
		})
		start += bestCount
	}
	return out, nil
}

// DeleteColumnarKeys removes the specified keys from a "VCSB" columnar
// collection via COW leaf rewrites, retiring emptied leaves into the free log,
// updating DocumentCount, and triggering inline 25% tailReclaim when eligible.
// Returns the number of keys actually deleted.
func (c *Collection) DeleteColumnarKeys(keys [][]byte) (int, error) {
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
		tabletID := path.tablet.TabletID()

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

		deleted, err := c.deleteColumnarTabletLocked(state, &path, sortedKeys[idx:endIdx])
		path.Release()
		if err != nil {
			return totalDeleted, err
		}
		totalDeleted += deleted
		idx = endIdx
	}

	if totalDeleted > 0 {
		c.reclaimTrailingSpaceLocked()
	}
	return totalDeleted, nil
}

func (c *Collection) deleteColumnarTabletLocked(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	delKeys [][]byte,
) (int, error) {
	current, err := c.enumerateTabletLeaves(&path.tablet)
	if err != nil {
		return 0, err
	}
	if len(current) == 0 {
		return 0, storeio.ErrSegmentedTabletRouterCorrupt
	}
	tabletID := path.tablet.TabletID()
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return 0, storeio.ErrGenerationOrder
	}

	usedLocal := make([]bool, storeio.TabletLocalIdentityLocalCount)
	for _, leaf := range current {
		if int(leaf.localID) < len(usedLocal) {
			usedLocal[leaf.localID] = true
		}
	}
	allocLocalID := func() (uint16, storeio.BucketID, error) {
		for id := range usedLocal {
			if !usedLocal[id] {
				usedLocal[id] = true
				bucketU, ok := storeio.MakeTabletLocalIdentityBucket(tabletID, uint32(id))
				if !ok {
					return 0, 0, storeio.ErrSegmentedTabletRouterCorrupt
				}
				return uint16(id), storeio.BucketID(bucketU), nil
			}
		}
		return 0, 0, ErrPrimaryMacroSplitRequired
	}

	type leafRange struct{ start, end int }
	ranges := make([]leafRange, len(current))
	kIdx := 0
	for lIdx := range current {
		ranges[lIdx].start = kIdx
		var nextFence []byte
		if lIdx+1 < len(current) {
			nextFence = current[lIdx+1].fence
		}
		for kIdx < len(delKeys) {
			if nextFence != nil && bytes.Compare(delKeys[kIdx], nextFence) >= 0 {
				break
			}
			kIdx++
		}
		ranges[lIdx].end = kIdx
	}

	var builder storeio.ColumnarPrimaryLeafBuilder
	pageScratch := make([]byte, storeio.CommonPrimaryLeafMaxExtentBytes)
	existingBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(existingBatch)
	keptBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(keptBatch)
	splitBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(splitBatch)

	var (
		existingKeys  [][]byte
		existingArena []byte
		keptKeys      [][]byte
		totalDeleted  int
		retiredLeaves []storeio.PageRef
		newLeaves     []storeio.SegmentedTabletRouterLeaf
		stagedImages  []columnarEncodedLeaf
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
		page := lease.Page()
		cls := storeio.PrimaryLeafClass(page)
		if cls == storeio.CommonPrimaryLeafCompact {
			stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
				lease.Header(), lease.Payload(), c.storeID, leaf.bucket,
			)
			lease.Release()
			if !ok {
				return 0, storeio.ErrCommonPrimaryLeafCorrupt
			}
			if stripe.Len() == 0 {
				newLeaves = append(newLeaves, storeio.SegmentedTabletRouterLeaf{
					LocalID: leaf.localID,
					Fence:   leaf.fence,
					Ref:     leaf.ref,
				})
				continue
			}
			return 0, ErrColumnarLeafMismatch
		}
		if cls != storeio.CommonPrimaryLeafColumnar {
			lease.Release()
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
			lease.Header(), lease.Payload(), c.storeID, leaf.bucket,
		)
		if !ok {
			lease.Release()
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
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

		var kOK bool
		existingKeys, existingArena, kOK = view.DecodeKeysInto(existingKeys, existingArena)
		if !kOK {
			lease.Release()
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if err := view.DecodeInto(existingBatch); err != nil {
			lease.Release()
			return 0, err
		}
		lease.Release()

		// Filter out deleted keys.
		keptKeys = keptKeys[:0]
		keptBatch.ResetSchemaFrom(existingBatch)
		d := r.start
		leafDeleted := 0
		for row := range existingKeys {
			for d < r.end && bytes.Compare(delKeys[d], existingKeys[row]) < 0 {
				d++
			}
			if d < r.end && bytes.Equal(delKeys[d], existingKeys[row]) {
				leafDeleted++
				d++
				continue
			}
			keptKeys = append(keptKeys, existingKeys[row])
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
			allocLocalID, pageScratch, &builder,
		)
		if err != nil {
			return 0, err
		}
		for _, enc := range encoded {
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
			pageScratch,
			storeio.CommonPrimaryLeafHeader{
				StoreID:    c.storeID,
				Generation: generation,
				Bucket:     current[0].bucket,
			},
			nil, emptyBatch, &builder,
		)
		if err != nil {
			return 0, err
		}
		img := make([]byte, len(encPage))
		copy(img, encPage)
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

	err = c.commitPrimaryStructuralWithCountDelta(
		state, path, structuralEmptyReclaim, -int64(totalDeleted),
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf,
			[]storeio.PageRef,
			*primaryLocalizedLeafSplit,
			error,
		) {
			stagedIdx := 0
			for i := range newLeaves {
				if newLeaves[i].Ref != (storeio.PageRef{}) {
					continue
				}
				enc := stagedImages[stagedIdx]
				stagedIdx++
				logicalID, ok := storeio.CommonPrimaryLeafLogicalID(enc.bucket)
				if !ok {
					return nil, nil, nil, storeio.ErrCommonPrimaryLeafCorrupt
				}
				txPage, err := tx.Allocate(
					storeio.PagePrimaryLeaf, uint32(len(enc.image)), logicalID,
				)
				if err != nil {
					return nil, nil, nil, err
				}
				copy(txPage.Bytes(), enc.image)
				if err := txPage.Stage(); err != nil {
					return nil, nil, nil, err
				}
				newLeaves[i].Ref = txPage.Ref()
			}
			return newLeaves, retiredLeaves, nil, nil
		},
	)
	if err != nil {
		return 0, err
	}
	return totalDeleted, nil
}

var errColumnarDetected = errors.New("columnar detected")

func (c *Collection) snapshotIsColumnar(state *fileStoreState) (bool, error) {
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, nil
	}
	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		cls := storeio.PrimaryLeafClass(lease.Page())
		lease.Release()
		if cls == storeio.CommonPrimaryLeafColumnar {
			return errColumnarDetected
		}
		return nil
	})
	if errors.Is(err, errColumnarDetected) {
		return true, nil
	}
	return false, err
}

func (c *Collection) buildColumnarOnlineCompactionPrimary(
	state *fileStoreState,
	sink storeio.PrimaryGraphBuildSink,
) (storeio.PageRef, uint64, error) {
	colBuilder, err := storeio.NewColumnarPrimaryGraphStreamBuilder(sink)
	if err != nil {
		return storeio.PageRef{}, 0, err
	}
	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	var (
		docs       uint64
		lastKeyBuf [storeio.CommonPrimaryLeafMaxKeyBytes]byte
	)
	err = c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		defer lease.Release()
		page := lease.Page()
		cls := storeio.PrimaryLeafClass(page)
		if cls == storeio.CommonPrimaryLeafCompact {
			stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
				lease.Header(), lease.Payload(), c.storeID, route.Bucket,
			)
			if !ok {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			if stripe.Len() == 0 {
				return nil
			}
			return ErrColumnarLeafMismatch
		}
		if cls != storeio.CommonPrimaryLeafColumnar {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
			lease.Header(), lease.Payload(), c.storeID, route.Bucket,
		)
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		if view.Len() == 0 {
			return nil
		}
		firstKey, ok := view.FirstKey()
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		lastKey, ok := view.AppendKey(lastKeyBuf[:0], view.Len()-1)
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		if err := colBuilder.StageRawLeaf(page, firstKey, lastKey, uint64(view.Len())); err != nil {
			return err
		}
		docs += uint64(view.Len())
		return nil
	})
	if err != nil {
		return storeio.PageRef{}, 0, err
	}
	if docs == 0 {
		return storeio.PageRef{}, 0, storeio.ErrInvalidWrite
	}
	root, err := colBuilder.Finish()
	if err != nil {
		return storeio.PageRef{}, 0, err
	}
	return root, docs, nil
}
