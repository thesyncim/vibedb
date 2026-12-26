package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// ErrColumnarLeafMismatch reports an attempt to run a direct "VCSB" columnar
// operation against a table containing non-empty "VCS1" document leaves.
var ErrColumnarLeafMismatch = errors.New("vibedb: table contains non-columnar primary leaves")

// ErrColumnarSchemaMismatch reports an attempt to upsert rows whose column
// count or column types disagree with existing "VCSB" leaves in the table.
var ErrColumnarSchemaMismatch = errors.New("vibedb: columnar batch schema mismatch")

// ScanColumnarInto streams every non-empty "VCSB" columnar primary leaf in
// sorted primary-key order, decoding ONLY the requested column indices
// (cols == nil for all columns; non-nil empty []int{} for row-count-only)
// directly into the reusable dst batch (0 allocs/op warm!), and invokes fn(dst)
// for each leaf.
//
// Reads observe an immutable generation pinned for the duration of the call
// (snapshot isolation). Zero JSON encoding or decoding is performed.
func (c *Table) ScanColumnarInto(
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
	if c.overlay().hasPending() {
		return ErrColumnarLeafMismatch
	}
	if state, epoch, ok := c.enterPhysicalReadEpoch(); ok {
		defer epoch.Exit()
		if state.root.PrimaryRoot == (storeio.PageRef{}) {
			return nil
		}
		return c.scanColumnarAtState(state, cols, dst, nil, fn)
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
	return s.ScanColumnarKeysInto(cols, dst, nil, fn)
}

// ColumnarKeys holds the physical primary keys of one decoded leaf. Keys
// correspond to dst rows and are borrowed only during the scan callback.
type ColumnarKeys struct {
	Keys  [][]byte
	arena []byte
}

// Reset drops large key storage between scans.
func (k *ColumnarKeys) Reset() {
	if cap(k.arena) > 64<<10 || cap(k.Keys) > 2048 {
		*k = ColumnarKeys{}
		return
	}
	clear(k.Keys[:cap(k.Keys)])
	k.Keys = k.Keys[:0]
	k.arena = k.arena[:0]
}

// ScanColumnarKeysInto also decodes the physical primary keys when keys is
// non-nil. This lets transaction scans test visibility before encoding a row.
func (s *Snapshot) ScanColumnarKeysInto(
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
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
	if gen := s.state.root.Generation; gen != 0 && s.collection.nonColumnarGen.Load() == gen {
		return ErrColumnarLeafMismatch
	}
	return s.collection.scanColumnarAtState(s.state, cols, dst, keys, fn)
}

// ScanColumnarParallel streams every non-empty "VCSB" columnar primary leaf in
// this Snapshot's pinned generation across up to workers concurrent goroutines,
// decoding ONLY the requested column indices into per-worker pooled batches and
// invoking fn(workerID, batch). Leaves are dynamically load-balanced in small
// chunks; order across workers is unspecified. When workers <= 1 or the
// table has at most 1 leaf, it executes inline on the caller's goroutine
// with zero goroutine spawn overhead.
func (s *Snapshot) ScanColumnarParallel(
	workers int,
	cols []int,
	fn func(worker int, batch *columnbatch.Batch) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil {
		return nil
	}
	if s.state.root.PrimaryRoot == (storeio.PageRef{}) {
		return nil
	}
	if gen := s.state.root.Generation; gen != 0 && s.collection.nonColumnarGen.Load() == gen {
		return ErrColumnarLeafMismatch
	}
	if workers <= 1 {
		dst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(dst)
		return s.collection.scanColumnarAtState(s.state, cols, dst, nil, func(b *columnbatch.Batch) error {
			return fn(0, b)
		})
	}
	c := s.collection
	state := s.state
	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	var (
		residentRoutes []storeio.ResidentPrimaryRoute
		catalogRoutes  []storeio.SegmentedTabletRouterRoute
		router         = c.primaryRouter.Load()
		useRouter      bool
	)
	if router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
		n := router.Len()
		candidate := make([]storeio.ResidentPrimaryRoute, 0, n)
		allCurrent := true
		for rank := 0; rank < n; rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			if route.Ref.Generation > state.root.Generation {
				allCurrent = false
				break
			}
			candidate = append(candidate, route)
		}
		if allCurrent && router.Generation() == state.root.Generation {
			residentRoutes = candidate
			useRouter = true
		}
	}
	if !useRouter {
		if err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
			catalogRoutes = append(catalogRoutes, route)
			return nil
		}); err != nil {
			return err
		}
	}
	totalRoutes := len(catalogRoutes)
	if useRouter {
		totalRoutes = len(residentRoutes)
	}
	if totalRoutes == 0 {
		return nil
	}
	decodeAt := func(idx int, dst *columnbatch.Batch, cb func(*columnbatch.Batch) error) error {
		if useRouter {
			_, err := c.decodeColumnarResidentRoute(router, residentRoutes[idx], cols, dst, nil, cb)
			return err
		}
		_, err := c.decodeColumnarLeafRoute(catalogRoutes[idx], cols, dst, nil, cb)
		return err
	}
	if totalRoutes == 1 {
		dst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(dst)
		return decodeAt(0, dst, func(b *columnbatch.Batch) error {
			return fn(0, b)
		})
	}
	if workers > totalRoutes {
		workers = totalRoutes
	}
	const chunkLeaves = 4
	var (
		nextIdx  atomic.Int64
		stopFlag atomic.Bool
		errMu    sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		stopFlag.Store(true)
	}
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		workerID := w
		go func() {
			defer wg.Done()
			dst := columnbatch.GetBatch()
			defer columnbatch.PutBatch(dst)
			for !stopFlag.Load() {
				start := int(nextIdx.Add(chunkLeaves) - chunkLeaves)
				if start >= totalRoutes {
					return
				}
				end := min(start+chunkLeaves, totalRoutes)
				for i := start; i < end; i++ {
					if stopFlag.Load() {
						return
					}
					err := decodeAt(i, dst, func(b *columnbatch.Batch) error {
						return fn(workerID, b)
					})
					if err != nil {
						recordErr(err)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}

func (c *Table) decodeColumnarResidentRoute(
	router *storeio.ResidentPrimaryRouter,
	route storeio.ResidentPrimaryRoute,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(*columnbatch.Batch) error,
) (bool, error) {
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return false, err
	}
	return c.decodeColumnarLeafLease(&lease, route.Bucket, cols, dst, keys, fn)
}

func (c *Table) decodeColumnarLeafRoute(
	route storeio.SegmentedTabletRouterRoute,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(*columnbatch.Batch) error,
) (bool, error) {
	lease, err := c.cache.Acquire(route.Ref)
	if err != nil {
		return false, err
	}
	return c.decodeColumnarLeafLease(&lease, route.Bucket, cols, dst, keys, fn)
}

func (c *Table) decodeColumnarLeafLease(
	lease *storeio.PageLease,
	bucket storeio.BucketID,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(*columnbatch.Batch) error,
) (bool, error) {
	payload := lease.Payload()
	cls := storeio.PrimaryLeafClassPayload(payload)
	if cls == storeio.CommonPrimaryLeafCompact {
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), payload, c.storeID, bucket,
		)
		lease.Release()
		if !ok {
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if stripe.Len() == 0 {
			return false, nil
		}
		return false, ErrColumnarLeafMismatch
	}
	if cls != storeio.CommonPrimaryLeafColumnar {
		lease.Release()
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
		lease.Header(), payload, c.storeID, bucket,
	)
	if !ok {
		lease.Release()
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if view.Len() == 0 {
		lease.Release()
		return false, nil
	}
	if view.HasStripeOverflow() || view.HasKeysOverflow() || view.Len() > columnbatch.MaxBatchRows {
		state := c.state.Load()
		if err := c.streamWideColumnarLeafChunks(lease, &view, cols, dst, keys, state, fn); err != nil {
			return false, err
		}
		return true, nil
	}
	if keys != nil {
		keys.Keys, keys.arena, ok = view.DecodeKeysInto(keys.Keys, keys.arena)
		if !ok {
			lease.Release()
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	err := view.DecodeProjectedInto(dst, cols)
	lease.Release()
	if err != nil {
		return false, err
	}
	return true, fn(dst)
}

func (c *Table) scanColumnarAtState(
	state *fileStoreState,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(*columnbatch.Batch) error,
) error {
	if gen := state.root.Generation; gen != 0 && c.nonColumnarGen.Load() == gen {
		return ErrColumnarLeafMismatch
	}
	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	sawColumnar := false
	if router := c.primaryRouter.Load(); router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
		n := router.Len()
		for rank := 0; rank < n; rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			if route.Ref.Generation <= state.root.Generation {
				emitted, err := c.decodeColumnarResidentRoute(router, route, cols, dst, keys, fn)
				if emitted {
					sawColumnar = true
				}
				if err != nil {
					if !sawColumnar && errors.Is(err, ErrColumnarLeafMismatch) && state.root.Generation != 0 {
						c.nonColumnarGen.Store(state.root.Generation)
					}
					return err
				}
				continue
			}
			// A concurrent writer updated this shared cell after our snapshot
			// cut; resolve this rank's exact immutable leaf from state's root
			// using the router's immutable floor key.
			_, floor, floorOK := router.ResolveBucketFloor(route.Bucket)
			if !floorOK {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			rootedRoute, err := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, floor)
			if err != nil {
				return err
			}
			emitted, err := c.decodeColumnarLeafRoute(rootedRoute, cols, dst, keys, fn)
			if emitted {
				sawColumnar = true
			}
			if err != nil {
				if !sawColumnar && errors.Is(err, ErrColumnarLeafMismatch) && state.root.Generation != 0 {
					c.nonColumnarGen.Store(state.root.Generation)
				}
				return err
			}
		}
		return nil
	}
	err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		emitted, err := c.decodeColumnarLeafRoute(route, cols, dst, keys, fn)
		if emitted {
			sawColumnar = true
		}
		return err
	})
	if !sawColumnar && errors.Is(err, ErrColumnarLeafMismatch) && state.root.Generation != 0 {
		c.nonColumnarGen.Store(state.root.Generation)
	}
	return err
}

// maxPrimaryCatalogDepth bounds the global tablet catalog hierarchy (Root ->
// Branch -> Leaf). Any walk exceeding this bound or violating strict monotonic
// level descent fails closed with ErrGlobalTabletCatalogCorrupt rather than
// infinite-looping or overflowing the stack on a cyclic corrupt page.
const maxPrimaryCatalogDepth = 3

func (c *Table) walkPrimaryCatalogLeaves(
	rootRef storeio.PageRef,
	catBounds storeio.GlobalTabletCatalogBounds,
	visit func(storeio.SegmentedTabletRouterRoute) error,
) error {
	return c.walkPrimaryCatalogLeavesBounded(rootRef, catBounds, 0, false, 0, 0, visit)
}

func (c *Table) walkPrimaryCatalogLeavesBounded(
	nodeRef storeio.PageRef,
	catBounds storeio.GlobalTabletCatalogBounds,
	depth int,
	hasParent bool,
	parentLevel storeio.GlobalTabletCatalogNodeLevel,
	expectedLevel storeio.GlobalTabletCatalogNodeLevel,
	visit func(storeio.SegmentedTabletRouterRoute) error,
) error {
	if depth >= maxPrimaryCatalogDepth {
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	if nodeRef.Kind == storeio.PagePrimaryLeaf {
		if depth != 0 {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		return visit(storeio.SegmentedTabletRouterRoute{
			Bucket: storeio.BucketID(bucketU),
			Ref:    nodeRef,
		})
	}
	if nodeRef.Kind != storeio.PagePrimaryCatalog {
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	lease, err := c.cache.Acquire(nodeRef)
	if err != nil {
		return err
	}
	node, ok := storeio.AdmittedCachedGlobalTabletCatalogNode(lease.Header(), lease.Payload(), catBounds)
	if !ok {
		lease.Release()
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	level := node.Level()
	if hasParent && (level >= parentLevel || level != expectedLevel) {
		lease.Release()
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	if level == storeio.GlobalTabletCatalogLeaf {
		err = c.walkPrimaryCatalogLeafNode(&node, catBounds, visit)
		lease.Release()
		return err
	}
	childLevel := node.ChildLevel()
	if childLevel >= level {
		lease.Release()
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	// Branch or root node: iterate child catalog nodes.
	cursor := node.LowerBound(nil)
	for {
		childRoute, ok := cursor.Route()
		if !ok || childRoute.Ref == (storeio.PageRef{}) ||
			childRoute.Ref == nodeRef || childRoute.Ref.Offset == nodeRef.Offset ||
			childRoute.Ref.Kind != storeio.PagePrimaryCatalog {
			lease.Release()
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		if err := c.walkPrimaryCatalogLeavesBounded(
			childRoute.Ref, catBounds, depth+1, true, level, childLevel, visit,
		); err != nil {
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

func (c *Table) walkPrimaryCatalogLeafNode(
	leaf *storeio.GlobalTabletCatalogNodeView,
	catBounds storeio.GlobalTabletCatalogBounds,
	visit func(storeio.SegmentedTabletRouterRoute) error,
) error {
	cursor := leaf.LowerBound(nil)
	for {
		tabletRoute, ok := cursor.Route()
		if !ok || tabletRoute.Ref == (storeio.PageRef{}) ||
			tabletRoute.Ref.Kind != storeio.PageTabletRoute {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		tLease, err := c.cache.Acquire(tabletRoute.Ref)
		if err != nil {
			return err
		}
		tablet, ok := storeio.AdmittedCachedGlobalTabletCatalogTabletRoot(tLease.Header(), tLease.Payload(), catBounds)
		if !ok {
			tLease.Release()
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		anchorCount := tablet.AnchorCount()
		for aRank := 0; aRank < anchorCount; aRank++ {
			aRoute, ok := tablet.AnchorAt(aRank)
			if !ok || aRoute.Ref == (storeio.PageRef{}) ||
				aRoute.Ref.Kind != storeio.PagePrimaryAnchor {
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
// table using O(log N) routing + O(log N) zero-alloc restart-anchor
// FindKey, then decodes ONLY the requested column indices (cols == nil for all
// columns) for the matched row into dst (dst.Rows == 1 on hit).
func (c *Table) GetColumnarInto(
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
	if c.overlay().hasPending() {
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

func (c *Table) getColumnarAtState(
	state *fileStoreState,
	key []byte,
	cols []int,
	dst *columnbatch.Batch,
) (bool, error) {
	var (
		lease  storeio.PageLease
		bucket storeio.BucketID
		routed bool
		err    error
	)
	if router := c.primaryRouter.Load(); router != nil && router.Generation() == state.root.Generation {
		resRoute, ok := router.Route(key)
		if !ok {
			return false, fmt.Errorf("%w: resident primary route", storeio.ErrSegmentedTabletRouterCorrupt)
		}
		if router.Generation() == state.root.Generation && resRoute.Ref.Generation <= state.root.Generation {
			lease, err = router.AcquireLeaf(c.cache, resRoute)
			if err != nil {
				return false, err
			}
			bucket = resRoute.Bucket
			routed = true
		}
	}
	if !routed {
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
		lease, err = c.cache.Acquire(route.Ref)
		if err != nil {
			return false, err
		}
		bucket = route.Bucket
	}
	defer lease.Release()

	payload := lease.Payload()
	cls := storeio.PrimaryLeafClassPayload(payload)
	if cls == storeio.CommonPrimaryLeafCompact {
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), payload, c.storeID, bucket,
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
		lease.Header(), payload, c.storeID, bucket,
	)
	if !ok {
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if view.HasStripeOverflow() || view.HasKeysOverflow() || view.Len() > columnbatch.MaxBatchRows {
		hasStripeOv := view.HasStripeOverflow()
		sHead := view.StripeOverflowHead()
		sTotal := view.StripeTotalBytes()
		var inlineStripe []byte
		if !hasStripeOv {
			inlineStripe = bytes.Clone(view.InlineStripe())
		}
		hasKeysOv := view.HasKeysOverflow()
		kHead := view.KeyOverflowHead()
		kTotal := view.KeyBlockTotalBytes()
		rows := view.Len()
		var (
			rowIdx int
			found  bool
		)
		if !hasKeysOv {
			rowIdx, found = view.FindKey(key)
		} else {
			if fk, ok := view.FirstKey(); ok && bytes.Compare(key, fk) < 0 {
				return false, nil
			}
			if lk, ok := view.ExtLastKey(); ok && bytes.Compare(key, lk) > 0 {
				return false, nil
			}
		}
		lease.Release()
		if hasKeysOv {
			keyBuf, err := c.readColumnarOverflowChainInto(nil, kHead, kTotal, state)
			if err != nil {
				return false, err
			}
			keys, _, ok := storeio.DecodeKeyBlockInto(keyBuf, rows, nil, nil)
			if !ok {
				return false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			rowIdx, found = sort.Find(len(keys), func(i int) int { return bytes.Compare(key, keys[i]) })
		}
		if !found {
			return false, nil
		}
		stripe := inlineStripe
		if hasStripeOv {
			var err error
			stripe, err = c.readColumnarOverflowChainInto(nil, sHead, sTotal, state)
			if err != nil {
				return false, err
			}
		}
		if err := columnbatch.DecodeWideStripeChunkInto(dst, stripe, rowIdx, 1, cols); err != nil {
			return false, err
		}
		return true, nil
	}
	rowIdx, found := view.FindKey(key)
	if !found {
		return false, nil
	}
	if err := view.DecodeRowProjectedInto(dst, rowIdx, cols); err != nil {
		return false, err
	}
	return true, nil
}

func (c *Table) routeKeyInPrimaryRoot(
	rootRef storeio.PageRef,
	catBounds storeio.GlobalTabletCatalogBounds,
	key []byte,
) (storeio.SegmentedTabletRouterRoute, error) {
	if rootRef.Kind == storeio.PagePrimaryLeaf {
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		return storeio.SegmentedTabletRouterRoute{
			Bucket: storeio.BucketID(bucketU),
			Ref:    rootRef,
		}, nil
	}
	if rootRef.Kind != storeio.PagePrimaryCatalog {
		return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
	}
	curRef := rootRef
	var prevLevel, expectedLevel storeio.GlobalTabletCatalogNodeLevel
	for depth := 0; depth < maxPrimaryCatalogDepth; depth++ {
		lease, err := c.cache.Acquire(curRef)
		if err != nil {
			return storeio.SegmentedTabletRouterRoute{}, err
		}
		node, ok := storeio.AdmittedCachedGlobalTabletCatalogNode(lease.Header(), lease.Payload(), catBounds)
		if !ok {
			lease.Release()
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		level := node.Level()
		if depth > 0 && (level >= prevLevel || level != expectedLevel) {
			lease.Release()
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		child := node.Route(key)
		childLevel := node.ChildLevel()
		lease.Release()
		if child.Ref == (storeio.PageRef{}) {
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		if level != storeio.GlobalTabletCatalogLeaf {
			if childLevel >= level || child.Ref == curRef ||
				child.Ref.Offset == curRef.Offset || child.Ref.Kind != storeio.PagePrimaryCatalog {
				return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
			}
			prevLevel = level
			expectedLevel = childLevel
			curRef = child.Ref
			continue
		}
		if child.Ref.Kind != storeio.PageTabletRoute {
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		tLease, err := c.cache.Acquire(child.Ref)
		if err != nil {
			return storeio.SegmentedTabletRouterRoute{}, err
		}
		tablet, ok := storeio.AdmittedCachedGlobalTabletCatalogTabletRoot(tLease.Header(), tLease.Payload(), catBounds)
		if !ok {
			tLease.Release()
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		aRoute, ok := tablet.RouteAnchor(key)
		if !ok || aRoute.Ref == (storeio.PageRef{}) || aRoute.Ref.Kind != storeio.PagePrimaryAnchor {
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
	return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
}

// ContainsAnyColumnarKey reports whether any key in keys already exists in this
// "VCSB" columnar table, returning the first matching key found.
// For sorted append-only batches where all keys exceed the table's current
// maximum key, this completes in O(log N) by inspecting only the rightmost leaf.
func (c *Table) ContainsAnyColumnarKey(keys [][]byte) ([]byte, bool, error) {
	if c == nil {
		return nil, false, ErrClosed
	}
	if len(keys) == 0 {
		return nil, false, nil
	}
	if c.overlay().hasPending() {
		return nil, false, ErrColumnarLeafMismatch
	}
	if state, epoch, ok := c.enterPhysicalReadEpoch(); ok {
		defer epoch.Exit()
		if state.root.PrimaryRoot == (storeio.PageRef{}) || state.root.DocumentCount == 0 {
			return nil, false, nil
		}
		return c.containsAnyColumnarKeyAtState(state, keys)
	}
	var snap Snapshot
	if err := c.SnapshotInto(&snap); err != nil {
		return nil, false, err
	}
	defer snap.Close()
	if snap.state.root.PrimaryRoot == (storeio.PageRef{}) || snap.state.root.DocumentCount == 0 {
		return nil, false, nil
	}
	return c.containsAnyColumnarKeyAtState(snap.state, keys)
}

func (c *Table) containsAnyColumnarKeyAtState(
	state *fileStoreState,
	keys [][]byte,
) ([]byte, bool, error) {
	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	router := c.primaryRouter.Load()
	// Fast path: find min(keys) and compare against the table's rightmost
	// leaf's maximum key. For append-only bulk loads this rejects all keys in
	// O(1) via the resident router (or O(log N) rooted walk) + single leaf probe.
	minKey := keys[0]
	for i := 1; i < len(keys); i++ {
		if bytes.Compare(keys[i], minKey) < 0 {
			minKey = keys[i]
		}
	}
	var (
		tailLease  storeio.PageLease
		tailBucket storeio.BucketID
		tailRouted bool
		err        error
	)
	if router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
		resTail, ok := router.RouteAtRank(router.Len() - 1)
		if !ok {
			return nil, false, fmt.Errorf("%w: resident primary tail route", storeio.ErrSegmentedTabletRouterCorrupt)
		}
		if router.Generation() == state.root.Generation && resTail.Ref.Generation <= state.root.Generation {
			tailLease, err = router.AcquireLeaf(c.cache, resTail)
			if err != nil {
				return nil, false, err
			}
			tailBucket = resTail.Bucket
			tailRouted = true
		}
	}
	if !tailRouted {
		var maxProbe [storeio.CommonPrimaryLeafMaxKeyBytes]byte
		for i := range maxProbe {
			maxProbe[i] = 0xff
		}
		tailRoute, err := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, maxProbe[:])
		if err != nil {
			return nil, false, err
		}
		tailLease, err = c.cache.Acquire(tailRoute.Ref)
		if err != nil {
			return nil, false, err
		}
		tailBucket = tailRoute.Bucket
	}
	tailPayload := tailLease.Payload()
	tailCls := storeio.PrimaryLeafClassPayload(tailPayload)
	if tailCls == storeio.CommonPrimaryLeafColumnar {
		tailView, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
			tailLease.Header(), tailPayload, c.storeID, tailBucket,
		)
		if !ok {
			tailLease.Release()
			return nil, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if tailView.Len() > 0 {
			var lastBuf [storeio.CommonPrimaryLeafMaxKeyBytes]byte
			if lastKey, kOK := tailView.AppendKey(lastBuf[:0], tailView.Len()-1); kOK {
				if bytes.Compare(lastKey, minKey) < 0 {
					tailLease.Release()
					return nil, false, nil
				}
			}
		}
	}
	tailLease.Release()

	// General path: check keys leaf-by-leaf.
	var (
		curRef   storeio.PageRef
		hasRoute bool
		lease    storeio.PageLease
		view     storeio.ColumnarPrimaryLeafView
	)
	releaseCur := func() {
		if hasRoute {
			lease.Release()
			lease = storeio.PageLease{}
		}
		hasRoute = false
	}
	defer releaseCur()

	for _, key := range keys {
		if len(key) == 0 || len(key) > c.options.MaxKeyBytes {
			continue
		}
		var (
			nextRef    storeio.PageRef
			nextBucket storeio.BucketID
			resRoute   storeio.ResidentPrimaryRoute
			fromRouter bool
		)
		if router != nil && router.Generation() == state.root.Generation {
			r, ok := router.Route(key)
			if !ok {
				return nil, false, fmt.Errorf("%w: resident primary route", storeio.ErrSegmentedTabletRouterCorrupt)
			}
			if router.Generation() == state.root.Generation && r.Ref.Generation <= state.root.Generation {
				resRoute = r
				nextRef = r.Ref
				nextBucket = r.Bucket
				fromRouter = true
			}
		}
		if !fromRouter {
			route, err := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, key)
			if err != nil {
				return nil, false, err
			}
			nextRef = route.Ref
			nextBucket = route.Bucket
		}
		if !hasRoute || nextRef != curRef {
			releaseCur()
			var l storeio.PageLease
			if fromRouter {
				l, err = router.AcquireLeaf(c.cache, resRoute)
			} else {
				l, err = c.cache.Acquire(nextRef)
			}
			if err != nil {
				return nil, false, err
			}
			payload := l.Payload()
			cls := storeio.PrimaryLeafClassPayload(payload)
			if cls == storeio.CommonPrimaryLeafCompact {
				stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
					l.Header(), payload, c.storeID, nextBucket,
				)
				l.Release()
				if !ok {
					return nil, false, storeio.ErrCommonPrimaryLeafCorrupt
				}
				if stripe.Len() == 0 {
					continue
				}
				return nil, false, ErrColumnarLeafMismatch
			}
			if cls != storeio.CommonPrimaryLeafColumnar {
				l.Release()
				return nil, false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			v, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
				l.Header(), payload, c.storeID, nextBucket,
			)
			if !ok {
				l.Release()
				return nil, false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			lease = l
			view = v
			curRef = nextRef
			hasRoute = true
		}
		if _, found := view.FindKey(key); found {
			return key, true, nil
		}
	}
	return nil, false, nil
}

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
	return c.PutColumnarBatches(keys, []*columnbatch.Batch{batch})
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
	offsets := make([]int, len(batches)+1)
	totalRows := 0
	var schemaBatch *columnbatch.Batch
	for bi, batch := range batches {
		if batch == nil {
			return columnbatch.ErrInvalidBatch
		}
		if batch.Rows > columnbatch.MaxBatchRows {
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
	hintRows := 0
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
			&hintRows,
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

// errColumnarChunkTooLarge signals PutColumnarBatch to halve its current
// per-tablet key chunk rather than macro-splitting an under-filled tablet.
var errColumnarChunkTooLarge = errors.New("vibedb: columnar chunk too large for single tablet transaction")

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

// A tablet rewrite owns one workspace through staging. Encoded leaves and
// fences outlive individual encode attempts and keep their own storage.
type columnarRewrite struct {
	batches                       [3]columnbatch.Batch
	retired                       [8]storeio.PageRef
	leaves                        [8]storeio.SegmentedTabletRouterLeaf
	stagedLeaves, merged, encoded [8]columnarEncodedLeaf
	builder                       storeio.ColumnarPrimaryLeafBuilder
	staged                        []byte
	router                        primaryBatchSplitScratch
	decoded, output               [][]byte
	arena                         []byte
	page                          [storeio.CommonPrimaryLeafMaxExtentBytes]byte
}

var columnarRewrites scratchlease.Pool[columnarRewrite]

func acquireColumnarRewrite() *columnarRewrite {
	if w := columnarRewrites.Get(); w != nil {
		return w
	}
	return new(columnarRewrite)
}

func (w *columnarRewrite) outputKeys(rows int) [][]byte {
	n := min(rows, columnbatch.MaxBatchRows)
	if cap(w.output) < n {
		w.output = make([][]byte, 0, n)
	}
	return w.output[:0]
}

func (w *columnarRewrite) decode(view *storeio.ColumnarPrimaryLeafView) bool {
	if cap(w.decoded) < view.Len() {
		w.decoded = make([][]byte, 0, view.Len())
	}
	var ok bool
	w.decoded, w.arena, ok = view.DecodeKeysInto(w.decoded, w.arena)
	return ok
}

// Keep at most one extent of staged images across calls. A split can
// stage more without invalidating the earlier images before commit.
func (w *columnarRewrite) stage(page []byte) []byte {
	if w.staged == nil {
		w.staged = make([]byte, 0, storeio.CommonPrimaryLeafMaxExtentBytes)
	}
	start := len(w.staged)
	if len(page) > cap(w.staged)-start {
		return bytes.Clone(page)
	}
	w.staged = append(w.staged, page...)
	return w.staged[start:len(w.staged):len(w.staged)]
}

func (w *columnarRewrite) reset() {
	for i := range w.batches {
		w.batches[i].ResetWorkspace(512<<10, i == 0)
	}
	clear(w.leaves[:])
	clear(w.stagedLeaves[:])
	clear(w.merged[:])
	clear(w.encoded[:])
	clear(w.router.leaves)
	w.staged = w.staged[:0]
	// Merge may fill the whole capacity even if the last chunk was empty.
	clear(w.output[:cap(w.output)])
	clear(w.decoded[:cap(w.decoded)])
	w.decoded = w.decoded[:0]
	w.arena = w.arena[:0]
	if cap(w.arena) > 2*storeio.CommonPrimaryLeafMaxExtentBytes {
		w.arena = nil
	}
	w.builder.ResetScratch()
}

func (w *columnarRewrite) release() {
	w.reset()
	columnarRewrites.Put(w)
}

type columnarLeafRange struct{ start, end int }

func initColumnarUsedLocal(current []structuralLeaf) [storeio.TabletLocalIdentityLocalCount / 64]uint64 {
	var used [storeio.TabletLocalIdentityLocalCount / 64]uint64
	for _, leaf := range current {
		if int(leaf.localID) < storeio.TabletLocalIdentityLocalCount {
			used[leaf.localID>>6] |= uint64(1) << (leaf.localID & 63)
		}
	}
	return used
}

func allocColumnarLocalID(
	tabletID uint32,
	usedLocal *[storeio.TabletLocalIdentityLocalCount / 64]uint64,
) (uint16, storeio.BucketID, error) {
	for wi, word := range usedLocal {
		if word == ^uint64(0) {
			continue
		}
		bit := bits.TrailingZeros64(^word)
		usedLocal[wi] |= uint64(1) << bit
		id := uint32(wi*64 + bit)
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(tabletID, id)
		if !ok {
			return 0, 0, storeio.ErrSegmentedTabletRouterCorrupt
		}
		return uint16(id), storeio.BucketID(bucketU), nil
	}
	return 0, 0, ErrPrimaryMacroSplitRequired
}

func partitionColumnarKeysByFence(current []structuralLeaf, keys [][]byte) []columnarLeafRange {
	ranges := make([]columnarLeafRange, len(current))
	kIdx := 0
	for lIdx := range current {
		ranges[lIdx].start = kIdx
		var nextFence []byte
		if lIdx+1 < len(current) {
			nextFence = current[lIdx+1].fence
		}
		for kIdx < len(keys) {
			if nextFence != nil && bytes.Compare(keys[kIdx], nextFence) >= 0 {
				break
			}
			kIdx++
		}
		ranges[lIdx].end = kIdx
	}
	return ranges
}

func (c *Table) putColumnarTabletLocked(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	inKeys [][]byte,
	inOrder columnarOrder,
	inSrc *columnarRowSource,
	hintRows *int,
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
	ranges := partitionColumnarKeysByFence(current, inKeys)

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
		cls := storeio.PrimaryLeafClass(page)
		w.decoded = w.decoded[:0]
		existingBatch.Reset()
		tailAppendNoRewrite := false
		var tailLastKeyBuf [storeio.CommonPrimaryLeafMaxKeyBytes]byte
		var tailLastKey []byte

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
		default:
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}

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
			fenceScratch := make([]byte, len(inKeys[r.start]))
			firstFence, fenceErr := storeio.ShortestPrimaryFence(fenceScratch, tailLastKey, inKeys[r.start])
			if fenceErr != nil {
				return fenceErr
			}
			encoded, inserted, encErr := mergeAndEncodeColumnarLeaf(
				nil, nil,
				inKeys[r.start:r.end], inOrder.from(r.start), inSrc,
				w.outputKeys(len(w.decoded)+(r.end-r.start)), mergedBatch, splitBatch,
				c.storeID, generation,
				firstBucket, firstLocalID, firstFence,
				allocLocalID, w, hintRows,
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
				allocLocalID, w, hintRows,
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
	return stagedLeaves+metadataPages > c.options.maxTransactionPages ||
		retiredLeaves+metadataPages > c.options.MaxRetiredExtents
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
				cls := storeio.PrimaryLeafClass(srcPage)
				if cls != storeio.CommonPrimaryLeafColumnar {
					lease.Release()
					if cls == storeio.CommonPrimaryLeafCompact {
						return nil, nil, nil, ErrColumnarLeafMismatch
					}
					return nil, nil, nil, storeio.ErrCommonPrimaryLeafCorrupt
				}
				if _, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
					lease.Header(), lease.Payload(), c.storeID, source.bucket,
				); !ok {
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

func mergeAndEncodeColumnarLeaf(
	oldKeys [][]byte,
	oldBatch *columnbatch.Batch,
	newKeys [][]byte,
	newOrder columnarOrder,
	inSrc *columnarRowSource,
	chunkKeys [][]byte,
	chunkBatch *columnbatch.Batch,
	splitBatch *columnbatch.Batch,
	storeID [16]byte,
	generation uint64,
	firstBucket storeio.BucketID,
	firstLocalID uint16,
	firstFence []byte,
	allocLocalID func() (uint16, storeio.BucketID, error),
	w *columnarRewrite,
	hintRows *int,
) ([]columnarEncodedLeaf, int, error) {
	out := w.merged[:0]
	var prevLastKey []byte
	inserted := 0

	// emitOneOrAll flushes either a single full leaf (carrying any remainder
	// forward in chunkKeys/chunkBatch when forceAll == false) or all remaining
	// rows (when forceAll == true). Carrying the remainder forward prevents
	// half-empty "runt" leaves whenever a full 64 KiB leaf holds fewer than
	// MaxBatchRows rows.
	flushChunk := func(forceAll bool) error {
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
		if !forceAll {
			enc, consumed, err := encodeOneColumnarLeafFitting(
				chunkKeys, chunkBatch, splitBatch,
				storeID, generation,
				bucket, localID, fence,
				w, hintRows,
			)
			if err != nil {
				return err
			}
			out = append(out, enc)
			prevLastKey = append(prevLastKey[:0], chunkKeys[consumed-1]...)
			if consumed == len(chunkKeys) {
				chunkKeys = chunkKeys[:0]
				chunkBatch.ResetSchemaFrom(inSrc.schema)
				return nil
			}
			rem := len(chunkKeys) - consumed
			copy(chunkKeys[:rem], chunkKeys[consumed:])
			chunkKeys = chunkKeys[:rem]
			if err := chunkBatch.SliceRowsInto(splitBatch, consumed, consumed+rem); err != nil {
				return err
			}
			// Swap remainder from splitBatch back into chunkBatch.
			if err := splitBatch.SliceRowsInto(chunkBatch, 0, rem); err != nil {
				return err
			}
			return nil
		}
		encoded, err := encodeColumnarLeavesFitting(
			chunkKeys, chunkBatch, splitBatch,
			storeID, generation,
			bucket, localID, fence,
			allocLocalID, w, hintRows,
		)
		if err != nil {
			return err
		}
		out = append(out, encoded...)
		// The final flush has no successor that needs a fence.
		chunkKeys = chunkKeys[:0]
		chunkBatch.ResetSchemaFrom(inSrc.schema)
		return nil
	}

	chunkKeys = chunkKeys[:0]
	chunkBatch.ResetSchemaFrom(inSrc.schema)
	i, j := 0, 0
	for i < len(oldKeys) || j < len(newKeys) {
		if chunkBatch.Rows == columnbatch.MaxBatchRows {
			if err := flushChunk(false); err != nil {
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
			if err := inSrc.appendRowTo(chunkBatch, newOrder.row(j)); err != nil {
				return nil, 0, err
			}
			j++
		}
	}
	if err := flushChunk(true); err != nil {
		return nil, 0, err
	}
	return out, inserted, nil
}

// encodeOneColumnarLeafFitting packs a maximal prefix of (keys, batch) into a
// single <= 64 KiB "VCSB" leaf page and returns the encoded leaf and the number
// of rows consumed. Uses hintRows to avoid repeated binary-search encodes on
// uniform bulk streams.
func encodeOneColumnarLeafFitting(
	keys [][]byte,
	batch *columnbatch.Batch,
	splitBatch *columnbatch.Batch,
	storeID [16]byte,
	generation uint64,
	bucket storeio.BucketID,
	localID uint16,
	fence []byte,
	w *columnarRewrite,
	hintRows *int,
) (columnarEncodedLeaf, int, error) {
	hdr := storeio.CommonPrimaryLeafHeader{
		StoreID:    storeID,
		Generation: generation,
		Bucket:     bucket,
	}
	// If we have a hint smaller than len(keys), probe the hint first so steady-state
	// bulk loads pack each 64 KiB leaf in 1-2 encodes instead of ~12.
	lo, hi := 1, len(keys)
	bestCount := 0
	var bestPage []byte
	bestMatchesScratch := false

	if hintRows != nil && *hintRows > 0 && *hintRows < len(keys) {
		cand := *hintRows
		if err := batch.SliceRowsInto(splitBatch, 0, cand); err != nil {
			return columnarEncodedLeaf{}, 0, err
		}
		p, encErr := storeio.EncodeBestColumnarPrimaryLeaf(w.page[:], hdr, keys[:cand], splitBatch, &w.builder)
		if encErr == nil {
			bestCount = cand
			bestPage = p
			bestMatchesScratch = true
			// If this hint already filled a 64 KiB extent, check if a slightly
			// larger probe overflows; if cand+32 overflows, accept cand without
			// full binary search (already >= 97% full).
			probe := min(len(keys), cand+64)
			if len(p) == storeio.CommonPrimaryLeafMaxExtentBytes && probe > cand {
				if err := batch.SliceRowsInto(splitBatch, 0, probe); err != nil {
					return columnarEncodedLeaf{}, 0, err
				}
				p2, err2 := storeio.EncodeBestColumnarPrimaryLeaf(w.page[:], hdr, keys[:probe], splitBatch, &w.builder)
				if errors.Is(err2, storeio.ErrCommonPrimaryLeafFull) {
					bestMatchesScratch = false
					lo = hi + 1 // accept bestCount directly
				} else if err2 == nil {
					bestCount = probe
					bestPage = p2
					bestMatchesScratch = true
					lo = probe + 1
				} else {
					return columnarEncodedLeaf{}, 0, err2
				}
			} else {
				lo = cand + 1
			}
		} else if errors.Is(encErr, storeio.ErrCommonPrimaryLeafFull) {
			hi = cand - 1
		} else {
			return columnarEncodedLeaf{}, 0, encErr
		}
	} else {
		// Try encoding all rows first.
		p, encErr := storeio.EncodeBestColumnarPrimaryLeaf(w.page[:], hdr, keys, batch, &w.builder)
		if encErr == nil {
			img := w.stage(p)
			return columnarEncodedLeaf{
				bucket:  bucket,
				localID: localID,
				fence:   fence,
				image:   img,
			}, len(keys), nil
		}
		if !errors.Is(encErr, storeio.ErrCommonPrimaryLeafFull) {
			return columnarEncodedLeaf{}, 0, encErr
		}
		if len(keys) <= 1 {
			return columnarEncodedLeaf{}, 0, storeio.ErrCommonPrimaryLeafFull
		}
		hi = len(keys) - 1
	}

	for lo <= hi {
		mid := lo + (hi-lo)/2
		if err := batch.SliceRowsInto(splitBatch, 0, mid); err != nil {
			return columnarEncodedLeaf{}, 0, err
		}
		p, encErr := storeio.EncodeBestColumnarPrimaryLeaf(w.page[:], hdr, keys[:mid], splitBatch, &w.builder)
		if encErr == nil {
			bestCount = mid
			bestPage = p
			bestMatchesScratch = true
			lo = mid + 1
		} else if errors.Is(encErr, storeio.ErrCommonPrimaryLeafFull) {
			bestMatchesScratch = false
			hi = mid - 1
		} else {
			return columnarEncodedLeaf{}, 0, encErr
		}
	}
	if bestCount == 0 {
		return columnarEncodedLeaf{}, 0, storeio.ErrCommonPrimaryLeafFull
	}
	if hintRows != nil {
		*hintRows = bestCount
	}
	if !bestMatchesScratch {
		if err := batch.SliceRowsInto(splitBatch, 0, bestCount); err != nil {
			return columnarEncodedLeaf{}, 0, err
		}
		var err error
		bestPage, err = storeio.EncodeBestColumnarPrimaryLeaf(w.page[:], hdr, keys[:bestCount], splitBatch, &w.builder)
		if err != nil {
			return columnarEncodedLeaf{}, 0, err
		}
	}
	img := w.stage(bestPage)
	return columnarEncodedLeaf{
		bucket:  bucket,
		localID: localID,
		fence:   fence,
		image:   img,
	}, bestCount, nil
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
	w *columnarRewrite,
	hintRows *int,
) ([]columnarEncodedLeaf, error) {
	// Fast path: try encoding all rows into a single leaf.
	page, err := storeio.EncodeBestColumnarPrimaryLeaf(
		w.page[:],
		storeio.CommonPrimaryLeafHeader{
			StoreID:    storeID,
			Generation: generation,
			Bucket:     firstBucket,
		},
		keys, batch, &w.builder,
	)
	if err == nil {
		img := w.stage(page)
		w.encoded[0] = columnarEncodedLeaf{
			bucket:  firstBucket,
			localID: firstLocalID,
			fence:   firstFence,
			image:   img,
		}
		return w.encoded[:1], nil
	}
	if !errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		return nil, err
	}
	if len(keys) <= 1 {
		return nil, storeio.ErrCommonPrimaryLeafFull
	}

	// Greedily pack maximal prefixes that fit within 64 KiB.
	out := w.encoded[:0]
	start := 0
	for start < len(keys) {
		var (
			bucket  storeio.BucketID
			localID uint16
			fence   []byte
		)
		if len(out) == 0 {
			bucket = firstBucket
			localID = firstLocalID
			fence = firstFence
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
		}
		// Copy sub-batch into a fresh view when start > 0 because
		// encodeOneColumnarLeafFitting uses splitBatch as its scratch.
		subBatch := batch
		var pooledSub *columnbatch.Batch
		if start > 0 {
			pooledSub = columnbatch.GetBatch()
			if err := batch.SliceRowsInto(pooledSub, start, len(keys)); err != nil {
				columnbatch.PutBatch(pooledSub)
				return nil, err
			}
			subBatch = pooledSub
		}
		enc, consumed, encErr := encodeOneColumnarLeafFitting(
			keys[start:], subBatch, splitBatch,
			storeID, generation,
			bucket, localID, fence,
			w, hintRows,
		)
		if pooledSub != nil {
			columnbatch.PutBatch(pooledSub)
		}
		if encErr != nil {
			return nil, encErr
		}
		out = append(out, enc)
		start += consumed
	}
	return out, nil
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
	ranges := partitionColumnarKeysByFence(current, delKeys)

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
			allocLocalID, w, nil,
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

var errColumnarDetected = errors.New("columnar detected")

func (c *Table) snapshotIsColumnar(state *fileStoreState) (bool, error) {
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

func (c *Table) buildColumnarOnlineCompactionPrimary(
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
		var lastKey []byte
		if view.HasKeysOverflow() {
			lastKey, ok = view.ExtLastKey()
		} else {
			lastKey, ok = view.AppendKey(lastKeyBuf[:0], view.Len()-1)
		}
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		if err := c.stageWideCompactionLeaf(&view, page, firstKey, lastKey, colBuilder, sink, state); err != nil {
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
