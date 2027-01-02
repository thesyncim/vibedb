package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibemem/memlife"
)

var columnarRangeKeysPool = memlife.NewPool(
	func() *ColumnarKeys { return &ColumnarKeys{} },
	func(k *ColumnarKeys) bool {
		if cap(k.arena) > 2<<20 || cap(k.Keys) > 65536 {
			*k = ColumnarKeys{}
			return true
		}
		clear(k.Keys)
		k.Keys = k.Keys[:0]
		k.arena = k.arena[:0]
		return true
	},
)

var errColumnarRangeDone = errors.New("vibedb: columnar range upper bound reached")

func upperBoundColumnarKeys(keys [][]byte, target []byte) int {
	if len(target) == 0 {
		return 0
	}
	lo, hi := 0, len(keys)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(keys[mid], target) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// ScanColumnarRangeInto streams non-empty "VCLF" columnar primary leaves whose
// keys fall within [lower, upper) (or (lower, upper) when lowerExclusive is
// true), decoding ONLY the requested column indices directly into the reusable
// dst batch and invoking fn(dst, startRow, endRow) for each matching slice.
//
// A nil or empty lower/upper slice leaves that side unbounded. When keys is
// non-nil, keys.Keys[startRow:endRow] holds the physical primary keys matching
// dst rows [startRow:endRow) for the duration of the callback.
//
// Any non-nil error returned by fn (including caller sentinel errors for early
// stopping such as LIMIT) is propagated verbatim.
func (c *Table) ScanColumnarRangeInto(
	lower, upper []byte,
	lowerExclusive bool,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(batch *columnbatch.Batch, startRow, endRow int) error,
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
	if len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return nil
	}
	if c.overlay().hasPending() {
		return ErrColumnarLeafMismatch
	}
	if state, epoch, ok := c.enterColumnarPhysicalReadEpoch(); ok {
		defer epoch.Exit()
		if state.root.PrimaryRoot == (storeio.PageRef{}) {
			return nil
		}
		return c.scanColumnarRangeAtState(state, lower, upper, lowerExclusive, cols, dst, keys, fn)
	}
	var snap Snapshot
	if err := c.SnapshotInto(&snap); err != nil {
		return err
	}
	defer snap.Close()
	return snap.ScanColumnarRangeInto(lower, upper, lowerExclusive, cols, dst, keys, fn)
}

// ScanColumnarRangeInto streams matching "VCLF" columnar rows within
// [lower, upper) (or (lower, upper) when lowerExclusive is true) from this
// Snapshot's pinned generation, decoding ONLY cols into dst.
func (s *Snapshot) ScanColumnarRangeInto(
	lower, upper []byte,
	lowerExclusive bool,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(batch *columnbatch.Batch, startRow, endRow int) error,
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
	if len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return nil
	}
	if s.state.root.PrimaryRoot == (storeio.PageRef{}) {
		return nil
	}
	if gen := s.state.root.Generation; gen != 0 && s.collection.nonColumnarGen.Load() == gen {
		return ErrColumnarLeafMismatch
	}
	return s.collection.scanColumnarRangeAtState(s.state, lower, upper, lowerExclusive, cols, dst, keys, fn)
}

func (c *Table) openColumnarRangeRef(
	ref storeio.PageRef,
	bucket storeio.BucketID,
	router *storeio.ResidentPrimaryRouter,
	residentRoute storeio.ResidentPrimaryRoute,
	useRouter bool,
) (view storeio.ColumnarPrimaryLeafView, lease storeio.PageLease, empty bool, err error) {
	if useRouter {
		lease, err = router.AcquireLeaf(c.cache, residentRoute)
	} else {
		lease, err = c.cache.Acquire(ref)
	}
	if err != nil {
		return storeio.ColumnarPrimaryLeafView{}, storeio.PageLease{}, false, err
	}
	view, empty, err = admitColumnarPrimaryLeaf(lease.Header(), lease.Payload(), c.storeID, bucket)
	if err != nil || empty {
		lease.Release()
		return storeio.ColumnarPrimaryLeafView{}, storeio.PageLease{}, empty, err
	}
	return view, lease, false, nil
}

func (c *Table) scanColumnarRangeAtState(
	state *fileStoreState,
	lower, upper []byte,
	lowerExclusive bool,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(batch *columnbatch.Batch, startRow, endRow int) error,
) error {
	if gen := state.root.Generation; gen != 0 && c.nonColumnarGen.Load() == gen {
		return ErrColumnarLeafMismatch
	}
	catBounds := c.primaryCatalogBounds(state)
	sawColumnar := false

	if router := c.primaryRouter.Load(); router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
		n := router.Len()
		startRank := 0
		if len(lower) != 0 {
			startRoute, ok := router.Route(lower)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			startRank = startRoute.Rank()
		}
		for rank := startRank; rank < n; rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			var (
				floor         []byte
				floorOK       bool
				floorResolved bool
			)
			if len(upper) != 0 {
				_, floor, floorOK = router.ResolveBucketFloor(route.Bucket)
				floorResolved = true
				if floorOK && len(floor) > 0 && bytes.Compare(floor, upper) >= 0 {
					break
				}
			}
			var (
				view  storeio.ColumnarPrimaryLeafView
				lease storeio.PageLease
				empty bool
				err   error
			)
			if route.Ref.Generation <= state.root.Generation {
				view, lease, empty, err = c.openColumnarRangeRef(
					route.Ref, route.Bucket, router, route, true,
				)
			} else {
				if !floorResolved {
					_, floor, floorOK = router.ResolveBucketFloor(route.Bucket)
				}
				if !floorOK {
					return storeio.ErrSegmentedTabletRouterCorrupt
				}
				rootedRoute, rErr := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, floor)
				if rErr != nil {
					return rErr
				}
				view, lease, empty, err = c.openColumnarRangeRef(
					rootedRoute.Ref, rootedRoute.Bucket, nil, storeio.ResidentPrimaryRoute{}, false,
				)
			}
			if err != nil {
				return err
			}
			if empty {
				continue
			}
			emitted, done, callErr := c.decodeColumnarRangeView(state, &lease, &view, lower, upper, lowerExclusive, cols, dst, keys, fn)
			if emitted {
				sawColumnar = true
			}
			if callErr != nil {
				if !sawColumnar && errors.Is(callErr, ErrColumnarLeafMismatch) && state.root.Generation != 0 {
					c.nonColumnarGen.Store(state.root.Generation)
				}
				return callErr
			}
			if done {
				break
			}
		}
		return nil
	}

	// Fast single-leaf path avoids catalog walk when no current router is installed.
	if state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
		route, err := singlePrimaryLeafRoute(state.root.PrimaryRoot)
		if err != nil {
			return err
		}
		view, lease, empty, err := c.openColumnarRangeRef(
			route.Ref, route.Bucket, nil, storeio.ResidentPrimaryRoute{}, false,
		)
		if err != nil || empty {
			return err
		}
		emitted, _, callErr := c.decodeColumnarRangeView(state, &lease, &view, lower, upper, lowerExclusive, cols, dst, keys, fn)
		if emitted {
			sawColumnar = true
		}
		if callErr != nil && !sawColumnar && errors.Is(callErr, ErrColumnarLeafMismatch) && state.root.Generation != 0 {
			c.nonColumnarGen.Store(state.root.Generation)
		}
		return callErr
	}

	err := c.walkPrimaryCatalogLeavesFrom(state.root.PrimaryRoot, catBounds, lower, 0, false, 0, 0, func(route storeio.SegmentedTabletRouterRoute) error {
		view, lease, empty, err := c.openColumnarRangeRef(
			route.Ref, route.Bucket, nil, storeio.ResidentPrimaryRoute{}, false,
		)
		if err != nil || empty {
			return err
		}
		emitted, done, callErr := c.decodeColumnarRangeView(state, &lease, &view, lower, upper, lowerExclusive, cols, dst, keys, fn)
		if emitted {
			sawColumnar = true
		}
		if callErr != nil {
			return callErr
		}
		if done {
			return errColumnarRangeDone
		}
		return nil
	})
	if errors.Is(err, errColumnarRangeDone) {
		return nil
	}
	if !sawColumnar && errors.Is(err, ErrColumnarLeafMismatch) && state.root.Generation != 0 {
		c.nonColumnarGen.Store(state.root.Generation)
	}
	return err
}

func (c *Table) walkPrimaryCatalogLeavesFrom(
	nodeRef storeio.PageRef,
	catBounds storeio.GlobalTabletCatalogBounds,
	lower []byte,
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
		route, err := singlePrimaryLeafRoute(nodeRef)
		if err != nil {
			return err
		}
		return visit(route)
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
		err = c.walkPrimaryCatalogLeafNodeFrom(&node, catBounds, lower, visit)
		lease.Release()
		return err
	}
	childLevel := node.ChildLevel()
	if childLevel >= level {
		lease.Release()
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	cursor := node.LowerBound(lower)
	childLower := lower
	for {
		childRoute, ok := cursor.Route()
		if !ok || childRoute.Ref == (storeio.PageRef{}) ||
			childRoute.Ref == nodeRef || childRoute.Ref.Offset == nodeRef.Offset ||
			childRoute.Ref.Kind != storeio.PagePrimaryCatalog {
			lease.Release()
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		if err := c.walkPrimaryCatalogLeavesFrom(
			childRoute.Ref, catBounds, childLower, depth+1, true, level, childLevel, visit,
		); err != nil {
			lease.Release()
			return err
		}
		childLower = nil
		if !cursor.Next() {
			break
		}
	}
	lease.Release()
	return nil
}

func (c *Table) walkPrimaryCatalogLeafNodeFrom(
	leaf *storeio.GlobalTabletCatalogNodeView,
	catBounds storeio.GlobalTabletCatalogBounds,
	lower []byte,
	visit func(storeio.SegmentedTabletRouterRoute) error,
) error {
	cursor := leaf.LowerBound(lower)
	firstTablet := true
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
		startAnchor := 0
		anchorCount := tablet.AnchorCount()
		if firstTablet && len(lower) > 0 {
			if target, ok := tablet.RouteAnchor(lower); ok {
				for r := range anchorCount {
					if ar, aok := tablet.AnchorAt(r); aok && ar.Ref == target.Ref {
						startAnchor = r
						break
					}
				}
			}
		}
		firstTablet = false
		for aRank := startAnchor; aRank < anchorCount; aRank++ {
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

// ordinalBound applies bytewise ordering to an eight-byte big-endian run.
// A prefix falls before its zero extension. A longer key falls after its
// first eight bytes. Clamp before adding one so the last key can be MaxUint64.
func ordinalBound(base uint64, rows int, key []byte, exclusive bool) int {
	var buf [8]byte
	copy(buf[:], key)
	n := binary.BigEndian.Uint64(buf[:])
	if n < base {
		return 0
	}
	diff := n - base
	if diff >= uint64(rows) {
		return rows
	}
	if len(key) > 8 || len(key) == 8 && exclusive {
		diff++
	}
	return int(diff)
}

func ordinalRange(base uint64, rows int, lower, upper []byte, exclusive bool) (start, end int, done bool) {
	if len(lower) > 0 {
		start = ordinalBound(base, rows, lower, exclusive)
	}
	end = rows
	if len(upper) > 0 {
		end = ordinalBound(base, rows, upper, false)
	}
	return start, end, end < rows
}

// fillOrdinals materializes at most the current callback's keys.
func (k *ColumnarKeys) fillOrdinals(base uint64, count int) {
	k.Keys = slices.Grow(k.Keys[:0], count)[:count]
	k.arena = slices.Grow(k.arena[:0], count*8)[:count*8]
	for i := range count {
		key := k.arena[i*8 : i*8+8 : i*8+8]
		binary.BigEndian.PutUint64(key, base+uint64(i))
		k.Keys[i] = key
	}
}

func (k *ColumnarKeys) selectChunk(full [][]byte, base uint64, off, count int) {
	if k == nil {
		return
	}
	if full == nil {
		k.fillOrdinals(base+uint64(off), count)
		return
	}
	k.Keys = full[off : off+count : off+count]
}

func columnarRangeBounds(keys [][]byte, lower, upper []byte, lowerExclusive bool) (startRow, endRow int, done bool) {
	total := len(keys)
	if len(lower) != 0 {
		if lowerExclusive {
			startRow = upperBoundColumnarKeys(keys, lower)
		} else {
			startRow = lowerBoundColumnarKeys(keys, lower)
		}
	}
	endRow = total
	if len(upper) != 0 {
		endRow = lowerBoundColumnarKeys(keys, upper)
		if endRow < total {
			done = true
		}
	}
	return startRow, endRow, done
}

func (c *Table) decodeColumnarRangeView(
	state *fileStoreState,
	lease *storeio.PageLease,
	view *storeio.ColumnarPrimaryLeafView,
	lower, upper []byte,
	lowerExclusive bool,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(batch *columnbatch.Batch, startRow, endRow int) error,
) (emitted bool, done bool, err error) {
	total := view.Len()
	firstKey, ok := view.FirstKey()
	if !ok {
		lease.Release()
		return true, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if len(upper) != 0 && bytes.Compare(firstKey, upper) >= 0 {
		lease.Release()
		return true, true, nil
	}
	var lastKeyBuf [storeio.CommonPrimaryLeafMaxKeyBytes]byte
	lastKey, ok := columnarLeafLastKey(view, lastKeyBuf[:0])
	if !ok {
		lease.Release()
		return true, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if len(lower) != 0 {
		cmp := bytes.Compare(lastKey, lower)
		if cmp < 0 || (lowerExclusive && cmp == 0) {
			lease.Release()
			return true, false, nil
		}
	}

	_, ordinal := view.OrdinalBase()
	if ordinal || view.HasStripeOverflow() || view.HasKeysOverflow() || total > columnbatch.MaxBatchRows {
		done, err := c.streamWideColumnarRangeLease(state, lease, view, lower, upper, lowerExclusive, cols, dst, keys, fn)
		return true, done, err
	}

	// Standard leaf: check whether the whole leaf fits strictly inside [lower, upper).
	allInside := true
	if len(lower) != 0 {
		cmp := bytes.Compare(firstKey, lower)
		if cmp < 0 || (lowerExclusive && cmp == 0) {
			allInside = false
		}
	}
	if len(upper) != 0 && bytes.Compare(lastKey, upper) >= 0 {
		allInside = false
	}

	var (
		startRow = 0
		endRow   = total
	)
	if !allInside || keys != nil {
		kbuf := keys
		if kbuf == nil {
			kbuf = columnarRangeKeysPool.Get()
			defer columnarRangeKeysPool.Put(kbuf)
		}
		kbuf.Keys, kbuf.arena, ok = view.DecodeKeysInto(kbuf.Keys[:0], kbuf.arena[:0])
		if !ok {
			lease.Release()
			return true, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if !allInside {
			startRow, endRow, done = columnarRangeBounds(kbuf.Keys, lower, upper, lowerExclusive)
			if startRow >= endRow {
				lease.Release()
				return true, done, nil
			}
		}
	}

	if err := view.DecodeProjectedInto(dst, cols); err != nil {
		lease.Release()
		return true, false, err
	}
	lease.Release()
	if err := fn(dst, startRow, endRow); err != nil {
		return true, false, err
	}
	return true, done, nil
}

func (c *Table) streamWideColumnarRangeLease(
	state *fileStoreState,
	lease *storeio.PageLease,
	view *storeio.ColumnarPrimaryLeafView,
	lower, upper []byte,
	lowerExclusive bool,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(batch *columnbatch.Batch, startRow, endRow int) error,
) (done bool, err error) {
	total := view.Len()
	hasStripeOv := view.HasStripeOverflow()
	stripe := stripeRef(view)
	hasKeysOv := view.HasKeysOverflow()
	kHead := view.KeyOverflowHead()
	kTotal := view.KeyBlockTotalBytes()

	base, ordinal := view.OrdinalBase()
	kbuf := keys
	if kbuf == nil && !ordinal && !hasKeysOv {
		kbuf = columnarRangeKeysPool.Get()
		defer columnarRangeKeysPool.Put(kbuf)
	}
	var inlineStripe []byte
	if !hasKeysOv && !ordinal {
		var ok bool
		kbuf.Keys, kbuf.arena, ok = view.DecodeKeysInto(kbuf.Keys[:0], kbuf.arena[:0])
		if !ok {
			lease.Release()
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	if !hasStripeOv {
		inlineStripe = view.InlineStripe()
	}

	var inlineStripeBuf *[]byte
	if hasStripeOv || hasKeysOv {
		if !hasStripeOv {
			inlineStripeBuf = columnarInlineStripePool.Get(len(inlineStripe))
			defer columnarInlineStripePool.Put(inlineStripeBuf)
			inlineStripe = append((*inlineStripeBuf)[:0], inlineStripe...)
			*inlineStripeBuf = inlineStripe
		}
		lease.Release()
	} else {
		defer lease.Release()
	}

	var (
		startRow int
		endRow   int
	)
	if hasKeysOv {
		if keys == nil {
			var kErr error
			startRow, endRow, done, kErr = c.findRangeInOverflowKeyChain(state, kHead, kTotal, total, lower, upper, lowerExclusive)
			if kErr != nil {
				return false, kErr
			}
		} else {
			var (
				kbData   []byte
				keyOv    columnarOverflowBuf
				dirEntry *columnarOverflowDirEntry
			)
			if entry, eErr := c.getOrBuildOverflowDir(kHead, kTotal, state, 0); eErr == nil {
				dirEntry = entry
				if kb, kbErr := c.getOrCacheOverflowKeyBlock(state, entry, total); kbErr != nil {
					dirEntry.release()
					return false, kbErr
				} else if kb != nil {
					kbData = kb.data
				}
			}
			if kbData == nil {
				var kErr error
				keyOv, kErr = c.readColumnarOverflowKeys(kHead, kTotal, total, state)
				if kErr != nil {
					if dirEntry != nil {
						dirEntry.release()
					}
					return false, kErr
				}
				kbData = keyOv.data
			}
			var ok bool
			kbuf.Keys, kbuf.arena, ok = columnbatch.DecodeKeyBlockInto(kbData, total, kbuf.Keys[:0], kbuf.arena[:0])
			keyOv.release()
			if dirEntry != nil {
				dirEntry.release()
			}
			if !ok {
				return false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			startRow, endRow, done = columnarRangeBounds(kbuf.Keys, lower, upper, lowerExclusive)
		}
	} else if ordinal {
		startRow, endRow, done = ordinalRange(base, total, lower, upper, lowerExclusive)
	} else {
		startRow, endRow, done = columnarRangeBounds(kbuf.Keys, lower, upper, lowerExclusive)
	}
	if startRow >= endRow {
		return done, nil
	}

	var fullKeys [][]byte
	if keys != nil && !ordinal {
		fullKeys = keys.Keys
		defer func() { keys.Keys = fullKeys }()
	}
	if hasStripeOv {
		return done, c.streamWideOverflowRangeChunks(state, stripe, startRow, endRow, cols, dst, keys, fullKeys, base, fn)
	}
	sc := columnarWidePointScratch.Get()
	defer columnarWidePointScratch.Put(sc)
	for off := startRow; off < endRow; off += columnbatch.MaxBatchRows {
		chunkRows := min(columnbatch.MaxBatchRows, endRow-off)
		if err := columnbatch.DecodeWideStripeChunkWithScratchInto(dst, inlineStripe, off, chunkRows, cols, sc); err != nil {
			return false, err
		}
		keys.selectChunk(fullKeys, base, off, chunkRows)
		if err := fn(dst, 0, chunkRows); err != nil {
			return false, err
		}
	}
	return done, nil
}

func (c *Table) streamWideOverflowRangeChunks(
	state *fileStoreState,
	stripe overflowStripe,
	startRow, endRow int,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fullKeys [][]byte,
	base uint64,
	fn func(batch *columnbatch.Batch, startRow, endRow int) error,
) error {
	var (
		stripeOv columnarOverflowBuf

		sc *columnbatch.CompressedOpScratch
	)
	defer func() {
		if sc != nil {
			stripeOv.release()
			columnarWidePointScratch.Put(sc)
		}
	}()
	for off := startRow; off < endRow; {
		chunkEnd := min(endRow, (off/wideCacheChunkRows+1)*wideCacheChunkRows)
		chunkRows := chunkEnd - off
		handled, cErr := c.copyRowsFromWideCache(state, stripe, off, chunkRows, cols, dst)
		if cErr != nil {
			return cErr
		}
		if !handled && len(cols) > 0 {
			handled, cErr = c.decodeOverflowProjection(state, stripe, off, chunkRows, cols, dst)
			if cErr != nil {
				return cErr
			}
		}
		if !handled {
			if sc == nil {
				var sErr error
				stripeOv, sErr = c.readColumnarOverflowStripe(stripe.head, stripe.total, state)
				if sErr != nil {
					return sErr
				}
				sc = columnarWidePointScratch.Get()
			}
			if err := columnbatch.DecodeWideStripeChunkWithScratchInto(dst, stripeOv.data, off, chunkRows, cols, sc); err != nil {
				return err
			}
		}
		keys.selectChunk(fullKeys, base, off, chunkRows)
		if err := fn(dst, 0, chunkRows); err != nil {
			return err
		}
		off = chunkEnd
	}
	return nil
}

func (c *Table) decodeOverflowProjection(
	state *fileStoreState,
	stripe overflowStripe,
	rowStart, rowCount int,
	cols []int,
	dst *columnbatch.Batch,
) (bool, error) {
	entry, err := c.getOrBuildOverflowDir(stripe.head, stripe.total, state, stripe.cols)
	if err != nil {
		return true, err
	}
	defer entry.release()
	r := entry.mem.reader()
	defer r.release()

	colIdx, err := c.overflowDirectory(state, entry, r)
	if err != nil {
		return true, err
	}
	if colIdx.Rows() != stripe.rows {
		return true, columnbatch.ErrCorruptStream
	}
	if len(cols) >= colIdx.NumCols() {
		return false, nil
	}
	return true, c.decodeOverflowColumns(state, entry, r, colIdx, rowStart, rowCount, cols, dst)
}

// findRangeInOverflowKeyChain finds [startRow, endRow) inside a restart-anchor
// front-coded VCLF overflow key chain in O(log(rows/16)) reads without
// materializing the full key block.
func (c *Table) findRangeInOverflowKeyChain(
	state *fileStoreState,
	kHead storeio.PageRef,
	kTotal uint32,
	rows int,
	lower, upper []byte,
	lowerExclusive bool,
) (startRow, endRow int, done bool, err error) {
	if rows <= 0 {
		return 0, 0, false, nil
	}
	entry, err := c.getOrBuildOverflowDir(kHead, kTotal, state, 0)
	if err != nil {
		return 0, 0, false, err
	}
	defer entry.release()
	if kb, kerr := c.getOrCacheOverflowKeyBlock(state, entry, rows); kerr != nil {
		return 0, 0, false, kerr
	} else if kb != nil {
		startRow = 0
		if len(lower) != 0 {
			var exact, ok bool
			startRow, exact, ok = columnbatch.SeekKeyBlock(kb.data, rows, lower)
			if !ok {
				return 0, 0, false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			if exact && lowerExclusive {
				startRow++
			}
		}
		endRow = rows
		if len(upper) != 0 {
			var ok bool
			endRow, _, ok = columnbatch.SeekKeyBlock(kb.data, rows, upper)
			if !ok {
				return 0, 0, false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			if endRow < rows {
				done = true
			}
		}
		return startRow, endRow, done, nil
	}
	r := entry.mem.reader()
	defer r.release()

	startRow = 0
	if len(lower) != 0 {
		startRow, err = r.boundRowInOverflowKeyChain(c, state, entry, rows, lower, lowerExclusive)
		if err != nil {
			return 0, 0, false, err
		}
	}
	endRow = rows
	if len(upper) != 0 {
		endRow, err = r.boundRowInOverflowKeyChain(c, state, entry, rows, upper, false)
		if err != nil {
			return 0, 0, false, err
		}
		if endRow < rows {
			done = true
		}
	}
	return startRow, endRow, done, nil
}

func (r *overflowChainReader) boundRowInOverflowKeyChain(
	c *Table,
	state *fileStoreState,
	entry *columnarOverflowDirEntry,
	rows int,
	target []byte,
	exclusive bool,
) (int, error) {
	numRestarts := (rows + columnarOverflowKeyRestartInt - 1) / columnarOverflowKeyRestartInt
	tableBytes := uint64(numRestarts) * 4
	total := uint64(entry.total)
	if tableBytes == 0 || tableBytes > total {
		return 0, storeio.ErrCommonPrimaryLeafCorrupt
	}
	var (
		offBuf    [4]byte
		headBuf   [16]byte
		anchorBuf [columnarOverflowMaxKeyBytes]byte
	)
	readRestartOff := func(idx int) (uint64, error) {
		if err := r.readAt(c, state, entry, uint64(idx)*4, offBuf[:]); err != nil {
			return 0, err
		}
		rOff := uint64(offBuf[0]) | uint64(offBuf[1])<<8 | uint64(offBuf[2])<<16 | uint64(offBuf[3])<<24
		if rOff < tableBytes || rOff >= total {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		return rOff, nil
	}
	readRestartKeyAt := func(rOff uint64) ([]byte, error) {
		avail := int(min(uint64(len(headBuf)), total-rOff))
		if avail <= 0 {
			return nil, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if err := r.readAt(c, state, entry, rOff, headBuf[:avail]); err != nil {
			return nil, err
		}
		klen, vn := uvarintFromBytes(headBuf[:avail])
		if vn <= 0 || klen == 0 || klen > columnarOverflowMaxKeyBytes || rOff+uint64(vn)+klen > total {
			return nil, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if err := r.readAt(c, state, entry, rOff+uint64(vn), anchorBuf[:klen]); err != nil {
			return nil, err
		}
		return anchorBuf[:klen], nil
	}
	lo, hi := 0, numRestarts
	var blockOff, hiOff uint64
	hasBlockOff, hasHiOff := false, false
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		rOff, err := readRestartOff(mid)
		if err != nil {
			return 0, err
		}
		anchor, err := readRestartKeyAt(rOff)
		if err != nil {
			return 0, err
		}
		cmp := bytes.Compare(anchor, target)
		if cmp > 0 || (!exclusive && cmp == 0) {
			hi = mid
			hiOff, hasHiOff = rOff, true
		} else {
			lo = mid + 1
			blockOff, hasBlockOff = rOff, true
		}
	}
	if lo == 0 {
		return 0, nil
	}
	block := lo - 1
	startOff := blockOff
	if !hasBlockOff {
		var err error
		startOff, err = readRestartOff(block)
		if err != nil {
			return 0, err
		}
	}
	endOff := total
	if block+1 < numRestarts {
		if hasHiOff {
			endOff = hiOff
		} else {
			var err error
			endOff, err = readRestartOff(block + 1)
			if err != nil {
				return 0, err
			}
		}
	}
	if endOff <= startOff || endOff-startOff > columnarOverflowMaxRunBytes {
		return 0, storeio.ErrCommonPrimaryLeafCorrupt
	}
	var runStack [columnarOverflowMaxRunBytes]byte
	run := runStack[:int(endOff-startOff)]
	if err := r.readAt(c, state, entry, startOff, run); err != nil {
		return 0, err
	}
	rowStart := block * columnarOverflowKeyRestartInt
	rowEnd := min(rowStart+columnarOverflowKeyRestartInt, rows)
	klen, vn := uvarintFromBytes(run)
	if vn <= 0 || klen == 0 || klen > columnarOverflowMaxKeyBytes || uint64(len(run)-vn) < klen {
		return 0, storeio.ErrCommonPrimaryLeafCorrupt
	}
	var (
		prevBuf [columnarOverflowMaxKeyBytes]byte
		curBuf  [columnarOverflowMaxKeyBytes]byte
		prevLen = int(klen)
		pos     = vn + prevLen
	)
	copy(prevBuf[:prevLen], run[vn:pos])
	if cmp := bytes.Compare(prevBuf[:prevLen], target); cmp > 0 || (!exclusive && cmp == 0) {
		return rowStart, nil
	}
	for row := rowStart + 1; row < rowEnd; row++ {
		shared, suffixLen, nextPos, ok := columnbatch.DecodeFrontKeyDelta(run, pos, prevLen)
		if !ok || shared+suffixLen == 0 {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		pos = nextPos
		keyLen := shared + suffixLen
		copy(curBuf[:shared], prevBuf[:shared])
		copy(curBuf[shared:keyLen], run[pos:pos+suffixLen])
		pos += suffixLen
		if cmp := bytes.Compare(curBuf[:keyLen], target); cmp > 0 || (!exclusive && cmp == 0) {
			return row, nil
		}
		copy(prevBuf[:keyLen], curBuf[:keyLen])
		prevLen = keyLen
	}
	return rowEnd, nil
}

func uvarintFromBytes(b []byte) (uint64, int) {
	var x uint64
	var s uint
	for i, c := range b {
		if i == 10 {
			return 0, -1
		}
		if c < 0x80 {
			if i == 9 && c > 1 {
				return 0, -1
			}
			return x | uint64(c)<<s, i + 1
		}
		x |= uint64(c&0x7f) << s
		s += 7
	}
	return 0, 0
}
