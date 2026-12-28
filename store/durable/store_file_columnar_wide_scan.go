package durable

import (
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// ColumnarRawScanScratch owns reusable buffers for zero-alloc-warm scanning
// over wide (and legacy v1) "VCSB" columnar blocks.
type ColumnarRawScanScratch struct {
	keyBuf    []byte
	blockView ColumnarRawBlockView
}

// ColumnarRawBlockView is a zero-copy view over a validated "VCSB" primary
// leaf in a pinned Snapshot. Callers inspect SkipMeta() FIRST and skip
// disjoint blocks without touching a single PageOverflow extent.
type ColumnarRawBlockView struct {
	table *Table
	state *fileStoreState
	wide  storeio.ColumnarWideLeafView
	sc    *ColumnarRawScanScratch
}

// Rows returns the number of rows in the block.
func (v *ColumnarRawBlockView) Rows() int { return v.wide.Rows() }

// Cols returns the number of columns in the block.
func (v *ColumnarRawBlockView) Cols() int { return v.wide.Cols() }

// IsWide reports whether this block carries inline WSK1/VTT1 skip metadata.
func (v *ColumnarRawBlockView) IsWide() bool { return v.wide.IsWide() }

// HasStripeOverflow reports whether the raw VCSB stripe resides in PageOverflow extents.
func (v *ColumnarRawBlockView) HasStripeOverflow() bool { return v.wide.HasStripeOverflow() }

// HasKeysOverflow reports whether the front-coded keyBlock resides in PageOverflow extents.
func (v *ColumnarRawBlockView) HasKeysOverflow() bool { return v.wide.HasKeysOverflow() }

// SkipMeta returns the zero-copy WideBlockSkipView (Valid() == false for legacy v1 leaves).
func (v *ColumnarRawBlockView) SkipMeta() storeio.WideBlockSkipView { return v.wide.SkipMeta() }

// StripeTotalBytes returns the exact raw VCSB stripe byte length.
func (v *ColumnarRawBlockView) StripeTotalBytes() uint32 { return v.wide.StripeTotalBytes() }

// FirstKey returns the block's minimum primary key (zero-copy).
func (v *ColumnarRawBlockView) FirstKey() ([]byte, bool) { return v.wide.FirstKey() }

// LastKey appends the block's maximum primary key to dst.
func (v *ColumnarRawBlockView) LastKey(dst []byte) ([]byte, bool) { return v.wide.LastKey(dst) }

// MaterializeStripeInto returns the raw VCSB stripe bytes ready for
// columnbatch zero-decompress operators. For inline blocks it returns the
// zero-copy page slice directly (0 copies, 0 allocs); for overflow blocks it
// gathers the <= 64 KiB PageOverflow chain into dst (0 allocs warm).
func (v *ColumnarRawBlockView) MaterializeStripeInto(dst []byte) ([]byte, error) {
	if !v.wide.HasStripeOverflow() {
		return v.wide.InlineStripe(), nil
	}
	return v.table.readColumnarOverflowChainInto(
		dst[:0], v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(), v.state,
	)
}

// MaterializeKeysInto decodes all primary keys for the block into dst/arena.
func (v *ColumnarRawBlockView) MaterializeKeysInto(dst [][]byte, arena []byte) ([][]byte, []byte, error) {
	if !v.wide.HasKeysOverflow() {
		leaf := v.wide.Leaf()
		var ok bool
		dst, arena, ok = leaf.DecodeKeysInto(dst, arena)
		if !ok {
			return dst, arena, storeio.ErrCommonPrimaryLeafCorrupt
		}
		return dst, arena, nil
	}
	var keyBuf []byte
	if v.sc != nil {
		keyBuf = v.sc.keyBuf[:0]
	}
	var err error
	keyBuf, err = v.table.readColumnarOverflowChainInto(
		keyBuf, v.wide.KeyOverflowHead(), v.wide.KeyBlockTotalBytes(), v.state,
	)
	if v.sc != nil {
		v.sc.keyBuf = keyBuf
	}
	if err != nil {
		return dst, arena, err
	}
	var ok bool
	dst, arena, ok = storeio.DecodeKeyBlockInto(keyBuf, v.wide.Rows(), dst, arena)
	if !ok {
		return dst, arena, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return dst, arena, nil
}

// ScanColumnarRawStripesInto iterates over every non-empty "VCSB" columnar
// primary leaf in this Snapshot's pinned generation in sorted primary-key
// order, yielding a zero-copy ColumnarRawBlockView. SkipMeta() can be checked
// BEFORE MaterializeStripeInto so skipped blocks never read overflow extents.
func (s *Snapshot) ScanColumnarRawStripesInto(
	sc *ColumnarRawScanScratch,
	fn func(*ColumnarRawBlockView) error,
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
	c := s.collection
	state := s.state
	catBounds := c.primaryCatalogBounds(state)
	if sc == nil {
		var tmp ColumnarRawScanScratch
		return s.ScanColumnarRawStripesInto(&tmp, fn)
	}
	blockView := &sc.blockView
	blockView.table = c
	blockView.state = state
	blockView.sc = sc

	// Direct single-leaf fast path (0 closures, 0 allocs warm).
	if state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		bucket := storeio.BucketID(bucketU)
		lease, err := c.cache.Acquire(state.root.PrimaryRoot)
		if err != nil {
			return err
		}
		return c.visitColumnarRawLease(&lease, bucket, blockView, fn)
	}

	visitRoute := func(route storeio.SegmentedTabletRouterRoute) error {
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		return c.visitColumnarRawLease(&lease, route.Bucket, blockView, fn)
	}

	if router := c.primaryRouter.Load(); router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
		n := router.Len()
		for rank := 0; rank < n; rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			if route.Ref.Generation <= state.root.Generation {
				lease, err := router.AcquireLeaf(c.cache, route)
				if err != nil {
					return err
				}
				if err := c.visitColumnarRawLease(&lease, route.Bucket, blockView, fn); err != nil {
					return err
				}
				continue
			}
			_, floor, floorOK := router.ResolveBucketFloor(route.Bucket)
			if !floorOK {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			rootedRoute, err := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, floor)
			if err != nil {
				return err
			}
			if err := visitRoute(rootedRoute); err != nil {
				return err
			}
		}
		return nil
	}
	return c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, visitRoute)
}

// visitColumnarRawLease owns the lease through the callback. A compact
// leaf is valid here only when it represents the empty primary graph.
func (c *Table) visitColumnarRawLease(
	lease *storeio.PageLease, bucket storeio.BucketID,
	blockView *ColumnarRawBlockView, fn func(*ColumnarRawBlockView) error,
) error {
	payload := lease.Payload()
	cls := storeio.PrimaryLeafClassPayload(payload)
	if cls == storeio.CommonPrimaryLeafCompact {
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), payload, c.storeID, bucket,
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
	wv, ok := storeio.AdmittedCachedColumnarWideLeaf(
		lease.Header(), payload, c.storeID, bucket,
	)
	if !ok {
		lease.Release()
		return storeio.ErrCommonPrimaryLeafCorrupt
	}
	if wv.Rows() == 0 {
		lease.Release()
		return nil
	}
	blockView.wide = wv
	callErr := fn(blockView)
	lease.Release()
	return callErr
}

func (c *Table) readColumnarOverflowChainInto(
	dst []byte,
	head storeio.PageRef,
	expectTotal uint32,
	state *fileStoreState,
) ([]byte, error) {
	if head == (storeio.PageRef{}) || head.Kind != storeio.PageOverflow || expectTotal == 0 {
		return dst, ErrOverflowChainCorrupt
	}
	if cap(dst) < int(expectTotal) {
		dst = make([]byte, 0, int(expectTotal))
	}
	dst = dst[:0]
	quantum := uint32(c.options.PageSize)
	fileEnd := state.fileEnd
	nextLogicalID := state.root.NextLogicalID
	ref := head
	var have uint64
	want := uint64(expectTotal)
	for pages := 0; ref != (storeio.PageRef{}); pages++ {
		if pages > 0 && uint64(pages) > want {
			return dst, ErrOverflowChainCorrupt
		}
		lease, err := c.cache.Acquire(ref)
		if err != nil {
			return dst, err
		}
		hdr, nextDst, rerr := storeio.ReadAdmittedCachedOverflowPage(
			dst, lease.Header(), lease.Payload(), fileEnd, nextLogicalID, quantum,
		)
		lease.Release()
		if rerr != nil {
			return dst, rerr
		}
		if hdr.Total != want || hdr.Offset != have {
			return dst, ErrOverflowChainCorrupt
		}
		dst = nextDst
		have = uint64(len(dst))
		if have > want {
			return dst, ErrOverflowChainCorrupt
		}
		ref = hdr.Next
	}
	if have != want {
		return dst, ErrOverflowChainCorrupt
	}
	return dst, nil
}

func (c *Table) streamWideColumnarLeafChunks(
	lease *storeio.PageLease,
	view *storeio.ColumnarPrimaryLeafView,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	state *fileStoreState,
	fn func(*columnbatch.Batch) error,
) error {
	total := view.Len()
	hasStripeOv := view.HasStripeOverflow()
	sHead := view.StripeOverflowHead()
	sTotal := view.StripeTotalBytes()
	var inlineStripeCopy []byte
	if !hasStripeOv {
		inlineStripeCopy = view.InlineStripe()
	}
	hasKeysOv := view.HasKeysOverflow()
	kHead := view.KeyOverflowHead()
	kTotal := view.KeyBlockTotalBytes()
	var fullKeys [][]byte
	if keys != nil && !hasKeysOv {
		var ok bool
		fullKeys, keys.arena, ok = view.DecodeKeysInto(keys.Keys, keys.arena)
		if !ok {
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	var inlineStripeBuf *[]byte
	if hasStripeOv || hasKeysOv {
		if !hasStripeOv {
			inlineStripeBuf = columnarInlineStripePool.Get(len(inlineStripeCopy))
			defer columnarInlineStripePool.Put(inlineStripeBuf)
			inlineStripeCopy = append((*inlineStripeBuf)[:0], inlineStripeCopy...)
			*inlineStripeBuf = inlineStripeCopy
		}
		lease.Release()
	} else {
		defer lease.Release()
	}

	stripe := inlineStripeCopy
	if hasStripeOv {
		var err error
		if int(sTotal) >= columnarSlabMinBytes {
			stripeLease := acquireColumnarSlab(int(sTotal))
			defer stripeLease.Release()
			stripe, err = c.readColumnarOverflowChainInto(stripeLease.Bytes()[:0], sHead, sTotal, state)
		} else {
			stripeBufPtr := columnarOverflowPool.Get(0)
			defer columnarOverflowPool.Put(stripeBufPtr)
			stripe, err = c.readColumnarOverflowChainInto((*stripeBufPtr)[:0], sHead, sTotal, state)
			*stripeBufPtr = stripe
		}
		if err != nil {
			return err
		}
	}
	if keys != nil && hasKeysOv {
		var (
			keyBuf []byte
			err    error
		)
		if int(kTotal) >= columnarSlabMinBytes {
			keyLease := acquireColumnarSlab(int(kTotal))
			defer keyLease.Release()
			keyBuf, err = c.readColumnarOverflowChainInto(keyLease.Bytes()[:0], kHead, kTotal, state)
		} else {
			keyBufPtr := columnarOverflowPool.Get(0)
			defer columnarOverflowPool.Put(keyBufPtr)
			keyBuf, err = c.readColumnarOverflowChainInto((*keyBufPtr)[:0], kHead, kTotal, state)
			*keyBufPtr = keyBuf
		}
		if err != nil {
			return err
		}
		var ok bool
		fullKeys, keys.arena, ok = storeio.DecodeKeyBlockInto(keyBuf, total, keys.Keys, keys.arena)
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	for start := 0; start < total; start += columnbatch.MaxBatchRows {
		chunkRows := min(columnbatch.MaxBatchRows, total-start)
		if err := columnbatch.DecodeWideStripeChunkInto(dst, stripe, start, chunkRows, cols); err != nil {
			return err
		}
		if keys != nil {
			keys.Keys = fullKeys[start : start+chunkRows]
		}
		if err := fn(dst); err != nil {
			return err
		}
	}
	return nil
}
