package durable

import (
	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibemem/memlife"
)

// ColumnarRawScanScratch owns reusable buffers for zero-alloc-warm scanning
// over wide (and standard) "VCLF" columnar blocks.
type ColumnarRawScanScratch struct {
	blockView ColumnarRawBlockView
}

// ColumnarRawBlockView is a zero-copy view over a validated "VCLF" primary
// leaf in a pinned Snapshot. Callers inspect SkipMeta() FIRST and skip
// disjoint blocks without touching a single PageOverflow extent.
type ColumnarRawBlockView struct {
	table *Table
	state *fileStoreState
	wide  storeio.ColumnarWideLeafView
}

// Rows returns the number of rows in the block.
func (v *ColumnarRawBlockView) Rows() int { return v.wide.Rows() }

// Cols returns the number of columns in the block.
func (v *ColumnarRawBlockView) Cols() int { return v.wide.Cols() }

// IsWide reports whether this block carries inline WSK1/VTT1 skip metadata.
func (v *ColumnarRawBlockView) IsWide() bool { return v.wide.IsWide() }

// HasStripeOverflow reports whether the raw VCSD stripe resides in PageOverflow extents.
func (v *ColumnarRawBlockView) HasStripeOverflow() bool { return v.wide.HasStripeOverflow() }

// HasKeysOverflow reports whether the front-coded keyBlock resides in PageOverflow extents.
func (v *ColumnarRawBlockView) HasKeysOverflow() bool { return v.wide.HasKeysOverflow() }

// SkipMeta returns the zero-copy WideBlockSkipView (Valid() == false for standard leaves).
func (v *ColumnarRawBlockView) SkipMeta() storeio.WideBlockSkipView { return v.wide.SkipMeta() }

// StripeTotalBytes returns the exact raw VCSD stripe byte length.
func (v *ColumnarRawBlockView) StripeTotalBytes() uint32 { return v.wide.StripeTotalBytes() }

// FirstKey returns the block's minimum primary key (zero-copy).
func (v *ColumnarRawBlockView) FirstKey() ([]byte, bool) { return v.wide.FirstKey() }

// LastKey appends the block's maximum primary key to dst.
func (v *ColumnarRawBlockView) LastKey(dst []byte) ([]byte, bool) { return v.wide.LastKey(dst) }

// MaterializeStripeInto returns the raw VCSD stripe bytes ready for
// columnbatch zero-decompress operators. For inline blocks it returns the
// zero-copy page slice directly (0 copies, 0 allocs); for overflow blocks it
// gathers up to 4 MiB from the overflow chain into reusable dst.
func (v *ColumnarRawBlockView) MaterializeStripeInto(dst []byte) ([]byte, error) {
	if !v.wide.HasStripeOverflow() {
		return v.wide.InlineStripe(), nil
	}
	return v.table.appendColumnarOverflowChain(
		dst[:0], v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(), v.state,
	)
}

// AppendStripeInto appends the raw VCSD stripe bytes onto dst without an
// intermediate staging buffer (0 allocs warm when dst has capacity).
func (v *ColumnarRawBlockView) AppendStripeInto(dst []byte) ([]byte, error) {
	if !v.wide.HasStripeOverflow() {
		return append(dst, v.wide.InlineStripe()...), nil
	}
	return v.table.appendColumnarOverflowChain(
		dst, v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(), v.state,
	)
}

// ScanColumnarRawStripesInto iterates over every non-empty "VCLF" columnar
// primary leaf in this Snapshot's pinned generation in sorted primary-key
// order, yielding a zero-copy ColumnarRawBlockView. SkipMeta() can be checked
// BEFORE MaterializeStripeInto so skipped blocks never read overflow extents.
// The caller lends sc exclusively for the scan. The view and any inline
// bytes or skip metadata borrowed from it expire when fn returns.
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
	defer func() { *blockView = ColumnarRawBlockView{} }()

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
	defer lease.Release()
	wv, empty, err := admitColumnarWideLeaf(lease.Header(), lease.Payload(), c.storeID, bucket)
	if err != nil || empty {
		return err
	}
	blockView.wide = wv
	defer func() { blockView.wide = storeio.ColumnarWideLeafView{} }()
	return fn(blockView)
}

type columnarOverflowBuf struct {
	data    []byte
	slab    memlife.SlabLease
	poolBuf *[]byte
}

func (b *columnarOverflowBuf) release() {
	if b.poolBuf != nil {
		*b.poolBuf = b.data
		columnarOverflowPool.Put(b.poolBuf)
		b.poolBuf = nil
	}
	b.slab.Release()
	b.data = nil
}

func (c *Table) readColumnarOverflowBuf(
	head storeio.PageRef,
	expectTotal uint32,
	state *fileStoreState,
) (columnarOverflowBuf, error) {
	if int(expectTotal) >= columnarSlabMinBytes {
		sl := acquireColumnarSlab(int(expectTotal))
		buf, err := c.readColumnarOverflowChainInto(sl.Bytes()[:0], head, expectTotal, state)
		if err != nil {
			sl.Release()
			return columnarOverflowBuf{}, err
		}
		return columnarOverflowBuf{data: buf, slab: sl}, nil
	}
	bp := columnarOverflowPool.Get(0)
	buf, err := c.readColumnarOverflowChainInto((*bp)[:0], head, expectTotal, state)
	*bp = buf
	if err != nil {
		columnarOverflowPool.Put(bp)
		return columnarOverflowBuf{}, err
	}
	return columnarOverflowBuf{data: buf, poolBuf: bp}, nil
}

func (c *Table) readColumnarOverflowChainInto(
	dst []byte,
	head storeio.PageRef,
	expectTotal uint32,
	state *fileStoreState,
) ([]byte, error) {
	return c.appendColumnarOverflowChain(dst[:0], head, expectTotal, state)
}

func (c *Table) appendColumnarOverflowChain(
	dst []byte,
	head storeio.PageRef,
	expectTotal uint32,
	state *fileStoreState,
) ([]byte, error) {
	if head == (storeio.PageRef{}) || head.Kind != storeio.PageOverflow || expectTotal == 0 {
		return dst, ErrOverflowChainCorrupt
	}
	base := len(dst)
	if cap(dst)-base < int(expectTotal) {
		newCap := max(cap(dst)*2, base+int(expectTotal))
		grown := make([]byte, base, newCap)
		copy(grown, dst)
		dst = grown
	}
	quantum := uint32(c.options.PageSize)
	fileEnd := state.fileEnd
	nextLogicalID := state.root.NextLogicalID
	ref := head
	var have uint64
	want := uint64(expectTotal)
	for pages := 0; ref != (storeio.PageRef{}); pages++ {
		if pages > 0 && uint64(pages) > want {
			return dst[:base], ErrOverflowChainCorrupt
		}
		lease, err := c.cache.Acquire(ref)
		if err != nil {
			return dst[:base], err
		}
		hdr, nextDst, rerr := storeio.ReadAdmittedCachedOverflowPage(
			dst, lease.Header(), lease.Payload(), fileEnd, nextLogicalID, quantum,
		)
		lease.Release()
		if rerr != nil {
			return dst[:base], rerr
		}
		if hdr.Total != want || hdr.Offset != have {
			return dst[:base], ErrOverflowChainCorrupt
		}
		dst = nextDst
		have = uint64(len(dst) - base)
		if have > want {
			return dst[:base], ErrOverflowChainCorrupt
		}
		ref = hdr.Next
	}
	if have != want {
		return dst[:base], ErrOverflowChainCorrupt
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
	base, ordinal := view.OrdinalBase()
	numCols := view.NumCols()
	hasStripeOv := view.HasStripeOverflow()
	sHead := view.StripeOverflowHead()
	sTotal := view.StripeTotalBytes()
	var stripe []byte
	if !hasStripeOv {
		stripe = view.InlineStripe()
	}
	hasKeysOv := view.HasKeysOverflow()
	kHead := view.KeyOverflowHead()
	kTotal := view.KeyBlockTotalBytes()
	var fullKeys [][]byte
	if keys != nil && !hasKeysOv && !ordinal {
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
			inlineStripeBuf = columnarInlineStripePool.Get(len(stripe))
			defer columnarInlineStripePool.Put(inlineStripeBuf)
			stripe = append((*inlineStripeBuf)[:0], stripe...)
			*inlineStripeBuf = stripe
		}
		lease.Release()
	} else {
		defer lease.Release()
	}

	if keys != nil && hasKeysOv {
		ov, err := c.readColumnarOverflowBuf(kHead, kTotal, state)
		if err != nil {
			return err
		}
		defer ov.release()
		var ok bool
		fullKeys, keys.arena, ok = columnbatch.DecodeKeyBlockInto(ov.data, total, keys.Keys, keys.arena)
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	if keys != nil && !ordinal {
		defer func() { keys.Keys = fullKeys }()
	}
	// One chunk needs each column at most once in a full scan. Stream it
	// through the same bounded span reader as a sparse projection. A full
	// multi-chunk scan revisits every column, so gather the stripe just once.
	var entry *columnarOverflowDirEntry
	var dir *columnbatch.StripeDirectory
	var r *overflowChainReader
	if hasStripeOv && total > columnbatch.MaxBatchRows && (cols == nil || len(cols) >= numCols) {
		buf := columnarOverflowPool.Get(int(sTotal))
		defer columnarOverflowPool.Put(buf)
		var err error
		*buf, err = c.readColumnarOverflowChainInto((*buf)[:0], sHead, sTotal, state)
		if err != nil {
			return err
		}
		stripe = *buf
	} else if hasStripeOv {
		var err error
		entry, err = c.getOrBuildOverflowDir(sHead, sTotal, state, numCols)
		if err != nil {
			return err
		}
		defer entry.release()
		r = overflowChainReaderPool.Get()
		defer overflowChainReaderPool.Put(r)
		dir, err = c.overflowDirectory(state, entry, r)
		if err != nil {
			return err
		}
		if dir.Rows() != total || dir.NumCols() != numCols {
			return columnbatch.ErrCorruptStream
		}
	}
	var sc *columnbatch.CompressedOpScratch
	if dir == nil {
		sc = columnarWidePointScratch.Get()
		defer columnarWidePointScratch.Put(sc)
	}
	for start := 0; start < total; start += columnbatch.MaxBatchRows {
		chunkRows := min(columnbatch.MaxBatchRows, total-start)
		var err error
		if dir != nil {
			err = c.decodeOverflowColumns(state, entry, r, dir, start, chunkRows, cols, dst)
		} else {
			err = columnbatch.DecodeWideStripeChunkWithScratchInto(dst, stripe, start, chunkRows, cols, sc)
		}
		if err != nil {
			return err
		}
		keys.selectChunk(fullKeys, base, start, chunkRows)
		if err := fn(dst); err != nil {
			return err
		}
	}
	return nil
}
