package durable

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// A wideWrite replaces one columnar graph under the table writer lock.
// Defer abortUnpublished as soon as beginWideWriteLocked succeeds.
type wideWrite struct {
	table              *Table
	state              *fileStoreState
	tx                 *storeio.WriteTransaction
	keptOverflowRefs   map[storeio.PageRef]struct{}
	lastKey            []byte
	retirementReserved bool
	published          bool
}

func (c *Table) beginWideWriteLocked(state *fileStoreState) (wideWrite, error) {
	if err := c.checkpointGroupPhysicalFence(); err != nil {
		return wideWrite{}, err
	}
	if err := c.settleHeldLocked(); err != nil {
		return wideWrite{}, err
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return wideWrite{}, storeio.ErrGenerationOrder
	}

	c.retireScratch = c.retireScratch[:0]
	c.retireRefScratch = c.retireRefScratch[:0]

	if err := c.refreshReusableFor(
		state, c.options.maxTransactionPages, c.options.freeFoldLimit,
	); err != nil {
		return wideWrite{}, err
	}
	tx, err := c.beginWriteTransaction(
		c.options.maxTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize: uint32(c.options.PageSize), FileEnd: state.fileEnd,
			NextLogicalID: state.root.NextLogicalID, Reusable: c.reusable,
			ReuseJournal: c.reuseJournal, ReusableIndex: &c.freeExtentIndex,
		},
	)
	if err != nil {
		return wideWrite{}, err
	}
	return wideWrite{table: c, state: state, tx: tx}, nil
}

func (w *wideWrite) abortUnpublished() {
	if w.published {
		return
	}
	if w.retirementReserved {
		_ = w.table.reclaimer.CancelRetiredGeneration(w.state.root.Generation)
	}
	_ = w.tx.Abort()
}

// Only columnar leaves may be carried forward during a wide write.
// The caller owns the lease on both success and failure.
func (c *Table) admitWideWriteLeaf(lease *storeio.PageLease, bucket storeio.BucketID) (storeio.ColumnarWideLeafView, error) {
	payload := lease.Payload()
	if storeio.PrimaryLeafClassPayload(payload) != storeio.CommonPrimaryLeafColumnar {
		return storeio.ColumnarWideLeafView{}, ErrColumnarLeafMismatch
	}
	view, ok := storeio.AdmittedCachedColumnarWideLeaf(lease.Header(), payload, c.storeID, bucket)
	if !ok {
		return storeio.ColumnarWideLeafView{}, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return view, nil
}

// stageRetainedLeaf releases the leaf lease before following either
// overflow chain. Both chains must survive retirement of the old graph.
func (w *wideWrite) stageRetainedLeaf(
	builder *storeio.ColumnarPrimaryGraphStreamBuilder,
	lease *storeio.PageLease, view *storeio.ColumnarWideLeafView,
) error {
	first, firstOK := view.FirstKey()
	last, lastOK := view.LastKey(w.lastKey[:0])
	if !firstOK || !lastOK {
		lease.Release()
		return storeio.ErrCommonPrimaryLeafCorrupt
	}
	w.lastKey = last
	err := builder.StageRawLeaf(lease.Page(), first, last, uint64(view.Rows()))
	hasStripe, stripe := view.HasStripeOverflow(), view.StripeOverflowHead()
	hasKeys, keys := view.HasKeysOverflow(), view.KeyOverflowHead()
	lease.Release()
	if err != nil {
		return err
	}
	if !hasStripe && !hasKeys {
		return nil
	}
	if w.keptOverflowRefs == nil {
		w.keptOverflowRefs = make(map[storeio.PageRef]struct{})
	}
	if hasStripe {
		if err := w.table.collectColumnarOverflowRefs(stripe, w.state, w.keptOverflowRefs); err != nil {
			return err
		}
	}
	if hasKeys {
		return w.table.collectColumnarOverflowRefs(keys, w.state, w.keptOverflowRefs)
	}
	return nil
}

func (w *wideWrite) retireReplaced() error {
	c, state := w.table, w.state
	if state.root.PrimaryRoot == (storeio.PageRef{}) {
		return nil
	}
	// Capture only the retained references so the write stays on the stack.
	kept := w.keptOverflowRefs
	bounds := c.primaryCatalogBounds(state)
	return storeio.VisitPrimaryGraphRefs(c.cache, state.root.PrimaryRoot, bounds, func(ref storeio.PageRef) error {
		if _, keep := kept[ref]; keep {
			return nil
		}
		return c.appendPrimaryRetirement(state, ref)
	})
}

// publish installs the new root and the matching free log under the reader
// fence. After inline publication a flush error cannot roll the graph back.
func (w *wideWrite) publish(newRoot storeio.PageRef, totalRows uint64, operation string) error {
	c, state, tx := w.table, w.state, w.tx
	generation := tx.Generation()
	freeLog, err := c.syncFreeLogFor(tx, state, c.options.freeFoldLimit)
	if err != nil {
		return fmt.Errorf("vibedb: persist wide %s reusable extents: %w", operation, err)
	}
	value, err := c.primaryStateValue(tx, state, generation, newRoot, freeLog.head, freeLog.inline, totalRows)
	if err != nil {
		return err
	}
	nextInline := *freeLog.inline
	if err := c.reserveFileRetirements(); err != nil {
		return fmt.Errorf("vibedb: reserve wide %s retirements: %w", operation, err)
	}
	w.retirementReserved = true

	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	absorbedStart := len(c.retirementAbsorbed)
	if retiring {
		absorbed := c.retirementAbsorbed
		var extracted []storeio.FreeExtent
		extracted, err = tx.PublishInlineRetiring(
			value.root, nextInline,
			c.retireRefScratch, c.retireScratch,
			c.neverDurableRetirementOutput(),
		)
		c.retirementAbsorbed = absorbed[:len(extracted)]
	} else {
		err = tx.PublishInline(value.root, nextInline)
	}
	if err != nil {
		clear(c.retirementAbsorbed[absorbedStart:])
		c.retirementAbsorbed = c.retirementAbsorbed[:absorbedStart]
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return err
	}
	w.published = true
	nextState := c.nextFileState(value.root, value.fileEnd, value.freeHead)
	c.pageValidator.update(nextState)
	c.primaryRouter.Store(nil)
	c.publishFileState(nextState)
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.extractNeverDurableRetirements(absorbedStart)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline

	if c.deferredCanonicalLane() {
		err = c.flushPublishedPhysicalLocked()
	} else {
		err = c.waitPublished(generation)
	}
	if err != nil {
		return err
	}

	// Keep reads on the resident router when the rebuild succeeds.
	if newRoot != (storeio.PageRef{}) {
		newBounds := c.primaryCatalogBounds(nextState)
		if nextRouter, rerr := storeio.BuildResidentPrimaryRouter(c.cache, newRoot, newBounds); rerr == nil {
			c.primaryRouter.Store(nextRouter)
		}
	}
	return nil
}

func (c *Table) publishWideBlocksLocked(
	state *fileStoreState,
	blocks []PreparedWideBlock,
	appendExisting bool,
) (WideSealStats, error) {
	var stats WideSealStats
	stats.WideBlocks = len(blocks)

	write, err := c.beginWideWriteLocked(state)
	if err != nil {
		return stats, err
	}
	defer write.abortUnpublished()
	tx := write.tx
	colBuilder, err := storeio.NewColumnarPrimaryGraphStreamBuilder(tx)
	if err != nil {
		return stats, err
	}
	var wideBuilder storeio.ColumnarWideLeafBuilder
	leafLease := acquireColumnarSlab(storeio.CommonPrimaryLeafMaxExtentBytes)
	defer leafLease.Release()
	leafBuf := leafLease.Bytes()[:storeio.CommonPrimaryLeafMaxExtentBytes]

	var totalRows uint64
	if appendExisting && state.root.PrimaryRoot != (storeio.PageRef{}) {
		catBounds := c.primaryCatalogBounds(state)
		walkErr := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
			lease, err := c.cache.Acquire(route.Ref)
			if err != nil {
				return err
			}
			wv, err := c.admitWideWriteLeaf(&lease, route.Bucket)
			if err != nil {
				lease.Release()
				return err
			}
			if wv.Rows() == 0 {
				lease.Release()
				return nil
			}
			rows := uint64(wv.Rows())
			if err := write.stageRetainedLeaf(colBuilder, &lease, &wv); err != nil {
				return err
			}
			totalRows += rows
			return nil
		})
		if walkErr != nil {
			return stats, walkErr
		}
		if len(blocks) > 0 && len(write.lastKey) > 0 && bytes.Compare(write.lastKey, blocks[0].blk.firstKey) >= 0 {
			return stats, fmt.Errorf("%w: append wide block first key not greater than existing last key", storeio.ErrInvalidWrite)
		}
	}

	for bi := range blocks {
		if err := c.stagePreparedWideBlock(tx, colBuilder, &blocks[bi].blk, leafBuf, &wideBuilder, &stats); err != nil {
			return stats, err
		}
		totalRows += uint64(blocks[bi].blk.rowCount)
	}
	stats.RowsSealed = totalRows

	newRoot, err := colBuilder.Finish()
	if err != nil {
		return stats, err
	}

	if err := write.retireReplaced(); err != nil {
		return stats, err
	}
	return stats, write.publish(newRoot, totalRows, "seal")
}

func (c *Table) stageColumnarOverflowChain(
	tx *storeio.WriteTransaction,
	data []byte,
	generation uint64,
) (head storeio.PageRef, pages int, diskBytes uint64, err error) {
	quantum := uint32(c.options.PageSize)
	maxExtent := uint32(c.options.MaxPageSize)
	perPage := int(maxExtent) - primaryOverflowPageOverhead
	if perPage <= 0 || len(data) == 0 || len(data) > storeio.ColumnarWideMaxStripeBytes {
		return storeio.PageRef{}, 0, 0, fmt.Errorf("%w: columnar overflow data length %d", storeio.ErrInvalidWrite, len(data))
	}
	numPieces := 1 + (len(data)-1)/perPage
	var totalBound int
	for off := 0; off < len(data); {
		n := min(perPage, len(data)-off)
		totalBound += storeio.OverflowCompressBlockBound(n)
		off += n
	}
	var arena []byte
	if totalBound >= columnarSlabMinBytes {
		arenaLease := acquireColumnarSlab(totalBound)
		defer arenaLease.Release()
		arena = arenaLease.Bytes()[:totalBound]
	} else {
		arena = make([]byte, totalBound)
	}
	prepared := make([]storeio.OverflowPreparedPiece, 0, numPieces)
	offsets := make([]int, 0, numPieces)
	used := 0
	for off := 0; off < len(data); {
		n := min(perPage, len(data)-off)
		bound := storeio.OverflowCompressBlockBound(n)
		prep, prepErr := storeio.PrepareOverflowPiece(arena[used:used+bound], data[off:off+n], quantum)
		if prepErr != nil {
			return storeio.PageRef{}, 0, 0, prepErr
		}
		if prep.Compressed() {
			used += prep.StoredLen()
		}
		prepared = append(prepared, prep)
		offsets = append(offsets, off)
		off += n
	}

	txPages := make([]storeio.TransactionPage, len(prepared))
	for i := range prepared {
		ext := prepared[i].ExtentSize()
		page, allocErr := tx.Allocate(storeio.PageOverflow, ext, 0)
		if allocErr != nil {
			return storeio.PageRef{}, 0, 0, allocErr
		}
		txPages[i] = page
		diskBytes += uint64(ext)
	}
	fileEnd := tx.FileEnd()
	nextLogicalID := tx.NextLogicalID()
	total := uint64(len(data))
	for i := range txPages {
		var next storeio.PageRef
		if i+1 < len(txPages) {
			next = txPages[i+1].Ref()
		}
		hdr := storeio.OverflowPageHeader{
			StoreID: c.storeID, Generation: generation,
			LogicalID: txPages[i].Ref().LogicalID, PageSize: txPages[i].Ref().Length,
			Total: total, Offset: uint64(offsets[i]), Next: next,
		}
		if _, err := storeio.EncodePreparedOverflowPage(
			txPages[i].Bytes(), hdr, prepared[i], fileEnd, nextLogicalID, quantum,
		); err != nil {
			return storeio.PageRef{}, 0, 0, err
		}
		if err := txPages[i].Stage(); err != nil {
			return storeio.PageRef{}, 0, 0, err
		}
	}
	return txPages[0].Ref(), len(txPages), diskBytes, nil
}

func (c *Table) collectColumnarOverflowRefs(
	head storeio.PageRef,
	state *fileStoreState,
	dst map[storeio.PageRef]struct{},
) error {
	if head == (storeio.PageRef{}) || head.Kind != storeio.PageOverflow {
		return ErrOverflowChainCorrupt
	}
	quantum := uint32(c.options.PageSize)
	fileEnd := state.fileEnd
	nextLogicalID := state.root.NextLogicalID
	ref := head
	for ref != (storeio.PageRef{}) {
		if _, dup := dst[ref]; dup {
			return ErrOverflowChainCorrupt
		}
		dst[ref] = struct{}{}
		lease, err := c.cache.Acquire(ref)
		if err != nil {
			return err
		}
		hdr, _, rerr := storeio.ReadAdmittedCachedOverflowPage(
			nil, lease.Header(), lease.Payload(), fileEnd, nextLogicalID, quantum,
		)
		lease.Release()
		if rerr != nil {
			return rerr
		}
		ref = hdr.Next
	}
	return nil
}

func (c *Table) stagePreparedWideBlock(
	tx *storeio.WriteTransaction,
	colBuilder *storeio.ColumnarPrimaryGraphStreamBuilder,
	blk *wideBlockPrepared,
	leafBuf []byte,
	wideBuilder *storeio.ColumnarWideLeafBuilder,
	stats *WideSealStats,
) error {
	generation := tx.Generation()
	maxLeafPayload := storeio.CommonPrimaryLeafMaxExtentBytes - storeio.PageHeaderSize - storeio.PageTrailerSize
	stats.KeyBlockBytes += uint64(len(blk.keyBlock))
	stats.StripeBytes += uint64(len(blk.stripe))
	stats.SkipTrailerBytes += uint64(len(blk.skipMeta))

	hdr := storeio.CommonPrimaryLeafHeader{
		StoreID:    c.storeID,
		Generation: generation,
		Bucket:     storeio.BucketID(0), // restamped by StageRawLeaf
	}
	page, inlined, err := storeio.BuildColumnarWideLeafInline(
		leafBuf, hdr, blk.keyBlock, blk.stripe, blk.skipMeta,
		blk.rowCount, blk.colCount, wideBuilder,
	)
	if err != nil {
		return err
	}
	if inlined {
		stats.InlineBlocks++
		stats.DiskBytes += uint64(len(page))
	} else {
		stats.OverflowBlocks++
		stripeOverflow := true
		stripeRef, sPages, sBytes, sErr := c.stageColumnarOverflowChain(tx, blk.stripe, generation)
		if sErr != nil {
			return sErr
		}
		stats.OverflowPages += sPages
		stats.DiskBytes += sBytes

		// Keep keys inline when header + keyBlock + stripeRef + skipMeta fits in 64 KiB.
		// Otherwise spill keyBlock to its own <= 64 KiB PageOverflow chain.
		const headerAndStripeRef = 24 + storeio.PageRefSize + 4
		needWithInlineKeys := uint64(headerAndStripeRef) + uint64(len(blk.keyBlock)) + uint64(len(blk.skipMeta))
		var (
			keysOverflow  bool
			keyRef        storeio.PageRef
			inlineKeyData []byte
		)
		if needWithInlineKeys <= uint64(maxLeafPayload) {
			inlineKeyData = blk.keyBlock
		} else {
			keysOverflow = true
			var kPages int
			var kBytes uint64
			keyRef, kPages, kBytes, err = c.stageColumnarOverflowChain(tx, blk.keyBlock, generation)
			if err != nil {
				return err
			}
			stats.OverflowPages += kPages
			stats.DiskBytes += kBytes
		}
		page, err = storeio.BuildColumnarWideLeafExternal(
			leafBuf, hdr, blk.rowCount, blk.colCount,
			inlineKeyData, keysOverflow,
			blk.firstKey, blk.lastKey,
			keyRef, uint32(len(blk.keyBlock)),
			nil, stripeOverflow,
			stripeRef, uint32(len(blk.stripe)),
			blk.skipMeta, wideBuilder,
		)
		if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			// Last-resort safety net: strip embedded VTT1 filters while preserving
			// every column's null flags and min/max bounds so COPY/SEAL never fails
			// with ErrCommonPrimaryLeafFull due to skip filters.
			var stripped []byte
			stripped, err = storeio.StripColumnarWideSkipVTT1Into(nil, blk.skipMeta, blk.colCount)
			if err != nil {
				return err
			}
			if !keysOverflow && uint64(headerAndStripeRef)+uint64(len(blk.keyBlock))+uint64(len(stripped)) > uint64(maxLeafPayload) {
				keysOverflow = true
				var kPages int
				var kBytes uint64
				keyRef, kPages, kBytes, err = c.stageColumnarOverflowChain(tx, blk.keyBlock, generation)
				if err != nil {
					return err
				}
				stats.OverflowPages += kPages
				stats.DiskBytes += kBytes
				inlineKeyData = nil
			}
			page, err = storeio.BuildColumnarWideLeafExternal(
				leafBuf, hdr, blk.rowCount, blk.colCount,
				inlineKeyData, keysOverflow,
				blk.firstKey, blk.lastKey,
				keyRef, uint32(len(blk.keyBlock)),
				nil, stripeOverflow,
				stripeRef, uint32(len(blk.stripe)),
				stripped, wideBuilder,
			)
		}
		if err != nil {
			return err
		}
		stats.DiskBytes += uint64(len(page))
	}
	return colBuilder.StageRawLeaf(page, blk.firstKey, blk.lastKey, uint64(blk.rowCount))
}

func (c *Table) stageWideCompactionLeaf(
	view *storeio.ColumnarPrimaryLeafView,
	page []byte,
	firstKey, lastKey []byte,
	colBuilder *storeio.ColumnarPrimaryGraphStreamBuilder,
	sink storeio.PrimaryGraphBuildSink,
	state *fileStoreState,
) error {
	if !view.HasStripeOverflow() && !view.HasKeysOverflow() {
		return colBuilder.StageRawLeaf(page, firstKey, lastKey, uint64(view.Len()))
	}
	return fmt.Errorf("%w: online compaction of overflowed wide columnar leaf requires re-seal", errors.New("vibedb: wide columnar compaction unsupported"))
}
