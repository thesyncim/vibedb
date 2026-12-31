package durable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

var (
	errWideBlocksUnordered = fmt.Errorf("%w: wide blocks not strictly ordered", storeio.ErrInvalidWrite)
	errWideBatchTooLarge   = fmt.Errorf("%w: wide batch exceeds %d rows", columnbatch.ErrBoundsExceeded, storeio.ColumnarWideLeafMaxRows)
	errWideAppendKey       = fmt.Errorf("%w: clustered wide append requires eight-byte keys", storeio.ErrInvalidWrite)
	errWideClusterColumn   = fmt.Errorf("%w: cluster column out of range", columnbatch.ErrInvalidColumn)
	errWidePartitionColumn = fmt.Errorf("%w: partition column out of range", columnbatch.ErrInvalidColumn)
	errWidePartitionType   = fmt.Errorf("%w: expiry requires int64 or decimal", columnbatch.ErrInvalidColumn)
)

// WideSealStats summarizes one synchronous SealWideColumnar rebuild.
type WideSealStats struct {
	RowsSealed       uint64
	InputLeaves      int
	WideBlocks       int
	InlineBlocks     int
	OverflowBlocks   int
	OverflowPages    int
	KeyBlockBytes    uint64
	StripeBytes      uint64
	SkipTrailerBytes uint64
	DiskBytes        uint64
}

// WideExpireStats summarizes one synchronous ExpireWideColumnarBefore COW swap.
type WideExpireStats struct {
	InputLeaves      int
	DroppedBlocks    int
	KeptBlocks       int
	FilteredBlocks   int
	RowsDropped      uint64
	RowsKept         uint64
	OverflowRefsKept int
}

// PutColumnarWideBlocks atomically replaces the table contents with one or more
// pre-encoded wide "VCLF" blocks in a single COW root swap and fsync. Blocks
// must have strictly ascending, non-overlapping physical key ranges.
func (c *Table) PutColumnarWideBlocks(blocks []PreparedWideBlock) error {
	return c.writeWideBlocks(blocks, false)
}

// AppendColumnarWideBlocks atomically appends one or more pre-encoded wide
// "VCLF" blocks after the table's existing leaves in a single COW root swap
// without decoding, re-compressing, or rewriting existing PageOverflow chains.
// Existing leaves' keys must be strictly less than blocks[0].FirstKey().
func (c *Table) AppendColumnarWideBlocks(blocks []PreparedWideBlock) error {
	return c.writeWideBlocks(blocks, true)
}

func (c *Table) requireWideColumnarTable() error {
	if c == nil {
		return ErrClosed
	}
	if !c.isColumnar() || len(c.options.indexes) != 0 {
		return ErrColumnarLeafMismatch
	}
	return nil
}

func (c *Table) writeWideBlocks(blocks []PreparedWideBlock, appendExisting bool) error {
	if err := c.requireWideColumnarTable(); err != nil {
		return err
	}
	if len(blocks) == 0 {
		return nil
	}
	for i := range blocks {
		blk := &blocks[i].blk
		if blk.rowCount == 0 || len(blk.firstKey) == 0 || len(blk.lastKey) == 0 {
			return columnbatch.ErrInvalidBatch
		}
		if i > 0 && bytes.Compare(blocks[i-1].blk.lastKey, blk.firstKey) >= 0 {
			return errWideBlocksUnordered
		}
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	state, err := c.materializeWideWriteStateLocked()
	if err != nil {
		return err
	}

	_, err = c.publishWideBlocksLocked(state, blocks, appendExisting)
	return err
}

// PutColumnarWideBatch writes up to 65,536 rows directly as a wide "VCLF" cold
// block with inline WSK1 min/max + optional VTT1 token/trigram skip filters.
// Existing rows in the table are replaced atomically via COW root swap.
// Intended for sealed cold partitions and bulk ingest tests.
func (c *Table) PutColumnarWideBatch(
	keys [][]byte,
	wb *columnbatch.WideBatch,
	clusterByCols []int,
	skipTextCols []int,
) error {
	return c.writeWideBatch(keys, wb, clusterByCols, skipTextCols, false)
}

// AppendColumnarWideBatch encodes up to 65,536 rows directly as a wide "VCLF"
// block and appends it after existing leaves in a single COW root swap without
// rewriting prior overflow chains. When clusterByCols is non-empty and the
// table already contains 8-byte BE clustered keys, the new block is assigned
// monotonically increasing physical keys starting immediately after the last
// existing block's max key.
func (c *Table) AppendColumnarWideBatch(
	keys [][]byte,
	wb *columnbatch.WideBatch,
	clusterByCols []int,
	skipTextCols []int,
) error {
	return c.writeWideBatch(keys, wb, clusterByCols, skipTextCols, true)
}

func (c *Table) writeWideBatch(
	keys [][]byte, wb *columnbatch.WideBatch, clusterByCols, skipTextCols []int, appendExisting bool,
) error {
	if err := c.requireWideColumnarTable(); err != nil {
		return err
	}
	if wb == nil || (len(clusterByCols) == 0 && len(keys) != wb.Rows) {
		return columnbatch.ErrInvalidBatch
	}
	if wb.Rows == 0 {
		return nil
	}
	if wb.Rows > storeio.ColumnarWideLeafMaxRows {
		return errWideBatchTooLarge
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	state, err := c.materializeWideWriteStateLocked()
	if err != nil {
		return err
	}
	w := acquireWideBlockWriter()
	defer w.release()
	blockBase := uint64(1)
	if appendExisting && len(clusterByCols) > 0 && state.root.PrimaryRoot != (storeio.PageRef{}) {
		catBounds := c.primaryCatalogBounds(state)
		lastKeyBuf := w.last[:0]
		if err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
			lease, err := c.cache.Acquire(route.Ref)
			if err != nil {
				return err
			}
			wv, err := c.admitWideWriteLeaf(&lease, route.Bucket)
			if err != nil {
				lease.Release()
				return err
			}
			if wv.Rows() > 0 {
				var lkOK bool
				lastKeyBuf, lkOK = wv.LastKey(lastKeyBuf[:0])
				if !lkOK {
					lease.Release()
					return storeio.ErrCommonPrimaryLeafCorrupt
				}
			}
			lease.Release()
			return nil
		}); err != nil {
			return err
		}
		if len(lastKeyBuf) > 0 {
			if len(lastKeyBuf) != 8 {
				return errWideAppendKey
			}
			prev := binary.BigEndian.Uint64(lastKeyBuf)
			if prev == math.MaxUint64 {
				return errWideBlockOverflow
			}
			blockBase = prev + 1
		}
	}

	if err := w.nextBlock().Prepare(keys, wb, clusterByCols, skipTextCols, blockBase, &w.scratch); err != nil {
		return err
	}
	_, err = c.publishWideBlocksLocked(state, w.blocks, appendExisting)
	return err
}

func (c *Table) materializeWideWriteStateLocked() (*fileStoreState, error) {
	if c.closed {
		return nil, ErrClosed
	}
	if err := c.settleHeldLocked(); err != nil {
		return nil, err
	}
	if c.awaitsParentsLocked() || c.overlay().hasPending() {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return nil, err
		}
	}
	return c.state.Load(), nil
}

func (c *Table) prepareWideColumnarRewriteLocked() (*fileStoreState, error) {
	state, err := c.materializeWideWriteStateLocked()
	if err != nil || state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return nil, err
	}
	return state, nil
}

// SealWideColumnar synchronously coalesces all existing "VCLF" columnar leaves
// into wide cold blocks (up to 65,536 rows each), optionally clustering rows
// within each block by clusterByCols, building inline WSK1 min/max bounds and
// VTT1 Binary-Fuse3 token/trigram filters for skipTextCols, and atomically
// swapping the durable root while retiring all old leaves and overflow chains.
// Zero background goroutines are spawned.
func (c *Table) SealWideColumnar(clusterByCols []int, skipTextCols []int) (WideSealStats, error) {
	var stats WideSealStats
	if err := c.requireWideColumnarTable(); err != nil {
		return stats, err
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	state, err := c.prepareWideColumnarRewriteLocked()
	if err != nil || state == nil {
		return stats, err
	}
	if len(c.options.ColumnarCols) == 0 {
		return stats, ErrColumnarLeafMismatch
	}
	for _, ci := range clusterByCols {
		if ci < 0 || ci >= len(c.options.ColumnarCols) {
			return stats, errWideClusterColumn
		}
	}

	w := acquireWideBlockWriter()
	defer w.release()
	curWB, curKeys := &w.batch, &w.keys
	var (
		blockBase   uint64 = 1
		inputLeaves int
		scanBatch   = columnbatch.GetBatch()
		scanKeys    *ColumnarKeys
	)
	defer columnbatch.PutBatch(scanBatch)
	if len(clusterByCols) == 0 {
		scanKeys = &w.scanKeys
	}

	curWB.ResetSchema(c.options.ColumnarCols...)
	flushBlock := func() error {
		if curWB.Rows == 0 {
			return nil
		}
		blk := w.nextBlock()
		if err := blk.Prepare(curKeys.Keys, curWB, clusterByCols, skipTextCols, blockBase, &w.scratch); err != nil {
			return err
		}
		blockBase += uint64(blk.Rows())
		curWB.ResetSchema(c.options.ColumnarCols...)
		curKeys.Keys = curKeys.Keys[:0]
		curKeys.arena = curKeys.arena[:0]
		return nil
	}

	// Count input leaves and stream all existing rows (supports both standard and wide VCLF).
	catBounds := c.primaryCatalogBounds(state)
	err = c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		inputLeaves++
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		_, err = c.decodeColumnarLeafLease(state, &lease, route.Bucket, nil, scanBatch, scanKeys, func(b *columnbatch.Batch) error {
			for r := 0; r < b.Rows; r++ {
				if curWB.Rows == storeio.ColumnarWideLeafMaxRows {
					if ferr := flushBlock(); ferr != nil {
						return ferr
					}
				}
				if aerr := appendWideRowFromBatch(curWB, b, r); aerr != nil {
					return aerr
				}
				if len(clusterByCols) == 0 {
					curKeys.appendWideKey(scanKeys.Keys[r])
				}
			}
			return nil
		})
		return err
	})
	if err != nil {
		return stats, err
	}
	if err := flushBlock(); err != nil {
		return stats, err
	}
	if len(w.blocks) == 0 {
		return stats, nil
	}
	stats, err = c.publishWideBlocksLocked(state, w.blocks, false)
	stats.InputLeaves = inputLeaves
	return stats, err
}

type wideExpireAction uint8

const (
	expireDrop wideExpireAction = iota
	expireKeep
	expireFilter
)

type wideExpirePlan struct {
	ref    storeio.PageRef
	bucket storeio.BucketID
	action wideExpireAction
	rows   uint64
}

// ExpireWideColumnarBefore synchronously drops all wide "VCLF" blocks whose
// inline WSK1 metadata proves max(partCol) < cutoff (O(1) drop without
// decompressing a single byte or reading overflow extents), keeps blocks where
// min(partCol) >= cutoff or allNull untouched (zero rewrite, preserving their
// PageOverflow chains), and filters only straddling boundary blocks or standard
// small leaves. Rows with NULL partCol are preserved (matching SQL semantics).
// Exact original primary keys are preserved for filtered blocks.
// Zero background goroutines are spawned.
func (c *Table) ExpireWideColumnarBefore(
	partCol int,
	cutoff int64,
	skipTextCols []int,
) (WideExpireStats, error) {
	var stats WideExpireStats
	if err := c.requireWideColumnarTable(); err != nil {
		return stats, err
	}
	if partCol < 0 || partCol >= len(c.options.ColumnarCols) {
		return stats, errWidePartitionColumn
	}
	partType := c.options.ColumnarCols[partCol].Type
	if partType != columnbatch.TypeInt64 && partType != columnbatch.TypeDecimal {
		return stats, errWidePartitionType
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	state, err := c.prepareWideColumnarRewriteLocked()
	if err != nil || state == nil {
		return stats, err
	}

	w := acquireWideBlockWriter()
	defer w.release()
	catBounds := c.primaryCatalogBounds(state)
	var needsMutation bool
	var preKeptRows uint64
	var preKeptBlocks int

	// Classify leaves using inline metadata before starting a transaction.
	err = c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		wv, err := c.admitWideWriteLeaf(&lease, route.Bucket)
		if err != nil {
			lease.Release()
			return err
		}
		rows := uint64(wv.Rows())
		isWide := wv.IsWide()
		var action wideExpireAction
		if rows == 0 {
			action = expireDrop
		} else if isWide {
			minV, maxV, hasNull, allNull, boundsOK := wv.SkipMeta().Int64Bounds(partCol)
			switch {
			case boundsOK && !hasNull && !allNull && maxV < cutoff:
				action = expireDrop
				needsMutation = true
			case boundsOK && (allNull || minV >= cutoff):
				action = expireKeep
				preKeptBlocks++
				preKeptRows += rows
			default:
				action = expireFilter
				needsMutation = true
			}
		} else {
			action = expireFilter
			needsMutation = true
		}
		lease.Release()
		w.plans = append(w.plans, wideExpirePlan{
			ref:    route.Ref,
			bucket: route.Bucket,
			action: action,
			rows:   rows,
		})
		return nil
	})
	if err != nil {
		return stats, err
	}
	stats.InputLeaves = len(w.plans)
	if !needsMutation {
		stats.KeptBlocks = preKeptBlocks
		stats.RowsKept = preKeptRows
		return stats, nil
	}

	// Drop disjoint leaves and preserve the overflow chains of kept leaves.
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

	leafLease := acquireColumnarSlab(storeio.CommonPrimaryLeafMaxExtentBytes)
	defer leafLease.Release()
	block := w.nextBlock()
	var (
		leafBuf   = leafLease.Bytes()[:storeio.CommonPrimaryLeafMaxExtentBytes]
		sealStats WideSealStats
		scanBatch = columnbatch.GetBatch()
	)
	defer columnbatch.PutBatch(scanBatch)

	for _, lp := range w.plans {
		switch lp.action {
		case expireDrop:
			if lp.rows > 0 {
				stats.DroppedBlocks++
				stats.RowsDropped += lp.rows
			}
		case expireKeep:
			rows, err := write.stageRetainedLeafRef(colBuilder, lp.ref, lp.bucket, false)
			if err != nil {
				return stats, err
			}
			stats.KeptBlocks++
			stats.RowsKept += rows
		case expireFilter:
			lease, err := c.cache.Acquire(lp.ref)
			if err != nil {
				return stats, err
			}
			filteredWB, filteredKeys := &w.batch, &w.keys
			filteredWB.ResetSchema(c.options.ColumnarCols...)
			filteredKeys.Keys = filteredKeys.Keys[:0]
			filteredKeys.arena = filteredKeys.arena[:0]
			var droppedInLeaf uint64
			_, err = c.decodeColumnarLeafLease(state, &lease, lp.bucket, nil, scanBatch, &w.scanKeys, func(b *columnbatch.Batch) error {
				pCol := &b.Cols[partCol]
				for r := 0; r < b.Rows; r++ {
					if !pCol.IsNull(r) && pCol.I64[r] < cutoff {
						droppedInLeaf++
						continue
					}
					if aerr := appendWideRowFromBatch(filteredWB, b, r); aerr != nil {
						return aerr
					}
					filteredKeys.appendWideKey(w.scanKeys.Keys[r])
				}
				return nil
			})
			if err != nil {
				return stats, err
			}
			stats.RowsDropped += droppedInLeaf
			if filteredWB.Rows == 0 {
				if droppedInLeaf > 0 {
					stats.DroppedBlocks++
				}
				continue
			}
			// Pass clusterByCols=nil to preserve exact original primary keys.
			if err := block.Prepare(filteredKeys.Keys, filteredWB, nil, skipTextCols, 1, &w.scratch); err != nil {
				return stats, err
			}
			if err := c.stagePreparedWideBlock(tx, colBuilder, &block.blk, leafBuf, &w.scratch.builder, &sealStats); err != nil {
				return stats, err
			}
			stats.FilteredBlocks++
			stats.RowsKept += uint64(filteredWB.Rows)
		}
	}

	var newRoot storeio.PageRef
	if stats.RowsKept > 0 {
		newRoot, err = colBuilder.Finish()
	} else {
		newRoot, err = storeio.BuildEmptyPrimaryGraphSummarized(tx, c.options.skipIndexes)
	}
	if err != nil {
		return stats, err
	}
	if err := write.retireReplaced(); err != nil {
		return stats, err
	}
	stats.OverflowRefsKept = len(write.keptOverflowRefs)
	return stats, write.publish(newRoot, stats.RowsKept, "expire")
}

// appendWideKey copies a borrowed scan key. Each slice keeps its backing
// bytes alive across arena growth until the block has been encoded.
func (k *ColumnarKeys) appendWideKey(key []byte) {
	start := len(k.arena)
	k.arena = append(k.arena, key...)
	k.Keys = append(k.Keys, k.arena[start:len(k.arena):len(k.arena)])
}

func appendWideColNull(col *columnbatch.Column) {
	row := col.Rows
	w := row >> 6
	for len(col.Nulls) <= w {
		col.Nulls = append(col.Nulls, 0)
	}
	col.SetNull(row)
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		col.I64 = append(col.I64, 0)
	case columnbatch.TypeFloat64:
		col.F64 = append(col.F64, 0)
	case columnbatch.TypeBool:
		for len(col.Bools) <= w {
			col.Bools = append(col.Bools, 0)
		}
	case columnbatch.TypeBytes:
		col.Refs = append(col.Refs, 0)
	case columnbatch.TypeDynamic:
		col.Kinds = append(col.Kinds, uint8(columnbatch.DynNull))
		col.Words = append(col.Words, 0)
	}
	col.Rows++
}

func appendWideColValueFrom(dst *columnbatch.Column, src *columnbatch.Column, row int) error {
	if src.IsNull(row) {
		appendWideColNull(dst)
		return nil
	}
	r := dst.Rows
	if r >= storeio.ColumnarWideLeafMaxRows {
		return columnbatch.ErrBoundsExceeded
	}
	w := r >> 6
	for len(dst.Nulls) <= w {
		dst.Nulls = append(dst.Nulls, 0)
	}
	switch dst.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		dst.I64 = append(dst.I64, src.I64[row])
	case columnbatch.TypeFloat64:
		dst.F64 = append(dst.F64, src.F64[row])
	case columnbatch.TypeBool:
		for len(dst.Bools) <= w {
			dst.Bools = append(dst.Bools, 0)
		}
		if src.Bool(row) {
			dst.Bools[w] |= uint64(1) << (uint(r) & 63)
		}
	case columnbatch.TypeBytes:
		b := src.Bytes(row)
		off := len(dst.Arena)
		dst.Arena = append(dst.Arena, b...)
		dst.Refs = append(dst.Refs, columnbatch.PackRef(off, len(b)))
	case columnbatch.TypeDynamic:
		kind := src.DynamicKindAt(row)
		switch kind {
		case columnbatch.DynNull:
			appendWideColNull(dst)
			return nil
		case columnbatch.DynBool:
			var word uint64
			if src.DynamicBool(row) {
				word = 1
			}
			dst.Kinds = append(dst.Kinds, uint8(columnbatch.DynBool))
			dst.Words = append(dst.Words, word)
		case columnbatch.DynInt64:
			dst.Kinds = append(dst.Kinds, uint8(columnbatch.DynInt64))
			dst.Words = append(dst.Words, uint64(src.DynamicInt64(row)))
		case columnbatch.DynFloat64:
			dst.Kinds = append(dst.Kinds, uint8(columnbatch.DynFloat64))
			dst.Words = append(dst.Words, math.Float64bits(src.DynamicFloat64(row)))
		case columnbatch.DynBytes, columnbatch.DynJSON:
			b := src.DynamicBytes(row)
			off := len(dst.Arena)
			dst.Arena = append(dst.Arena, b...)
			dst.Kinds = append(dst.Kinds, uint8(kind))
			dst.Words = append(dst.Words, columnbatch.PackRef(off, len(b)))
		default:
			return columnbatch.ErrInvalidColumn
		}
	default:
		return columnbatch.ErrInvalidColumn
	}
	dst.Rows++
	return nil
}

func appendWideRowFromBatch(dst *columnbatch.WideBatch, src *columnbatch.Batch, row int) error {
	if len(dst.Cols) != len(src.Cols) {
		return ErrColumnarSchemaMismatch
	}
	for ci := range dst.Cols {
		if err := appendWideColValueFrom(&dst.Cols[ci], &src.Cols[ci], row); err != nil {
			return err
		}
	}
	dst.Rows++
	return nil
}
