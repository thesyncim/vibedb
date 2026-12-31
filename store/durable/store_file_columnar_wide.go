package durable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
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

type wideBlockPrepared struct {
	firstKey []byte
	lastKey  []byte
	rowCount int
	colCount int
	keyBlock []byte
	ordinal  bool
	stripe   []byte
	skipMeta []byte
}

// PreparedWideBlock is an immutable, pre-encoded wide "VCLF" columnar block
// ready to be committed via PutColumnarWideBlocks or AppendColumnarWideBlocks
// without re-decoding or re-compressing.
type PreparedWideBlock struct {
	blk wideBlockPrepared
}

// Rows returns the number of rows encoded in the prepared wide block.
func (b PreparedWideBlock) Rows() int { return b.blk.rowCount }

// ApproxBytes returns the approximate encoded byte footprint of the block.
func (b PreparedWideBlock) ApproxBytes() int {
	return len(b.blk.keyBlock) + len(b.blk.stripe) + len(b.blk.skipMeta)
}

// FirstKey returns a copy-free view of the block's minimum physical key.
func (b PreparedWideBlock) FirstKey() []byte { return b.blk.firstKey }

// LastKey returns a copy-free view of the block's maximum physical key.
func (b PreparedWideBlock) LastKey() []byte { return b.blk.lastKey }

// Stripe returns a copy-free view of the block's encoded VCSD wide stripe.
func (b PreparedWideBlock) Stripe() []byte { return b.blk.stripe }

// PrepareColumnarWideBlock encodes wb (up to 65,536 rows) into a self-contained
// PreparedWideBlock with optional clustering sort and inline WSK1/VTT1 skip
// metadata. When clusterByCols is non-empty, rows are sorted by clusterByCols
// and assigned strictly ascending 8-byte big-endian physical keys starting at
// blockBaseRow. The leaf stores just this base. Clustered callers may pass
// nil keys. Unclustered callers must supply one ordered key per row.
func PrepareColumnarWideBlock(
	keys [][]byte,
	wb *columnbatch.WideBatch,
	clusterByCols []int,
	skipTextCols []int,
	blockBaseRow uint64,
	builder *storeio.ColumnarWideLeafBuilder,
) (PreparedWideBlock, error) {
	var localBuilder storeio.ColumnarWideLeafBuilder
	if builder == nil {
		builder = &localBuilder
	}
	if wb == nil || wb.Rows <= 0 || wb.Rows > storeio.ColumnarWideLeafMaxRows {
		return PreparedWideBlock{}, fmt.Errorf("%w: invalid wide block row count", columnbatch.ErrInvalidBatch)
	}
	var first, last, keyBlock []byte
	var err error
	ordinal := len(clusterByCols) != 0
	if ordinal {
		if blockBaseRow > math.MaxUint64-uint64(wb.Rows-1) {
			return PreparedWideBlock{}, fmt.Errorf("%w: clustered key overflow", storeio.ErrInvalidWrite)
		}
		wb, err = clusterSortWideBlock(wb, clusterByCols)
		if err != nil {
			return PreparedWideBlock{}, err
		}
		bounds := make([]byte, 16)
		first, last = bounds[:8:8], bounds[8:]
		binary.BigEndian.PutUint64(first, blockBaseRow)
		binary.BigEndian.PutUint64(last, blockBaseRow+uint64(wb.Rows-1))
		keyBlock = first
	} else {
		if len(keys) != wb.Rows {
			return PreparedWideBlock{}, columnbatch.ErrInvalidBatch
		}
		keyBlock, err = storeio.EncodeColumnarKeyBlockInto(nil, keys)
		if err != nil {
			return PreparedWideBlock{}, err
		}
		// The caller can immediately reuse its key arena.
		k0, k1 := keys[0], keys[len(keys)-1]
		bounds := make([]byte, len(k0)+len(k1))
		first, last = bounds[:len(k0):len(k0)], bounds[len(k0):]
		copy(first, k0)
		copy(last, k1)
	}
	stripe, err := columnbatch.EncodeWideStripe(nil, wb)
	if err != nil {
		return PreparedWideBlock{}, err
	}
	if len(stripe) > storeio.ColumnarWideMaxStripeBytes {
		return PreparedWideBlock{}, fmt.Errorf("%w: wide stripe %d exceeds %d", storeio.ErrInvalidWrite, len(stripe), storeio.ColumnarWideMaxStripeBytes)
	}
	builder.Reset()
	skipMeta, err := storeio.BuildColumnarWideSkipMetaInto(nil, wb, skipTextCols, builder)
	if err != nil {
		return PreparedWideBlock{}, err
	}
	return PreparedWideBlock{blk: wideBlockPrepared{
		firstKey: first, lastKey: last, ordinal: ordinal,
		rowCount: wb.Rows,
		colCount: len(wb.Cols),
		keyBlock: keyBlock,
		stripe:   stripe,
		skipMeta: skipMeta,
	}}, nil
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
			return fmt.Errorf("%w: wide blocks not strictly ordered", storeio.ErrInvalidWrite)
		}
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}

	_, err := c.publishWideBlocksLocked(c.state.Load(), blocks, appendExisting)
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
		return fmt.Errorf("%w: rows=%d exceeds %d", columnbatch.ErrBoundsExceeded, wb.Rows, storeio.ColumnarWideLeafMaxRows)
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	state := c.state.Load()
	blockBase := uint64(1)
	if appendExisting && len(clusterByCols) > 0 && state.root.PrimaryRoot != (storeio.PageRef{}) {
		catBounds := c.primaryCatalogBounds(state)
		var lastKeyBuf []byte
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
				return fmt.Errorf("%w: cannot auto-sequence clustered wide append after %d-byte key", storeio.ErrInvalidWrite, len(lastKeyBuf))
			}
			prev := binary.BigEndian.Uint64(lastKeyBuf)
			if prev == math.MaxUint64 {
				return fmt.Errorf("%w: clustered wide block key overflow", storeio.ErrInvalidWrite)
			}
			blockBase = prev + 1
		}
	}

	blk, err := PrepareColumnarWideBlock(keys, wb, clusterByCols, skipTextCols, blockBase, nil)
	if err != nil {
		return err
	}
	_, err = c.publishWideBlocksLocked(state, []PreparedWideBlock{blk}, appendExisting)
	return err
}

func (c *Table) prepareWideColumnarRewriteLocked() (*fileStoreState, error) {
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
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return nil, nil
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
			return stats, fmt.Errorf("%w: clusterBy col %d out of range", columnbatch.ErrInvalidColumn, ci)
		}
	}

	var (
		blocks      []PreparedWideBlock
		curWB       columnbatch.WideBatch
		curKeys     ColumnarKeys
		blockBase   uint64 = 1
		inputLeaves int
		wideBuilder storeio.ColumnarWideLeafBuilder
		scanBatch   = columnbatch.GetBatch()
		scanKeys    *ColumnarKeys
	)
	defer columnbatch.PutBatch(scanBatch)
	if len(clusterByCols) == 0 {
		scanKeys = &ColumnarKeys{}
	}

	curWB.ResetSchema(c.options.ColumnarCols...)
	flushBlock := func() error {
		if curWB.Rows == 0 {
			return nil
		}
		blk, err := PrepareColumnarWideBlock(curKeys.Keys, &curWB, clusterByCols, skipTextCols, blockBase, &wideBuilder)
		if err != nil {
			return err
		}
		blocks = append(blocks, blk)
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
		_, err = c.decodeColumnarLeafLease(&lease, route.Bucket, nil, scanBatch, scanKeys, func(b *columnbatch.Batch) error {
			for r := 0; r < b.Rows; r++ {
				if curWB.Rows == storeio.ColumnarWideLeafMaxRows {
					if ferr := flushBlock(); ferr != nil {
						return ferr
					}
				}
				if aerr := appendWideRowFromBatch(&curWB, b, r); aerr != nil {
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
	if len(blocks) == 0 {
		return stats, nil
	}
	stats, err = c.publishWideBlocksLocked(state, blocks, false)
	stats.InputLeaves = inputLeaves
	return stats, err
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
		return stats, fmt.Errorf("%w: partition col %d out of range", columnbatch.ErrInvalidColumn, partCol)
	}
	partType := c.options.ColumnarCols[partCol].Type
	if partType != columnbatch.TypeInt64 && partType != columnbatch.TypeDecimal {
		return stats, fmt.Errorf("%w: ExpireWideColumnarBefore requires int64/decimal column, got %v", columnbatch.ErrInvalidColumn, partType)
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	state, err := c.prepareWideColumnarRewriteLocked()
	if err != nil || state == nil {
		return stats, err
	}

	type expireAction uint8
	const (
		expireDrop expireAction = iota
		expireKeep
		expireFilter
	)
	type leafPlan struct {
		ref    storeio.PageRef
		bucket storeio.BucketID
		action expireAction
		rows   uint64
	}
	catBounds := c.primaryCatalogBounds(state)
	var plans []leafPlan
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
		var action expireAction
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
		plans = append(plans, leafPlan{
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
	stats.InputLeaves = len(plans)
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
	var (
		wideBuilder storeio.ColumnarWideLeafBuilder
		leafBuf     = leafLease.Bytes()[:storeio.CommonPrimaryLeafMaxExtentBytes]
		sealStats   WideSealStats
		scanBatch   = columnbatch.GetBatch()
		scanKeys    ColumnarKeys
	)
	defer columnbatch.PutBatch(scanBatch)

	for _, lp := range plans {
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
			var filteredWB columnbatch.WideBatch
			filteredWB.ResetSchema(c.options.ColumnarCols...)
			var filteredKeys ColumnarKeys
			var droppedInLeaf uint64
			_, err = c.decodeColumnarLeafLease(&lease, lp.bucket, nil, scanBatch, &scanKeys, func(b *columnbatch.Batch) error {
				pCol := &b.Cols[partCol]
				for r := 0; r < b.Rows; r++ {
					if !pCol.IsNull(r) && pCol.I64[r] < cutoff {
						droppedInLeaf++
						continue
					}
					if aerr := appendWideRowFromBatch(&filteredWB, b, r); aerr != nil {
						return aerr
					}
					filteredKeys.appendWideKey(scanKeys.Keys[r])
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
			block, err := PrepareColumnarWideBlock(filteredKeys.Keys, &filteredWB, nil, skipTextCols, 1, &wideBuilder)
			if err != nil {
				return stats, err
			}
			if err := c.stagePreparedWideBlock(tx, colBuilder, &block.blk, leafBuf, &wideBuilder, &sealStats); err != nil {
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
