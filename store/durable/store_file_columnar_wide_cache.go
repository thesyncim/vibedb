package durable

import (
	"math/bits"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

const (
	wideCacheDefaultBudget = 16 << 20
	wideCacheMinBudget     = 4 << 20
	wideCacheMaxBudget     = 32 << 20
	wideCacheChunkRows     = columnbatch.MaxBatchRows
	wideCacheSlotKeyBlock  = -1
)

// wideCachedKeyBlock holds an immutable, uncompressed VCLF restart-anchor
// front-coded key block decoded from an overflow key chain.
type wideCachedKeyBlock struct {
	data []byte
	rows int
}

// wideDecodedCols holds lock-free atomic slots for decoded column chunks of a
// wide overflow stripe. Slots are indexed by chunkIdx*numCols + colIdx.
// Each published *columnbatch.Column is strictly immutable.
type wideDecodedCols struct {
	numCols   int
	numChunks int
	slots     []atomic.Pointer[columnbatch.Column]
}

type wideCacheFIFOEntry struct {
	dir  *columnarOverflowDirEntry
	slot int
	size int64
}

// wideColumnarCache strictly bounds memory retained by decoded wide-leaf
// column chunks and uncompressed key blocks attached to overflowDir entries.
// Reads never acquire mu; mu is only taken on cache miss insertion and Close.
type wideColumnarCache struct {
	mu        sync.Mutex
	closed    bool
	budget    int64
	usedBytes int64
	ring      []wideCacheFIFOEntry
	head      int
	count     int
}

func (c *Table) wideCacheBudget() int64 {
	if c == nil {
		return wideCacheDefaultBudget
	}
	if b := atomic.LoadInt64(&c.wideCache.budget); b > 0 {
		return b
	}
	if c.options.ResidentBytes <= 0 {
		return wideCacheDefaultBudget
	}
	b := c.options.ResidentBytes / 4
	if b < wideCacheMinBudget {
		return wideCacheMinBudget
	}
	if b > wideCacheMaxBudget {
		return wideCacheMaxBudget
	}
	return b
}

func clearWideCacheSlot(dir *columnarOverflowDirEntry, slot int) {
	if dir == nil {
		return
	}
	if slot == wideCacheSlotKeyBlock {
		// The entry owns its immutable key bytes. Evict the slot, never
		// the data under a reader. A collision may already have replaced it.
		if dir.slot.CompareAndSwap(dir, nil) {
			dir.release()
		}
		return
	}
	if dc := dir.decodedCols.Load(); dc != nil && slot >= 0 && slot < len(dc.slots) {
		dc.slots[slot].Store(nil)
	}
}

func (wc *wideColumnarCache) record(dir *columnarOverflowDirEntry, slot int, size, budget int64) bool {
	wc.mu.Lock()
	if wc.closed || size <= 0 || budget <= 0 || size > budget/2 {
		wc.mu.Unlock()
		clearWideCacheSlot(dir, slot)
		return false
	}
	for wc.usedBytes+size > budget && wc.count > 0 {
		old := wc.ring[wc.head]
		wc.ring[wc.head] = wideCacheFIFOEntry{}
		wc.head++
		if wc.head == len(wc.ring) {
			wc.head = 0
		}
		wc.count--
		wc.usedBytes -= old.size
		clearWideCacheSlot(old.dir, old.slot)
		old.dir.release()
	}
	if wc.count == len(wc.ring) {
		newCap := len(wc.ring) * 2
		if newCap < 64 {
			newCap = 64
		}
		next := make([]wideCacheFIFOEntry, newCap)
		if wc.count > 0 {
			n := copy(next, wc.ring[wc.head:])
			copy(next[n:], wc.ring[:wc.head])
		}
		wc.ring = next
		wc.head = 0
	}
	tail := wc.head + wc.count
	if tail >= len(wc.ring) {
		tail -= len(wc.ring)
	}
	dir.refs.Add(1) // transfer a separate pin to the FIFO while the reader holds its own
	wc.ring[tail] = wideCacheFIFOEntry{dir: dir, slot: slot, size: size}
	wc.count++
	wc.usedBytes += size
	wc.mu.Unlock()
	return true
}

func (wc *wideColumnarCache) clear() {
	wc.mu.Lock()
	wc.closed = true
	for i := 0; i < wc.count; i++ {
		idx := wc.head + i
		if idx >= len(wc.ring) {
			idx -= len(wc.ring)
		}
		old := wc.ring[idx]
		wc.ring[idx] = wideCacheFIFOEntry{}
		clearWideCacheSlot(old.dir, old.slot)
		old.dir.release()
	}
	wc.ring = nil
	wc.head = 0
	wc.count = 0
	wc.usedBytes = 0
	wc.mu.Unlock()
}

func (wc *wideColumnarCache) currentUsedBytes() int64 {
	wc.mu.Lock()
	n := wc.usedBytes
	wc.mu.Unlock()
	return n
}

func estimateColumnBytes(col *columnbatch.Column) int64 {
	if col == nil {
		return 0
	}
	return int64(cap(col.I64))*8 +
		int64(cap(col.F64))*8 +
		int64(cap(col.Arena)) +
		int64(cap(col.Refs))*8 +
		int64(cap(col.Nulls))*8 +
		int64(cap(col.Bools))*8 +
		int64(cap(col.DictRefs))*8 +
		int64(cap(col.DictCodes))*4 +
		int64(cap(col.Kinds)) +
		int64(cap(col.Words))*8 +
		256
}

func (c *Table) cloneColumnImmutable(src *columnbatch.Column, ci int) *columnbatch.Column {
	// Published names must outlive the decode scratch. Reuse an identical
	// table-owned schema string, including when a column is projected twice.
	name := src.Name
	if ci < len(c.options.ColumnarCols) && c.options.ColumnarCols[ci].Name == name {
		name = c.options.ColumnarCols[ci].Name
	} else {
		name = strings.Clone(name)
	}
	dst := &columnbatch.Column{
		Name:  name,
		Type:  src.Type,
		Scale: src.Scale,
		Rows:  src.Rows,
	}
	if src.HasNulls() && len(src.Nulls) > 0 {
		dst.Nulls = make([]uint64, len(src.Nulls))
		copy(dst.Nulls, src.Nulls)
		for i, w := range src.Nulls {
			if w != 0 {
				dst.SetNull(i*64 + bits.TrailingZeros64(w))
				break
			}
		}
	}
	switch src.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		if n := max(len(src.I64), src.Rows); n > 0 {
			dst.I64 = make([]int64, n)
			copy(dst.I64, src.I64)
		}
	case columnbatch.TypeFloat64:
		if n := max(len(src.F64), src.Rows); n > 0 {
			dst.F64 = make([]float64, n)
			copy(dst.F64, src.F64)
		}
	case columnbatch.TypeBool:
		if n := max(len(src.Bools), columnbatch.NullWords(src.Rows)); n > 0 {
			dst.Bools = make([]uint64, n)
			copy(dst.Bools, src.Bools)
		}
	case columnbatch.TypeBytes:
		if len(src.Refs) > 0 {
			dst.Refs = make([]uint64, len(src.Refs))
			copy(dst.Refs, src.Refs)
		}
		if len(src.Arena) > 0 {
			dst.Arena = make([]byte, len(src.Arena))
			copy(dst.Arena, src.Arena)
		}
	case columnbatch.TypeDynamic:
		if len(src.Kinds) > 0 {
			dst.Kinds = make([]uint8, len(src.Kinds))
			copy(dst.Kinds, src.Kinds)
		}
		if len(src.Words) > 0 {
			dst.Words = make([]uint64, len(src.Words))
			copy(dst.Words, src.Words)
		}
		if len(src.Arena) > 0 {
			dst.Arena = make([]byte, len(src.Arena))
			copy(dst.Arena, src.Arena)
		}
	}
	return dst
}

func (c *Table) getOrCacheOverflowKeyBlock(
	state *fileStoreState,
	entry *columnarOverflowDirEntry,
	rows int,
) (*wideCachedKeyBlock, error) {
	if kb := entry.cachedKeyBlock.Load(); kb != nil {
		if kb.rows != rows {
			return nil, storeio.ErrCommonPrimaryLeafCorrupt
		}
		return kb, nil
	}
	if !validOverflowKeySize(rows, entry.total) {
		return nil, ErrOverflowChainCorrupt
	}
	budget := c.wideCacheBudget()
	if uint64(entry.total) > uint64(budget/2) {
		return nil, nil
	}
	est := int64(overflowCapacity(int(entry.total))) + 64
	if est > budget/2 {
		return nil, nil
	}

	// Readers hold an entry pin through their last key access. Publish once
	// per entry, even if another reader evicts it during validation.
	entry.dirMu.Lock()
	defer entry.dirMu.Unlock()
	if kb := entry.cachedKeyBlock.Load(); kb != nil {
		if kb.rows != rows {
			return nil, storeio.ErrCommonPrimaryLeafCorrupt
		}
		return kb, nil
	}
	buf, err := entry.mem.reserve(&entry.payload, int(entry.total))
	if err != nil {
		return nil, err
	}
	data, err := c.appendColumnarOverflowChain(buf[:0], entry.head, entry.total, state)
	if err != nil {
		entry.payload.Release()
		return nil, err
	}
	if columnbatch.ValidateKeyBlock(data, rows) != nil {
		entry.payload.Release()
		return nil, storeio.ErrCommonPrimaryLeafCorrupt
	}
	entry.key = wideCachedKeyBlock{data: data, rows: rows}
	if !c.wideCache.record(entry, wideCacheSlotKeyBlock, est, budget) {
		entry.key = wideCachedKeyBlock{}
		entry.payload.Release()
		return nil, nil
	}
	entry.cachedKeyBlock.Store(&entry.key)
	return &entry.key, nil
}

func getOrInitWideDecodedCols(entry *columnarOverflowDirEntry, numCols, rows int) *wideDecodedCols {
	if dc := entry.decodedCols.Load(); dc != nil && dc.numCols == numCols {
		return dc
	}
	numChunks := (rows + wideCacheChunkRows - 1) / wideCacheChunkRows
	if numChunks < 1 {
		numChunks = 1
	}
	cand := &wideDecodedCols{
		numCols:   numCols,
		numChunks: numChunks,
		slots:     make([]atomic.Pointer[columnbatch.Column], numChunks*numCols),
	}
	if entry.decodedCols.CompareAndSwap(nil, cand) {
		return cand
	}
	return entry.decodedCols.Load()
}

func copyBitRange(dst, src []uint64, startBit, bitCount int) bool {
	nw := columnbatch.NullWords(bitCount)
	if bitCount == 1 {
		w := (src[startBit>>6] >> uint(startBit&63)) & 1
		dst[0] = w
		return w != 0
	}
	bitShift := uint(startBit & 63)
	wOff := startBit >> 6
	var anySet bool
	if bitShift == 0 {
		for i := range nw {
			w := src[wOff+i]
			if i == nw-1 && (bitCount&63) != 0 {
				w &= (uint64(1) << uint(bitCount&63)) - 1
			}
			dst[i] = w
			if w != 0 {
				anySet = true
			}
		}
		return anySet
	}
	for i := range nw {
		w := src[wOff+i] >> bitShift
		if wOff+i+1 < len(src) {
			w |= src[wOff+i+1] << (64 - bitShift)
		}
		if i == nw-1 && (bitCount&63) != 0 {
			w &= (uint64(1) << uint(bitCount&63)) - 1
		}
		dst[i] = w
		if w != 0 {
			anySet = true
		}
	}
	return anySet
}

func copyColumnRangeInto(dc, src *columnbatch.Column, startRow, rowCount int) {
	dc.Init(columnbatch.ColSpec{Name: src.Name, Type: src.Type, Scale: src.Scale})
	nw := columnbatch.NullWords(rowCount)
	if cap(dc.Nulls) < nw {
		dc.Nulls = make([]uint64, nw)
	} else {
		dc.Nulls = dc.Nulls[:nw]
	}
	if src.HasNulls() && len(src.Nulls) > 0 {
		if copyBitRange(dc.Nulls, src.Nulls, startRow, rowCount) {
			for i, w := range dc.Nulls {
				if w != 0 {
					dc.SetNull(i*64 + bits.TrailingZeros64(w))
					break
				}
			}
		}
	} else {
		clear(dc.Nulls)
	}

	endRow := startRow + rowCount
	switch src.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		if cap(dc.I64) < rowCount {
			dc.I64 = make([]int64, rowCount)
		} else {
			dc.I64 = dc.I64[:rowCount]
		}
		if endRow <= len(src.I64) {
			if rowCount == 1 {
				dc.I64[0] = src.I64[startRow]
			} else {
				copy(dc.I64, src.I64[startRow:endRow])
			}
		} else {
			clear(dc.I64)
			if startRow < len(src.I64) {
				copy(dc.I64, src.I64[startRow:])
			}
		}
	case columnbatch.TypeFloat64:
		if cap(dc.F64) < rowCount {
			dc.F64 = make([]float64, rowCount)
		} else {
			dc.F64 = dc.F64[:rowCount]
		}
		if endRow <= len(src.F64) {
			if rowCount == 1 {
				dc.F64[0] = src.F64[startRow]
			} else {
				copy(dc.F64, src.F64[startRow:endRow])
			}
		} else {
			clear(dc.F64)
			if startRow < len(src.F64) {
				copy(dc.F64, src.F64[startRow:])
			}
		}
	case columnbatch.TypeBool:
		if cap(dc.Bools) < nw {
			dc.Bools = make([]uint64, nw)
		} else {
			dc.Bools = dc.Bools[:nw]
		}
		if endWord := columnbatch.NullWords(endRow); endWord <= len(src.Bools) {
			copyBitRange(dc.Bools, src.Bools, startRow, rowCount)
		} else {
			clear(dc.Bools)
			if len(src.Bools) > 0 && (startRow>>6) < len(src.Bools) {
				if avail := min(rowCount, len(src.Bools)*64-startRow); avail > 0 {
					copyBitRange(dc.Bools[:columnbatch.NullWords(avail)], src.Bools, startRow, avail)
				}
			}
		}
	case columnbatch.TypeBytes:
		copyBytesColumnRangeInto(dc, src, startRow, rowCount)
	case columnbatch.TypeDynamic:
		copyDynamicColumnRangeInto(dc, src, startRow, rowCount)
	}
	dc.Rows = rowCount
}

func copyBytesColumnRangeInto(dc, src *columnbatch.Column, startRow, rowCount int) {
	if cap(dc.Refs) < rowCount {
		dc.Refs = make([]uint64, rowCount)
	} else {
		dc.Refs = dc.Refs[:rowCount]
	}
	totalBytes := 0
	for r := range rowCount {
		sr := startRow + r
		if !src.IsNull(sr) {
			_, n := columnbatch.UnpackRef(src.Refs[sr])
			totalBytes += n
		}
	}
	if cap(dc.Arena) < totalBytes {
		dc.Arena = make([]byte, 0, totalBytes)
	} else {
		dc.Arena = dc.Arena[:0]
	}
	for r := range rowCount {
		sr := startRow + r
		if src.IsNull(sr) {
			dc.Refs[r] = 0
			continue
		}
		off, n := columnbatch.UnpackRef(src.Refs[sr])
		dstOff := len(dc.Arena)
		dc.Arena = append(dc.Arena, src.Arena[off:off+n]...)
		dc.Refs[r] = columnbatch.PackRef(dstOff, n)
	}
}

func copyDynamicColumnRangeInto(dc, src *columnbatch.Column, startRow, rowCount int) {
	if cap(dc.Kinds) < rowCount {
		dc.Kinds = make([]uint8, rowCount)
	} else {
		dc.Kinds = dc.Kinds[:rowCount]
	}
	if cap(dc.Words) < rowCount {
		dc.Words = make([]uint64, rowCount)
	} else {
		dc.Words = dc.Words[:rowCount]
	}
	totalBytes := 0
	for r := range rowCount {
		sr := startRow + r
		if src.IsNull(sr) {
			continue
		}
		k := columnbatch.DynamicKind(src.Kinds[sr])
		if k == columnbatch.DynBytes || k == columnbatch.DynJSON {
			_, n := columnbatch.UnpackRef(src.Words[sr])
			totalBytes += n
		}
	}
	if cap(dc.Arena) < totalBytes {
		dc.Arena = make([]byte, 0, totalBytes)
	} else {
		dc.Arena = dc.Arena[:0]
	}
	for r := range rowCount {
		sr := startRow + r
		if src.IsNull(sr) {
			dc.Kinds[r] = uint8(columnbatch.DynNull)
			dc.Words[r] = 0
			continue
		}
		k := src.Kinds[sr]
		dc.Kinds[r] = k
		dk := columnbatch.DynamicKind(k)
		if dk == columnbatch.DynBytes || dk == columnbatch.DynJSON {
			off, n := columnbatch.UnpackRef(src.Words[sr])
			dstOff := len(dc.Arena)
			dc.Arena = append(dc.Arena, src.Arena[off:off+n]...)
			dc.Words[r] = columnbatch.PackRef(dstOff, n)
		} else {
			dc.Words[r] = src.Words[sr]
		}
	}
}

func (c *Table) tryLockFreeWideCacheCopy(
	entry *columnarOverflowDirEntry,
	startRow, rowCount int,
	cols []int,
	dst *columnbatch.Batch,
) bool {
	dc := entry.decodedCols.Load()
	if dc == nil {
		return false
	}
	chunkIdx := startRow / wideCacheChunkRows
	if chunkIdx < 0 || chunkIdx >= dc.numChunks {
		return false
	}
	chunkStart := chunkIdx * wideCacheChunkRows
	if startRow+rowCount > chunkStart+wideCacheChunkRows {
		return false
	}
	base := chunkIdx * dc.numCols
	// Copy from one immutable column at a time. Its Go reference remains
	// valid across FIFO eviction. A miss restarts the entire copy after
	// population, and a partial destination is never reported as a hit.
	n := len(cols)
	if cols == nil {
		n = dc.numCols
	}
	if cap(dst.Cols) < n {
		next := make([]columnbatch.Column, n)
		copy(next, dst.Cols[:cap(dst.Cols)])
		dst.Cols = next
	} else {
		dst.Cols = dst.Cols[:n]
	}
	for i := range n {
		ci := i
		if cols != nil {
			ci = cols[i]
			if ci < 0 || ci >= dc.numCols {
				return false
			}
		}
		src := dc.slots[base+ci].Load()
		if src == nil {
			return false
		}
		copyColumnRangeInto(&dst.Cols[i], src, startRow-chunkStart, rowCount)
	}
	dst.Rows = rowCount
	dst.ClearSel()
	return true
}

func estimateExactColumnBytes(col *columnbatch.Column) int64 {
	if col == nil {
		return 0
	}
	return int64(len(col.I64))*8 +
		int64(len(col.F64))*8 +
		int64(len(col.Arena)) +
		int64(len(col.Refs))*8 +
		int64(len(col.Nulls))*8 +
		int64(len(col.Bools))*8 +
		int64(len(col.Kinds)) +
		int64(len(col.Words))*8 +
		256
}

func (c *Table) publishWideCacheColumn(
	entry *columnarOverflowDirEntry,
	dc *wideDecodedCols,
	slotIdx int,
	col *columnbatch.Column,
	budget int64,
) *columnbatch.Column {
	est := estimateExactColumnBytes(col)
	if est <= 0 || est > budget/2 {
		return nil
	}
	cloned := c.cloneColumnImmutable(col, slotIdx%dc.numCols)
	est = estimateColumnBytes(cloned)
	if est <= 0 || est > budget/2 {
		return nil
	}
	if dc.slots[slotIdx].CompareAndSwap(nil, cloned) {
		if !c.wideCache.record(entry, slotIdx, est, budget) {
			return nil
		}
		return cloned
	}
	return dc.slots[slotIdx].Load()
}

func (c *Table) populateWideCacheChunk(
	state *fileStoreState,
	entry *columnarOverflowDirEntry,
	r *overflowChainReader,
	colIdx *columnbatch.StripeDirectory,
	dc *wideDecodedCols,
	chunkIdx, rows int,
	missing []int,
	budget int64,
) (bool, error) {
	chunkStart := chunkIdx * wideCacheChunkRows
	chunkRows := min(wideCacheChunkRows, rows-chunkStart)
	base := chunkIdx * colIdx.NumCols()
	tmp := columnbatch.GetBatch()
	defer columnbatch.PutBatch(tmp)

	if err := c.decodeOverflowColumns(state, entry, r, colIdx, chunkStart, chunkRows, missing, tmp); err != nil {
		return true, err
	}
	for i, ci := range missing {
		if dc.slots[base+ci].Load() == nil && c.publishWideCacheColumn(entry, dc, base+ci, &tmp.Cols[i], budget) == nil {
			return false, nil
		}
	}
	return true, nil
}

// copyRowsFromWideCache serves [startRow, startRow+rowCount) for cols (nil for
// all columns) from the lock-free wide column cache, populating missing chunk
// slots on cache miss when within budget.
func (c *Table) copyRowsFromWideCache(
	state *fileStoreState,
	stripe overflowStripe,
	startRow, rowCount int,
	cols []int,
	dst *columnbatch.Batch,
) (handled bool, err error) {
	rows := stripe.rows
	if rowCount == 0 || (cols != nil && len(cols) == 0) {
		dst.Cols = dst.Cols[:0]
		dst.Rows = rowCount
		dst.ClearSel()
		return true, nil
	}
	if startRow < 0 || rowCount < 0 || startRow > rows || rowCount > rows-startRow || rowCount > wideCacheChunkRows {
		return true, columnbatch.ErrBoundsExceeded
	}
	entry, err := c.getOrBuildOverflowDir(stripe.head, stripe.total, state, stripe.cols)
	if err != nil {
		return true, err
	}
	defer entry.release()
	if c.tryLockFreeWideCacheCopy(entry, startRow, rowCount, cols, dst) {
		return true, nil
	}
	chunkIdx := startRow / wideCacheChunkRows
	chunkStart := chunkIdx * wideCacheChunkRows
	if startRow+rowCount > chunkStart+wideCacheChunkRows {
		return false, nil
	}

	r := entry.mem.reader()
	defer r.release()

	colIdx, err := c.overflowDirectory(state, entry, r)
	if err != nil {
		return true, err
	}
	if colIdx.Rows() != rows {
		return true, columnbatch.ErrCorruptStream
	}
	dc := getOrInitWideDecodedCols(entry, colIdx.NumCols(), rows)
	base := chunkIdx * dc.numCols
	// Duplicate projections need a single decode per missing column. The
	// reader owns the list and may immediately reuse it on its next scan.
	var seen [(columnbatch.MaxBatchCols + 63) / 64]uint64
	n := len(cols)
	if cols == nil {
		n = dc.numCols
	}
	missing := r.missing[:0]
	for i := range n {
		ci := i
		if cols != nil {
			ci = cols[i]
			if ci < 0 || ci >= dc.numCols {
				return true, columnbatch.ErrBoundsExceeded
			}
		}
		if dc.slots[base+ci].Load() == nil {
			word, bit := ci>>6, uint64(1)<<uint(ci&63)
			if seen[word]&bit == 0 {
				seen[word] |= bit
				missing = append(missing, ci)
			}
		}
	}
	r.missing = missing[:0]
	if len(missing) > 0 {
		budget := c.wideCacheBudget()
		ok, popErr := c.populateWideCacheChunk(state, entry, r, colIdx, dc, chunkIdx, rows, missing, budget)
		if popErr != nil {
			return true, popErr
		}
		if !ok {
			return false, nil
		}
	}
	if c.tryLockFreeWideCacheCopy(entry, startRow, rowCount, cols, dst) {
		return true, nil
	}
	return false, nil
}
