package durable

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibekit/crc32c"
)

const (
	wideCacheDefaultBudget = 16 << 20
	wideCacheMinBudget     = 4 << 20
	wideCacheMaxBudget     = 32 << 20
	wideCacheChunkRows     = columnbatch.MaxBatchRows
	wideCacheSlotKeyBlock  = -1
)

// wideCachedKeyBlock holds an immutable, uncompressed VCSB restart-anchor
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
		dir.cachedKeyBlock.Store(nil)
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

func cloneColumnImmutable(src *columnbatch.Column) *columnbatch.Column {
	dst := &columnbatch.Column{
		Name:  strings.Clone(src.Name),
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
	if kb := entry.cachedKeyBlock.Load(); kb != nil && kb.rows == rows {
		return kb, nil
	}
	budget := c.wideCacheBudget()
	est := int64(entry.total) + 64
	if est <= 0 || est > budget/2 {
		return nil, nil
	}
	data, err := c.readColumnarOverflowChainInto(make([]byte, 0, int(entry.total)), entry.head, entry.total, state)
	if err != nil {
		return nil, err
	}
	kb := &wideCachedKeyBlock{data: data, rows: rows}
	if entry.cachedKeyBlock.CompareAndSwap(nil, kb) {
		if !c.wideCache.record(entry, wideCacheSlotKeyBlock, est, budget) {
			return nil, nil
		}
		return kb, nil
	}
	if cur := entry.cachedKeyBlock.Load(); cur != nil && cur.rows == rows {
		return cur, nil
	}
	return kb, nil
}

func readKeyBlockRestartOff(data []byte, idx int, tableBytes, total uint64) (uint64, error) {
	p := idx * 4
	rOff := uint64(binary.LittleEndian.Uint32(data[p : p+4]))
	if rOff < tableBytes || rOff >= total {
		return 0, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if idx == 0 && rOff != tableBytes {
		return 0, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return rOff, nil
}

func readKeyBlockAnchor(data []byte, rOff, total uint64) ([]byte, error) {
	klen, vn := uvarintFromBytes(data[rOff:total])
	if vn <= 0 || klen == 0 || klen > columnarOverflowMaxKeyBytes || rOff+uint64(vn)+klen > total {
		return nil, storeio.ErrCommonPrimaryLeafCorrupt
	}
	start := rOff + uint64(vn)
	return data[start : start+klen], nil
}

func findKeyInCachedKeyBlock(data []byte, rows int, key []byte) (int, bool, error) {
	if rows <= 0 || len(key) == 0 || len(key) > columnarOverflowMaxKeyBytes {
		return 0, false, nil
	}
	numRestarts := (rows + columnarOverflowKeyRestartInt - 1) / columnarOverflowKeyRestartInt
	tableBytes := uint64(numRestarts) * 4
	total := uint64(len(data))
	if tableBytes == 0 || tableBytes > total {
		return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if _, err := readKeyBlockRestartOff(data, 0, tableBytes, total); err != nil {
		return 0, false, err
	}
	lo, hi := 0, numRestarts
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		rOff, err := readKeyBlockRestartOff(data, mid, tableBytes, total)
		if err != nil {
			return 0, false, err
		}
		anchor, err := readKeyBlockAnchor(data, rOff, total)
		if err != nil {
			return 0, false, err
		}
		cmp := bytes.Compare(key, anchor)
		if cmp == 0 {
			return mid * columnarOverflowKeyRestartInt, true, nil
		}
		if cmp < 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	block := lo - 1
	if block < 0 {
		return 0, false, nil
	}
	startOff, err := readKeyBlockRestartOff(data, block, tableBytes, total)
	if err != nil {
		return 0, false, err
	}
	endOff := total
	if block+1 < numRestarts {
		endOff, err = readKeyBlockRestartOff(data, block+1, tableBytes, total)
		if err != nil {
			return 0, false, err
		}
	}
	if endOff <= startOff || endOff-startOff > columnarOverflowMaxRunBytes {
		return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	run := data[startOff:endOff]
	runLen := len(run)
	rowStart := block * columnarOverflowKeyRestartInt
	rowEnd := min(rowStart+columnarOverflowKeyRestartInt, rows)
	klen, vn := uvarintFromBytes(run)
	if vn <= 0 || klen == 0 || klen > columnarOverflowMaxKeyBytes || uint64(runLen-vn) < klen {
		return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	var (
		prevBuf    [columnarOverflowMaxKeyBytes]byte
		curBuf     [columnarOverflowMaxKeyBytes]byte
		prevLen    = int(klen)
		pos        = vn + prevLen
		matched    bool
		matchedRow int
	)
	copy(prevBuf[:prevLen], run[vn:pos])
	if bytes.Equal(key, prevBuf[:prevLen]) {
		matched = true
		matchedRow = rowStart
	}
	for row := rowStart + 1; row < rowEnd; row++ {
		shared, suffixLen, nextPos, ok := columnbatch.DecodeFrontKeyDelta(run, pos, prevLen)
		if !ok || shared+suffixLen == 0 {
			return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		pos = nextPos
		keyLen := shared + suffixLen
		copy(curBuf[:shared], prevBuf[:shared])
		copy(curBuf[shared:keyLen], run[pos:pos+suffixLen])
		pos += suffixLen
		if bytes.Compare(prevBuf[:prevLen], curBuf[:keyLen]) >= 0 {
			return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if !matched && bytes.Equal(key, curBuf[:keyLen]) {
			matched = true
			matchedRow = row
		}
		copy(prevBuf[:keyLen], curBuf[:keyLen])
		prevLen = keyLen
	}
	if pos != runLen {
		return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if matched {
		return matchedRow, true, nil
	}
	return 0, false, nil
}

func boundRowInCachedKeyBlock(data []byte, rows int, target []byte, exclusive bool) (int, error) {
	numRestarts := (rows + columnarOverflowKeyRestartInt - 1) / columnarOverflowKeyRestartInt
	tableBytes := uint64(numRestarts) * 4
	total := uint64(len(data))
	if tableBytes == 0 || tableBytes > total {
		return 0, storeio.ErrCommonPrimaryLeafCorrupt
	}
	lo, hi := 0, numRestarts
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		rOff, err := readKeyBlockRestartOff(data, mid, tableBytes, total)
		if err != nil {
			return 0, err
		}
		anchor, err := readKeyBlockAnchor(data, rOff, total)
		if err != nil {
			return 0, err
		}
		cmp := bytes.Compare(anchor, target)
		if cmp > 0 || (!exclusive && cmp == 0) {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	if lo == 0 {
		return 0, nil
	}
	block := lo - 1
	startOff, err := readKeyBlockRestartOff(data, block, tableBytes, total)
	if err != nil {
		return 0, err
	}
	endOff := total
	if block+1 < numRestarts {
		endOff, err = readKeyBlockRestartOff(data, block+1, tableBytes, total)
		if err != nil {
			return 0, err
		}
	}
	if endOff <= startOff || endOff-startOff > columnarOverflowMaxRunBytes {
		return 0, storeio.ErrCommonPrimaryLeafCorrupt
	}
	run := data[startOff:endOff]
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

func copyColumnarRowRangeInto(dst *columnbatch.Batch, srcCols []*columnbatch.Column, startRow, rowCount int) {
	dst.Rows = rowCount
	dst.ClearSel()
	n := len(srcCols)
	if cap(dst.Cols) < n {
		dst.Cols = make([]columnbatch.Column, n)
	} else {
		dst.Cols = dst.Cols[:n]
	}
	for i, src := range srcCols {
		copyColumnRangeInto(&dst.Cols[i], src, startRow, rowCount)
	}
}

func (c *Table) decodeMiniStripeChunk(
	state *fileStoreState,
	entry *columnarOverflowDirEntry,
	r *overflowChainReader,
	colIdx *overflowStripeColIndex,
	chunkStart, chunkRows int,
	cols []int,
	dst *columnbatch.Batch,
) (handled bool, err error) {
	miniLen := uint64(columnarStripeHeaderBytes)
	for _, ci := range cols {
		if ci < 0 || ci >= colIdx.numCols {
			return true, columnbatch.ErrBoundsExceeded
		}
		sp := colIdx.cols[ci]
		if sp.endOff <= sp.startOff {
			return true, columnbatch.ErrCorruptStream
		}
		miniLen += uint64(sp.endOff - sp.startOff)
		if miniLen > columnarOverflowMaxMiniStripe {
			return false, nil
		}
	}
	if cap(r.miniStripe) < int(miniLen) {
		r.miniStripe = make([]byte, int(miniLen))
	} else {
		r.miniStripe = r.miniStripe[:int(miniLen)]
	}
	mini := r.miniStripe
	copy(mini[0:4], "VCSB")
	mini[4] = columnbatch.StripeVersion
	mini[5] = 0
	binary.LittleEndian.PutUint16(mini[6:8], uint16(len(cols)))
	binary.LittleEndian.PutUint32(mini[8:12], uint32(colIdx.rows))
	binary.LittleEndian.PutUint32(mini[12:16], 0)

	pos := columnarStripeHeaderBytes
	for _, ci := range cols {
		sp := colIdx.cols[ci]
		n := int(sp.endOff - sp.startOff)
		if err := r.readAt(c, state, entry, uint64(sp.startOff), mini[pos:pos+n]); err != nil {
			return true, err
		}
		pos += n
	}

	if colIdx.rows <= columnbatch.MaxBatchRows && chunkStart == 0 && chunkRows == colIdx.rows {
		if err := columnbatch.DecodeBatchProjectedTrustedCRCInto(dst, mini, nil); err != nil {
			return true, err
		}
		return true, nil
	}
	if colIdx.rows <= columnbatch.MaxBatchRows && chunkRows == 1 {
		if err := columnbatch.DecodeRowProjectedTrustedCRCInto(dst, mini, chunkStart, nil); err != nil {
			return true, err
		}
		return true, nil
	}
	crc := crc32c.Update(crc32c.Checksum(mini[:12]), mini[columnarStripeHeaderBytes:])
	binary.LittleEndian.PutUint32(mini[12:16], crc)
	sc := columnarWidePointScratch.Get()
	defer columnarWidePointScratch.Put(sc)
	if err := columnbatch.DecodeWideStripeChunkWithScratchInto(dst, mini, chunkStart, chunkRows, nil, sc); err != nil {
		return true, err
	}
	return true, nil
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
	var srcStack [64]*columnbatch.Column
	var srcCols []*columnbatch.Column
	if cols == nil {
		if dc.numCols <= len(srcStack) {
			srcCols = srcStack[:dc.numCols]
		} else {
			srcCols = make([]*columnbatch.Column, dc.numCols)
		}
		for i := range dc.numCols {
			col := dc.slots[base+i].Load()
			if col == nil {
				return false
			}
			srcCols[i] = col
		}
	} else {
		if len(cols) <= len(srcStack) {
			srcCols = srcStack[:len(cols)]
		} else {
			srcCols = make([]*columnbatch.Column, len(cols))
		}
		for i, ci := range cols {
			if ci < 0 || ci >= dc.numCols {
				return false
			}
			col := dc.slots[base+ci].Load()
			if col == nil {
				return false
			}
			srcCols[i] = col
		}
	}
	copyColumnarRowRangeInto(dst, srcCols, startRow-chunkStart, rowCount)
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
	cloned := cloneColumnImmutable(col)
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
	colIdx *overflowStripeColIndex,
	dc *wideDecodedCols,
	chunkIdx, rows int,
	missing []int,
	budget int64,
) (bool, error) {
	chunkStart := chunkIdx * wideCacheChunkRows
	chunkRows := min(wideCacheChunkRows, rows-chunkStart)
	base := chunkIdx * colIdx.numCols
	tmp := columnbatch.GetBatch()
	defer columnbatch.PutBatch(tmp)

	decodeOne := func(group []int) (bool, error) {
		handled, err := c.decodeMiniStripeChunk(state, entry, r, colIdx, chunkStart, chunkRows, group, tmp)
		if err != nil || !handled {
			return handled, err
		}
		for i, ci := range group {
			if dc.slots[base+ci].Load() != nil {
				continue
			}
			if c.publishWideCacheColumn(entry, dc, base+ci, &tmp.Cols[i], budget) == nil {
				return false, nil
			}
		}
		return true, nil
	}

	if len(missing) < colIdx.numCols {
		ok, err := decodeOne(missing)
		if err != nil {
			return true, err
		}
		if ok {
			return true, nil
		}
	}
	var single [1]int
	for _, ci := range missing {
		single[0] = ci
		ok, err := decodeOne(single[:])
		if err != nil {
			return true, err
		}
		if !ok {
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
	sHead storeio.PageRef,
	sTotal uint32,
	rows, startRow, rowCount int,
	cols []int,
	dst *columnbatch.Batch,
) (handled bool, err error) {
	if rowCount == 0 || (cols != nil && len(cols) == 0) {
		dst.Cols = dst.Cols[:0]
		dst.Rows = rowCount
		dst.ClearSel()
		return true, nil
	}
	if startRow < 0 || rowCount < 0 || startRow > rows || rowCount > rows-startRow || rowCount > wideCacheChunkRows {
		return true, columnbatch.ErrBoundsExceeded
	}
	entry, err := c.getOrBuildOverflowDir(sHead, sTotal, state)
	if err != nil {
		return true, err
	}
	if c.tryLockFreeWideCacheCopy(entry, startRow, rowCount, cols, dst) {
		return true, nil
	}
	chunkIdx := startRow / wideCacheChunkRows
	chunkStart := chunkIdx * wideCacheChunkRows
	if startRow+rowCount > chunkStart+wideCacheChunkRows {
		return false, nil
	}

	r := overflowChainReaderPool.Get()
	r.cachedEntry = nil
	r.cachedSpanIdx = -1
	defer overflowChainReaderPool.Put(r)

	colIdx, err := c.getOrBuildOverflowStripeColIndex(state, entry, r)
	if err != nil {
		return true, err
	}
	if colIdx.rows != rows {
		return true, columnbatch.ErrCorruptStream
	}
	reqCols := cols
	var allStack [64]int
	if reqCols == nil {
		if colIdx.numCols <= len(allStack) {
			reqCols = allStack[:colIdx.numCols]
		} else {
			reqCols = make([]int, colIdx.numCols)
		}
		for i := range colIdx.numCols {
			reqCols[i] = i
		}
	} else {
		for _, ci := range reqCols {
			if ci < 0 || ci >= colIdx.numCols {
				return true, columnbatch.ErrBoundsExceeded
			}
		}
	}

	dc := getOrInitWideDecodedCols(entry, colIdx.numCols, rows)
	base := chunkIdx * colIdx.numCols
	var missStack [64]int
	missing := missStack[:0]
	for _, ci := range reqCols {
		if dc.slots[base+ci].Load() == nil {
			dup := false
			for _, m := range missing {
				if m == ci {
					dup = true
					break
				}
			}
			if !dup {
				missing = append(missing, ci)
			}
		}
	}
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
