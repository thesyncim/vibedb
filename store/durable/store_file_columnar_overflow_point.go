package durable

import (
	"bytes"
	"encoding/binary"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibemem"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	// Partition overflowDir into equal key-chain (width == 0) and stripe-chain
	// (width > 0) halves so a block's key chain and stripe chain can never evict
	// each other during point lookups.
	columnarOverflowDirSlots      = 512
	columnarOverflowKeyRestartInt = columnbatch.KeyRestartInterval
	columnarOverflowMaxKeyBytes   = columnbatch.MaxLeafKeyBytes
	columnarOverflowMaxRunBytes   = columnarOverflowKeyRestartInt * (16 + columnarOverflowMaxKeyBytes)
)

// overflowStripe copies the leaf's framing before its page lease is released.
// The prefix length follows from the leaf, not from unverified overflow bytes.
type overflowStripe struct {
	head       storeio.PageRef
	total      uint32
	rows, cols int
}

func stripeRef(view *storeio.ColumnarPrimaryLeafView) overflowStripe {
	return overflowStripe{head: view.StripeOverflowHead(), total: view.StripeTotalBytes(), rows: view.Len(), cols: view.NumCols()}
}

type overflowPageSpan struct {
	ref        storeio.PageRef
	offset     uint64
	uncompLen  uint32
	compressed bool
}

// A slot owns one reference, each reader owns one through its last use of
// the spans or directory, and each decoded-cache record owns one until
// eviction. Replacing a slot cannot invalidate a concurrent or nested scan.
type columnarOverflowDirEntry struct {
	refs           atomic.Int64
	mem            *overflowMemory
	pool           *scratchlease.Pool[columnarOverflowDirEntry]
	slot           *atomic.Pointer[columnarOverflowDirEntry]
	payload        vibemem.Lease // either checked directory prefix or immutable key block
	key            wideCachedKeyBlock
	storeID        [16]byte
	head           storeio.PageRef
	total          uint32
	spans          []overflowPageSpan
	prefix         []byte
	dirMu          sync.Mutex
	dir            columnbatch.StripeDirectory
	stripeCols     atomic.Pointer[columnbatch.StripeDirectory]
	cachedKeyBlock atomic.Pointer[wideCachedKeyBlock]
	decodedCols    atomic.Pointer[wideDecodedCols]
}

// A racing reader can still have the address of an evicted entry. Never
// resurrect zero or overwrite refs during recycling. A successful retain
// may refer to a later use of the address, so recheck the slot and identity.
func (e *columnarOverflowDirEntry) retain() bool {
	for n := e.refs.Load(); n > 0; n = e.refs.Load() {
		if e.refs.CompareAndSwap(n, n+1) {
			return true
		}
	}
	return false
}

func (e *columnarOverflowDirEntry) release() {
	if e.refs.Add(-1) == 0 {
		e.recycle()
	}
}

func (e *columnarOverflowDirEntry) recycle() {
	e.stripeCols.Store(nil)
	e.dir = columnbatch.StripeDirectory{}
	e.cachedKeyBlock.Store(nil)
	e.decodedCols.Store(nil)
	e.prefix = nil
	e.key = wideCachedKeyBlock{}
	e.slot = nil
	if len(e.payload.Bytes()) > maxIdleKeyBytes {
		e.payload.Release()
	}
	// Allow two spans per 4 KiB of a maximum-size stripe. Very long
	// fragmented chains are valid but do not set the idle memory budget.
	e.spans = memlife.ReuseCap(e.spans, 2*storeio.ColumnarWideMaxStripeBytes/4096)
	if !e.pool.Put(e) {
		e.payload.Release()
	}
}

func (c *Table) replaceOverflowDir(slot int, next *columnarOverflowDirEntry) {
	if old := c.overflowDir[slot].Swap(next); old != nil {
		old.release()
	}
}

type overflowChainReader struct {
	missing       []int
	inlineMissing [64]int
	mem           *overflowMemory
	page, column  vibemem.Lease
	cachedEntry   *columnarOverflowDirEntry
	cachedSpanIdx int
}

func overflowDirSlot(head storeio.PageRef, isKey bool) int {
	h := head.Offset*0x9e3779b97f4a7c15 ^ head.LogicalID*0xbf58476d1ce4e5b9 ^ head.Generation*0x94d049bb133111eb
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	const half = columnarOverflowDirSlots / 2
	slot := int(h & (half - 1))
	if !isKey {
		slot += half
	}
	return slot
}

func (c *Table) getOrBuildOverflowDir(
	head storeio.PageRef,
	expectTotal uint32,
	state *fileStoreState,
	width int,
) (*columnarOverflowDirEntry, error) {
	if head == (storeio.PageRef{}) || head.Kind != storeio.PageOverflow || expectTotal == 0 {
		return nil, ErrOverflowChainCorrupt
	}
	if width == 0 && !validOverflowKeySize(columnbatch.MaxWideStripeRows, expectTotal) {
		return nil, ErrOverflowChainCorrupt
	}
	var prefixBytes int
	if width != 0 {
		if width < 0 || width > columnbatch.MaxBatchCols {
			return nil, columnbatch.ErrCorruptStream
		}
		prefixBytes = columnbatch.StripeHeaderSize + width*columnbatch.StripeEntrySize
		if prefixBytes > int(expectTotal) || expectTotal > storeio.ColumnarWideMaxStripeBytes {
			return nil, columnbatch.ErrCorruptStream
		}
	}
	slot := overflowDirSlot(head, width == 0)
	if cur := c.overflowDir[slot].Load(); cur != nil && cur.retain() {
		if c.overflowDir[slot].Load() == cur && cur.storeID == c.storeID && cur.head == head && cur.total == expectTotal {
			if len(cur.prefix) != prefixBytes {
				cur.release()
				return nil, columnbatch.ErrCorruptStream
			}
			return cur, nil
		}
		cur.release()
	}

	entry := c.overflowStorage().newEntry(width == 0)
	if err := c.readOverflowSpans(entry, head, uint64(expectTotal), state); err != nil {
		entry.recycle()
		return nil, err
	}
	if prefixBytes > 0 {
		var err error
		entry.prefix, err = entry.mem.reserve(&entry.payload, prefixBytes)
		if err != nil {
			entry.recycle()
			return nil, err
		}
	} else if len(entry.payload.Bytes()) != overflowCapacity(int(expectTotal)) {
		// A key directory can retain only the class charged on admission.
		entry.payload.Release()
	}
	entry.slot = &c.overflowDir[slot]
	entry.storeID = c.storeID
	entry.head, entry.total = head, expectTotal
	entry.refs.Store(2) // slot and caller, only after complete initialization
	c.replaceOverflowDir(slot, entry)
	return entry, nil
}

func (c *Table) readOverflowSpans(entry *columnarOverflowDirEntry, head storeio.PageRef, want uint64, state *fileStoreState) error {
	quantum := uint32(c.options.PageSize)
	fileEnd := state.fileEnd
	nextLogicalID := state.root.NextLogicalID
	var have uint64
	ref := head
	for pages := 0; ref != (storeio.PageRef{}); pages++ {
		if pages > 0 && uint64(pages) > want {
			return ErrOverflowChainCorrupt
		}
		lease, err := c.cache.Acquire(ref)
		if err != nil {
			return err
		}
		piece, err := storeio.PeekAdmittedCachedOverflowPage(
			lease.Header(), lease.Payload(), fileEnd, nextLogicalID, quantum,
		)
		if err != nil {
			lease.Release()
			return err
		}
		hdr, uncompLen, compressed := piece.Header(), uint32(piece.UncompressedLen()), piece.Compressed()
		lease.Release()
		if hdr.Total != want || hdr.Offset != have || uncompLen == 0 || uint64(uncompLen) > want-have {
			return ErrOverflowChainCorrupt
		}
		entry.spans = append(entry.spans, overflowPageSpan{
			ref:        ref,
			offset:     have,
			uncompLen:  uncompLen,
			compressed: compressed,
		})
		have += uint64(uncompLen)
		ref = hdr.Next
	}
	if have != want || len(entry.spans) == 0 {
		return ErrOverflowChainCorrupt
	}
	return nil
}

func (r *overflowChainReader) findSpan(entry *columnarOverflowDirEntry, off uint64) int {
	spans := entry.spans
	n := len(spans)
	if n == 1 {
		if off < uint64(spans[0].uncompLen) {
			return 0
		}
		return -1
	}
	if r.cachedEntry == entry && r.cachedSpanIdx >= 0 && r.cachedSpanIdx < n {
		sp := &spans[r.cachedSpanIdx]
		if off >= sp.offset && off < sp.offset+uint64(sp.uncompLen) {
			return r.cachedSpanIdx
		}
	}
	idx := sort.Search(n, func(i int) bool {
		return spans[i].offset+uint64(spans[i].uncompLen) > off
	})
	if idx >= n || off < spans[idx].offset {
		return -1
	}
	return idx
}

func (r *overflowChainReader) readAt(
	c *Table,
	state *fileStoreState,
	entry *columnarOverflowDirEntry,
	off uint64,
	dst []byte,
) error {
	if len(dst) == 0 {
		return nil
	}
	if off > uint64(entry.total) || uint64(len(dst)) > uint64(entry.total)-off {
		return ErrOverflowChainCorrupt
	}
	quantum := uint32(c.options.PageSize)
	fileEnd := state.fileEnd
	nextLogicalID := state.root.NextLogicalID

	pos := off
	rem := dst
	for len(rem) > 0 {
		idx := r.findSpan(entry, pos)
		if idx < 0 {
			return ErrOverflowChainCorrupt
		}
		sp := &entry.spans[idx]
		localOff := pos - sp.offset
		take := min(uint64(len(rem)), uint64(sp.uncompLen)-localOff)
		if sp.compressed && r.cachedEntry == entry && r.cachedSpanIdx == idx {
			copy(rem[:take], r.page.Bytes()[localOff:localOff+take])
			pos += take
			rem = rem[take:]
			continue
		}
		lease, err := c.cache.Acquire(sp.ref)
		if err != nil {
			return err
		}
		if !sp.compressed {
			payload := lease.Payload()
			if len(payload) < storeio.OverflowPagePayloadHeaderSize+int(sp.uncompLen) {
				lease.Release()
				return ErrOverflowChainCorrupt
			}
			src := payload[storeio.OverflowPagePayloadHeaderSize:]
			copy(rem[:take], src[localOff:localOff+take])
			lease.Release()
		} else {
			r.cachedEntry = nil
			r.cachedSpanIdx = -1
			page, err := r.mem.reserve(&r.page, int(sp.uncompLen))
			if err != nil {
				lease.Release()
				return err
			}
			hdr, out, rerr := storeio.ReadAdmittedCachedOverflowPage(
				page[:0], lease.Header(), lease.Payload(), fileEnd, nextLogicalID, quantum,
			)
			lease.Release()
			if rerr != nil {
				return rerr
			}
			if hdr.Total != uint64(entry.total) || hdr.Offset != sp.offset || len(out) != int(sp.uncompLen) {
				return ErrOverflowChainCorrupt
			}
			r.cachedEntry = entry
			r.cachedSpanIdx = idx
			copy(rem[:take], out[localOff:localOff+take])
		}
		pos += take
		rem = rem[take:]
	}
	return nil
}

// findKeyInOverflowKeyChain searches a restart-anchor front-coded VCLF overflow
// key chain by reading only the restart offsets/anchors on the binary-search
// path and the single winning <=16-key restart block.
func (c *Table) findKeyInOverflowKeyChain(
	state *fileStoreState,
	kHead storeio.PageRef,
	kTotal uint32,
	rows int,
	key []byte,
) (int, bool, error) {
	if rows <= 0 || len(key) == 0 || len(key) > columnarOverflowMaxKeyBytes {
		return 0, false, nil
	}
	entry, err := c.getOrBuildOverflowDir(kHead, kTotal, state, 0)
	if err != nil {
		return 0, false, err
	}
	defer entry.release()
	if kb, kerr := c.getOrCacheOverflowKeyBlock(state, entry, rows); kerr != nil {
		return 0, false, kerr
	} else if kb != nil {
		i, found, ok := columnbatch.SeekKeyBlock(kb.data, rows, key)
		if !ok {
			return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		return i, found, nil
	}
	numRestarts := (rows + columnarOverflowKeyRestartInt - 1) / columnarOverflowKeyRestartInt
	tableBytes := uint64(numRestarts) * 4
	total := uint64(kTotal)
	if tableBytes == 0 || tableBytes > total {
		return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
	}

	r := entry.mem.reader()
	defer r.release()

	var (
		offBuf    [4]byte
		headBuf   [binary.MaxVarintLen64]byte
		anchorBuf [columnarOverflowMaxKeyBytes]byte
	)
	readRestartOff := func(idx int) (uint64, error) {
		if err := r.readAt(c, state, entry, uint64(idx)*4, offBuf[:]); err != nil {
			return 0, err
		}
		rOff := uint64(binary.LittleEndian.Uint32(offBuf[:]))
		if rOff < tableBytes || rOff >= total {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if idx == 0 && rOff != tableBytes {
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
		klen, vn := binary.Uvarint(headBuf[:avail])
		if vn <= 0 || klen == 0 || klen > columnarOverflowMaxKeyBytes || rOff+uint64(vn)+klen > total {
			return nil, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if err := r.readAt(c, state, entry, rOff+uint64(vn), anchorBuf[:klen]); err != nil {
			return nil, err
		}
		return anchorBuf[:klen], nil
	}

	if _, err := readRestartOff(0); err != nil {
		return 0, false, err
	}

	lo, hi := 0, numRestarts
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		rOff, err := readRestartOff(mid)
		if err != nil {
			return 0, false, err
		}
		anchor, err := readRestartKeyAt(rOff)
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
	startOff, err := readRestartOff(block)
	if err != nil {
		return 0, false, err
	}
	endOff := total
	if block+1 < numRestarts {
		endOff, err = readRestartOff(block + 1)
		if err != nil {
			return 0, false, err
		}
	}
	if endOff <= startOff || endOff-startOff > columnarOverflowMaxRunBytes {
		return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
	}

	var runStack [columnarOverflowMaxRunBytes]byte
	runLen := int(endOff - startOff)
	run := runStack[:runLen]
	if err := r.readAt(c, state, entry, startOff, run); err != nil {
		return 0, false, err
	}

	rowStart := block * columnarOverflowKeyRestartInt
	rowEnd := min(rowStart+columnarOverflowKeyRestartInt, rows)
	klen, vn := binary.Uvarint(run)
	if vn <= 0 || klen == 0 || klen > columnarOverflowMaxKeyBytes || uint64(runLen-vn) < klen {
		return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	var (
		prevBuf    [columnarOverflowMaxKeyBytes]byte
		curBuf     [columnarOverflowMaxKeyBytes]byte
		prevLen    = int(klen)
		pos        = vn + int(klen)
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

// overflowDirectory retains only the checked prefix. It owns no page references.
func (c *Table) overflowDirectory(state *fileStoreState, entry *columnarOverflowDirEntry, r *overflowChainReader) (*columnbatch.StripeDirectory, error) {
	if dir := entry.stripeCols.Load(); dir != nil {
		return dir, nil
	}
	prefix := entry.prefix[:len(entry.prefix):len(entry.prefix)]
	if len(prefix) == 0 {
		return nil, columnbatch.ErrCorruptStream
	}
	entry.dirMu.Lock()
	defer entry.dirMu.Unlock()
	if dir := entry.stripeCols.Load(); dir != nil {
		return dir, nil
	}
	if err := r.readAt(c, state, entry, 0, prefix); err != nil {
		return nil, err
	}
	dir, err := columnbatch.OpenStripeDirectory(prefix, int(entry.total))
	if err != nil {
		return nil, err
	}
	if columnbatch.StripeHeaderSize+dir.NumCols()*columnbatch.StripeEntrySize != len(prefix) {
		return nil, columnbatch.ErrCorruptStream
	}
	entry.dir = dir
	entry.stripeCols.Store(&entry.dir)
	return &entry.dir, nil
}

// decodeOverflowColumns bounds scratch by the largest selected column.
func (c *Table) decodeOverflowColumns(state *fileStoreState, entry *columnarOverflowDirEntry, r *overflowChainReader, dir *columnbatch.StripeDirectory, start, count int, cols []int, dst *columnbatch.Batch) error {
	sc := columnarWidePointScratch.Get()
	defer columnarWidePointScratch.Put(sc)
	return dir.DecodeChunkInto(dst, start, count, cols, sc, func(off, n int) ([]byte, error) {
		buf, err := r.mem.reserve(&r.column, n)
		if err != nil {
			return nil, err
		}
		return buf, r.readAt(c, state, entry, uint64(off), buf)
	})
}

func (c *Table) readOverflowRow(
	state *fileStoreState,
	stripe overflowStripe,
	rowIdx int,
	cols []int,
	dst *columnbatch.Batch,
) (bool, error) {
	if handled, err := c.copyRowsFromWideCache(state, stripe, rowIdx, 1, cols, dst); err != nil || handled {
		return err == nil, err
	}
	if cols != nil {
		if handled, err := c.decodeOverflowProjection(state, stripe, rowIdx, 1, cols, dst); err != nil || handled {
			return err == nil, err
		}
	}
	ov, err := c.readColumnarOverflowStripe(stripe.head, stripe.total, state)
	if err != nil {
		return false, err
	}
	defer ov.release()
	sc := columnarWidePointScratch.Get()
	defer columnarWidePointScratch.Put(sc)
	err = columnbatch.DecodeWideStripeChunkWithScratchInto(dst, ov.data, rowIdx, 1, cols, sc)
	return err == nil, err
}
