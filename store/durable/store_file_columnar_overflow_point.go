package durable

import (
	"bytes"
	"encoding/binary"
	"sort"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibekit/crc32c"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	columnarOverflowDirSlots      = 256
	columnarOverflowKeyRestartInt = 16
	columnarOverflowMaxKeyBytes   = 256
	columnarOverflowMaxRunBytes   = columnarOverflowKeyRestartInt * (16 + columnarOverflowMaxKeyBytes)
	columnarOverflowMaxPageBytes  = int(storeio.MaxPhysicalPageSize)
	columnarOverflowMaxMiniStripe = 4 << 20
	columnarStripeHeaderBytes     = 16
	columnarStripeMaxColName      = 256
)

type overflowPageSpan struct {
	ref        storeio.PageRef
	offset     uint64
	uncompLen  uint32
	compressed bool
}

type overflowStripeColSpan struct {
	startOff uint32
	endOff   uint32
}

type overflowStripeColIndex struct {
	numCols int
	rows    int
	cols    []overflowStripeColSpan
}

// columnarOverflowDirEntry is an immutable, lock-free descriptor for one
// overflow page chain. It never retains raw page pointers across calls.
type columnarOverflowDirEntry struct {
	storeID    [16]byte
	generation uint64
	head       storeio.PageRef
	total      uint32
	spans      []overflowPageSpan
	stripeCols atomic.Pointer[overflowStripeColIndex]
}

type overflowChainReader struct {
	pageBuf       []byte
	miniStripe    []byte
	cachedEntry   *columnarOverflowDirEntry
	cachedSpanIdx int
}

var overflowChainReaderPool = memlife.NewPool(
	func() *overflowChainReader {
		return &overflowChainReader{cachedSpanIdx: -1}
	},
	func(r *overflowChainReader) bool {
		r.cachedEntry = nil
		r.cachedSpanIdx = -1
		if cap(r.pageBuf) > columnarOverflowMaxPageBytes*2 {
			r.pageBuf = nil
		}
		if cap(r.miniStripe) > columnarOverflowMaxMiniStripe {
			r.miniStripe = nil
		}
		return true
	},
)

func overflowDirSlot(head storeio.PageRef) int {
	h := head.Offset*0x9e3779b97f4a7c15 ^ head.LogicalID*0xbf58476d1ce4e5b9 ^ head.Generation*0x94d049bb133111eb
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return int(h & (columnarOverflowDirSlots - 1))
}

func (c *Table) getOrBuildOverflowDir(
	head storeio.PageRef,
	expectTotal uint32,
	state *fileStoreState,
) (*columnarOverflowDirEntry, error) {
	if head == (storeio.PageRef{}) || head.Kind != storeio.PageOverflow || expectTotal == 0 {
		return nil, ErrOverflowChainCorrupt
	}
	slot := overflowDirSlot(head)
	if cur := c.overflowDir[slot].Load(); cur != nil &&
		cur.storeID == c.storeID &&
		cur.generation == head.Generation &&
		cur.head == head &&
		cur.total == expectTotal {
		return cur, nil
	}

	quantum := uint32(c.options.PageSize)
	fileEnd := state.fileEnd
	nextLogicalID := state.root.NextLogicalID
	want := uint64(expectTotal)
	var (
		spans []overflowPageSpan
		have  uint64
		ref   = head
	)
	for pages := 0; ref != (storeio.PageRef{}); pages++ {
		if pages > 0 && uint64(pages) > want {
			return nil, ErrOverflowChainCorrupt
		}
		lease, err := c.cache.Acquire(ref)
		if err != nil {
			return nil, err
		}
		hdr, herr := storeio.PeekAdmittedCachedOverflowHeader(
			lease.Header(), lease.Payload(), fileEnd, nextLogicalID, quantum,
		)
		var (
			flags     uint32
			uncompLen uint32
		)
		if herr == nil {
			payload := lease.Payload()
			flags = binary.LittleEndian.Uint32(payload[4:8])
			uncompLen = binary.LittleEndian.Uint32(payload[56:60])
		}
		lease.Release()
		if herr != nil {
			return nil, herr
		}
		if hdr.Total != want || hdr.Offset != have || uncompLen == 0 || uint64(uncompLen) > want-have {
			return nil, ErrOverflowChainCorrupt
		}
		spans = append(spans, overflowPageSpan{
			ref:        ref,
			offset:     have,
			uncompLen:  uncompLen,
			compressed: flags&storeio.OverflowFlagLZ4 != 0,
		})
		have += uint64(uncompLen)
		ref = hdr.Next
	}
	if have != want || len(spans) == 0 {
		return nil, ErrOverflowChainCorrupt
	}
	entry := &columnarOverflowDirEntry{
		storeID:    c.storeID,
		generation: head.Generation,
		head:       head,
		total:      expectTotal,
		spans:      spans,
	}
	c.overflowDir[slot].Store(entry)
	return entry, nil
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
			copy(rem[:take], r.pageBuf[localOff:localOff+take])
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
			hdr, out, rerr := storeio.ReadAdmittedCachedOverflowPage(
				r.pageBuf[:0], lease.Header(), lease.Payload(), fileEnd, nextLogicalID, quantum,
			)
			lease.Release()
			if rerr != nil {
				r.cachedEntry = nil
				r.cachedSpanIdx = -1
				return rerr
			}
			if hdr.Total != uint64(entry.total) || hdr.Offset != sp.offset || len(out) != int(sp.uncompLen) {
				r.cachedEntry = nil
				r.cachedSpanIdx = -1
				return ErrOverflowChainCorrupt
			}
			r.pageBuf = out
			r.cachedEntry = entry
			r.cachedSpanIdx = idx
			copy(rem[:take], out[localOff:localOff+take])
		}
		pos += take
		rem = rem[take:]
	}
	return nil
}

// findKeyInOverflowKeyChain searches a restart-anchor front-coded VCSB overflow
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
	entry, err := c.getOrBuildOverflowDir(kHead, kTotal, state)
	if err != nil {
		return 0, false, err
	}
	numRestarts := (rows + columnarOverflowKeyRestartInt - 1) / columnarOverflowKeyRestartInt
	tableBytes := uint64(numRestarts) * 4
	total := uint64(kTotal)
	if tableBytes == 0 || tableBytes > total {
		return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
	}

	r := overflowChainReaderPool.Get()
	r.cachedEntry = nil
	r.cachedSpanIdx = -1
	defer overflowChainReaderPool.Put(r)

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

func (c *Table) getOrBuildOverflowStripeColIndex(
	state *fileStoreState,
	entry *columnarOverflowDirEntry,
	r *overflowChainReader,
) (*overflowStripeColIndex, error) {
	if idx := entry.stripeCols.Load(); idx != nil {
		return idx, nil
	}
	total := uint64(entry.total)
	if total < columnarStripeHeaderBytes {
		return nil, columnbatch.ErrCorruptStream
	}
	var hdr [columnarStripeHeaderBytes]byte
	if err := r.readAt(c, state, entry, 0, hdr[:]); err != nil {
		return nil, err
	}
	if hdr[0] != 'V' || hdr[1] != 'C' || hdr[2] != 'S' || hdr[3] != 'B' ||
		hdr[4] != columnbatch.StripeVersion || hdr[5] != 0 {
		return nil, columnbatch.ErrCorruptStream
	}
	numCols := int(binary.LittleEndian.Uint16(hdr[6:8]))
	rows := int(binary.LittleEndian.Uint32(hdr[8:12]))
	if numCols < 0 || numCols > columnbatch.MaxBatchCols || rows < 0 || uint32(rows) > columnbatch.MaxWideStripeRows {
		return nil, columnbatch.ErrBoundsExceeded
	}
	cols := make([]overflowStripeColSpan, numCols)
	pos := uint64(columnarStripeHeaderBytes)
	var (
		lenBuf  [2]byte
		metaBuf [8]byte
	)
	for i := range numCols {
		startOff := pos
		if pos+2 > total {
			return nil, columnbatch.ErrCorruptStream
		}
		if err := r.readAt(c, state, entry, pos, lenBuf[:]); err != nil {
			return nil, err
		}
		nameLen := uint64(binary.LittleEndian.Uint16(lenBuf[:]))
		pos += 2
		if nameLen > columnarStripeMaxColName || pos+nameLen+8 > total {
			return nil, columnbatch.ErrCorruptStream
		}
		pos += nameLen
		if err := r.readAt(c, state, entry, pos, metaBuf[:]); err != nil {
			return nil, err
		}
		payloadLen := uint64(binary.LittleEndian.Uint32(metaBuf[4:8]))
		pos += 8
		if payloadLen > total-pos {
			return nil, columnbatch.ErrCorruptStream
		}
		pos += payloadLen
		cols[i] = overflowStripeColSpan{
			startOff: uint32(startOff),
			endOff:   uint32(pos),
		}
	}
	if pos != total {
		return nil, columnbatch.ErrCorruptStream
	}
	idx := &overflowStripeColIndex{
		numCols: numCols,
		rows:    rows,
		cols:    cols,
	}
	entry.stripeCols.Store(idx)
	return idx, nil
}

// decodeRowProjectedFromOverflowStripe reads ONLY the overflow pages overlapping
// the requested columns, builds a minimal valid VCSB mini-stripe in pooled
// scratch, and decodes the single row at rowIdx. Returns handled=false when
// the caller should fall back to full-stripe decoding (cols == nil or all cols).
func (c *Table) decodeRowProjectedFromOverflowStripe(
	state *fileStoreState,
	sHead storeio.PageRef,
	sTotal uint32,
	rows int,
	rowIdx int,
	cols []int,
	dst *columnbatch.Batch,
) (handled bool, err error) {
	if cols == nil {
		return false, nil
	}
	if rowIdx < 0 || rowIdx >= rows {
		return true, columnbatch.ErrBoundsExceeded
	}
	if len(cols) == 0 {
		dst.Cols = dst.Cols[:0]
		dst.Rows = 1
		dst.ClearSel()
		return true, nil
	}
	entry, err := c.getOrBuildOverflowDir(sHead, sTotal, state)
	if err != nil {
		return true, err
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
	if len(cols) >= colIdx.numCols {
		return false, nil
	}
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
	binary.LittleEndian.PutUint32(mini[8:12], uint32(rows))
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

	if rows <= columnbatch.MaxBatchRows {
		if err := columnbatch.DecodeRowProjectedTrustedCRCInto(dst, mini, rowIdx, nil); err != nil {
			return true, err
		}
		return true, nil
	}
	crc := crc32c.Update(crc32c.Checksum(mini[:12]), mini[columnarStripeHeaderBytes:])
	binary.LittleEndian.PutUint32(mini[12:16], crc)
	sc := columnarWidePointScratch.Get()
	defer columnarWidePointScratch.Put(sc)
	if err := columnbatch.DecodeWideStripeChunkWithScratchInto(dst, mini, rowIdx, 1, nil, sc); err != nil {
		return true, err
	}
	return true, nil
}
