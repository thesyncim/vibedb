package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strconv"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// CSB2StreamStats summarizes one Snapshot-to-CSB2 streaming pass.
type CSB2StreamStats struct {
	Rows           int
	Frames         int
	NativeRows     int
	FallbackRows   int
	FirstFrameB    int
	RestFrameB     int
	TotalWireBytes int
}

// CSB2StreamEmitter converts live .vjc Snapshot column blocks directly into
// CRC32C-checked, cross-frame CSB2 wire frames with reusable scratch buffers
// (zero heap allocations once warm).
//
// It lives in pgwire rather than store/durable because internal/colwire imports
// query -> internal/tableaccess -> store/durable.
type CSB2StreamEmitter struct {
	spec       []colwire.StreamColSpec
	enc        *colwire.StreamBatchEncoder
	scanSc     durable.ColumnBlockScratch
	cols       []colwire.StreamColData
	dictIdx    []colwire.StreamDictIndexed
	nullWords  [][]uint64
	nullActive [][]uint64
	strBuf     [][]byte
	frame      []byte
	maxChunk   int

	// Reusable bound callbacks keep StreamCSB2 / StreamCSB2ToPGWire at 0.00 allocs/run warm.
	curStats   CSB2StreamStats
	curEmit    func(frame []byte, nulls [][]uint64, rows int) error
	curPGDst   []byte
	curPGDec   *colwire.StreamBatchDecoder
	curPGCW    *CSB2DataRowWriter
	curPGCols  []column
	curPGFmts  []int16
	visitFn    func(rows int, blocks []storeio.ColumnBlock) error
	pgVisitFn  func(rows int, blocks []storeio.ColumnBlock) error
	fallbackFn func(raw []byte) error
}

// NewCSB2StreamEmitter creates a reusable emitter for spec. maxChunk bounds
// rows per emitted CSB2 frame (default 4096 when <= 0).
func NewCSB2StreamEmitter(spec []colwire.StreamColSpec, maxChunk int) *CSB2StreamEmitter {
	if maxChunk <= 0 {
		maxChunk = 4096
	}
	specCopy := append([]colwire.StreamColSpec(nil), spec...)
	e := &CSB2StreamEmitter{
		spec:       specCopy,
		enc:        colwire.NewStreamBatchEncoder(specCopy),
		cols:       make([]colwire.StreamColData, len(specCopy)),
		dictIdx:    make([]colwire.StreamDictIndexed, len(specCopy)),
		nullWords:  make([][]uint64, len(specCopy)),
		nullActive: make([][]uint64, len(specCopy)),
		strBuf:     make([][]byte, len(specCopy)),
		maxChunk:   maxChunk,
	}
	e.visitFn = e.onBlock
	e.pgVisitFn = e.onBlockPGWire
	e.fallbackFn = e.onFallback
	return e
}

// Reset resets cross-frame CSD1 dictionaries and frame sequence while keeping
// all backing allocations for zero-alloc reuse across queries.
func (e *CSB2StreamEmitter) Reset() {
	if e == nil || e.enc == nil {
		return
	}
	e.enc.Reset()
}

// FrameSeq returns the number of CSB2 frames emitted since Reset.
func (e *CSB2StreamEmitter) FrameSeq() uint32 {
	if e == nil || e.enc == nil {
		return 0
	}
	return e.enc.FrameSeq()
}

// StreamCSB2 reads [lower, upper) from snap via VisitColumnBlocks and emits one
// CSB2 frame per chunk via emit. When nulls is non-nil, at least one column in
// that frame had a missing or JSON-null cell; bit r in nulls[c] indicates SQL NULL.
// Frame bytes and nulls are borrowed until emit returns.
func (e *CSB2StreamEmitter) encodeBlock(rows int, blocks []storeio.ColumnBlock) ([][]uint64, error) {
	colCount := len(e.spec)
	if len(blocks) != colCount {
		return nil, colwire.ErrStreamBatchSchema
	}
	anyNull := false
	words := (rows + 63) >> 6
	for c := range colCount {
		e.dictIdx[c].Unique = e.dictIdx[c].Unique[:0]
		e.dictIdx[c].Codes = nil
		hasNull, err := e.fillColumn(c, rows, words, &blocks[c])
		if err != nil {
			return nil, err
		}
		if hasNull {
			e.nullActive[c] = e.nullWords[c][:words]
			anyNull = true
		} else {
			e.nullActive[c] = nil
		}
	}
	var err error
	e.frame, err = e.enc.EncodeBatchIndexedInto(e.frame[:0], e.cols, e.dictIdx)
	if err != nil {
		return nil, err
	}
	frameLen := len(e.frame)
	if e.curStats.Frames == 0 {
		e.curStats.FirstFrameB = frameLen
	} else {
		e.curStats.RestFrameB += frameLen
	}
	e.curStats.Frames++
	e.curStats.TotalWireBytes += frameLen
	if anyNull {
		return e.nullActive, nil
	}
	return nil, nil
}

func (e *CSB2StreamEmitter) onBlock(rows int, blocks []storeio.ColumnBlock) error {
	if rows == 0 {
		return nil
	}
	nulls, err := e.encodeBlock(rows, blocks)
	if err != nil {
		return err
	}
	return e.curEmit(e.frame, nulls, rows)
}

func (e *CSB2StreamEmitter) onBlockPGWire(rows int, blocks []storeio.ColumnBlock) error {
	if rows == 0 {
		return nil
	}
	nulls, err := e.encodeBlock(rows, blocks)
	if err != nil {
		return err
	}
	e.curPGDst, _, err = e.curPGCW.AppendCSB2Batch(e.curPGDst, e.curPGDec, e.frame, e.curPGCols, e.curPGFmts, nulls)
	return err
}

// StreamCSB2ToPGWire streams [lower, upper) from snap through CSB2 straight
// into cw.AppendCSB2Batch with zero closure allocation (0.00 allocs/run warm).
func (e *CSB2StreamEmitter) StreamCSB2ToPGWire(
	dst []byte,
	snap *durable.Snapshot,
	filter *durable.ProjectionFilter,
	lower, upper []byte,
	lowerExclusive bool,
	limit int,
	skip *durable.DataSkippingFilter,
	dec *colwire.StreamBatchDecoder,
	cw *CSB2DataRowWriter,
	cols []column,
	formats []int16,
) ([]byte, CSB2StreamStats, error) {
	if e == nil || snap == nil || filter == nil || dec == nil || cw == nil {
		return dst, CSB2StreamStats{}, fmt.Errorf("vibedb: invalid CSB2 PGWire stream arguments")
	}
	e.curStats = CSB2StreamStats{}
	e.curPGDst = dst
	e.curPGDec = dec
	e.curPGCW = cw
	e.curPGCols = cols
	e.curPGFmts = formats
	res, err := snap.VisitColumnBlocks(
		filter, lower, upper, lowerExclusive, limit, e.maxChunk, skip, &e.scanSc,
		e.pgVisitFn, e.fallbackFn,
	)
	out := e.curPGDst
	e.curPGDst = nil
	e.curPGDec = nil
	e.curPGCW = nil
	e.curPGCols = nil
	e.curPGFmts = nil
	stats := e.curStats
	stats.Rows = res.Rows
	stats.NativeRows = res.Native
	return out, stats, err
}

func (e *CSB2StreamEmitter) onFallback(_ []byte) error {
	e.curStats.FallbackRows++
	return fmt.Errorf("vibedb: CSB2 stream encountered non-columnar fallback row")
}

func (e *CSB2StreamEmitter) StreamCSB2(
	snap *durable.Snapshot,
	filter *durable.ProjectionFilter,
	lower, upper []byte,
	lowerExclusive bool,
	limit int,
	skip *durable.DataSkippingFilter,
	emit func(frame []byte, nulls [][]uint64, rows int) error,
) (CSB2StreamStats, error) {
	if e == nil || snap == nil || filter == nil || emit == nil {
		return CSB2StreamStats{}, fmt.Errorf("vibedb: invalid CSB2 stream arguments")
	}
	e.curStats = CSB2StreamStats{}
	e.curEmit = emit
	res, err := snap.VisitColumnBlocks(
		filter, lower, upper, lowerExclusive, limit, e.maxChunk, skip, &e.scanSc,
		e.visitFn, e.fallbackFn,
	)
	e.curEmit = nil
	stats := e.curStats
	stats.Rows = res.Rows
	stats.NativeRows = res.Native
	return stats, err
}

func (e *CSB2StreamEmitter) ensureNullBitmap(col, words int) []uint64 {
	bm := e.nullWords[col]
	if cap(bm) < words {
		bm = make([]uint64, words)
	} else {
		bm = bm[:words]
		clear(bm)
	}
	e.nullWords[col] = bm
	return bm
}

func (e *CSB2StreamEmitter) fillColumn(col, rows, words int, blk *storeio.ColumnBlock) (hasNull bool, err error) {
	spec := e.spec[col]
	var bm []uint64
	markNull := func(r int) {
		if bm == nil {
			bm = e.ensureNullBitmap(col, words)
			hasNull = true
		}
		bm[r>>6] |= 1 << (uint(r) & 63)
	}
	isMissing := func(r int) bool {
		return blk.Nulls != nil && r>>6 < len(blk.Nulls) && (blk.Nulls[r>>6]>>(uint(r)&63))&1 != 0
	}

	switch spec.Type {
	case colwire.StreamColInt64:
		dst := e.cols[col].Ints
		if cap(dst) < rows {
			dst = make([]int64, rows)
		} else {
			dst = dst[:rows]
		}
		e.cols[col].Ints = dst
		if blk.Kind == storeio.ColumnBlockMissing {
			for r := range rows {
				dst[r] = 0
				markNull(r)
			}
			return hasNull, nil
		}
		if blk.Kind == storeio.ColumnBlockInts {
			if blk.Nulls == nil {
				if len(blk.Ints) != rows {
					return false, colwire.ErrStreamBatchCorrupt
				}
				copy(dst, blk.Ints)
				return false, nil
			}
			vi := 0
			for r := range rows {
				if isMissing(r) {
					dst[r] = 0
					markNull(r)
					continue
				}
				dst[r] = blk.Ints[vi]
				vi++
			}
			return hasNull, nil
		}
		vi := 0
		for r := range rows {
			if isMissing(r) {
				dst[r] = 0
				markNull(r)
				continue
			}
			raw := csb2BlockJSON(blk, vi)
			vi++
			if bytes.Equal(raw, csb2NullJSON) {
				dst[r] = 0
				markNull(r)
				continue
			}
			v, perr := strconv.ParseInt(string(raw), 10, 64)
			if perr != nil {
				return false, fmt.Errorf("vibedb: CSB2 col %d int parse %q: %w", col, raw, perr)
			}
			dst[r] = v
		}
		return hasNull, nil

	case colwire.StreamColFloat64:
		dst := e.cols[col].Floats
		if cap(dst) < rows {
			dst = make([]float64, rows)
		} else {
			dst = dst[:rows]
		}
		e.cols[col].Floats = dst
		if blk.Kind == storeio.ColumnBlockMissing {
			for r := range rows {
				dst[r] = 0
				markNull(r)
			}
			return hasNull, nil
		}
		if blk.Kind == storeio.ColumnBlockInts {
			vi := 0
			for r := range rows {
				if isMissing(r) {
					dst[r] = 0
					markNull(r)
					continue
				}
				dst[r] = float64(blk.Ints[vi])
				vi++
			}
			return hasNull, nil
		}
		vi := 0
		for r := range rows {
			if isMissing(r) {
				dst[r] = 0
				markNull(r)
				continue
			}
			raw := csb2BlockJSON(blk, vi)
			vi++
			if bytes.Equal(raw, csb2NullJSON) {
				dst[r] = 0
				markNull(r)
				continue
			}
			v, perr := csb2ParseFloat64(raw)
			if perr != nil {
				return false, fmt.Errorf("vibedb: CSB2 col %d float parse %q: %w", col, raw, perr)
			}
			dst[r] = v
		}
		return hasNull, nil

	case colwire.StreamColDecimal:
		dst := e.cols[col].Strings
		if cap(dst) < rows {
			dst = make([][]byte, rows)
		} else {
			dst = dst[:rows]
		}
		e.cols[col].Strings = dst
		scratch := e.strBuf[col][:0]
		if blk.Kind == storeio.ColumnBlockMissing {
			for r := range rows {
				dst[r] = csb2ZeroBytes
				markNull(r)
			}
			e.strBuf[col] = scratch
			return hasNull, nil
		}
		if blk.Kind == storeio.ColumnBlockInts {
			vi := 0
			for r := range rows {
				if isMissing(r) {
					dst[r] = csb2ZeroBytes
					markNull(r)
					continue
				}
				at := len(scratch)
				scratch = strconv.AppendInt(scratch, blk.Ints[vi], 10)
				dst[r] = scratch[at:]
				vi++
			}
			e.strBuf[col] = scratch
			return hasNull, nil
		}
		if blk.Kind == storeio.ColumnBlockJSON && blk.Nulls == nil {
			spans := blk.Spans
			data := blk.Data
			for r := range rows {
				sp := spans[r]
				raw := data[sp.Start:sp.End]
				if len(raw) == 4 && string(raw) == "null" {
					dst[r] = csb2ZeroBytes
					markNull(r)
					continue
				}
				if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
					raw = raw[1 : len(raw)-1]
				}
				dst[r] = raw
			}
			e.strBuf[col] = scratch
			return hasNull, nil
		}
		vi := 0
		for r := range rows {
			if isMissing(r) {
				dst[r] = csb2ZeroBytes
				markNull(r)
				continue
			}
			raw := csb2BlockJSON(blk, vi)
			vi++
			if bytes.Equal(raw, csb2NullJSON) {
				dst[r] = csb2ZeroBytes
				markNull(r)
				continue
			}
			if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
				raw = raw[1 : len(raw)-1]
			}
			dst[r] = raw
		}
		e.strBuf[col] = scratch
		return hasNull, nil

	case colwire.StreamColDict, colwire.StreamColStructural:
		dst := e.cols[col].Strings
		if cap(dst) < rows {
			dst = make([][]byte, rows)
		} else {
			dst = dst[:rows]
		}
		e.cols[col].Strings = dst
		scratch := e.strBuf[col][:0]
		if blk.Kind == storeio.ColumnBlockMissing {
			for r := range rows {
				dst[r] = nil
				markNull(r)
			}
			e.strBuf[col] = scratch
			return hasNull, nil
		}
		if blk.Kind == storeio.ColumnBlockDigits {
			pref := blk.Prefix
			suf := blk.Suffix
			if len(pref) > 0 && pref[0] == '"' {
				pref = pref[1:]
			}
			if len(suf) > 0 && suf[len(suf)-1] == '"' {
				suf = suf[:len(suf)-1]
			}
			vi := 0
			for r := range rows {
				if isMissing(r) {
					dst[r] = nil
					markNull(r)
					continue
				}
				at := len(scratch)
				scratch = append(scratch, pref...)
				digitStart := len(scratch)
				scratch = strconv.AppendInt(scratch, blk.Ints[vi], 10)
				if n := len(scratch) - digitStart; n < blk.Width {
					gap := blk.Width - n
					for range gap {
						scratch = append(scratch, 0)
					}
					copy(scratch[digitStart+gap:], scratch[digitStart:digitStart+n])
					for p := digitStart; p < digitStart+gap; p++ {
						scratch[p] = '0'
					}
				}
				scratch = append(scratch, suf...)
				dst[r] = scratch[at:]
				vi++
			}
			e.strBuf[col] = scratch
			return hasNull, nil
		}
		if blk.Kind == storeio.ColumnBlockDict && blk.Nulls == nil {
			if spec.Type == colwire.StreamColDict {
				// Fast path: intern only the unique block dictionary entries
				// instead of hashing and unquoting every row.
				anyNullEntry := false
				for _, entry := range blk.Entries {
					if bytes.Equal(entry, csb2NullJSON) {
						anyNullEntry = true
						break
					}
				}
				if !anyNullEntry {
					uLen := len(blk.Entries)
					uniq := e.dictIdx[col].Unique
					if cap(uniq) < uLen {
						uniq = make([][]byte, uLen)
					} else {
						uniq = uniq[:uLen]
					}
					for u, raw := range blk.Entries {
						if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
							inner := raw[1 : len(raw)-1]
							if bytes.IndexByte(inner, '\\') < 0 {
								uniq[u] = inner
								continue
							}
							var uerr error
							scratch, uniq[u], uerr = csb2AppendUnescapeJSON(scratch, inner)
							if uerr != nil {
								return false, uerr
							}
							continue
						}
						uniq[u] = raw
					}
					e.strBuf[col] = scratch
					e.dictIdx[col] = colwire.StreamDictIndexed{
						Unique: uniq,
						Codes:  blk.Codes,
					}
					return false, nil
				}
			}
			for r := range rows {
				raw := blk.Entries[blk.Codes[r]]
				if bytes.Equal(raw, csb2NullJSON) {
					dst[r] = nil
					markNull(r)
					continue
				}
				if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
					inner := raw[1 : len(raw)-1]
					if bytes.IndexByte(inner, '\\') < 0 {
						dst[r] = inner
						continue
					}
					var uerr error
					scratch, dst[r], uerr = csb2AppendUnescapeJSON(scratch, inner)
					if uerr != nil {
						return false, uerr
					}
					continue
				}
				dst[r] = raw
			}
			e.strBuf[col] = scratch
			return hasNull, nil
		}
		if blk.Kind == storeio.ColumnBlockJSON && blk.Nulls == nil {
			spans := blk.Spans
			data := blk.Data
			noEsc := bytes.IndexByte(data, '\\') < 0
			for r := range rows {
				sp := spans[r]
				raw := data[sp.Start:sp.End]
				if len(raw) == 4 && string(raw) == "null" {
					dst[r] = nil
					markNull(r)
					continue
				}
				if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
					inner := raw[1 : len(raw)-1]
					if noEsc || bytes.IndexByte(inner, '\\') < 0 {
						dst[r] = inner
						continue
					}
					var uerr error
					scratch, dst[r], uerr = csb2AppendUnescapeJSON(scratch, inner)
					if uerr != nil {
						return false, uerr
					}
					continue
				}
				dst[r] = raw
			}
			e.strBuf[col] = scratch
			return hasNull, nil
		}
		vi := 0
		for r := range rows {
			if isMissing(r) {
				dst[r] = nil
				markNull(r)
				continue
			}
			raw := csb2BlockJSON(blk, vi)
			vi++
			if bytes.Equal(raw, csb2NullJSON) {
				dst[r] = nil
				markNull(r)
				continue
			}
			if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
				inner := raw[1 : len(raw)-1]
				if bytes.IndexByte(inner, '\\') < 0 {
					dst[r] = inner
					continue
				}
				var uerr error
				scratch, dst[r], uerr = csb2AppendUnescapeJSON(scratch, inner)
				if uerr != nil {
					return false, uerr
				}
				continue
			}
			dst[r] = raw
		}
		e.strBuf[col] = scratch
		return hasNull, nil

	default:
		return false, colwire.ErrStreamBatchSchema
	}
}

var (
	csb2NullJSON  = []byte("null")
	csb2ZeroBytes = []byte("0")
)

func csb2BlockJSON(blk *storeio.ColumnBlock, i int) []byte {
	switch blk.Kind {
	case storeio.ColumnBlockDict:
		return blk.Entries[blk.Codes[i]]
	case storeio.ColumnBlockJSON:
		sp := blk.Spans[i]
		return blk.Data[sp.Start:sp.End]
	default:
		return nil
	}
}

func csb2ParseFloat64(raw []byte) (float64, error) {
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		raw = raw[1 : len(raw)-1]
	}
	return strconv.ParseFloat(string(raw), 64)
}

func csb2AppendUnescapeJSON(dst, src []byte) ([]byte, []byte, error) {
	start := len(dst)
	for i := 0; i < len(src); i++ {
		c := src[i]
		if c != '\\' {
			dst = append(dst, c)
			continue
		}
		if i+1 >= len(src) {
			return dst, nil, fmt.Errorf("vibedb: truncated JSON escape")
		}
		i++
		switch src[i] {
		case '"', '\\', '/':
			dst = append(dst, src[i])
		case 'b':
			dst = append(dst, '\b')
		case 'f':
			dst = append(dst, '\f')
		case 'n':
			dst = append(dst, '\n')
		case 'r':
			dst = append(dst, '\r')
		case 't':
			dst = append(dst, '\t')
		case 'u':
			if i+4 >= len(src) {
				return dst, nil, fmt.Errorf("vibedb: truncated JSON unicode escape")
			}
			v, err := strconv.ParseUint(string(src[i+1:i+5]), 16, 16)
			if err != nil {
				return dst, nil, err
			}
			i += 4
			dst = utf8.AppendRune(dst, rune(v))
		default:
			return dst, nil, fmt.Errorf("vibedb: invalid JSON escape \\%c", src[i])
		}
	}
	return dst, dst[start:], nil
}

// CSB2DictEntryCount returns the number of newly added dictionary entries in a
// CSD1 column payload (delta header bytes 16..20).
func CSB2DictEntryCount(frame []byte, col int) (added int, err error) {
	enc, payload, _, err := colwire.OpenBatchColumn(frame, col)
	if err != nil {
		return 0, err
	}
	if enc != colwire.StreamEncDict || len(payload) < 24 {
		return 0, colwire.ErrStreamDictCorrupt
	}
	return int(binary.LittleEndian.Uint32(payload[16:20])), nil
}
