package exchange

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strconv"

	"github.com/pierrec/lz4/v4"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (e *csb2EncState) resetForPool() bool {
	e.strRows = memlife.ResetSlice(e.strRows, maxPooledCSB2Bytes/24)
	e.cols = memlife.ResetSlice(e.cols, int(MaxBlockColumns))
	for i := range e.stages {
		st := &e.stages[i]
		st.reset()
		st.ints = memlife.ReuseCap(st.ints, 8192)
		st.bytes = memlife.ReuseBytes(st.bytes, maxPooledCSB2Bytes)
		st.ends = memlife.ReuseCap(st.ends, 8192)
		st.nulls = memlife.ReuseBytes(st.nulls, 8192)
		st.bools = memlife.ReuseBytes(st.bools, 8192)
	}
	e.rawBuf = memlife.ReuseBytes(e.rawBuf, maxPooledCSB2Bytes)
	e.lz4Buf = memlife.ReuseBytes(e.lz4Buf, maxPooledCSB2Bytes)
	return cap(e.spec) <= int(MaxBlockColumns) && cap(e.stages) <= int(MaxBlockColumns)
}

func (d *csb2DecState) resetForPool() bool {
	for i := range d.colBufs {
		clear(d.colBufs[i])
	}
	d.dictCells = memlife.ResetSlice(d.dictCells, 65536)
	d.dictSeen = memlife.ReuseCap(d.dictSeen, 65536)
	allDictIDs := d.dictIDs[:cap(d.dictIDs)]
	for i := range allDictIDs {
		allDictIDs[i] = memlife.ReuseCap(allDictIDs[i], 65536)
	}
	if cap(d.dictIDs) > int(MaxBlockColumns) {
		d.dictIDs = nil
	} else {
		d.dictIDs = d.dictIDs[:0]
	}
	d.u64 = memlife.ReuseCap(d.u64, 65536)
	d.lz4Buf = memlife.ReuseBytes(d.lz4Buf, maxPooledCSB2Bytes)
	return cap(d.spec) <= int(MaxBlockColumns) && cap(d.colBufs) <= int(MaxBlockColumns)
}

type csb2EncState struct {
	spec    []colwire.StreamColSpec
	need    []colwire.StreamColSpec
	enc     *colwire.StreamBatchEncoder
	kinds   []uint8
	cols    []colwire.StreamColData
	strRows [][]byte
	stages  []csb2ColStage
	rawBuf  []byte
	lz4Buf  []byte
	lz4Comp lz4.Compressor
}

func (e *csb2EncState) ensureEncoder(kinds []uint8) *colwire.StreamBatchEncoder {
	e.need = fillCSB2Spec(e.need[:0], kinds)
	if e.enc == nil || !slices.Equal(e.spec, e.need) {
		e.spec = slices.Grow(e.spec[:0], len(e.need))[:len(e.need)]
		copy(e.spec, e.need)
		e.enc = colwire.NewStreamBatchEncoder(e.spec)
	} else {
		e.enc.Reset()
	}
	return e.enc
}

func xcb2SideBytes(kinds []uint8, n int) int {
	bm := bitmapBytes(n)
	total := 0
	for _, k := range kinds {
		base := k & xcbColKindMask
		if base == xcbColNull {
			continue
		}
		if k&xcbColHasNullBit != 0 {
			total += bm
		}
		if base == xcbColBool {
			total += bm
		}
	}
	return total
}

func (e *csb2EncState) encodeStages(dst []byte, stages []csb2ColStage, n int) ([]byte, bool) {
	numCols := len(stages)
	if numCols == 0 || numCols > int(MaxBlockColumns) || n < xcb2MinRows {
		return dst, false
	}
	e.kinds = slices.Grow(e.kinds[:0], numCols)[:numCols]
	e.cols = e.cols[:0]

	totalStrRows := 0
	csbCols := 0
	for c := range stages {
		st := &stages[c]
		k := st.kind
		if k == xcbColStructural || k == xcbColDict {
			k = pickStringColKindStaged(st)
		}
		if k != xcbColNull && st.hasNull {
			k |= xcbColHasNullBit
		}
		e.kinds[c] = k
		base := k & xcbColKindMask
		if base == xcbColBool || base == xcbColNull {
			continue
		}
		csbCols++
		if base != xcbColInt64 {
			totalStrRows += n
		}
	}

	e.cols = slices.Grow(e.cols[:0], csbCols)[:csbCols]
	e.strRows = slices.Grow(e.strRows[:0], totalStrRows)[:totalStrRows]
	colIdx := 0
	rowOff := 0
	for c := range stages {
		st := &stages[c]
		base := e.kinds[c] & xcbColKindMask
		if base == xcbColBool || base == xcbColNull {
			continue
		}
		if base == xcbColInt64 {
			e.cols[colIdx] = colwire.StreamColData{Ints: st.ints[:n]}
			colIdx++
			continue
		}
		chunk := e.strRows[rowOff : rowOff+n]
		rowOff += n
		var start uint32
		b := st.bytes
		ends := st.ends[:n]
		for i, end := range ends {
			chunk[i] = b[start:end:end]
			start = end
		}
		e.cols[colIdx] = colwire.StreamColData{Strings: chunk}
		colIdx++
	}

	// Build raw payload: optional side bitmaps (nulls + bools) + optional CSB2 frame.
	// If side-only (all bool/null columns), store rowCount(4) + side bitmaps.
	bm := bitmapBytes(n)
	sideLen := xcb2SideBytes(e.kinds, n)
	rawBuf := e.rawBuf[:0]
	if csbCols == 0 {
		var rcBuf [4]byte
		binary.LittleEndian.PutUint32(rcBuf[:], uint32(n))
		rawBuf = append(rawBuf, rcBuf[:]...)
	}
	if sideLen > 0 {
		rawBuf = slices.Grow(rawBuf, sideLen)
		for c, k := range e.kinds {
			st := &stages[c]
			base := k & xcbColKindMask
			if base == xcbColNull {
				continue
			}
			if k&xcbColHasNullBit != 0 {
				rawBuf = append(rawBuf, st.nulls[:bm]...)
			}
			if base == xcbColBool {
				rawBuf = append(rawBuf, st.bools[:bm]...)
			}
		}
	}
	if csbCols > 0 {
		enc := e.ensureEncoder(e.kinds)
		var err error
		rawBuf, err = enc.EncodeBatchInto(rawBuf, e.cols)
		if err != nil {
			return dst, false
		}
	}
	e.rawBuf = rawBuf

	flags := uint8(0)
	payload := rawBuf
	var rawLenPrefix [4]byte
	if len(rawBuf) >= xcb2LZ4MinBytes {
		bound := lz4.CompressBlockBound(len(rawBuf))
		e.lz4Buf = slices.Grow(e.lz4Buf[:0], bound)[:bound]
		nComp, cerr := e.lz4Comp.CompressBlock(rawBuf, e.lz4Buf)
		// Only apply LZ4 when it saves at least 12.5% (including the 4-byte raw length prefix).
		if cerr == nil && nComp > 0 && nComp+4 < len(rawBuf)-len(rawBuf)/8 {
			flags = xcb2FlagLZ4
			binary.LittleEndian.PutUint32(rawLenPrefix[:], uint32(len(rawBuf)))
			payload = e.lz4Buf[:nComp]
		}
	}

	start := len(dst)
	hdrLen := xcb2HeaderFixed + numCols + xcb2CRCBytes
	if cap(dst)-start < hdrLen {
		grown := make([]byte, start+hdrLen)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+hdrLen]
	}
	hdr := dst[start : start+xcb2HeaderFixed+numCols]
	copy(hdr[:4], xcb2Magic)
	hdr[4] = xcb2Version
	hdr[5] = flags
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(numCols))
	copy(hdr[8:], e.kinds)
	hdrCRC := crc32c.Checksum(hdr)
	binary.LittleEndian.PutUint32(dst[start+xcb2HeaderFixed+numCols:start+hdrLen], hdrCRC)
	bodyStart := len(dst)
	if flags&xcb2FlagLZ4 != 0 {
		dst = append(dst, rawLenPrefix[:]...)
	}
	dst = append(dst, payload...)
	if flags&xcb2FlagLZ4 != 0 || sideLen > 0 || csbCols == 0 {
		dst = binary.LittleEndian.AppendUint32(dst, crc32c.Checksum(dst[bodyStart:]))
	}
	return dst, true
}

func (e *csb2EncState) tryEncodeRows(dst []byte, rows *colwire.Rows) ([]byte, bool) {
	n := rows.Len()
	numCols := rows.Columns()
	if n < xcb2MinRows || numCols == 0 || numCols > int(MaxBlockColumns) {
		return dst, false
	}
	if cap(e.stages) < numCols {
		e.stages = make([]csb2ColStage, numCols)
	} else {
		e.stages = e.stages[:numCols]
	}
	for c := range numCols {
		if !e.stages[c].appendAllCells(rows.Column(c)) {
			return dst, false
		}
	}
	return e.encodeStages(dst, e.stages, n)
}

func parseXCB2Header(data []byte, wantCols int) (kinds []uint8, flags uint8, body []byte, err error) {
	if len(data) < xcb2HeaderFixed+xcb2CRCBytes+4 {
		return nil, 0, nil, ErrBlockData
	}
	if !isXCB2(data) || data[4] != xcb2Version || (data[5]&^uint8(xcb2FlagLZ4)) != 0 {
		return nil, 0, nil, ErrBlockData
	}
	flags = data[5]
	colCount := int(binary.LittleEndian.Uint16(data[6:8]))
	if colCount == 0 || colCount != wantCols || uint64(colCount) > uint64(MaxBlockColumns) {
		return nil, 0, nil, ErrBlockData
	}
	hdrEnd := xcb2HeaderFixed + colCount
	frameStart := hdrEnd + xcb2CRCBytes
	if len(data) < frameStart+4 {
		return nil, 0, nil, ErrBlockData
	}
	wantCRC := binary.LittleEndian.Uint32(data[hdrEnd:frameStart])
	if crc32c.Checksum(data[:hdrEnd]) != wantCRC {
		return nil, 0, nil, ErrBlockData
	}
	kinds = data[xcb2HeaderFixed:hdrEnd]
	csbCols := 0
	hasSide := false
	for _, k := range kinds {
		base := k & xcbColKindMask
		if base > xcbColNull {
			return nil, 0, nil, ErrBlockData
		}
		if base == xcbColNull && k&xcbColHasNullBit != 0 {
			return nil, 0, nil, ErrBlockData
		}
		if base == xcbColBool || k&xcbColHasNullBit != 0 {
			hasSide = true
		}
		if base != xcbColBool && base != xcbColNull {
			csbCols++
		}
	}
	minBody := 20
	if flags&xcb2FlagLZ4 != 0 {
		minBody = 4 + 1 + xcb2CRCBytes
	} else if csbCols == 0 {
		minBody = 4 + xcb2CRCBytes
	} else if hasSide {
		minBody = 20 + xcb2CRCBytes
	}
	if len(data) < frameStart+minBody {
		return nil, 0, nil, ErrBlockData
	}
	return kinds, flags, data[frameStart:], nil
}

type csb2DecState struct {
	spec        []colwire.StreamColSpec
	need        []colwire.StreamColSpec
	dec         *colwire.StreamBatchDecoder
	view        colwire.CSB2FrameView
	out         colwire.StreamBatchOutput
	sc          colwire.StreamDictScratch
	u64         []uint64
	dictIDs     [][]uint32
	dictCells   []query.Cell
	dictSeen    []uint32
	dictSeenGen uint32
	colBufs     [][]query.Cell
	tmp         colwire.Rows
	lz4Buf      []byte
}

func (d *csb2DecState) ensureScratch(columns, n int) {
	if cap(d.colBufs) < columns {
		d.colBufs = make([][]query.Cell, columns)
	} else {
		d.colBufs = d.colBufs[:columns]
	}
	needRebuild := d.tmp.Columns() != columns || d.tmp.Len() < n
	for c := range columns {
		if cap(d.colBufs[c]) < n {
			d.colBufs[c] = make([]query.Cell, n)
			needRebuild = true
		} else if needRebuild {
			d.colBufs[c] = d.colBufs[c][:n]
		}
	}
	if needRebuild {
		targetN := max(n, d.tmp.Len())
		if d.tmp.Columns() != columns {
			targetN = n
		}
		d.tmp.Reset(0)
		for c := range columns {
			if len(d.colBufs[c]) < targetN {
				d.colBufs[c] = make([]query.Cell, targetN)
			} else {
				d.colBufs[c] = d.colBufs[c][:targetN]
			}
			d.tmp.SetColumn(c, d.colBufs[c])
		}
	}
}

func (d *csb2DecState) ensureDecoder(kinds []uint8) *colwire.StreamBatchDecoder {
	d.need = fillCSB2Spec(d.need[:0], kinds)
	if d.dec == nil || !slices.Equal(d.spec, d.need) {
		d.spec = slices.Grow(d.spec[:0], len(d.need))[:len(d.need)]
		copy(d.spec, d.need)
		d.dec = colwire.NewStreamBatchDecoder(d.spec)
	} else {
		d.dec.Reset()
	}
	return d.dec
}

var decPow10 = [11]float64{
	1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
}

// fastParseDecimalFloat64 parses common plain canonical decimals (e.g. "123.45",
// "-0.5") without strconv overhead, falling back to strconv.ParseFloat.
func fastParseDecimalFloat64(raw []byte) (float64, bool) {
	n := len(raw)
	if n == 0 {
		return 0, false
	}
	// Fast path: optional '-', up to 15 total digits, optional single '.'.
	if n <= 18 {
		pos := 0
		neg := false
		if raw[0] == '-' {
			neg = true
			pos = 1
		}
		if pos < n {
			var mant uint64
			digits := 0
			fracDigits := 0
			seenDot := false
			ok := true
			for ; pos < n; pos++ {
				b := raw[pos]
				if b == '.' {
					if seenDot {
						ok = false
						break
					}
					seenDot = true
					continue
				}
				d := b - '0'
				if d > 9 {
					ok = false
					break
				}
				digits++
				if digits > 15 {
					ok = false
					break
				}
				mant = mant*10 + uint64(d)
				if seenDot {
					fracDigits++
				}
			}
			if ok && digits > 0 && fracDigits <= 10 {
				f := float64(mant)
				if fracDigits > 0 {
					f /= decPow10[fracDigits]
				}
				if neg {
					f = -f
				}
				return f, true
			}
		}
	}
	f, err := strconv.ParseFloat(byteview.String(raw), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func isValidCleanStringContent(b []byte) bool {
	const (
		ones   uint64 = 0x0101010101010101
		highs  uint64 = 0x8080808080808080
		quotes uint64 = ones * '"'
		backs  uint64 = ones * '\\'
	)
	i := 0
	for len(b)-i >= 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		q := w ^ quotes
		bk := w ^ backs
		if (((q-ones)&^q)|((bk-ones)&^bk))&highs != 0 {
			return false
		}
		i += 8
	}
	for ; i < len(b); i++ {
		if b[i] == '"' || b[i] == '\\' {
			return false
		}
	}
	return true
}

// readXCB2 decodes an XCB2/CSB2 batch into rows. If reusableArena is non-nil it
// reuses *reusableArena (zero allocations once warm); otherwise it allocates a
// single flat noscan []byte slab when non-integer columns are present so decoded
// cells remain valid after decoder.Detach().
func readXCB2(rows *colwire.Rows, batch *Batch, columns int, reusableArena *[]byte) error {
	st := csb2DecPool.Get()
	defer csb2DecPool.Put(st)
	return readXCB2WithState(st, rows, batch, columns, reusableArena)
}

func readXCB2WithState(st *csb2DecState, rows *colwire.Rows, batch *Batch, columns int, reusableArena *[]byte) error {
	kinds, flags, body, err := parseXCB2Header(batch.Data, columns)
	if err != nil {
		return err
	}
	n := int(batch.Rows)
	if n <= 0 || uint64(columns)*uint64(n) > MaxBlockCells {
		return ErrBlockData
	}
	csbCols := 0
	for _, k := range kinds {
		if !isCSB2SideOnlyKind(k) {
			csbCols++
		}
	}
	sideLen := xcb2SideBytes(kinds, n)

	rawPayload := body
	if flags&xcb2FlagLZ4 != 0 || sideLen > 0 || csbCols == 0 {
		bodyPayloadLen := len(body) - xcb2CRCBytes
		if crc32c.Checksum(body[:bodyPayloadLen]) != binary.LittleEndian.Uint32(body[bodyPayloadLen:]) {
			return ErrBlockData
		}
		rawPayload = body[:bodyPayloadLen]
	}
	if flags&xcb2FlagLZ4 != 0 {
		rawLenU := uint64(binary.LittleEndian.Uint32(rawPayload[:4]))
		if rawLenU < uint64(sideLen) || rawLenU > uint64(maxDecodedBlock) {
			return ErrBlockData
		}
		rawLen := int(rawLenU)
		st.lz4Buf = slices.Grow(st.lz4Buf[:0], rawLen)[:rawLen]
		uncomp, uerr := lz4.UncompressBlock(rawPayload[4:], st.lz4Buf)
		if uerr != nil || uncomp != rawLen {
			return ErrBlockData
		}
		rawPayload = st.lz4Buf[:uncomp]
	}

	off := 0
	if csbCols == 0 {
		if len(rawPayload) < 4 {
			return ErrBlockData
		}
		if int(binary.LittleEndian.Uint32(rawPayload[:4])) != n {
			return ErrBlockData
		}
		off = 4
	}
	if len(rawPayload)-off < sideLen {
		return ErrBlockData
	}
	side := rawPayload[off : off+sideLen]
	frame := rawPayload[off+sideLen:]

	var dec *colwire.StreamBatchDecoder
	if csbCols == 0 {
		if len(frame) != 0 {
			return ErrBlockData
		}
	} else {
		dec = st.ensureDecoder(kinds)
		if err := colwire.OpenCSB2FrameView(frame, &st.view); err != nil {
			return errors.Join(ErrBlockData, err)
		}
		if st.view.FrameSeq != dec.FrameSeq() || st.view.RowCount != n || st.view.ColCount != csbCols {
			return ErrBlockData
		}
		csbIdx := 0
		for _, k := range kinds {
			base := k & xcbColKindMask
			if base == xcbColBool || base == xcbColNull {
				continue
			}
			enc, _ := st.view.Column(csbIdx)
			switch base {
			case xcbColInt64:
				if enc != colwire.StreamEncFORDelta {
					return ErrBlockData
				}
			case xcbColDecimal:
				if enc != colwire.StreamEncALPDecimal {
					return ErrBlockData
				}
			case xcbColDict:
				if enc != colwire.StreamEncDict {
					return ErrBlockData
				}
			case xcbColStructural:
				if enc != colwire.StreamEncStructural && enc != colwire.StreamEncTextLZ4 {
					return ErrBlockData
				}
			}
			csbIdx++
		}
		st.out.Prepare(st.spec)
		st.out.RowCount = n
		if cap(st.dictIDs) < csbCols {
			grown := make([][]uint32, csbCols)
			copy(grown, st.dictIDs[:cap(st.dictIDs)])
			st.dictIDs = grown
		} else {
			st.dictIDs = st.dictIDs[:csbCols]
		}
		dec.BeginDictSnapshots()
		for i, s := range st.spec {
			enc, payload := st.view.Column(i)
			switch s.Type {
			case colwire.StreamColInt64:
				var out []int64
				var ok bool
				out, st.u64, ok = colwire.FORDeltaDecodeI64Into(st.out.Cols[i].Ints[:0], payload, n, st.u64[:0])
				if !ok {
					dec.RollbackDictSnapshots()
					return ErrBlockData
				}
				st.out.Cols[i].Ints = out
			case colwire.StreamColDecimal:
				b, r, _, derr := colwire.DecodeALPDecimalWireInto(st.out.StringBytes[i][:0], st.out.Cols[i].Strings[:0], payload, &st.sc)
				if derr != nil {
					dec.RollbackDictSnapshots()
					return errors.Join(ErrBlockData, derr)
				}
				st.out.StringBytes[i] = b
				st.out.Cols[i].Strings = r
			case colwire.StreamColDict:
				ids, derr := dec.DecodeDictColumnIDsInto(i, st.dictIDs[i][:0], payload)
				if derr != nil {
					dec.RollbackDictSnapshots()
					return errors.Join(ErrBlockData, derr)
				}
				st.dictIDs[i] = ids
			case colwire.StreamColStructural:
				var b []byte
				var r [][]byte
				var derr error
				if enc == colwire.StreamEncTextLZ4 {
					b, r, st.lz4Buf, derr = colwire.DecodeTextLZ4Into(st.out.StringBytes[i][:0], st.out.Cols[i].Strings[:0], st.lz4Buf, payload, n)
				} else {
					b, r, _, derr = colwire.DecodeStructuralWireInto(st.out.StringBytes[i][:0], st.out.Cols[i].Strings[:0], payload, &st.sc)
				}
				if derr != nil {
					dec.RollbackDictSnapshots()
					return errors.Join(ErrBlockData, derr)
				}
				st.out.StringBytes[i] = b
				st.out.Cols[i].Strings = r
			}
		}
		dec.CommitFrame()
	}

	// Pre-compute total flat byte slab needed for non-null decimals and quoted strings.
	// Dictionary columns deduplicate both validation and arena copies across unique IDs.
	bm := bitmapBytes(n)
	sideOff := 0
	colIdx := 0
	arenaBytes := 0
	logicalBytes := 0
	for _, k := range kinds {
		base := k & xcbColKindMask
		var nulls []byte
		if k&xcbColHasNullBit != 0 {
			nulls = side[sideOff : sideOff+bm]
			sideOff += bm
		}
		if base == xcbColBool {
			sideOff += bm
			continue
		}
		if base == xcbColNull {
			continue
		}
		switch base {
		case xcbColDecimal:
			strs := st.out.Cols[colIdx].Strings
			if len(strs) != n {
				return ErrBlockData
			}
			for i, raw := range strs {
				if nulls != nil && bitmapGet(nulls, i) {
					continue
				}
				arenaBytes += len(raw)
				logicalBytes += len(raw)
			}
		case xcbColDict:
			ids := st.dictIDs[colIdx]
			if len(ids) != n {
				return ErrBlockData
			}
			dictCount, _, ok := dec.DictState(colIdx)
			if !ok {
				return ErrBlockData
			}
			st.dictSeenGen++
			if st.dictSeenGen == 0 {
				clear(st.dictSeen)
				st.dictSeenGen = 1
			}
			gen := st.dictSeenGen
			if cap(st.dictSeen) < dictCount {
				st.dictSeen = make([]uint32, dictCount)
			} else {
				st.dictSeen = st.dictSeen[:dictCount]
			}
			for i, id := range ids {
				if nulls != nil && bitmapGet(nulls, i) {
					continue
				}
				raw, ok := dec.DictEntry(colIdx, id)
				if !ok {
					return ErrBlockData
				}
				entryBytes := len(raw) + 2
				logicalBytes += entryBytes
				if st.dictSeen[id] != gen {
					st.dictSeen[id] = gen
					if !isValidCleanStringContent(raw) {
						return ErrBlockData
					}
					arenaBytes += entryBytes
				}
			}
		case xcbColStructural:
			strs := st.out.Cols[colIdx].Strings
			if len(strs) != n {
				return ErrBlockData
			}
			for i, raw := range strs {
				if nulls != nil && bitmapGet(nulls, i) {
					continue
				}
				entryBytes := len(raw) + 2
				arenaBytes += entryBytes
				logicalBytes += entryBytes
			}
		}
		if logicalBytes > maxDecodedBlock {
			return ErrBlockData
		}
		colIdx++
	}

	var arena []byte
	if arenaBytes > 0 {
		if reusableArena != nil {
			arena = slices.Grow((*reusableArena)[:0], arenaBytes)[:arenaBytes]
		} else {
			arena = make([]byte, arenaBytes)
		}
	}

	st.ensureScratch(columns, n)
	arenaPos := 0
	sideOff = 0
	colIdx = 0
	for c, k := range kinds {
		base := k & xcbColKindMask
		cells := st.colBufs[c][:n]
		var nulls []byte
		if k&xcbColHasNullBit != 0 {
			nulls = side[sideOff : sideOff+bm]
			sideOff += bm
		}
		switch base {
		case xcbColNull:
			for i := range n {
				cells[i] = query.NullCell()
			}
		case xcbColBool:
			bools := side[sideOff : sideOff+bm]
			sideOff += bm
			for i := range n {
				if nulls != nil && bitmapGet(nulls, i) {
					cells[i] = query.NullCell()
					continue
				}
				cells[i] = query.BoolCell(bitmapGet(bools, i))
			}
		case xcbColInt64:
			vals := st.out.Cols[colIdx].Ints
			colIdx++
			if len(vals) != n {
				return ErrBlockData
			}
			if nulls == nil {
				for i, v := range vals {
					cells[i] = query.Int64Cell(v)
				}
			} else {
				for i, v := range vals {
					if bitmapGet(nulls, i) {
						cells[i] = query.NullCell()
					} else {
						cells[i] = query.Int64Cell(v)
					}
				}
			}
		case xcbColDecimal:
			strs := st.out.Cols[colIdx].Strings
			colIdx++
			if len(strs) != n {
				return ErrBlockData
			}
			for i, raw := range strs {
				if nulls != nil && bitmapGet(nulls, i) {
					cells[i] = query.NullCell()
					continue
				}
				f, ok := fastParseDecimalFloat64(raw)
				if !ok {
					return ErrBlockData
				}
				end := arenaPos + len(raw)
				copy(arena[arenaPos:end], raw)
				cells[i] = query.FloatSpellingCell(f, arena[arenaPos:end:end])
				arenaPos = end
			}
		case xcbColDict:
			ids := st.dictIDs[colIdx]
			dictCount, _, ok := dec.DictState(colIdx)
			if !ok {
				return ErrBlockData
			}
			st.dictSeenGen++
			if st.dictSeenGen == 0 {
				clear(st.dictSeen)
				st.dictSeenGen = 1
			}
			gen := st.dictSeenGen
			if cap(st.dictSeen) < dictCount {
				st.dictSeen = make([]uint32, dictCount)
			} else {
				st.dictSeen = st.dictSeen[:dictCount]
			}
			if cap(st.dictCells) < dictCount {
				st.dictCells = make([]query.Cell, dictCount)
			} else {
				st.dictCells = st.dictCells[:dictCount]
			}
			seen := st.dictSeen
			dictCells := st.dictCells
			if nulls == nil {
				for i, id := range ids {
					if seen[id] != gen {
						seen[id] = gen
						raw, _ := dec.DictEntry(colIdx, id)
						end := arenaPos + len(raw) + 2
						dst := arena[arenaPos:end:end]
						dst[0] = '"'
						copy(dst[1:], raw)
						dst[len(raw)+1] = '"'
						dictCells[id] = query.QuotedStringCell(dst)
						arenaPos = end
					}
					cells[i] = dictCells[id]
				}
			} else {
				for i, id := range ids {
					if bitmapGet(nulls, i) {
						cells[i] = query.NullCell()
						continue
					}
					if seen[id] != gen {
						seen[id] = gen
						raw, _ := dec.DictEntry(colIdx, id)
						end := arenaPos + len(raw) + 2
						dst := arena[arenaPos:end:end]
						dst[0] = '"'
						copy(dst[1:], raw)
						dst[len(raw)+1] = '"'
						dictCells[id] = query.QuotedStringCell(dst)
						arenaPos = end
					}
					cells[i] = dictCells[id]
				}
			}
			colIdx++
		case xcbColStructural:
			strs := st.out.Cols[colIdx].Strings
			colIdx++
			if len(strs) != n {
				return ErrBlockData
			}
			for i, raw := range strs {
				if nulls != nil && bitmapGet(nulls, i) {
					cells[i] = query.NullCell()
					continue
				}
				if !isValidCleanStringContent(raw) {
					return ErrBlockData
				}
				end := arenaPos + len(raw) + 2
				dst := arena[arenaPos:end:end]
				dst[0] = '"'
				copy(dst[1:], raw)
				dst[len(raw)+1] = '"'
				cells[i] = query.QuotedStringCell(dst)
				arenaPos = end
			}
		default:
			return ErrBlockData
		}
	}
	rows.Reset(columns)
	rows.AppendRange(&st.tmp, 0, n)
	if reusableArena != nil && arenaBytes > 0 {
		*reusableArena = arena
	}
	return nil
}

// BlockDecoder decodes both XCB2/CSB2 and legacy colwire v1 exchange blocks
// with zero warm heap allocations when cells are consumed before the next call.
type BlockDecoder struct {
	legacy colwire.Decoder
	arena  []byte
}

// Read decodes batch into rows. Cells remain valid until the next Read, Detach,
// or Release call.
func (d *BlockDecoder) Read(rows *colwire.Rows, batch *Batch, columns int) error {
	if isXCB2(batch.Data) {
		return readXCB2(rows, batch, columns, &d.arena)
	}
	return ReadBlock(&d.legacy, rows, batch, columns)
}

// Detach drops borrowed text arenas so previously read cells remain immutable
// while the decoder serves subsequent blocks.
func (d *BlockDecoder) Detach() {
	d.legacy.Detach()
	d.arena = nil
}

// Release releases transient scratch while retaining reusable backing memory.
func (d *BlockDecoder) Release() {
	d.legacy.Release()
	d.arena = d.arena[:0]
}

// materializeStageToHeld converts pointer-free staged columns back into
// colwire.Rows when a later batch forces a fallback to legacy colwire v1.
func materializeStageToHeld(stages []csb2ColStage, n int, held *colwire.Rows, arena []byte) ([]byte, error) {
	numCols := len(stages)
	held.Reset(0)
	if n == 0 {
		held.Reset(numCols)
		return arena, nil
	}
	for c := range stages {
		st := &stages[c]
		cells := make([]query.Cell, n)
		switch st.kind {
		case xcbColNull:
			for i := range n {
				cells[i] = query.NullCell()
			}
		case xcbColBool:
			for i := range n {
				if st.hasNull && bitmapGet(st.nulls, i) {
					cells[i] = query.NullCell()
				} else {
					cells[i] = query.BoolCell(bitmapGet(st.bools, i))
				}
			}
		case xcbColInt64:
			for i := range n {
				if st.hasNull && bitmapGet(st.nulls, i) {
					cells[i] = query.NullCell()
				} else {
					cells[i] = query.Int64Cell(st.ints[i])
				}
			}
		case xcbColDecimal:
			var start uint32
			for i := range n {
				end := st.ends[i]
				raw := st.bytes[start:end]
				start = end
				if st.hasNull && bitmapGet(st.nulls, i) {
					cells[i] = query.NullCell()
					continue
				}
				f, ok := fastParseDecimalFloat64(raw)
				if !ok {
					return arena, ErrBlockData
				}
				off := len(arena)
				arena = append(arena, raw...)
				cells[i] = query.FloatSpellingCell(f, arena[off:len(arena):len(arena)])
			}
		case xcbColDict, xcbColStructural:
			var start uint32
			for i := range n {
				end := st.ends[i]
				raw := st.bytes[start:end]
				start = end
				if st.hasNull && bitmapGet(st.nulls, i) {
					cells[i] = query.NullCell()
					continue
				}
				off := len(arena)
				arena = append(arena, '"')
				arena = append(arena, raw...)
				arena = append(arena, '"')
				cells[i] = query.QuotedStringCell(arena[off:len(arena):len(arena)])
			}
		default:
			return arena, ErrBlockData
		}
		held.SetColumn(c, cells)
	}
	return arena, nil
}
