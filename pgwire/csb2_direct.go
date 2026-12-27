package pgwire

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	csb2CSW1Magic       = "CSW1"
	csb2CSW1HeaderBytes = 12
	csb2CSW1CRCBytes    = 4
	csb2StructHdrBytes  = 8 // "VS" + ver(1) + kind(1) + rows(4)
	csb2ALPHeaderBytes  = 16
	csb2ALPDecFORHdr    = 30
	csb2MaxPlainDecAbs  = int64(10_000_000_000_000_000) // 10^16

	// Seconds from 1970-01-01 to 2000-01-01 (10957 * 86400) in microseconds.
	csb2PGEpochUnixMicros int64 = pgEpochDays * 86400 * 1_000_000
)

// csb2EmitOp is resolved once per column per frame so the row loop runs a
// single flat switch with zero nested mode/format branching.
type csb2EmitOp uint8

const (
	csb2EmitInt8Text csb2EmitOp = iota
	csb2EmitInt4Text
	csb2EmitInt2Text
	csb2EmitInt8Bin
	csb2EmitInt4Bin
	csb2EmitInt2Bin
	csb2EmitIntNumericBin
	csb2EmitIntFallback

	csb2EmitFloat8Bin
	csb2EmitFloat8Text

	csb2EmitDecimalFORBin
	csb2EmitDecimalFORText
	csb2EmitDecimalStr

	csb2EmitUUIDBin
	csb2EmitUUIDText
	csb2EmitIPv4Text

	csb2EmitTimestampUTCBin
	csb2EmitTimestampUTCText
	csb2EmitTimestampTZUTCText

	csb2EmitDictFramed
	csb2EmitDictFallback

	csb2EmitBytesRaw
	csb2EmitBytesJSONBBin
	csb2EmitBytesFallback
)

type csb2ColState struct {
	op       wireOp
	emit     csb2EmitOp
	decScale uint8
	dictOp   wireOp
	uuidMode uint8
	tsWidth  uint8

	ints     []uint64
	floats   []float64
	decVals  []int64
	dictIDs  []uint32
	strBytes []byte
	strRows  [][]byte

	// Pre-framed CSD1 dictionary cache (4-byte BE PG length [+ version byte] + value).
	dictGen    uint64
	dictCount  int
	dictMaxLen int
	dictData   []byte
	dictOffs   []int

	// Direct zero-round-trip structural views (valid for current frame only).
	uuidBits  []byte
	uuidData  []byte // rows * 16 raw UUID bytes
	ipData    []byte // rows * 4 raw IPv4 bytes
	tsBase    int64
	tsScale   int64
	tsData    []byte
	timestamp timestampTextCache
}

// CSB2DataRowWriter tunnels multi-column CSB2 wire frames directly into
// PostgreSQL v3 DataRow messages (text FormatCode=0, binary FormatCode=1, or
// mixed per-column format codes) with zero query.Cell boxing, zero RFC3339/UUID/
// IPv4/decimal string round-trips, pre-framed CSD1 dictionary entries, and zero
// heap allocations once warm.
type CSB2DataRowWriter struct {
	view       colwire.CSB2FrameView
	sc         colwire.StreamDictScratch
	cols       []csb2ColState
	structCol  storeio.StructuralColumn
	structSc   storeio.StructuralScratch
	lz4Scratch []byte
}

// Release drops retained scratch slices when a connection closes.
func (w *CSB2DataRowWriter) Release() {
	if w == nil {
		return
	}
	*w = CSB2DataRowWriter{}
}

// AppendCSB2Batch validates frame atomically and appends all DataRow messages
// directly to dst. nulls is optional (nil means no NULLs; when non-nil,
// nulls[col] is a 1-bit/row bitmap where bit 1 emits SQL NULL 0xffffffff).
// On error, dec's CSD1 dictionary state and FrameSeq are rolled back intact.
func (w *CSB2DataRowWriter) AppendCSB2Batch(
	dst []byte,
	dec *colwire.StreamBatchDecoder,
	frame []byte,
	cols []column,
	formats []int16,
	nulls [][]uint64,
) ([]byte, int, error) {
	if w == nil || dec == nil {
		return dst, 0, colwire.ErrStreamBatchCorrupt
	}
	if err := colwire.OpenCSB2FrameView(frame, &w.view); err != nil {
		return dst, 0, err
	}
	if w.view.FrameSeq != dec.FrameSeq() {
		return dst, 0, colwire.ErrStreamBatchSequence
	}
	width := len(cols)
	if w.view.ColCount != width || width > math.MaxUint16 {
		return dst, 0, colwire.ErrStreamBatchSchema
	}
	if nulls != nil && len(nulls) != width {
		return dst, 0, colwire.ErrStreamBatchSchema
	}
	if cap(w.cols) < width {
		w.cols = make([]csb2ColState, width)
	} else {
		w.cols = w.cols[:width]
	}

	// Column preparation can change dictionaries. Commit only after the
	// last row has been encoded, including the per-cell size and type checks.
	origLen := len(dst)
	dec.BeginDictSnapshots()
	rowMaxBytes, err := w.prepareColumns(dec, cols, formats)
	if err == nil {
		dst, err = w.emitRows(dst, dec, nulls, rowMaxBytes)
	}
	if err != nil {
		dec.RollbackDictSnapshots()
		return dst[:origLen], 0, err
	}
	dec.CommitFrame()
	return dst, w.view.RowCount, nil
}

// prepareColumns returns the maximum field bytes per row, or -1 when any
// column requires a per-row size check.
func (w *CSB2DataRowWriter) prepareColumns(dec *colwire.StreamBatchDecoder, cols []column, formats []int16) (int, error) {
	rowCount := w.view.RowCount
	allBounded := true
	rowMaxBytes := 0
	for i := range cols {
		format := formatFor(formats, i)
		st := &w.cols[i]
		st.op = wireOpFor(cols[i].typ.oid, format)
		if st.op == opUnknown {
			return 0, newError(sqlstateInternalError, "unhandled result column type")
		}
		enc, payload := w.view.Column(i)

		switch enc {
		case colwire.StreamEncFORDelta:
			var ok bool
			st.ints, ok = colwire.FORDeltaDecodeU64Into(st.ints[:0], payload, rowCount)
			if !ok {
				return 0, colwire.ErrStreamBatchCorrupt
			}
			switch st.op {
			case opInt8, opNumeric:
				st.emit = csb2EmitInt8Text
				rowMaxBytes += 24
			case opInt4:
				st.emit = csb2EmitInt4Text
				rowMaxBytes += 15
			case opInt2:
				st.emit = csb2EmitInt2Text
				rowMaxBytes += 10
			case opInt8Binary:
				st.emit = csb2EmitInt8Bin
				rowMaxBytes += 12
			case opInt4Binary:
				st.emit = csb2EmitInt4Bin
				rowMaxBytes += 8
			case opInt2Binary:
				st.emit = csb2EmitInt2Bin
				rowMaxBytes += 6
			case opNumericBinary:
				st.emit = csb2EmitIntNumericBin
				rowMaxBytes += 24
			default:
				st.emit = csb2EmitIntFallback
				allBounded = false
			}

		case colwire.StreamEncALPFloat64:
			var err error
			st.floats, _, err = colwire.DecodeALPFloat64WireInto(st.floats[:0], payload, &w.sc)
			if err != nil || len(st.floats) != rowCount {
				return 0, colwire.ErrStreamBatchCorrupt
			}
			switch st.op {
			case opFloat8Binary:
				st.emit = csb2EmitFloat8Bin
				rowMaxBytes += 12
			case opFloat8:
				st.emit = csb2EmitFloat8Text
				rowMaxBytes += 28
			default:
				return 0, cellTypeMismatch()
			}

		case colwire.StreamEncALPDecimal:
			if (st.op == opNumericBinary || st.op == opNumeric) && w.prepareDecimalFOR(st, payload, rowCount) {
				if st.op == opNumericBinary {
					st.emit = csb2EmitDecimalFORBin
					rowMaxBytes += 24
				} else {
					st.emit = csb2EmitDecimalFORText
					rowMaxBytes += 32
				}
			} else {
				var err error
				st.strBytes, st.strRows, _, err = colwire.DecodeALPDecimalWireInto(st.strBytes[:0], st.strRows[:0], payload, &w.sc)
				if err != nil || len(st.strRows) != rowCount {
					return 0, colwire.ErrStreamBatchCorrupt
				}
				st.emit = csb2EmitDecimalStr
				allBounded = false
			}

		case colwire.StreamEncDict:
			var err error
			st.dictIDs, err = dec.DecodeDictColumnIDsInto(i, st.dictIDs[:0], payload)
			if err != nil {
				return 0, err
			}
			if len(st.dictIDs) != rowCount {
				return 0, colwire.ErrStreamBatchCorrupt
			}
			if st.op == opString || st.op == opJSON || st.op == opNumeric || st.op == opJSONBBinary {
				if err := w.ensureDictFramed(st, dec, i, w.view.FrameSeq == 0); err != nil {
					return 0, err
				}
				st.emit = csb2EmitDictFramed
				rowMaxBytes += st.dictMaxLen
			} else {
				st.emit = csb2EmitDictFallback
				allBounded = false
			}

		case colwire.StreamEncStructural:
			colBound, err := w.prepareStructuralColumn(st, payload, rowCount)
			if err != nil {
				return 0, err
			}
			if colBound < 0 {
				allBounded = false
			} else {
				rowMaxBytes += colBound
			}

		case colwire.StreamEncTextLZ4:
			var err error
			st.strBytes, st.strRows, w.lz4Scratch, err = colwire.DecodeTextLZ4Into(st.strBytes[:0], st.strRows[:0], w.lz4Scratch, payload, rowCount)
			if err != nil {
				return 0, err
			}
			switch st.op {
			case opString, opJSON, opNumeric:
				st.emit = csb2EmitBytesRaw
			case opJSONBBinary:
				st.emit = csb2EmitBytesJSONBBin
			default:
				st.emit = csb2EmitBytesFallback
			}
			allBounded = false

		default:
			return 0, colwire.ErrStreamBatchCorrupt
		}
	}

	if !allBounded {
		return -1, nil
	}
	return rowMaxBytes, nil
}

func (w *CSB2DataRowWriter) emitRows(dst []byte, dec *colwire.StreamBatchDecoder, nulls [][]uint64, rowMaxBytes int) ([]byte, error) {
	rowCount, width := w.view.RowCount, len(w.cols)
	if rowMaxBytes >= 0 && rowMaxBytes <= maxDataRowBytes-4*width && rowCount <= math.MaxInt/(7+rowMaxBytes) {
		dst = slices.Grow(dst, rowCount*(7+rowMaxBytes))
		if nulls == nil {
			return w.emitRowsBoundedNoNulls(dst, rowCount, width)
		}
		return w.emitRowsBoundedNulls(dst, rowCount, width, nulls)
	}

	for row := range rowCount {
		start := len(dst)
		end := start + 5 + maxDataRowBytes - 4*width
		if cap(dst)-len(dst) < 7 {
			dst = slices.Grow(dst, 7+width*16)
		}
		dst = append(dst, msgDataRow, 0, 0, 0, 0, byte(width>>8), byte(width))
		for ci := range width {
			if nulls != nil && csb2IsNull(nulls[ci], row) {
				if cap(dst)-len(dst) < 4 {
					dst = slices.Grow(dst, encodeSlack)
				}
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
				end += 4
				continue
			}
			end += 4
			if cap(dst)-len(dst) < encodeSlack {
				dst = slices.Grow(dst, encodeSlack)
			}
			var err error
			dst, err = w.emitCell(dst, dec, &w.cols[ci], ci, row, end)
			if err != nil {
				return dst, err
			}
		}
		if len(dst) > end {
			return dst, rowTooLarge()
		}
		binary.BigEndian.PutUint32(dst[start+1:], uint32(len(dst)-start-1))
	}
	return dst, nil
}

func (w *CSB2DataRowWriter) emitRowsBoundedNoNulls(dst []byte, rowCount, width int) ([]byte, error) {
	cols := w.cols
	wHi, wLo := byte(width>>8), byte(width)
	for row := range rowCount {
		start := len(dst)
		dst = dst[:start+7]
		dst[start] = msgDataRow
		dst[start+5] = wHi
		dst[start+6] = wLo
		for ci := range width {
			st := &cols[ci]
			switch st.emit {
			case csb2EmitInt8Text:
				dst = appendIntField(dst, int64(st.ints[row]))
			case csb2EmitInt8Bin:
				at := len(dst)
				dst = dst[:at+12]
				binary.BigEndian.PutUint32(dst[at:at+4], 8)
				binary.BigEndian.PutUint64(dst[at+4:at+12], st.ints[row])
			case csb2EmitInt4Bin:
				v := int64(st.ints[row])
				if v != int64(int32(v)) {
					return dst, cellTypeMismatch()
				}
				at := len(dst)
				dst = dst[:at+8]
				binary.BigEndian.PutUint64(dst[at:at+8], (uint64(4)<<32)|uint64(uint32(v)))
			case csb2EmitInt2Bin:
				v := int64(st.ints[row])
				if v != int64(int16(v)) {
					return dst, cellTypeMismatch()
				}
				at := len(dst)
				dst = dst[:at+6]
				binary.BigEndian.PutUint32(dst[at:at+4], 2)
				binary.BigEndian.PutUint16(dst[at+4:at+6], uint16(v))
			case csb2EmitFloat8Bin:
				at := len(dst)
				dst = dst[:at+12]
				binary.BigEndian.PutUint32(dst[at:at+4], 8)
				binary.BigEndian.PutUint64(dst[at+4:at+12], math.Float64bits(st.floats[row]))
			case csb2EmitFloat8Text:
				dst = appendCSB2Float8TextBounded(dst, st.floats[row])
			case csb2EmitDecimalFORBin:
				v := st.decVals[row]
				neg := v < 0
				u := uint64(v)
				if neg {
					u = -u
				}
				dst = appendNumericField(dst, neg, u, int(st.decScale))
			case csb2EmitDecimalFORText:
				dst = appendCSB2DecimalFORTextBounded(dst, st.decVals[row], st.decScale)
			case csb2EmitUUIDBin:
				off := row * 16
				at := len(dst)
				dst = dst[:at+20]
				s := st.uuidData[off : off+16]
				binary.BigEndian.PutUint32(dst[at:at+4], 16)
				binary.LittleEndian.PutUint64(dst[at+4:at+12], binary.LittleEndian.Uint64(s[0:8]))
				binary.LittleEndian.PutUint64(dst[at+12:at+20], binary.LittleEndian.Uint64(s[8:16]))
			case csb2EmitUUIDText:
				dst = appendCSB2UUIDTextBounded(dst, st, row)
			case csb2EmitIPv4Text:
				dst = appendIPv4Field(dst, [4]byte(st.ipData[row*4:row*4+4]), false, false)
			case csb2EmitTimestampUTCBin:
				delta := csb2UnpackBitsAt(st.tsData, row, st.tsWidth)
				unixMicros := st.tsBase + int64(delta)*st.tsScale
				at := len(dst)
				dst = dst[:at+12]
				binary.BigEndian.PutUint32(dst[at:], 8)
				binary.BigEndian.PutUint64(dst[at+4:], uint64(unixMicros-csb2PGEpochUnixMicros))
			case csb2EmitTimestampUTCText:
				delta := csb2UnpackBitsAt(st.tsData, row, st.tsWidth)
				unixMicros := st.tsBase + int64(delta)*st.tsScale
				dst = st.timestamp.appendField(dst, unixMicros, false)
			case csb2EmitTimestampTZUTCText:
				delta := csb2UnpackBitsAt(st.tsData, row, st.tsWidth)
				unixMicros := st.tsBase + int64(delta)*st.tsScale
				dst = st.timestamp.appendField(dst, unixMicros, true)
			case csb2EmitDictFramed:
				id := int(st.dictIDs[row])
				if id < 0 || id >= st.dictCount {
					return dst, colwire.ErrStreamDictID
				}
				s, e := st.dictOffs[id], st.dictOffs[id+1]
				at := len(dst)
				n := e - s
				dst = dst[:at+n]
				src := st.dictData[s:e]
				if n <= 16 {
					out := dst[at : at+n]
					if n >= 8 {
						binary.LittleEndian.PutUint64(out, binary.LittleEndian.Uint64(src))
						binary.LittleEndian.PutUint64(out[n-8:], binary.LittleEndian.Uint64(src[n-8:]))
					} else if n >= 4 {
						binary.LittleEndian.PutUint32(out, binary.LittleEndian.Uint32(src))
						binary.LittleEndian.PutUint32(out[n-4:], binary.LittleEndian.Uint32(src[n-4:]))
					} else if n > 0 {
						out[0] = src[0]
						out[n>>1] = src[n>>1]
						out[n-1] = src[n-1]
					}
				} else {
					copy(dst[at:], src)
				}
			default:
				var err error
				dst, err = emitCellBounded(dst, st, row)
				if err != nil {
					return dst, err
				}
			}
		}
		binary.BigEndian.PutUint32(dst[start+1:], uint32(len(dst)-start-1))
	}
	return dst, nil
}

func (w *CSB2DataRowWriter) emitRowsBoundedNulls(dst []byte, rowCount, width int, nulls [][]uint64) ([]byte, error) {
	cols := w.cols
	wHi, wLo := byte(width>>8), byte(width)
	for row := range rowCount {
		start := len(dst)
		dst = append(dst, msgDataRow, 0, 0, 0, 0, wHi, wLo)
		for ci := range width {
			if csb2IsNull(nulls[ci], row) {
				dst = binary.BigEndian.AppendUint32(dst, 0xffffffff)
				continue
			}
			var err error
			dst, err = emitCellBounded(dst, &cols[ci], row)
			if err != nil {
				return dst, err
			}
		}
		binary.BigEndian.PutUint32(dst[start+1:], uint32(len(dst)-start-1))
	}
	return dst, nil
}

func emitCellBounded(dst []byte, st *csb2ColState, row int) ([]byte, error) {
	switch st.emit {
	case csb2EmitInt8Text:
		return appendIntField(dst, int64(st.ints[row])), nil
	case csb2EmitInt4Text:
		v := int64(st.ints[row])
		if v != int64(int32(v)) {
			return dst, cellTypeMismatch()
		}
		return appendIntField(dst, v), nil
	case csb2EmitInt2Text:
		v := int64(st.ints[row])
		if v != int64(int16(v)) {
			return dst, cellTypeMismatch()
		}
		return appendIntField(dst, v), nil
	case csb2EmitInt8Bin:
		return appendFixed8(dst, st.ints[row]), nil
	case csb2EmitInt4Bin:
		v := int64(st.ints[row])
		if v != int64(int32(v)) {
			return dst, cellTypeMismatch()
		}
		return append(dst, 0, 0, 0, 4, byte(v>>24), byte(v>>16), byte(v>>8), byte(v)), nil
	case csb2EmitInt2Bin:
		v := int64(st.ints[row])
		if v != int64(int16(v)) {
			return dst, cellTypeMismatch()
		}
		return append(dst, 0, 0, 0, 2, byte(v>>8), byte(v)), nil
	case csb2EmitIntNumericBin:
		v := int64(st.ints[row])
		neg := v < 0
		u := uint64(v)
		if neg {
			u = -u
		}
		return appendNumericField(dst, neg, u, 0), nil
	case csb2EmitFloat8Bin:
		return appendFixed8(dst, math.Float64bits(st.floats[row])), nil
	case csb2EmitFloat8Text:
		if cap(dst)-len(dst) < 28 {
			return appendFloat8TextField(dst, st.floats[row]), nil
		}
		return appendCSB2Float8TextBounded(dst, st.floats[row]), nil
	case csb2EmitDecimalFORBin:
		v := st.decVals[row]
		neg := v < 0
		u := uint64(v)
		if neg {
			u = -u
		}
		return appendNumericField(dst, neg, u, int(st.decScale)), nil
	case csb2EmitDecimalFORText:
		if cap(dst)-len(dst) < 24 {
			return appendScaledIntNumericText(dst, st.decVals[row], int(st.decScale), false), nil
		}
		return appendCSB2DecimalFORTextBounded(dst, st.decVals[row], st.decScale), nil
	case csb2EmitUUIDBin:
		off := row * 16
		at := len(dst)
		if cap(dst)-at < 20 {
			dst = slices.Grow(dst, 20)
		}
		dst = dst[:at+20]
		dst[at] = 0
		dst[at+1] = 0
		dst[at+2] = 0
		dst[at+3] = 16
		copy(dst[at+4:], st.uuidData[off:off+16])
		return dst, nil
	case csb2EmitUUIDText:
		return appendCSB2UUIDText(dst, st, row), nil
	case csb2EmitIPv4Text:
		return appendIPv4Field(dst, [4]byte(st.ipData[row*4:row*4+4]), false, false), nil
	case csb2EmitTimestampUTCBin:
		delta := csb2UnpackBitsAt(st.tsData, row, st.tsWidth)
		unixMicros := st.tsBase + int64(delta)*st.tsScale
		return appendFixed8(dst, uint64(unixMicros-csb2PGEpochUnixMicros)), nil
	case csb2EmitTimestampUTCText:
		delta := csb2UnpackBitsAt(st.tsData, row, st.tsWidth)
		unixMicros := st.tsBase + int64(delta)*st.tsScale
		return st.timestamp.appendField(dst, unixMicros, false), nil
	case csb2EmitTimestampTZUTCText:
		delta := csb2UnpackBitsAt(st.tsData, row, st.tsWidth)
		unixMicros := st.tsBase + int64(delta)*st.tsScale
		return st.timestamp.appendField(dst, unixMicros, true), nil
	case csb2EmitDictFramed:
		id := int(st.dictIDs[row])
		if id < 0 || id >= st.dictCount {
			return dst, colwire.ErrStreamDictID
		}
		s, e := st.dictOffs[id], st.dictOffs[id+1]
		return append(dst, st.dictData[s:e]...), nil
	default:
		return dst, colwire.ErrStreamBatchCorrupt
	}
}

func (w *CSB2DataRowWriter) emitCell(dst []byte, dec *colwire.StreamBatchDecoder, st *csb2ColState, col, row, end int) ([]byte, error) {
	switch st.emit {
	case csb2EmitIntFallback:
		return appendDirectInt(dst, int64(st.ints[row]), st.op)
	case csb2EmitDecimalStr:
		return appendCSB2DecimalField(dst, st.strRows[row], st.op, end)
	case csb2EmitDictFallback:
		raw, ok := dec.DictEntry(col, st.dictIDs[row])
		if !ok {
			return dst, colwire.ErrStreamDictID
		}
		return appendCSB2BytesField(dst, raw, st.op, end)
	case csb2EmitBytesRaw:
		raw := st.strRows[row]
		if len(dst)+4+len(raw) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, raw), nil
	case csb2EmitBytesJSONBBin:
		raw := st.strRows[row]
		if len(dst)+5+len(raw) > end {
			return dst, rowTooLarge()
		}
		return append(append(appendUint32(dst, uint32(1+len(raw))), 1), raw...), nil
	case csb2EmitBytesFallback:
		return appendCSB2BytesField(dst, st.strRows[row], st.op, end)
	default:
		return emitCellBounded(dst, st, row)
	}
}

func (w *CSB2DataRowWriter) ensureDictFramed(st *csb2ColState, dec *colwire.StreamBatchDecoder, col int, reset bool) error {
	count, gen, ok := dec.DictState(col)
	if !ok {
		return colwire.ErrStreamDictCorrupt
	}
	if !reset && st.dictOp == st.op && st.dictGen == gen && st.dictCount == count {
		return nil
	}
	isJSONB := st.op == opJSONBBinary
	prefixLen := 4
	if isJSONB {
		prefixLen = 5
	}
	if cap(st.dictOffs) < count+1 {
		st.dictOffs = make([]int, count+1)
	} else {
		st.dictOffs = st.dictOffs[:count+1]
	}
	st.dictData = st.dictData[:0]
	st.dictOffs[0] = 0
	maxLen := 0
	for id := range count {
		raw, ok := dec.DictEntry(col, uint32(id))
		if !ok {
			return colwire.ErrStreamDictID
		}
		itemLen := prefixLen + len(raw)
		if itemLen > maxLen {
			maxLen = itemLen
		}
		at := len(st.dictData)
		st.dictData = slices.Grow(st.dictData, itemLen)
		st.dictData = st.dictData[:at+itemLen]
		if isJSONB {
			binary.BigEndian.PutUint32(st.dictData[at:], uint32(1+len(raw)))
			st.dictData[at+4] = 1
			copy(st.dictData[at+5:], raw)
		} else {
			binary.BigEndian.PutUint32(st.dictData[at:], uint32(len(raw)))
			copy(st.dictData[at+4:], raw)
		}
		st.dictOffs[id+1] = at + itemLen
	}
	st.dictGen = gen
	st.dictCount = count
	st.dictOp = st.op
	st.dictMaxLen = maxLen
	return nil
}

func (w *CSB2DataRowWriter) prepareDecimalFOR(st *csb2ColState, payload []byte, rowCount int) bool {
	if rowCount == 0 || len(payload) < csb2CSW1HeaderBytes+csb2ALPHeaderBytes+csb2ALPDecFORHdr+csb2CSW1CRCBytes {
		return false
	}
	bodyEnd := len(payload) - csb2CSW1CRCBytes
	if storeio.PageChecksum(payload[:bodyEnd]) != binary.LittleEndian.Uint32(payload[bodyEnd:]) {
		return false
	}
	if string(payload[:4]) != csb2CSW1Magic ||
		binary.LittleEndian.Uint16(payload[4:6]) != 1 ||
		payload[6] != colwire.CSWKindALPDecimal ||
		payload[7] != 0 ||
		int(binary.LittleEndian.Uint32(payload[8:12])) != rowCount {
		return false
	}
	alp := payload[csb2CSW1HeaderBytes:bodyEnd]
	if string(alp[:4]) != "ALP1" ||
		alp[4] != 1 ||
		storeio.ALPMode(alp[5]) != storeio.ALPModeDecimalFOR ||
		alp[6] != 0 || // flags == 0 (no inner CRC; outer CSW1 CRC already verified)
		alp[7] != 0 ||
		int(binary.LittleEndian.Uint32(alp[8:12])) != rowCount {
		return false
	}
	bodyLen := int(binary.LittleEndian.Uint32(alp[12:16]))
	if csb2ALPHeaderBytes+bodyLen != len(alp) || bodyLen < csb2ALPDecFORHdr {
		return false
	}
	body := alp[csb2ALPHeaderBytes:]
	scale := body[0]
	width := body[1]
	excCount := binary.LittleEndian.Uint32(body[2:6])
	if scale > 18 || width >= 64 || excCount != 0 {
		return false
	}
	base := int64(binary.LittleEndian.Uint64(body[6:14]))
	minVal := int64(binary.LittleEndian.Uint64(body[14:22]))
	maxVal := int64(binary.LittleEndian.Uint64(body[22:30]))
	if minVal > maxVal {
		return false
	}
	if st.op == opNumericBinary && (minVal <= -csb2MaxPlainDecAbs || maxVal >= csb2MaxPlainDecAbs) {
		return false
	}
	packedLen := columnbatch.PackedByteLen(rowCount, int(width))
	if csb2ALPDecFORHdr+packedLen != bodyLen {
		return false
	}
	if cap(st.decVals) < rowCount {
		st.decVals = make([]int64, rowCount)
	} else {
		st.decVals = st.decVals[:rowCount]
	}
	columnbatch.UnpackFORInt64(st.decVals, body[csb2ALPDecFORHdr:], base, int(width))
	st.decScale = scale
	return true
}

func (w *CSB2DataRowWriter) prepareStructuralColumn(st *csb2ColState, payload []byte, rowCount int) (int, error) {
	if len(payload) < csb2CSW1HeaderBytes+csb2CSW1CRCBytes {
		return -1, colwire.ErrStreamDictCorrupt
	}
	bodyEnd := len(payload) - csb2CSW1CRCBytes
	wantCRC := binary.LittleEndian.Uint32(payload[bodyEnd:])
	if storeio.PageChecksum(payload[:bodyEnd]) != wantCRC {
		return -1, colwire.ErrStreamDictCorrupt
	}
	if string(payload[:4]) != csb2CSW1Magic ||
		binary.LittleEndian.Uint16(payload[4:6]) != 1 ||
		payload[7] != 0 {
		return -1, colwire.ErrStreamDictCorrupt
	}
	hdrKind := storeio.StructuralKind(payload[6])
	if uint8(hdrKind) >= colwire.CSWKindALPFloat64 {
		return -1, colwire.ErrStreamDictCorrupt
	}
	hdrRows := int(binary.LittleEndian.Uint32(payload[8:12]))
	if hdrRows != rowCount {
		return -1, colwire.ErrStreamDictCorrupt
	}
	inner := payload[csb2CSW1HeaderBytes:bodyEnd]

	// Direct zero-round-trip bypass 1: CSW1 UUID -> binary 16 B OR direct text 36 B.
	if hdrKind == storeio.StructuralUUID && (st.op == opUUIDBinary || st.op == opString || st.op == opJSON) {
		mode, caseBits, raw, ok := parseCSW1UUIDRaw(inner, rowCount)
		if !ok {
			return -1, colwire.ErrStreamDictCorrupt
		}
		st.uuidMode = mode
		st.uuidBits = caseBits
		st.uuidData = raw
		if st.op == opUUIDBinary {
			st.emit = csb2EmitUUIDBin
			return 20, nil
		}
		st.emit = csb2EmitUUIDText
		return 40, nil
	}

	// Direct zero-round-trip bypass 2: CSW1 IPv4 -> direct text via LUT.
	if hdrKind == storeio.StructuralIP && (st.op == opString || st.op == opJSON) {
		if raw, ok := parseCSW1IPv4Raw(inner, rowCount); ok {
			st.ipData = raw
			st.emit = csb2EmitIPv4Text
			return 19, nil // 4-byte length + "255.255.255.255"
		}
	}

	// Direct zero-round-trip bypass 3: CSW1 UTC timestamp (frac <= 6).
	if hdrKind == storeio.StructuralTimestamp &&
		(st.op == opTimestampBinary || st.op == opTimestampTZBinary || st.op == opTimestamp || st.op == opTimestampTZ) {
		base, scale, width, tsData, ok := parseCSW1TimestampUTC(inner, rowCount)
		if ok {
			st.tsBase = base
			st.tsScale = scale
			st.tsWidth = width
			st.tsData = tsData
			st.timestamp.second = math.MinInt64
			switch st.op {
			case opTimestampBinary, opTimestampTZBinary:
				st.emit = csb2EmitTimestampUTCBin
				return 12, nil
			case opTimestamp:
				st.emit = csb2EmitTimestampUTCText
				return 36, nil
			default:
				st.emit = csb2EmitTimestampTZUTCText
				return 40, nil
			}
		}
	}

	// General structural decode (still 0 allocs warm via DecodeStructuralColumnInto).
	if err := storeio.DecodeStructuralColumnInto(&w.structCol, inner); err != nil {
		return -1, colwire.ErrStreamDictCorrupt
	}
	if w.structCol.Kind() != hdrKind || w.structCol.Len() != rowCount {
		return -1, colwire.ErrStreamDictCorrupt
	}
	var err error
	st.strBytes, st.strRows, err = w.structCol.DecodeAllInto(st.strBytes[:0], st.strRows[:0], &w.structSc)
	if err != nil {
		return -1, colwire.ErrStreamDictCorrupt
	}
	switch st.op {
	case opString, opJSON, opNumeric:
		st.emit = csb2EmitBytesRaw
	case opJSONBBinary:
		st.emit = csb2EmitBytesJSONBBin
	default:
		st.emit = csb2EmitBytesFallback
	}
	return -1, nil
}

func parseCSW1UUIDRaw(inner []byte, rows int) (mode uint8, caseBits, raw []byte, ok bool) {
	if len(inner) < csb2StructHdrBytes+1 ||
		inner[0] != 'V' || inner[1] != 'S' || inner[2] != 1 ||
		storeio.StructuralKind(inner[3]) != storeio.StructuralUUID {
		return 0, nil, nil, false
	}
	if int(binary.LittleEndian.Uint32(inner[4:8])) != rows {
		return 0, nil, nil, false
	}
	body := inner[csb2StructHdrBytes:]
	mode = body[0]
	body = body[1:]
	if mode > 2 {
		return 0, nil, nil, false
	}
	if mode == 2 {
		bmBytes := (rows + 7) / 8
		if len(body) < bmBytes {
			return 0, nil, nil, false
		}
		caseBits = body[:bmBytes]
		body = body[bmBytes:]
	}
	if len(body) != rows*16 {
		return 0, nil, nil, false
	}
	return mode, caseBits, body, true
}

func parseCSW1IPv4Raw(inner []byte, rows int) ([]byte, bool) {
	if len(inner) < csb2StructHdrBytes+1 ||
		inner[0] != 'V' || inner[1] != 'S' || inner[2] != 1 ||
		storeio.StructuralKind(inner[3]) != storeio.StructuralIP {
		return nil, false
	}
	if int(binary.LittleEndian.Uint32(inner[4:8])) != rows {
		return nil, false
	}
	body := inner[csb2StructHdrBytes:]
	if body[0] != 4 {
		return nil, false
	}
	data := body[1:]
	if len(data) != rows*4 {
		return nil, false
	}
	return data, true
}

func parseCSW1TimestampUTC(inner []byte, rows int) (base, scale int64, width uint8, tsData []byte, ok bool) {
	if len(inner) < csb2StructHdrBytes+4 ||
		inner[0] != 'V' || inner[1] != 'S' || inner[2] != 1 ||
		storeio.StructuralKind(inner[3]) != storeio.StructuralTimestamp {
		return 0, 0, 0, nil, false
	}
	if int(binary.LittleEndian.Uint32(inner[4:8])) != rows {
		return 0, 0, 0, nil, false
	}
	body := inner[csb2StructHdrBytes:]
	sep, frac, sufLen, w := body[0], body[1], int(body[2]), body[3]
	if (sep != 'T' && sep != ' ') || frac > 6 || w > 64 {
		return 0, 0, 0, nil, false
	}
	body = body[4:]
	if len(body) < sufLen+16 {
		return 0, 0, 0, nil, false
	}
	// Fast path handles canonical UTC ('Z'/'z'); non-UTC offsets fall back cleanly.
	if sufLen != 1 || (body[0] != 'Z' && body[0] != 'z') {
		return 0, 0, 0, nil, false
	}
	body = body[sufLen:]
	base = int64(binary.LittleEndian.Uint64(body[0:8]))
	maxDelta := binary.LittleEndian.Uint64(body[8:16])
	data := body[16:]
	needBytes := 0
	if rows > 0 && w > 0 {
		needBytes = int((uint64(rows)*uint64(w) + 7) >> 3)
	}
	if len(data) != needBytes || base < 0 {
		return 0, 0, 0, nil, false
	}
	if w == 0 && maxDelta != 0 || w > 0 && bits.Len64(maxDelta) > int(w) {
		return 0, 0, 0, nil, false
	}
	switch {
	case frac == 0:
		scale = 1_000_000_000
	case frac <= 3:
		scale = 1_000_000
	default:
		scale = 1_000
	}
	if maxDelta > 0 && uint64(math.MaxInt64-base)/uint64(scale) < maxDelta {
		return 0, 0, 0, nil, false
	}
	// frac <= 6 means scale is always an exact multiple of 1000 ns (1e9, 1e6, 1e3).
	if base%1000 != 0 {
		return 0, 0, 0, nil, false
	}
	return base / 1000, scale / 1000, w, data, true
}

func csb2UnpackBitsAt(data []byte, idx int, width uint8) uint64 {
	if width == 0 {
		return 0
	}
	bitOff := uint64(idx) * uint64(width)
	byteOff := int(bitOff >> 3)
	shift := uint(bitOff & 7)
	var v uint64
	if byteOff+8 <= len(data) {
		v = binary.LittleEndian.Uint64(data[byteOff:]) >> shift
		if shift+uint(width) > 64 && byteOff+8 < len(data) {
			v |= uint64(data[byteOff+8]) << (64 - shift)
		}
	} else {
		for k := 0; byteOff+k < len(data) && k < 8; k++ {
			v |= uint64(data[byteOff+k]) << (uint(k) * 8)
		}
		v >>= shift
	}
	if width == 64 {
		return v
	}
	return v & ((uint64(1) << width) - 1)
}

func csb2IsNull(bm []uint64, row int) bool {
	wi := row >> 6
	if wi >= len(bm) {
		return false
	}
	return (bm[wi]>>(uint(row)&63))&1 != 0
}
