package pgwire

import (
	"encoding/binary"
	"github.com/thesyncim/vibedb/internal/fastconv"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/pginput"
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

const csb2HexLower = "000102030405060708090a0b0c0d0e0f" +
	"101112131415161718191a1b1c1d1e1f" +
	"202122232425262728292a2b2c2d2e2f" +
	"303132333435363738393a3b3c3d3e3f" +
	"404142434445464748494a4b4c4d4e4f" +
	"505152535455565758595a5b5c5d5e5f" +
	"606162636465666768696a6b6c6d6e6f" +
	"707172737475767778797a7b7c7d7e7f" +
	"808182838485868788898a8b8c8d8e8f" +
	"909192939495969798999a9b9c9d9e9f" +
	"a0a1a2a3a4a5a6a7a8a9aaabacadaeaf" +
	"b0b1b2b3b4b5b6b7b8b9babbbcbdbebf" +
	"c0c1c2c3c4c5c6c7c8c9cacbcccdcecf" +
	"d0d1d2d3d4d5d6d7d8d9dadbdcdddedf" +
	"e0e1e2e3e4e5e6e7e8e9eaebecedeeef" +
	"f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff"

var (
	csb2HexUpperPairs = func() [512]byte {
		var lut [512]byte
		const digits = "0123456789ABCDEF"
		for i := range 256 {
			lut[i*2] = digits[i>>4]
			lut[i*2+1] = digits[i&15]
		}
		return lut
	}()

	csb2IPv4Octets = func() [256][4]byte {
		var lut [256][4]byte
		for i := range 256 {
			switch {
			case i < 10:
				lut[i][0] = 1
				lut[i][1] = byte('0' + i)
			case i < 100:
				lut[i][0] = 2
				lut[i][1] = byte('0' + i/10)
				lut[i][2] = byte('0' + i%10)
			default:
				lut[i][0] = 3
				lut[i][1] = byte('0' + i/100)
				lut[i][2] = byte('0' + (i/10)%10)
				lut[i][3] = byte('0' + i%10)
			}
		}
		return lut
	}()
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
	csb2EmitIntNumericText
	csb2EmitIntNumericBin
	csb2EmitIntFallback

	csb2EmitFloat8Bin
	csb2EmitFloat8Text

	csb2EmitDecimalFORBin
	csb2EmitDecimalFORText
	csb2EmitDecimalStrBin
	csb2EmitDecimalStrText
	csb2EmitDecimalStrFallback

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
	ints     []uint64
	floats   []float64
	decVals  []int64
	decScale uint8
	dictIDs  []uint32
	strBytes []byte
	strRows  [][]byte

	// Pre-framed CSD1 dictionary cache (4-byte BE PG length [+ version byte] + value).
	dictGen    uint64
	dictCount  int
	dictOp     wireOp
	dictMaxLen int
	dictData   []byte
	dictOffs   []int

	// Direct zero-round-trip structural views (valid for current frame only).
	uuidMode uint8
	uuidBits []byte
	uuidData []byte // rows * 16 raw UUID bytes
	ipData   []byte // rows * 4 raw IPv4 bytes
	tsBase   int64
	tsScale  int64
	tsWidth  uint8
	tsData   []byte
	tsLastS  int64
	tsSecBuf [19]byte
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

	rowCount := w.view.RowCount
	dec.BeginDictSnapshots()
	rollback := func() {
		dec.RollbackDictSnapshots()
	}

	// Stage 1: prepare every column once per frame and compute a tight upper
	// bound on per-row output bytes when all columns are bounded.
	allBounded := true
	rowMaxBytes := 0
	for i := range width {
		format := int16(formatText)
		if len(formats) == 1 {
			format = formats[0]
		} else if i < len(formats) {
			format = formats[i]
		}
		st := &w.cols[i]
		st.op = wireOpFor(cols[i].typ.oid, format)
		if st.op == opUnknown {
			rollback()
			return dst, 0, newError(sqlstateInternalError, "unhandled result column type")
		}
		enc, payload := w.view.Column(i)

		switch enc {
		case colwire.StreamEncFORDelta:
			var ok bool
			st.ints, ok = colwire.FORDeltaDecodeU64Into(st.ints[:0], payload, rowCount)
			if !ok {
				rollback()
				return dst, 0, colwire.ErrStreamBatchCorrupt
			}
			switch st.op {
			case opInt8:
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
			case opNumeric:
				st.emit = csb2EmitIntNumericText
				rowMaxBytes += 24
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
				rollback()
				return dst, 0, colwire.ErrStreamBatchCorrupt
			}
			switch st.op {
			case opFloat8Binary:
				st.emit = csb2EmitFloat8Bin
				rowMaxBytes += 12
			case opFloat8:
				st.emit = csb2EmitFloat8Text
				rowMaxBytes += 28
			default:
				rollback()
				return dst, 0, cellTypeMismatch()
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
					rollback()
					return dst, 0, colwire.ErrStreamBatchCorrupt
				}
				switch st.op {
				case opNumericBinary:
					st.emit = csb2EmitDecimalStrBin
				case opNumeric:
					st.emit = csb2EmitDecimalStrText
				default:
					st.emit = csb2EmitDecimalStrFallback
				}
				allBounded = false
			}

		case colwire.StreamEncDict:
			var err error
			st.dictIDs, err = dec.DecodeDictColumnIDsInto(i, st.dictIDs[:0], payload)
			if err != nil || len(st.dictIDs) != rowCount {
				rollback()
				if err != nil {
					return dst, 0, err
				}
				return dst, 0, colwire.ErrStreamBatchCorrupt
			}
			if st.op == opString || st.op == opJSON || st.op == opNumeric || st.op == opJSONBBinary {
				if err := w.ensureDictFramed(st, dec, i, w.view.FrameSeq == 0); err != nil {
					rollback()
					return dst, 0, err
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
				rollback()
				return dst, 0, err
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
				rollback()
				return dst, 0, err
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
			rollback()
			return dst, 0, colwire.ErrStreamBatchCorrupt
		}
	}

	// Stage 2: emit all DataRow frames directly into dst (0 allocs warm).
	origLen := len(dst)
	if allBounded && rowMaxBytes <= maxDataRowBytes-4*width && rowCount <= math.MaxInt/(7+rowMaxBytes) {
		need := rowCount * (7 + rowMaxBytes)
		if cap(dst)-len(dst) < need {
			dst = slices.Grow(dst, need)
		}
		var err error
		if nulls == nil {
			dst, err = w.emitRowsBoundedNoNulls(dst, rowCount, width)
		} else {
			dst, err = w.emitRowsBoundedNulls(dst, rowCount, width, nulls)
		}
		if err != nil {
			rollback()
			return dst[:origLen], 0, err
		}
		dec.CommitFrame()
		return dst, rowCount, nil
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
				rollback()
				return dst[:origLen], 0, err
			}
		}
		if len(dst) > end {
			rollback()
			return dst[:origLen], 0, rowTooLarge()
		}
		binary.BigEndian.PutUint32(dst[start+1:], uint32(len(dst)-start-1))
	}

	dec.CommitFrame()
	return dst, rowCount, nil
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
				dst = appendCSB2IPv4TextBounded(dst, st.ipData[row*4:row*4+4])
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
				dst = appendCSB2TimestampTextBounded(dst, st, unixMicros, false)
			case csb2EmitTimestampTZUTCText:
				delta := csb2UnpackBitsAt(st.tsData, row, st.tsWidth)
				unixMicros := st.tsBase + int64(delta)*st.tsScale
				dst = appendCSB2TimestampTextBounded(dst, st, unixMicros, true)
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
	case csb2EmitIntNumericText:
		return appendIntField(dst, int64(st.ints[row])), nil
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
		return appendCSB2Float8TextField(dst, st.floats[row]), nil
	case csb2EmitDecimalFORBin:
		v := st.decVals[row]
		neg := v < 0
		u := uint64(v)
		if neg {
			u = -u
		}
		return appendNumericField(dst, neg, u, int(st.decScale)), nil
	case csb2EmitDecimalFORText:
		return appendCSB2DecimalFORText(dst, st.decVals[row], st.decScale), nil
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
		return appendCSB2IPv4Text(dst, st.ipData[row*4:row*4+4]), nil
	case csb2EmitTimestampUTCBin:
		delta := csb2UnpackBitsAt(st.tsData, row, st.tsWidth)
		unixMicros := st.tsBase + int64(delta)*st.tsScale
		return appendFixed8(dst, uint64(unixMicros-csb2PGEpochUnixMicros)), nil
	case csb2EmitTimestampUTCText:
		delta := csb2UnpackBitsAt(st.tsData, row, st.tsWidth)
		unixMicros := st.tsBase + int64(delta)*st.tsScale
		return appendCSB2TimestampTextCached(dst, st, unixMicros, false), nil
	case csb2EmitTimestampTZUTCText:
		delta := csb2UnpackBitsAt(st.tsData, row, st.tsWidth)
		unixMicros := st.tsBase + int64(delta)*st.tsScale
		return appendCSB2TimestampTextCached(dst, st, unixMicros, true), nil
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
	case csb2EmitDecimalStrBin:
		return appendCSB2DecimalField(dst, st.strRows[row], opNumericBinary, end)
	case csb2EmitDecimalStrText:
		return appendCSB2DecimalField(dst, st.strRows[row], opNumeric, end)
	case csb2EmitDecimalStrFallback:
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
			st.tsLastS = math.MinInt64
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

func appendCSB2UUIDText(dst []byte, st *csb2ColState, row int) []byte {
	at := len(dst)
	if cap(dst)-at < 40 {
		dst = slices.Grow(dst, 40)
	}
	return appendCSB2UUIDTextBounded(dst, st, row)
}

func appendCSB2UUIDTextBounded(dst []byte, st *csb2ColState, row int) []byte {
	off := row * 16
	src := st.uuidData[off : off+16]
	_ = src[15]
	upper := st.uuidMode == 1 || (st.uuidMode == 2 && (st.uuidBits[row>>3]>>(uint(row)&7))&1 != 0)
	at := len(dst)
	dst = dst[:at+40]
	out := dst[at : at+40]
	_ = out[39]
	binary.BigEndian.PutUint32(out[0:4], 36)
	out[12], out[17], out[22], out[27] = '-', '-', '-', '-'
	if upper {
		lut := &csb2HexUpperPairs
		for i, o := range [16]uint8{4, 6, 8, 10, 13, 15, 18, 20, 23, 25, 28, 30, 32, 34, 36, 38} {
			j := int(src[i]) * 2
			out[o], out[o+1] = lut[j], lut[j+1]
		}
		return dst
	}
	const lut = csb2HexLower
	j := int(src[0]) * 2
	out[4], out[5] = lut[j], lut[j+1]
	j = int(src[1]) * 2
	out[6], out[7] = lut[j], lut[j+1]
	j = int(src[2]) * 2
	out[8], out[9] = lut[j], lut[j+1]
	j = int(src[3]) * 2
	out[10], out[11] = lut[j], lut[j+1]
	j = int(src[4]) * 2
	out[13], out[14] = lut[j], lut[j+1]
	j = int(src[5]) * 2
	out[15], out[16] = lut[j], lut[j+1]
	j = int(src[6]) * 2
	out[18], out[19] = lut[j], lut[j+1]
	j = int(src[7]) * 2
	out[20], out[21] = lut[j], lut[j+1]
	j = int(src[8]) * 2
	out[23], out[24] = lut[j], lut[j+1]
	j = int(src[9]) * 2
	out[25], out[26] = lut[j], lut[j+1]
	j = int(src[10]) * 2
	out[28], out[29] = lut[j], lut[j+1]
	j = int(src[11]) * 2
	out[30], out[31] = lut[j], lut[j+1]
	j = int(src[12]) * 2
	out[32], out[33] = lut[j], lut[j+1]
	j = int(src[13]) * 2
	out[34], out[35] = lut[j], lut[j+1]
	j = int(src[14]) * 2
	out[36], out[37] = lut[j], lut[j+1]
	j = int(src[15]) * 2
	out[38], out[39] = lut[j], lut[j+1]
	return dst
}

func appendCSB2IPv4Text(dst, ip []byte) []byte {
	at := len(dst)
	if cap(dst)-at < 19 {
		dst = slices.Grow(dst, 19)
	}
	return appendCSB2IPv4TextBounded(dst, ip)
}

// appendCSB2IPv4TextBounded formats 4 octets branchlessly into caller-reserved dst
// (caller guarantees cap(dst)-len(dst) >= 19).
func appendCSB2IPv4TextBounded(dst, ip []byte) []byte {
	at := len(dst)
	dst = dst[:at+19]
	out := dst[at : at+19]
	_ = out[18]
	_ = ip[3]
	lut := &csb2IPv4Octets
	pos := 4

	e0 := lut[ip[0]]
	out[pos], out[pos+1], out[pos+2] = e0[1], e0[2], e0[3]
	pos += int(e0[0])
	out[pos] = '.'
	pos++

	e1 := lut[ip[1]]
	out[pos], out[pos+1], out[pos+2] = e1[1], e1[2], e1[3]
	pos += int(e1[0])
	out[pos] = '.'
	pos++

	e2 := lut[ip[2]]
	out[pos], out[pos+1], out[pos+2] = e2[1], e2[2], e2[3]
	pos += int(e2[0])
	out[pos] = '.'
	pos++

	e3 := lut[ip[3]]
	out[pos], out[pos+1], out[pos+2] = e3[1], e3[2], e3[3]
	pos += int(e3[0])

	binary.BigEndian.PutUint32(out[0:4], uint32(pos-4))
	return dst[:at+pos]
}

func appendCSB2Float8TextBounded(dst []byte, v float64) []byte {
	abs := math.Abs(v)
	if abs >= 0.1 && abs < 1e6 {
		t := int64(math.Round(v * 10))
		if float64(t)/10 == v {
			at := len(dst)
			dst = dst[:at+28]
			out := dst[at : at+28]
			_ = out[27]
			p := 4
			if t < 0 {
				out[p] = '-'
				p++
				t = -t
			}
			u := uint64(t)
			q := u / 10
			rem := byte('0' + (u - q*10))
			var tmp [12]byte
			tp := len(tmp)
			if q == 0 {
				tp--
				tmp[tp] = '0'
			} else {
				for q >= 100 {
					q2 := q / 100
					r := (q - q2*100) * 2
					tp -= 2
					tmp[tp], tmp[tp+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
					q = q2
				}
				if q >= 10 {
					r := q * 2
					tp -= 2
					tmp[tp], tmp[tp+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
				} else {
					tp--
					tmp[tp] = byte('0' + q)
				}
			}
			p += copy(out[p:], tmp[tp:])
			if rem != '0' {
				out[p] = '.'
				out[p+1] = rem
				p += 2
			}
			out[0], out[1], out[2], out[3] = 0, 0, 0, byte(p-4)
			return dst[:at+p]
		}
	}
	return appendCSB2Float8TextField(dst, v)
}

func appendCSB2DecimalFORTextBounded(dst []byte, mant int64, scale uint8) []byte {
	neg := mant < 0
	u := uint64(mant)
	if neg {
		u = 0 - u
	}
	if scale == 2 && u < 1_000_000_000 {
		at := len(dst)
		dst = dst[:at+24]
		out := dst[at : at+24]
		_ = out[23]
		p := 4
		if neg {
			out[p] = '-'
			p++
		}
		whole := u / 100
		frac := (u - whole*100) * 2
		if whole == 0 {
			out[p], out[p+1], out[p+2], out[p+3] = '0', '.', fastconv.DigitPairs[frac], fastconv.DigitPairs[frac+1]
			p += 4
		} else {
			var tmp [12]byte
			tp := len(tmp)
			for whole >= 100 {
				q := whole / 100
				r := (whole - q*100) * 2
				tp -= 2
				tmp[tp], tmp[tp+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
				whole = q
			}
			if whole >= 10 {
				r := whole * 2
				tp -= 2
				tmp[tp], tmp[tp+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
			} else {
				tp--
				tmp[tp] = byte('0' + whole)
			}
			p += copy(out[p:], tmp[tp:])
			out[p], out[p+1], out[p+2] = '.', fastconv.DigitPairs[frac], fastconv.DigitPairs[frac+1]
			p += 3
		}
		out[0], out[1], out[2], out[3] = 0, 0, 0, byte(p-4)
		return dst[:at+p]
	}
	return appendCSB2DecimalFORText(dst, mant, scale)
}

func appendCSB2Float8TextField(dst []byte, v float64) []byte {
	abs := math.Abs(v)
	// Fast path for exact 1-decimal floats in [0.1, 1e6). Every distinct tenth
	// in this range maps to a unique IEEE-754 float64, so float64(t)/10 == v
	// guarantees byte-for-byte parity with strconv.AppendFloat(dst, v, 'f', -1, 64).
	if abs >= 0.1 && abs < 1e6 {
		t := int64(math.Round(v * 10))
		if float64(t)/10 == v {
			at := len(dst)
			dst = append(dst, 0, 0, 0, 0)
			if t < 0 {
				dst = append(dst, '-')
				t = -t
			}
			u := uint64(t)
			q := u / 10
			rem := byte('0' + (u - q*10))
			var tmp [12]byte
			p := len(tmp)
			if q == 0 {
				p--
				tmp[p] = '0'
			} else {
				for q >= 100 {
					q2 := q / 100
					r := (q - q2*100) * 2
					p -= 2
					tmp[p], tmp[p+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
					q = q2
				}
				if q >= 10 {
					r := q * 2
					p -= 2
					tmp[p], tmp[p+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
				} else {
					p--
					tmp[p] = byte('0' + q)
				}
			}
			dst = append(dst, tmp[p:]...)
			if rem != '0' {
				dst = append(dst, '.', rem)
			}
			dst[at+3] = byte(len(dst) - at - 4)
			return dst
		}
	}
	at := len(dst)
	dst = pginput.AppendFloat8(append(dst, 0, 0, 0, 0), v)
	dst[at+3] = byte(len(dst) - at - 4)
	return dst
}

func appendCSB2DecimalFORText(dst []byte, mant int64, scale uint8) []byte {
	neg := mant < 0
	u := uint64(mant)
	if neg {
		u = 0 - u
	}
	// Ultra-fast path for currency/cents (scale == 2, < 10^9).
	if scale == 2 && u < 1_000_000_000 {
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		if neg {
			dst = append(dst, '-')
		}
		whole := u / 100
		frac := (u - whole*100) * 2
		if whole == 0 {
			dst = append(dst, '0', '.', fastconv.DigitPairs[frac], fastconv.DigitPairs[frac+1])
		} else {
			var tmp [12]byte
			p := len(tmp)
			for whole >= 100 {
				q := whole / 100
				r := (whole - q*100) * 2
				p -= 2
				tmp[p], tmp[p+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
				whole = q
			}
			if whole >= 10 {
				r := whole * 2
				p -= 2
				tmp[p], tmp[p+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
			} else {
				p--
				tmp[p] = byte('0' + whole)
			}
			dst = append(dst, tmp[p:]...)
			dst = append(dst, '.', fastconv.DigitPairs[frac], fastconv.DigitPairs[frac+1])
		}
		dst[at+3] = byte(len(dst) - at - 4)
		return dst
	}
	var buf [32]byte
	pos := len(buf)
	if u == 0 {
		pos--
		buf[pos] = '0'
	} else {
		for u >= 100 {
			q := u / 100
			r := (u - q*100) * 2
			pos -= 2
			buf[pos], buf[pos+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
			u = q
		}
		if u >= 10 {
			r := u * 2
			pos -= 2
			buf[pos], buf[pos+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
		} else {
			pos--
			buf[pos] = byte('0' + u)
		}
	}
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	if scale > 0 {
		s := int(scale)
		for len(buf)-pos <= s {
			pos--
			buf[pos] = '0'
		}
		split := len(buf) - s
		if neg {
			dst = append(dst, '-')
		}
		dst = append(dst, buf[pos:split]...)
		dst = append(dst, '.')
		dst = append(dst, buf[split:]...)
	} else {
		if neg {
			dst = append(dst, '-')
		}
		dst = append(dst, buf[pos:]...)
	}
	binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
	return dst
}

func appendCSB2BytesField(dst, raw []byte, op wireOp, end int) ([]byte, error) {
	switch op {
	case opString, opJSON, opNumeric:
		if len(dst)+4+len(raw) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, raw), nil
	case opJSONBBinary:
		if len(dst)+5+len(raw) > end {
			return dst, rowTooLarge()
		}
		return append(append(appendUint32(dst, uint32(1+len(raw))), 1), raw...), nil
	case opNumericBinary:
		return appendCSB2DecimalField(dst, raw, op, end)
	default:
		return appendParsedField(dst, raw, op, end)
	}
}

func appendCSB2DecimalField(dst, raw []byte, op wireOp, end int) ([]byte, error) {
	switch op {
	case opNumeric:
		if hasExponent(raw) {
			at := len(dst)
			dst = append(dst, 0, 0, 0, 0)
			dst = appendCSB2PositionalNumeric(dst, raw)
			n := len(dst) - at - 4
			if len(dst) > end {
				return dst[:at], rowTooLarge()
			}
			binary.BigEndian.PutUint32(dst[at:], uint32(n))
			return dst, nil
		}
		if len(dst)+4+len(raw) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, raw), nil
	case opString, opJSON:
		if len(dst)+4+len(raw) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, raw), nil
	case opNumericBinary:
		if neg, digits, scale, ok := parsePlainDecimalBytes(raw); ok {
			return appendNumericField(dst, neg, digits, scale), nil
		}
		spec, err := parsePGNumericSpec(raw)
		if err != nil {
			return dst, cellNotBinary()
		}
		if len(dst)+4+spec.wireLen > end {
			return dst, rowTooLarge()
		}
		return appendPGNumericBinarySpec(appendUint32(dst, uint32(spec.wireLen)), spec), nil
	default:
		return appendParsedField(dst, raw, op, end)
	}
}

func appendCSB2PositionalNumeric(dst, raw []byte) []byte {
	e := -1
	for i, c := range raw {
		if c == 'e' || c == 'E' {
			e = i
			break
		}
	}
	if e < 0 {
		return append(dst, raw...)
	}
	mant, exp := raw[:e], raw[e+1:]
	negExp := false
	if len(exp) > 0 && (exp[0] == '+' || exp[0] == '-') {
		negExp = exp[0] == '-'
		exp = exp[1:]
	}
	if len(exp) == 0 || len(exp) > 9 {
		return append(dst, raw...)
	}
	shift := 0
	for _, c := range exp {
		if c < '0' || c > '9' {
			return append(dst, raw...)
		}
		shift = shift*10 + int(c-'0')
	}
	if negExp {
		shift = -shift
	}
	neg := false
	if len(mant) > 0 && mant[0] == '-' {
		neg = true
		mant = mant[1:]
	}
	intPart, fracPart := mant, mant[:0]
	for i, c := range mant {
		if c == '.' {
			intPart, fracPart = mant[:i], mant[i+1:]
			break
		}
	}
	if len(intPart) == 0 {
		return append(dst, raw...)
	}
	for _, c := range intPart {
		if c < '0' || c > '9' {
			return append(dst, raw...)
		}
	}
	for _, c := range fracPart {
		if c < '0' || c > '9' {
			return append(dst, raw...)
		}
	}
	nd := len(intPart) + len(fracPart)
	point := len(intPart) + shift
	digit := func(i int) byte {
		if i < len(intPart) {
			return intPart[i]
		}
		return fracPart[i-len(intPart)]
	}
	allZero := true
	for i := range nd {
		if digit(i) != '0' {
			allZero = false
			break
		}
	}
	if allZero {
		return append(dst, '0')
	}
	if neg {
		dst = append(dst, '-')
	}
	if point <= 0 {
		dst = append(dst, '0', '.')
		for range -point {
			dst = append(dst, '0')
		}
		for i := range nd {
			dst = append(dst, digit(i))
		}
		return dst
	}
	start := 0
	for start < nd-1 && start < point-1 && digit(start) == '0' {
		start++
	}
	if point >= nd {
		for i := start; i < nd; i++ {
			dst = append(dst, digit(i))
		}
		for range point - nd {
			dst = append(dst, '0')
		}
		return dst
	}
	for i := start; i < point; i++ {
		dst = append(dst, digit(i))
	}
	dst = append(dst, '.')
	for i := point; i < nd; i++ {
		dst = append(dst, digit(i))
	}
	return dst
}

func parsePlainDecimalBytes(number []byte) (neg bool, digits uint64, scale int, ok bool) {
	if len(number) == 0 {
		return false, 0, 0, false
	}
	i := 0
	if number[0] == '-' {
		neg = true
		i = 1
	} else if number[0] == '+' {
		i = 1
	}
	if i >= len(number) {
		return false, 0, 0, false
	}
	seenDot := false
	seenDigit := false
	digitCount := 0
	for ; i < len(number); i++ {
		c := number[i]
		if c == '.' {
			if seenDot {
				return false, 0, 0, false
			}
			seenDot = true
			continue
		}
		if c < '0' || c > '9' {
			return false, 0, 0, false
		}
		seenDigit = true
		if digits != 0 || c != '0' {
			digitCount++
			if digitCount > 16 {
				return false, 0, 0, false
			}
			digits = digits*10 + uint64(c-'0')
		}
		if seenDot {
			scale++
		}
	}
	if !seenDigit {
		return false, 0, 0, false
	}
	if digits == 0 {
		return false, 0, scale, true
	}
	return neg, digits, scale, true
}

func appendCSB2TimestampTextCached(dst []byte, st *csb2ColState, unixMicros int64, withTZ bool) []byte {
	at := len(dst)
	if cap(dst)-at < 40 {
		dst = slices.Grow(dst, 40)
	}
	return appendCSB2TimestampTextBounded(dst, st, unixMicros, withTZ)
}

func appendCSB2TimestampTextBounded(dst []byte, st *csb2ColState, unixMicros int64, withTZ bool) []byte {
	sec := unixMicros / 1_000_000
	micros := int(unixMicros - sec*1_000_000)
	if micros < 0 {
		micros += 1_000_000
		sec--
	}
	at := len(dst)
	dst = dst[:at+23]
	dst[at], dst[at+1], dst[at+2] = 0, 0, 0
	if sec == st.tsLastS {
		out := dst[at+4 : at+23]
		buf := &st.tsSecBuf
		binary.LittleEndian.PutUint64(out[0:8], binary.LittleEndian.Uint64(buf[0:8]))
		binary.LittleEndian.PutUint64(out[8:16], binary.LittleEndian.Uint64(buf[8:16]))
		binary.LittleEndian.PutUint32(out[15:19], binary.LittleEndian.Uint32(buf[15:19]))
	} else {
		days := sec / 86_400
		secOfDay := int(sec - days*86_400)
		if secOfDay < 0 {
			secOfDay += 86_400
			days--
		}
		y, m, d := civilFromDays(days)
		if y >= 0 && y <= 9999 {
			hi := (y / 100) * 2
			lo := (y % 100) * 2
			mm := m * 2
			dd := d * 2
			hh := (secOfDay / 3600) * 2
			mi := ((secOfDay % 3600) / 60) * 2
			se := (secOfDay % 60) * 2
			st.tsSecBuf = [19]byte{
				fastconv.DigitPairs[hi], fastconv.DigitPairs[hi+1],
				fastconv.DigitPairs[lo], fastconv.DigitPairs[lo+1],
				'-',
				fastconv.DigitPairs[mm], fastconv.DigitPairs[mm+1],
				'-',
				fastconv.DigitPairs[dd], fastconv.DigitPairs[dd+1],
				' ',
				fastconv.DigitPairs[hh], fastconv.DigitPairs[hh+1],
				':',
				fastconv.DigitPairs[mi], fastconv.DigitPairs[mi+1],
				':',
				fastconv.DigitPairs[se], fastconv.DigitPairs[se+1],
			}
			st.tsLastS = sec
			copy(dst[at+4:at+23], st.tsSecBuf[:])
		} else {
			dst = dst[:at+4]
			dst = append(appendISODate(dst, y, m, d), ' ')
			h := (secOfDay / 3600) * 2
			mi := ((secOfDay % 3600) / 60) * 2
			se := (secOfDay % 60) * 2
			dst = append(dst,
				fastconv.DigitPairs[h], fastconv.DigitPairs[h+1], ':',
				fastconv.DigitPairs[mi], fastconv.DigitPairs[mi+1], ':',
				fastconv.DigitPairs[se], fastconv.DigitPairs[se+1],
			)
		}
	}
	if micros > 0 {
		pos := len(dst)
		if micros%1000 == 0 {
			ms := micros / 1000
			d0 := ms / 100
			d12 := (ms - d0*100) * 2
			dst = dst[:pos+4]
			dst[pos] = '.'
			dst[pos+1] = byte('0' + d0)
			dst[pos+2], dst[pos+3] = fastconv.DigitPairs[d12], fastconv.DigitPairs[d12+1]
			end := pos + 4
			if dst[end-1] == '0' {
				end--
				if dst[end-1] == '0' {
					end--
				}
			}
			dst = dst[:end]
		} else {
			d01 := (micros / 10000) * 2
			d23 := ((micros / 100) % 100) * 2
			d45 := (micros % 100) * 2
			dst = dst[:pos+7]
			dst[pos] = '.'
			dst[pos+1], dst[pos+2] = fastconv.DigitPairs[d01], fastconv.DigitPairs[d01+1]
			dst[pos+3], dst[pos+4] = fastconv.DigitPairs[d23], fastconv.DigitPairs[d23+1]
			dst[pos+5], dst[pos+6] = fastconv.DigitPairs[d45], fastconv.DigitPairs[d45+1]
			end := pos + 7
			for end > pos+1 && dst[end-1] == '0' {
				end--
			}
			dst = dst[:end]
		}
	}
	if withTZ {
		pos := len(dst)
		dst = dst[:pos+3]
		dst[pos], dst[pos+1], dst[pos+2] = '+', '0', '0'
	}
	dst[at+3] = byte(len(dst) - at - 4)
	return dst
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

// CSBA wraps a standard CSB2 frame with column types and optional per-column
// NULL bitmaps so adaptive shard->gateway streams can mix zero-transcode CWPT
// frames and compact CSB2 frames on the same wire stream. Layout (LE):
//
//	magic("CSBA", 4B) | version(u8=1) | flags(u8) | cols(u16) |
//	rows(u32) | body_len(u32) | crc32c(u32)
//	body = colTypes[cols] | [nullColMask[(cols+7)/8] | nullRows...] | csb2Frame
const (
	csbaMagic0    = 'C'
	csbaMagic1    = 'S'
	csbaMagic2    = 'B'
	csbaMagic3    = 'A'
	csbaVersion   = 1
	csbaHdrLen    = 20
	csbaFlagNulls = 0x01
)

// IsCSBA reports whether src starts with a CSBA adaptive frame magic.
func IsCSBA(src []byte) bool {
	return len(src) >= 4 &&
		src[0] == csbaMagic0 && src[1] == csbaMagic1 &&
		src[2] == csbaMagic2 && src[3] == csbaMagic3
}

// ParseCSBAFrame strictly validates a CSBA frame header, CRC32C checksum,
// column types, optional NULL bitmaps, and inner CSB2 boundary.
func ParseCSBAFrame(src []byte, maxCols, maxRows int) (colTypes []byte, nullColMask []byte, nullRows []byte, csb2Frame []byte, rest []byte, err error) {
	if len(src) < csbaHdrLen || !IsCSBA(src) || src[4] != csbaVersion {
		return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
	}
	flags := src[5]
	if flags&^csbaFlagNulls != 0 {
		return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
	}
	ncols := int(binary.LittleEndian.Uint16(src[6:8]))
	nrows := binary.LittleEndian.Uint32(src[8:12])
	bodyLen := binary.LittleEndian.Uint32(src[12:16])
	wantSum := binary.LittleEndian.Uint32(src[16:20])
	if ncols <= 0 || (maxCols > 0 && ncols > maxCols) ||
		(maxRows > 0 && uint64(nrows) > uint64(maxRows)) ||
		uint64(bodyLen) > uint64(len(src)-csbaHdrLen) {
		return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
	}
	body := src[csbaHdrLen : csbaHdrLen+int(bodyLen) : csbaHdrLen+int(bodyLen)]
	if storeio.PageChecksum(body) != wantSum {
		return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
	}
	if len(body) < ncols {
		return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
	}
	colTypes = body[:ncols]
	for _, ct := range colTypes {
		if colwire.StreamColType(ct) > colwire.StreamColStructural {
			return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
		}
	}
	pos := ncols
	if flags&csbaFlagNulls != 0 {
		colMaskBytes := (ncols + 7) / 8
		if uint64(colMaskBytes) > uint64(len(body)-pos) {
			return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
		}
		nullColMask = body[pos : pos+colMaskBytes]
		pos += colMaskBytes
		if tail := uint(ncols & 7); tail != 0 && nullColMask[colMaskBytes-1]>>tail != 0 {
			return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
		}
		nullCols := 0
		for _, b := range nullColMask {
			nullCols += bits.OnesCount8(b)
		}
		rowMaskBytes := (int(nrows) + 7) / 8
		totalNullBytes := uint64(nullCols) * uint64(rowMaskBytes)
		if totalNullBytes > uint64(len(body)-pos) {
			return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
		}
		nullRows = body[pos : pos+int(totalNullBytes)]
		pos += int(totalNullBytes)
	}
	csb2Frame = body[pos:len(body):len(body)]
	if len(csb2Frame) < 20 || string(csb2Frame[:4]) != "CSB2" {
		return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
	}
	return colTypes, nullColMask, nullRows, csb2Frame, src[csbaHdrLen+int(bodyLen):], nil
}

type csbaStreamState struct {
	writer   CSB2DataRowWriter
	dec      *colwire.StreamBatchDecoder
	spec     []colwire.StreamColSpec
	nullBits [][]uint64
	nullPool []uint64
	rendered []byte
	rows     int
}

func (s *csbaStreamState) release() {
	s.rendered = s.rendered[:0]
	s.rows = 0
}

func (s *csbaStreamState) ensureDecoder(colTypes []byte) {
	same := s.dec != nil && len(s.spec) == len(colTypes)
	if same {
		for i, ct := range colTypes {
			if s.spec[i].Type != colwire.StreamColType(ct) {
				same = false
				break
			}
		}
	}
	if same {
		s.dec.Reset()
		return
	}
	if cap(s.spec) < len(colTypes) {
		s.spec = make([]colwire.StreamColSpec, len(colTypes))
	} else {
		s.spec = s.spec[:len(colTypes)]
	}
	for i, ct := range colTypes {
		s.spec[i] = colwire.StreamColSpec{
			Type:           colwire.StreamColType(ct),
			MaxDictEntries: 65536,
		}
	}
	s.dec = colwire.NewStreamBatchDecoder(s.spec)
}

func (s *csbaStreamState) begin(src []byte, cols []column, formats []int16) (rest []byte, rows int, err error) {
	colTypes, nullColMask, nullRows, csb2Frame, rest, err := ParseCSBAFrame(src, maxResultColumns, 1<<24)
	if err != nil {
		return nil, 0, err
	}
	ncols := len(cols)
	if len(colTypes) != ncols {
		return nil, 0, rowWidthMismatch()
	}
	nrows := int(binary.LittleEndian.Uint32(src[8:12]))
	if nrows == 0 {
		s.rendered = s.rendered[:0]
		s.rows = 0
		return rest, 0, nil
	}
	s.ensureDecoder(colTypes)
	var nulls [][]uint64
	if nullColMask != nil {
		if cap(s.nullBits) < ncols {
			s.nullBits = make([][]uint64, ncols)
		} else {
			s.nullBits = s.nullBits[:ncols]
		}
		words := (nrows + 63) / 64
		rowMaskBytes := (nrows + 7) / 8
		nullCols := 0
		for _, b := range nullColMask {
			nullCols += bits.OnesCount8(b)
		}
		needWords := nullCols * words
		if cap(s.nullPool) < needWords {
			s.nullPool = make([]uint64, needWords)
		} else {
			s.nullPool = s.nullPool[:needWords]
		}
		off := 0
		poolOff := 0
		for c := range ncols {
			if (nullColMask[c>>3]>>(c&7))&1 == 0 {
				s.nullBits[c] = nil
				continue
			}
			bm := s.nullPool[poolOff : poolOff+words]
			poolOff += words
			srcBM := nullRows[off : off+rowMaskBytes]
			off += rowMaskBytes
			for w := range words {
				var v uint64
				bo := w * 8
				if bo+8 <= len(srcBM) {
					v = binary.LittleEndian.Uint64(srcBM[bo:])
				} else {
					for k := bo; k < len(srcBM); k++ {
						v |= uint64(srcBM[k]) << uint((k-bo)*8)
					}
				}
				bm[w] = v
			}
			s.nullBits[c] = bm
		}
		nulls = s.nullBits
	}
	out, n, err := s.writer.AppendCSB2Batch(s.rendered[:0], s.dec, csb2Frame, cols, formats, nulls)
	if err != nil {
		return nil, 0, err
	}
	s.rendered = out
	s.rows = n
	return rest, n, nil
}

func (s *csbaStreamState) appendRange(dst []byte, from, to, limit int, largest *int) ([]byte, int, error) {
	if from >= to || from >= s.rows {
		return dst, to, nil
	}
	// Fast path: whole rendered frame fits inside dst limit in one blit.
	if from == 0 && to == s.rows && len(dst)+len(s.rendered) <= limit {
		dst = append(dst, s.rendered...)
		return dst, to, nil
	}
	off := 0
	row := 0
	for off+5 <= len(s.rendered) && row < to {
		msgLen := int(binary.BigEndian.Uint32(s.rendered[off+1:off+5])) + 1
		if off+msgLen > len(s.rendered) {
			return dst, row, colwire.ErrStreamBatchCorrupt
		}
		if row >= from {
			if len(dst)+msgLen > limit && len(dst) != 0 {
				return dst, row, nil
			}
			dst = append(dst, s.rendered[off:off+msgLen]...)
			*largest = max(*largest, msgLen)
		}
		off += msgLen
		row++
	}
	return dst, row, nil
}
