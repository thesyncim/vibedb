package pgwire

import (
	"encoding/binary"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// cwptColPlan holds per-column decoded scratch reused across CWPT frames so
// warm CWPTDataRowWriter calls perform zero heap allocations.
type cwptColPlan struct {
	op       wireOp
	raw      *storeio.RawStreamView
	st       *storeio.StructuralColumn
	maskMode storeio.RawColMaskMode
	mask     []byte
	ints     []int64
	entries  [][]byte
	dictText [][]byte
	dictNull []bool
	dictBuf  []byte
	denseIdx int
	lastRow  int
	lastRank int
}

func (p *cwptColPlan) reset() {
	p.raw = nil
	p.st = nil
	p.maskMode = storeio.RawColAllPresent
	p.mask = nil
	p.denseIdx = 0
	p.lastRow = -1
	p.lastRank = 0
}

// CWPTDataRowWriter streams validated CWPT passthrough wire frames (single-shape,
// masked union, and multi-shape) directly into PostgreSQL v3 DataRow frames in
// text, binary, or mixed per-column formats with zero intermediate JSON/cell
// materialization and zero heap allocations warm.
type CWPTDataRowWriter struct {
	// MaxRows and MaxBytes bound decoded CWPT frames when positive.
	MaxRows  int
	MaxBytes int

	dec      colwire.PassthroughDecoder
	plans    []cwptColPlan
	multi    [][]cwptColPlan
	oids     []int32
	tmpBytes []byte
}

// Release drops borrowed references into the last CWPT buffer while preserving
// slice capacities for reuse.
func (w *CWPTDataRowWriter) Release() {
	for i := range w.plans {
		w.plans[i].reset()
		clear(w.plans[i].entries[:cap(w.plans[i].entries)])
		w.plans[i].entries = w.plans[i].entries[:0]
		clear(w.plans[i].dictText[:cap(w.plans[i].dictText)])
		w.plans[i].dictText = w.plans[i].dictText[:0]
	}
	for s := range w.multi {
		for i := range w.multi[s] {
			w.multi[s][i].reset()
			clear(w.multi[s][i].entries[:cap(w.multi[s][i].entries)])
			w.multi[s][i].entries = w.multi[s][i].entries[:0]
			clear(w.multi[s][i].dictText[:cap(w.multi[s][i].dictText)])
			w.multi[s][i].dictText = w.multi[s][i].dictText[:0]
		}
	}
	w.dec.Release()
}

// AppendCWPT decodes every consecutive CWPT frame in cwptBytes (failing closed
// on truncation or corrupt CRC32C) and appends PostgreSQL v3 DataRow messages
// directly to dst. oids holds one PostgreSQL type OID per column; formats holds
// PostgreSQL per-column format codes (empty for all-text, len 1 for uniform, or
// len(oids) for per-column).
func (w *CWPTDataRowWriter) AppendCWPT(dst, cwptBytes []byte, oids []int32, formats []int16) ([]byte, error) {
	w.dec.MaxRows = w.MaxRows
	w.dec.MaxBytes = w.MaxBytes
	rem := cwptBytes
	for len(rem) > 0 {
		var err error
		rem, err = w.dec.Decode(rem)
		if err != nil {
			w.Release()
			return dst, err
		}
		dst, err = w.AppendFrame(dst, &w.dec, oids, formats, nil)
		if err != nil {
			w.Release()
			return dst, err
		}
	}
	w.Release()
	return dst, nil
}

// AppendCWPTFrame decodes a single CWPT frame at the front of cwptBytes and
// appends matching rows (or all rows if keep is nil) as PostgreSQL v3 DataRow
// messages to dst, returning the remaining bytes after the frame.
func (w *CWPTDataRowWriter) AppendCWPTFrame(dst, cwptBytes []byte, oids []int32, formats []int16, keep []uint32) ([]byte, []byte, error) {
	w.dec.MaxRows = w.MaxRows
	w.dec.MaxBytes = w.MaxBytes
	rem, err := w.dec.Decode(cwptBytes)
	if err != nil {
		w.Release()
		return dst, nil, err
	}
	dst, err = w.AppendFrame(dst, &w.dec, oids, formats, keep)
	if err != nil {
		w.Release()
		return dst, nil, err
	}
	return dst, rem, nil
}

// AppendFrame writes PostgreSQL v3 DataRow messages for dec directly into dst.
// When keep is non-nil, only the ascending leaf row indices in keep are emitted
// (skipping non-matching rows before any DataRow bytes are written).
func (w *CWPTDataRowWriter) AppendFrame(
	dst []byte,
	dec *colwire.PassthroughDecoder,
	oids []int32,
	formats []int16,
	keep []uint32,
) ([]byte, error) {
	ncols := dec.Columns()
	if len(oids) != ncols || ncols > maxResultColumns {
		return dst, rowWidthMismatch()
	}
	rows := dec.Rows()
	if rows == 0 {
		return dst, nil
	}
	if dec.IsMultiShape() {
		return w.appendMultiShape(dst, dec, oids, formats, keep)
	}
	if err := w.preparePlans(&w.plans, -1, dec, oids, formats); err != nil {
		return dst, err
	}
	if keep != nil {
		for _, r := range keep {
			row := int(r)
			if row < 0 || row >= rows {
				return dst, newError(sqlstateInternalError, "cwpt row index out of range")
			}
			var err error
			if dst, err = w.emitRow(dst, w.plans, row, true); err != nil {
				return dst, err
			}
		}
		return dst, nil
	}
	for row := range rows {
		var err error
		if dst, err = w.emitRow(dst, w.plans, row, false); err != nil {
			return dst, err
		}
	}
	return dst, nil
}

func (w *CWPTDataRowWriter) appendMultiShape(
	dst []byte,
	dec *colwire.PassthroughDecoder,
	oids []int32,
	formats []int16,
	keep []uint32,
) ([]byte, error) {
	sc := dec.ShapeCount()
	if cap(w.multi) < sc {
		w.multi = make([][]cwptColPlan, sc)
	} else {
		w.multi = w.multi[:sc]
	}
	for s := range sc {
		if err := w.preparePlans(&w.multi[s], s, dec, oids, formats); err != nil {
			return dst, err
		}
	}
	// Track each shape's current row ordinal directly as we walk in key order.
	var shapeNextBuf [64]int
	var shapeNext []int
	if sc <= len(shapeNextBuf) {
		shapeNext = shapeNextBuf[:sc]
	} else {
		shapeNext = make([]int, sc)
	}
	if keep != nil {
		rows := dec.Rows()
		pos := 0
		for row := range rows {
			s := dec.RowShape(row)
			sr := shapeNext[s]
			shapeNext[s] = sr + 1
			if pos >= len(keep) {
				break
			}
			if int(keep[pos]) != row {
				continue
			}
			pos++
			var err error
			if dst, err = w.emitRow(dst, w.multi[s], sr, true); err != nil {
				return dst, err
			}
		}
		if pos != len(keep) {
			return dst, newError(sqlstateInternalError, "cwpt row index out of range")
		}
		return dst, nil
	}
	rows := dec.Rows()
	for row := range rows {
		s := dec.RowShape(row)
		sr := shapeNext[s]
		shapeNext[s] = sr + 1
		var err error
		if dst, err = w.emitRow(dst, w.multi[s], sr, false); err != nil {
			return dst, err
		}
	}
	return dst, nil
}

func (w *CWPTDataRowWriter) preparePlans(
	plansPtr *[]cwptColPlan,
	shape int,
	dec *colwire.PassthroughDecoder,
	oids []int32,
	formats []int16,
) error {
	ncols := len(oids)
	plans := slices.Grow((*plansPtr)[:0], ncols)[:ncols]
	*plansPtr = plans
	for c := range ncols {
		p := &plans[c]
		p.reset()
		oid, fmtCode := oids[c], formatFor(formats, c)&1
		if uint32(oid) < uint32(len(wireOps[0])) {
			p.op = wireOps[fmtCode][oid]
		} else {
			p.op = opUnknown
		}
		if p.op == opUnknown {
			return newError(sqlstateInternalError, "unhandled CWPT result column type")
		}
		var raw *storeio.RawStreamView
		var mode storeio.RawColMaskMode
		var mask []byte
		if shape >= 0 {
			raw, mode, mask = dec.ShapeColumn(shape, c)
		} else {
			raw = dec.Column(c)
			mode = dec.ColumnMaskMode(c)
			mask = dec.ColumnPresentMask(c)
		}
		p.raw = raw
		p.maskMode = mode
		p.mask = mask
		if mode == storeio.RawColAbsent {
			continue
		}
		switch raw.Kind() {
		case storeio.RawStreamFOR, storeio.RawStreamDelta, storeio.RawStreamDeltaPack,
			storeio.RawStreamPrefixInt, storeio.RawStreamRankAffine:
			ints, err := raw.DecodeInts(p.ints)
			if err != nil {
				return colwire.ErrCorrupt
			}
			p.ints = ints
		case storeio.RawStreamDictionary:
			entries, err := raw.DecodeDictionaryEntries(p.entries)
			if err != nil {
				return colwire.ErrCorrupt
			}
			codes, err := raw.DecodeDictionaryCodes(p.ints)
			if err != nil {
				return colwire.ErrCorrupt
			}
			p.entries = entries
			p.ints = codes
			if err := p.prepareDict(entries); err != nil {
				return err
			}
		case storeio.RawStreamStructural:
			p.st = raw.Structural()
			if p.st == nil {
				return colwire.ErrCorrupt
			}
		default:
			return colwire.ErrCorrupt
		}
	}
	return nil
}

func (p *cwptColPlan) prepareDict(entries [][]byte) error {
	n := len(entries)
	p.dictNull = slices.Grow(p.dictNull[:0], n)[:n]
	if p.op == opString || p.op == opBytea || p.op == opByteaBinary ||
		p.op == opTimestamp || p.op == opTimestampTZ || p.op == opTimestampBinary ||
		p.op == opTimestampTZBinary || p.op == opDateBinary || p.op == opTimeBinary ||
		p.op == opTimeTZBinary || p.op == opIntervalBinary || p.op == opUUIDBinary {
		p.dictText = slices.Grow(p.dictText[:0], n)[:n]
		p.dictBuf = p.dictBuf[:0]
		for i, e := range entries {
			if isJSONNullBytes(e) {
				p.dictNull[i] = true
				p.dictText[i] = nil
				continue
			}
			p.dictNull[i] = false
			if len(e) >= 2 && e[0] == '"' && e[len(e)-1] == '"' {
				inner := e[1 : len(e)-1]
				if bytesIndexByte(inner, '\\') < 0 {
					p.dictText[i] = inner
				} else {
					start := len(p.dictBuf)
					var ok bool
					p.dictBuf, ok = appendUnescapedJSONString(p.dictBuf, inner)
					if !ok {
						return colwire.ErrCorrupt
					}
					p.dictText[i] = p.dictBuf[start:len(p.dictBuf)]
				}
			} else {
				p.dictText[i] = e
			}
		}
		return nil
	}
	for i, e := range entries {
		p.dictNull[i] = isJSONNullBytes(e)
	}
	return nil
}

func (w *CWPTDataRowWriter) emitRow(dst []byte, plans []cwptColPlan, row int, random bool) ([]byte, error) {
	rowStart := len(dst)
	dst = append(dst, msgDataRow, 0, 0, 0, 0)
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(plans)))
	for c := range plans {
		p := &plans[c]
		if p.maskMode == storeio.RawColAbsent {
			dst = append(dst, 0xff, 0xff, 0xff, 0xff)
			continue
		}
		dense := row
		if p.maskMode == storeio.RawColMasked {
			if p.mask[row>>3]&(byte(1)<<uint(row&7)) == 0 {
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
				continue
			}
			if !random {
				dense = p.denseIdx
				p.denseIdx++
			} else {
				if p.lastRow >= 0 && row > p.lastRow {
					dense = p.lastRank + countMaskBitsRange(p.mask, p.lastRow, row)
				} else if p.lastRow == row {
					dense = p.lastRank
				} else {
					dense = countMaskBitsRange(p.mask, 0, row)
				}
				p.lastRow = row
				p.lastRank = dense
			}
		}
		var err error
		if dst, err = w.emitCell(dst, p, dense); err != nil {
			return dst[:rowStart], err
		}
	}
	rowLen := len(dst) - rowStart - 1
	if rowLen > maxDataRowBytes {
		return dst[:rowStart], rowTooLarge()
	}
	binary.BigEndian.PutUint32(dst[rowStart+1:rowStart+5], uint32(rowLen))
	return dst, nil
}

func (w *CWPTDataRowWriter) emitCell(dst []byte, p *cwptColPlan, row int) ([]byte, error) {
	switch p.raw.Kind() {
	case storeio.RawStreamFOR, storeio.RawStreamDelta, storeio.RawStreamDeltaPack,
		storeio.RawStreamPrefixInt, storeio.RawStreamRankAffine:
		return emitIntCell(dst, p.ints[row], p.op)
	case storeio.RawStreamDictionary:
		code := int(p.ints[row])
		if code < 0 || code >= len(p.entries) {
			return dst, colwire.ErrCorrupt
		}
		if p.dictNull[code] {
			return append(dst, 0xff, 0xff, 0xff, 0xff), nil
		}
		return emitDictCell(dst, p.entries[code], p.dictText, code, p.op)
	case storeio.RawStreamStructural:
		return w.emitStructuralCell(dst, p.st, row, p.op)
	default:
		return dst, colwire.ErrCorrupt
	}
}

func emitIntCell(dst []byte, v int64, op wireOp) ([]byte, error) {
	switch op {
	case opInt8, opInt4, opInt2, opJSON, opNumeric:
		return appendIntField(slices.Grow(dst, 24), v), nil
	case opInt8Binary:
		return appendFixed8(dst, uint64(v)), nil
	case opInt4Binary:
		if v != int64(int32(v)) {
			return dst, cellNotBinary()
		}
		return appendUint32(append(dst, 0, 0, 0, 4), uint32(v)), nil
	case opInt2Binary:
		if v != int64(int16(v)) {
			return dst, cellNotBinary()
		}
		return binary.BigEndian.AppendUint16(append(dst, 0, 0, 0, 2), uint16(v)), nil
	case opJSONBBinary:
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0, 1)
		dst = strconv.AppendInt(dst, v, 10)
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil
	case opFloat8:
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = appendFloat8Text(dst, float64(v))
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil
	case opFloat8Binary:
		return appendFixed8(dst, math.Float64bits(float64(v))), nil
	case opNumericBinary:
		var tmp [24]byte
		digits := strconv.AppendInt(tmp[:0], v, 10)
		spec, err := parsePGNumericSpec(digits)
		if err != nil {
			return dst, cellNotBinary()
		}
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = appendPGNumericBinarySpec(dst, spec)
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil
	default:
		return dst, cellTypeMismatch()
	}
}

func emitDictCell(dst, raw []byte, dictText [][]byte, code int, op wireOp) ([]byte, error) {
	switch op {
	case opJSON:
		return appendField(dst, raw), nil
	case opJSONBBinary:
		dst = appendUint32(dst, uint32(1+len(raw)))
		dst = append(dst, 1)
		return append(dst, raw...), nil
	case opString:
		return appendField(dst, dictText[code]), nil
	case opBool:
		if len(raw) == 4 && string(raw) == "true" {
			return append(dst, 0, 0, 0, 1, 't'), nil
		}
		if len(raw) == 5 && string(raw) == "false" {
			return append(dst, 0, 0, 0, 1, 'f'), nil
		}
		return dst, cellTypeMismatch()
	case opBoolBinary:
		if len(raw) == 4 && string(raw) == "true" {
			return append(dst, 0, 0, 0, 1, 1), nil
		}
		if len(raw) == 5 && string(raw) == "false" {
			return append(dst, 0, 0, 0, 1, 0), nil
		}
		return dst, cellTypeMismatch()
	case opTimestamp, opTimestampTZ, opTimestampBinary, opTimestampTZBinary,
		opDateBinary, opTimeBinary, opTimeTZBinary, opIntervalBinary, opUUIDBinary,
		opBytea, opByteaBinary:
		return appendParsedField(dst, dictText[code], op, len(dst)+maxDataRowBytes)
	case opNumeric:
		return appendNumericTextField(dst, raw)
	case opNumericBinary:
		spec, err := parsePGNumericSpec(raw)
		if err != nil {
			return dst, cellNotBinary()
		}
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = appendPGNumericBinarySpec(dst, spec)
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil
	case opInt8, opInt4, opInt2, opInt8Binary, opInt4Binary, opInt2Binary:
		v, err := parseASCIIInt64(raw)
		if err != nil {
			return dst, cellTypeMismatch()
		}
		return emitIntCell(dst, v, op)
	case opFloat8, opFloat8Binary:
		f, err := strconv.ParseFloat(string(raw), 64)
		if err != nil {
			return dst, cellTypeMismatch()
		}
		if op == opFloat8Binary {
			return appendFixed8(dst, math.Float64bits(f)), nil
		}
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = appendFloat8Text(dst, f)
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil
	default:
		return dst, cellTypeMismatch()
	}
}

func (w *CWPTDataRowWriter) emitStructuralCell(dst []byte, st *storeio.StructuralColumn, row int, op wireOp) ([]byte, error) {
	switch st.Kind() {
	case storeio.StructuralALP:
		var tmp [64]byte
		raw, err := st.DecodeRow(tmp[:0], row)
		if err != nil {
			return dst, colwire.ErrCorrupt
		}
		switch op {
		case opJSON:
			return appendJSONNumberField(dst, raw)
		case opJSONBBinary:
			return appendJSONBNumberField(dst, raw)
		case opNumeric:
			return appendNumericTextField(dst, raw)
		case opNumericBinary:
			spec, err := parsePGNumericSpec(raw)
			if err != nil {
				return dst, cellNotBinary()
			}
			at := len(dst)
			dst = append(dst, 0, 0, 0, 0)
			dst = appendPGNumericBinarySpec(dst, spec)
			binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
			return dst, nil
		case opFloat8, opFloat8Binary:
			f, err := strconv.ParseFloat(string(raw), 64)
			if err != nil {
				return dst, cellTypeMismatch()
			}
			if op == opFloat8Binary {
				return appendFixed8(dst, math.Float64bits(f)), nil
			}
			at := len(dst)
			dst = append(dst, 0, 0, 0, 0)
			dst = appendFloat8Text(dst, f)
			binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
			return dst, nil
		default:
			return dst, cellTypeMismatch()
		}

	case storeio.StructuralTimestamp:
		switch op {
		case opTimestampBinary, opTimestampTZBinary:
			nanos, err := st.TimestampNanos(row)
			if err != nil {
				return dst, colwire.ErrCorrupt
			}
			us := nanos / 1000
			if nanos < 0 && nanos%1000 != 0 {
				us--
			}
			return appendFixed8(dst, uint64(us-pgEpochUnix*1_000_000)), nil
		case opTimestamp, opTimestampTZ:
			var tmp [64]byte
			raw, err := st.DecodeRow(tmp[:0], row)
			if err != nil {
				return dst, colwire.ErrCorrupt
			}
			return appendParsedField(dst, raw, op, len(dst)+maxDataRowBytes)
		case opString:
			return appendStructuralDirect(dst, st, row, false, false)
		case opJSON:
			return appendStructuralDirect(dst, st, row, true, false)
		case opJSONBBinary:
			return appendStructuralDirect(dst, st, row, true, true)
		default:
			return dst, cellTypeMismatch()
		}

	case storeio.StructuralUUID:
		switch op {
		case opUUIDBinary:
			var tmp [40]byte
			raw, err := st.DecodeRow(tmp[:0], row)
			if err != nil {
				return dst, colwire.ErrCorrupt
			}
			var val [16]byte
			if !parseUUIDBytes(raw, &val) {
				return dst, cellNotBinary()
			}
			return append(append(dst, 0, 0, 0, 16), val[:]...), nil
		case opString:
			return appendStructuralDirect(dst, st, row, false, false)
		case opJSON:
			return appendStructuralDirect(dst, st, row, true, false)
		case opJSONBBinary:
			return appendStructuralDirect(dst, st, row, true, true)
		default:
			return dst, cellTypeMismatch()
		}

	case storeio.StructuralIP, storeio.StructuralFSST:
		switch op {
		case opString:
			return appendStructuralDirect(dst, st, row, false, false)
		case opJSON:
			return appendStructuralDirect(dst, st, row, true, false)
		case opJSONBBinary:
			return appendStructuralDirect(dst, st, row, true, true)
		default:
			return dst, cellTypeMismatch()
		}
	default:
		return dst, colwire.ErrCorrupt
	}
}

// appendStructuralDirect decodes directly into dst and backpatches the 4-byte
// PostgreSQL field length prefix (zero temp buffer, zero double-copy).
func appendStructuralDirect(dst []byte, st *storeio.StructuralColumn, row int, quoted, jsonb bool) ([]byte, error) {
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	if jsonb {
		dst = append(dst, 1)
	}
	if quoted {
		dst = append(dst, '"')
	}
	var err error
	if dst, err = st.DecodeRow(dst, row); err != nil {
		return dst[:at], colwire.ErrCorrupt
	}
	if quoted {
		dst = append(dst, '"')
	}
	binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
	return dst, nil
}

func appendJSONNumberField(dst, raw []byte) ([]byte, error) {
	if hasExponent(raw) {
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		var ok bool
		dst, ok = appendPositionalDecimal(dst, raw)
		if !ok {
			return dst[:at], rowTooLarge()
		}
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil
	}
	return appendField(dst, raw), nil
}

func appendJSONBNumberField(dst, raw []byte) ([]byte, error) {
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0, 1)
	if hasExponent(raw) {
		var ok bool
		dst, ok = appendPositionalDecimal(dst, raw)
		if !ok {
			return dst[:at], rowTooLarge()
		}
	} else {
		dst = append(dst, raw...)
	}
	binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
	return dst, nil
}

func appendNumericTextField(dst, raw []byte) ([]byte, error) {
	if len(raw) > 1 && raw[0] == '-' && raw[1] == '0' && isZero(raw) {
		raw = raw[1:]
	}
	if hasExponent(raw) {
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		var ok bool
		dst, ok = appendPositionalDecimal(dst, raw)
		if !ok {
			return dst[:at], rowTooLarge()
		}
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil
	}
	return appendField(dst, raw), nil
}

// appendPositionalDecimal expands a JSON number with an exponent (e.g. 1.5e-4,
// 2.5E+3) into exact positional digits without float64.
func appendPositionalDecimal(dst, raw []byte) ([]byte, bool) {
	i := 0
	neg := false
	if i < len(raw) && raw[i] == '-' {
		neg = true
		i++
	}
	var digits [128]byte
	dn := 0
	intLen := 0
	seenDot := false
	for i < len(raw) {
		c := raw[i]
		if c|0x20 == 'e' {
			break
		}
		if c == '.' {
			seenDot = true
			i++
			continue
		}
		if c < '0' || c > '9' {
			return dst, false
		}
		if dn < len(digits) {
			digits[dn] = c
			dn++
		}
		if !seenDot {
			intLen++
		}
		i++
	}
	exp := 0
	if i < len(raw) && raw[i]|0x20 == 'e' {
		i++
		eneg := false
		if i < len(raw) && (raw[i] == '+' || raw[i] == '-') {
			eneg = raw[i] == '-'
			i++
		}
		for i < len(raw) {
			c := raw[i]
			if c < '0' || c > '9' {
				return dst, false
			}
			if exp > maxDataRowBytes {
				return dst, false
			}
			exp = exp*10 + int(c-'0')
			i++
		}
		if eneg {
			exp = -exp
		}
	}
	lead := 0
	for lead < dn && digits[lead] == '0' {
		lead++
	}
	if lead == dn {
		if neg {
			dst = append(dst, '-')
		}
		return append(dst, '0'), true
	}
	point := intLen + exp
	d := digits[lead:dn]
	point -= lead
	extra := 0
	switch {
	case point <= 0:
		extra = 2 + (-point) + len(d)
	case point >= len(d):
		extra = point
	default:
		extra = 1 + len(d)
	}
	if extra > maxDataRowBytes {
		return dst, false
	}
	if neg {
		dst = append(dst, '-')
	}
	switch {
	case point <= 0:
		dst = append(dst, '0', '.')
		for range -point {
			dst = append(dst, '0')
		}
		return append(dst, d...), true
	case point >= len(d):
		dst = append(dst, d...)
		for range point - len(d) {
			dst = append(dst, '0')
		}
		return dst, true
	default:
		dst = append(dst, d[:point]...)
		dst = append(dst, '.')
		return append(dst, d[point:]...), true
	}
}

func isJSONNullBytes(b []byte) bool {
	return len(b) == 4 && b[0] == 'n' && b[1] == 'u' && b[2] == 'l' && b[3] == 'l'
}

func bytesIndexByte(b []byte, c byte) int {
	for i := range b {
		if b[i] == c {
			return i
		}
	}
	return -1
}

func appendUnescapedJSONString(dst, src []byte) ([]byte, bool) {
	for i := 0; i < len(src); i++ {
		c := src[i]
		if c != '\\' {
			dst = append(dst, c)
			continue
		}
		i++
		if i >= len(src) {
			return dst, false
		}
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
		default:
			return dst, false
		}
	}
	return dst, true
}

func countMaskBitsRange(mask []byte, from, to int) int {
	n := 0
	for r := from; r < to; r++ {
		if mask[r>>3]&(byte(1)<<uint(r&7)) != 0 {
			n++
		}
	}
	return n
}
