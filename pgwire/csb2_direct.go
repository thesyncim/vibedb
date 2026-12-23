package pgwire

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	csb2CSW1Magic       = "CSW1"
	csb2CSW1HeaderBytes = 12
	csb2CSW1CRCBytes    = 4
	csb2StructHdrBytes  = 8 // "VS" + ver(1) + kind(1) + rows(4)

	// Seconds from 1970-01-01 to 2000-01-01 (10957 * 86400) in microseconds.
	csb2PGEpochUnixMicros int64 = pgEpochDays * 86400 * 1_000_000
)

type csb2ColMode uint8

const (
	csb2ModeInt64 csb2ColMode = iota
	csb2ModeFloat64
	csb2ModeDecimal
	csb2ModeDict
	csb2ModeStructStrings
	csb2ModeStructUUIDBinary
	csb2ModeStructTimestampUTC
)

type csb2ColState struct {
	op       wireOp
	enc      colwire.StreamColEnc
	mode     csb2ColMode
	ints     []uint64
	floats   []float64
	dictIDs  []uint32
	strBytes []byte
	strRows  [][]byte

	// Direct zero-round-trip structural views (valid for current frame only).
	uuidData []byte // rows * 16 raw UUID bytes
	tsBase   int64
	tsScale  int64
	tsWidth  uint8
	tsData   []byte
}

// CSB2DataRowWriter tunnels multi-column CSB2 wire frames directly into
// PostgreSQL v3 DataRow messages (text FormatCode=0, binary FormatCode=1, or
// mixed per-column format codes) with zero query.Cell boxing, zero RFC3339/UUID
// string round-trips in binary mode, and zero heap allocations once warm.
type CSB2DataRowWriter struct {
	view      colwire.CSB2FrameView
	sc        colwire.StreamDictScratch
	cols      []csb2ColState
	structCol storeio.StructuralColumn
	structSc  storeio.StructuralScratch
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

	// Stage 1: prepare every column once per frame directly from compressed bytes.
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
		st.enc = enc

		switch enc {
		case colwire.StreamEncFORDelta:
			var ok bool
			st.ints, ok = colwire.FORDeltaDecodeU64Into(st.ints[:0], payload, rowCount)
			if !ok {
				rollback()
				return dst, 0, colwire.ErrStreamBatchCorrupt
			}
			st.mode = csb2ModeInt64

		case colwire.StreamEncALPFloat64:
			var err error
			st.floats, _, err = colwire.DecodeALPFloat64WireInto(st.floats[:0], payload, &w.sc)
			if err != nil || len(st.floats) != rowCount {
				rollback()
				return dst, 0, colwire.ErrStreamBatchCorrupt
			}
			st.mode = csb2ModeFloat64

		case colwire.StreamEncALPDecimal:
			var err error
			st.strBytes, st.strRows, _, err = colwire.DecodeALPDecimalWireInto(st.strBytes[:0], st.strRows[:0], payload, &w.sc)
			if err != nil || len(st.strRows) != rowCount {
				rollback()
				return dst, 0, colwire.ErrStreamBatchCorrupt
			}
			st.mode = csb2ModeDecimal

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
			st.mode = csb2ModeDict

		case colwire.StreamEncStructural:
			if err := w.prepareStructuralColumn(st, payload, rowCount); err != nil {
				rollback()
				return dst, 0, err
			}

		default:
			rollback()
			return dst, 0, colwire.ErrStreamBatchCorrupt
		}
	}

	// Stage 2: emit all DataRow frames directly into dst (0 allocs warm).
	origLen := len(dst)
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
			dst, err = w.appendCell(dst, dec, ci, row, end)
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

func (w *CSB2DataRowWriter) prepareStructuralColumn(st *csb2ColState, payload []byte, rowCount int) error {
	if len(payload) < csb2CSW1HeaderBytes+csb2CSW1CRCBytes {
		return colwire.ErrStreamDictCorrupt
	}
	bodyEnd := len(payload) - csb2CSW1CRCBytes
	wantCRC := binary.LittleEndian.Uint32(payload[bodyEnd:])
	if storeio.PageChecksum(payload[:bodyEnd]) != wantCRC {
		return colwire.ErrStreamDictCorrupt
	}
	if string(payload[:4]) != csb2CSW1Magic ||
		binary.LittleEndian.Uint16(payload[4:6]) != 1 ||
		payload[7] != 0 {
		return colwire.ErrStreamDictCorrupt
	}
	hdrKind := storeio.StructuralKind(payload[6])
	if uint8(hdrKind) >= colwire.CSWKindALPFloat64 {
		return colwire.ErrStreamDictCorrupt
	}
	hdrRows := int(binary.LittleEndian.Uint32(payload[8:12]))
	if hdrRows != rowCount {
		return colwire.ErrStreamDictCorrupt
	}
	inner := payload[csb2CSW1HeaderBytes:bodyEnd]

	// Direct zero-round-trip bypass 1: CSW1 UUID -> binary 16 B raw copy.
	if hdrKind == storeio.StructuralUUID && st.op == opUUIDBinary {
		raw, ok := parseCSW1UUIDRaw(inner, rowCount)
		if !ok {
			return colwire.ErrStreamDictCorrupt
		}
		st.uuidData = raw
		st.mode = csb2ModeStructUUIDBinary
		return nil
	}

	// Direct zero-round-trip bypass 2: CSW1 UTC timestamp (frac <= 6) ->
	// binary int64 us-since-2000-01-01 OR direct text formatting without RFC3339 parse.
	if hdrKind == storeio.StructuralTimestamp &&
		(st.op == opTimestampBinary || st.op == opTimestampTZBinary || st.op == opTimestamp || st.op == opTimestampTZ) {
		base, scale, width, tsData, ok := parseCSW1TimestampUTC(inner, rowCount)
		if ok {
			st.tsBase = base
			st.tsScale = scale
			st.tsWidth = width
			st.tsData = tsData
			st.mode = csb2ModeStructTimestampUTC
			return nil
		}
	}

	// General structural decode (still 0 allocs warm via DecodeStructuralColumnInto).
	if err := storeio.DecodeStructuralColumnInto(&w.structCol, inner); err != nil {
		return colwire.ErrStreamDictCorrupt
	}
	if w.structCol.Kind() != hdrKind || w.structCol.Len() != rowCount {
		return colwire.ErrStreamDictCorrupt
	}
	var err error
	st.strBytes, st.strRows, err = w.structCol.DecodeAllInto(st.strBytes[:0], st.strRows[:0], &w.structSc)
	if err != nil {
		return colwire.ErrStreamDictCorrupt
	}
	st.mode = csb2ModeStructStrings
	return nil
}

func (w *CSB2DataRowWriter) appendCell(dst []byte, dec *colwire.StreamBatchDecoder, col, row, end int) ([]byte, error) {
	st := &w.cols[col]
	switch st.mode {
	case csb2ModeInt64:
		v := int64(st.ints[row])
		switch st.op {
		case opInt8, opInt4, opInt2:
			if st.op == opInt4 && v != int64(int32(v)) || st.op == opInt2 && v != int64(int16(v)) {
				return dst, cellTypeMismatch()
			}
			return appendIntField(dst, v), nil
		case opInt8Binary:
			return appendFixed8(dst, uint64(v)), nil
		case opInt4Binary:
			if v != int64(int32(v)) {
				return dst, cellTypeMismatch()
			}
			return append(dst, 0, 0, 0, 4, byte(v>>24), byte(v>>16), byte(v>>8), byte(v)), nil
		case opInt2Binary:
			if v != int64(int16(v)) {
				return dst, cellTypeMismatch()
			}
			return append(dst, 0, 0, 0, 2, byte(v>>8), byte(v)), nil
		case opNumeric:
			return appendIntField(dst, v), nil
		case opNumericBinary:
			neg := v < 0
			u := uint64(v)
			if neg {
				u = -u
			}
			return appendNumericField(dst, neg, u, 0), nil
		default:
			return appendDirectInt(dst, v, st.op)
		}

	case csb2ModeFloat64:
		v := st.floats[row]
		switch st.op {
		case opFloat8Binary:
			return appendFixed8(dst, math.Float64bits(v)), nil
		case opFloat8:
			at := len(dst)
			dst = appendFloat8Text(append(dst, 0, 0, 0, 0), v)
			dst[at+3] = byte(len(dst) - at - 4)
			return dst, nil
		default:
			return dst, cellTypeMismatch()
		}

	case csb2ModeStructUUIDBinary:
		off := row * 16
		dst = append(dst, 0, 0, 0, 16)
		return append(dst, st.uuidData[off:off+16]...), nil

	case csb2ModeStructTimestampUTC:
		delta := csb2UnpackBitsAt(st.tsData, row, st.tsWidth)
		nanos := st.tsBase + int64(delta)*st.tsScale
		unixMicros := nanos / 1000
		switch st.op {
		case opTimestampBinary, opTimestampTZBinary:
			return appendFixed8(dst, uint64(unixMicros-csb2PGEpochUnixMicros)), nil
		case opTimestamp, opTimestampTZ:
			return appendCSB2TimestampTextUTC(dst, unixMicros, st.op == opTimestampTZ), nil
		default:
			return dst, cellTypeMismatch()
		}

	case csb2ModeDict:
		raw, ok := dec.DictEntry(col, st.dictIDs[row])
		if !ok {
			return dst, colwire.ErrStreamDictID
		}
		return appendCSB2BytesField(dst, raw, st.op, end)

	case csb2ModeDecimal:
		return appendCSB2DecimalField(dst, st.strRows[row], st.op, end)

	case csb2ModeStructStrings:
		return appendCSB2BytesField(dst, st.strRows[row], st.op, end)

	default:
		return dst, colwire.ErrStreamBatchCorrupt
	}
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

func appendCSB2TimestampTextUTC(dst []byte, unixMicros int64, withTZ bool) []byte {
	days := unixMicros / 86_400_000_000
	rem := unixMicros % 86_400_000_000
	if rem < 0 {
		rem += 86_400_000_000
		days--
	}
	y, m, d := civilFromDays(days)
	secOfDay := int(rem / 1_000_000)
	micros := int(rem % 1_000_000)
	h := secOfDay / 3600
	mi := (secOfDay % 3600) / 60
	se := secOfDay % 60
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	dst = append(appendISODate(dst, y, m, d), ' ')
	dst = appendISOTime(dst, h, mi, se, micros)
	if withTZ {
		dst = append(dst, "+00"...)
	}
	binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
	return dst
}

func parseCSW1UUIDRaw(inner []byte, rows int) ([]byte, bool) {
	if len(inner) < csb2StructHdrBytes+1 ||
		inner[0] != 'V' || inner[1] != 'S' || inner[2] != 1 ||
		storeio.StructuralKind(inner[3]) != storeio.StructuralUUID {
		return nil, false
	}
	if int(binary.LittleEndian.Uint32(inner[4:8])) != rows {
		return nil, false
	}
	body := inner[csb2StructHdrBytes:]
	mode := body[0]
	body = body[1:]
	if mode > 2 {
		return nil, false
	}
	if mode == 2 {
		bmBytes := (rows + 7) / 8
		if len(body) < bmBytes {
			return nil, false
		}
		body = body[bmBytes:]
	}
	if len(body) != rows*16 {
		return nil, false
	}
	return body, true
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
	return base, scale, w, data, true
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
