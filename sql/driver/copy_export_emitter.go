package driver

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"math/bits"
	"slices"
	"strconv"

	"github.com/thesyncim/vibekit/fastconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

type copyDirectEmitter struct {
	cols          []copyExportCol
	opts          CopyExportOptions
	sc            *copyExportScratch
	flushFrame    func(frame []byte) error
	frame         []byte
	rows          int64
	hasLastDate   bool
	lastDate      [10]byte
	lastDayBaseUs int64
}

func newCopyDirectEmitter(cols []copyExportCol, opts CopyExportOptions, sc *copyExportScratch, flushFrame func([]byte) error) copyDirectEmitter {
	return copyDirectEmitter{
		cols:       cols,
		opts:       opts,
		sc:         sc,
		flushFrame: flushFrame,
		frame:      sc.frame[:CopyExportFrameHeader],
	}
}

func copyExportColSep(col, numCols int, delim byte) (bool, byte) {
	if col == numCols-1 {
		return true, '\n'
	}
	return false, delim
}

func (e *copyDirectEmitter) flushIfFull() error {
	if len(e.frame) >= CopyExportFrameTarget+CopyExportFrameHeader {
		return e.flush()
	}
	return nil
}

func (e *copyDirectEmitter) flush() error {
	if len(e.frame) <= CopyExportFrameHeader {
		return nil
	}
	if err := e.flushFrame(e.frame); err != nil {
		return err
	}
	e.frame = e.frame[:CopyExportFrameHeader]
	return nil
}

func (e *copyDirectEmitter) writeStreamHeader() error {
	if e.opts.Format == CopyExportBinary {
		e.frame = append(e.frame, copyExportBinSignature...)
		e.frame = append(e.frame, 0, 0, 0, 0, 0, 0, 0, 0)
		return nil
	}
	if !e.opts.Header {
		return nil
	}
	for i, col := range e.cols {
		if i > 0 {
			e.frame = append(e.frame, e.opts.Delim)
		}
		if e.opts.Format == CopyExportCSV {
			e.frame = appendCopyCSVDirect(e.frame, byteview.Bytes(col.name), e.opts)
		} else {
			e.frame = appendCopyTextDirect(e.frame, byteview.Bytes(col.name), e.opts.Delim)
		}
	}
	e.frame = append(e.frame, '\n')
	return nil
}

func (e *copyDirectEmitter) finish() error {
	if e.opts.Format == CopyExportBinary {
		e.frame = append(e.frame, 0xff, 0xff)
	}
	return e.flush()
}

func (e *copyDirectEmitter) emitLeaf(rows int, blocks []storeio.ColumnBlock) error {
	numCols := len(e.cols)
	sc := e.sc
	// Fail closed on nested shape columns if encountered.
	for c := range numCols {
		if blocks[c].Kind == storeio.ColumnBlockShape {
			return errCopyDirectUnsupportedShape
		}
	}

	// Pre-format every dictionary column ONCE per leaf (including trailing delim/newline).
	for c := range numCols {
		blk := &blocks[c]
		if blk.Kind != storeio.ColumnBlockDict {
			continue
		}
		pd := &sc.preDict[c]
		pd.reset()
		isLast, sep := copyExportColSep(c, numCols, e.opts.Delim)
		for _, entry := range blk.Entries {
			if err := pd.appendEntry(sc, entry, e.cols[c].kind, e.opts, isLast, sep); err != nil {
				return err
			}
		}
	}

	// Dense value cursor per column (ColumnBlock values omit rows with Nulls bit set).
	var posBuf [32]int
	var valPos []int
	if numCols <= len(posBuf) {
		valPos = posBuf[:numCols]
	} else {
		valPos = sc.rawPos[:numCols]
		clear(valPos)
	}

	isBinary := e.opts.Format == CopyExportBinary
	var fcBuf [2]byte
	binary.BigEndian.PutUint16(fcBuf[:], uint16(numCols))
	if isBinary && rows > 0 {
		e.frame = slices.Grow(e.frame, min(rows*(2+numCols*12), CopyExportFrameTarget))
	}

	for r := range rows {
		if isBinary {
			e.frame = append(e.frame, fcBuf[:]...)
		}
		for c := range numCols {
			blk := &blocks[c]
			isLast, sep := copyExportColSep(c, numCols, e.opts.Delim)
			if blk.Kind == storeio.ColumnBlockMissing || (blk.Nulls != nil && isNullBit(blk.Nulls, r)) {
				e.frame = appendCopyNull(e.frame, e.opts, isLast, sep)
				continue
			}
			vi := valPos[c]
			valPos[c] = vi + 1
			switch blk.Kind {
			case storeio.ColumnBlockDict:
				code := blk.Codes[vi]
				pd := &sc.preDict[c]
				e.frame = append(e.frame, pd.data[pd.offsets[code]:pd.offsets[code+1]]...)
			case storeio.ColumnBlockInts:
				if isBinary {
					e.frame = appendBinaryInt(e.frame, blk.Ints[vi], e.cols[c].kind)
				} else {
					e.frame = fastconv.AppendInt64(e.frame, blk.Ints[vi])
					e.frame = append(e.frame, sep)
				}
			case storeio.ColumnBlockDigits:
				// Build digits string directly into sc.tmp, then format.
				sc.tmp = appendDigitsJSON(sc.tmp[:0], blk.Prefix, blk.Suffix, blk.Width, blk.Ints[vi])
				var err error
				e.frame, sc.tmp, sc.unescape, err = appendFormattedJSONField(e.frame, sc.tmp, sc.unescape, sc.tmp, e.cols[c].kind, e.opts, isLast, sep)
				if err != nil {
					return err
				}
			case storeio.ColumnBlockJSON:
				sp := blk.Spans[vi]
				raw := blk.Data[sp.Start:sp.End]
				var err error
				if isBinary {
					e.frame, sc.tmp, sc.unescape, err = e.appendBinaryJSONFieldCached(e.frame, sc.tmp, sc.unescape, raw, e.cols[c].kind)
				} else {
					e.frame, sc.tmp, sc.unescape, err = appendFormattedJSONField(e.frame, sc.tmp, sc.unescape, raw, e.cols[c].kind, e.opts, isLast, sep)
				}
				if err != nil {
					return err
				}
			}
		}
		e.rows++
		if err := e.flushIfFull(); err != nil {
			return err
		}
	}
	return nil
}

var errCopyDirectUnsupportedShape = errors.New("vibedb: unsupported column shape in direct COPY export")

// emitRawFallback handles rare non-native or overflow rows encountered inside a
// durable table without losing a single row or altering output parity.
func (e *copyDirectEmitter) emitRawFallback(raw []byte) error {
	idx, poolBuf, err := buildPooledJSONIndex(raw)
	if err != nil {
		return err
	}
	defer releasePooledJSONIndex(poolBuf)
	iter, isObj := idx.Root().ObjectIter()
	if !isObj {
		return errors.New("vibedb: expected JSON object row in COPY export")
	}
	sc := e.sc
	numCols := len(e.cols)
	for i := range numCols {
		sc.rawVals[i] = nil
		sc.rawNull[i] = true
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	for {
		k, v, ok := iter.NextRaw()
		if !ok {
			break
		}
		kb, clean := k.StringBytes()
		if !clean {
			keyText, _, err = k.AppendText(keyText[:0])
			if err != nil {
				return err
			}
			kb = keyText
		}
		for i := range numCols {
			if string(kb) == e.cols[i].name {
				sc.rawVals[i] = v.Src
				sc.rawNull[i] = bytes.Equal(v.Src, jsonNullBytes)
				break
			}
		}
	}
	if e.opts.Format == CopyExportBinary {
		var fcBuf [2]byte
		binary.BigEndian.PutUint16(fcBuf[:], uint16(numCols))
		e.frame = append(e.frame, fcBuf[:]...)
	}
	for c := range numCols {
		isLast, sep := copyExportColSep(c, numCols, e.opts.Delim)
		if sc.rawNull[c] {
			e.frame = appendCopyNull(e.frame, e.opts, isLast, sep)
			continue
		}
		e.frame, sc.tmp, sc.unescape, err = appendFormattedJSONField(e.frame, sc.tmp, sc.unescape, sc.rawVals[c], e.cols[c].kind, e.opts, isLast, sep)
		if err != nil {
			return err
		}
	}
	e.rows++
	return e.flushIfFull()
}

func appendCopyNull(dst []byte, opts CopyExportOptions, isLast bool, sep byte) []byte {
	if opts.Format == CopyExportBinary {
		return append(dst, 0xff, 0xff, 0xff, 0xff)
	}
	dst = append(dst, opts.NullStr...)
	return append(dst, sep)
}

func appendBinaryU32(dst []byte, v uint32) []byte {
	return binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(dst, 4), v)
}

func appendBinaryU64(dst []byte, v uint64) []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint32(dst, 8), v)
}

func appendBinaryLenPrefix(dst []byte, n int) []byte {
	return binary.BigEndian.AppendUint32(dst, uint32(n))
}

func appendBinaryInt(dst []byte, v int64, kind copyExportColKind) []byte {
	switch kind {
	case ceInt2:
		var b [6]byte
		binary.BigEndian.PutUint32(b[0:4], 2)
		binary.BigEndian.PutUint16(b[4:6], uint16(int16(v)))
		return append(dst, b[:]...)
	case ceInt4:
		return appendBinaryU32(dst, uint32(int32(v)))
	case ceFloat4:
		return appendBinaryU32(dst, math.Float32bits(float32(v)))
	case ceFloat8:
		return appendBinaryU64(dst, math.Float64bits(float64(v)))
	default:
		return appendBinaryU64(dst, uint64(v))
	}
}

func appendDigitsJSON(dst, prefix, suffix []byte, width int, v int64) []byte {
	dst = append(dst, prefix...)
	var buf [20]byte
	pos := len(buf)
	u := uint64(v)
	for u > 0 {
		pos--
		buf[pos] = byte('0' + u%10)
		u /= 10
	}
	for len(buf)-pos < width {
		pos--
		buf[pos] = '0'
	}
	dst = append(dst, buf[pos:]...)
	return append(dst, suffix...)
}

func appendFormattedJSONField(
	dst, tmp, unescape, raw []byte,
	kind copyExportColKind,
	opts CopyExportOptions,
	isLast bool,
	sep byte,
) ([]byte, []byte, []byte, error) {
	if len(raw) == 0 || bytes.Equal(raw, jsonNullBytes) {
		return appendCopyNull(dst, opts, isLast, sep), tmp, unescape, nil
	}

	// Binary format encoding.
	if opts.Format == CopyExportBinary {
		var err error
		dst, tmp, unescape, err = appendBinaryJSONField(dst, tmp, unescape, raw, kind)
		return dst, tmp, unescape, err
	}

	// TEXT / CSV format encoding with raw canonical numeric passthrough.
	var val []byte
	switch raw[0] {
	case 't':
		val = []byte{'t'}
	case 'f':
		val = []byte{'f'}
	case '"':
		if len(raw) >= 2 && raw[len(raw)-1] == '"' {
			var ok bool
			val, unescape, ok = unwrapCopyJSONString(unescape, raw)
			if !ok {
				return dst, tmp, unescape, errors.New("vibedb: invalid JSON string escape in COPY export")
			}
			if kind == ceTimestamp || kind == ceTimestamptz {
				if formatted, ok := appendPGTimestampText(tmp[:0], val, kind == ceTimestamptz); ok {
					tmp = formatted
					val = tmp
				}
			}
		} else {
			val = raw
		}
	default:
		// Canonical numeric or raw JSON passthrough (zero float64/Ryu round-trip).
		if kind == ceFloat4 || kind == ceFloat8 {
			raw = trimTrailingFloatZeros(raw)
		}
		val = raw
	}
	if opts.Format == CopyExportCSV {
		dst = appendCopyCSVDirect(dst, val, opts)
	} else {
		dst = appendCopyTextDirect(dst, val, opts.Delim)
	}
	return append(dst, sep), tmp, unescape, nil
}

func trimTrailingFloatZeros(raw []byte) []byte {
	if len(raw) == 0 || bytes.IndexByte(raw, 'e') >= 0 || bytes.IndexByte(raw, 'E') >= 0 {
		return raw
	}
	dot := bytes.IndexByte(raw, '.')
	if dot >= 0 {
		end := len(raw)
		for end > dot+1 && raw[end-1] == '0' {
			end--
		}
		if end == dot+1 {
			end = dot
		}
		raw = raw[:end]
	}
	if len(raw) == 2 && raw[0] == '-' && raw[1] == '0' {
		return raw[1:]
	}
	return raw
}

// parseFloat64Fast delegates Clinger's exact IEEE-754 decimal fast path to
// fastconv.ParseFloat64Fast. Preserves sql/driver's no-exponent contract
// so callers fall back to strconv.ParseFloat for scientific notation and edge forms.
func parseFloat64Fast(raw []byte) (float64, bool) {
	if len(raw) == 0 || len(raw) > 24 || raw[0] == '+' || bytes.IndexByte(raw, 'e') >= 0 || bytes.IndexByte(raw, 'E') >= 0 {
		return 0, false
	}
	return fastconv.ParseFloat64Fast(raw)
}

func parseCopyCivilDays(val []byte) (int64, bool) {
	if len(val) < 10 || val[4] != '-' || val[7] != '-' {
		return 0, false
	}
	y, okY := parseASCII4Digits(val[0:4])
	m, okM := parseASCII2Digits(val[5:7])
	d, okD := parseASCII2Digits(val[8:10])
	if !okY || !okM || !okD {
		return 0, false
	}
	return fastDaysFromCivil(y, m, d) - copyExportPGEpochDays, true
}

func appendBinaryTimestampFromCanonical(dst []byte, dayBaseUs int64, ts []byte) ([]byte, bool) {
	h, okH := parseASCII2Digits(ts[11:13])
	mi, okMi := parseASCII2Digits(ts[14:16])
	se, okS := parseASCII2Digits(ts[17:19])
	f0, ok0 := parseASCII2Digits(ts[20:22])
	f1, ok1 := parseASCII2Digits(ts[22:24])
	f2, ok2 := parseASCII2Digits(ts[24:26])
	if !okH || !okMi || !okS || !ok0 || !ok1 || !ok2 {
		return dst, false
	}
	return appendBinaryTimestamp(dst, dayBaseUs, h, mi, se, f0*10000+f1*100+f2), true
}

func (e *copyDirectEmitter) appendBinaryJSONFieldCached(dst, tmp, unescape, raw []byte, kind copyExportColKind) ([]byte, []byte, []byte, error) {
	if len(raw) == 0 || bytes.Equal(raw, jsonNullBytes) {
		return append(dst, 0xff, 0xff, 0xff, 0xff), tmp, unescape, nil
	}
	if kind == ceTimestamp || kind == ceTimestamptz {
		if raw[0] == '"' && len(raw) == 29 && raw[28] == '"' &&
			raw[11] == 'T' && raw[20] == '.' && raw[27] == 'Z' &&
			raw[14] == ':' && raw[17] == ':' {
			val := raw[1:28]
			var dayBaseUs int64
			if e.hasLastDate &&
				binary.LittleEndian.Uint64(val[0:8]) == binary.LittleEndian.Uint64(e.lastDate[0:8]) &&
				binary.LittleEndian.Uint16(val[8:10]) == binary.LittleEndian.Uint16(e.lastDate[8:10]) {
				dayBaseUs = e.lastDayBaseUs
			} else {
				days, ok := parseCopyCivilDays(val)
				if !ok {
					return appendBinaryJSONField(dst, tmp, unescape, raw, kind)
				}
				dayBaseUs = days * 86400 * 1_000_000
				copy(e.lastDate[:], val[0:10])
				e.lastDayBaseUs = dayBaseUs
				e.hasLastDate = true
			}
			if out, ok := appendBinaryTimestampFromCanonical(dst, dayBaseUs, val); ok {
				return out, tmp, unescape, nil
			}
		}
	}
	return appendBinaryJSONField(dst, tmp, unescape, raw, kind)
}

func appendBinaryJSONField(dst, tmp, unescape, raw []byte, kind copyExportColKind) ([]byte, []byte, []byte, error) {
	switch kind {
	case ceInt2, ceInt4, ceInt8:
		v, exact := parsePlainJSONInt(raw)
		if !exact {
			return dst, tmp, unescape, errors.New("vibedb: non-integer JSON value in binary integer COPY export")
		}
		return appendBinaryInt(dst, v, kind), tmp, unescape, nil
	case ceFloat4, ceFloat8:
		f, ok := parseFloat64Fast(raw)
		if !ok {
			var err error
			if f, err = strconv.ParseFloat(byteview.String(raw), 64); err != nil {
				return dst, tmp, unescape, err
			}
		}
		if kind == ceFloat4 {
			return appendBinaryU32(dst, math.Float32bits(float32(f))), tmp, unescape, nil
		}
		return appendBinaryU64(dst, math.Float64bits(f)), tmp, unescape, nil
	case ceBool:
		if raw[0] == 't' {
			return append(dst, 0, 0, 0, 1, 1), tmp, unescape, nil
		}
		return append(dst, 0, 0, 0, 1, 0), tmp, unescape, nil
	case ceJSON:
		return append(appendBinaryLenPrefix(dst, len(raw)), raw...), tmp, unescape, nil
	case ceJSONB:
		dst = append(appendBinaryLenPrefix(dst, len(raw)+1), copyExportJSONBVer)
		return append(dst, raw...), tmp, unescape, nil
	}
	var val []byte
	if raw[0] == '"' && len(raw) >= 2 && raw[len(raw)-1] == '"' {
		var ok bool
		val, unescape, ok = unwrapCopyJSONString(unescape, raw)
		if !ok {
			return dst, tmp, unescape, errors.New("vibedb: invalid JSON string escape in binary COPY export")
		}
	} else {
		val = raw
	}
	switch kind {
	case ceBytea:
		if len(val) >= 2 && val[0] == '\\' && (val[1] == 'x' || val[1] == 'X') {
			dst = appendBinaryLenPrefix(dst, hex.DecodedLen(len(val)-2))
			var err error
			dst, err = hex.AppendDecode(dst, val[2:])
			return dst, tmp, unescape, err
		}
		return append(appendBinaryLenPrefix(dst, len(val)), val...), tmp, unescape, nil
	case ceUUID:
		var u [16]byte
		if !parseCopyUUID(val, &u) {
			return dst, tmp, unescape, errors.New("vibedb: invalid uuid in binary COPY export")
		}
		return append(appendBinaryLenPrefix(dst, 16), u[:]...), tmp, unescape, nil
	case ceDate:
		if len(val) != 10 {
			return dst, tmp, unescape, errors.New("vibedb: invalid date in binary COPY export")
		}
		days, ok := parseCopyCivilDays(val)
		if !ok {
			return dst, tmp, unescape, errors.New("vibedb: invalid date in binary COPY export")
		}
		return appendBinaryU32(dst, uint32(int32(days))), tmp, unescape, nil
	case ceTimestamp, ceTimestamptz:
		var ok bool
		tmp, ok = parseFastCanonicalTimestamp(tmp[:0], val, kind == ceTimestamptz)
		if !ok {
			kindAst := sqlast.TimestampTypeNoTZ
			if kind == ceTimestamptz {
				kindAst = sqlast.TimestampTypeWithTZ
			}
			s, okAst := sqlast.CanonicalizeTimestampForKind(byteview.String(val), kindAst)
			if !okAst {
				return dst, tmp, unescape, errors.New("vibedb: invalid timestamp in binary COPY export")
			}
			tmp = append(tmp[:0], s...)
		}
		days, _ := parseCopyCivilDays(tmp)
		out, _ := appendBinaryTimestampFromCanonical(dst, days*86400*1_000_000, tmp)
		return out, tmp, unescape, nil
	default:
		return append(appendBinaryLenPrefix(dst, len(val)), val...), tmp, unescape, nil
	}
}

func appendPGTimestampText(dst, raw []byte, withTZ bool) ([]byte, bool) {
	if len(raw) != 27 || raw[4] != '-' || raw[7] != '-' || raw[10] != 'T' || raw[19] != '.' || raw[26] != 'Z' {
		return dst, false
	}
	end := 26
	for end > 20 && raw[end-1] == '0' {
		end--
	}
	if end == 20 {
		end = 19
	}
	at := len(dst)
	dst = append(dst, raw[:19]...)
	dst[at+10] = ' '
	if end > 19 {
		dst = append(dst, raw[19:end]...)
	}
	if withTZ {
		dst = append(dst, "+00"...)
	}
	return dst, true
}

func appendBinaryTimestamp(dst []byte, dayBaseUs int64, h, mi, se, micro int) []byte {
	return appendBinaryU64(dst, uint64(dayBaseUs+(int64(h)*3600+int64(mi)*60+int64(se))*1_000_000+int64(micro)))
}

func unescapeJSONStringBytes(dst, raw []byte) ([]byte, bool) {
	rv := vibejson.RawValue{Src: raw}
	out, ok, err := rv.AppendText(dst)
	return out, err == nil && ok
}

func unwrapCopyJSONString(unescape, raw []byte) (val, outUnescape []byte, ok bool) {
	inner := raw[1 : len(raw)-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		return inner, unescape, true
	}
	out, ok := unescapeJSONStringBytes(unescape[:0], raw)
	return out, out, ok
}

func parseCopyUUID(raw []byte, out *[16]byte) bool {
	if len(raw) != 36 || raw[8] != '-' || raw[13] != '-' || raw[18] != '-' || raw[23] != '-' {
		return false
	}
	var compact [32]byte
	copy(compact[0:8], raw[0:8])
	copy(compact[8:12], raw[9:13])
	copy(compact[12:16], raw[14:18])
	copy(compact[16:20], raw[19:23])
	copy(compact[20:32], raw[24:36])
	_, err := hex.Decode(out[:], compact[:])
	return err == nil
}

func appendCopyTextDirect(dst, src []byte, delim byte) []byte {
	start := 0
	n := len(src)
	i := 0
	for i < n {
		for n-i >= 8 {
			w := binary.LittleEndian.Uint64(src[i : i+8])
			// Fast reject: backslash (0x5c), delim, and control bytes < 0x0e (\b,\t,\n,\v,\f,\r).
			hasCtrl := (w - 0x0e0e0e0e0e0e0e0e) & ^w & 0x8080808080808080
			mask := hasCtrl | fastconv.SWARMatchByte(w, '\\') | fastconv.SWARMatchByte(w, delim)
			if mask != 0 {
				i += bits.TrailingZeros64(mask) / 8
				break
			}
			i += 8
		}
		if i >= n {
			break
		}
		c := src[i]
		var esc byte
		switch c {
		case '\\':
			esc = '\\'
		case '\b':
			esc = 'b'
		case '\f':
			esc = 'f'
		case '\n':
			esc = 'n'
		case '\r':
			esc = 'r'
		case '\t':
			esc = 't'
		case '\v':
			esc = 'v'
		default:
			if c == delim {
				esc = delim
			} else {
				i++
				continue
			}
		}
		dst = append(dst, src[start:i]...)
		dst = append(dst, '\\', esc)
		i++
		start = i
	}
	return append(dst, src[start:]...)
}

func appendCopyCSVDirect(dst, src []byte, opts CopyExportOptions) []byte {
	sameEsc := opts.Escape == opts.Quote
	needQuote := len(src) == 0 || (len(src) == len(opts.NullStr) && byteview.String(src) == opts.NullStr)
	if !needQuote {
		n := len(src)
		i := 0
		for n-i >= 8 {
			w := binary.LittleEndian.Uint64(src[i : i+8])
			mask := fastconv.SWARMatchByte(w, opts.Delim) | fastconv.SWARMatchByte(w, opts.Quote) | fastconv.SWARMatchByte(w, '\n') | fastconv.SWARMatchByte(w, '\r')
			if !sameEsc {
				mask |= fastconv.SWARMatchByte(w, opts.Escape)
			}
			if mask != 0 {
				needQuote = true
				break
			}
			i += 8
		}
		if !needQuote {
			for ; i < n; i++ {
				c := src[i]
				if c == opts.Delim || c == opts.Quote || (!sameEsc && c == opts.Escape) || c == '\n' || c == '\r' {
					needQuote = true
					break
				}
			}
		}
	}
	if !needQuote {
		return append(dst, src...)
	}
	dst = append(dst, opts.Quote)
	for _, c := range src {
		if c == opts.Quote || (!sameEsc && c == opts.Escape) {
			dst = append(dst, opts.Escape, c)
		} else {
			dst = append(dst, c)
		}
	}
	return append(dst, opts.Quote)
}
