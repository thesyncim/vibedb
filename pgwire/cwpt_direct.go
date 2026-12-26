package pgwire

import (
	"encoding/binary"
	"github.com/thesyncim/vibedb/internal/fastconv"
	"math"
	"math/bits"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// cwptEmitOp resolves (RawStreamKind, StructuralKind, wireOp) once per column
// per batch so the per-row loop executes a single flat switch.
type cwptEmitOp uint8

const (
	cwptOpAbsent cwptEmitOp = iota
	cwptOpIntText
	cwptOpInt8Bin
	cwptOpInt4Bin
	cwptOpInt2Bin
	cwptOpIntJSONBBin
	cwptOpIntFloat8Text
	cwptOpIntFloat8Bin
	cwptOpIntNumericBin
	cwptOpDictWire // pre-framed 4-byte BE length + exact bytes (null = -1)
	cwptOpDictSlow
	cwptOpTSMicrosBin  // pre-unpacked PG epoch µs -> appendFixed8
	cwptOpTSMicrosText // pre-unpacked UTC µs -> fastconv.DigitPairs table
	cwptOpTSMicrosTZText
	cwptOpTSRowSlow
	cwptOpUUIDBin // direct 16-byte raw copy
	cwptOpUUIDText
	cwptOpUUIDJSON
	cwptOpUUIDJSONBBin
	cwptOpIPv4Text
	cwptOpIPv4JSON
	cwptOpIPv4JSONBBin
	cwptOpFSSTText // pre-decoded sequential FSST batch
	cwptOpFSSTJSON
	cwptOpFSSTJSONBBin
	cwptOpALPNumericBinFast // pre-unpacked int64 mantissa -> base-10000 int16
	cwptOpALPNumericTextFast
	cwptOpALPJSONFast
	cwptOpALPJSONBBinFast
	cwptOpALPSlow
	cwptOpStructDirectText
	cwptOpStructDirectJSON
	cwptOpStructDirectJSONBBin
	cwptOpRawJSONBBin
	cwptOpRawDictSlow
)

type cwptSpan struct {
	start uint32
	end   uint32
}

// cwptColPlan holds per-column decoded scratch reused across CWPT frames so
// warm CWPTDataRowWriter calls perform zero heap allocations.
type cwptColPlan struct {
	emit       cwptEmitOp
	op         wireOp
	raw        *storeio.RawStreamView
	st         *storeio.StructuralColumn
	maskMode   storeio.RawColMaskMode
	mask       []byte
	ints       []int64
	alpScale   uint8
	entries    [][]byte
	dictText   [][]byte
	dictNull   []bool
	dictBuf    []byte
	dictWire   []byte
	dictSpans  []cwptSpan
	fsstBuf    []byte
	fsstEnds   []uint32
	denseIdx   int
	lastRow    int
	lastRank   int
	tsLastSec  int64
	tsSecBuf   [19]byte
	structSlow bool
}

func (p *cwptColPlan) reset() {
	p.emit = cwptOpAbsent
	p.raw = nil
	p.st = nil
	p.maskMode = storeio.RawColAllPresent
	p.mask = nil
	p.alpScale = 0
	p.denseIdx = 0
	p.lastRow = -1
	p.lastRank = 0
	p.tsLastSec = math.MinInt64
	p.structSlow = false
}

// CWPTDataRowWriter streams validated CWPT passthrough wire frames (single-shape,
// masked union, and multi-shape) directly into PostgreSQL v3 DataRow frames in
// text, binary, or mixed per-column formats with zero intermediate JSON/cell
// materialization and zero heap allocations warm.
type CWPTDataRowWriter struct {
	// MaxRows and MaxBytes bound decoded CWPT frames when positive.
	MaxRows  int
	MaxBytes int

	dec             colwire.PassthroughDecoder
	plans           []cwptColPlan
	multi           [][]cwptColPlan
	multiNext       []int
	oids            []int32
	isMulti         bool
	multiDec        *colwire.PassthroughDecoder
	skipBase        int
	keepMask        []byte
	keepMaskWord    int
	keepMaskCur     uint64
	keepMaskLeafRow int
	csbaActive      bool
	csba            csbaStreamState
}

func (w *CWPTDataRowWriter) resetKeepMask(mask []byte) {
	w.keepMask = mask
	w.keepMaskWord = 0
	w.keepMaskCur = 0
	w.keepMaskLeafRow = 0
}

func (w *CWPTDataRowWriter) nextKeepMaskRow() int {
	for w.keepMaskCur == 0 {
		off := w.keepMaskWord * 8
		if off >= len(w.keepMask) {
			return -1
		}
		var word uint64
		if off+8 <= len(w.keepMask) {
			word = binary.LittleEndian.Uint64(w.keepMask[off:])
		} else {
			for i := off; i < len(w.keepMask); i++ {
				word |= uint64(w.keepMask[i]) << uint((i-off)*8)
			}
		}
		w.keepMaskCur = word
		w.keepMaskWord++
	}
	tz := bits.TrailingZeros64(w.keepMaskCur)
	w.keepMaskCur &= w.keepMaskCur - 1
	return (w.keepMaskWord-1)*64 + tz
}

func (w *CWPTDataRowWriter) beginCWPT(dec *colwire.PassthroughDecoder, cols []column, formats []int16) error {
	ncols := len(cols)
	if dec.Columns() != ncols || ncols > maxResultColumns {
		return rowWidthMismatch()
	}
	w.oids = slices.Grow(w.oids[:0], ncols)[:ncols]
	for i := range ncols {
		w.oids[i] = cols[i].typ.oid
	}
	w.isMulti = dec.IsMultiShape()
	w.multiDec = dec
	w.skipBase = dec.SkipRows()
	w.csbaActive = false
	w.resetKeepMask(dec.KeepMask())
	if dec.Rows() == 0 {
		return nil
	}
	if w.isMulti {
		sc := dec.ShapeCount()
		if cap(w.multi) < sc {
			w.multi = make([][]cwptColPlan, sc)
		} else {
			w.multi = w.multi[:sc]
		}
		w.multiNext = slices.Grow(w.multiNext[:0], sc)[:sc]
		clear(w.multiNext)
		for r := range w.skipBase {
			w.multiNext[dec.RowShape(r)]++
		}
		for s := range sc {
			if err := w.preparePlans(&w.multi[s], s, dec, w.oids, formats); err != nil {
				return err
			}
		}
		return nil
	}
	return w.preparePlans(&w.plans, -1, dec, w.oids, formats)
}

func (w *CWPTDataRowWriter) beginCSBA(src []byte, cols []column, formats []int16) (rest []byte, rows int, err error) {
	w.csbaActive = true
	return w.csba.begin(src, cols, formats)
}

func (w *CWPTDataRowWriter) appendPlannedRange(dst []byte, from, to, limit int, largest *int) ([]byte, int, error) {
	if w.csbaActive {
		return w.csba.appendRange(dst, from, to, limit, largest)
	}
	width := len(w.oids)
	for row := from; row < to; row++ {
		start := len(dst)
		next := start + *largest + encodeSlack
		if next > limit && start != 0 {
			return dst, row, nil
		}
		if next > cap(dst) && cap(dst) < limit {
			grown := make([]byte, start, min(limit, max(1024, 4*cap(dst), next)))
			copy(grown, dst)
			dst = grown
		}
		if cap(dst)-len(dst) < 7+width*24 {
			dst = slices.Grow(dst, max(7+width*24, (to-row)*(7+width*16)))
		}
		var err error
		if w.keepMask != nil {
			leafRow := w.nextKeepMaskRow()
			if leafRow < 0 {
				return dst, to, nil
			}
			if w.isMulti {
				for r := w.keepMaskLeafRow; r < leafRow; r++ {
					w.multiNext[w.multiDec.RowShape(r)]++
				}
				w.keepMaskLeafRow = leafRow + 1
				s := w.multiDec.RowShape(leafRow)
				sr := w.multiNext[s]
				w.multiNext[s] = sr + 1
				dst, err = w.emitRow(dst, w.multi[s], sr, true)
			} else {
				dst, err = w.emitRow(dst, w.plans, leafRow, true)
			}
		} else {
			leafRow := w.skipBase + row
			if w.isMulti {
				s := w.multiDec.RowShape(leafRow)
				sr := w.multiNext[s]
				w.multiNext[s] = sr + 1
				dst, err = w.emitRow(dst, w.multi[s], sr, false)
			} else {
				dst, err = w.emitRow(dst, w.plans, leafRow, false)
			}
		}
		if err != nil {
			return dst[:start], row, err
		}
		*largest = max(*largest, len(dst)-start)
	}
	return dst, to, nil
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
	w.isMulti = false
	w.multiDec = nil
	w.skipBase = 0
	w.csbaActive = false
	w.csba.release()
	w.resetKeepMask(nil)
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
	// Pre-grow once per batch to avoid per-cell growth checks on warm buffers.
	dst = slices.Grow(dst, rows*(7+ncols*16))
	skip := dec.SkipRows()
	if keep != nil {
		for _, r := range keep {
			row := int(r)
			if row < 0 || row >= rows {
				return dst, newError(sqlstateInternalError, "cwpt row index out of range")
			}
			var err error
			if dst, err = w.emitRow(dst, w.plans, skip+row, true); err != nil {
				return dst, err
			}
		}
		return dst, nil
	}
	if keep == nil {
		if km := dec.KeepMask(); km != nil {
			w.resetKeepMask(km)
			for range rows {
				leafRow := w.nextKeepMaskRow()
				if leafRow < 0 {
					break
				}
				var err error
				if dst, err = w.emitRow(dst, w.plans, leafRow, true); err != nil {
					return dst, err
				}
			}
			w.resetKeepMask(nil)
			return dst, nil
		}
	}
	for row := range rows {
		var err error
		if dst, err = w.emitRow(dst, w.plans, skip+row, false); err != nil {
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
	var shapeNextBuf [64]int
	var shapeNext []int
	if sc <= len(shapeNextBuf) {
		shapeNext = shapeNextBuf[:sc]
	} else {
		shapeNext = make([]int, sc)
	}
	rows := dec.Rows()
	skip := dec.SkipRows()
	for r := range skip {
		shapeNext[dec.RowShape(r)]++
	}
	dst = slices.Grow(dst, rows*(7+len(oids)*16))
	if keep != nil {
		pos := 0
		for row := range rows {
			s := dec.RowShape(skip + row)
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
	if keep == nil {
		if km := dec.KeepMask(); km != nil {
			w.resetKeepMask(km)
			prev := 0
			for range rows {
				leafRow := w.nextKeepMaskRow()
				if leafRow < 0 {
					break
				}
				for r := prev; r < leafRow; r++ {
					shapeNext[dec.RowShape(r)]++
				}
				prev = leafRow + 1
				s := dec.RowShape(leafRow)
				sr := shapeNext[s]
				shapeNext[s] = sr + 1
				var err error
				if dst, err = w.emitRow(dst, w.multi[s], sr, true); err != nil {
					return dst, err
				}
			}
			w.resetKeepMask(nil)
			return dst, nil
		}
	}
	for row := range rows {
		s := dec.RowShape(skip + row)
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
			p.emit = cwptOpAbsent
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
			switch p.op {
			case opInt8, opInt4, opInt2, opJSON, opNumeric:
				p.emit = cwptOpIntText
			case opInt8Binary:
				p.emit = cwptOpInt8Bin
			case opInt4Binary:
				p.emit = cwptOpInt4Bin
			case opInt2Binary:
				p.emit = cwptOpInt2Bin
			case opJSONBBinary:
				p.emit = cwptOpIntJSONBBin
			case opFloat8:
				p.emit = cwptOpIntFloat8Text
			case opFloat8Binary:
				p.emit = cwptOpIntFloat8Bin
			case opNumericBinary:
				p.emit = cwptOpIntNumericBin
			default:
				return cellTypeMismatch()
			}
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
			if err := p.prepareStructural(raw); err != nil {
				return err
			}
		case storeio.RawStreamAlphabet:
			buf, ends, ok := raw.DecodeAlphabetAll(p.fsstBuf, p.fsstEnds)
			if !ok {
				return colwire.ErrCorrupt
			}
			p.fsstBuf = buf
			p.fsstEnds = ends
			switch p.op {
			case opJSON:
				// DecodeAlphabetAll emits exact canonical JSON spellings verbatim.
				p.emit = cwptOpFSSTText
			case opJSONBBinary:
				p.emit = cwptOpRawJSONBBin
			default:
				p.emit = cwptOpRawDictSlow
			}
		case storeio.RawStreamCrossDelta, storeio.RawStreamCrossFD:
			// Deferred to topological pass below after base ref columns are decoded.
			continue
		default:
			return colwire.ErrCorrupt
		}
	}
	var resolved [256]bool
	hasCross := false
	for c := range ncols {
		kind := plans[c].raw.Kind()
		if plans[c].maskMode != storeio.RawColAbsent && (kind == storeio.RawStreamCrossDelta || kind == storeio.RawStreamCrossFD) {
			hasCross = true
		} else if c < len(resolved) {
			resolved[c] = true
		}
	}
	if hasCross {
		if ncols > len(resolved) {
			return colwire.ErrCorrupt
		}
		for pass := 0; pass < ncols; pass++ {
			pending := false
			progress := false
			for c := range ncols {
				if resolved[c] {
					continue
				}
				p := &plans[c]
				refIdx := int(p.raw.SubKind())
				if refIdx >= ncols || !resolved[refIdx] {
					pending = true
					continue
				}
				refPlan := &plans[refIdx]
				switch p.raw.Kind() {
				case storeio.RawStreamCrossDelta:
					ints, isDate, err := storeio.DecodeCrossDeltaIntsInto(p.ints, p.raw, refPlan.ints)
					if err != nil {
						return colwire.ErrCorrupt
					}
					p.ints = ints
					if isDate {
						n := len(ints)
						p.fsstBuf = p.fsstBuf[:0]
						p.fsstEnds = slices.Grow(p.fsstEnds[:0], n)[:n]
						for r := range n {
							var ok bool
							p.fsstBuf, ok = storeio.FormatCompactDateAppend(p.fsstBuf, int32(ints[r]))
							if !ok {
								return colwire.ErrCorrupt
							}
							p.fsstEnds[r] = uint32(len(p.fsstBuf))
						}
						switch p.op {
						case opJSON:
							p.emit = cwptOpFSSTText
						case opJSONBBinary:
							p.emit = cwptOpRawJSONBBin
						default:
							p.emit = cwptOpRawDictSlow
						}
					} else {
						switch p.op {
						case opInt8, opInt4, opInt2, opJSON, opNumeric:
							p.emit = cwptOpIntText
						case opInt8Binary:
							p.emit = cwptOpInt8Bin
						case opInt4Binary:
							p.emit = cwptOpInt4Bin
						case opInt2Binary:
							p.emit = cwptOpInt2Bin
						case opJSONBBinary:
							p.emit = cwptOpIntJSONBBin
						case opFloat8:
							p.emit = cwptOpIntFloat8Text
						case opFloat8Binary:
							p.emit = cwptOpIntFloat8Bin
						case opNumericBinary:
							p.emit = cwptOpIntNumericBin
						default:
							return cellTypeMismatch()
						}
					}
				case storeio.RawStreamCrossFD:
					entries, err := p.raw.DecodeCrossFDDictionaryEntries(p.entries)
					if err != nil {
						return colwire.ErrCorrupt
					}
					codes, err := storeio.DecodeCrossFDCodesInto(p.ints, p.raw, refPlan.ints)
					if err != nil {
						return colwire.ErrCorrupt
					}
					p.entries = entries
					p.ints = codes
					if err := p.prepareDict(entries); err != nil {
						return err
					}
				default:
					return colwire.ErrCorrupt
				}
				resolved[c] = true
				progress = true
			}
			if !pending {
				break
			}
			if !progress {
				return colwire.ErrCorrupt
			}
		}
	}
	return nil
}

func (p *cwptColPlan) prepareDict(entries [][]byte) error {
	n := len(entries)
	p.dictNull = slices.Grow(p.dictNull[:0], n)[:n]
	switch p.op {
	case opJSON:
		p.dictWire = p.dictWire[:0]
		p.dictSpans = slices.Grow(p.dictSpans[:0], n)[:n]
		for i, e := range entries {
			if isJSONNullBytes(e) {
				p.dictNull[i] = true
				p.dictSpans[i] = cwptSpan{0, 0}
				continue
			}
			p.dictNull[i] = false
			start := len(p.dictWire)
			p.dictWire = appendUint32(p.dictWire, uint32(len(e)))
			p.dictWire = append(p.dictWire, e...)
			p.dictSpans[i] = cwptSpan{uint32(start), uint32(len(p.dictWire))}
		}
		p.emit = cwptOpDictWire
		return nil
	case opJSONBBinary:
		p.dictWire = p.dictWire[:0]
		p.dictSpans = slices.Grow(p.dictSpans[:0], n)[:n]
		for i, e := range entries {
			if isJSONNullBytes(e) {
				p.dictNull[i] = true
				p.dictSpans[i] = cwptSpan{0, 0}
				continue
			}
			p.dictNull[i] = false
			start := len(p.dictWire)
			p.dictWire = appendUint32(p.dictWire, uint32(1+len(e)))
			p.dictWire = append(p.dictWire, 1)
			p.dictWire = append(p.dictWire, e...)
			p.dictSpans[i] = cwptSpan{uint32(start), uint32(len(p.dictWire))}
		}
		p.emit = cwptOpDictWire
		return nil
	case opString:
		p.dictWire = p.dictWire[:0]
		p.dictSpans = slices.Grow(p.dictSpans[:0], n)[:n]
		p.dictBuf = p.dictBuf[:0]
		for i, e := range entries {
			if isJSONNullBytes(e) {
				p.dictNull[i] = true
				p.dictSpans[i] = cwptSpan{0, 0}
				continue
			}
			p.dictNull[i] = false
			var val []byte
			if len(e) >= 2 && e[0] == '"' && e[len(e)-1] == '"' {
				inner := e[1 : len(e)-1]
				if bytesIndexByte(inner, '\\') < 0 {
					val = inner
				} else {
					bs := len(p.dictBuf)
					var ok bool
					p.dictBuf, ok = appendUnescapedJSONString(p.dictBuf, inner)
					if !ok {
						return colwire.ErrCorrupt
					}
					val = p.dictBuf[bs:]
				}
			} else {
				val = e
			}
			start := len(p.dictWire)
			p.dictWire = appendUint32(p.dictWire, uint32(len(val)))
			p.dictWire = append(p.dictWire, val...)
			p.dictSpans[i] = cwptSpan{uint32(start), uint32(len(p.dictWire))}
		}
		p.emit = cwptOpDictWire
		return nil
	case opBool, opBoolBinary:
		p.dictWire = p.dictWire[:0]
		p.dictSpans = slices.Grow(p.dictSpans[:0], n)[:n]
		for i, e := range entries {
			if isJSONNullBytes(e) {
				p.dictNull[i] = true
				continue
			}
			p.dictNull[i] = false
			start := len(p.dictWire)
			switch {
			case len(e) == 4 && string(e) == "true":
				if p.op == opBoolBinary {
					p.dictWire = append(p.dictWire, 0, 0, 0, 1, 1)
				} else {
					p.dictWire = append(p.dictWire, 0, 0, 0, 1, 't')
				}
			case len(e) == 5 && string(e) == "false":
				if p.op == opBoolBinary {
					p.dictWire = append(p.dictWire, 0, 0, 0, 1, 0)
				} else {
					p.dictWire = append(p.dictWire, 0, 0, 0, 1, 'f')
				}
			default:
				return cellTypeMismatch()
			}
			p.dictSpans[i] = cwptSpan{uint32(start), uint32(len(p.dictWire))}
		}
		p.emit = cwptOpDictWire
		return nil
	default:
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
					p.dictText[i] = p.dictBuf[start:]
				}
			} else {
				p.dictText[i] = e
			}
		}
		p.emit = cwptOpDictSlow
		return nil
	}
}

func (p *cwptColPlan) prepareStructural(raw *storeio.RawStreamView) error {
	switch p.st.Kind() {
	case storeio.StructuralALP:
		if sc, ok, ints := raw.DecodeALPMantissas(p.ints); ok {
			p.ints = ints
			p.alpScale = sc
			switch p.op {
			case opNumericBinary:
				p.emit = cwptOpALPNumericBinFast
				return nil
			case opNumeric:
				p.emit = cwptOpALPNumericTextFast
				return nil
			case opJSON:
				p.emit = cwptOpALPJSONFast
				return nil
			case opJSONBBinary:
				p.emit = cwptOpALPJSONBBinFast
				return nil
			}
		}
		p.emit = cwptOpALPSlow
		return nil

	case storeio.StructuralTimestamp:
		switch p.op {
		case opTimestampBinary, opTimestampTZBinary:
			if ints, _, ok := raw.DecodeTimestampMicros(p.ints, pgEpochUnix*1_000_000); ok {
				p.ints = ints
				p.emit = cwptOpTSMicrosBin
				return nil
			}
			p.emit = cwptOpTSRowSlow
			return nil
		case opTimestamp, opTimestampTZ:
			if ints, isUTC, ok := raw.DecodeTimestampMicros(p.ints, pgEpochUnix*1_000_000); ok && isUTC {
				p.ints = ints
				if p.op == opTimestampTZ {
					p.emit = cwptOpTSMicrosTZText
				} else {
					p.emit = cwptOpTSMicrosText
				}
				return nil
			}
			p.emit = cwptOpTSRowSlow
			return nil
		case opString:
			p.emit = cwptOpStructDirectText
			return nil
		case opJSON:
			p.emit = cwptOpStructDirectJSON
			return nil
		case opJSONBBinary:
			p.emit = cwptOpStructDirectJSONBBin
			return nil
		default:
			return cellTypeMismatch()
		}

	case storeio.StructuralUUID:
		switch p.op {
		case opUUIDBinary:
			p.emit = cwptOpUUIDBin
			return nil
		case opString:
			p.emit = cwptOpUUIDText
			return nil
		case opJSON:
			p.emit = cwptOpUUIDJSON
			return nil
		case opJSONBBinary:
			p.emit = cwptOpUUIDJSONBBin
			return nil
		default:
			return cellTypeMismatch()
		}

	case storeio.StructuralIP:
		if _, isV4 := raw.IPv4Bytes(0); isV4 {
			switch p.op {
			case opString:
				p.emit = cwptOpIPv4Text
				return nil
			case opJSON:
				p.emit = cwptOpIPv4JSON
				return nil
			case opJSONBBinary:
				p.emit = cwptOpIPv4JSONBBin
				return nil
			default:
				return cellTypeMismatch()
			}
		}
		switch p.op {
		case opString:
			p.emit = cwptOpStructDirectText
			return nil
		case opJSON:
			p.emit = cwptOpStructDirectJSON
			return nil
		case opJSONBBinary:
			p.emit = cwptOpStructDirectJSONBBin
			return nil
		default:
			return cellTypeMismatch()
		}

	case storeio.StructuralFSST:
		if buf, ends, ok := raw.DecodeFSSTAll(p.fsstBuf, p.fsstEnds); ok {
			p.fsstBuf = buf
			p.fsstEnds = ends
			switch p.op {
			case opString:
				p.emit = cwptOpFSSTText
				return nil
			case opJSON:
				p.emit = cwptOpFSSTJSON
				return nil
			case opJSONBBinary:
				p.emit = cwptOpFSSTJSONBBin
				return nil
			default:
				return cellTypeMismatch()
			}
		}
		switch p.op {
		case opString:
			p.emit = cwptOpStructDirectText
			return nil
		case opJSON:
			p.emit = cwptOpStructDirectJSON
			return nil
		case opJSONBBinary:
			p.emit = cwptOpStructDirectJSONBBin
			return nil
		default:
			return cellTypeMismatch()
		}
	default:
		return colwire.ErrCorrupt
	}
}

func (w *CWPTDataRowWriter) emitRow(dst []byte, plans []cwptColPlan, row int, random bool) ([]byte, error) {
	rowStart := len(dst)
	dst = append(dst, msgDataRow, 0, 0, 0, 0, byte(len(plans)>>8), byte(len(plans)))
	for c := range plans {
		p := &plans[c]
		if p.maskMode == storeio.RawColAbsent {
			dst = binary.BigEndian.AppendUint32(dst, 0xffffffff)
			continue
		}
		dense := row
		if p.maskMode == storeio.RawColMasked {
			if p.mask[row>>3]&(byte(1)<<uint(row&7)) == 0 {
				dst = binary.BigEndian.AppendUint32(dst, 0xffffffff)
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
		if dst, err = emitPlanCell(dst, p, dense); err != nil {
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

func emitPlanCell(dst []byte, p *cwptColPlan, row int) ([]byte, error) {
	switch p.emit {
	case cwptOpAbsent:
		return binary.BigEndian.AppendUint32(dst, 0xffffffff), nil

	case cwptOpDictWire:
		code := int(p.ints[row])
		if code < 0 || code >= len(p.dictNull) {
			return dst, colwire.ErrCorrupt
		}
		if p.dictNull[code] {
			return binary.BigEndian.AppendUint32(dst, 0xffffffff), nil
		}
		sp := p.dictSpans[code]
		return append(dst, p.dictWire[sp.start:sp.end]...), nil

	case cwptOpIntText:
		return appendIntField(slices.Grow(dst, 24), p.ints[row]), nil

	case cwptOpInt8Bin:
		return appendFixed8(dst, uint64(p.ints[row])), nil

	case cwptOpInt4Bin:
		v := p.ints[row]
		if v != int64(int32(v)) {
			return dst, cellNotBinary()
		}
		return binary.BigEndian.AppendUint64(dst, (uint64(4)<<32)|uint64(uint32(v))), nil

	case cwptOpInt2Bin:
		v := p.ints[row]
		if v != int64(int16(v)) {
			return dst, cellNotBinary()
		}
		at := len(dst)
		dst = slices.Grow(dst, 6)[:at+6]
		binary.BigEndian.PutUint32(dst[at:at+4], 2)
		binary.BigEndian.PutUint16(dst[at+4:at+6], uint16(v))
		return dst, nil

	case cwptOpIntJSONBBin:
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0, 1)
		dst = strconv.AppendInt(dst, p.ints[row], 10)
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil

	case cwptOpIntFloat8Text:
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = pginput.AppendFloat8(dst, float64(p.ints[row]))
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil

	case cwptOpIntFloat8Bin:
		return appendFixed8(dst, math.Float64bits(float64(p.ints[row]))), nil

	case cwptOpIntNumericBin:
		return appendScaledIntNumericBinary(dst, p.ints[row], 0), nil

	case cwptOpTSMicrosBin:
		return appendFixed8(dst, uint64(p.ints[row])), nil

	case cwptOpTSMicrosText:
		return appendPGMicrosTextCached(dst, p, p.ints[row], false), nil

	case cwptOpTSMicrosTZText:
		return appendPGMicrosTextCached(dst, p, p.ints[row], true), nil

	case cwptOpUUIDBin:
		u, ok := p.raw.UUIDBytes(row)
		if !ok {
			return dst, colwire.ErrCorrupt
		}
		at := len(dst)
		dst = slices.Grow(dst, 20)[:at+20]
		binary.BigEndian.PutUint32(dst[at:at+4], 16)
		binary.LittleEndian.PutUint64(dst[at+4:at+12], binary.LittleEndian.Uint64(u[0:8]))
		binary.LittleEndian.PutUint64(dst[at+12:at+20], binary.LittleEndian.Uint64(u[8:16]))
		return dst, nil

	case cwptOpUUIDText:
		return appendStructuralDirect(dst, p.st, row, false, false)

	case cwptOpUUIDJSON:
		return appendStructuralDirect(dst, p.st, row, true, false)

	case cwptOpUUIDJSONBBin:
		return appendStructuralDirect(dst, p.st, row, true, true)

	case cwptOpIPv4Text:
		ip, ok := p.raw.IPv4Bytes(row)
		if !ok {
			return dst, colwire.ErrCorrupt
		}
		return appendIPv4Field(dst, ip, false, false), nil

	case cwptOpIPv4JSON:
		ip, ok := p.raw.IPv4Bytes(row)
		if !ok {
			return dst, colwire.ErrCorrupt
		}
		return appendIPv4Field(dst, ip, true, false), nil

	case cwptOpIPv4JSONBBin:
		ip, ok := p.raw.IPv4Bytes(row)
		if !ok {
			return dst, colwire.ErrCorrupt
		}
		return appendIPv4Field(dst, ip, true, true), nil

	case cwptOpFSSTText:
		var start uint32
		if row > 0 {
			start = p.fsstEnds[row-1]
		}
		val := p.fsstBuf[start:p.fsstEnds[row]]
		return appendField(dst, val), nil

	case cwptOpFSSTJSON:
		var start uint32
		if row > 0 {
			start = p.fsstEnds[row-1]
		}
		val := p.fsstBuf[start:p.fsstEnds[row]]
		dst = appendUint32(dst, uint32(len(val)+2))
		dst = append(dst, '"')
		dst = append(dst, val...)
		return append(dst, '"'), nil

	case cwptOpFSSTJSONBBin:
		var start uint32
		if row > 0 {
			start = p.fsstEnds[row-1]
		}
		val := p.fsstBuf[start:p.fsstEnds[row]]
		dst = appendUint32(dst, uint32(len(val)+3))
		dst = append(dst, 1, '"')
		dst = append(dst, val...)
		return append(dst, '"'), nil

	case cwptOpALPNumericBinFast:
		return appendScaledIntNumericBinary(dst, p.ints[row], int(p.alpScale)), nil

	case cwptOpALPNumericTextFast:
		return appendScaledIntNumericText(dst, p.ints[row], int(p.alpScale), true, false), nil

	case cwptOpALPJSONFast:
		return appendScaledIntNumericText(dst, p.ints[row], int(p.alpScale), false, false), nil

	case cwptOpALPJSONBBinFast:
		return appendScaledIntNumericText(dst, p.ints[row], int(p.alpScale), false, true), nil

	case cwptOpALPSlow:
		var tmp [64]byte
		raw, err := p.st.DecodeRow(tmp[:0], row)
		if err != nil {
			return dst, colwire.ErrCorrupt
		}
		switch p.op {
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
			if p.op == opFloat8Binary {
				return appendFixed8(dst, math.Float64bits(f)), nil
			}
			at := len(dst)
			dst = append(dst, 0, 0, 0, 0)
			dst = pginput.AppendFloat8(dst, f)
			binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
			return dst, nil
		default:
			return dst, cellTypeMismatch()
		}

	case cwptOpTSRowSlow:
		var tmp [64]byte
		raw, err := p.st.DecodeRow(tmp[:0], row)
		if err != nil {
			return dst, colwire.ErrCorrupt
		}
		return appendParsedField(dst, raw, p.op, len(dst)+maxDataRowBytes)

	case cwptOpDictSlow:
		code := int(p.ints[row])
		if code < 0 || code >= len(p.entries) {
			return dst, colwire.ErrCorrupt
		}
		if p.dictNull[code] {
			return append(dst, 0xff, 0xff, 0xff, 0xff), nil
		}
		return emitDictSlow(dst, p.entries[code], p.dictText[code], p.op)

	case cwptOpStructDirectText:
		return appendStructuralDirect(dst, p.st, row, false, false)

	case cwptOpStructDirectJSON:
		return appendStructuralDirect(dst, p.st, row, true, false)

	case cwptOpStructDirectJSONBBin:
		return appendStructuralDirect(dst, p.st, row, true, true)

	case cwptOpRawJSONBBin:
		var start uint32
		if row > 0 {
			start = p.fsstEnds[row-1]
		}
		val := p.fsstBuf[start:p.fsstEnds[row]]
		dst = appendUint32(dst, uint32(len(val)+1))
		dst = append(dst, 1)
		return append(dst, val...), nil

	case cwptOpRawDictSlow:
		var start uint32
		if row > 0 {
			start = p.fsstEnds[row-1]
		}
		val := p.fsstBuf[start:p.fsstEnds[row]]
		if len(val) == 4 && string(val) == "null" {
			return append(dst, 0xff, 0xff, 0xff, 0xff), nil
		}
		text := val
		if len(val) >= 2 && val[0] == '"' && val[len(val)-1] == '"' {
			text = val[1 : len(val)-1]
			for _, c := range text {
				if c == '\\' {
					var ok bool
					text, ok = appendUnescapedJSONString(p.dictBuf[:0], text)
					if !ok {
						return dst, colwire.ErrCorrupt
					}
					p.dictBuf = text
					break
				}
			}
		}
		return emitDictSlow(dst, val, text, p.op)

	default:
		return dst, colwire.ErrCorrupt
	}
}

func emitDictSlow(dst, raw, text []byte, op wireOp) ([]byte, error) {
	switch op {
	case opTimestamp, opTimestampTZ, opTimestampBinary, opTimestampTZBinary,
		opDateBinary, opTimeBinary, opTimeTZBinary, opIntervalBinary, opUUIDBinary,
		opBytea, opByteaBinary:
		return appendParsedField(dst, text, op, len(dst)+maxDataRowBytes)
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
		switch op {
		case opInt8, opInt4, opInt2:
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
		}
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
		dst = pginput.AppendFloat8(dst, f)
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil
	}
	return dst, cellTypeMismatch()
}

// appendScaledIntNumericBinary encodes mant * 10^(-scale) directly into
// PostgreSQL numeric binary format (base-10000 int16 groups) with zero ASCII
// formatting or parsing.
func appendScaledIntNumericBinary(dst []byte, mant int64, scale int) []byte {
	var sign uint16
	u := uint64(mant)
	if mant < 0 {
		sign = 0x4000
		u = -u
	}
	if u == 0 {
		// ndigits=0, weight=0, sign=0, dscale=scale
		return append(dst,
			0, 0, 0, 8,
			0, 0,
			0, 0,
			0, 0,
			byte(scale>>8), byte(scale),
		)
	}
	// Align fractional digits to a multiple of 4 so groups split at base 10000.
	rem := scale & 3
	if rem != 0 {
		pad := 4 - rem
		mul := pow10[pad]
		if u <= math.MaxUint64/mul {
			u *= mul
			return appendAlignedBase10000(dst, u, (scale+pad)/4, sign, uint16(scale))
		}
		// Fallback for ultra-large mantissas near uint64 limit.
		var tmp [32]byte
		buf := appendScaledDecimalDigits(tmp[:0], mant, scale, true)
		spec, _ := parsePGNumericSpec(buf)
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = appendPGNumericBinarySpec(dst, spec)
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst
	}
	return appendAlignedBase10000(dst, u, scale/4, sign, uint16(scale))
}

func appendAlignedBase10000(dst []byte, u uint64, fracGroups int, sign, dscale uint16) []byte {
	var groups [8]uint16
	n := 0
	for u > 0 {
		q := u / 10000
		groups[n] = uint16(u - q*10000)
		u = q
		n++
	}
	// Groups are stored least-significant first in groups[0:n].
	// Weight is the exponent of the most-significant group relative to decimal point.
	weight := n - 1 - fracGroups
	// Trim trailing zero groups (least significant).
	lo := 0
	for lo < n && groups[lo] == 0 {
		lo++
	}
	ndigits := n - lo
	wireLen := uint32(8 + ndigits*2)
	dst = appendUint32(dst, wireLen)
	dst = binary.BigEndian.AppendUint16(dst, uint16(ndigits))
	dst = binary.BigEndian.AppendUint16(dst, uint16(int16(weight)))
	dst = binary.BigEndian.AppendUint16(dst, sign)
	dst = binary.BigEndian.AppendUint16(dst, dscale)
	for i := n - 1; i >= lo; i-- {
		dst = binary.BigEndian.AppendUint16(dst, groups[i])
	}
	return dst
}

func appendScaledDecimalDigits(dst []byte, mant int64, scale int, stripNegZero bool) []byte {
	neg := mant < 0
	u := uint64(mant)
	if neg {
		u = -u
	}
	if stripNegZero && u == 0 {
		neg = false
	}
	var digits [24]byte
	i := len(digits)
	for u >= 100 {
		q := u / 100
		r := (u - q*100) * 2
		u = q
		i -= 2
		digits[i], digits[i+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
	}
	if u >= 10 {
		i -= 2
		digits[i], digits[i+1] = fastconv.DigitPairs[u*2], fastconv.DigitPairs[u*2+1]
	} else {
		i--
		digits[i] = byte('0' + u)
	}
	d := digits[i:]
	if neg {
		dst = append(dst, '-')
	}
	if scale == 0 {
		return append(dst, d...)
	}
	if len(d) <= scale {
		dst = append(dst, '0', '.')
		for range scale - len(d) {
			dst = append(dst, '0')
		}
		return append(dst, d...)
	}
	split := len(d) - scale
	dst = append(dst, d[:split]...)
	dst = append(dst, '.')
	return append(dst, d[split:]...)
}

func appendScaledIntNumericText(dst []byte, mant int64, scale int, stripNegZero, jsonb bool) []byte {
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	if jsonb {
		dst = append(dst, 1)
	}
	dst = appendScaledDecimalDigits(dst, mant, scale, stripNegZero)
	binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
	return dst
}

// appendPGMicrosTextCached formats PostgreSQL epoch microseconds directly using
// a 1-second formatted prefix cache and fastconv.DigitPairs without going
// through string re-parsing.
func appendPGMicrosTextCached(dst []byte, p *cwptColPlan, pgMicros int64, withTZ bool) []byte {
	unixMicros := pgMicros + pgEpochUnix*1_000_000
	sec := unixMicros / 1_000_000
	rem := int(unixMicros - sec*1_000_000)
	if rem < 0 {
		rem += 1_000_000
		sec--
	}
	at := len(dst)
	dst = slices.Grow(dst, 36)
	if sec == p.tsLastSec {
		dst = dst[:at+23]
		binary.BigEndian.PutUint32(dst[at:at+4], 0)
		out := dst[at+4 : at+23]
		buf := &p.tsSecBuf
		binary.LittleEndian.PutUint64(out[0:8], binary.LittleEndian.Uint64(buf[0:8]))
		binary.LittleEndian.PutUint64(out[8:16], binary.LittleEndian.Uint64(buf[8:16]))
		binary.LittleEndian.PutUint32(out[15:19], binary.LittleEndian.Uint32(buf[15:19]))
	} else {
		days := sec / 86400
		daySec := int(sec - days*86400)
		if daySec < 0 {
			daySec += 86400
			days--
		}
		y, m, d := civilFromDays(days)
		if y >= 0 && y <= 9999 {
			hi := (y / 100) * 2
			lo := (y % 100) * 2
			mm := m * 2
			dd := d * 2
			hh := (daySec / 3600) * 2
			mi := ((daySec % 3600) / 60) * 2
			se := (daySec % 60) * 2
			p.tsSecBuf = [19]byte{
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
			p.tsLastSec = sec
			dst = dst[:at+23]
			binary.BigEndian.PutUint32(dst[at:at+4], 0)
			copy(dst[at+4:at+23], p.tsSecBuf[:])
		} else {
			dst = append(dst, 0, 0, 0, 0)
			dst = append(appendISODate(dst, y, m, d), ' ')
			h := daySec / 3600
			mi := (daySec % 3600) / 60
			se := daySec % 60
			dst = appendISOTime(dst, h, mi, se, 0)
		}
	}
	if rem > 0 {
		dst = appendISOTimeFrac(dst, rem)
	}
	if withTZ {
		dst = append(dst, "+00"...)
	}
	binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
	return dst
}

func appendISOTimeFrac(dst []byte, micros int) []byte {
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
		return dst[:end]
	}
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
	return dst[:end]
}

func appendIPv4Field(dst []byte, ip [4]byte, quoted, jsonb bool) []byte {
	at := len(dst)
	dst = slices.Grow(dst, 22)[:at+22]
	out := dst[at : at+22]
	_ = out[21]
	pos := 4
	if jsonb {
		out[pos] = 1
		pos++
	}
	if quoted {
		out[pos] = '"'
		pos++
	}
	lut := &csb2IPv4Octets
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
	if quoted {
		out[pos] = '"'
		pos++
	}
	binary.BigEndian.PutUint32(out[0:4], uint32(pos-4))
	return dst[:at+pos]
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
