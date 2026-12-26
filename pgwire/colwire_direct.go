package pgwire

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"slices"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/fastconv"
	"github.com/thesyncim/vibedb/internal/pgv3enc"
	"github.com/thesyncim/vibejson/x/byteview"
)

type colwireDirectMode uint8

const (
	cwModeFallback colwireDirectMode = iota
	cwModeAllNull
	cwModeUniformInt
	cwModeUniformBool
	cwModeUniformString
	cwModeUniformSpelled
	cwModeUniformDecimal
	cwModeUniformFlatJSON
	cwModeMultiFlatJSON
	cwModeDirectJSON
	cwModeMixed
)

type colwireColPlan struct {
	op         wireOp
	mode       colwireDirectMode
	view       *colwire.View
	flat       colwire.FlatJSONPlan
	multi      colwire.MultiJSONPlan
	bools      []int64
	ints       []int64
	mants      []int64
	scales     []int64
	strs       *colwire.Strings
	spelled    *colwire.Strings
	bitmap     []byte
	kinds      []int64
	singleKind uint8
	at         [6]int
	nonNull    int
}

// ColwireDataRowWriter streams decoded colwire batches directly into
// PostgreSQL DataRow frames without materializing intermediate query.Cell
// slices or intermediate JSON byte buffers. Reuse one instance across batches
// for zero-allocation encoding.
type ColwireDataRowWriter struct {
	plans         []colwireColPlan
	enc           rowEncoder
	dec           *colwire.Decoder
	cols          []column
	formats       []int16
	fallback      bool
	fallbackReady bool
	verifyBuf     []byte
	cwptActive    bool
	cwpt          CWPTDataRowWriter
	uct1Out       colwire.StreamBatchOutput
}

func (w *ColwireDataRowWriter) beginCWPTBatch(dec *colwire.PassthroughDecoder, cols []column, formats []int16) error {
	w.fallback = false
	w.cwptActive = true
	return w.cwpt.beginCWPT(dec, cols, formats)
}

// Release drops references to the last decoded batch while keeping capacities.
func (w *ColwireDataRowWriter) Release() {
	if w.cwptActive {
		w.cwptActive = false
		w.cwpt.Release()
	}
	for i := range w.plans {
		w.plans[i].view = nil
		w.plans[i].bools = nil
		w.plans[i].ints = nil
		w.plans[i].mants = nil
		w.plans[i].scales = nil
		w.plans[i].strs = nil
		w.plans[i].spelled = nil
		w.plans[i].bitmap = nil
		w.plans[i].kinds = nil
		if w.plans[i].mode == cwModeMultiFlatJSON {
			w.plans[i].multi.Release()
		}
	}
	w.dec = nil
	w.cols = nil
	w.formats = nil
	w.fallback = false
	w.fallbackReady = false
	w.enc.release()
}

func (w *ColwireDataRowWriter) beginBatch(dec *colwire.Decoder, cols []column, formats []int16) error {
	w.Release()
	if dec.Columns() != len(cols) {
		return rowWidthMismatch()
	}
	w.dec = dec
	w.cols = cols
	w.formats = formats
	if dec.Rows() == 0 {
		return nil
	}
	if !w.planBatch(dec, cols, formats) {
		w.fallback = true
	}
	return nil
}

func (w *ColwireDataRowWriter) ensureFallback() error {
	if w.fallbackReady {
		return nil
	}
	w.enc.reset(w.cols, w.formats)
	for i := range w.cols {
		cells, err := w.dec.Column(i)
		if err != nil {
			return err
		}
		w.enc.cols[i].cells = cells
	}
	w.fallback = true
	w.fallbackReady = true
	return nil
}

// skipTo advances stateful column cursors to row index target after resuming a
// suspended portal. Stateless uniform modes require no work.
func (w *ColwireDataRowWriter) skipTo(target int, scratch []byte) error {
	if target <= 0 || w.fallback {
		return nil
	}
	needsSkip := false
	for i := range w.plans {
		switch w.plans[i].mode {
		case cwModeMixed, cwModeMultiFlatJSON, cwModeDirectJSON, cwModeUniformFlatJSON:
			needsSkip = true
		}
	}
	if !needsSkip {
		return nil
	}
	width := len(w.plans)
	for row := range target {
		end := maxDataRowBytes - 4*width
		for c := range width {
			p := &w.plans[c]
			end += 4
			switch p.mode {
			case cwModeUniformFlatJSON:
				scratch = p.flat.AppendRow(scratch[:0], row)
			case cwModeMultiFlatJSON:
				scratch = p.multi.AppendRow(scratch[:0], row)
			case cwModeDirectJSON:
				scratch = p.view.AppendNextJSON(scratch[:0], end)
			case cwModeMixed:
				if p.bitmap != nil && p.bitmap[row>>3]&(1<<(row&7)) != 0 {
					continue
				}
				var kind uint8
				if p.kinds != nil {
					kind = uint8(p.kinds[p.nonNull])
					p.nonNull++
				} else {
					kind = p.singleKind
				}
				p.at[kind]++
				if kind == colwire.KindJSON {
					scratch = p.view.AppendNextJSON(scratch[:0], end)
				}
			}
		}
	}
	return nil
}

func (w *ColwireDataRowWriter) appendPlannedRange(dst []byte, from, to, limit int, largest *int) ([]byte, int, error) {
	if w.cwptActive {
		return w.cwpt.appendPlannedRange(dst, from, to, limit, largest)
	}
	if w.fallback {
		if err := w.ensureFallback(); err != nil {
			return dst, from, err
		}
		w.enc.largest = *largest
		var next int
		var err error
		dst, next, err = w.enc.appendRows(dst, from, to, limit)
		*largest = w.enc.largest
		return dst, next, err
	}
	width := len(w.plans)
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
		var err error
		dst, err = w.appendPlannedRow(dst, row, width)
		if err != nil {
			if err == errDirectNeedFallback {
				dst = dst[:start]
				if ferr := w.ensureFallback(); ferr != nil {
					return dst, row, ferr
				}
				w.enc.largest = *largest
				var nextRow int
				dst, nextRow, err = w.enc.appendRows(dst, row, to, limit)
				*largest = w.enc.largest
				return dst, nextRow, err
			}
			return dst[:start], row, err
		}
		*largest = max(*largest, len(dst)-start)
	}
	return dst, to, nil
}

func (w *ColwireDataRowWriter) appendPlannedRow(dst []byte, row, width int) ([]byte, error) {
	if rowNeed := 7 + width*encodeSlack; cap(dst)-len(dst) < rowNeed {
		dst = slices.Grow(dst, rowNeed)
	}
	dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
	end := start + 5 + maxDataRowBytes - 4*width
	var err error
	for c := range width {
		p := &w.plans[c]
		end += 4
		switch p.mode {
		case cwModeAllNull:
			dst = pgv3enc.AppendNull(dst)
		case cwModeUniformInt:
			dst, err = appendDirectInt(dst, p.ints[row], p.op)
		case cwModeUniformBool:
			dst = appendDirectBool(dst, p.bools[row] != 0, p.op)
		case cwModeUniformString:
			dst, err = appendDirectString(dst, p.strs, row, p.op, end)
		case cwModeUniformSpelled:
			dst, err = appendDirectRaw(dst, p.spelled.At(row), p.op, end)
		case cwModeUniformDecimal:
			dst, err = appendDirectDecimal(dst, p.mants[row], int(p.scales[row]), p.op, end)
		case cwModeUniformFlatJSON:
			dst, err = appendDirectFlatJSON(dst, &p.flat, row, p.op, end)
		case cwModeMultiFlatJSON:
			dst, err = appendDirectMultiFlatJSON(dst, &p.multi, row, p.op, end)
		case cwModeDirectJSON:
			dst, err = appendDirectJSON(dst, p.view, p.op, end)
		case cwModeMixed:
			if p.bitmap != nil && p.bitmap[row>>3]&(1<<(row&7)) != 0 {
				dst = pgv3enc.AppendNull(dst)
				continue
			}
			var kind uint8
			if p.kinds != nil {
				kind = uint8(p.kinds[p.nonNull])
				p.nonNull++
			} else {
				kind = p.singleKind
			}
			idx := p.at[kind]
			p.at[kind] = idx + 1
			switch kind {
			case colwire.KindBool:
				dst, err = appendDirectBoolChecked(dst, p.bools[idx] != 0, p.op)
			case colwire.KindInt:
				dst, err = appendDirectInt(dst, p.ints[idx], p.op)
			case colwire.KindDecimal:
				dst, err = appendDirectDecimal(dst, p.mants[idx], int(p.scales[idx]), p.op, end)
			case colwire.KindString:
				dst, err = appendDirectString(dst, p.strs, idx, p.op, end)
			case colwire.KindSpelled:
				dst, err = appendDirectRaw(dst, p.spelled.At(idx), p.op, end)
			case colwire.KindJSON:
				dst, err = appendDirectJSON(dst, p.view, p.op, end)
			default:
				return dst[:start], cellTypeMismatch()
			}
		}
		if err != nil {
			if err == errDirectNeedFallback {
				return dst[:start], errDirectNeedFallback
			}
			return dst[:start], err
		}
	}
	if len(dst) > end {
		return dst[:start], rowTooLarge()
	}
	return pgv3enc.FinishDataRow(dst, start), nil
}

// verifyPlannedRange validates rows [from, to) without disturbing live direct
// streaming cursors. It is only called when a single batch exceeds
// retainedBuffer before the first TCP flush.
func (w *ColwireDataRowWriter) verifyPlannedRange(from, to int) error {
	if from >= to {
		return nil
	}
	if w.fallback {
		if err := w.ensureFallback(); err != nil {
			return err
		}
		return w.enc.verifyRange(from, to, w.verifyBuf[:0])
	}
	// Validate via a stateless check when every column is random-access,
	// otherwise fall back to rowEncoder verification so live cursors stay intact.
	for i := range w.plans {
		switch w.plans[i].mode {
		case cwModeMixed, cwModeMultiFlatJSON, cwModeDirectJSON, cwModeUniformFlatJSON:
			if err := w.ensureFallback(); err != nil {
				return err
			}
			return w.enc.verifyRange(from, to, w.verifyBuf[:0])
		}
	}
	scratch := w.verifyBuf[:0]
	width := len(w.plans)
	for row := from; row < to; row++ {
		var err error
		if scratch, err = w.appendPlannedRow(scratch[:0], row, width); err != nil {
			if err == errDirectNeedFallback {
				w.verifyBuf = scratch
				if ferr := w.ensureFallback(); ferr != nil {
					return ferr
				}
				return w.enc.verifyRange(row, to, w.verifyBuf[:0])
			}
			w.verifyBuf = scratch
			return err
		}
	}
	w.verifyBuf = scratch
	return nil
}

func (w *ColwireDataRowWriter) planBatch(dec *colwire.Decoder, cols []column, formats []int16) bool {
	width := len(cols)
	w.plans = slices.Grow(w.plans[:0], width)[:width]
	allDirect := true
	for i := range width {
		p := &w.plans[i]
		p.at = [6]int{}
		p.nonNull = 0
		oid, format := cols[i].typ.oid, formatFor(formats, i)&1
		if uint32(oid) < uint32(len(wireOps[0])) {
			p.op = wireOps[format][oid]
		} else {
			p.op = opUnknown
		}
		v := dec.View(i)
		p.view = v
		p.bools = v.Bools()
		p.ints = v.Ints()
		p.mants, p.scales = v.Decimals()
		p.strs = v.Strings()
		p.spelled = v.Spelled()
		p.bitmap = v.Nulls()
		p.kinds = v.Kinds()
		if v.AllNull() {
			p.mode = cwModeAllNull
			continue
		}
		if kind, uniform := v.IsUniform(); uniform {
			switch kind {
			case colwire.KindInt:
				switch p.op {
				case opInt8, opInt8Binary, opInt4, opInt4Binary, opInt2, opInt2Binary,
					opFloat8, opFloat8Binary, opJSON, opJSONBBinary, opNumeric:
					p.mode = cwModeUniformInt
					continue
				}
			case colwire.KindBool:
				switch p.op {
				case opBool, opBoolBinary, opJSON, opJSONBBinary:
					p.mode = cwModeUniformBool
					continue
				}
			case colwire.KindString:
				switch p.op {
				case opString, opJSON, opJSONBBinary,
					opTimestamp, opTimestampTZ, opTimestampBinary, opTimestampTZBinary,
					opDateBinary, opTimeBinary, opTimeTZBinary, opIntervalBinary, opUUIDBinary:
					p.mode = cwModeUniformString
					continue
				}
			case colwire.KindSpelled:
				switch p.op {
				case opJSON, opJSONBBinary, opNumeric, opString, opFloat8, opFloat8Binary:
					p.mode = cwModeUniformSpelled
					continue
				}
			case colwire.KindDecimal:
				switch p.op {
				case opJSON, opJSONBBinary, opNumeric, opFloat8, opFloat8Binary:
					p.mode = cwModeUniformDecimal
					continue
				}
			case colwire.KindJSON:
				if p.op == opJSON || p.op == opJSONBBinary {
					if dec.InitFlatJSONPlan(i, &p.flat) {
						p.mode = cwModeUniformFlatJSON
						continue
					}
					if dec.InitMultiJSONPlan(i, &p.multi) {
						p.mode = cwModeMultiFlatJSON
						continue
					}
					v.RewindJSON()
					p.mode = cwModeDirectJSON
					continue
				}
			}
			p.mode = cwModeFallback
			allDirect = false
			continue
		}
		// Non-uniform (NULLs or mixed kinds). Direct JSON streaming handles
		// KindJSON without materializing query.Cell.
		if p.op != opUnknown && p.op != opNumericBinary && p.op != opBytea && p.op != opByteaBinary {
			if v.Count(colwire.KindJSON) != 0 {
				if p.op != opJSON && p.op != opJSONBBinary {
					p.mode = cwModeFallback
					allDirect = false
					continue
				}
				v.RewindJSON()
			}
			if p.kinds == nil {
				mask := v.KindMask()
				for k := range uint8(6) {
					if mask == 1<<k {
						p.singleKind = k
						break
					}
				}
			}
			p.mode = cwModeMixed
			continue
		}
		p.mode = cwModeFallback
		allDirect = false
	}
	return allDirect
}

// AppendBatch appends PostgreSQL DataRow messages for every row in dec directly
// into dst. It avoids building intermediate query.Cell slices and renders
// single-shape shredded JSON directly into dst. If any column requires fallback
// (for example escaped strings under text OID, multi-shape JSON, or binary
// numeric), it transparently falls back to rowEncoder for guaranteed PG16
// parity.
func (w *ColwireDataRowWriter) AppendBatch(dst []byte, dec *colwire.Decoder, cols []column, formats []int16) ([]byte, error) {
	defer w.Release()
	if dec.Columns() != len(cols) {
		return dst, rowWidthMismatch()
	}
	rows := dec.Rows()
	if rows == 0 {
		return dst, nil
	}
	batchStart := len(dst)
	if !w.planBatch(dec, cols, formats) {
		return w.appendFallback(dst[:batchStart], dec, cols, formats)
	}
	width := len(w.plans)
	rowNeed := 7 + width*encodeSlack
	var start int
	for row := range rows {
		if cap(dst)-len(dst) < rowNeed {
			dst = slices.Grow(dst, rowNeed)
		}
		dst, start = pgv3enc.BeginDataRow(dst, uint16(width))
		end := start + 5 + maxDataRowBytes - 4*width
		var err error
		for c := range width {
			p := &w.plans[c]
			end += 4
			switch p.mode {
			case cwModeAllNull:
				dst = pgv3enc.AppendNull(dst)
			case cwModeUniformInt:
				dst, err = appendDirectInt(dst, p.ints[row], p.op)
			case cwModeUniformBool:
				dst = appendDirectBool(dst, p.bools[row] != 0, p.op)
			case cwModeUniformString:
				dst, err = appendDirectString(dst, p.strs, row, p.op, end)
			case cwModeUniformSpelled:
				dst, err = appendDirectRaw(dst, p.spelled.At(row), p.op, end)
			case cwModeUniformDecimal:
				dst, err = appendDirectDecimal(dst, p.mants[row], int(p.scales[row]), p.op, end)
			case cwModeUniformFlatJSON:
				dst, err = appendDirectFlatJSON(dst, &p.flat, row, p.op, end)
			case cwModeMultiFlatJSON:
				dst, err = appendDirectMultiFlatJSON(dst, &p.multi, row, p.op, end)
			case cwModeDirectJSON:
				dst, err = appendDirectJSON(dst, p.view, p.op, end)
			case cwModeMixed:
				if p.bitmap != nil && p.bitmap[row>>3]&(1<<(row&7)) != 0 {
					dst = pgv3enc.AppendNull(dst)
					continue
				}
				var kind uint8
				if p.kinds != nil {
					kind = uint8(p.kinds[p.nonNull])
					p.nonNull++
				} else {
					kind = p.singleKind
				}
				idx := p.at[kind]
				p.at[kind] = idx + 1
				switch kind {
				case colwire.KindBool:
					dst, err = appendDirectBoolChecked(dst, p.bools[idx] != 0, p.op)
				case colwire.KindInt:
					dst, err = appendDirectInt(dst, p.ints[idx], p.op)
				case colwire.KindDecimal:
					dst, err = appendDirectDecimal(dst, p.mants[idx], int(p.scales[idx]), p.op, end)
				case colwire.KindString:
					dst, err = appendDirectString(dst, p.strs, idx, p.op, end)
				case colwire.KindSpelled:
					dst, err = appendDirectRaw(dst, p.spelled.At(idx), p.op, end)
				case colwire.KindJSON:
					dst, err = appendDirectJSON(dst, p.view, p.op, end)
				default:
					return dst[:start], cellTypeMismatch()
				}
			}
			if err != nil {
				if err == errDirectNeedFallback {
					return w.appendFallback(dst[:batchStart], dec, cols, formats)
				}
				return dst[:start], err
			}
		}
		if len(dst) > end {
			return dst[:start], rowTooLarge()
		}
		dst = pgv3enc.FinishDataRow(dst, start)
	}
	return dst, nil
}

// errDirectNeedFallback signals a rare cell (such as a JSON-escaped string on
// a text OID column) that should be rendered through rowEncoder for exact parity.
var errDirectNeedFallback = errDirectFallbackType{}

type errDirectFallbackType struct{}

func (errDirectFallbackType) Error() string { return "pgwire: direct fallback" }

func (w *ColwireDataRowWriter) appendFallback(dst []byte, dec *colwire.Decoder, cols []column, formats []int16) ([]byte, error) {
	w.enc.reset(cols, formats)
	defer w.enc.release()
	for i := range cols {
		cells, err := dec.Column(i)
		if err != nil {
			return dst, err
		}
		w.enc.cols[i].cells = cells
	}
	rows := dec.Rows()
	for r := range rows {
		var err error
		if dst, err = w.enc.appendRow(dst, r); err != nil {
			return dst, err
		}
	}
	return dst, nil
}

func appendDirectInt(dst []byte, v int64, op wireOp) ([]byte, error) {
	switch op {
	case opInt8:
		return appendIntField(dst, v), nil
	case opInt8Binary:
		return pgv3enc.AppendInt64Bin(dst, v), nil
	case opInt4:
		if v != int64(int32(v)) {
			return dst, cellTypeMismatch()
		}
		return appendIntField(dst, v), nil
	case opInt4Binary:
		if v != int64(int32(v)) {
			return dst, cellTypeMismatch()
		}
		return pgv3enc.AppendInt32Bin(dst, int32(v)), nil
	case opInt2:
		if v != int64(int16(v)) {
			return dst, cellTypeMismatch()
		}
		return appendIntField(dst, v), nil
	case opInt2Binary:
		if v != int64(int16(v)) {
			return dst, cellTypeMismatch()
		}
		return pgv3enc.AppendInt16Bin(dst, int16(v)), nil
	case opFloat8:
		return pgv3enc.AppendFloat64Text(dst, float64(v)), nil
	case opFloat8Binary:
		return pgv3enc.AppendFloat64Bin(dst, float64(v)), nil
	case opJSON, opNumeric:
		return appendIntField(dst, v), nil
	case opJSONBBinary:
		return appendJSONBIntField(dst, v), nil
	default:
		return dst, cellTypeMismatch()
	}
}

// appendJSONBIntField appends v in PostgreSQL jsonb binary wire format
// ([4B len=n+1][0x01][decimal digits]) directly in place without shifting.
func appendJSONBIntField(dst []byte, v int64) []byte {
	if uint64(v) < 100 {
		if v < 10 {
			return append(dst, 0, 0, 0, 2, 1, byte('0'+v))
		}
		r := v * 2
		return append(dst, 0, 0, 0, 3, 1, fastconv.DigitPairs[r], fastconv.DigitPairs[r+1])
	}
	u, sign := uint64(v), 0
	if v < 0 {
		u, sign = -u, 1
	}
	n := bits.Len64(u|1) * 1233 >> 12
	if u >= pow10[n] {
		n++
	}
	n = max(n, 1) + sign
	at := len(dst)
	dst = dst[:at+5+n]
	out := dst[at:]
	out[0], out[1], out[2], out[3], out[4] = 0, 0, 0, byte(n+1), 1
	out = out[5:]
	if sign != 0 {
		out[0] = '-'
	}
	i := len(out)
	for u >= 100 {
		q := u / 100
		r := (u - q*100) * 2
		u = q
		i -= 2
		out[i], out[i+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
	}
	if u >= 10 {
		out[i-2], out[i-1] = fastconv.DigitPairs[u*2], fastconv.DigitPairs[u*2+1]
	} else {
		out[i-1] = byte('0' + u)
	}
	return dst
}

func appendDirectBool(dst []byte, v bool, op wireOp) []byte {
	switch op {
	case opBool:
		return pgv3enc.AppendBoolText(dst, v)
	case opBoolBinary:
		return pgv3enc.AppendBoolBin(dst, v)
	case opJSON:
		if v {
			return append(dst, 0, 0, 0, 4, 't', 'r', 'u', 'e')
		}
		return append(dst, 0, 0, 0, 5, 'f', 'a', 'l', 's', 'e')
	case opJSONBBinary:
		if v {
			return append(dst, 0, 0, 0, 5, 1, 't', 'r', 'u', 'e')
		}
		return append(dst, 0, 0, 0, 6, 1, 'f', 'a', 'l', 's', 'e')
	default:
		return dst
	}
}

func appendDirectBoolChecked(dst []byte, v bool, op wireOp) ([]byte, error) {
	switch op {
	case opBool, opBoolBinary, opJSON, opJSONBBinary:
		return appendDirectBool(dst, v, op), nil
	default:
		return dst, cellTypeMismatch()
	}
}

func appendDirectString(dst []byte, s *colwire.Strings, i int, op wireOp, end int) ([]byte, error) {
	switch op {
	case opJSON:
		q, ok := s.QuotedAt(i)
		if !ok {
			return dst, errDirectNeedFallback
		}
		if len(dst)+4+len(q) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, q), nil
	case opJSONBBinary:
		q, ok := s.QuotedAt(i)
		if !ok {
			return dst, errDirectNeedFallback
		}
		if len(dst)+5+len(q) > end {
			return dst, rowTooLarge()
		}
		return append(append(appendUint32(dst, uint32(1+len(q))), 1), q...), nil
	case opString:
		raw := s.At(i)
		if bytes.IndexByte(raw, '\\') >= 0 {
			return dst, errDirectNeedFallback
		}
		if len(dst)+4+len(raw) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, raw), nil
	default:
		raw := s.At(i)
		if bytes.IndexByte(raw, '\\') >= 0 {
			return dst, errDirectNeedFallback
		}
		return appendParsedField(dst, raw, op, end)
	}
}

// findJSONEscape returns the index of the first byte requiring JSON string
// unescaping ('"', '\\', or control byte < 0x20), or -1 if s is plain.
// Swap to SIMD FindJSONEscape when available.
func findJSONEscape(s []byte) int {
	for i, b := range s {
		if b < 0x20 || b == '\\' || b == '"' {
			return i
		}
	}
	return -1
}

func appendUnescapedJSONStringField(dst, inner []byte, end int) ([]byte, error) {
	lenAt := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	pos := 0
	for pos < len(inner) {
		idx := findJSONEscape(inner[pos:])
		if idx < 0 {
			if len(dst)+len(inner)-pos > end {
				return dst, rowTooLarge()
			}
			dst = append(dst, inner[pos:]...)
			break
		}
		if idx > 0 {
			if len(dst)+idx > end {
				return dst, rowTooLarge()
			}
			dst = append(dst, inner[pos:pos+idx]...)
			pos += idx
		}
		c := inner[pos]
		if c != '\\' || pos+1 >= len(inner) {
			return dst, errDirectNeedFallback
		}
		esc := inner[pos+1]
		pos += 2
		var b byte
		switch esc {
		case '"', '\\', '/':
			b = esc
		case 'b':
			b = '\b'
		case 'f':
			b = '\f'
		case 'n':
			b = '\n'
		case 'r':
			b = '\r'
		case 't':
			b = '\t'
		case 'u':
			if pos+4 > len(inner) {
				return dst, errDirectNeedFallback
			}
			r, ok := parseHex4(inner[pos : pos+4])
			if !ok {
				return dst, errDirectNeedFallback
			}
			pos += 4
			if utf16.IsSurrogate(r) {
				if pos+6 > len(inner) || inner[pos] != '\\' || inner[pos+1] != 'u' {
					return dst, errDirectNeedFallback
				}
				r2, ok := parseHex4(inner[pos+2 : pos+6])
				if !ok {
					return dst, errDirectNeedFallback
				}
				decoded := utf16.DecodeRune(r, r2)
				if decoded == utf8.RuneError {
					return dst, errDirectNeedFallback
				}
				r = decoded
				pos += 6
			}
			if len(dst)+utf8.RuneLen(r) > end {
				return dst, rowTooLarge()
			}
			dst = utf8.AppendRune(dst, r)
			continue
		default:
			return dst, errDirectNeedFallback
		}
		if len(dst)+1 > end {
			return dst, rowTooLarge()
		}
		dst = append(dst, b)
	}
	if len(dst) > end {
		return dst, rowTooLarge()
	}
	binary.BigEndian.PutUint32(dst[lenAt:], uint32(len(dst)-lenAt-4))
	return dst, nil
}

func parseHex4(b []byte) (rune, bool) {
	var v rune
	for i := range 4 {
		c := b[i]
		var d rune
		switch {
		case c >= '0' && c <= '9':
			d = rune(c - '0')
		case c >= 'a' && c <= 'f':
			d = rune(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			d = rune(c - 'A' + 10)
		default:
			return 0, false
		}
		v = v<<4 | d
	}
	return v, true
}

func appendDirectRaw(dst, raw []byte, op wireOp, end int) ([]byte, error) {
	switch op {
	case opString:
		if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
			return dst, cellTypeMismatch()
		}
		return appendUnescapedJSONStringField(dst, raw[1:len(raw)-1], end)
	case opJSON:
		if len(raw) == 0 {
			return dst, cellTypeMismatch()
		}
		if len(dst)+4+len(raw) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, raw), nil
	case opJSONBBinary:
		if len(raw) == 0 {
			return dst, cellTypeMismatch()
		}
		if len(dst)+5+len(raw) > end {
			return dst, rowTooLarge()
		}
		return append(append(appendUint32(dst, uint32(1+len(raw))), 1), raw...), nil
	case opNumeric:
		if hasExponent(raw) {
			return dst, errDirectNeedFallback
		}
		if len(raw) > 1 && raw[0] == '-' && raw[1] == '0' && isZero(raw) {
			raw = raw[1:]
		}
		if len(dst)+4+len(raw) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, raw), nil
	case opFloat8:
		if len(raw) == 0 || (raw[0] != '-' && (raw[0] < '0' || raw[0] > '9')) {
			return dst, cellTypeMismatch()
		}
		f, err := strconv.ParseFloat(byteview.String(raw), 64)
		if err != nil {
			return dst, cellTypeMismatch()
		}
		return pgv3enc.AppendFloat64Text(dst, f), nil
	case opFloat8Binary:
		if len(raw) == 0 || (raw[0] != '-' && (raw[0] < '0' || raw[0] > '9')) {
			return dst, cellTypeMismatch()
		}
		f, err := strconv.ParseFloat(byteview.String(raw), 64)
		if err != nil {
			return dst, cellTypeMismatch()
		}
		return pgv3enc.AppendFloat64Bin(dst, f), nil
	default:
		return dst, cellTypeMismatch()
	}
}

func appendDirectDecimal(dst []byte, mant int64, scale int, op wireOp, end int) ([]byte, error) {
	switch op {
	case opJSON, opNumeric:
		lenAt := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = colwire.AppendDecimal(dst, mant, scale)
		if len(dst) > end {
			return dst, rowTooLarge()
		}
		binary.BigEndian.PutUint32(dst[lenAt:], uint32(len(dst)-lenAt-4))
		return dst, nil
	case opJSONBBinary:
		lenAt := len(dst)
		dst = append(dst, 0, 0, 0, 0, 1)
		dst = colwire.AppendDecimal(dst, mant, scale)
		if len(dst) > end {
			return dst, rowTooLarge()
		}
		binary.BigEndian.PutUint32(dst[lenAt:], uint32(len(dst)-lenAt-4))
		return dst, nil
	case opFloat8:
		return pgv3enc.AppendFloat64Text(dst, colwire.DecimalFloat64(mant, scale)), nil
	case opFloat8Binary:
		return pgv3enc.AppendFloat64Bin(dst, colwire.DecimalFloat64(mant, scale)), nil
	default:
		return dst, cellTypeMismatch()
	}
}

func appendDirectFlatJSON(dst []byte, plan *colwire.FlatJSONPlan, row int, op wireOp, end int) ([]byte, error) {
	lenAt := len(dst)
	if op == opJSONBBinary {
		dst = append(dst, 0, 0, 0, 0, 1)
	} else {
		dst = append(dst, 0, 0, 0, 0)
	}
	dst = plan.AppendRow(dst, row)
	if len(dst) > end {
		return dst, rowTooLarge()
	}
	binary.BigEndian.PutUint32(dst[lenAt:], uint32(len(dst)-lenAt-4))
	return dst, nil
}

func appendDirectMultiFlatJSON(dst []byte, plan *colwire.MultiJSONPlan, row int, op wireOp, end int) ([]byte, error) {
	lenAt := len(dst)
	if op == opJSONBBinary {
		dst = append(dst, 0, 0, 0, 0, 1)
	} else {
		dst = append(dst, 0, 0, 0, 0)
	}
	dst = plan.AppendRow(dst, row)
	if len(dst) > end {
		return dst, rowTooLarge()
	}
	binary.BigEndian.PutUint32(dst[lenAt:], uint32(len(dst)-lenAt-4))
	return dst, nil
}

func appendDirectJSON(dst []byte, view *colwire.View, op wireOp, end int) ([]byte, error) {
	lenAt := len(dst)
	if op == opJSONBBinary {
		dst = append(dst, 0, 0, 0, 0, 1)
	} else {
		dst = append(dst, 0, 0, 0, 0)
	}
	dst = view.AppendNextJSON(dst, end)
	if len(dst) > end {
		return dst, rowTooLarge()
	}
	binary.BigEndian.PutUint32(dst[lenAt:], uint32(len(dst)-lenAt-4))
	return dst, nil
}

// writeColwireBatch writes every row in dec straight into w's unified output
// buffer using cw's reusable state.
func writeColwireBatch(w *writer, cw *ColwireDataRowWriter, dec *colwire.Decoder, cols []column, formats []int16) error {
	if w.err != nil {
		return w.err
	}
	start := len(w.out)
	var err error
	w.out, err = cw.AppendBatch(w.out, dec, cols, formats)
	if err != nil {
		w.out = w.out[:start]
		return err
	}
	w.sent += int64(len(w.out) - start)
	w.maybeFlush()
	return w.err
}

// AppendColumnarFrame decodes either a UCT1 frame ("UCT1") or a legacy CSB2
// frame ("CSB2") directly into PostgreSQL DataRow messages appended to dst.
// Reusing cw, uctSc, and csbDec performs zero allocations once buffers are warm.
func (w *ColwireDataRowWriter) AppendColumnarFrame(
	dst []byte,
	frame []byte,
	spec []colwire.StreamColSpec,
	cols []column,
	formats []int16,
	uctSc *colwire.UCT1WireScratch,
	csbDec *colwire.StreamBatchDecoder,
) ([]byte, bool, error) {
	if len(spec) != len(cols) {
		return dst, false, rowWidthMismatch()
	}
	usedUCT1, err := colwire.DecodeColumnarFrameInto(&w.uct1Out, frame, spec, uctSc, csbDec)
	if err != nil {
		return dst, usedUCT1, err
	}
	rows := w.uct1Out.RowCount
	if rows == 0 {
		return dst, usedUCT1, nil
	}
	width := len(cols)
	w.plans = slices.Grow(w.plans[:0], width)[:width]
	for i := range width {
		oid, format := cols[i].typ.oid, formatFor(formats, i)&1
		if uint32(oid) < uint32(len(wireOps[0])) {
			w.plans[i].op = wireOps[format][oid]
		} else {
			w.plans[i].op = opUnknown
		}
	}
	batchStart := len(dst)
	rowNeed := 7 + width*encodeSlack
	var start int
	for row := range rows {
		if cap(dst)-len(dst) < rowNeed {
			dst = slices.Grow(dst, rowNeed)
		}
		dst, start = pgv3enc.BeginDataRow(dst, uint16(width))
		end := start + 5 + maxDataRowBytes - 4*width
		for c := range width {
			op := w.plans[c].op
			end += 4
			switch spec[c].Type {
			case colwire.StreamColInt64:
				dst, err = appendDirectInt(dst, w.uct1Out.Cols[c].Ints[row], op)
			case colwire.StreamColFloat64:
				v := w.uct1Out.Cols[c].Floats[row]
				switch op {
				case opFloat8Binary:
					dst = pgv3enc.AppendFloat64Bin(dst, v)
				case opFloat8, opJSON, opNumeric:
					dst = pgv3enc.AppendFloat64Text(dst, v)
				default:
					return dst[:batchStart], usedUCT1, cellTypeMismatch()
				}
			case colwire.StreamColDecimal, colwire.StreamColDict, colwire.StreamColStructural:
				raw := w.uct1Out.Cols[c].Strings[row]
				if len(dst)+4+len(raw) > end {
					return dst[:batchStart], usedUCT1, rowTooLarge()
				}
				switch op {
				case opString, opJSON, opNumeric:
					dst = pgv3enc.AppendBytes(dst, raw)
				case opJSONBBinary:
					if len(dst)+5+len(raw) > end {
						return dst[:batchStart], usedUCT1, rowTooLarge()
					}
					dst = append(append(appendUint32(dst, uint32(1+len(raw))), 1), raw...)
				default:
					dst, err = appendParsedField(dst, raw, op, end)
				}
			default:
				return dst[:batchStart], usedUCT1, cellTypeMismatch()
			}
			if err != nil {
				return dst[:batchStart], usedUCT1, err
			}
		}
		if len(dst) > end {
			return dst[:batchStart], usedUCT1, rowTooLarge()
		}
		dst = pgv3enc.FinishDataRow(dst, start)
	}
	return dst, usedUCT1, nil
}
