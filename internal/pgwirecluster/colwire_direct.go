package pgwirecluster

import (
	"bytes"
	"encoding/binary"
	"github.com/thesyncim/vibedb/pgwire"
	"math/bits"
	"slices"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/pgv3enc"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/fastconv"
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
	op         pgwire.WireOp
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
	enc           pgwire.CellRowEncoder
	dec           *colwire.Decoder
	cols          []pgwire.DirectColumn
	formats       []int16
	fallback      bool
	fallbackReady bool
	verifyBuf     []byte
	cwptActive    bool
	cwpt          CWPTDataRowWriter
}

func (w *ColwireDataRowWriter) beginCWPTBatch(dec *colwire.PassthroughDecoder, cols []pgwire.DirectColumn, formats []int16) error {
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
	w.enc.Release()
}

func (w *ColwireDataRowWriter) beginBatch(dec *colwire.Decoder, cols []pgwire.DirectColumn, formats []int16) error {
	w.Release()
	if dec.Columns() != len(cols) {
		return pgwire.RowWidthMismatch()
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
	w.enc.Reset(w.cols, w.formats)
	for i := range w.cols {
		cells, err := w.dec.Column(i)
		if err != nil {
			return err
		}
		w.enc.SetColumn(i, cells)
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
		end := pgwire.MaxDataRowBytes - 4*width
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

// AppendRange implements pgwire.DirectBatchWriter without escaping largest.
func (w *ColwireDataRowWriter) AppendRange(dst []byte, from, to, limit, largest int) ([]byte, int, int, error) {
	dst, next, err := w.appendPlannedRange(dst, from, to, limit, &largest)
	return dst, next, largest, err
}

// VerifyRange implements pgwire.DirectBatchWriter.
func (w *ColwireDataRowWriter) VerifyRange(from, to int) error {
	return w.verifyPlannedRange(from, to)
}

func (w *ColwireDataRowWriter) appendPlannedRange(dst []byte, from, to, limit int, largest *int) ([]byte, int, error) {
	if w.cwptActive {
		return w.cwpt.appendPlannedRange(dst, from, to, limit, largest)
	}
	if w.fallback {
		if err := w.ensureFallback(); err != nil {
			return dst, from, err
		}
		var next int
		var err error
		dst, next, *largest, err = w.enc.AppendRange(dst, from, to, limit, *largest)
		return dst, next, err
	}
	width := len(w.plans)
	for row := from; row < to; row++ {
		start := len(dst)
		next := start + *largest + pgwire.EncodeSlack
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
				var nextRow int
				dst, nextRow, *largest, err = w.enc.AppendRange(dst, row, to, limit, *largest)
				return dst, nextRow, err
			}
			return dst[:start], row, err
		}
		*largest = max(*largest, len(dst)-start)
	}
	return dst, to, nil
}

func (w *ColwireDataRowWriter) appendPlannedRow(dst []byte, row, width int) ([]byte, error) {
	if rowNeed := 7 + width*pgwire.EncodeSlack; cap(dst)-len(dst) < rowNeed {
		dst = slices.Grow(dst, rowNeed)
	}
	dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
	end := start + 5 + pgwire.MaxDataRowBytes - 4*width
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
				return dst[:start], pgwire.CellTypeMismatch()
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
		return dst[:start], pgwire.RowTooLarge()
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
		return w.enc.VerifyRange(from, to, w.verifyBuf[:0])
	}
	// Validate via a stateless check when every column is random-access,
	// otherwise fall back to rowEncoder verification so live cursors stay intact.
	for i := range w.plans {
		switch w.plans[i].mode {
		case cwModeMixed, cwModeMultiFlatJSON, cwModeDirectJSON, cwModeUniformFlatJSON:
			if err := w.ensureFallback(); err != nil {
				return err
			}
			return w.enc.VerifyRange(from, to, w.verifyBuf[:0])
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
				return w.enc.VerifyRange(row, to, w.verifyBuf[:0])
			}
			w.verifyBuf = scratch
			return err
		}
	}
	w.verifyBuf = scratch
	return nil
}

func (w *ColwireDataRowWriter) planBatch(dec *colwire.Decoder, cols []pgwire.DirectColumn, formats []int16) bool {
	width := len(cols)
	w.plans = slices.Grow(w.plans[:0], width)[:width]
	allDirect := true
	for i := range width {
		p := &w.plans[i]
		p.at = [6]int{}
		p.nonNull = 0
		oid, format := cols[i].OID, pgwire.FormatFor(formats, i)&1
		p.op = pgwire.FastWireOp(oid, format)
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
				case pgwire.OpInt8, pgwire.OpInt8Binary, pgwire.OpInt4, pgwire.OpInt4Binary, pgwire.OpInt2, pgwire.OpInt2Binary,
					pgwire.OpFloat8, pgwire.OpFloat8Binary, pgwire.OpJSON, pgwire.OpJSONBBinary, pgwire.OpNumeric:
					p.mode = cwModeUniformInt
					continue
				}
			case colwire.KindBool:
				switch p.op {
				case pgwire.OpBool, pgwire.OpBoolBinary, pgwire.OpJSON, pgwire.OpJSONBBinary:
					p.mode = cwModeUniformBool
					continue
				}
			case colwire.KindString:
				switch p.op {
				case pgwire.OpString, pgwire.OpJSON, pgwire.OpJSONBBinary,
					pgwire.OpTimestamp, pgwire.OpTimestampTZ, pgwire.OpTimestampBinary, pgwire.OpTimestampTZBinary,
					pgwire.OpDateBinary, pgwire.OpTimeBinary, pgwire.OpTimeTZBinary, pgwire.OpIntervalBinary, pgwire.OpUUIDBinary:
					p.mode = cwModeUniformString
					continue
				}
			case colwire.KindSpelled:
				switch p.op {
				case pgwire.OpJSON, pgwire.OpJSONBBinary, pgwire.OpNumeric, pgwire.OpString, pgwire.OpFloat8, pgwire.OpFloat8Binary:
					p.mode = cwModeUniformSpelled
					continue
				}
			case colwire.KindDecimal:
				switch p.op {
				case pgwire.OpJSON, pgwire.OpJSONBBinary, pgwire.OpNumeric, pgwire.OpFloat8, pgwire.OpFloat8Binary:
					p.mode = cwModeUniformDecimal
					continue
				}
			case colwire.KindJSON:
				if p.op == pgwire.OpJSON || p.op == pgwire.OpJSONBBinary {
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
		if p.op != pgwire.OpUnknown && p.op != pgwire.OpNumericBinary && p.op != pgwire.OpBytea && p.op != pgwire.OpByteaBinary {
			if v.Count(colwire.KindJSON) != 0 {
				if p.op != pgwire.OpJSON && p.op != pgwire.OpJSONBBinary {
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
func (w *ColwireDataRowWriter) AppendBatch(dst []byte, dec *colwire.Decoder, cols []pgwire.DirectColumn, formats []int16) ([]byte, error) {
	defer w.Release()
	if dec.Columns() != len(cols) {
		return dst, pgwire.RowWidthMismatch()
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
	for row := range rows {
		start := len(dst)
		var err error
		dst, err = w.appendPlannedRow(dst, row, width)
		if err != nil {
			if err == errDirectNeedFallback {
				return w.appendFallback(dst[:batchStart], dec, cols, formats)
			}
			return dst[:start], err
		}
	}
	return dst, nil
}

// errDirectNeedFallback signals a rare cell (such as a JSON-escaped string on
// a text OID column) that should be rendered through rowEncoder for exact parity.
var errDirectNeedFallback = errDirectFallbackType{}

type errDirectFallbackType struct{}

func (errDirectFallbackType) Error() string { return "pgwire: direct fallback" }

func (w *ColwireDataRowWriter) appendFallback(dst []byte, dec *colwire.Decoder, cols []pgwire.DirectColumn, formats []int16) ([]byte, error) {
	w.enc.Reset(cols, formats)
	defer w.enc.Release()
	for i := range cols {
		cells, err := dec.Column(i)
		if err != nil {
			return dst, err
		}
		w.enc.SetColumn(i, cells)
	}
	rows := dec.Rows()
	for r := range rows {
		var err error
		if dst, err = w.enc.AppendRow(dst, r); err != nil {
			return dst, err
		}
	}
	return dst, nil
}

func appendDirectInt(dst []byte, v int64, op pgwire.WireOp) ([]byte, error) {
	switch op {
	case pgwire.OpInt8:
		return pgwire.AppendIntField(dst, v), nil
	case pgwire.OpInt8Binary:
		return pgv3enc.AppendInt64Bin(dst, v), nil
	case pgwire.OpInt4:
		if v != int64(int32(v)) {
			return dst, pgwire.CellTypeMismatch()
		}
		return pgwire.AppendIntField(dst, v), nil
	case pgwire.OpInt4Binary:
		if v != int64(int32(v)) {
			return dst, pgwire.CellTypeMismatch()
		}
		return pgv3enc.AppendInt32Bin(dst, int32(v)), nil
	case pgwire.OpInt2:
		if v != int64(int16(v)) {
			return dst, pgwire.CellTypeMismatch()
		}
		return pgwire.AppendIntField(dst, v), nil
	case pgwire.OpInt2Binary:
		if v != int64(int16(v)) {
			return dst, pgwire.CellTypeMismatch()
		}
		return pgv3enc.AppendInt16Bin(dst, int16(v)), nil
	case pgwire.OpFloat8:
		return pgv3enc.AppendFloat64Text(dst, float64(v)), nil
	case pgwire.OpFloat8Binary:
		return pgv3enc.AppendFloat64Bin(dst, float64(v)), nil
	case pgwire.OpJSON, pgwire.OpNumeric:
		return pgwire.AppendIntField(dst, v), nil
	case pgwire.OpJSONBBinary:
		return appendJSONBIntField(dst, v), nil
	default:
		return dst, pgwire.CellTypeMismatch()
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
	if u >= pgwire.Pow10(n) {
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

func appendDirectBool(dst []byte, v bool, op pgwire.WireOp) []byte {
	switch op {
	case pgwire.OpBool:
		return pgv3enc.AppendBoolText(dst, v)
	case pgwire.OpBoolBinary:
		return pgv3enc.AppendBoolBin(dst, v)
	case pgwire.OpJSON:
		if v {
			return append(dst, 0, 0, 0, 4, 't', 'r', 'u', 'e')
		}
		return append(dst, 0, 0, 0, 5, 'f', 'a', 'l', 's', 'e')
	case pgwire.OpJSONBBinary:
		if v {
			return append(dst, 0, 0, 0, 5, 1, 't', 'r', 'u', 'e')
		}
		return append(dst, 0, 0, 0, 6, 1, 'f', 'a', 'l', 's', 'e')
	default:
		return dst
	}
}

func appendDirectBoolChecked(dst []byte, v bool, op pgwire.WireOp) ([]byte, error) {
	switch op {
	case pgwire.OpBool, pgwire.OpBoolBinary, pgwire.OpJSON, pgwire.OpJSONBBinary:
		return appendDirectBool(dst, v, op), nil
	default:
		return dst, pgwire.CellTypeMismatch()
	}
}

func appendDirectString(dst []byte, s *colwire.Strings, i int, op pgwire.WireOp, end int) ([]byte, error) {
	switch op {
	case pgwire.OpJSON:
		q, ok := s.QuotedAt(i)
		if !ok {
			return dst, errDirectNeedFallback
		}
		return appendBoundedField(dst, q, end)
	case pgwire.OpJSONBBinary:
		q, ok := s.QuotedAt(i)
		if !ok {
			return dst, errDirectNeedFallback
		}
		return appendBoundedJSONBField(dst, q, end)
	case pgwire.OpString:
		raw := s.At(i)
		if bytes.IndexByte(raw, '\\') >= 0 {
			return dst, errDirectNeedFallback
		}
		return appendBoundedField(dst, raw, end)
	default:
		raw := s.At(i)
		if bytes.IndexByte(raw, '\\') >= 0 {
			return dst, errDirectNeedFallback
		}
		return pgwire.AppendParsedField(dst, raw, op, end)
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
				return dst, pgwire.RowTooLarge()
			}
			dst = append(dst, inner[pos:]...)
			break
		}
		if idx > 0 {
			if len(dst)+idx > end {
				return dst, pgwire.RowTooLarge()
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
				return dst, pgwire.RowTooLarge()
			}
			dst = utf8.AppendRune(dst, r)
			continue
		default:
			return dst, errDirectNeedFallback
		}
		if len(dst)+1 > end {
			return dst, pgwire.RowTooLarge()
		}
		dst = append(dst, b)
	}
	if len(dst) > end {
		return dst, pgwire.RowTooLarge()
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

func appendDirectRaw(dst, raw []byte, op pgwire.WireOp, end int) ([]byte, error) {
	switch op {
	case pgwire.OpString:
		if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
			return dst, pgwire.CellTypeMismatch()
		}
		return appendUnescapedJSONStringField(dst, raw[1:len(raw)-1], end)
	case pgwire.OpJSON:
		if len(raw) == 0 {
			return dst, pgwire.CellTypeMismatch()
		}
		return appendBoundedField(dst, raw, end)
	case pgwire.OpJSONBBinary:
		if len(raw) == 0 {
			return dst, pgwire.CellTypeMismatch()
		}
		return appendBoundedJSONBField(dst, raw, end)
	case pgwire.OpNumeric:
		if pgwire.HasExponent(raw) {
			return dst, errDirectNeedFallback
		}
		return appendBoundedField(dst, trimNegZero(raw), end)
	case pgwire.OpFloat8, pgwire.OpFloat8Binary:
		if len(raw) == 0 || (raw[0] != '-' && (raw[0] < '0' || raw[0] > '9')) {
			return dst, pgwire.CellTypeMismatch()
		}
		f, err := strconv.ParseFloat(byteview.String(raw), 64)
		if err != nil {
			return dst, pgwire.CellTypeMismatch()
		}
		if op == pgwire.OpFloat8Binary {
			return pgv3enc.AppendFloat64Bin(dst, f), nil
		}
		return pgv3enc.AppendFloat64Text(dst, f), nil
	default:
		return dst, pgwire.CellTypeMismatch()
	}
}

func beginFramedJSON(dst []byte, op pgwire.WireOp) ([]byte, int) {
	lenAt := len(dst)
	if op == pgwire.OpJSONBBinary {
		return append(dst, 0, 0, 0, 0, 1), lenAt
	}
	return append(dst, 0, 0, 0, 0), lenAt
}

func finishFramedJSON(dst []byte, lenAt, end int) ([]byte, error) {
	if len(dst) > end {
		return dst, pgwire.RowTooLarge()
	}
	binary.BigEndian.PutUint32(dst[lenAt:], uint32(len(dst)-lenAt-4))
	return dst, nil
}

func appendDirectDecimal(dst []byte, mant int64, scale int, op pgwire.WireOp, end int) ([]byte, error) {
	switch op {
	case pgwire.OpJSON, pgwire.OpNumeric, pgwire.OpJSONBBinary:
		var lenAt int
		dst, lenAt = beginFramedJSON(dst, op)
		dst = colwire.AppendDecimal(dst, mant, scale)
		return finishFramedJSON(dst, lenAt, end)
	case pgwire.OpFloat8:
		return pgv3enc.AppendFloat64Text(dst, colwire.DecimalFloat64(mant, scale)), nil
	case pgwire.OpFloat8Binary:
		return pgv3enc.AppendFloat64Bin(dst, colwire.DecimalFloat64(mant, scale)), nil
	default:
		return dst, pgwire.CellTypeMismatch()
	}
}

func appendDirectFlatJSON(dst []byte, plan *colwire.FlatJSONPlan, row int, op pgwire.WireOp, end int) ([]byte, error) {
	dst, lenAt := beginFramedJSON(dst, op)
	return finishFramedJSON(plan.AppendRow(dst, row), lenAt, end)
}

func appendDirectMultiFlatJSON(dst []byte, plan *colwire.MultiJSONPlan, row int, op pgwire.WireOp, end int) ([]byte, error) {
	dst, lenAt := beginFramedJSON(dst, op)
	return finishFramedJSON(plan.AppendRow(dst, row), lenAt, end)
}

func appendDirectJSON(dst []byte, view *colwire.View, op pgwire.WireOp, end int) ([]byte, error) {
	dst, lenAt := beginFramedJSON(dst, op)
	return finishFramedJSON(view.AppendNextJSON(dst, end), lenAt, end)
}
