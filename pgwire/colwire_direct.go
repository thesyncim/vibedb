package pgwire

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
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
	cwModeMixed
)

type colwireColPlan struct {
	op      wireOp
	mode    colwireDirectMode
	view    *colwire.View
	flat    colwire.FlatJSONPlan
	bools   []int64
	ints    []int64
	mants   []int64
	scales  []int64
	strs    *colwire.Strings
	spelled *colwire.Strings
	bitmap  []byte
	kinds   []int64
	at      [6]int
	nonNull int
}

// ColwireDataRowWriter streams decoded colwire batches directly into
// PostgreSQL DataRow frames without materializing intermediate query.Cell
// slices or intermediate JSON byte buffers. Reuse one instance across batches
// for zero-allocation encoding.
type ColwireDataRowWriter struct {
	plans []colwireColPlan
	enc   rowEncoder
}

// Release drops references to the last decoded batch while keeping capacities.
func (w *ColwireDataRowWriter) Release() {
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
	}
	w.enc.release()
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
				case opJSON, opJSONBBinary, opNumeric:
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
				if (p.op == opJSON || p.op == opJSONBBinary) && dec.InitFlatJSONPlan(i, &p.flat) {
					p.mode = cwModeUniformFlatJSON
					continue
				}
			}
			p.mode = cwModeFallback
			allDirect = false
			continue
		}
		// Non-uniform (NULLs or mixed kinds) without raw nested JSON.
		if v.Count(colwire.KindJSON) == 0 && p.op != opUnknown && p.op != opNumericBinary && p.op != opBytea && p.op != opByteaBinary {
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
	for row := range rows {
		start := len(dst)
		end := start + 5 + maxDataRowBytes - 4*width
		if cap(dst)-len(dst) < encodeSlack {
			dst = slices.Grow(dst, encodeSlack)
		}
		dst = append(dst, msgDataRow, 0, 0, 0, 0, byte(width>>8), byte(width))
		var err error
		for c := range width {
			p := &w.plans[c]
			end += 4
			if cap(dst)-len(dst) < encodeSlack {
				dst = slices.Grow(dst, encodeSlack)
			}
			switch p.mode {
			case cwModeAllNull:
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
			case cwModeMixed:
				if p.bitmap != nil && p.bitmap[row>>3]&(1<<(row&7)) != 0 {
					dst = append(dst, 0xff, 0xff, 0xff, 0xff)
					continue
				}
				var kind uint8
				if p.kinds != nil {
					kind = uint8(p.kinds[p.nonNull])
					p.nonNull++
				} else {
					for k := range uint8(6) {
						if p.view.KindMask() == 1<<k {
							kind = k
							break
						}
					}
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
		binary.BigEndian.PutUint32(dst[start+1:], uint32(len(dst)-start-1))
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
		return appendFixed8(dst, uint64(v)), nil
	case opInt4:
		if v != int64(int32(v)) {
			return dst, cellTypeMismatch()
		}
		return appendIntField(dst, v), nil
	case opInt4Binary:
		if v != int64(int32(v)) {
			return dst, cellTypeMismatch()
		}
		return append(dst, 0, 0, 0, 4, byte(v>>24), byte(v>>16), byte(v>>8), byte(v)), nil
	case opInt2:
		if v != int64(int16(v)) {
			return dst, cellTypeMismatch()
		}
		return appendIntField(dst, v), nil
	case opInt2Binary:
		if v != int64(int16(v)) {
			return dst, cellTypeMismatch()
		}
		return append(dst, 0, 0, 0, 2, byte(v>>8), byte(v)), nil
	case opFloat8:
		at := len(dst)
		dst = appendFloat8Text(append(dst, 0, 0, 0, 0), float64(v))
		dst[at+3] = byte(len(dst) - at - 4)
		return dst, nil
	case opFloat8Binary:
		return appendFixed8(dst, math.Float64bits(float64(v))), nil
	case opJSON, opNumeric:
		return appendIntField(dst, v), nil
	case opJSONBBinary:
		at := len(dst)
		dst = appendIntField(dst, v)
		// Shift digits by 1 to insert jsonb binary version byte 0x01.
		dst = append(dst, 0)
		copy(dst[at+5:], dst[at+4:len(dst)-1])
		dst[at+4] = 1
		dst[at+3]++
		return dst, nil
	default:
		return dst, cellTypeMismatch()
	}
}

func appendDirectBool(dst []byte, v bool, op wireOp) []byte {
	switch op {
	case opBool:
		b := byte('f')
		if v {
			b = 't'
		}
		return append(dst, 0, 0, 0, 1, b)
	case opBoolBinary:
		b := byte(0)
		if v {
			b = 1
		}
		return append(dst, 0, 0, 0, 1, b)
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

func appendDirectRaw(dst, raw []byte, op wireOp, end int) ([]byte, error) {
	switch op {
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
	case opFloat8, opFloat8Binary:
		return dst, errDirectNeedFallback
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

// writeColwireBatch writes every row in dec straight into w's connection send
// buffer using cw's reusable state.
func writeColwireBatch(w *writer, cw *ColwireDataRowWriter, dec *colwire.Decoder, cols []column, formats []int16) error {
	var err error
	w.buf, err = cw.AppendBatch(w.buf[:0], dec, cols, formats)
	if err != nil {
		return err
	}
	w.write(w.buf)
	return w.err
}
