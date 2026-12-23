package pgwire

import (
	"encoding/binary"
	"net/netip"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// oidInetLateMat is PostgreSQL's pg_type.oid for inet.
const oidInetLateMat int32 = 869

// LateMatColumn describes one projected column's PostgreSQL wire OID and format
// code (0 = text, 1 = binary).
type LateMatColumn struct {
	OID    int32
	Format int16
}

// LateMatDataRowWriter encodes rows emitted by durable.Table.ExecuteLateMat or
// storeio.CompactPrimaryStripeView.ExecuteLateMat directly into PostgreSQL v3
// DataRow frames (text, binary, or mixed per-column formats) without allocating
// intermediate query.Cell slices or JSON buffers.
//
// Reuse one instance across queries for zero heap allocations when warm.
type LateMatDataRowWriter struct {
	dst     []byte
	cols    []LateMatColumn
	ops     []wireOp
	err     error
	rows    int
	scratch durable.DurableLateMatScratch
}

// Reset prepares w to append DataRow frames for cols. Existing buffer capacity
// and durable scratch storage are retained across calls.
func (w *LateMatDataRowWriter) Reset(dst []byte, cols []LateMatColumn) {
	w.dst = dst
	w.err = nil
	w.rows = 0
	if cap(w.cols) < len(cols) {
		w.cols = make([]LateMatColumn, len(cols))
		w.ops = make([]wireOp, len(cols))
	} else {
		w.cols = w.cols[:len(cols)]
		w.ops = w.ops[:len(cols)]
	}
	copy(w.cols, cols)
	for i, col := range cols {
		fmtCode := col.Format & 1
		if uint32(col.OID) < uint32(len(wireOps[0])) {
			w.ops[i] = wireOps[fmtCode][col.OID]
		} else {
			w.ops[i] = opUnknown
		}
	}
}

// Bytes returns the encoded DataRow buffer accumulated since Reset.
func (w *LateMatDataRowWriter) Bytes() []byte { return w.dst }

// Rows returns the number of DataRow frames encoded since Reset.
func (w *LateMatDataRowWriter) Rows() int { return w.rows }

// Err returns the first encoding error encountered since Reset, if any.
func (w *LateMatDataRowWriter) Err() error { return w.err }

// Close releases any retained snapshot/cursor resources while keeping buffer
// capacities for reuse.
func (w *LateMatDataRowWriter) Close() error { return w.scratch.Close() }

// ExecuteTable runs query directly over clean compact .vjc leaves of table and
// writes PostgreSQL v3 DataRow frames directly into dst (starting at len(dst)).
// It returns (out, res, err). When res.Handled is false and err is nil, no
// DataRow bytes were appended and the caller should fall back to standard scan.
func (w *LateMatDataRowWriter) ExecuteTable(
	dst []byte,
	table *durable.Table,
	query *storeio.LeafQuery,
	limit int,
	cols []LateMatColumn,
) ([]byte, durable.DurableLateMatResult, error) {
	start := len(dst)
	w.Reset(dst, cols)
	res, err := table.ExecuteLateMat(query, limit, &w.scratch, w.AppendRow)
	if err != nil {
		return w.dst[:start], res, err
	}
	if !res.Handled {
		return w.dst[:start], res, nil
	}
	if w.err != nil {
		return w.dst[:start], res, w.err
	}
	return w.dst, res, nil
}

// AppendRow encodes one projected row from ExecuteLateMat directly into w.dst
// as a PostgreSQL v3 DataRow message. It allocates zero bytes when warm.
func (w *LateMatDataRowWriter) AppendRow(_ int, vals [][]byte, missingMask uint64) error {
	if w.err != nil {
		return w.err
	}
	width := len(w.cols)
	if len(vals) != width {
		w.err = rowWidthMismatch()
		return w.err
	}
	dst := w.dst
	start := len(dst)
	end := start + 5 + maxDataRowBytes - 4*width
	if cap(dst)-len(dst) < encodeSlack {
		dst = slices.Grow(dst, encodeSlack)
	}
	dst = append(dst, msgDataRow, 0, 0, 0, 0, byte(width>>8), byte(width))

	var err error
	for c := range width {
		end += 4
		if cap(dst)-len(dst) < encodeSlack {
			dst = slices.Grow(dst, encodeSlack)
		}
		if missingMask&(uint64(1)<<uint(c)) != 0 {
			dst = append(dst, 0xff, 0xff, 0xff, 0xff)
			continue
		}
		raw := vals[c]
		if len(raw) == 0 || (len(raw) == 4 && raw[0] == 'n' && raw[1] == 'u' && raw[2] == 'l' && raw[3] == 'l') {
			dst = append(dst, 0xff, 0xff, 0xff, 0xff)
			continue
		}
		col := w.cols[c]
		op := w.ops[c]
		dst, err = appendLateMatField(dst, raw, col.OID, col.Format&1, op, end)
		if err != nil {
			w.dst = dst[:start]
			w.err = err
			return err
		}
	}
	bodyLen := len(dst) - start - 1
	if bodyLen > maxDataRowBytes {
		w.dst = dst[:start]
		w.err = rowTooLarge()
		return w.err
	}
	binary.BigEndian.PutUint32(dst[start+1:], uint32(bodyLen))
	w.dst = dst
	w.rows++
	return nil
}

func appendLateMatField(dst, raw []byte, oid int32, format int16, op wireOp, end int) ([]byte, error) {
	// Fast path for inet (869), which sits outside wireOps.
	if oid == oidInetLateMat {
		inner, ok := unwrapJSONString(raw)
		if !ok {
			inner = raw
		}
		if format == 0 {
			if len(dst)+4+len(inner) > end {
				return dst, rowTooLarge()
			}
			return appendField(dst, inner), nil
		}
		return appendInetBinary(dst, inner, end)
	}

	switch op {
	case opInt2, opInt2Binary, opInt4, opInt4Binary, opInt8, opInt8Binary:
		v, ok := storeio.CanonicalIntValue(raw)
		if !ok {
			return dst, cellTypeMismatch()
		}
		return appendDirectInt(dst, v, op)

	case opBool, opBoolBinary:
		if len(raw) == 4 && raw[0] == 't' && raw[1] == 'r' && raw[2] == 'u' && raw[3] == 'e' {
			return appendDirectBoolChecked(dst, true, op)
		}
		if len(raw) == 5 && raw[0] == 'f' && raw[1] == 'a' && raw[2] == 'l' && raw[3] == 's' && raw[4] == 'e' {
			return appendDirectBoolChecked(dst, false, op)
		}
		return dst, cellTypeMismatch()

	case opJSON, opJSONBBinary:
		return appendDirectRaw(dst, raw, op, end)

	case opString:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			return appendUnescapedJSONStringField(dst, raw[1:len(raw)-1], end)
		}
		if len(dst)+4+len(raw) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, raw), nil

	case opNumeric:
		out, err := appendDirectRaw(dst, raw, op, end)
		if err == nil {
			return out, nil
		}
		if err != errDirectNeedFallback {
			return dst, err
		}
		// Scientific-notation decimal (e.g. 1.5e-4): validate and emit exact spelling.
		if _, pErr := parsePGNumericSpec(raw); pErr != nil {
			return dst, cellTypeMismatch()
		}
		if len(dst)+4+len(raw) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, raw), nil

	case opNumericBinary:
		if len(raw) == 0 || (raw[0] != '-' && (raw[0] < '0' || raw[0] > '9')) {
			return dst, cellTypeMismatch()
		}
		lenAt := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		var err error
		dst, err = appendPGNumericBinary(dst, raw)
		if err != nil {
			return dst[:lenAt], err
		}
		if len(dst) > end {
			return dst[:lenAt], rowTooLarge()
		}
		binary.BigEndian.PutUint32(dst[lenAt:], uint32(len(dst)-lenAt-4))
		return dst, nil

	case opFloat8, opFloat8Binary:
		return appendDirectRaw(dst, raw, op, end)

	case opTimestamp, opTimestampTZ, opTimestampBinary, opTimestampTZBinary,
		opDateBinary, opTimeBinary, opTimeTZBinary, opIntervalBinary, opUUIDBinary,
		opBytea, opByteaBinary:
		inner, ok := unwrapJSONString(raw)
		if !ok {
			inner = raw
		}
		return appendParsedField(dst, inner, op, end)

	default:
		return dst, newError(sqlstateInternalError, "unhandled late-mat result column type")
	}
}

func unwrapJSONString(raw []byte) ([]byte, bool) {
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		return raw[1 : len(raw)-1], true
	}
	return nil, false
}

// appendInetBinary encodes an IPv4 or IPv6 literal into PostgreSQL's binary
// inet wire format: [len=8|20, family=2|3, bits=32|128, is_cidr=0, nb=4|16, addr].
func appendInetBinary(dst, text []byte, end int) ([]byte, error) {
	// Zero-alloc fast path for dotted-quad IPv4.
	if b, ok := parseLateMatIPv4(text); ok {
		if len(dst)+12 > end {
			return dst, rowTooLarge()
		}
		return append(dst, 0, 0, 0, 8, 2, 32, 0, 4, b[0], b[1], b[2], b[3]), nil
	}
	addr, err := netip.ParseAddr(string(text))
	if err != nil {
		return dst, cellNotBinary()
	}
	if addr.Is4() {
		if len(dst)+12 > end {
			return dst, rowTooLarge()
		}
		b := addr.As4()
		return append(dst, 0, 0, 0, 8, 2, 32, 0, 4, b[0], b[1], b[2], b[3]), nil
	}
	if len(dst)+24 > end {
		return dst, rowTooLarge()
	}
	b := addr.As16()
	dst = append(dst, 0, 0, 0, 20, 3, 128, 0, 16)
	return append(dst, b[:]...), nil
}

func parseLateMatIPv4(s []byte) ([4]byte, bool) {
	var out [4]byte
	if len(s) < 7 || len(s) > 15 {
		return out, false
	}
	idx := 0
	for oct := range 4 {
		if idx >= len(s) || s[idx] < '0' || s[idx] > '9' {
			return out, false
		}
		start := idx
		v := 0
		for idx < len(s) && s[idx] >= '0' && s[idx] <= '9' {
			v = v*10 + int(s[idx]-'0')
			idx++
			if v > 255 {
				return out, false
			}
		}
		if idx-start > 1 && s[start] == '0' {
			return out, false
		}
		out[oct] = byte(v)
		if oct < 3 {
			if idx >= len(s) || s[idx] != '.' {
				return out, false
			}
			idx++
		}
	}
	return out, idx == len(s)
}
