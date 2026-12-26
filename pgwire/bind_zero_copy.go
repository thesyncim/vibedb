package pgwire

import (
	"encoding/binary"
	"errors"
	"math"
	"strconv"
	"strings"
)

// pgMaxBindParamSpans caps the fixed inline parameter span table used by the
// zero-copy Bind fast path. Frames declaring more parameters return ok=false so
// callers fall back to the general decoder with zero loss of compatibility.
const pgMaxBindParamSpans = 16

var (
	errInvalidWireTag = errors.New("pgwire: invalid command tag for wire frame template")
	fusedReadyIdle    = [6]byte{msgReadyForQuery, 0, 0, 0, 5, statusIdle}
	fusedReadyInTx    = [6]byte{msgReadyForQuery, 0, 0, 0, 5, statusInTx}
	fusedReadyFailed  = [6]byte{msgReadyForQuery, 0, 0, 0, 5, statusFailedT}
)

// pgParamSpan records one Bind parameter's byte range inside the raw frontend
// message body. It holds no pointers so the span array is GC-noscan.
type pgParamSpan struct {
	off    uint32
	len    uint32
	isNull bool
}

// pgBindView holds a zero-copy structural index over one raw PGv3 Bind body.
// All byte slices returned by its accessors alias the caller's body slice and
// remain valid only while body is alive and unmodified.
type pgBindView struct {
	portalOff, portalLen uint32
	stmtOff, stmtLen     uint32
	paramFmtCount        uint16
	paramFmtOff          uint32
	paramCount           uint16
	params               [pgMaxBindParamSpans]pgParamSpan
	resultFmtCount       uint16
	resultFmtOff         uint32
}

// parseBindZeroCopy parses a raw PGv3 Bind message body strictly into dst with
// zero heap allocations and zero [][]byte/[]int16 copies.
//
// It fails closed (returns false) on any truncation, negative length (< -1),
// invalid format code (not 0 or 1), mismatched format count, trailing bytes,
// oversize body, or parameter count above pgMaxBindParamSpans.
func parseBindZeroCopy(body []byte, dst *pgBindView) bool {
	n := len(body)
	if dst == nil || n > maxMessageBody {
		return false
	}
	pos := 0
	portalLen := scanNUL(body, pos)
	if portalLen < 0 {
		return false
	}
	dst.portalOff = uint32(pos)
	dst.portalLen = uint32(portalLen)
	pos += portalLen + 1

	stmtLen := scanNUL(body, pos)
	if stmtLen < 0 {
		return false
	}
	dst.stmtOff = uint32(pos)
	dst.stmtLen = uint32(stmtLen)
	pos += stmtLen + 1

	if n-pos < 2 {
		return false
	}
	paramFmtCount := int(binary.BigEndian.Uint16(body[pos : pos+2]))
	pos += 2
	if n-pos < paramFmtCount*2 {
		return false
	}
	dst.paramFmtCount = uint16(paramFmtCount)
	dst.paramFmtOff = uint32(pos)
	if paramFmtCount > 0 {
		fmts := body[pos : pos+paramFmtCount*2]
		for i := 0; i < len(fmts); i += 2 {
			if fmts[i] != 0 || fmts[i+1] > formatBinary {
				return false
			}
		}
		pos += len(fmts)
	}

	if n-pos < 2 {
		return false
	}
	paramCount := int(binary.BigEndian.Uint16(body[pos : pos+2]))
	pos += 2
	if paramCount > pgMaxBindParamSpans {
		return false
	}
	if paramFmtCount != 0 && paramFmtCount != 1 && paramFmtCount != paramCount {
		return false
	}
	dst.paramCount = uint16(paramCount)
	for i := range paramCount {
		if n-pos < 4 {
			return false
		}
		plen := int32(binary.BigEndian.Uint32(body[pos : pos+4]))
		pos += 4
		if plen < 0 {
			if plen == -1 {
				dst.params[i] = pgParamSpan{isNull: true}
				continue
			}
			return false
		}
		if int(plen) > n-pos {
			return false
		}
		dst.params[i] = pgParamSpan{off: uint32(pos), len: uint32(plen)}
		pos += int(plen)
	}

	if n-pos < 2 {
		return false
	}
	resultFmtCount := int(binary.BigEndian.Uint16(body[pos : pos+2]))
	pos += 2
	if n-pos != resultFmtCount*2 {
		return false
	}
	dst.resultFmtCount = uint16(resultFmtCount)
	dst.resultFmtOff = uint32(pos)
	if resultFmtCount > 0 {
		fmts := body[pos : pos+resultFmtCount*2]
		for i := 0; i < len(fmts); i += 2 {
			if fmts[i] != 0 || fmts[i+1] > formatBinary {
				return false
			}
		}
	}
	return true
}

func scanNUL(b []byte, from int) int {
	for i := from; i < len(b); i++ {
		if b[i] == 0 {
			return i - from
		}
	}
	return -1
}

func (v *pgBindView) portal(body []byte) []byte {
	return body[v.portalOff : v.portalOff+v.portalLen]
}

func (v *pgBindView) stmtName(body []byte) []byte {
	return body[v.stmtOff : v.stmtOff+v.stmtLen]
}

func (v *pgBindView) paramFormat(body []byte, i int) int16 {
	switch v.paramFmtCount {
	case 0:
		return formatText
	case 1:
		off := int(v.paramFmtOff)
		return int16(binary.BigEndian.Uint16(body[off : off+2]))
	default:
		off := int(v.paramFmtOff) + i*2
		return int16(binary.BigEndian.Uint16(body[off : off+2]))
	}
}

func (v *pgBindView) resultFormatsValidFor(nCols int) bool {
	return v.resultFmtCount == 0 || v.resultFmtCount == 1 || int(v.resultFmtCount) == nCols
}

func (v *pgBindView) copyResultFormats(dst []int16, body []byte) ([]int16, bool) {
	n := int(v.resultFmtCount)
	if n == 0 {
		return nil, true
	}
	if n > len(dst) {
		return nil, false
	}
	off := int(v.resultFmtOff)
	for i := range n {
		dst[i] = int16(binary.BigEndian.Uint16(body[off+i*2 : off+i*2+2]))
	}
	return dst[:n], true
}

func (v *pgBindView) paramBytes(body []byte, i int) ([]byte, bool) {
	sp := v.params[i]
	if sp.isNull {
		return nil, true
	}
	return body[sp.off : sp.off+sp.len], false
}

// decodeInt64 decodes parameter i as an int64 directly from body without
// intermediate copies. Returns (0, true, true) for SQL NULL, (val, false, true)
// on success, and (0, false, false) for any malformed or incompatible encoding.
func (v *pgBindView) decodeInt64(body []byte, i int, declaredOID int32) (int64, bool, bool) {
	if i < 0 || i >= int(v.paramCount) {
		return 0, false, false
	}
	sp := v.params[i]
	if sp.isNull {
		return 0, true, true
	}
	val, ok := decodeFusedInt64Span(body, sp, v.paramFormat(body, i), declaredOID)
	return val, false, ok
}

func decodeFusedInt64Span(body []byte, sp pgParamSpan, format int16, declaredOID int32) (int64, bool) {
	if sp.isNull || sp.len == 0 {
		return 0, false
	}
	return parseFusedInt64Param(body[sp.off:sp.off+sp.len], format, declaredOID)
}

// parseFusedInt64Param decodes a text ASCII-decimal or big-endian binary
// int2/int4/int8 parameter value into int64 with zero allocations.
//
// For ASCII integers up to 18 digits, 10^18-1 < math.MaxInt64 so the loop
// runs without any integer division; longer inputs use exact limit checks.
func parseFusedInt64Param(raw []byte, format int16, declaredOID int32) (int64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	if format == formatBinary {
		switch len(raw) {
		case 8:
			if declaredOID != 0 && declaredOID != oidInt8 {
				return 0, false
			}
			return int64(binary.BigEndian.Uint64(raw)), true
		case 4:
			if declaredOID != oidInt4 {
				return 0, false
			}
			return int64(int32(binary.BigEndian.Uint32(raw))), true
		case 2:
			if declaredOID != oidInt2 {
				return 0, false
			}
			return int64(int16(binary.BigEndian.Uint16(raw))), true
		default:
			return 0, false
		}
	}
	if format != formatText {
		return 0, false
	}
	neg := false
	i := 0
	if raw[0] == '-' {
		neg = true
		i = 1
		if len(raw) == 1 {
			return 0, false
		}
	}
	digits := len(raw) - i
	if digits <= 18 {
		var u uint64
		for ; i < len(raw); i++ {
			d := raw[i] - '0'
			if d > 9 {
				return 0, false
			}
			u = u*10 + uint64(d)
		}
		if neg {
			return -int64(u), true
		}
		return int64(u), true
	}
	limit := uint64(math.MaxInt64)
	if neg {
		limit = uint64(math.MaxInt64) + 1
	}
	var u uint64
	for ; i < len(raw); i++ {
		d := raw[i] - '0'
		if d > 9 {
			return 0, false
		}
		if u > (limit-uint64(d))/10 {
			return 0, false
		}
		u = u*10 + uint64(d)
	}
	if neg {
		return -int64(u), true
	}
	return int64(u), true
}

// pgWireFrameTemplate stores pre-encoded Parse-time PGv3 framing byte templates
// for one prepared statement shape: BindComplete, RowDescription, contiguous
// BindComplete+RowDescription, CommandComplete prefix/0/1 templates, and
// ReadyForQuery trailers.
//
// Instances are immutable after compileWireFrameTemplate returns and safe for
// concurrent reads.
type pgWireFrameTemplate struct {
	bindComplete    [5]byte
	rowDesc         []byte
	bindPlusRowDesc []byte
	cmdPrefix       []byte
	cmdRows0        []byte
	cmdRows1        []byte
}

func compileWireFrameTemplate(cols []column, formats []int16, cmdTag string) (pgWireFrameTemplate, error) {
	if cmdTag == "" || strings.IndexByte(cmdTag, 0) >= 0 || len(cmdTag)+32 > math.MaxInt32 {
		return pgWireFrameTemplate{}, errInvalidWireTag
	}
	rowDesc, err := encodeRowDescriptionFrame(nil, cols, formats)
	if err != nil {
		return pgWireFrameTemplate{}, err
	}
	tpl := pgWireFrameTemplate{
		bindComplete: [5]byte{msgBindComplete, 0, 0, 0, 4},
		rowDesc:      rowDesc,
	}
	tpl.bindPlusRowDesc = make([]byte, 0, len(tpl.bindComplete)+len(rowDesc))
	tpl.bindPlusRowDesc = append(tpl.bindPlusRowDesc, tpl.bindComplete[:]...)
	tpl.bindPlusRowDesc = append(tpl.bindPlusRowDesc, rowDesc...)

	prefix := make([]byte, 0, 5+len(cmdTag)+1)
	prefix = append(prefix, msgCommandComplete, 0, 0, 0, 0)
	prefix = append(prefix, cmdTag...)
	prefix = append(prefix, ' ')
	tpl.cmdPrefix = prefix

	tpl.cmdRows0 = tpl.buildCommandComplete(0)
	tpl.cmdRows1 = tpl.buildCommandComplete(1)
	return tpl, nil
}

func (t *pgWireFrameTemplate) buildCommandComplete(rows int64) []byte {
	out := make([]byte, 0, len(t.cmdPrefix)+21)
	out = append(out, t.cmdPrefix...)
	out = strconv.AppendInt(out, rows, 10)
	out = append(out, 0)
	binary.BigEndian.PutUint32(out[1:5], uint32(len(out)-1))
	return out
}

func (t *pgWireFrameTemplate) appendBindCompleteAndRowDesc(dst []byte) []byte {
	return append(dst, t.bindPlusRowDesc...)
}

func (t *pgWireFrameTemplate) appendCommandComplete(dst []byte, rows int64) []byte {
	switch rows {
	case 0:
		return append(dst, t.cmdRows0...)
	case 1:
		return append(dst, t.cmdRows1...)
	default:
		start := len(dst)
		dst = append(dst, t.cmdPrefix...)
		dst = strconv.AppendInt(dst, rows, 10)
		dst = append(dst, 0)
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
		return dst
	}
}

func (t *pgWireFrameTemplate) appendCommandCompleteAndReady(dst []byte, rows int64, txStatus byte) []byte {
	dst = t.appendCommandComplete(dst, rows)
	switch txStatus {
	case statusIdle:
		return append(dst, fusedReadyIdle[:]...)
	case statusInTx:
		return append(dst, fusedReadyInTx[:]...)
	case statusFailedT:
		return append(dst, fusedReadyFailed[:]...)
	default:
		return append(dst, msgReadyForQuery, 0, 0, 0, 5, txStatus)
	}
}
