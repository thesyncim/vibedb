package driver

import (
	"context"

	"github.com/thesyncim/vibekit/pgv3enc"
)

// Standard PostgreSQL type OIDs used at the direct wire boundary so sql/driver
// can encode PG v3 DataRow frames without importing pgwire.
const (
	pgDirectOIDBool    int32 = 16
	pgDirectOIDName    int32 = 19
	pgDirectOIDInt8    int32 = 20
	pgDirectOIDInt2    int32 = 21
	pgDirectOIDInt4    int32 = 23
	pgDirectOIDText    int32 = 25
	pgDirectOIDJSON    int32 = 114
	pgDirectOIDFloat8  int32 = 701
	pgDirectOIDBPChar  int32 = 1042
	pgDirectOIDVarchar int32 = 1043
	pgDirectOIDUUID    int32 = 2950

	// DirectWireMaxParams caps the parameter count accepted by
	// WriteDirectPGv3Params for zero-alloc multi-parameter fused point lookups.
	DirectWireMaxParams = 8
)

// DirectWireParam borrows one raw PGWire Bind parameter span without allocating
// Go strings or boxing into []any.
type DirectWireParam struct {
	OID    int32
	Format int16
	IsNull bool
	Raw    []byte
}

const (
	pgDirectMaxDataRowBytes = 16 << 20
	pgDirectFlushThreshold  = 1 << 16
	// Flush at half of pgwire's retainedBuffer (64 KiB) so appending a row
	// never grows cap(w.buf) past 64 KiB and drops the scratch buffer.
	pgDirectFlushAt = pgDirectFlushThreshold >> 1
)

func validatePGDirectWireShape(colOIDs []int32, formats []int16) (anyFallible bool, ok bool) {
	width := len(colOIDs)
	if width == 0 || width > 1664 {
		return false, false
	}
	if len(formats) != 0 && len(formats) != 1 && len(formats) != width {
		return false, false
	}
	if 2+4*width > pgDirectMaxDataRowBytes {
		return false, false
	}
	for i := range width {
		f := pgDirectFormatFor(formats, i)
		if f != 0 && f != 1 {
			return false, false
		}
		switch colOIDs[i] {
		case pgDirectOIDBool, pgDirectOIDInt8, pgDirectOIDFloat8,
			pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName:
		case pgDirectOIDUUID:
			if f == 1 {
				anyFallible = true
			}
		case pgDirectOIDInt2, pgDirectOIDInt4, pgDirectOIDJSON:
			anyFallible = true
		default:
			return false, false
		}
	}
	return anyFallible, true
}

func pgDirectFormatFor(formats []int16, i int) int16 {
	if len(formats) == 0 {
		return 0
	}
	if len(formats) == 1 {
		return formats[0]
	}
	return formats[i]
}

func (p *Prepared) checkDirectDurableIdleSelect(
	ctx context.Context, colOIDs []int32, formats []int16, nArgs int, positional bool,
) (anyFallible, ok bool, err error) {
	s, c := p.statement, p.session.conn
	if !s.directIdleEligible || c.db == nil || c.tx != nil || c.inExplicitTransaction() || c.clock.depth != 0 ||
		c.pointExecution() != nil || s.outputProcedure() != nil ||
		c.exec.Options.Graph != nil ||
		(c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() != 0) {
		return false, false, nil
	}
	if anyFallible, ok = validatePGDirectWireShape(colOIDs, formats); !ok {
		return false, false, nil
	}
	if positional {
		if s.checkPositionalArgumentCount(nArgs) != nil {
			return false, false, nil
		}
	} else if s.computed != nil || nArgs != s.NumInput() {
		return false, false, nil
	}
	if c.usable(ctx) != nil || c.open || s.checkRBAC() != nil {
		return false, false, nil
	}
	if err = contextCheckpoint(ctx); err != nil {
		return anyFallible, false, err
	}
	return anyFallible, true, nil
}

// WriteDirectPGv3Int64 is the fused fast path for prepared idle COUNT(*),
// PointPK, and RangePK SELECT statements whose parameters are already parsed
// into stack int64s. It bypasses beginCall, bindValues, coerceArgs, []any, and
// query.Cell materialization.
func (p *Prepared) WriteDirectPGv3Int64(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	params [2]int64,
	paramCount int,
	_ func([]byte) error,
) (written []byte, rows int64, handled bool, err error) {
	if p == nil || p.backend != nil || p.session == nil || p.session.conn == nil ||
		p.closed || p.statement == nil || p.session.state != SessionIdle || p.session.current != nil {
		return dst, 0, false, nil
	}
	if _, ok, cerr := p.checkDirectDurableIdleSelect(ctx, colOIDs, formats, paramCount, true); cerr != nil {
		return dst, 0, true, cerr
	} else if !ok {
		return dst, 0, false, nil
	}
	if d := p.statement.directRead(); d != nil {
		out, rows, ok := d.append(dst, colOIDs, formats, params, paramCount)
		if ok || d.bounds == nil {
			return out, rows, ok, nil
		}
	}
	return dst, 0, false, nil
}

// WriteDirectPGv3Params executes an eligible idle point SELECT (single or
// composite PK, including int/text/uuid/bool) directly from zero-copy PGWire
// Bind spans without allocating Go strings, []any, or query.Cell values.
func (p *Prepared) WriteDirectPGv3Params(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	params *[DirectWireMaxParams]DirectWireParam,
	paramCount int,
	flush func([]byte) error,
) (written []byte, rows int64, handled bool, err error) {
	if p == nil || p.backend != nil || p.session == nil || p.session.conn == nil ||
		p.closed || p.statement == nil || p.session.state != SessionIdle || p.session.current != nil {
		return dst, 0, false, nil
	}
	if params == nil || paramCount < 0 || paramCount > DirectWireMaxParams {
		return dst, 0, false, nil
	}
	anyFallible, ok, cerr := p.checkDirectDurableIdleSelect(ctx, colOIDs, formats, paramCount, true)
	if cerr != nil {
		return dst, 0, true, cerr
	} else if !ok {
		return dst, 0, false, nil
	}
	if dp := p.statement.bindDirectPointPlan(p.session.conn.db); dp != nil {
		out, n, ok := dp.appendFromWireParams(dst, colOIDs, formats, params, paramCount)
		if ok {
			return out, n, true, nil
		}
	}
	if sc := p.statement.directColumnarScan(); sc != nil && sc.prefixRange != nil {
		return sc.execPrefixRangeWireParams(ctx, dst, colOIDs, formats, p.statement, params, paramCount, anyFallible, flush)
	}
	return dst, 0, false, nil
}

// WriteDirectPGv3 executes an eligible idle SELECT and appends standard
// PostgreSQL v3 DataRow ('D') frames straight into dst, bypassing
// fastQueryResult, query.Cell materialization, and cursor iteration.
func (p *Prepared) WriteDirectPGv3(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	args []any,
	flush func([]byte) error,
) (written []byte, rows int64, handled bool, err error) {
	if p == nil || p.backend != nil || p.session == nil || p.session.conn == nil ||
		p.closed || p.statement == nil {
		return dst, 0, false, nil
	}
	if p.session.state != SessionIdle || p.session.current != nil {
		return dst, 0, false, nil
	}
	if c := p.session.conn; c.memory != nil {
		return p.WriteMemoryDirectPGv3(ctx, dst, colOIDs, formats, args, flush)
	} else if c.temps != nil && p.statement.tempOp {
		if w, n, handled, werr := p.WriteMemoryDirectPGv3(ctx, dst, colOIDs, formats, args, flush); handled || werr != nil {
			return w, n, handled, werr
		}
		return dst, 0, false, nil
	}
	if _, ok, cerr := p.checkDirectDurableIdleSelect(ctx, colOIDs, formats, len(args), false); cerr != nil {
		return dst, 0, true, cerr
	} else if ok {
		if dp := p.statement.bindDirectPointPlan(p.session.conn.db); dp != nil {
			if out, n, handled := dp.appendFromArgs(dst, colOIDs, formats, args); handled {
				return out, n, true, nil
			}
		}
	}
	return p.writeDurableColumnarDirectPGv3(ctx, dst, colOIDs, formats, args, flush)
}

func appendPGDirectInt64(dst []byte, v int64, oid int32, format int16) ([]byte, bool) {
	switch oid {
	case pgDirectOIDInt8:
		if format == 1 {
			return pgv3enc.AppendInt64Bin(dst, v), true
		}
		return pgv3enc.AppendInt64Text(dst, v), true
	case pgDirectOIDInt4:
		if v != int64(int32(v)) {
			return dst, false
		}
		if format == 1 {
			return pgv3enc.AppendInt32Bin(dst, int32(v)), true
		}
		return pgv3enc.AppendInt64Text(dst, v), true
	case pgDirectOIDInt2:
		if v != int64(int16(v)) {
			return dst, false
		}
		if format == 1 {
			return pgv3enc.AppendInt16Bin(dst, int16(v)), true
		}
		return pgv3enc.AppendInt64Text(dst, v), true
	case pgDirectOIDFloat8:
		if format == 1 {
			return pgv3enc.AppendFloat64Bin(dst, float64(v)), true
		}
		return pgv3enc.AppendFloat64Text(dst, float64(v)), true
	case pgDirectOIDNumeric:
		if format != 0 {
			return dst, false
		}
		return pgv3enc.AppendInt64Text(dst, v), true
	case pgDirectOIDJSON:
		return pgv3enc.AppendInt64Text(dst, v), true
	default:
		return dst, false
	}
}

func appendPGDirectFloat64(dst []byte, v float64, oid int32, format int16) ([]byte, bool) {
	switch oid {
	case pgDirectOIDFloat8:
		if format == 1 {
			return pgv3enc.AppendFloat64Bin(dst, v), true
		}
		return pgv3enc.AppendFloat64Text(dst, v), true
	case pgDirectOIDJSON:
		// Decline oidJSON float64 so exact trailing-zero JSON spelling (e.g.
		// "125.00") is preserved verbatim by the fallback path.
		return dst, false
	default:
		return dst, false
	}
}

func appendPGDirectBool(dst []byte, v bool, oid int32, format int16) ([]byte, bool) {
	switch oid {
	case pgDirectOIDBool:
		if format == 0 {
			return pgv3enc.AppendBoolText(dst, v), true
		}
		return pgv3enc.AppendBoolBin(dst, v), true
	case pgDirectOIDJSON:
		if v {
			return append(dst, 0, 0, 0, 4, 't', 'r', 'u', 'e'), true
		}
		return append(dst, 0, 0, 0, 5, 'f', 'a', 'l', 's', 'e'), true
	default:
		return dst, false
	}
}

func isSimpleASCIIJSON(s []byte) bool {
	for _, b := range s {
		if b < 0x20 || b >= 0x80 || b == '"' || b == '\\' {
			return false
		}
	}
	return true
}

func appendPGDirectJSONRaw(dst, raw []byte, oid int32, format int16) ([]byte, bool) {
	if oid != pgDirectOIDJSON || (format != 0 && format != 1) {
		return dst, false
	}
	return pgv3enc.AppendBytes(dst, raw), true
}

func appendPGDirectText(dst, text []byte, oid int32, format int16) ([]byte, bool) {
	switch oid {
	case pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName:
		return pgv3enc.AppendBytes(dst, text), true
	case pgDirectOIDUUID:
		return appendPGDirectUUID(dst, text, format)
	case pgDirectOIDJSON:
		if !isSimpleASCIIJSON(text) {
			return dst, false
		}
		n := uint32(len(text) + 2)
		dst = append(dst, byte(n>>24), byte(n>>16), byte(n>>8), byte(n), '"')
		dst = append(dst, text...)
		return append(dst, '"'), true
	default:
		return dst, false
	}
}

const dirtyJSONMaxProjCols = 32

type dirtyJSONSpan struct {
	start int
	end   int
	set   bool
}

func scanJSONStringEnd(b []byte, start int) (end int, hasEscape bool, ok bool) {
	if start >= len(b) || b[start] != '"' {
		return 0, false, false
	}
	i := start + 1
	for i < len(b) {
		c := b[i]
		if c == '"' {
			return i + 1, hasEscape, true
		}
		if c == '\\' {
			hasEscape = true
			i += 2
			if i > len(b) {
				return 0, false, false
			}
			continue
		}
		if c < 0x20 {
			return 0, false, false
		}
		i++
	}
	return 0, false, false
}

// scanFlatJSONSpans performs a single zero-alloc pass over a flat JSON object
// and records the token spans of the named members. Returns false
// on escaped keys or malformed JSON so callers fail closed.
func scanFlatJSONSpans(raw []byte, names []string, out []dirtyJSONSpan) bool {
	i := skipJSONSpace(raw, 0)
	if i >= len(raw) || raw[i] != '{' {
		return false
	}
	i = skipJSONSpace(raw, i+1)
	if i < len(raw) && raw[i] == '}' {
		i = skipJSONSpace(raw, i+1)
		return i == len(raw)
	}
	for {
		keyEnd, keyEsc, ok := scanJSONStringEnd(raw, i)
		if !ok || keyEsc {
			return false
		}
		key := raw[i+1 : keyEnd-1]
		i = skipJSONSpace(raw, keyEnd)
		if i >= len(raw) || raw[i] != ':' {
			return false
		}
		i = skipJSONSpace(raw, i+1)
		if i >= len(raw) {
			return false
		}
		valStart := i
		var valEnd int
		switch raw[i] {
		case '"':
			end, _, sok := scanJSONStringEnd(raw, i)
			if !sok {
				return false
			}
			valEnd = end
		case '{', '[':
			if valEnd = skipNestedJSON(raw, i); valEnd < 0 {
				return false
			}
		default:
			j := i
			for j < len(raw) {
				c := raw[j]
				if c == ',' || c == '}' || c == ' ' || c == '\t' || c == '\n' || c == '\r' {
					break
				}
				j++
			}
			if j == i {
				return false
			}
			valEnd = j
		}
		for p, name := range names {
			if string(key) == name {
				out[p] = dirtyJSONSpan{start: valStart, end: valEnd, set: true}
			}
		}
		i = skipJSONSpace(raw, valEnd)
		if i >= len(raw) {
			return false
		}
		if raw[i] == ',' {
			i = skipJSONSpace(raw, i+1)
			continue
		}
		if raw[i] == '}' {
			i = skipJSONSpace(raw, i+1)
			return i == len(raw)
		}
		return false
	}
}

// skipNestedJSON returns the end of the object or array at i, or -1.
func skipNestedJSON(raw []byte, i int) int {
	for depth := 0; i < len(raw); i++ {
		switch raw[i] {
		case '"':
			end, _, ok := scanJSONStringEnd(raw, i)
			if !ok {
				return -1
			}
			i = end - 1
		case '{', '[':
			depth++
		case '}', ']':
			if depth--; depth == 0 {
				return i + 1
			}
		}
	}
	return -1
}

func parseExactInt64JSON(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if i >= len(b) {
			return 0, false
		}
	}
	if b[i] == '0' && i+1 < len(b) {
		return 0, false
	}
	var u uint64
	const maxPos = uint64(1<<63 - 1)
	const maxNeg = uint64(1 << 63)
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if neg {
			if u > (maxNeg-d)/10 {
				return 0, false
			}
		} else {
			if u > (maxPos-d)/10 {
				return 0, false
			}
		}
		u = u*10 + d
	}
	if neg {
		return -int64(u), true
	}
	return int64(u), true
}
