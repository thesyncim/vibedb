package driver

import (
	"encoding/hex"

	"github.com/thesyncim/vibedb/internal/pgv3enc"
	"github.com/thesyncim/vibedb/store/durable"
)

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

// encodeVRT1RowDirectPGv3 decodes projected columns directly from a canonical
// VRT1 binary tuple into a PGv3 DataRow frame with zero JSON scanning.
func (vc *stmtVRS1Cache) encodeVRT1RowDirectPGv3(
	dst []byte,
	raw []byte,
	colOIDs []int32,
	formats []int16,
) ([]byte, int64, bool, error) {
	if vc.schema == nil {
		return dst, 0, false, nil
	}
	width := len(colOIDs)
	plan := vc.plan
	if width == 0 || len(plan.projCols) != width || len(plan.colKinds) != width {
		return dst, 0, false, nil
	}
	baseLen := len(dst)
	dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		ord := plan.projCols[i]
		oid := colOIDs[i]
		fmtCode := pgDirectFormatFor(formats, i)
		var encOK bool
		switch plan.colKinds[i] {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			iv, isNull, err := durable.ReadTypedInt64(vc.schema, raw, ord)
			if err != nil {
				return dst[:baseLen], 0, false, nil
			}
			if isNull {
				dst = pgv3enc.AppendNull(dst)
				encOK = true
			} else {
				dst, encOK = appendPGDirectInt64(dst, iv, oid, fmtCode)
			}
		case durable.TypedColFloat64:
			fv, isNull, err := durable.ReadTypedFloat64(vc.schema, raw, ord)
			if err != nil {
				return dst[:baseLen], 0, false, nil
			}
			if isNull {
				dst = pgv3enc.AppendNull(dst)
				encOK = true
			} else {
				dst, encOK = appendPGDirectFloat64(dst, fv, oid, fmtCode)
			}
		case durable.TypedColBool:
			bv, isNull, err := durable.ReadTypedBool(vc.schema, raw, ord)
			if err != nil {
				return dst[:baseLen], 0, false, nil
			}
			if isNull {
				dst = pgv3enc.AppendNull(dst)
				encOK = true
			} else {
				dst, encOK = appendPGDirectBool(dst, bv, oid, fmtCode)
			}
		case durable.TypedColText:
			tb, isNull, err := durable.ReadTypedText(vc.schema, raw, ord)
			if err != nil {
				return dst[:baseLen], 0, false, nil
			}
			if isNull {
				dst = pgv3enc.AppendNull(dst)
				encOK = true
			} else {
				dst, encOK = appendPGDirectText(dst, tb, oid, fmtCode)
			}
		case durable.TypedColUUID:
			ub, isNull, err := durable.ReadTypedUUID(vc.schema, raw, ord)
			if err != nil {
				return dst[:baseLen], 0, false, nil
			}
			if isNull {
				dst = pgv3enc.AppendNull(dst)
				encOK = true
			} else {
				var hexBuf [36]byte
				hex.Encode(hexBuf[0:8], ub[0:4])
				hexBuf[8] = '-'
				hex.Encode(hexBuf[9:13], ub[4:6])
				hexBuf[13] = '-'
				hex.Encode(hexBuf[14:18], ub[6:8])
				hexBuf[18] = '-'
				hex.Encode(hexBuf[19:23], ub[8:10])
				hexBuf[23] = '-'
				hex.Encode(hexBuf[24:36], ub[10:16])
				dst, encOK = appendPGDirectText(dst, hexBuf[:], oid, fmtCode)
			}
		default:
			return dst[:baseLen], 0, false, nil
		}
		if !encOK {
			return dst[:baseLen], 0, false, nil
		}
	}
	rowLen := len(dst) - start - 1
	if rowLen > pgDirectMaxDataRowBytes {
		return dst[:baseLen], 0, false, nil
	}
	return pgv3enc.FinishDataRow(dst, start), 1, true, nil
}
