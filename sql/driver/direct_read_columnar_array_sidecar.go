package driver

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"strconv"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

type arrayRowCollector struct {
	elemKind    arrayElemKind
	autoKind    bool
	allUUID     bool
	rows        int
	words       int
	rowNulls    []uint64
	hasNullElem []uint64
	anyNull     bool
	anyNullElem bool
	dictStr     map[string]uint32
	dictInt     map[int64]uint32
	dictUUID    map[arrayUUIDKey]uint32
	dictBytes   int64
	rowOffs     []uint32
	rowCodes    []uint32
	numDistinct int
	strBuf      []byte
}

func newArrayRowCollector(ek arrayElemKind, rows int) *arrayRowCollector {
	c := &arrayRowCollector{
		elemKind: ek,
		autoKind: ek == arrElemAuto,
		allUUID:  ek == arrElemAuto,
		rows:     rows,
		words:    columnbatch.NullWords(rows),
		rowOffs:  make([]uint32, 1, rows+1),
		rowCodes: make([]uint32, 0, rows*2),
	}
	switch ek {
	case arrElemText:
		c.dictStr = make(map[string]uint32)
	case arrElemInt:
		c.dictInt = make(map[int64]uint32)
	case arrElemUUID:
		c.dictUUID = make(map[arrayUUIDKey]uint32)
	}
	return c
}

func (c *arrayRowCollector) markRowNull(row int) {
	if c.rowNulls == nil {
		c.rowNulls = make([]uint64, c.words)
	}
	c.rowNulls[row>>6] |= uint64(1) << uint(row&63)
	c.anyNull = true
}

func (c *arrayRowCollector) markNullElem(row int) {
	if c.hasNullElem == nil {
		c.hasNullElem = make([]uint64, c.words)
	}
	c.hasNullElem[row>>6] |= uint64(1) << uint(row&63)
	c.anyNullElem = true
}

func (c *arrayRowCollector) internStr(b []byte) (uint32, bool) {
	if code, ok := c.dictStr[byteview.String(b)]; ok {
		return code, true
	}
	code := uint32(c.numDistinct)
	c.numDistinct++
	c.dictStr[string(b)] = code
	c.dictBytes += int64(len(b)) + 48
	return code, c.dictBytes <= arrayMaxSidecarBytes/2
}

func (c *arrayRowCollector) internInt(v int64) (uint32, bool) {
	if code, ok := c.dictInt[v]; ok {
		return code, true
	}
	code := uint32(c.numDistinct)
	c.numDistinct++
	c.dictInt[v] = code
	c.dictBytes += 32
	return code, c.dictBytes <= arrayMaxSidecarBytes/2
}

func (c *arrayRowCollector) internUUID(hi, lo int64) (uint32, bool) {
	k := arrayUUIDKey{hi: hi, lo: lo}
	if code, ok := c.dictUUID[k]; ok {
		return code, true
	}
	code := uint32(c.numDistinct)
	c.numDistinct++
	c.dictUUID[k] = code
	c.dictBytes += 40
	return code, c.dictBytes <= arrayMaxSidecarBytes/2
}

const (
	swarLoMask    = 0x0101010101010101
	swarHiMask    = 0x8080808080808080
	swarQuoteMask = 0x2222222222222222
	swarSlashMask = 0x5c5c5c5c5c5c5c5c
)

func swarHasZeroByte(x uint64) uint64 {
	return (x - swarLoMask) &^ x & swarHiMask
}

func skipJSONWS[S ~string | ~[]byte](s S, i int) int {
	for i < len(s) {
		ch := s[i]
		if ch > ' ' {
			return i
		}
		if ch != ' ' && ch != '\t' && ch != '\r' && ch != '\n' {
			return i
		}
		i++
	}
	return i
}

func scanJSONStringRaw(b []byte, i int) (raw []byte, next int, ok bool) {
	if i >= len(b) || b[i] != '"' {
		return nil, 0, false
	}
	start := i + 1
	i = start
	for i < len(b) {
		for i+8 <= len(b) {
			w := binary.LittleEndian.Uint64(b[i:])
			if m := swarHasZeroByte(w^swarQuoteMask) | swarHasZeroByte(w^swarSlashMask); m != 0 {
				i += bits.TrailingZeros64(m) >> 3
				break
			}
			i += 8
		}
		if i >= len(b) {
			break
		}
		ch := b[i]
		if ch == '"' {
			return b[start:i], i + 1, true
		}
		if ch == '\\' {
			i += 2
			continue
		}
		i++
	}
	return nil, 0, false
}

func decodeJSONStrRaw(quoted []byte, dst []byte) (out []byte, escaped, ok bool) {
	raw := quoted[1 : len(quoted)-1]
	if bytes.IndexByte(raw, '\\') < 0 {
		return raw, false, true
	}
	out, ok = unescapeJSONStringBytes(dst[:0], quoted)
	return out, true, ok
}

func parseJSONIntToken(b []byte, i int) (val int64, next int, ok bool) {
	neg := false
	if i < len(b) && b[i] == '-' {
		neg = true
		i++
	}
	if i >= len(b) {
		return 0, 0, false
	}
	d := b[i] - '0'
	if d > 9 {
		return 0, 0, false
	}
	limit := uint64(math.MaxInt64)
	if neg {
		limit++
	}
	acc := uint64(d)
	i++
	for i < len(b) {
		d = b[i] - '0'
		if d > 9 {
			break
		}
		if acc > (limit-uint64(d))/10 {
			return 0, 0, false
		}
		acc = acc*10 + uint64(d)
		i++
	}
	if i < len(b) && (b[i] == '.' || b[i] == 'e' || b[i] == 'E') {
		return 0, 0, false
	}
	if neg {
		return -int64(acc), i, true
	}
	return int64(acc), i, true
}

func (c *arrayRowCollector) decodeRowString(raw []byte, i int) (decoded []byte, next int, ok bool) {
	_, nx, okS := scanJSONStringRaw(raw, i)
	if !okS {
		return nil, 0, false
	}
	decoded, escaped, okD := decodeJSONStrRaw(raw[i:nx], c.strBuf)
	if !okD {
		return nil, 0, false
	}
	if escaped {
		c.strBuf = decoded
	}
	return decoded, nx, true
}

func (c *arrayRowCollector) parseRowElem(raw []byte, i int) (code uint32, next int, ok bool) {
	if c.elemKind == arrElemAuto {
		switch raw[i] {
		case '"':
			c.elemKind = arrElemText
			c.dictStr = make(map[string]uint32)
		case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			c.elemKind = arrElemInt
			c.allUUID = false
			c.dictInt = make(map[int64]uint32)
		default:
			return 0, 0, false
		}
	}
	switch c.elemKind {
	case arrElemText:
		decoded, nx, okS := c.decodeRowString(raw, i)
		if !okS {
			return 0, 0, false
		}
		if c.allUUID {
			if _, _, okU := parseUUIDAnyBiased(byteview.String(decoded)); !okU {
				c.allUUID = false
			}
		}
		code, ok = c.internStr(decoded)
		return code, nx, ok
	case arrElemInt:
		v, nx, okI := parseJSONIntToken(raw, i)
		if !okI {
			return 0, 0, false
		}
		code, ok = c.internInt(v)
		return code, nx, ok
	case arrElemUUID:
		decoded, nx, okS := c.decodeRowString(raw, i)
		if !okS {
			return 0, 0, false
		}
		hi, lo, okU := parseUUIDAnyBiased(byteview.String(decoded))
		if !okU {
			return 0, 0, false
		}
		code, ok = c.internUUID(hi, lo)
		return code, nx, ok
	default:
		return 0, 0, false
	}
}

func (c *arrayRowCollector) parseRow(row int, raw []byte) bool {
	i := skipJSONWS(raw, 0)
	if i >= len(raw) {
		return false
	}
	if len(raw)-i >= 4 && string(raw[i:i+4]) == "null" {
		if skipJSONWS(raw, i+4) == len(raw) {
			c.markRowNull(row)
			c.rowOffs = append(c.rowOffs, uint32(len(c.rowCodes)))
			return true
		}
		return false
	}
	if raw[i] != '[' {
		return false
	}
	i = skipJSONWS(raw, i+1)
	if i < len(raw) && raw[i] == ']' {
		if skipJSONWS(raw, i+1) != len(raw) {
			return false
		}
		c.rowOffs = append(c.rowOffs, uint32(len(c.rowCodes)))
		return true
	}
	for {
		if i >= len(raw) {
			return false
		}
		if len(raw)-i >= 4 && string(raw[i:i+4]) == "null" {
			c.markNullElem(row)
			i += 4
		} else {
			code, nx, ok := c.parseRowElem(raw, i)
			if !ok {
				return false
			}
			c.rowCodes = append(c.rowCodes, code)
			i = nx
		}
		i = skipJSONWS(raw, i)
		if i >= len(raw) {
			return false
		}
		if raw[i] == ']' {
			if skipJSONWS(raw, i+1) != len(raw) {
				return false
			}
			break
		}
		if raw[i] != ',' {
			return false
		}
		i = skipJSONWS(raw, i+1)
	}
	c.rowOffs = append(c.rowOffs, uint32(len(c.rowCodes)))
	return true
}

func (c *arrayRowCollector) finish(gen uint64) *arrayColSidecar {
	ek := c.elemKind
	dictStr := c.dictStr
	dictUUID := c.dictUUID
	if ek == arrElemAuto {
		ek = arrElemEmpty
	} else if c.autoKind && ek == arrElemText && c.allUUID && c.numDistinct > 0 {
		dictUUID = make(map[arrayUUIDKey]uint32, len(dictStr))
		okAll := true
		for s, code := range dictStr {
			hi, lo, okU := parseUUIDAnyBiased(s)
			if !okU {
				okAll = false
				break
			}
			uk := arrayUUIDKey{hi: hi, lo: lo}
			if _, dup := dictUUID[uk]; dup {
				okAll = false
				break
			}
			dictUUID[uk] = code
		}
		if okAll {
			ek = arrElemUUID
			dictStr = nil
		} else {
			dictUUID = nil
		}
	}
	sc := &arrayColSidecar{
		gen:         gen,
		rows:        c.rows,
		elemKind:    ek,
		numDistinct: c.numDistinct,
		dictStr:     dictStr,
		dictInt:     c.dictInt,
		dictUUID:    dictUUID,
		words:       c.words,
	}
	if c.anyNull {
		sc.rowNulls = c.rowNulls
		sc.byteSize += int64(len(c.rowNulls)) * 8
	}
	if c.anyNullElem {
		sc.hasNullElem = c.hasNullElem
		sc.byteSize += int64(len(c.hasNullElem)) * 8
	}
	sc.byteSize += c.dictBytes
	if c.numDistinct <= arrayMaskModeMaxDistinct {
		sc.maskMode = true
		masks := make([]int64, c.rows)
		for r := range c.rows {
			s, e := c.rowOffs[r], c.rowOffs[r+1]
			var m uint64
			for _, code := range c.rowCodes[s:e] {
				m |= uint64(1) << code
			}
			masks[r] = int64(m)
		}
		sc.masks = masks
		sc.byteSize += int64(len(masks)) * 8
		return sc
	}
	totalWords := int64(c.numDistinct) * int64(c.words)
	if totalWords <= 0 || totalWords > arrayMaxDenseBitmapBytes/8 {
		return nil
	}
	arena := make([]uint64, totalWords)
	bitmaps := make([][]uint64, c.numDistinct)
	words := c.words
	for code := range c.numDistinct {
		base := code * words
		bitmaps[code] = arena[base : base+words : base+words]
	}
	rowOffs := c.rowOffs
	rowCodes := c.rowCodes
	for r := range c.rows {
		s, e := rowOffs[r], rowOffs[r+1]
		w := r >> 6
		bit := uint64(1) << uint(r&63)
		for _, code := range rowCodes[s:e] {
			bitmaps[code][w] |= bit
		}
	}
	sc.bitmapArena = arena
	sc.bitmaps = bitmaps
	sc.byteSize += totalWords*8 + int64(len(bitmaps))*24
	return sc
}

func buildArraySidecar(table *durable.Table, colPhys int, ek arrayElemKind, wantGen uint64, wantRows int) *arrayColSidecar {
	if table == nil || wantRows > directColumnarMaxCachedRows {
		return nil
	}
	if cached := lookupArraySidecar(table, colPhys, wantGen, wantRows); cached != nil {
		return cached
	}
	var snap durable.Snapshot
	if err := table.SnapshotInto(&snap); err != nil {
		return nil
	}
	defer snap.Close()
	snapGen := snap.Generation()
	snapLen := int(snap.Len())
	if wantGen != 0 && (snapGen != wantGen || snapLen != wantRows) {
		return nil
	}
	if snapLen > directColumnarMaxCachedRows {
		return nil
	}
	col := newArrayRowCollector(ek, snapLen)
	var batch columnbatch.Batch
	row := 0
	ok := true
	err := snap.ScanColumnarInto([]int{colPhys}, &batch, func(b *columnbatch.Batch) error {
		if b.Rows == 0 {
			return nil
		}
		if len(b.Cols) != 1 || b.Cols[0].Type != columnbatch.TypeDynamic || row+b.Rows > snapLen {
			ok = false
			return durable.ErrClosed
		}
		src := &b.Cols[0]
		for i := range b.Rows {
			if src.IsNull(i) || src.DynamicKindAt(i) == columnbatch.DynNull {
				col.markRowNull(row)
				col.rowOffs = append(col.rowOffs, uint32(len(col.rowCodes)))
			} else if src.DynamicKindAt(i) == columnbatch.DynJSON {
				if !col.parseRow(row, src.DynamicBytes(i)) {
					ok = false
					return durable.ErrClosed
				}
			} else {
				ok = false
				return durable.ErrClosed
			}
			row++
		}
		return nil
	})
	if err != nil || !ok || row != snapLen {
		return nil
	}
	sc := col.finish(snapGen)
	if sc == nil {
		return nil
	}
	storeArraySidecar(table, colPhys, sc)
	return sc
}

func (sc *arrayColSidecar) lookupCodeStr(s string) (uint32, bool) {
	c, ok := sc.dictStr[s]
	return c, ok
}

func (sc *arrayColSidecar) lookupCodeInt(v int64) (uint32, bool) {
	c, ok := sc.dictInt[v]
	return c, ok
}

func (sc *arrayColSidecar) lookupCodeUUID(hi, lo int64) (uint32, bool) {
	c, ok := sc.dictUUID[arrayUUIDKey{hi: hi, lo: lo}]
	return c, ok
}

func parseJSONArrayTextItems(s string, dst *[]string, hasNull *bool) bool {
	out := (*dst)[:0]
	i := skipJSONWS(s, 1)
	if i < len(s) && s[i] == ']' {
		*dst = out
		return skipJSONWS(s, i+1) == len(s)
	}
	sb := byteview.Bytes(s)
	var tmp []byte
	for {
		if i >= len(s) {
			return false
		}
		if len(s)-i >= 4 && s[i:i+4] == "null" {
			*hasNull = true
			i += 4
		} else if s[i] == '"' {
			start := i + 1
			i = start
			hasEsc := false
			closed := false
			for i < len(s) {
				for i+8 <= len(sb) {
					w := binary.LittleEndian.Uint64(sb[i:])
					if m := swarHasZeroByte(w^swarQuoteMask) | swarHasZeroByte(w^swarSlashMask); m != 0 {
						i += bits.TrailingZeros64(m) >> 3
						break
					}
					i += 8
				}
				if i >= len(s) {
					break
				}
				ch := s[i]
				if ch == '"' {
					closed = true
					break
				}
				if ch == '\\' {
					hasEsc = true
					i += 2
					continue
				}
				i++
			}
			if !closed {
				return false
			}
			if !hasEsc {
				out = append(out, s[start:i])
			} else {
				dec, okD := unescapeJSONStringBytes(tmp[:0], sb[start-1:i+1])
				if !okD {
					return false
				}
				tmp = dec
				out = append(out, string(dec))
			}
			i++
		} else {
			return false
		}
		i = skipJSONWS(s, i)
		if i >= len(s) {
			return false
		}
		if s[i] == ']' {
			if skipJSONWS(s, i+1) != len(s) {
				return false
			}
			*dst = out
			return true
		}
		if s[i] != ',' {
			return false
		}
		i = skipJSONWS(s, i+1)
	}
}

func parsePGArrayTextItems(s string, dst *[]string, hasNull *bool) bool {
	out := (*dst)[:0]
	body := s[1 : len(s)-1]
	if strings.TrimSpace(body) == "" {
		*dst = out
		return true
	}
	var buf []byte
	for i := 0; i < len(body); {
		for i < len(body) && (body[i] == ' ' || body[i] == '\t') {
			i++
		}
		if i == len(body) {
			return false
		}
		if body[i] == '"' {
			i++
			buf = buf[:0]
			closed := false
			for i < len(body) {
				if body[i] == '\\' && i+1 < len(body) {
					buf = append(buf, body[i+1])
					i += 2
					continue
				}
				if body[i] == '"' {
					i++
					closed = true
					break
				}
				buf = append(buf, body[i])
				i++
			}
			if !closed {
				return false
			}
			out = append(out, string(buf))
		} else {
			start := i
			for i < len(body) && body[i] != ',' {
				i++
			}
			tok := strings.TrimSpace(body[start:i])
			if strings.EqualFold(tok, "NULL") {
				*hasNull = true
			} else {
				out = append(out, tok)
			}
		}
		for i < len(body) && (body[i] == ' ' || body[i] == '\t') {
			i++
		}
		if i == len(body) {
			break
		}
		if body[i] != ',' {
			return false
		}
		i++
		if i == len(body) {
			return false
		}
	}
	*dst = out
	return true
}

func parsePGOrJSONArrayItems(raw string, dst *[]string, hasNull *bool) bool {
	*hasNull = false
	s := strings.TrimSpace(raw)
	if len(s) < 2 {
		return false
	}
	if s[0] == '[' && s[len(s)-1] == ']' {
		return parseJSONArrayTextItems(s, dst, hasNull)
	}
	if s[0] == '{' && s[len(s)-1] == '}' {
		return parsePGArrayTextItems(s, dst, hasNull)
	}
	return false
}

func coerceArrayTextArg(raw any, dst *[]string, hasNull *bool) bool {
	*hasNull = false
	switch xs := raw.(type) {
	case string:
		return parsePGOrJSONArrayItems(xs, dst, hasNull)
	case []byte:
		return parsePGOrJSONArrayItems(byteview.String(xs), dst, hasNull)
	case []string:
		*dst = append((*dst)[:0], xs...)
		return true
	case []any:
		out := (*dst)[:0]
		for _, el := range xs {
			switch e := el.(type) {
			case nil:
				*hasNull = true
			case string:
				out = append(out, e)
			case *string:
				if e == nil {
					*hasNull = true
				} else {
					out = append(out, *e)
				}
			case []byte:
				out = append(out, string(e))
			default:
				return false
			}
		}
		*dst = out
		return true
	default:
		return false
	}
}

func coerceArrayIntArg(raw any, dst *[]int64, hasNull *bool) bool {
	*hasNull = false
	switch xs := raw.(type) {
	case string:
		var strs []string
		if !parsePGOrJSONArrayIntItems(xs, dst, hasNull) {
			if !parsePGOrJSONArrayItems(xs, &strs, hasNull) {
				return false
			}
			out := (*dst)[:0]
			for _, s := range strs {
				v, err := strconv.ParseInt(s, 10, 64)
				if err != nil {
					return false
				}
				out = append(out, v)
			}
			*dst = out
		}
		return true
	case []byte:
		return coerceArrayIntArg(byteview.String(xs), dst, hasNull)
	case []int64:
		*dst = append((*dst)[:0], xs...)
		return true
	case []int:
		out := (*dst)[:0]
		for _, v := range xs {
			out = append(out, int64(v))
		}
		*dst = out
		return true
	case []int32:
		out := (*dst)[:0]
		for _, v := range xs {
			out = append(out, int64(v))
		}
		*dst = out
		return true
	case []any:
		out := (*dst)[:0]
		for _, el := range xs {
			if el == nil {
				*hasNull = true
				continue
			}
			v, ok := coerceDurableIntArg(el)
			if !ok {
				return false
			}
			out = append(out, v)
		}
		*dst = out
		return true
	default:
		return false
	}
}

func parsePGOrJSONArrayIntItems(raw string, dst *[]int64, hasNull *bool) bool {
	*hasNull = false
	s := strings.TrimSpace(raw)
	if len(s) < 2 || !((s[0] == '[' && s[len(s)-1] == ']') || (s[0] == '{' && s[len(s)-1] == '}')) {
		return false
	}
	body := strings.TrimSpace(s[1 : len(s)-1])
	out := (*dst)[:0]
	if len(body) == 0 {
		*dst = out
		return true
	}
	for len(body) > 0 {
		comma := strings.IndexByte(body, ',')
		tok := body
		if comma >= 0 {
			tok = body[:comma]
			body = body[comma+1:]
		} else {
			body = ""
		}
		tok = strings.TrimSpace(tok)
		if strings.EqualFold(tok, "NULL") {
			*hasNull = true
			continue
		}
		v, nx, okI := parseJSONIntToken(byteview.Bytes(tok), 0)
		if !okI || nx != len(tok) {
			return false
		}
		out = append(out, v)
	}
	*dst = out
	return true
}

func coerceArrayUUIDArg(raw any, dst *[]arrayUUIDKey, tmpStr *[]string, hasNull *bool) bool {
	if !coerceArrayTextArg(raw, tmpStr, hasNull) {
		return false
	}
	out := (*dst)[:0]
	for _, s := range *tmpStr {
		hi, lo, ok := parseUUIDAnyBiased(s)
		if !ok {
			return false
		}
		out = append(out, arrayUUIDKey{hi: hi, lo: lo})
	}
	*dst = out
	return true
}
