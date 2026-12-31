package driver

import (
	"bytes"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

type arrayElemKind uint8

const (
	arrElemNone arrayElemKind = iota
	arrElemAuto
	arrElemEmpty
	arrElemText
	arrElemInt
	arrElemUUID
)

type arrayPredOp uint8

const (
	arrPredOverlap arrayPredOp = iota
	arrPredContains
	arrPredAnyEq
	arrPredAllNe
)

const (
	arrayMaskModeMaxDistinct = 64
	arrayMaxSidecarEntries   = 64
	arrayMaxSidecarBytes     = 64 << 20 // 64 MiB global budget
	arrayMaxDenseBitmapBytes = 32 << 20 // 32 MiB cap for per-column inverted bitmaps
	maxStrProbeLits          = 16384
)

type arrayUUIDKey struct {
	hi int64
	lo int64
}

type arrayColSidecar struct {
	gen         uint64
	rows        int
	elemKind    arrayElemKind
	byteSize    int64
	rowNulls    []uint64 // bit r = 1 iff row r is SQL NULL
	hasNullElem []uint64 // bit r = 1 iff row r is non-NULL array containing NULL element
	maskMode    bool
	numDistinct int
	dictStr     map[string]uint32
	dictInt     map[int64]uint32
	dictUUID    map[arrayUUIDKey]uint32
	masks       []int64    // mask mode: per-row uint64 bitmask of present elements
	words       int        // bitmap mode: len of each inverted row bitmap
	bitmaps     [][]uint64 // bitmap mode: code -> row bitmap
	bitmapArena []uint64   // backing storage for bitmaps
}

type arraySidecarKey struct {
	table   *durable.Table
	colPhys int
}

type arraySidecarEntry struct {
	key  arraySidecarKey
	val  *arrayColSidecar
	tick uint64
}

var (
	arraySidecarMu     sync.Mutex
	arraySidecarCache  = make(map[arraySidecarKey]*arraySidecarEntry)
	arraySidecarBytes  int64
	arraySidecarTick   uint64
	sharedArrayBufMu   sync.RWMutex
	sharedArrayRowIdx  []int64
	sharedArrayZeroI64 []int64
	sharedArrayAllOnes []uint64
)

func getSharedArrayRowIdx(n int) []int64 {
	sharedArrayBufMu.RLock()
	if len(sharedArrayRowIdx) >= n {
		out := sharedArrayRowIdx[:n]
		sharedArrayBufMu.RUnlock()
		return out
	}
	sharedArrayBufMu.RUnlock()
	sharedArrayBufMu.Lock()
	defer sharedArrayBufMu.Unlock()
	if len(sharedArrayRowIdx) < n {
		grow := max(n, len(sharedArrayRowIdx)*2)
		if grow < 256 {
			grow = 256
		}
		buf := make([]int64, grow)
		for i := range buf {
			buf[i] = int64(i)
		}
		sharedArrayRowIdx = buf
	}
	return sharedArrayRowIdx[:n]
}

func getSharedArrayZeroI64(n int) []int64 {
	sharedArrayBufMu.RLock()
	if len(sharedArrayZeroI64) >= n {
		out := sharedArrayZeroI64[:n]
		sharedArrayBufMu.RUnlock()
		return out
	}
	sharedArrayBufMu.RUnlock()
	sharedArrayBufMu.Lock()
	defer sharedArrayBufMu.Unlock()
	if len(sharedArrayZeroI64) < n {
		grow := max(n, len(sharedArrayZeroI64)*2)
		if grow < 256 {
			grow = 256
		}
		sharedArrayZeroI64 = make([]int64, grow)
	}
	return sharedArrayZeroI64[:n]
}

func getSharedArrayAllOnes(words int) []uint64 {
	sharedArrayBufMu.RLock()
	if len(sharedArrayAllOnes) >= words {
		out := sharedArrayAllOnes[:words]
		sharedArrayBufMu.RUnlock()
		return out
	}
	sharedArrayBufMu.RUnlock()
	sharedArrayBufMu.Lock()
	defer sharedArrayBufMu.Unlock()
	if len(sharedArrayAllOnes) < words {
		grow := max(words, len(sharedArrayAllOnes)*2)
		if grow < 64 {
			grow = 64
		}
		buf := make([]uint64, grow)
		for i := range buf {
			buf[i] = ^uint64(0)
		}
		sharedArrayAllOnes = buf
	}
	return sharedArrayAllOnes[:words]
}

func lookupArraySidecar(table *durable.Table, colPhys int, gen uint64, rows int) *arrayColSidecar {
	key := arraySidecarKey{table: table, colPhys: colPhys}
	arraySidecarMu.Lock()
	defer arraySidecarMu.Unlock()
	ent := arraySidecarCache[key]
	if ent == nil || ent.val.gen != gen || ent.val.rows != rows {
		return nil
	}
	arraySidecarTick++
	ent.tick = arraySidecarTick
	return ent.val
}

func storeArraySidecar(table *durable.Table, colPhys int, sc *arrayColSidecar) {
	if sc == nil || sc.byteSize > arrayMaxSidecarBytes {
		return
	}
	key := arraySidecarKey{table: table, colPhys: colPhys}
	arraySidecarMu.Lock()
	defer arraySidecarMu.Unlock()
	if old := arraySidecarCache[key]; old != nil {
		arraySidecarBytes -= old.val.byteSize
		delete(arraySidecarCache, key)
	}
	for len(arraySidecarCache) >= arrayMaxSidecarEntries ||
		(len(arraySidecarCache) > 0 && arraySidecarBytes+sc.byteSize > arrayMaxSidecarBytes) {
		var victimKey arraySidecarKey
		var victimTick uint64
		first := true
		for k, e := range arraySidecarCache {
			if first || e.tick < victimTick {
				victimKey = k
				victimTick = e.tick
				first = false
			}
		}
		if victim := arraySidecarCache[victimKey]; victim != nil {
			arraySidecarBytes -= victim.val.byteSize
		}
		delete(arraySidecarCache, victimKey)
	}
	arraySidecarTick++
	arraySidecarCache[key] = &arraySidecarEntry{key: key, val: sc, tick: arraySidecarTick}
	arraySidecarBytes += sc.byteSize
}

func classifyArraySQLType(sqlType string) arrayElemKind {
	s := strings.TrimSpace(sqlType)
	if s == "" {
		return arrElemNone
	}
	up := strings.ToUpper(s)
	switch {
	case strings.HasSuffix(up, "[]"):
		up = strings.TrimSpace(up[:len(up)-2])
	case strings.HasSuffix(up, " ARRAY"):
		up = strings.TrimSpace(up[:len(up)-6])
	default:
		return arrElemNone
	}
	if up == "" || strings.HasSuffix(up, "]") || strings.HasSuffix(up, " ARRAY") {
		return arrElemNone
	}
	if idx := strings.IndexByte(up, '('); idx >= 0 {
		up = strings.TrimSpace(up[:idx])
	}
	switch up {
	case "TEXT", "VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER", "BPCHAR":
		return arrElemText
	case "INT", "INT2", "INT4", "INT8", "INTEGER", "SMALLINT", "BIGINT":
		return arrElemInt
	case "UUID":
		return arrElemUUID
	default:
		return arrElemNone
	}
}

func columnarArrayKinds(meta *tableMeta, cSchema *query.ColumnarSchema) []arrayElemKind {
	if meta == nil || meta.Schema == nil || cSchema == nil || len(cSchema.Columns) == 0 {
		return nil
	}
	var kinds []arrayElemKind
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if len(f.Path) < 2 || f.Path[0] != '/' {
			continue
		}
		if f.SQLType == "JSON" || f.SQLType == "JSONB" || isVectorSQLType(f.SQLType) {
			continue
		}
		if store.SchemaType(f.Types)&^store.SchemaNull != store.SchemaArray {
			continue
		}
		ek := arrElemAuto
		if f.SQLType != "" {
			ek = classifyArraySQLType(f.SQLType)
			if ek == arrElemNone {
				continue
			}
		}
		idx := cSchema.IndexOf(f.Path[1:])
		if idx < 0 || idx >= len(cSchema.Types) || cSchema.Types[idx] != columnbatch.TypeDynamic {
			continue
		}
		if kinds == nil {
			kinds = make([]arrayElemKind, len(cSchema.Columns))
		}
		kinds[idx] = ek
	}
	return kinds
}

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
	if code, ok := c.dictStr[string(b)]; ok {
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

func skipJSONStrWS(s string, i int) int {
	for i < len(s) {
		switch s[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

func skipJSONWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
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

func decodeJSONStrRaw(quoted []byte, dst []byte) ([]byte, bool) {
	raw := quoted[1 : len(quoted)-1]
	if bytes.IndexByte(raw, '\\') < 0 {
		return raw, true
	}
	out, ok := unescapeJSONStringBytes(dst[:0], quoted)
	return out, ok
}

func parseJSONIntToken(b []byte, i int) (val int64, next int, ok bool) {
	start := i
	if i < len(b) && b[i] == '-' {
		i++
	}
	if i >= len(b) || b[i] < '0' || b[i] > '9' {
		return 0, 0, false
	}
	for i < len(b) && b[i] >= '0' && b[i] <= '9' {
		i++
	}
	if i < len(b) && (b[i] == '.' || b[i] == 'e' || b[i] == 'E') {
		return 0, 0, false
	}
	v, err := strconv.ParseInt(string(b[start:i]), 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return v, i, true
}

func (c *arrayRowCollector) parseRow(row int, raw []byte) bool {
	i := skipJSONWS(raw, 0)
	if i >= len(raw) || bytes.HasPrefix(raw[i:], []byte("null")) {
		if i < len(raw) {
			j := skipJSONWS(raw, i+4)
			if j == len(raw) {
				c.markRowNull(row)
				c.rowOffs = append(c.rowOffs, uint32(len(c.rowCodes)))
				return true
			}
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
		if bytes.HasPrefix(raw[i:], []byte("null")) {
			c.markNullElem(row)
			i += 4
		} else {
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
					return false
				}
			}
			var code uint32
			var ok bool
			switch c.elemKind {
			case arrElemText:
				sRaw, nx, okS := scanJSONStringRaw(raw, i)
				if !okS {
					return false
				}
				decoded, okD := decodeJSONStrRaw(raw[i:nx], c.strBuf)
				if !okD {
					return false
				}
				if bytes.IndexByte(sRaw, '\\') >= 0 {
					c.strBuf = decoded
				}
				if c.allUUID {
					if _, _, okU := parseUUIDAnyBiased(string(decoded)); !okU {
						c.allUUID = false
					}
				}
				code, ok = c.internStr(decoded)
				i = nx
			case arrElemInt:
				v, nx, okI := parseJSONIntToken(raw, i)
				if !okI {
					return false
				}
				code, ok = c.internInt(v)
				i = nx
			case arrElemUUID:
				sRaw, nx, okS := scanJSONStringRaw(raw, i)
				if !okS {
					return false
				}
				decoded, okD := decodeJSONStrRaw(raw[i:nx], c.strBuf)
				if !okD {
					return false
				}
				if bytes.IndexByte(sRaw, '\\') >= 0 {
					c.strBuf = decoded
				}
				hi, lo, okU := parseUUIDAnyBiased(string(decoded))
				if !okU {
					return false
				}
				code, ok = c.internUUID(hi, lo)
				i = nx
			default:
				return false
			}
			if !ok {
				return false
			}
			c.rowCodes = append(c.rowCodes, code)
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
	for code := range c.numDistinct {
		base := code * c.words
		bitmaps[code] = arena[base : base+c.words]
	}
	for r := range c.rows {
		s, e := c.rowOffs[r], c.rowOffs[r+1]
		w := r >> 6
		bit := uint64(1) << uint(r&63)
		for _, code := range c.rowCodes[s:e] {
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

func parsePGOrJSONArrayItems(raw string, dst *[]string, hasNull *bool) bool {
	*hasNull = false
	out := (*dst)[:0]
	s := strings.TrimSpace(raw)
	if len(s) < 2 {
		return false
	}
	if s[0] == '[' && s[len(s)-1] == ']' {
		i := skipJSONStrWS(s, 1)
		if i < len(s) && s[i] == ']' {
			*dst = out
			return skipJSONStrWS(s, i+1) == len(s)
		}
		var tmp []byte
		for {
			if i >= len(s) {
				return false
			}
			if strings.HasPrefix(s[i:], "null") {
				*hasNull = true
				i += 4
			} else if s[i] == '"' {
				start := i + 1
				i = start
				hasEsc := false
				closed := false
				for i < len(s) {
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
					dec, okD := unescapeJSONStringBytes(tmp[:0], []byte(s[start-1:i+1]))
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
			i = skipJSONStrWS(s, i)
			if i >= len(s) {
				return false
			}
			if s[i] == ']' {
				if skipJSONStrWS(s, i+1) != len(s) {
					return false
				}
				*dst = out
				return true
			}
			if s[i] != ',' {
				return false
			}
			i = skipJSONStrWS(s, i+1)
		}
	}
	if s[0] == '{' && s[len(s)-1] == '}' {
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
	return false
}

func coerceArrayTextArg(raw any, dst *[]string, hasNull *bool) bool {
	*hasNull = false
	switch xs := raw.(type) {
	case string:
		return parsePGOrJSONArrayItems(xs, dst, hasNull)
	case []byte:
		return parsePGOrJSONArrayItems(string(xs), dst, hasNull)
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
		return coerceArrayIntArg(string(xs), dst, hasNull)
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
		v, err := strconv.ParseInt(tok, 10, 64)
		if err != nil {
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

type durableArrayBind struct {
	colPhys      int
	elemKind     arrayElemKind
	op           arrayPredOp
	maskMode     bool
	hasNullSlot  bool
	exprSlot     uint8 // maskMode: mask col; bitmapMode: rowIdx col
	nullElemSlot uint8 // valid iff hasNullSlot
	bitsetSlot   uint8 // valid iff !maskMode
	paramSlot    uint8 // maskMode: qMask (or qBit for ANY/ALL)
	expectSlot   uint8 // maskMode + Contains: expected masked value
	argIdx       int   // >= 0 for param, -1 for literal
	litRaw       string
	litInt       int64
	litIsInt     bool
	sidecar      *arrayColSidecar
	bitsBuf      []uint64
	tmpStr       []string
	tmpInt       []int64
	tmpUUID      []arrayUUIDKey
	tmpCodes     []uint32
}

type durableStrProbeSet struct {
	slot       uint8
	argIdx     int // >= 0 for = ANY($1) / != ALL($1), -1 for literal IN list
	tbl        exprjit.StrProbeTable
	cacheArena []byte
	cacheOffs  []uint32
	tmpStrs    []string
	tmpSlices  [][]byte
}

type durableScanWhereExt struct {
	table       *durable.Table
	arrayKinds  []arrayElemKind
	jsonbCols   []bool
	arrays      []durableArrayBind
	arraySlots  []int // exprCol slots owned by arrays (skipped by bindDurableInputColsTyped)
	strProbes   []durableStrProbeSet
	nextBitset  int
	usesStrView bool
	needsReplan bool
}

func (b *durableWhereBuilder) arrayColPhys(path *sqlast.PathExpr, ext *durableScanWhereExt) (int, arrayElemKind, bool) {
	if ext == nil || len(ext.arrayKinds) == 0 || path == nil {
		return -1, arrElemNone, false
	}
	name, ok := directColumn(path)
	if !ok {
		return -1, arrElemNone, false
	}
	phys := b.cSchema.IndexOf(name)
	if phys < 0 || phys >= len(ext.arrayKinds) || ext.arrayKinds[phys] == arrElemNone {
		return -1, arrElemNone, false
	}
	return phys, ext.arrayKinds[phys], true
}

func (b *durableWhereBuilder) allocVirtualArraySlot(ext *durableScanWhereExt) (uint8, bool) {
	if len(b.exprPhys) >= exprjit.MaxCols {
		return 0, false
	}
	idx := len(b.exprPhys)
	if len(b.exprKinds) < idx {
		for len(b.exprKinds) < idx {
			b.exprKinds = append(b.exprKinds, dColDefault)
		}
	}
	b.exprPhys = append(b.exprPhys, -1)
	b.exprKinds = append(b.exprKinds, dColDefault)
	ext.arraySlots = append(ext.arraySlots, idx)
	return uint8(idx), true
}

func (ext *durableScanWhereExt) getOrBuildSidecar(colPhys int, ek arrayElemKind) *arrayColSidecar {
	if ext.table == nil {
		return nil
	}
	var snap durable.Snapshot
	if err := ext.table.SnapshotInto(&snap); err != nil {
		return nil
	}
	gen := snap.Generation()
	rows := int(snap.Len())
	snap.Close()
	if rows > directColumnarMaxCachedRows {
		return nil
	}
	return buildArraySidecar(ext.table, colPhys, ek, gen, rows)
}

func newDurableWhereExt(table *durable.Table, meta *tableMeta, cSchema *query.ColumnarSchema) *durableScanWhereExt {
	if table == nil {
		return nil
	}
	return &durableScanWhereExt{
		table:      table,
		arrayKinds: columnarArrayKinds(meta, cSchema),
		jsonbCols:  columnarJSONBCols(meta, cSchema),
	}
}

func durableWhereExtForSelect(s *stmt, cSchema *query.ColumnarSchema, sel *sqlast.SelectStmt) *durableScanWhereExt {
	if s == nil || s.conn == nil || s.conn.db == nil || sel == nil || len(sel.From) == 0 {
		return nil
	}
	t := s.conn.db.tables.get(sel.From[0].Name)
	if t == nil {
		return nil
	}
	return newDurableWhereExt(t.collection, t.meta, cSchema)
}

func (b *durableWhereBuilder) extValid() bool {
	return b.ext == nil || !(b.ext.usesStrView && len(b.nodes) > exprjit.MaxOps-3)
}

func (b *durableWhereBuilder) topBitsetSlotsUsed() int {
	n := 0
	for i := range b.bounds {
		if m := b.bounds[i].jsonb; m != nil && m.mode == jsonbModeBitmap {
			n++
		}
	}
	if b.ext != nil {
		n += b.ext.nextBitset
	}
	return n
}

func (b *durableWhereBuilder) allocTopBitsetSlot() (uint8, bool) {
	top := b.topBitsetSlotsUsed()
	if len(b.bitsets)+top >= exprjit.MaxBitsets {
		return 0, false
	}
	return uint8(exprjit.MaxBitsets - 1 - top), true
}

func (b *durableWhereBuilder) extArrays() []durableArrayBind {
	if b.ext == nil {
		return nil
	}
	return b.ext.arrays
}

func (b *durableWhereBuilder) extStrProbes() []durableStrProbeSet {
	if b.ext == nil {
		return nil
	}
	return b.ext.strProbes
}

func encodeArrayFuncLitToJSON(sc *sqlast.ScalarExpr) (jsonLit string, ok bool) {
	if sc == nil || sc.Kind != sqlast.ScalarFunc || sc.Value.Kind != sqlast.OperandString ||
		sc.Value.Type != sqlast.SQLTypeArray || sc.Value.Text != "jsonb_build_array" {
		return "", false
	}
	if len(sc.Whens) == 0 {
		return "[]", true
	}
	buf := make([]byte, 0, len(sc.Whens)*16+2)
	buf = append(buf, '[')
	for i := range sc.Whens {
		if i > 0 {
			buf = append(buf, ',')
		}
		var okEl bool
		buf, okEl = appendArrayLitElemJSON(buf, sc.Whens[i].Result)
		if !okEl {
			return "", false
		}
	}
	buf = append(buf, ']')
	return string(buf), true
}

func appendArrayLitElemJSON(dst []byte, el *sqlast.ScalarExpr) ([]byte, bool) {
	if el == nil || el.Kind == sqlast.ScalarNull {
		return nil, false
	}
	// Unwrap type-preserving literal casts such as 'core'::text, 'uuid'::uuid, or 1::int.
	if el.Kind == sqlast.ScalarCast && el.Left != nil && el.Left.Kind == sqlast.ScalarLiteral {
		lit := el.Left
		switch el.Cast {
		case sqlast.ScalarCastText, sqlast.ScalarCastJSON:
			if lit.Value.Kind == sqlast.OperandString {
				el = lit
			} else {
				return nil, false
			}
		case sqlast.ScalarCastNumeric:
			if lit.Value.Kind == sqlast.OperandNumber {
				el = lit
			} else {
				return nil, false
			}
		case sqlast.ScalarCastBoolean:
			if lit.Value.Kind == sqlast.OperandBool {
				el = lit
			} else {
				return nil, false
			}
		default:
			return nil, false
		}
	}
	switch el.Kind {
	case sqlast.ScalarLiteral:
		switch el.Value.Kind {
		case sqlast.OperandNull:
			return nil, false
		case sqlast.OperandString:
			return appendDriverJSONString(dst, el.Value.Text), true
		case sqlast.OperandNumber:
			if !isValidArrayJSONNumber(el.Value.Text) {
				return nil, false
			}
			return append(dst, el.Value.Text...), true
		case sqlast.OperandBool:
			if el.Value.Bool {
				return append(dst, "true"...), true
			}
			return append(dst, "false"...), true
		default:
			return nil, false
		}
	case sqlast.ScalarUnary:
		if el.Left == nil || el.Left.Kind != sqlast.ScalarLiteral || el.Left.Value.Kind != sqlast.OperandNumber {
			return nil, false
		}
		num := el.Left.Value.Text
		if !isValidArrayJSONNumber(num) {
			return nil, false
		}
		if el.Op == sqlast.ScalarNegative {
			if len(num) > 0 && num[0] == '-' {
				return append(dst, num[1:]...), true
			}
			dst = append(dst, '-')
			return append(dst, num...), true
		}
		if el.Op == sqlast.ScalarPositive {
			return append(dst, num...), true
		}
		return nil, false
	default:
		return nil, false
	}
}

func isValidArrayJSONNumber(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[i] == '-' {
		i++
		if i >= len(s) {
			return false
		}
	}
	for ; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func matchArrayOperand(sc *sqlast.ScalarExpr) (argIdx int, lit string, isParam, ok bool) {
	for sc != nil && sc.Kind == sqlast.ScalarCast &&
		(sc.Cast == sqlast.ScalarCastJSON || sc.Cast == sqlast.ScalarCastArray) {
		sc = sc.Left
	}
	if sc == nil {
		return -1, "", false, false
	}
	if sc.Kind == sqlast.ScalarLiteral {
		switch sc.Value.Kind {
		case sqlast.OperandParam:
			return sc.Value.Ordinal, "", true, true
		case sqlast.OperandString, sqlast.OperandJSON:
			return -1, sc.Value.Text, false, true
		}
		return -1, "", false, false
	}
	if jLit, okArr := encodeArrayFuncLitToJSON(sc); okArr {
		return -1, jLit, false, true
	}
	return -1, "", false, false
}

func emitArrayPredNodes(b *durableWhereBuilder, ext *durableScanWhereExt, bind *durableArrayBind, sidecar *arrayColSidecar) (int32, bool) {
	exprSlot, ok := b.allocVirtualArraySlot(ext)
	if !ok {
		return -1, false
	}
	bind.exprSlot = exprSlot
	bind.maskMode = sidecar.maskMode
	bind.sidecar = sidecar
	var node int32
	if sidecar.maskMode {
		if b.nParam >= exprjit.MaxParams {
			return -1, false
		}
		pSlot := b.nParam
		b.nParam++
		bind.paramSlot = pSlot
		colN, okC := b.push(exprjit.ColRef(exprSlot))
		pN, okP := b.push(exprjit.ParamI64(int(pSlot)))
		if !okC || !okP {
			return -1, false
		}
		andN, okA := b.push(exprjit.Binary(exprjit.OpBitAnd, colN, pN))
		if !okA {
			return -1, false
		}
		if bind.op == arrPredContains {
			if b.nParam >= exprjit.MaxParams {
				return -1, false
			}
			eSlot := b.nParam
			b.nParam++
			bind.expectSlot = eSlot
			eN, okE := b.push(exprjit.ParamI64(int(eSlot)))
			if !okE {
				return -1, false
			}
			node, ok = b.push(exprjit.Binary(exprjit.OpEq, andN, eN))
		} else {
			c0, ok0 := b.push(exprjit.ConstI64(0))
			if !ok0 {
				return -1, false
			}
			node, ok = b.push(exprjit.Binary(exprjit.OpNe, andN, c0))
		}
		if !ok {
			return -1, false
		}
	} else {
		bsSlot, okS := b.allocTopBitsetSlot()
		if !okS {
			return -1, false
		}
		ext.nextBitset++
		bind.bitsetSlot = bsSlot
		rowN, okR := b.push(exprjit.ColRef(exprSlot))
		if !okR {
			return -1, false
		}
		node, ok = b.push(exprjit.BitsetSlot(bsSlot, rowN))
		if !ok {
			return -1, false
		}
	}
	if (bind.op == arrPredAnyEq || bind.op == arrPredAllNe) && sidecar.hasNullElem != nil {
		nullSlot, okN := b.allocVirtualArraySlot(ext)
		if !okN {
			return -1, false
		}
		bind.hasNullSlot = true
		bind.nullElemSlot = nullSlot
		nCol, okNC := b.push(exprjit.ColRef(nullSlot))
		c1, ok1 := b.push(exprjit.ConstI64(1))
		if !okNC || !ok1 {
			return -1, false
		}
		nullBool, okNB := b.push(exprjit.Binary(exprjit.OpEq, nCol, c1))
		if !okNB {
			return -1, false
		}
		node, ok = b.push(exprjit.Binary(exprjit.OpOr, node, nullBool))
		if !ok {
			return -1, false
		}
	}
	if bind.op == arrPredAllNe {
		node, ok = b.push(exprjit.Unary(exprjit.OpNot, node))
		if !ok {
			return -1, false
		}
	}
	ext.arrays = append(ext.arrays, *bind)
	return node, true
}

func lowerArrayOverlaps(b *durableWhereBuilder, ext *durableScanWhereExt, ex *sqlast.Expr) (int32, bool) {
	se := ex.ScalarLeft
	if se == nil || se.Kind != sqlast.ScalarBinary || se.Op != sqlast.ScalarOverlaps ||
		se.Left == nil || se.Right == nil {
		return -1, false
	}
	var colSc, otherSc *sqlast.ScalarExpr
	var phys int
	var ek arrayElemKind
	var ok bool
	if se.Left.Kind == sqlast.ScalarPath {
		if phys, ek, ok = b.arrayColPhys(se.Left.Path, ext); ok {
			colSc, otherSc = se.Left, se.Right
		}
	}
	if colSc == nil && se.Right.Kind == sqlast.ScalarPath {
		if phys, ek, ok = b.arrayColPhys(se.Right.Path, ext); ok {
			colSc, otherSc = se.Right, se.Left
		}
	}
	if colSc == nil {
		return -1, false
	}
	argOrd, lit, isParam, okR := matchArrayOperand(otherSc)
	if !okR {
		return -1, false
	}
	argIdx := -1
	if isParam {
		if argIdx, ok = resolveDirectParamIdx(b.s, argOrd); !ok {
			return -1, false
		}
	}
	sidecar := ext.getOrBuildSidecar(phys, ek)
	if sidecar == nil {
		return -1, false
	}
	bind := durableArrayBind{
		colPhys:  phys,
		elemKind: ek,
		op:       arrPredOverlap,
		argIdx:   argIdx,
		litRaw:   lit,
	}
	node, ok := emitArrayPredNodes(b, ext, &bind, sidecar)
	return b.negateIf(node, ok, ex.Negated)
}

func lowerArrayContains(b *durableWhereBuilder, ext *durableScanWhereExt, ex *sqlast.Expr) (int32, bool) {
	if ex.Path == nil || len(ex.List) > 0 {
		return -1, false
	}
	phys, ek, ok := b.arrayColPhys(ex.Path, ext)
	if !ok {
		return -1, false
	}
	argIdx := -1
	lit := ""
	switch ex.Value.Kind {
	case sqlast.OperandParam:
		if argIdx, ok = resolveDirectParamIdx(b.s, ex.Value.Ordinal); !ok {
			return -1, false
		}
	case sqlast.OperandJSON, sqlast.OperandString:
		lit = ex.Value.Text
	default:
		return -1, false
	}
	sidecar := ext.getOrBuildSidecar(phys, ek)
	if sidecar == nil {
		return -1, false
	}
	bind := durableArrayBind{
		colPhys:  phys,
		elemKind: ek,
		op:       arrPredContains,
		argIdx:   argIdx,
		litRaw:   lit,
	}
	node, ok := emitArrayPredNodes(b, ext, &bind, sidecar)
	return b.negateIf(node, ok, ex.Negated)
}

func lowerArrayQuantAnyAll(b *durableWhereBuilder, ext *durableScanWhereExt, ex *sqlast.Expr) (int32, bool) {
	if ex.Path == nil || ex.ScalarRight != nil || ex.ScalarLeft != nil {
		return -1, false
	}
	phys, ek, ok := b.arrayColPhys(ex.Path, ext)
	if !ok {
		return -1, false
	}
	var op arrayPredOp
	switch {
	case ex.Op == sqlast.OpEq && !ex.Insensitive:
		op = arrPredAnyEq
	case ex.Op == sqlast.OpNe && ex.Insensitive:
		op = arrPredAllNe
	default:
		return -1, false
	}
	bind := durableArrayBind{
		colPhys:  phys,
		elemKind: ek,
		op:       op,
		argIdx:   -1,
	}
	switch ex.Value.Kind {
	case sqlast.OperandParam:
		if bind.argIdx, ok = resolveDirectParamIdx(b.s, ex.Value.Ordinal); !ok {
			return -1, false
		}
	case sqlast.OperandString:
		bind.litRaw = ex.Value.Text
	case sqlast.OperandNumber:
		if ek != arrElemInt && ek != arrElemAuto {
			return -1, false
		}
		v, err := strconv.ParseInt(ex.Value.Text, 10, 64)
		if err != nil {
			return -1, false
		}
		bind.litInt = v
		bind.litIsInt = true
	default:
		return -1, false
	}
	sidecar := ext.getOrBuildSidecar(phys, ek)
	if sidecar == nil {
		return -1, false
	}
	if bind.litIsInt && sidecar.elemKind != arrElemInt && sidecar.elemKind != arrElemEmpty {
		return -1, false
	}
	node, ok := emitArrayPredNodes(b, ext, &bind, sidecar)
	return b.negateIf(node, ok, ex.Negated)
}

func lowerStrInHashProbe(b *durableWhereBuilder, ext *durableScanWhereExt, ex *sqlast.Expr) (int32, bool) {
	if ext == nil || ex.Subquery != nil || ex.RightPath != nil || ex.ScalarLeft != nil || len(ex.List) == 0 {
		return -1, false
	}
	if _, _, isTyped := b.typedColPhys(ex.Path); isTyped {
		return -1, false
	}
	phys, isBytes := b.bytesColPhys(ex.Path)
	if !isBytes {
		return -1, false
	}
	if len(ex.List) <= exprjit.MaxStrViewCols && len(b.strTgts)+len(ex.List) <= exprjit.MaxStrViewCols {
		// Short lists without NULL stay on inline StrView16Cmp OR chain.
		hasNull := false
		for i := range ex.List {
			if ex.List[i].Kind == sqlast.OperandNull {
				hasNull = true
				break
			}
		}
		if !hasNull {
			return -1, false
		}
	}
	hasNullLit := false
	strs := make([][]byte, 0, len(ex.List))
	for i := range ex.List {
		switch ex.List[i].Kind {
		case sqlast.OperandNull:
			hasNullLit = true
		case sqlast.OperandString:
			strs = append(strs, []byte(ex.List[i].Text))
		default:
			return -1, false
		}
	}
	// Bail on NULL inside NOT IN list (SQL 3VL: x NOT IN (..., NULL) is never TRUE).
	if hasNullLit && ex.Negated {
		return -1, false
	}
	if len(strs) == 0 || len(strs) > maxStrProbeLits || len(ext.strProbes) >= exprjit.MaxStrProbeTables {
		return -1, false
	}
	if len(b.nodes) >= exprjit.MaxOps-4 {
		return -1, false
	}
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	slot := uint8(len(ext.strProbes))
	ext.strProbes = append(ext.strProbes, durableStrProbeSet{
		slot:   slot,
		argIdx: -1,
		tbl:    exprjit.BuildStrProbeTable(strs),
	})
	ext.usesStrView = true
	node, ok := b.push(exprjit.StrViewHashProbe(colSlot, int(slot)))
	if !ok {
		return -1, false
	}
	if hasNullLit {
		c1, ok1 := b.push(exprjit.ConstI64(1))
		if !ok1 {
			return -1, false
		}
		nullI64, okN := b.push(exprjit.Binary(exprjit.OpNullIf, c1, c1))
		if !okN {
			return -1, false
		}
		nullBool, okB := b.push(exprjit.Binary(exprjit.OpEq, nullI64, c1))
		if !okB {
			return -1, false
		}
		node, ok = b.push(exprjit.Binary(exprjit.OpOr, node, nullBool))
		if !ok {
			return -1, false
		}
	}
	return b.negateIf(node, true, ex.Negated)
}

func lowerStrArrayQuantParam(b *durableWhereBuilder, ext *durableScanWhereExt, ex *sqlast.Expr) (int32, bool) {
	if ext == nil || len(ext.strProbes) >= exprjit.MaxStrProbeTables {
		return -1, false
	}
	if ex.ScalarLeft != nil || ex.Path == nil || ex.ScalarRight == nil ||
		ex.ScalarRight.Kind != sqlast.ScalarLiteral || ex.ScalarRight.Value.Kind != sqlast.OperandParam {
		return -1, false
	}
	if _, _, isTyped := b.typedColPhys(ex.Path); isTyped {
		return -1, false
	}
	phys, isBytes := b.bytesColPhys(ex.Path)
	if !isBytes {
		return -1, false
	}
	negated := false
	switch {
	case ex.Op == sqlast.OpEq && !ex.Insensitive:
	case ex.Op == sqlast.OpNe && ex.Insensitive:
		negated = true
	default:
		return -1, false
	}
	argIdx, ok := resolveDirectParamIdx(b.s, ex.ScalarRight.Value.Ordinal)
	if !ok {
		return -1, false
	}
	if len(b.nodes) >= exprjit.MaxOps-4 {
		return -1, false
	}
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	slot := uint8(len(ext.strProbes))
	ext.strProbes = append(ext.strProbes, durableStrProbeSet{
		slot:   slot,
		argIdx: argIdx,
	})
	ext.usesStrView = true
	node, ok := b.push(exprjit.StrViewHashProbe(colSlot, int(slot)))
	return b.negateIf(node, ok, negated)
}

func (sc *directColumnarScan) evalWhereExt(args []any) ([]uint32, bool) {
	cc := &sc.cache
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	if sc.usesFloatWhere && !floatColsClean(cc, sc.whereFloatCols) {
		return nil, false
	}
	if sc.whereMaxPrec {
		for _, pos := range sc.whereCols {
			if pos < 0 {
				continue
			}
			col := &cc.cols[pos]
			if col.typ == columnbatch.TypeInt64 && col.hasMinMax {
				if absU64(col.loI64) > 1<<53 || absU64(col.hiI64) > 1<<53 {
					return nil, false
				}
			}
		}
	}
	if !bindDurableParams(sc.whereParams, args, in) || !bindDurableDecimals(sc.whereDecs, cc, args, in) ||
		!bindDurableTemporalParams(sc.whereTemporalBinds, args, in) ||
		!bindDurableUUIDParams(sc.whereUUIDBinds, args, in) ||
		!bindDurableNowParams(sc.whereNowBinds, sc.curNowMicros, in) ||
		!bindDurableStrViewsWithJSONB(cc, sc.whereStrCols, sc.whereStrTgts, sc.whereBounds, args, in, &sc.strTargetBuf) {
		return nil, false
	}
	if len(sc.whereBounds) > 0 {
		if cap(sc.boundBuf) < len(sc.whereBounds) {
			sc.boundBuf = make([]durableBoundInterval, len(sc.whereBounds))
		}
		if !evalBoundNodes(sc.whereBounds, cc, in, sc.boundBuf[:len(sc.whereBounds)]) {
			return nil, false
		}
	}
	in.RowCount = cc.rows
	if !bindDurableColsSkippingArrays(cc, sc.whereCols, sc.whereColKinds, sc.whereMaxTruncUnit, sc.whereBounds, args, in) ||
		!bindDurableInSets(sc.whereProbeSets, sc.whereBitsets, cc, args, in) ||
		!bindDurableArrayWhere(sc.table, sc.whereArrays, cc, args, in, &sc.arrayNeedsReplan) ||
		!bindDurableStrProbes(sc.whereStrProbes, args, in) {
		return nil, false
	}
	if cap(sc.selBuf) < cc.rows {
		sc.selBuf = make([]uint32, cc.rows)
	}
	in.OutIndices = sc.selBuf[:cc.rows]
	var res exprjit.EvalResult
	if err := sc.whereProg.Eval(in, &res); err != nil {
		return nil, false
	}
	return sc.selBuf[:res.Count], true
}

func bindDurableColsSkippingArrays(cc *directColumnarCache, exprCols []int, colKinds []durableColKind, maxTruncUnit int64, bounds []durableBoundNode, args []any, in *exprjit.EvalInput) bool {
	for i, pos := range exprCols {
		if pos < 0 {
			continue
		}
		col := &cc.cols[pos]
		ck := dColDefault
		if i < len(colKinds) {
			ck = colKinds[i]
		}
		switch ck {
		case dColJSONB:
			if _, okJ := bindJSONBExprInputCol(cc, pos, i, bounds, args, in); !okJ {
				return false
			}
			continue
		case dColTemporal:
			if !col.ensureTemporal(cc.arena, cc.rows) {
				return false
			}
			if maxTruncUnit > 0 && col.tsKind != typedDate && col.hasMinMaxTS && col.loTS < math.MinInt64+maxTruncUnit {
				return false
			}
			in.Cols[i] = col.tsMicros[:cc.rows]
		case dColUUIDHi:
			if !col.ensureUUID(cc.arena, cc.rows) {
				return false
			}
			in.Cols[i] = col.uuidHi[:cc.rows]
		case dColUUIDLo:
			if !col.ensureUUID(cc.arena, cc.rows) {
				return false
			}
			in.Cols[i] = col.uuidLo[:cc.rows]
		default:
			switch col.typ {
			case columnbatch.TypeFloat64:
				in.F64Cols[i] = col.floats[:cc.rows]
			case columnbatch.TypeBool:
				if !col.ensureBoolInts(cc.rows) {
					return false
				}
				in.Cols[i] = col.boolInts[:cc.rows]
			case columnbatch.TypeBytes:
				codes, _, dok := col.ensureGroupDict(cc.arena, cc.rows)
				if !dok {
					return false
				}
				in.Cols[i] = codes
			default:
				in.Cols[i] = col.ints[:cc.rows]
			}
		}
		if col.hasNulls {
			in.ColNulls[i] = col.nulls
		} else {
			in.ColNoNullMask |= uint32(1) << uint(i)
		}
	}
	return true
}

func resolveArrayQueryCodes(ab *durableArrayBind, sidecar *arrayColSidecar, args []any) (codes []uint32, hasAbsent, hasNullElem, ok bool) {
	ab.tmpCodes = ab.tmpCodes[:0]
	if sidecar.elemKind == arrElemEmpty {
		if ab.op == arrPredAnyEq || ab.op == arrPredAllNe {
			if ab.argIdx >= 0 && (ab.argIdx >= len(args) || args[ab.argIdx] == nil) {
				return nil, false, false, false
			}
			return ab.tmpCodes, true, false, true
		}
		var raw any
		if ab.argIdx >= 0 {
			if ab.argIdx >= len(args) || args[ab.argIdx] == nil {
				return nil, false, false, false
			}
			raw = args[ab.argIdx]
		} else {
			raw = ab.litRaw
		}
		if !coerceArrayTextArg(raw, &ab.tmpStr, &hasNullElem) {
			return nil, false, false, false
		}
		return ab.tmpCodes, len(ab.tmpStr) > 0, hasNullElem, true
	}
	if ab.op == arrPredAnyEq || ab.op == arrPredAllNe {
		var raw any
		if ab.argIdx >= 0 {
			if ab.argIdx >= len(args) {
				return nil, false, false, false
			}
			raw = args[ab.argIdx]
			if raw == nil {
				return nil, false, false, false
			}
		}
		switch sidecar.elemKind {
		case arrElemText:
			var s string
			if ab.argIdx >= 0 {
				if sArg, isStr := raw.(string); isStr {
					s = sArg
				} else {
					var buf [128]byte
					b, okS := coerceDurableStringArg(raw, buf[:0])
					if !okS {
						return nil, false, false, false
					}
					s = string(b)
				}
			} else {
				if ab.litIsInt {
					return nil, false, false, false
				}
				s = ab.litRaw
			}
			if c, hit := sidecar.lookupCodeStr(s); hit {
				ab.tmpCodes = append(ab.tmpCodes, c)
			} else {
				hasAbsent = true
			}
		case arrElemInt:
			var v int64
			if ab.argIdx >= 0 {
				var okI bool
				v, okI = coerceDurableIntArg(raw)
				if !okI {
					return nil, false, false, false
				}
			} else if ab.litIsInt {
				v = ab.litInt
			} else {
				var err error
				v, err = strconv.ParseInt(ab.litRaw, 10, 64)
				if err != nil {
					return nil, false, false, false
				}
			}
			if c, hit := sidecar.lookupCodeInt(v); hit {
				ab.tmpCodes = append(ab.tmpCodes, c)
			} else {
				hasAbsent = true
			}
		case arrElemUUID:
			var hi, lo int64
			var okU bool
			if ab.argIdx >= 0 {
				hi, lo, okU = coerceDurableUUIDArg(raw)
			} else {
				if ab.litIsInt {
					return nil, false, false, false
				}
				hi, lo, okU = parseUUIDAnyBiased(ab.litRaw)
			}
			if !okU {
				return nil, false, false, false
			}
			if c, hit := sidecar.lookupCodeUUID(hi, lo); hit {
				ab.tmpCodes = append(ab.tmpCodes, c)
			} else {
				hasAbsent = true
			}
		default:
			return nil, false, false, false
		}
		return ab.tmpCodes, hasAbsent, false, true
	}

	var raw any
	if ab.argIdx >= 0 {
		if ab.argIdx >= len(args) {
			return nil, false, false, false
		}
		raw = args[ab.argIdx]
		if raw == nil {
			return nil, false, false, false
		}
	} else {
		raw = ab.litRaw
	}
	switch sidecar.elemKind {
	case arrElemText:
		if !coerceArrayTextArg(raw, &ab.tmpStr, &hasNullElem) {
			return nil, false, false, false
		}
		for _, s := range ab.tmpStr {
			if c, hit := sidecar.lookupCodeStr(s); hit {
				ab.tmpCodes = append(ab.tmpCodes, c)
			} else {
				hasAbsent = true
			}
		}
	case arrElemInt:
		if !coerceArrayIntArg(raw, &ab.tmpInt, &hasNullElem) {
			return nil, false, false, false
		}
		for _, v := range ab.tmpInt {
			if c, hit := sidecar.lookupCodeInt(v); hit {
				ab.tmpCodes = append(ab.tmpCodes, c)
			} else {
				hasAbsent = true
			}
		}
	case arrElemUUID:
		if !coerceArrayUUIDArg(raw, &ab.tmpUUID, &ab.tmpStr, &hasNullElem) {
			return nil, false, false, false
		}
		for _, u := range ab.tmpUUID {
			if c, hit := sidecar.lookupCodeUUID(u.hi, u.lo); hit {
				ab.tmpCodes = append(ab.tmpCodes, c)
			} else {
				hasAbsent = true
			}
		}
	default:
		return nil, false, false, false
	}
	return ab.tmpCodes, hasAbsent, hasNullElem, true
}

func bindDurableArrayWhere(table *durable.Table, arrays []durableArrayBind, cc *directColumnarCache, args []any, in *exprjit.EvalInput, needsReplan *bool) bool {
	if len(arrays) == 0 {
		return true
	}
	for i := range arrays {
		ab := &arrays[i]
		sidecar := ab.sidecar
		if sidecar == nil || sidecar.gen != cc.gen || sidecar.rows != cc.rows {
			sidecar = buildArraySidecar(table, ab.colPhys, ab.elemKind, cc.gen, cc.rows)
			if sidecar == nil {
				return false
			}
			ab.sidecar = sidecar
		}
		if sidecar.maskMode != ab.maskMode ||
			((ab.op == arrPredAnyEq || ab.op == arrPredAllNe) && sidecar.hasNullElem != nil && !ab.hasNullSlot) {
			if needsReplan != nil {
				*needsReplan = true
			}
			return false
		}
		codes, hasAbsent, hasNullElem, ok := resolveArrayQueryCodes(ab, sidecar, args)
		if !ok {
			return false
		}
		// JSON containment/overlap with null elements in the RHS needle delegates to QueryScan.
		if hasNullElem && (ab.op == arrPredContains || ab.op == arrPredOverlap) {
			return false
		}
		if sidecar.maskMode {
			var qMask uint64
			for _, c := range codes {
				qMask |= uint64(1) << c
			}
			in.Cols[ab.exprSlot] = sidecar.masks
			if sidecar.rowNulls != nil {
				in.ColNulls[ab.exprSlot] = sidecar.rowNulls
			} else {
				in.ColNoNullMask |= uint32(1) << ab.exprSlot
			}
			if ab.op == arrPredContains {
				if hasNullElem || hasAbsent {
					in.ParamsI64[ab.paramSlot] = 0
					in.ParamsI64[ab.expectSlot] = 1
				} else {
					in.ParamsI64[ab.paramSlot] = int64(qMask)
					in.ParamsI64[ab.expectSlot] = int64(qMask)
				}
			} else {
				in.ParamsI64[ab.paramSlot] = int64(qMask)
			}
		} else {
			in.Cols[ab.exprSlot] = getSharedArrayRowIdx(cc.rows)
			if sidecar.rowNulls != nil {
				in.ColNulls[ab.exprSlot] = sidecar.rowNulls
			} else {
				in.ColNoNullMask |= uint32(1) << ab.exprSlot
			}
			words := sidecar.words
			if cap(ab.bitsBuf) < words {
				ab.bitsBuf = make([]uint64, words)
			}
			bits := ab.bitsBuf[:words]
			if ab.op == arrPredContains {
				if hasNullElem || hasAbsent {
					clear(bits)
				} else if len(codes) == 0 {
					copy(bits, getSharedArrayAllOnes(words))
				} else {
					copy(bits, sidecar.bitmaps[codes[0]])
					for _, c := range codes[1:] {
						bm := sidecar.bitmaps[c]
						for w := range words {
							bits[w] &= bm[w]
						}
					}
				}
			} else {
				clear(bits)
				for _, c := range codes {
					bm := sidecar.bitmaps[c]
					for w := range words {
						bits[w] |= bm[w]
					}
				}
			}
			in.Bitsets[ab.bitsetSlot] = bits
			in.BitsetSlotsBits[ab.bitsetSlot] = uint64(cc.rows)
		}
		if ab.hasNullSlot {
			in.Cols[ab.nullElemSlot] = getSharedArrayZeroI64(cc.rows)
			if sidecar.hasNullElem != nil {
				in.ColNulls[ab.nullElemSlot] = sidecar.hasNullElem
			} else {
				in.ColNoNullMask |= uint32(1) << ab.nullElemSlot
			}
		}
	}
	return true
}

func (ps *durableStrProbeSet) matchesCached(strs []string) bool {
	if len(strs) != len(ps.cacheOffs)-1 {
		return false
	}
	for i, s := range strs {
		lo, hi := ps.cacheOffs[i], ps.cacheOffs[i+1]
		if int(hi-lo) != len(s) {
			return false
		}
		if len(s) > 0 && string(ps.cacheArena[lo:hi]) != s {
			return false
		}
	}
	return true
}

func (ps *durableStrProbeSet) rebuildFromStrings(strs []string) {
	total := 0
	for _, s := range strs {
		total += len(s)
	}
	if cap(ps.cacheArena) < total {
		ps.cacheArena = make([]byte, 0, total)
	}
	arena := ps.cacheArena[:0]
	if cap(ps.cacheOffs) < len(strs)+1 {
		ps.cacheOffs = make([]uint32, 0, len(strs)+1)
	}
	offs := ps.cacheOffs[:0]
	offs = append(offs, 0)
	for _, s := range strs {
		arena = append(arena, s...)
		offs = append(offs, uint32(len(arena)))
	}
	ps.cacheArena = arena
	ps.cacheOffs = offs
	if cap(ps.tmpSlices) < len(strs) {
		ps.tmpSlices = make([][]byte, len(strs))
	}
	slicesBuf := ps.tmpSlices[:len(strs)]
	for i := range strs {
		slicesBuf[i] = arena[offs[i]:offs[i+1]]
	}
	ps.tbl = exprjit.BuildStrProbeTable(slicesBuf)
}

func bindDurableStrProbes(sets []durableStrProbeSet, args []any, in *exprjit.EvalInput) bool {
	for i := range sets {
		ps := &sets[i]
		if ps.argIdx >= 0 {
			if ps.argIdx >= len(args) || args[ps.argIdx] == nil {
				return false
			}
			var hasNull bool
			if !coerceArrayTextArg(args[ps.argIdx], &ps.tmpStrs, &hasNull) {
				return false
			}
			// Empty array and dynamic NULL elements fall back to QueryScan for exact PG 3VL.
			if len(ps.tmpStrs) == 0 || hasNull || len(ps.tmpStrs) > maxStrProbeLits {
				return false
			}
			if !ps.matchesCached(ps.tmpStrs) {
				ps.rebuildFromStrings(ps.tmpStrs)
			}
		}
		in.StrProbeTables[ps.slot] = ps.tbl
	}
	return true
}

func remapWhereArrayCols(whereExprPhys, scanCols []int) []int {
	out := make([]int, len(whereExprPhys))
	for i, p := range whereExprPhys {
		if p < 0 {
			out[i] = -1
		} else {
			out[i] = slices.Index(scanCols, p)
		}
	}
	return out
}
