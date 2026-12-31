package driver

import (
	"context"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibemem/memlife"
	"github.com/thesyncim/vibetin/pgfts"
)

const (
	simpleMultiInsertCaps = TableCapHasSchema |
		TableCapNotColumnar |
		TableCapNotMatView |
		TableCapNoTriggers |
		TableCapNoChecks |
		TableCapNoFK |
		TableCapNoIdentity

	simpleMultiInsertMaxPKCols  = 8
	maxRetainedMultiInsertArena = 1 << 20
	maxRetainedMultiInsertRows  = 1024
)

type simpleMultiColKind uint8

const (
	smColUntyped simpleMultiColKind = iota
	smColInt
	smColFloat
	smColBool
	smColText
	smColJSON
	smColTSVector
	smColTimestampTZ
	smColTimestamp
	smColDate
	smColUUID
)

type simpleMultiPKValKind uint8

const (
	smPKNone simpleMultiPKValKind = iota
	smPKNumber
	smPKString
	smPKBool
)

type simpleMultiPKPart struct {
	docOff  int // byte offset in docArena for raw JSON number or unescaped string
	docLen  int
	rawOff  int
	rawLen  int
	kind    simpleMultiPKValKind
	fromStr bool // when true, bytes live in strArena/src slice stored via rawOff/rawLen
	boolVal bool
}

type simpleMultiInsertRowSpan struct {
	docOff int
	docLen int
	keyOff int
	keyLen int
}

type simpleMultiInsertScratch struct {
	// Per-column compiled metadata for the current statement.
	cols         [simpleInsertMaxCols]string
	colName      [simpleInsertMaxCols]string
	colHeader    [simpleInsertMaxCols]string // prebuilt `"col":` header fragment
	colKind      [simpleInsertMaxCols]simpleMultiColKind
	colBits      [simpleInsertMaxCols]int
	colTextLimit [simpleInsertMaxCols]int
	colReq       [simpleInsertMaxCols]bool
	colPKSlot    [simpleInsertMaxCols]int // -1 if not a PK column, else 0..pkCount-1
	pkCount      int

	hasGen     bool
	genColName string
	genColPath string
	genSrcPos  int
	genCfg     pgfts.Config

	// Reusable per-batch buffers (zero per-row allocations warm).
	docArena  []byte
	keyArena  []byte
	pkRawBuf  []byte // raw unescaped PK string bytes for the current row
	strBuf    []byte // unescape scratch for SQL '' strings & ::jsonb casts
	canonBuf  []byte // canonicalization scratch for temporal/UUID literals
	genSrcBuf []byte // preserves escaped generated-column source text across later columns
	tsv       pgfts.TSVector
	tsvFmtBuf []byte
	tsvSlice  []pgfts.TSVector // populated only when a pgfts index matches a tsvector column
	headerBuf []byte

	rows     []simpleMultiInsertRowSpan
	seeds    []seedDocument
	keyPtrs  [][]byte
	foundBuf []bool
	seen     *bytemap.Set
	entries  []durable.TypedInsertEntry
	pubBuf   []bool
	rowIdxs  []int
}

func (sc *simpleMultiInsertScratch) resetForPool() bool {
	clear(sc.cols[:])
	clear(sc.colName[:])
	clear(sc.colHeader[:])
	sc.hasGen = false
	sc.genColName = ""
	sc.genColPath = ""
	sc.genSrcPos = -1
	sc.pkCount = 0
	if cap(sc.tsvSlice) > maxRetainedMultiInsertRows || !resetInsertVectors(sc.tsvSlice) || cap(sc.tsv.Arena) > 64<<10 || cap(sc.tsv.Entries) > 4096 || cap(sc.tsv.Positions) > 16384 {
		return false
	}
	sc.tsv.Reset()
	if sc.seen != nil {
		if cap(sc.keyArena) > maxRetainedMultiInsertArena || cap(sc.rows) > maxRetainedMultiInsertRows {
			sc.seen = nil
		} else {
			sc.seen.Reset()
		}
	}
	sc.docArena = memlife.ReuseBytes(sc.docArena, maxRetainedMultiInsertArena)
	sc.keyArena = memlife.ReuseBytes(sc.keyArena, maxRetainedMultiInsertArena)
	sc.pkRawBuf = memlife.ReuseBytes(sc.pkRawBuf, 64<<10)
	sc.strBuf = memlife.ReuseBytes(sc.strBuf, 64<<10)
	sc.canonBuf = memlife.ReuseBytes(sc.canonBuf, 64<<10)
	sc.genSrcBuf = memlife.ReuseBytes(sc.genSrcBuf, 64<<10)
	sc.tsvFmtBuf = memlife.ReuseBytes(sc.tsvFmtBuf, 64<<10)
	sc.headerBuf = memlife.ReuseBytes(sc.headerBuf, 64<<10)
	sc.rows = memlife.ReuseCap(sc.rows, maxRetainedMultiInsertRows)
	sc.seeds = memlife.ResetSlice(sc.seeds, maxRetainedMultiInsertRows)
	sc.keyPtrs = memlife.ResetSlice(sc.keyPtrs, maxRetainedMultiInsertRows)
	sc.foundBuf = memlife.ReuseCap(sc.foundBuf, maxRetainedMultiInsertRows)
	sc.entries = memlife.ResetSlice(sc.entries, maxRetainedMultiInsertRows)
	sc.pubBuf = memlife.ReuseCap(sc.pubBuf, maxRetainedMultiInsertRows)
	sc.rowIdxs = memlife.ReuseCap(sc.rowIdxs, maxRetainedMultiInsertRows)
	return true
}

var simpleMultiInsertPool = memlife.NewPool[simpleMultiInsertScratch](func() *simpleMultiInsertScratch {
	return &simpleMultiInsertScratch{
		docArena:  make([]byte, 0, 8192),
		keyArena:  make([]byte, 0, 1024),
		tsvFmtBuf: make([]byte, 0, 512),
		headerBuf: make([]byte, 0, 512),
	}
}, (*simpleMultiInsertScratch).resetForPool)

// TryExecSimpleMultiInsert executes a literal multi-row (or single-row)
// autocommit INSERT statement directly from raw SQL bytes without AST
// construction, []any boxing, or per-row string allocations.
//
// Supported value grammar:
//   - int64, float64/decimal, bool (TRUE/FALSE), NULL
//   - single-quoted SQL strings with ” doubled-quote escaping
//   - '...'::jsonb and '...'::json literal casts
//   - inline to_tsvector('simple'|'english', '...') and 1-arg to_tsvector('...')
//
// Any statement outside this contract (expressions, params, escapes with \,
// ON CONFLICT, RETURNING, defaults, triggers, checks, FKs, duplicate keys, or
// active transactions) returns handled=false with zero side effects so callers
// fall through cleanly to the full SQL engine.
func (s *Session) TryExecSimpleMultiInsert(ctx context.Context, src string) (int64, bool, error) {
	if s == nil || s.live() != nil || s.state != SessionIdle || s.current != nil || s.conn == nil {
		return 0, false, nil
	}
	res, handled, err := s.conn.tryExecSimpleMultiInsert(ctx, src)
	if !handled {
		return 0, false, nil
	}
	if err != nil {
		return 0, true, err
	}
	rows, _ := res.RowsAffected()
	return rows, true, nil
}

// parseSimpleMultiInsertHeader parses:
//
//	INSERT INTO <table> (<col1>, <col2>, ...) VALUES
//
// returning the table name, column count, byte offset of the first row tuple
// '(', and ok. Zero heap allocations.
func parseSimpleMultiInsertHeader(src string, cols *[simpleInsertMaxCols]string) (tableName string, nCols int, pos int, ok bool) {
	i := skipASCIIWhitespace(src, 0)
	if i, ok = matchASCIIKeyword(src, i, "insert"); !ok {
		return "", 0, 0, false
	}
	i = skipASCIIWhitespace(src, i)
	if i, ok = matchASCIIKeyword(src, i, "into"); !ok {
		return "", 0, 0, false
	}
	i = skipASCIIWhitespace(src, i)
	tableName, i, ok = scanSimpleIdent(src, i)
	if !ok {
		return "", 0, 0, false
	}
	i = skipASCIIWhitespace(src, i)
	if i >= len(src) || src[i] != '(' {
		return "", 0, 0, false
	}
	i++
	for {
		i = skipASCIIWhitespace(src, i)
		col, next, cok := scanSimpleIdent(src, i)
		if !cok || nCols >= simpleInsertMaxCols {
			return "", 0, 0, false
		}
		for prev := range nCols {
			if eqFoldASCII(cols[prev], col) {
				return "", 0, 0, false
			}
		}
		cols[nCols] = col
		nCols++
		i = skipASCIIWhitespace(src, next)
		if i >= len(src) {
			return "", 0, 0, false
		}
		if src[i] == ',' {
			i++
			continue
		}
		if src[i] == ')' {
			i++
			break
		}
		return "", 0, 0, false
	}
	i = skipASCIIWhitespace(src, i)
	if i, ok = matchASCIIKeyword(src, i, "values"); !ok {
		return "", 0, 0, false
	}
	i = skipASCIIWhitespace(src, i)
	if i >= len(src) || src[i] != '(' {
		return "", 0, 0, false
	}
	return tableName, nCols, i, true
}

func classifySimpleMultiCol(f *schemaFieldMeta) (kind simpleMultiColKind, bits int, textLimit int, ok bool) {
	textLimit = math.MaxInt
	if f == nil || f.ExactNumeric {
		return smColUntyped, 0, textLimit, false
	}
	trimmed := strings.TrimSpace(f.SQLType)
	if trimmed == "" {
		switch store.SchemaType(f.Types) &^ store.SchemaNull {
		case store.SchemaInteger:
			return smColInt, 64, textLimit, true
		case store.SchemaNumber, store.SchemaInteger | store.SchemaNumber:
			return smColFloat, 0, textLimit, true
		case store.SchemaBool:
			return smColBool, 0, textLimit, true
		case store.SchemaString:
			return smColText, 0, textLimit, true
		case 0:
			return smColUntyped, 0, textLimit, true
		default:
			return smColUntyped, 0, textLimit, false
		}
	}
	if b := fastIntBits(trimmed); b != 0 {
		return smColInt, b, textLimit, true
	}
	if eqFoldASCII(trimmed, "text") || eqFoldASCII(trimmed, "varchar") {
		return smColText, 0, textLimit, true
	}
	if eqFoldASCII(trimmed, "bool") || eqFoldASCII(trimmed, "boolean") {
		return smColBool, 0, textLimit, true
	}
	if eqFoldASCII(trimmed, "json") || eqFoldASCII(trimmed, "jsonb") {
		return smColJSON, 0, textLimit, true
	}
	if eqFoldASCII(trimmed, "tsvector") {
		return smColTSVector, 0, textLimit, true
	}
	if eqFoldASCII(trimmed, "float") || eqFoldASCII(trimmed, "float8") || eqFoldASCII(trimmed, "double precision") {
		return smColFloat, 0, textLimit, true
	}
	tk, limit := classifyTypedSQLType(trimmed)
	switch tk {
	case typedInt2:
		return smColInt, 16, textLimit, true
	case typedInt4:
		return smColInt, 32, textLimit, true
	case typedInt8:
		return smColInt, 64, textLimit, true
	case typedVarchar:
		return smColText, 0, limit, true
	case typedFloat8:
		return smColFloat, 0, textLimit, true
	case typedBool:
		return smColBool, 0, textLimit, true
	case typedText:
		return smColText, 0, textLimit, true
	case typedTimestampTZ:
		return smColTimestampTZ, 0, textLimit, true
	case typedTimestamp:
		return smColTimestamp, 0, textLimit, true
	case typedDate:
		return smColDate, 0, textLimit, true
	case typedUUID:
		return smColUUID, 0, textLimit, true
	}
	return smColUntyped, 0, textLimit, false
}

func (sc *simpleMultiInsertScratch) compileColumns(
	meta *tableMeta,
	nCols int,
) (ok bool) {
	if meta == nil || meta.Schema == nil || !meta.tableCaps().Has(simpleMultiInsertCaps) {
		return false
	}
	if meta.Partitioning != nil {
		return false
	}
	// Only exact scalar secondary indexes (maintained atomically by durable.Table)
	// are allowed without invoking sidecar pre-checks.
	for i := range meta.Indexes {
		if meta.Indexes[i].Method != "" {
			return false
		}
	}
	fields := meta.Schema.Fields
	if len(fields) == 0 || len(fields) > simpleInsertMaxCols {
		return false
	}

	var pkSingle [1]string
	var pkPaths []string
	if len(meta.PrimaryKeys) > 1 {
		pkPaths = meta.PrimaryKeys
	} else if meta.PrimaryKey != "" {
		pkSingle[0] = meta.PrimaryKey
		pkPaths = pkSingle[:]
	} else {
		return false
	}
	if len(pkPaths) > simpleMultiInsertMaxPKCols {
		return false
	}
	sc.pkCount = len(pkPaths)

	for i := range nCols {
		sc.colPKSlot[i] = -1
	}

	var matched [simpleInsertMaxCols]bool
	var genSrcCol string
	sc.headerBuf = sc.headerBuf[:0]
	var hdrStart [simpleInsertMaxCols]int
	var hdrEnd [simpleInsertMaxCols]int

	for fi := range fields {
		f := &fields[fi]
		if len(f.Path) < 2 || f.Path[0] != '/' {
			return false
		}
		colName := f.Path[1:]
		if strings.IndexByte(colName, '/') >= 0 || strings.IndexByte(colName, '"') >= 0 {
			return false
		}
		if f.GeneratedExpr != "" {
			if sc.hasGen || !eqFoldASCII(f.SQLType, "tsvector") {
				return false
			}
			cfg, srcCol, gok := parseSimpleToTSVectorGenExpr(f.GeneratedExpr)
			if !gok {
				return false
			}
			sc.hasGen = true
			sc.genColName = colName
			sc.genColPath = f.Path
			sc.genCfg = cfg
			genSrcCol = srcCol
			continue
		}
		si := -1
		for c := range nCols {
			if sc.cols[c] == colName || eqFoldASCII(sc.cols[c], colName) {
				si = c
				break
			}
		}
		// Require every non-generated schema column to be explicitly supplied so
		// DEFAULT values and omitted-column semantics never diverge.
		if si < 0 || matched[si] {
			return false
		}
		matched[si] = true
		kind, bits, limit, ok := classifySimpleMultiCol(f)
		if !ok {
			return false
		}
		sc.colName[si] = colName
		sc.colKind[si] = kind
		sc.colBits[si] = bits
		sc.colTextLimit[si] = limit
		sc.colReq[si] = f.Required

		hs := len(sc.headerBuf)
		if si > 0 {
			sc.headerBuf = append(sc.headerBuf, ',')
		}
		sc.headerBuf = append(sc.headerBuf, '"')
		sc.headerBuf = append(sc.headerBuf, colName...)
		sc.headerBuf = append(sc.headerBuf, '"', ':')
		hdrStart[si] = hs
		hdrEnd[si] = len(sc.headerBuf)

		for pkIdx, pkPath := range pkPaths {
			if pkPath == f.Path {
				sc.colPKSlot[si] = pkIdx
				break
			}
		}
	}

	for si := range nCols {
		if !matched[si] {
			return false
		}
		sc.colHeader[si] = byteview.String(sc.headerBuf[hdrStart[si]:hdrEnd[si]])
	}
	// Verify every PK column is present.
	var pkFound [simpleMultiInsertMaxPKCols]bool
	for si := range nCols {
		if slot := sc.colPKSlot[si]; slot >= 0 {
			pkFound[slot] = true
		}
	}
	for pkIdx := range sc.pkCount {
		if !pkFound[pkIdx] {
			return false
		}
	}
	if sc.hasGen {
		sc.genSrcPos = -1
		for si := range nCols {
			if sc.colName[si] == genSrcCol || eqFoldASCII(sc.colName[si], genSrcCol) {
				if sc.colKind[si] != smColText && sc.colKind[si] != smColUntyped {
					return false
				}
				sc.genSrcPos = si
				break
			}
		}
		if sc.genSrcPos < 0 {
			return false
		}
	}
	return true
}

// scanSQLSingleQuoted parses a single-quoted SQL string starting at src[i] == '\”.
// Returns:
//   - raw: borrowed slice of src[i+1:close] when escaped==false, or unescaped sc.strBuf when escaped==true
//   - next: index immediately after the closing single quote
//   - plainASCII: true when raw requires zero JSON escaping
//   - ok: false on unterminated literal, backslash, or NUL byte
func scanSQLSingleQuoted(src string, i int, strBuf *[]byte) (raw []byte, next int, plainASCII bool, ok bool) {
	if i >= len(src) || src[i] != '\'' {
		return nil, i, false, false
	}
	i++
	start := i
	plain := true
	escaped := false
	for i < len(src) {
		b := src[i]
		if b == '\\' || b == 0 {
			return nil, i, false, false
		}
		if b == '\'' {
			if i+1 < len(src) && src[i+1] == '\'' {
				if !escaped {
					*strBuf = append((*strBuf)[:0], src[start:i]...)
					escaped = true
				}
				*strBuf = append(*strBuf, '\'')
				i += 2
				continue
			}
			// Closing quote.
			if !escaped {
				return byteview.Bytes(src[start:i]), i + 1, plain, true
			}
			return *strBuf, i + 1, plain, true
		}
		if b < 0x20 || b == '"' || b >= 0x80 {
			plain = false
		}
		if escaped {
			*strBuf = append(*strBuf, b)
		}
		i++
	}
	return nil, i, false, false
}

// matchOptionalJSONCast checks for `::jsonb` or `::json` immediately after a string literal.
func matchOptionalJSONCast(src string, i int) (next int, isJSONCast bool) {
	j := skipASCIIWhitespace(src, i)
	if j+1 >= len(src) || src[j] != ':' || src[j+1] != ':' {
		return i, false
	}
	j = skipASCIIWhitespace(src, j+2)
	if end, ok := matchASCIIKeyword(src, j, "jsonb"); ok {
		return end, true
	}
	if end, ok := matchASCIIKeyword(src, j, "json"); ok {
		return end, true
	}
	return i, false
}

func isASCIIWS(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

func trimASCIIBytes(b []byte) []byte {
	for len(b) > 0 && isASCIIWS(b[0]) {
		b = b[1:]
	}
	for len(b) > 0 && isASCIIWS(b[len(b)-1]) {
		b = b[:len(b)-1]
	}
	return b
}

// scanSimpleSQLNumber scans a strict RFC 8259 numeric literal from src[i:].
func scanSimpleSQLNumber(src string, i int) (tok string, isFloat bool, next int, ok bool) {
	start := i
	if i < len(src) && src[i] == '-' {
		i++
	}
	if i >= len(src) || src[i] < '0' || src[i] > '9' {
		return "", false, start, false
	}
	// Reject leading zeroes like 00 or 01 (keep strict JSON number equivalence).
	if src[i] == '0' && i+1 < len(src) && src[i+1] >= '0' && src[i+1] <= '9' {
		return "", false, start, false
	}
	for i < len(src) && src[i] >= '0' && src[i] <= '9' {
		i++
	}
	if i < len(src) && src[i] == '.' {
		isFloat = true
		i++
		if i >= len(src) || src[i] < '0' || src[i] > '9' {
			return "", false, start, false
		}
		for i < len(src) && src[i] >= '0' && src[i] <= '9' {
			i++
		}
	}
	if i < len(src) && (src[i] == 'e' || src[i] == 'E') {
		isFloat = true
		i++
		if i < len(src) && (src[i] == '+' || src[i] == '-') {
			i++
		}
		if i >= len(src) || src[i] < '0' || src[i] > '9' {
			return "", false, start, false
		}
		for i < len(src) && src[i] >= '0' && src[i] <= '9' {
			i++
		}
	}
	if i < len(src) && isSimpleIdentPart(src[i]) {
		return "", false, start, false
	}
	return src[start:i], isFloat, i, true
}

func appendPlainOrEscapedJSONString(dst, raw []byte, plainASCII bool) ([]byte, bool) {
	if plainASCII {
		dst = append(dst, '"')
		dst = append(dst, raw...)
		dst = append(dst, '"')
		return dst, true
	}
	if !utf8.Valid(raw) {
		return dst, false
	}
	return appendJSONStringBytes(dst, raw), true
}
