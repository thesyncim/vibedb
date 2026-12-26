package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"math"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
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
)

type simpleMultiPKValKind uint8

const (
	smPKNone simpleMultiPKValKind = iota
	smPKNumber
	smPKString
	smPKBool
)

type simpleMultiPKPart struct {
	kind    simpleMultiPKValKind
	docOff  int // byte offset in docArena for raw JSON number or unescaped string
	docLen  int
	fromStr bool // when true, bytes live in strArena/src slice stored via rawOff/rawLen
	rawOff  int
	rawLen  int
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

func (sc *simpleMultiInsertScratch) reset() {
	sc.docArena = sc.docArena[:0]
	sc.keyArena = sc.keyArena[:0]
	sc.pkRawBuf = sc.pkRawBuf[:0]
	sc.strBuf = sc.strBuf[:0]
	sc.genSrcBuf = sc.genSrcBuf[:0]
	sc.tsvFmtBuf = sc.tsvFmtBuf[:0]
	sc.headerBuf = sc.headerBuf[:0]
	sc.rows = sc.rows[:0]
	clear(sc.seeds)
	sc.seeds = sc.seeds[:0]
	clear(sc.keyPtrs)
	sc.keyPtrs = sc.keyPtrs[:0]
	sc.foundBuf = sc.foundBuf[:0]
	clear(sc.entries)
	sc.entries = sc.entries[:0]
	sc.pubBuf = sc.pubBuf[:0]
	sc.rowIdxs = sc.rowIdxs[:0]
	if sc.seen != nil {
		sc.seen.Reset()
	}
	sc.hasGen = false
	sc.genColName = ""
	sc.genColPath = ""
	sc.genSrcPos = -1
	sc.pkCount = 0
}

func (sc *simpleMultiInsertScratch) release() {
	if cap(sc.docArena) > maxRetainedMultiInsertArena {
		sc.docArena = nil
	}
	if cap(sc.keyArena) > maxRetainedMultiInsertArena {
		sc.keyArena = nil
	}
	if cap(sc.pkRawBuf) > 64<<10 {
		sc.pkRawBuf = nil
	}
	if cap(sc.strBuf) > 64<<10 {
		sc.strBuf = nil
	}
	if cap(sc.genSrcBuf) > 64<<10 {
		sc.genSrcBuf = nil
	}
	if cap(sc.tsvFmtBuf) > 64<<10 {
		sc.tsvFmtBuf = nil
	}
	if cap(sc.tsvSlice) > maxRetainedMultiInsertRows {
		sc.tsvSlice = nil
	}
	if cap(sc.rows) > maxRetainedMultiInsertRows {
		sc.rows = nil
	}
	if cap(sc.seeds) > maxRetainedMultiInsertRows {
		sc.seeds = nil
	} else {
		clear(sc.seeds)
	}
	if cap(sc.keyPtrs) > maxRetainedMultiInsertRows {
		sc.keyPtrs = nil
	} else {
		clear(sc.keyPtrs)
	}
	if cap(sc.foundBuf) > maxRetainedMultiInsertRows {
		sc.foundBuf = nil
	}
	if cap(sc.entries) > maxRetainedMultiInsertRows {
		sc.entries = nil
	} else {
		clear(sc.entries)
	}
	if cap(sc.pubBuf) > maxRetainedMultiInsertRows {
		sc.pubBuf = nil
	}
	if cap(sc.rowIdxs) > maxRetainedMultiInsertRows {
		sc.rowIdxs = nil
	}
	sc.hasGen = false
	sc.genColName = ""
	sc.genColPath = ""
	sc.genSrcPos = -1
	simpleMultiInsertPool.Put(sc)
}

var simpleMultiInsertPool = sync.Pool{
	New: func() any {
		return &simpleMultiInsertScratch{
			docArena:  make([]byte, 0, 8192),
			keyArena:  make([]byte, 0, 1024),
			tsvFmtBuf: make([]byte, 0, 512),
			headerBuf: make([]byte, 0, 512),
		}
	},
}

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

func classifySimpleMultiCol(sqlType string) (kind simpleMultiColKind, bits int, textLimit int) {
	textLimit = math.MaxInt
	trimmed := strings.TrimSpace(sqlType)
	if trimmed == "" {
		return smColUntyped, 0, textLimit
	}
	if b := fastIntBits(trimmed); b != 0 {
		return smColInt, b, textLimit
	}
	if eqFoldASCII(trimmed, "text") || eqFoldASCII(trimmed, "varchar") {
		return smColText, 0, textLimit
	}
	if eqFoldASCII(trimmed, "bool") || eqFoldASCII(trimmed, "boolean") {
		return smColBool, 0, textLimit
	}
	if eqFoldASCII(trimmed, "json") || eqFoldASCII(trimmed, "jsonb") {
		return smColJSON, 0, textLimit
	}
	if eqFoldASCII(trimmed, "tsvector") {
		return smColTSVector, 0, textLimit
	}
	if eqFoldASCII(trimmed, "real") || eqFoldASCII(trimmed, "float") || eqFoldASCII(trimmed, "float4") ||
		eqFoldASCII(trimmed, "float8") || eqFoldASCII(trimmed, "double precision") {
		return smColFloat, 0, textLimit
	}
	tk, limit := classifyTypedSQLType(trimmed)
	switch tk {
	case typedVarchar:
		return smColText, 0, limit
	case typedFloat8:
		return smColFloat, 0, textLimit
	case typedBool:
		return smColBool, 0, textLimit
	case typedText:
		return smColText, 0, textLimit
	}
	return smColUntyped, 0, textLimit
}

func compileSimpleMultiInsertCols(
	sc *simpleMultiInsertScratch,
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
		kind, bits, limit := classifySimpleMultiCol(f.SQLType)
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

func trimASCIIBytes(b []byte) []byte {
	start := 0
	for start < len(b) {
		switch b[start] {
		case ' ', '\t', '\r', '\n':
			start++
		default:
			goto endTrim
		}
	}
endTrim:
	end := len(b)
	for end > start {
		switch b[end-1] {
		case ' ', '\t', '\r', '\n':
			end--
		default:
			return b[start:end]
		}
	}
	return b[start:end]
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

func (c *conn) tryExecSimpleMultiInsert(ctx context.Context, src string) (sqldriver.Result, bool, error) {
	if c == nil || c.db == nil || c.open || c.tx != nil || c.memory != nil ||
		c.activeRole != "" || c.clock.depth != 0 || c.pointRead != nil ||
		c.exec.Options.Graph != nil {
		return nil, false, nil
	}
	sc := simpleMultiInsertPool.Get().(*simpleMultiInsertScratch)
	defer sc.release()
	sc.reset()

	tableName, nCols, pos, ok := parseSimpleMultiInsertHeader(src, &sc.cols)
	if !ok {
		return nil, false, nil
	}
	var lowerTblBuf [128]byte
	hasUpper := false
	if len(tableName) <= len(lowerTblBuf) {
		for k := 0; k < len(tableName); k++ {
			if tableName[k] >= 'A' && tableName[k] <= 'Z' {
				hasUpper = true
				break
			}
		}
		if hasUpper {
			for k := 0; k < len(tableName); k++ {
				ch := tableName[k]
				if ch >= 'A' && ch <= 'Z' {
					ch += 'a' - 'A'
				}
				lowerTblBuf[k] = ch
			}
			tableName = byteview.String(lowerTblBuf[:len(tableName)])
		}
	}
	if err := c.usable(ctx); err != nil {
		return nil, true, err
	}
	if c.isTempName(tableName) {
		return nil, false, nil
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, false, nil
	}
	d := c.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, true, err
	}
	if d.closed || d.catalogNeedsSettleLocked() ||
		(d.wasmFuncs != nil && d.wasmFuncs.Count() != 0) ||
		d.stageHasNonPGFTSDerivedIndexesLocked(tableName) {
		d.mu.RUnlock()
		return nil, false, nil
	}
	t := d.tables[tableName]
	if t == nil || t.meta == nil {
		d.mu.RUnlock()
		return nil, false, nil
	}
	if !compileSimpleMultiInsertCols(sc, t.meta, nCols) {
		d.mu.RUnlock()
		return nil, false, nil
	}
	if c.clusterBinding(tableName) != nil {
		d.mu.RUnlock()
		return nil, false, nil
	}
	epoch := d.layoutEpoch.Load()
	limits, err := tableMutationLimits(t)
	if err != nil {
		d.mu.RUnlock()
		return nil, true, err
	}
	pgftsEntries := d.pgftsIdx.tableEntries(tableName)
	hasPGFTS := len(pgftsEntries) > 0
	var idxTSVColPath string
	var idxTSVColPos = -2 // -2 = none, -1 = generated col, >=0 = explicit col
	if hasPGFTS {
		for _, e := range pgftsEntries {
			p := e.meta.ColumnPath
			if sc.hasGen && p == sc.genColPath {
				idxTSVColPath = p
				idxTSVColPos = -1
				break
			}
			for si := range nCols {
				if len(p) == len(sc.colName[si])+1 && p[0] == '/' && p[1:] == sc.colName[si] &&
					(sc.colKind[si] == smColTSVector || sc.colKind[si] == smColUntyped) {
					idxTSVColPath = p
					idxTSVColPos = si
					break
				}
			}
			if idxTSVColPos >= -1 {
				break
			}
		}
	}
	d.mu.RUnlock()

	// Stream rows straight from raw SQL bytes into docArena & keyArena without
	// building any AST, boxing into []any, or allocating per-row strings.
	i := pos
	rowCount := 0
	totalBytes := 0
	idxTSVAllHit := hasPGFTS && idxTSVColPos >= -1
	var genSrcBytes []byte

	for {
		if i >= len(src) || src[i] != '(' {
			return nil, false, nil
		}
		i++
		if rowCount >= limits.MaxBatchDocuments {
			return nil, false, nil
		}
		docStart := len(sc.docArena)
		sc.docArena = append(sc.docArena, '{')
		sc.pkRawBuf = sc.pkRawBuf[:0]
		var pkParts [simpleMultiInsertMaxPKCols]simpleMultiPKPart
		genSrcBytes = nil
		rowHasIdxTSV := false

		// Ensure tsvSlice slot exists if we are capturing TSVectors for PGFTS.
		if idxTSVAllHit {
			if rowCount >= len(sc.tsvSlice) {
				if rowCount < cap(sc.tsvSlice) {
					sc.tsvSlice = sc.tsvSlice[:rowCount+1]
				} else {
					grown := make([]pgfts.TSVector, rowCount+1, max(cap(sc.tsvSlice)*2, 32))
					copy(grown, sc.tsvSlice)
					sc.tsvSlice = grown
				}
			}
		}

		for si := range nCols {
			i = skipASCIIWhitespace(src, i)
			if i >= len(src) {
				return nil, false, nil
			}
			sc.docArena = append(sc.docArena, sc.colHeader[si]...)
			pkSlot := sc.colPKSlot[si]
			cKind := sc.colKind[si]
			ch := src[i]

			switch {
			case ch == '\'':
				raw, next, plainASCII, sok := scanSQLSingleQuoted(src, i, &sc.strBuf)
				if !sok {
					return nil, false, nil
				}
				castNext, isJSONCast := matchOptionalJSONCast(src, next)
				if isJSONCast {
					if cKind != smColJSON && cKind != smColUntyped {
						return nil, false, nil
					}
					if pkSlot >= 0 {
						// JSON containers cannot be PK scalars.
						return nil, false, nil
					}
					trimmed := trimASCIIBytes(raw)
					if len(trimmed) == 0 || !vibejson.Valid(trimmed) {
						return nil, false, nil
					}
					if sc.colReq[si] && byteview.String(trimmed) == "null" {
						return nil, false, nil
					}
					sc.docArena = append(sc.docArena, trimmed...)
					i = castNext
				} else {
					if cKind != smColText && cKind != smColTSVector && cKind != smColUntyped {
						return nil, false, nil
					}
					if sc.colTextLimit[si] < math.MaxInt {
						if plainASCII {
							if len(raw) > sc.colTextLimit[si] {
								return nil, false, nil
							}
						} else if !utf8.Valid(raw) || utf8.RuneCount(raw) > sc.colTextLimit[si] {
							return nil, false, nil
						}
					}
					if sc.hasGen && si == sc.genSrcPos {
						if len(raw) > 0 && len(sc.strBuf) > 0 && &raw[0] == &sc.strBuf[0] {
							sc.genSrcBuf = append(sc.genSrcBuf[:0], raw...)
							genSrcBytes = sc.genSrcBuf
						} else {
							genSrcBytes = raw
						}
					}
					var aok bool
					sc.docArena, aok = appendPlainOrEscapedJSONString(sc.docArena, raw, plainASCII)
					if !aok {
						return nil, false, nil
					}
					if pkSlot >= 0 {
						if !plainASCII && !utf8.Valid(raw) {
							return nil, false, nil
						}
						off := len(sc.pkRawBuf)
						sc.pkRawBuf = append(sc.pkRawBuf, raw...)
						pkParts[pkSlot] = simpleMultiPKPart{
							kind:    smPKString,
							fromStr: true,
							rawOff:  off,
							rawLen:  len(raw),
						}
					}
					i = next
				}
				if si == idxTSVColPos {
					idxTSVAllHit = false
				}

			case ch == '-' || (ch >= '0' && ch <= '9'):
				tok, isFloat, next, nok := scanSimpleSQLNumber(src, i)
				if !nok {
					return nil, false, nil
				}
				if !isFloat {
					iv, perr := strconv.ParseInt(tok, 10, 64)
					if perr != nil {
						return nil, false, nil
					}
					switch cKind {
					case smColInt:
						if spare := 64 - sc.colBits[si]; iv<<spare>>spare != iv {
							return nil, false, nil
						}
					case smColFloat:
						if !isPlainFloatInt(iv) {
							return nil, false, nil
						}
					case smColUntyped:
					default:
						return nil, false, nil
					}
				} else {
					if cKind != smColFloat && cKind != smColUntyped {
						return nil, false, nil
					}
					if !vibejson.ValidNumber(byteview.Bytes(tok)) {
						return nil, false, nil
					}
					fv, ferr := strconv.ParseFloat(tok, 64)
					if ferr != nil || math.IsNaN(fv) || math.IsInf(fv, 0) {
						return nil, false, nil
					}
				}
				numStart := len(sc.docArena)
				sc.docArena = append(sc.docArena, tok...)
				if pkSlot >= 0 {
					pkParts[pkSlot] = simpleMultiPKPart{
						kind:   smPKNumber,
						docOff: numStart,
						docLen: len(tok),
					}
				}
				if si == idxTSVColPos {
					idxTSVAllHit = false
				}
				i = next

			case ch == 'n' || ch == 'N':
				next, mok := matchASCIIKeyword(src, i, "null")
				if !mok || sc.colReq[si] || pkSlot >= 0 {
					return nil, false, nil
				}
				sc.docArena = append(sc.docArena, "null"...)
				if si == idxTSVColPos {
					idxTSVAllHit = false
				}
				i = next

			case ch == 't' || ch == 'T':
				if next, mok := matchASCIIKeyword(src, i, "true"); mok {
					if cKind != smColBool && cKind != smColUntyped {
						return nil, false, nil
					}
					sc.docArena = append(sc.docArena, "true"...)
					if pkSlot >= 0 {
						pkParts[pkSlot] = simpleMultiPKPart{kind: smPKBool, boolVal: true}
					}
					if si == idxTSVColPos {
						idxTSVAllHit = false
					}
					i = next
					break
				}
				// Inline to_tsvector('<cfg>', '<text>') or to_tsvector('<text>').
				next, mok := matchASCIIKeyword(src, i, "to_tsvector")
				if !mok || (cKind != smColTSVector && cKind != smColUntyped) || pkSlot >= 0 {
					return nil, false, nil
				}
				next = skipASCIIWhitespace(src, next)
				if next >= len(src) || src[next] != '(' {
					return nil, false, nil
				}
				next = skipASCIIWhitespace(src, next+1)
				arg1, a1Next, _, a1OK := scanSQLSingleQuoted(src, next, &sc.strBuf)
				if !a1OK {
					return nil, false, nil
				}
				a1Next = skipASCIIWhitespace(src, a1Next)
				cfg := pgfts.ConfigEnglish
				textBytes := arg1
				if a1Next < len(src) && src[a1Next] == ',' {
					var cerr error
					cfg, cerr = pgfts.ParseConfig(byteview.String(arg1))
					if cerr != nil {
						return nil, false, nil
					}
					a2Start := skipASCIIWhitespace(src, a1Next+1)
					var a2OK bool
					textBytes, a1Next, _, a2OK = scanSQLSingleQuoted(src, a2Start, &sc.strBuf)
					if !a2OK {
						return nil, false, nil
					}
					a1Next = skipASCIIWhitespace(src, a1Next)
				}
				if a1Next >= len(src) || src[a1Next] != ')' {
					return nil, false, nil
				}
				targetTSV := &sc.tsv
				if idxTSVAllHit && si == idxTSVColPos {
					targetTSV = &sc.tsvSlice[rowCount]
					rowHasIdxTSV = true
				}
				pgfts.ToTSVectorBytesInto(targetTSV, cfg, textBytes)
				sc.tsvFmtBuf = pgfts.FormatTSVectorAppend(sc.tsvFmtBuf[:0], targetTSV)
				var aok bool
				sc.docArena, aok = appendPlainOrEscapedJSONString(sc.docArena, sc.tsvFmtBuf, plainInsertText(sc.tsvFmtBuf))
				if !aok {
					return nil, false, nil
				}
				i = a1Next + 1

			case ch == 'f' || ch == 'F':
				next, mok := matchASCIIKeyword(src, i, "false")
				if !mok || (cKind != smColBool && cKind != smColUntyped) {
					return nil, false, nil
				}
				sc.docArena = append(sc.docArena, "false"...)
				if pkSlot >= 0 {
					pkParts[pkSlot] = simpleMultiPKPart{kind: smPKBool, boolVal: false}
				}
				if si == idxTSVColPos {
					idxTSVAllHit = false
				}
				i = next

			default:
				return nil, false, nil
			}

			i = skipASCIIWhitespace(src, i)
			if si+1 < nCols {
				if i >= len(src) || src[i] != ',' {
					return nil, false, nil
				}
				i++
			}
		}
		if i >= len(src) || src[i] != ')' {
			return nil, false, nil
		}
		i++

		if sc.hasGen {
			targetTSV := &sc.tsv
			if idxTSVAllHit && idxTSVColPos == -1 {
				targetTSV = &sc.tsvSlice[rowCount]
				rowHasIdxTSV = true
			}
			pgfts.ToTSVectorBytesInto(targetTSV, sc.genCfg, genSrcBytes)
			sc.tsvFmtBuf = pgfts.FormatTSVectorAppend(sc.tsvFmtBuf[:0], targetTSV)
			sc.docArena = append(sc.docArena, ',')
			sc.docArena = append(sc.docArena, '"')
			sc.docArena = append(sc.docArena, sc.genColName...)
			sc.docArena = append(sc.docArena, '"', ':')
			var aok bool
			sc.docArena, aok = appendPlainOrEscapedJSONString(sc.docArena, sc.tsvFmtBuf, plainInsertText(sc.tsvFmtBuf))
			if !aok {
				return nil, false, nil
			}
		}
		if idxTSVAllHit && !rowHasIdxTSV {
			idxTSVAllHit = false
		}

		sc.docArena = append(sc.docArena, '}')
		docLen := len(sc.docArena) - docStart
		if docLen > limits.MaxDocumentBytes {
			return nil, false, nil
		}

		// Encode primary key (single or composite) directly into keyArena.
		keyStart := len(sc.keyArena)
		for pkIdx := range sc.pkCount {
			p := &pkParts[pkIdx]
			rem := limits.MaxKeyBytes - (len(sc.keyArena) - keyStart)
			if rem <= 0 {
				return nil, false, nil
			}
			switch p.kind {
			case smPKNumber:
				var kerr error
				var matchable bool
				sc.keyArena, matchable, kerr = appendBoundedPrimaryNumber(sc.keyArena, sc.docArena[p.docOff:p.docOff+p.docLen], rem)
				if kerr != nil || !matchable {
					return nil, false, nil
				}
			case smPKString:
				var kerr error
				var matchable bool
				sc.keyArena, matchable, kerr = appendBoundedPrimaryString(sc.keyArena, sc.pkRawBuf[p.rawOff:p.rawOff+p.rawLen], rem)
				if kerr != nil || !matchable {
					return nil, false, nil
				}
			case smPKBool:
				sc.keyArena, _ = orderedkey.AppendBool(sc.keyArena, p.boolVal, orderedkey.Ascending)
			default:
				return nil, false, nil
			}
		}
		keyLen := len(sc.keyArena) - keyStart
		if keyLen <= 0 || keyLen > limits.MaxKeyBytes {
			return nil, false, nil
		}
		totalBytes += docLen + keyLen
		if totalBytes > limits.MaxBatchBytes {
			return nil, false, nil
		}
		sc.rows = append(sc.rows, simpleMultiInsertRowSpan{
			docOff: docStart,
			docLen: docLen,
			keyOff: keyStart,
			keyLen: keyLen,
		})
		rowCount++

		i = skipASCIIWhitespace(src, i)
		if i < len(src) && src[i] == ',' {
			i = skipASCIIWhitespace(src, i+1)
			continue
		}
		break
	}

	if rowCount == 0 {
		return nil, false, nil
	}
	if i < len(src) && src[i] == ';' {
		i = skipASCIIWhitespace(src, i+1)
	}
	if i != len(src) {
		return nil, false, nil
	}

	// Build zero-alloc seedDocument & key slice views backed by arenas.
	if cap(sc.seeds) < rowCount {
		sc.seeds = make([]seedDocument, rowCount)
	} else {
		sc.seeds = sc.seeds[:rowCount]
	}
	if cap(sc.keyPtrs) < rowCount {
		sc.keyPtrs = make([][]byte, rowCount)
	} else {
		sc.keyPtrs = sc.keyPtrs[:rowCount]
	}
	if cap(sc.foundBuf) < rowCount {
		sc.foundBuf = make([]bool, rowCount)
	} else {
		sc.foundBuf = sc.foundBuf[:rowCount]
	}
	for r := range rowCount {
		sp := sc.rows[r]
		kb := sc.keyArena[sp.keyOff : sp.keyOff+sp.keyLen]
		db := sc.docArena[sp.docOff : sp.docOff+sp.docLen]
		sc.seeds[r] = seedDocument{key: byteview.String(kb), document: db}
		sc.keyPtrs[r] = kb
	}

	// Reject intra-batch duplicate primary keys before locking.
	if rowCount <= 32 {
		for r := range rowCount {
			rk := sc.seeds[r].key
			for prev := range r {
				if sc.seeds[prev].key == rk {
					return nil, false, nil
				}
			}
		}
	} else {
		if sc.seen == nil {
			sc.seen = bytemap.NewSet(rowCount)
		} else {
			sc.seen.Reserve(rowCount)
		}
		for r := range rowCount {
			if !sc.seen.AddString(sc.seeds[r].key) {
				return nil, false, nil
			}
		}
	}

	// Commit phase: hold exclusive database lock only for batched existence
	// check + single atomic durable PutBatch + bulk index update.
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, true, err
	}
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if d.closed || d.catalogNeedsSettleLocked() || d.layoutEpoch.Load() != epoch ||
		d.tables[tableName] != t {
		return nil, false, nil
	}
	var putErr error
	if t.collection == nil {
		matName := tableName
		if hasUpper {
			matName = strings.Clone(tableName)
		}
		if _, putErr = d.materializeLocked(matName, sc.seeds); t.collection == nil {
			return nil, true, mapDurableUniqueConstraintError(putErr)
		}
	} else {
		if err := t.collection.LatestContainsKeys(sc.keyPtrs, sc.foundBuf); err != nil {
			return nil, true, err
		}
		for r := range rowCount {
			if sc.foundBuf[r] {
				return nil, false, nil
			}
		}
		before := t.collection.LatestGeneration()
		putErr = putSeedsAtomic(t.collection, sc.seeds)
		if !collectionMutationPublished(t.collection, before, putErr) {
			return nil, true, mapDurableUniqueConstraintError(putErr)
		}
	}
	t.conflicts.recordSeeds(sc.seeds)
	if hasPGFTS {
		if cap(sc.entries) < rowCount {
			sc.entries = make([]durable.TypedInsertEntry, rowCount)
		} else {
			sc.entries = sc.entries[:rowCount]
		}
		if cap(sc.pubBuf) < rowCount {
			sc.pubBuf = make([]bool, rowCount)
		} else {
			sc.pubBuf = sc.pubBuf[:rowCount]
		}
		if cap(sc.rowIdxs) < rowCount {
			sc.rowIdxs = make([]int, rowCount)
		} else {
			sc.rowIdxs = sc.rowIdxs[:rowCount]
		}
		for r := range rowCount {
			sc.entries[r] = durable.TypedInsertEntry{
				Key: sc.keyPtrs[r],
				Doc: sc.seeds[r].document,
			}
			sc.pubBuf[r] = true
			sc.rowIdxs[r] = r
		}
		d.pgftsOnPutNewTSVEntriesBatchLocked(tableName, t, sc.entries, sc.pubBuf, sc.rowIdxs, idxTSVAllHit, idxTSVColPath, sc.tsvSlice)
	}
	return affectedResult(int64(rowCount)), true, mapDurableUniqueConstraintError(putErr)
}
