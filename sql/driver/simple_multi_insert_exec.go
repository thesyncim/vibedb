package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/orderedkey"
	"github.com/thesyncim/vibetin/pgfts"
)

type simpleMultiInsertPlan struct {
	hasUpper      bool
	nCols         int
	pos           int
	table         *table
	epoch         *catalogLayoutEpoch
	limits        durable.Options
	hasPGFTS      bool
	idxTSVColPath string
	idxTSVColPos  int // -2 = none, -1 = generated col, >=0 = explicit col
	idxTSVAllHit  bool
}

func (c *conn) tryExecSimpleMultiInsert(ctx context.Context, src string) (sqldriver.Result, bool, error) {
	if c == nil || c.db == nil || c.open || c.tx != nil || c.memory != nil ||
		c.activeRole != "" || c.clock.depth != 0 || c.pointExecution() != nil ||
		c.exec.Options.Graph != nil {
		return nil, false, nil
	}
	sc := simpleMultiInsertPool.Get()
	defer simpleMultiInsertPool.Put(sc)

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
	plan, handled, err := c.prepareSimpleMultiInsert(ctx, sc, tableName, hasUpper, nCols, pos)
	if !handled || err != nil {
		return nil, handled, err
	}

	// Stream rows straight from raw SQL bytes into docArena & keyArena without
	// building any AST, boxing into []any, or allocating per-row strings.
	rowCount, ok := parseSimpleMultiInsertRows(src, sc, &plan)
	if !ok {
		return nil, false, nil
	}
	if !prepareSimpleMultiSeedsAndCheckDup(sc, rowCount) {
		return nil, false, nil
	}
	return commitSimpleMultiInsert(ctx, c.db, sc, tableName, &plan, rowCount)
}

func (c *conn) prepareSimpleMultiInsert(ctx context.Context, sc *simpleMultiInsertScratch, tableName string, hasUpper bool, nCols, pos int) (simpleMultiInsertPlan, bool, error) {
	var plan simpleMultiInsertPlan
	if err := c.usable(ctx); err != nil {
		return plan, true, err
	}
	if c.isTempName(tableName) {
		return plan, false, nil
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return plan, false, nil
	}
	d := c.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return plan, true, err
	}
	if d.closed || d.catalogNeedsSettleLocked() ||
		(d.wasmFuncs != nil && d.wasmFuncs.Count() != 0) ||
		d.stageHasNonPGFTSDerivedIndexesLocked(tableName) {
		d.mu.RUnlock()
		return plan, false, nil
	}
	t := d.tables.get(tableName)
	if t == nil || t.meta == nil {
		d.mu.RUnlock()
		return plan, false, nil
	}
	if !sc.compileColumns(t.meta, nCols) {
		d.mu.RUnlock()
		return plan, false, nil
	}
	if c.clusterBinding(tableName) != nil {
		d.mu.RUnlock()
		return plan, false, nil
	}
	epoch := d.layoutEpoch.Load()
	limits, err := t.mutationLimits()
	if err != nil {
		d.mu.RUnlock()
		return plan, true, err
	}
	pgftsEntries := d.pgftsIdx.tableEntries(tableName)
	hasPGFTS := pgftsEntries.len() > 0
	idxTSVColPath, idxTSVColPos := findSimpleMultiInsertPGFTS(pgftsEntries, sc, nCols)
	d.mu.RUnlock()

	return simpleMultiInsertPlan{
		hasUpper:      hasUpper,
		nCols:         nCols,
		pos:           pos,
		table:         t,
		epoch:         epoch,
		limits:        limits,
		hasPGFTS:      hasPGFTS,
		idxTSVColPath: idxTSVColPath,
		idxTSVColPos:  idxTSVColPos,
		idxTSVAllHit:  hasPGFTS && idxTSVColPos >= -1,
	}, true, nil
}

func findSimpleMultiInsertPGFTS(pgftsEntries sidecarEntrySlice[pgftsIndexEntry], sc *simpleMultiInsertScratch, nCols int) (string, int) {
	for i := range pgftsEntries.len() {
		e := pgftsEntries.at(i)
		p := e.meta.ColumnPath
		if sc.hasGen && p == sc.genColPath {
			return p, -1
		}
		for si := range nCols {
			if len(p) == len(sc.colName[si])+1 && p[0] == '/' && p[1:] == sc.colName[si] &&
				(sc.colKind[si] == smColTSVector || sc.colKind[si] == smColUntyped) {
				return p, si
			}
		}
	}
	return "", -2
}

func parseSimpleMultiInsertRows(src string, sc *simpleMultiInsertScratch, plan *simpleMultiInsertPlan) (int, bool) {
	i := plan.pos
	rowCount := 0
	totalBytes := 0
	for {
		if i >= len(src) || src[i] != '(' {
			return 0, false
		}
		i++
		if rowCount >= plan.limits.MaxBatchDocuments {
			return 0, false
		}
		var docLen, keyLen int
		var ok bool
		i, docLen, keyLen, ok = parseSimpleMultiInsertRow(src, i, sc, plan, rowCount)
		if !ok {
			return 0, false
		}
		totalBytes += docLen + keyLen
		if totalBytes > plan.limits.MaxBatchBytes {
			return 0, false
		}
		rowCount++

		i = skipASCIIWhitespace(src, i)
		if i < len(src) && src[i] == ',' {
			i = skipASCIIWhitespace(src, i+1)
			continue
		}
		break
	}
	if rowCount == 0 {
		return 0, false
	}
	if i < len(src) && src[i] == ';' {
		i = skipASCIIWhitespace(src, i+1)
	}
	if i != len(src) {
		return 0, false
	}
	return rowCount, true
}

func parseSimpleMultiInsertRow(src string, i int, sc *simpleMultiInsertScratch, plan *simpleMultiInsertPlan, rowCount int) (int, int, int, bool) {
	docStart := len(sc.docArena)
	sc.docArena = append(sc.docArena, '{')
	sc.pkRawBuf = sc.pkRawBuf[:0]
	var pkParts [simpleMultiInsertMaxPKCols]simpleMultiPKPart
	var genSrcBytes []byte
	genSrcIsNull := false
	rowHasIdxTSV := false

	// Ensure tsvSlice slot exists if we are capturing TSVectors for PGFTS.
	if plan.idxTSVAllHit {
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

	nCols := plan.nCols
	for si := range nCols {
		i = skipASCIIWhitespace(src, i)
		if i >= len(src) {
			return 0, 0, 0, false
		}
		sc.docArena = append(sc.docArena, sc.colHeader[si]...)
		var ok bool
		i, genSrcBytes, genSrcIsNull, rowHasIdxTSV, ok = parseSimpleMultiColumnValue(src, i, si, sc, plan, rowCount, &pkParts, genSrcBytes, genSrcIsNull, rowHasIdxTSV)
		if !ok {
			return 0, 0, 0, false
		}
		i = skipASCIIWhitespace(src, i)
		if si+1 < nCols {
			if i >= len(src) || src[i] != ',' {
				return 0, 0, 0, false
			}
			i++
		}
	}
	if i >= len(src) || src[i] != ')' {
		return 0, 0, 0, false
	}
	i++

	if sc.hasGen {
		if genSrcIsNull {
			return 0, 0, 0, false
		}
		if !appendSimpleMultiGeneratedTSV(sc, plan, rowCount, genSrcBytes, &rowHasIdxTSV) {
			return 0, 0, 0, false
		}
	}
	if plan.idxTSVAllHit && !rowHasIdxTSV {
		plan.idxTSVAllHit = false
	}

	sc.docArena = append(sc.docArena, '}')
	docLen := len(sc.docArena) - docStart
	if docLen > plan.limits.MaxDocumentBytes {
		return 0, 0, 0, false
	}
	keyStart, keyLen, ok := encodeSimpleMultiPrimaryKey(sc, &pkParts, plan.limits.MaxKeyBytes)
	if !ok {
		return 0, 0, 0, false
	}
	sc.rows = append(sc.rows, simpleMultiInsertRowSpan{
		docOff: docStart,
		docLen: docLen,
		keyOff: keyStart,
		keyLen: keyLen,
	})
	return i, docLen, keyLen, true
}

func parseSimpleMultiColumnValue(
	src string, i, si int,
	sc *simpleMultiInsertScratch,
	plan *simpleMultiInsertPlan,
	rowCount int,
	pkParts *[simpleMultiInsertMaxPKCols]simpleMultiPKPart,
	genSrcBytes []byte,
	genSrcIsNull bool,
	rowHasIdxTSV bool,
) (int, []byte, bool, bool, bool) {
	pkSlot := sc.colPKSlot[si]
	cKind := sc.colKind[si]
	ch := src[i]
	hitTSV := false
	var next int
	var ok bool
	switch {
	case ch == '\'':
		next, genSrcBytes, ok = parseSimpleMultiStringOrJSON(src, i, si, sc, pkParts, genSrcBytes)
	case ch == '-' || (ch >= '0' && ch <= '9'):
		next, ok = parseSimpleMultiNumber(src, i, si, sc, pkParts)
	case ch == 'n' || ch == 'N':
		if next, ok = matchASCIIKeyword(src, i, "null"); ok && !sc.colReq[si] && pkSlot < 0 {
			sc.docArena = append(sc.docArena, "null"...)
			if sc.hasGen && si == sc.genSrcPos {
				genSrcIsNull = true
			}
		} else {
			ok = false
		}
	case ch == 't' || ch == 'T':
		if next, ok = matchASCIIKeyword(src, i, "true"); ok {
			if cKind != smColBool && cKind != smColUntyped {
				return 0, nil, false, false, false
			}
			sc.docArena = append(sc.docArena, "true"...)
			if pkSlot >= 0 {
				pkParts[pkSlot] = simpleMultiPKPart{kind: smPKBool, boolVal: true}
			}
		} else {
			next, hitTSV, ok = parseSimpleMultiTSVector(src, i, si, sc, plan, rowCount)
		}
	case ch == 'f' || ch == 'F':
		if next, ok = matchASCIIKeyword(src, i, "false"); ok && (cKind == smColBool || cKind == smColUntyped) {
			sc.docArena = append(sc.docArena, "false"...)
			if pkSlot >= 0 {
				pkParts[pkSlot] = simpleMultiPKPart{kind: smPKBool, boolVal: false}
			}
		} else {
			ok = false
		}
	}
	if !ok {
		return 0, nil, false, false, false
	}
	if si == plan.idxTSVColPos && !hitTSV {
		plan.idxTSVAllHit = false
	}
	return next, genSrcBytes, genSrcIsNull, rowHasIdxTSV || hitTSV, true
}

func parseSimpleMultiStringOrJSON(
	src string, i, si int,
	sc *simpleMultiInsertScratch,
	pkParts *[simpleMultiInsertMaxPKCols]simpleMultiPKPart,
	genSrcBytes []byte,
) (int, []byte, bool) {
	pkSlot := sc.colPKSlot[si]
	cKind := sc.colKind[si]
	raw, next, plainASCII, sok := scanSQLSingleQuoted(src, i, &sc.strBuf)
	if !sok {
		return 0, nil, false
	}
	castNext, isJSONCast := matchOptionalJSONCast(src, next)
	if isJSONCast {
		if cKind != smColJSON && cKind != smColUntyped {
			return 0, nil, false
		}
		if pkSlot >= 0 {
			// JSON containers cannot be PK scalars.
			return 0, nil, false
		}
		trimmed := trimASCIIBytes(raw)
		if len(trimmed) == 0 || !vibejson.Valid(trimmed) {
			return 0, nil, false
		}
		if sc.colReq[si] && byteview.String(trimmed) == "null" {
			return 0, nil, false
		}
		sc.docArena = append(sc.docArena, trimmed...)
		return castNext, genSrcBytes, true
	}
	switch cKind {
	case smColText, smColTSVector, smColUntyped:
	case smColTimestampTZ:
		if len(raw) <= 19 || (raw[len(raw)-1] != 'Z' && bytes.IndexAny(raw[19:], "+-") < 0) {
			return 0, nil, false
		}
		out, cok := parseFastCanonicalTimestamp(sc.canonBuf[:0], raw, true)
		if !cok {
			return 0, nil, false
		}
		sc.canonBuf = out
		raw = out
		plainASCII = true
	case smColTimestamp:
		if len(raw) < 19 {
			return 0, nil, false
		}
		out, cok := parseFastCanonicalTimestamp(sc.canonBuf[:0], raw, false)
		if !cok {
			return 0, nil, false
		}
		sc.canonBuf = out
		raw = out
		plainASCII = true
	case smColUUID:
		if !isCanonicalLowerUUID(raw) {
			out, cerr := appendCanonicalTypedText(sc.canonBuf[:0], &typedColumn{kind: typedUUID}, byteview.String(raw), time.Time{})
			if cerr != nil {
				return 0, nil, false
			}
			sc.canonBuf = out
			raw = out
		}
		plainASCII = true
	case smColDate:
		if len(raw) < 8 || raw[0] < '0' || raw[0] > '9' {
			return 0, nil, false
		}
		out, cerr := appendCanonicalDateTime(sc.canonBuf[:0], &typedColumn{kind: typedDate}, byteview.String(raw), time.Time{})
		if cerr != nil {
			return 0, nil, false
		}
		sc.canonBuf = out
		raw = out
		plainASCII = true
	default:
		return 0, nil, false
	}
	if sc.colTextLimit[si] < math.MaxInt {
		if plainASCII {
			if len(raw) > sc.colTextLimit[si] {
				return 0, nil, false
			}
		} else if !utf8.Valid(raw) || utf8.RuneCount(raw) > sc.colTextLimit[si] {
			return 0, nil, false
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
		return 0, nil, false
	}
	if pkSlot >= 0 {
		if !plainASCII && !utf8.Valid(raw) {
			return 0, nil, false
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
	return next, genSrcBytes, true
}

func parseSimpleMultiNumber(
	src string, i, si int,
	sc *simpleMultiInsertScratch,
	pkParts *[simpleMultiInsertMaxPKCols]simpleMultiPKPart,
) (int, bool) {
	pkSlot := sc.colPKSlot[si]
	cKind := sc.colKind[si]
	tok, isFloat, next, nok := scanSimpleSQLNumber(src, i)
	if !nok {
		return 0, false
	}
	if !isFloat {
		if tok == "-0" {
			return 0, false
		}
		iv, perr := strconv.ParseInt(tok, 10, 64)
		if perr != nil {
			return 0, false
		}
		switch cKind {
		case smColInt:
			if spare := 64 - sc.colBits[si]; iv<<spare>>spare != iv {
				return 0, false
			}
		case smColFloat:
			if !isPlainFloatInt(iv) {
				return 0, false
			}
		case smColUntyped:
		default:
			return 0, false
		}
	} else {
		if cKind != smColFloat && cKind != smColUntyped {
			return 0, false
		}
		if !vibejson.ValidNumber(byteview.Bytes(tok)) {
			return 0, false
		}
		fv, ferr := strconv.ParseFloat(tok, 64)
		if ferr != nil || math.IsNaN(fv) || math.IsInf(fv, 0) {
			return 0, false
		}
		if cKind == smColFloat {
			numStart := len(sc.docArena)
			var aok bool
			sc.docArena, aok = appendStoredFloat(sc.docArena, fv)
			if !aok {
				return 0, false
			}
			if pkSlot >= 0 {
				pkParts[pkSlot] = simpleMultiPKPart{
					kind:   smPKNumber,
					docOff: numStart,
					docLen: len(sc.docArena) - numStart,
				}
			}
			return next, true
		}
		if fv == 0 {
			tok = "0"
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
	return next, true
}

// parseSimpleMultiTSVector parses inline to_tsvector('<cfg>', '<text>') or to_tsvector('<text>').
func parseSimpleMultiTSVector(
	src string, i, si int,
	sc *simpleMultiInsertScratch,
	plan *simpleMultiInsertPlan,
	rowCount int,
) (int, bool, bool) {
	cKind := sc.colKind[si]
	pkSlot := sc.colPKSlot[si]
	next, mok := matchASCIIKeyword(src, i, "to_tsvector")
	if !mok || (cKind != smColTSVector && cKind != smColUntyped) || pkSlot >= 0 {
		return 0, false, false
	}
	next = skipASCIIWhitespace(src, next)
	if next >= len(src) || src[next] != '(' {
		return 0, false, false
	}
	next = skipASCIIWhitespace(src, next+1)
	arg1, a1Next, _, a1OK := scanSQLSingleQuoted(src, next, &sc.strBuf)
	if !a1OK {
		return 0, false, false
	}
	a1Next = skipASCIIWhitespace(src, a1Next)
	cfg := pgfts.ConfigEnglish
	textBytes := arg1
	if a1Next < len(src) && src[a1Next] == ',' {
		var cerr error
		cfg, cerr = pgfts.ParseConfig(byteview.String(arg1))
		if cerr != nil {
			return 0, false, false
		}
		a2Start := skipASCIIWhitespace(src, a1Next+1)
		var a2OK bool
		textBytes, a1Next, _, a2OK = scanSQLSingleQuoted(src, a2Start, &sc.strBuf)
		if !a2OK {
			return 0, false, false
		}
		a1Next = skipASCIIWhitespace(src, a1Next)
	}
	if a1Next >= len(src) || src[a1Next] != ')' {
		return 0, false, false
	}
	targetTSV := &sc.tsv
	hitIdxTSV := false
	if plan.idxTSVAllHit && si == plan.idxTSVColPos {
		targetTSV = &sc.tsvSlice[rowCount]
		hitIdxTSV = true
	}
	if !appendFormattedTSV(sc, targetTSV, cfg, textBytes) {
		return 0, false, false
	}
	return a1Next + 1, hitIdxTSV, true
}

func appendFormattedTSV(sc *simpleMultiInsertScratch, targetTSV *pgfts.TSVector, cfg pgfts.Config, textBytes []byte) bool {
	pgfts.ToTSVectorBytesInto(targetTSV, cfg, textBytes)
	sc.tsvFmtBuf = pgfts.FormatTSVectorAppend(sc.tsvFmtBuf[:0], targetTSV)
	var aok bool
	sc.docArena, aok = appendPlainOrEscapedJSONString(sc.docArena, sc.tsvFmtBuf, plainInsertText(sc.tsvFmtBuf))
	return aok
}

func appendSimpleMultiGeneratedTSV(sc *simpleMultiInsertScratch, plan *simpleMultiInsertPlan, rowCount int, genSrcBytes []byte, rowHasIdxTSV *bool) bool {
	targetTSV := &sc.tsv
	if plan.idxTSVAllHit && plan.idxTSVColPos == -1 {
		targetTSV = &sc.tsvSlice[rowCount]
		*rowHasIdxTSV = true
	}
	sc.docArena = append(sc.docArena, ',', '"')
	sc.docArena = append(sc.docArena, sc.genColName...)
	sc.docArena = append(sc.docArena, '"', ':')
	return appendFormattedTSV(sc, targetTSV, sc.genCfg, genSrcBytes)
}

func encodeSimpleMultiPrimaryKey(sc *simpleMultiInsertScratch, pkParts *[simpleMultiInsertMaxPKCols]simpleMultiPKPart, maxKeyBytes int) (int, int, bool) {
	keyStart := len(sc.keyArena)
	for pkIdx := range sc.pkCount {
		p := &pkParts[pkIdx]
		rem := maxKeyBytes - (len(sc.keyArena) - keyStart)
		if rem <= 0 {
			return 0, 0, false
		}
		switch p.kind {
		case smPKNumber:
			var kerr error
			var matchable bool
			sc.keyArena, matchable, kerr = appendBoundedPrimaryNumber(sc.keyArena, sc.docArena[p.docOff:p.docOff+p.docLen], rem)
			if kerr != nil || !matchable {
				return 0, 0, false
			}
		case smPKString:
			var kerr error
			var matchable bool
			sc.keyArena, matchable, kerr = appendBoundedPrimaryString(sc.keyArena, sc.pkRawBuf[p.rawOff:p.rawOff+p.rawLen], rem)
			if kerr != nil || !matchable {
				return 0, 0, false
			}
		case smPKBool:
			sc.keyArena, _ = orderedkey.AppendBool(sc.keyArena, p.boolVal, orderedkey.Ascending)
		default:
			return 0, 0, false
		}
	}
	keyLen := len(sc.keyArena) - keyStart
	if keyLen <= 0 || keyLen > maxKeyBytes {
		return 0, 0, false
	}
	return keyStart, keyLen, true
}

func ensureSliceLen[T any](dst []T, n int) []T {
	if cap(dst) < n {
		return make([]T, n)
	}
	return dst[:n]
}

func prepareSimpleMultiSeedsAndCheckDup(sc *simpleMultiInsertScratch, rowCount int) bool {
	// Build zero-alloc seedDocument & key slice views backed by arenas.
	sc.seeds = ensureSliceLen(sc.seeds, rowCount)
	sc.keyPtrs = ensureSliceLen(sc.keyPtrs, rowCount)
	sc.foundBuf = ensureSliceLen(sc.foundBuf, rowCount)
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
					return false
				}
			}
		}
		return true
	}
	if sc.seen == nil {
		sc.seen = bytemap.NewSet(rowCount)
	} else {
		sc.seen.Reserve(rowCount)
	}
	for r := range rowCount {
		if !sc.seen.AddString(sc.seeds[r].key) {
			return false
		}
	}
	return true
}

func checkNoExistingKeys(col *durable.Table, keys [][]byte, foundBuf []bool) (bool, error) {
	if err := col.LatestContainsKeys(keys, foundBuf); err != nil {
		return false, err
	}
	for _, found := range foundBuf {
		if found {
			return true, nil
		}
	}
	return false, nil
}

// commitSimpleMultiInsert holds the exclusive database lock only for batched
// existence check + single atomic durable PutBatch + bulk index update.
func commitSimpleMultiInsert(ctx context.Context, d *database, sc *simpleMultiInsertScratch, tableName string, plan *simpleMultiInsertPlan, rowCount int) (sqldriver.Result, bool, error) {
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, true, err
	}
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if d.closed || d.catalogNeedsSettleLocked() || d.layoutEpoch.Load() != plan.epoch ||
		d.tables.get(tableName) != plan.table {
		return nil, false, nil
	}
	t := plan.table
	var putErr error
	if t.collection == nil {
		matName := tableName
		if plan.hasUpper {
			matName = strings.Clone(tableName)
		}
		if _, putErr = d.materializeLocked(matName, sc.seeds); t.collection == nil {
			return nil, true, mapDurableUniqueConstraintError(putErr)
		}
	} else {
		hasDup, err := checkNoExistingKeys(t.collection, sc.keyPtrs, sc.foundBuf)
		if err != nil {
			return nil, true, err
		}
		if hasDup {
			return nil, false, nil
		}
		before := t.collection.LatestGeneration()
		putErr = putSeedsAtomic(t.collection, sc.seeds)
		if !collectionMutationPublished(t.collection, before, putErr) {
			return nil, true, mapDurableUniqueConstraintError(putErr)
		}
	}
	t.conflicts.recordSeeds(sc.seeds)
	if plan.hasPGFTS {
		sc.entries = ensureSliceLen(sc.entries, rowCount)
		sc.pubBuf = ensureSliceLen(sc.pubBuf, rowCount)
		sc.rowIdxs = ensureSliceLen(sc.rowIdxs, rowCount)
		for r := range rowCount {
			sc.entries[r] = durable.TypedInsertEntry{
				Key: sc.keyPtrs[r],
				Doc: sc.seeds[r].document,
			}
			sc.pubBuf[r] = true
			sc.rowIdxs[r] = r
		}
		d.pgftsOnPutNewTSVEntriesBatchLocked(tableName, t, sc.entries, sc.pubBuf, sc.rowIdxs, plan.idxTSVAllHit, plan.idxTSVColPath, sc.tsvSlice)
	}
	return affectedResult(int64(rowCount)), true, mapDurableUniqueConstraintError(putErr)
}
