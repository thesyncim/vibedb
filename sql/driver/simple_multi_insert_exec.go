package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (c *conn) tryExecSimpleMultiInsert(ctx context.Context, src string) (sqldriver.Result, bool, error) {
	if c == nil || c.db == nil || c.open || c.tx != nil || c.memory != nil ||
		c.activeRole != "" || c.clock.depth != 0 || c.pointRead != nil ||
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
	t := d.tables.get(tableName)
	if t == nil || t.meta == nil {
		d.mu.RUnlock()
		return nil, false, nil
	}
	if !sc.compileColumns(t.meta, nCols) {
		d.mu.RUnlock()
		return nil, false, nil
	}
	if c.clusterBinding(tableName) != nil {
		d.mu.RUnlock()
		return nil, false, nil
	}
	epoch := d.layoutEpoch.Load()
	limits, err := t.mutationLimits()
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
		d.tables.get(tableName) != t {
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
