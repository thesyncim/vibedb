package driver

import (
	"bytes"
	"context"
	"encoding/hex"
	"math"
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pgv3enc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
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
)

const (
	pgDirectMaxDataRowBytes = 16 << 20
	pgDirectFlushThreshold  = 1 << 16
	// Flush at half of pgwire's retainedBuffer (64 KiB) so appending a row
	// never grows cap(w.buf) past 64 KiB and drops the scratch buffer.
	pgDirectFlushAt = pgDirectFlushThreshold >> 1
)

// resolveTableColWaitFree returns the live *durable.Table and immutable
// *tableMeta for tableName using the wait-free layoutEpoch cache when valid.
// Falls back to db.mu.RLock on cold cache or after a DDL epoch bump.
func (vc *stmtVRS1Cache) resolveTableColWaitFree(db *database, tableName string) (*durable.Table, *tableMeta, bool) {
	if !db.closedAtomic.Load() {
		if curEpoch := db.layoutEpoch.Load(); curEpoch != nil && curEpoch == vc.cachedLayoutEpoch && vc.cachedCol != nil && vc.meta != nil {
			return vc.cachedCol, vc.meta, true
		}
	}
	db.mu.RLock()
	curEpoch := db.layoutEpoch.Load()
	t := db.tables[tableName]
	if t == nil || t.collection == nil || t.meta != vc.meta ||
		t.meta.isUnpopulatedMatView() || t.meta.isMaterializedView() {
		db.mu.RUnlock()
		return nil, nil, false
	}
	col := t.collection
	meta := t.meta
	db.mu.RUnlock()
	if curEpoch != nil {
		vc.cachedLayoutEpoch = curEpoch
		vc.cachedCol = col
	}
	return col, meta, true
}

// resolveLiveVRS1Clean returns the live, delta-free VRS1 index for tableName.
//
// Wait-free fast path: when db is open and db.layoutEpoch matches the epoch
// captured under db.mu.RLock alongside vc.cachedCol, skip db.mu.RLock and the
// db.tables map lookup completely to eliminate 16-core rwlock cache-line
// ping-pong. AttachedVRS1LiveWithDelta reads only immutable/atomic fields
// (attachedVRS1, visibleState, storeID, primaryUnifiedOverlay.bucketCount,
// logicalCut) and Database.Close sets closedAtomic without clearing
// primaryUnifiedOverlay or visibleState.
func (vc *stmtVRS1Cache) resolveLiveVRS1Clean(db *database, tableName string) (*durable.Table, *durable.TableVRS1Index, bool) {
	col, _, ok := vc.resolveTableColWaitFree(db, tableName)
	if !ok {
		return nil, nil, false
	}
	idx, delta, ok := col.AttachedVRS1LiveWithDelta()
	if !ok || delta != nil || idx == nil {
		return nil, nil, false
	}
	return col, idx, true
}

// WriteDirectPGv3Int64 is the fused fast path for prepared idle VRS1
// COUNT(*), PointPK, and RangePK SELECT statements whose parameters are
// already parsed into stack int64s. It bypasses beginCall, bindValues,
// coerceArgs, []any, vrs1RowsPool, query.Cell, and binary search (via O(1)
// dense monotonic PK lookup when available).
//
// Returns handled=false (with dst restored and no bytes flushed) whenever any
// precondition is not met, including cold caches, active delta overlays, or
// unsupported OIDs/values.
func (p *Prepared) WriteDirectPGv3Int64(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	params [2]int64,
	paramCount int,
	flush func([]byte) error,
) (written []byte, rows int64, handled bool, err error) {
	if p == nil || p.backend != nil || p.session == nil || p.session.conn == nil ||
		p.closed || p.statement == nil {
		return dst, 0, false, nil
	}
	s := p.statement
	c := p.session.conn
	if p.session.state != SessionIdle || p.session.current != nil ||
		c.tx != nil || c.inExplicitTransaction() || c.clock.depth != 0 ||
		c.pointRead != nil || s.mutationCTE || s.mutation != nil ||
		s.explain || s.referencesGraph || s.tempOp || s.hasTempDep ||
		s.portal != nil || s.outputProcedure() != nil || s.views != nil ||
		c.exec.Options.Graph != nil ||
		(c.db != nil && c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() != 0) {
		return dst, 0, false, nil
	}
	vc := s.vrs1Cache
	if vc == nil || !vc.eligible || s.tree == nil || s.tree.Kind != sqlast.KindSelect ||
		s.tree.Select == nil || len(s.tree.Select.From) != 1 ||
		s.tree.Select.From[0].Kind != sqlast.RelationTable {
		return dst, 0, false, nil
	}
	plan := vc.plan
	if plan.shape != vrs1ShapePointPK && plan.shape != vrs1ShapeRangePK && plan.shape != vrs1ShapeCountAll {
		return dst, 0, false, nil
	}
	width := len(colOIDs)
	if width == 0 || width > 1664 || width != len(plan.outHeaders) {
		return dst, 0, false, nil
	}
	if len(formats) != 0 && len(formats) != 1 && len(formats) != width {
		return dst, 0, false, nil
	}
	if 2+4*width > pgDirectMaxDataRowBytes {
		return dst, 0, false, nil
	}
	var anyFallible bool
	for i := range width {
		switch colOIDs[i] {
		case pgDirectOIDBool, pgDirectOIDInt8, pgDirectOIDFloat8,
			pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName, pgDirectOIDBPChar:
		case pgDirectOIDInt2, pgDirectOIDInt4, pgDirectOIDJSON:
			anyFallible = true
		default:
			return dst, 0, false, nil
		}
		f := pgDirectFormatFor(formats, i)
		if f != 0 && f != 1 {
			return dst, 0, false, nil
		}
	}
	if err := s.checkPositionalArgumentCount(paramCount); err != nil {
		return dst, 0, false, nil
	}
	if err := c.usable(ctx); err != nil {
		return dst, 0, false, nil
	}
	if c.open {
		return dst, 0, false, nil
	}
	if err := s.checkRBAC(); err != nil {
		return dst, 0, false, nil
	}
	if err := contextCheckpoint(ctx); err != nil {
		return dst, 0, true, err
	}

	tableName := s.tree.Select.From[0].Name
	col, meta, ok := vc.resolveTableColWaitFree(c.db, tableName)
	if !ok {
		return dst, 0, false, nil
	}
	baseLen := len(dst)
	if plan.shape == vrs1ShapeCountAll {
		if width != 1 {
			return dst, 0, false, nil
		}
		n := col.Len()
		if n > uint64(math.MaxInt64) {
			return dst, 0, false, nil
		}
		dst, start := pgv3enc.BeginDataRow(dst, 1)
		dst, ok = appendPGDirectInt64(dst, int64(n), colOIDs[0], pgDirectFormatFor(formats, 0))
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
		return pgv3enc.FinishDataRow(dst, start), 1, true, nil
	}
	var lp *durable.VRS1LivePatch
	idx, delta, liveOK := col.AttachedVRS1LiveWithDelta()
	if !liveOK || delta != nil || idx == nil || !idx.MatchesTableState(col) {
		// Check wait-free live patch overlay before falling back to AppendRaw.
		if plan.shape == vrs1ShapePointPK && vc.livePatchOwner != nil && vc.livePatch != nil && vc.livePatch.CoversTable(col) {
			idx = vc.livePatchOwner
			lp = vc.livePatch
		} else if plan.shape == vrs1ShapePointPK {
			return vc.writePointPKFromRawDirectPGv3(dst, col, meta, colOIDs, formats, params, paramCount)
		} else {
			return dst, 0, false, nil
		}
	} else {
		// Refresh stmt-local live-patch pointer if a patch layer exists on clean idx.
		if vc.livePatchOwner != idx {
			vc.livePatchOwner = idx
			vc.livePatch = idx.LivePatch()
		}
		if lpCur := vc.livePatch; lpCur != nil && !lpCur.IsInvalidated() {
			lp = lpCur
		}
	}
	if vc.factCacheOwner != idx || len(vc.projCols) != width {
		if plan.shape == vrs1ShapePointPK {
			fcOK, fcErr := vc.tryEnsureFactCache(idx)
			if fcErr != nil || !fcOK {
				return vc.writePointPKFromRawDirectPGv3(dst, col, meta, colOIDs, formats, params, paramCount)
			}
		} else if err := vc.ensureFactCache(idx); err != nil {
			return dst, 0, false, nil
		}
	}

	switch plan.shape {
	case vrs1ShapePointPK:
		pkVal, ok1 := extractVRS1Int64OperandRaw(plan.pkOp1, params, paramCount)
		if !ok1 || idx.PKCol < 0 {
			return dst, 0, false, nil
		}
		var row int
		var found bool
		if vc.ensureDensePK(idx) {
			row, found = vc.lookupDensePK(pkVal)
		} else {
			var lerr error
			row, found, lerr = idx.LookupInt64Key(pkVal)
			if lerr != nil {
				return dst, 0, false, nil
			}
		}
		if !found {
			if lp != nil && lp.HasInsertedOutsideDense() {
				return vc.writePointPKFromRawDirectPGv3(dst, col, meta, colOIDs, formats, params, paramCount)
			}
			return dst, 0, true, nil
		}
		if lp != nil && (lp.IsInvalidated() || lp.IsRowMutated(row)) {
			return vc.writePointPKFromRawDirectPGv3(dst, col, meta, colOIDs, formats, params, paramCount)
		}
		if wf := vc.ensureWireFrameEntry(idx, colOIDs, formats); wf != nil {
			var wfOK bool
			dst, wfOK = wf.encodeRow(dst, row, lp)
			if wfOK {
				return dst, 1, true, nil
			}
			dst = dst[:baseLen]
		}
		if lp != nil {
			dst, ok = encodeVRS1CachedRowLivePatchDirectPGv3(dst, vc.projCols, plan.projCols, row, lp, colOIDs, formats)
		} else {
			dst, ok = encodeVRS1CachedRowDirectPGv3(dst, vc.projCols, row, colOIDs, formats)
		}
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
		return dst, 1, true, nil

	case vrs1ShapeRangePK:
		loVal, ok1 := extractVRS1Int64OperandRaw(plan.pkOp1, params, paramCount)
		hiVal, ok2 := extractVRS1Int64OperandRaw(plan.pkOp2, params, paramCount)
		if !ok1 || !ok2 || idx.PKCol < 0 {
			return dst, 0, false, nil
		}
		var lo, hi int
		if vc.ensureDensePK(idx) {
			lo, hi = vc.lookupDensePKRange(loVal, hiVal)
		} else {
			var lerr error
			lo, hi, lerr = idx.LookupInt64Range(loVal, hiVal)
			if lerr != nil {
				return dst, 0, false, nil
			}
		}
		if lo >= hi {
			return dst, 0, true, nil
		}
		reverseSeq := plan.hasOrder && plan.orderDesc
		if lp == nil {
			if wf := vc.ensureWireFrameEntry(idx, colOIDs, formats); wf != nil {
				if !reverseSeq {
					return wf.encodeRange(dst, lo, hi, flush)
				}
				flushedAny := false
				numRows := hi - lo
				for outRow := range numRows {
					if flush != nil && outRow > 0 && len(dst) >= pgDirectFlushAt {
						if ferr := flush(dst); ferr != nil {
							return dst[:0], int64(outRow), true, ferr
						}
						dst = dst[:0]
						flushedAny = true
					}
					row := hi - 1 - outRow
					var wfOK bool
					dst, wfOK = wf.encodeRow(dst, row, nil)
					if !wfOK {
						if !flushedAny {
							return dst[:baseLen], 0, false, nil
						}
						return dst, int64(outRow), false, nil
					}
				}
				return dst, int64(numRows), true, nil
			}
		}
		flushedAny := false
		numRows := hi - lo
		projCols := vc.projCols
		for outRow := range numRows {
			if flush != nil && outRow > 0 && len(dst) >= pgDirectFlushAt {
				if anyFallible {
					return dst[:baseLen], 0, false, nil
				}
				if ferr := flush(dst); ferr != nil {
					return dst[:0], int64(outRow), true, ferr
				}
				dst = dst[:0]
				flushedAny = true
			}
			row := lo + outRow
			if reverseSeq {
				row = hi - 1 - outRow
			}
			rowStart := len(dst)
			dst, ok = encodeVRS1CachedRowDirectPGv3(dst, projCols, row, colOIDs, formats)
			if !ok {
				if !flushedAny {
					return dst[:baseLen], 0, false, nil
				}
				return dst[:rowStart], int64(outRow), false, nil
			}
		}
		return dst, int64(numRows), true, nil
	default:
		return dst, 0, false, nil
	}
}

func extractVRS1Int64OperandRaw(op sqlast.Operand, params [2]int64, paramCount int) (int64, bool) {
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= paramCount {
			return 0, false
		}
		return params[op.Ordinal], true
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(op.Text, 10, 64)
		return v, err == nil
	default:
		return 0, false
	}
}

const dirtyJSONMaxProjCols = 32

type dirtyJSONSpan struct {
	start int
	end   int
	set   bool
}

// writePointPKFromRawDirectPGv3 serves single-column integer PK point lookups
// directly from durable.Table.AppendRaw when VRS1 is dirty, superseded, or
// absent. It stays MVCC-exact across primaryUnifiedOverlay and VCC1 stripes,
// encodes PGv3 DataRow frames straight into dst, and allocates zero bytes when
// warm.
func (vc *stmtVRS1Cache) writePointPKFromRawDirectPGv3(
	dst []byte,
	col *durable.Table,
	meta *tableMeta,
	colOIDs []int32,
	formats []int16,
	params [2]int64,
	paramCount int,
) ([]byte, int64, bool, error) {
	width := len(colOIDs)
	plan := vc.plan
	if width == 0 || width > dirtyJSONMaxProjCols ||
		vc.pkCol < 0 || meta == nil || meta.Columnar || meta.Schema == nil ||
		meta.PrimaryKey == "" || len(meta.PrimaryKeys) != 0 ||
		len(plan.projCols) != width || len(plan.colKinds) != width {
		return dst, 0, false, nil
	}
	pkVal, ok1 := extractVRS1Int64OperandRaw(plan.pkOp1, params, paramCount)
	if !ok1 {
		return dst, 0, false, nil
	}
	for i := range width {
		ord := plan.projCols[i]
		if ord < 0 || ord >= len(vc.colNames) || vc.colNames[ord] == "" {
			return dst, 0, false, nil
		}
	}

	var numBuf [32]byte
	var keyBuf [48]byte
	numBytes := strconv.AppendInt(numBuf[:0], pkVal, 10)
	keySize, sizeOK := orderedkey.NumberEncodedSize(numBytes)
	if !sizeOK || keySize > len(keyBuf) {
		return dst, 0, false, nil
	}
	key, keyOK := orderedkey.AppendNumber(keyBuf[:0], numBytes, orderedkey.Ascending)
	if !keyOK {
		return dst, 0, false, nil
	}

	raw, found, rawErr := col.AppendRaw(vc.dirtyRawBuf[:0], key)
	vc.dirtyRawBuf = raw
	if rawErr != nil {
		return dst, 0, false, nil
	}
	if !found {
		return dst, 0, true, nil
	}

	// Native O(1) VRT1 binary decode path (zero JSON scanning or unescaping).
	if len(raw) >= 4 && raw[0] == 'V' && raw[1] == 'R' && raw[2] == 'T' && raw[3] == '1' {
		return vc.encodeVRT1RowDirectPGv3(dst, raw, colOIDs, formats)
	}

	var spans [dirtyJSONMaxProjCols]dirtyJSONSpan
	if !scanFlatJSONProjectedSpans(raw, vc.colNames, plan.projCols, spans[:width]) {
		return dst, 0, false, nil
	}

	baseLen := len(dst)
	dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		sp := spans[i]
		if !sp.set {
			dst = pgv3enc.AppendNull(dst)
			continue
		}
		tok := raw[sp.start:sp.end]
		if len(tok) == 4 && tok[0] == 'n' && tok[1] == 'u' && tok[2] == 'l' && tok[3] == 'l' {
			dst = pgv3enc.AppendNull(dst)
			continue
		}
		oid := colOIDs[i]
		fmtCode := pgDirectFormatFor(formats, i)
		var encOK bool
		switch plan.colKinds[i] {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			iv, iok := parseExactInt64JSON(tok)
			if !iok {
				return dst[:baseLen], 0, false, nil
			}
			dst, encOK = appendPGDirectInt64(dst, iv, oid, fmtCode)
		case durable.TypedColFloat64:
			if tok[0] == '"' {
				return dst[:baseLen], 0, false, nil
			}
			fv, ferr := strconv.ParseFloat(string(tok), 64)
			if ferr != nil {
				return dst[:baseLen], 0, false, nil
			}
			dst, encOK = appendPGDirectFloat64(dst, fv, oid, fmtCode)
		case durable.TypedColBool:
			if len(tok) == 4 && tok[0] == 't' && tok[1] == 'r' && tok[2] == 'u' && tok[3] == 'e' {
				dst, encOK = appendPGDirectBool(dst, true, oid, fmtCode)
			} else if len(tok) == 5 && tok[0] == 'f' && tok[1] == 'a' && tok[2] == 'l' && tok[3] == 's' && tok[4] == 'e' {
				dst, encOK = appendPGDirectBool(dst, false, oid, fmtCode)
			} else {
				return dst[:baseLen], 0, false, nil
			}
		case durable.TypedColText:
			if len(tok) < 2 || tok[0] != '"' || tok[len(tok)-1] != '"' {
				return dst[:baseLen], 0, false, nil
			}
			inner := tok[1 : len(tok)-1]
			if bytes.IndexByte(inner, '\\') < 0 {
				dst, encOK = appendPGDirectText(dst, inner, oid, fmtCode)
			} else {
				unescaped, uok := unescapeJSONStringBytes(vc.dirtyTextBuf[:0], tok)
				vc.dirtyTextBuf = unescaped
				if !uok {
					return dst[:baseLen], 0, false, nil
				}
				dst, encOK = appendPGDirectText(dst, unescaped, oid, fmtCode)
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

func skipFlatJSONWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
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

// scanFlatJSONProjectedSpans performs a single zero-alloc pass over a flat
// JSON object and records token spans for the projected columns. Returns false
// on nested values, escaped keys, or malformed JSON so callers fail closed.
func scanFlatJSONProjectedSpans(raw []byte, colNames []string, projCols []int, out []dirtyJSONSpan) bool {
	i := skipFlatJSONWS(raw, 0)
	if i >= len(raw) || raw[i] != '{' {
		return false
	}
	i = skipFlatJSONWS(raw, i+1)
	if i < len(raw) && raw[i] == '}' {
		i = skipFlatJSONWS(raw, i+1)
		return i == len(raw)
	}
	for {
		keyEnd, keyEsc, ok := scanJSONStringEnd(raw, i)
		if !ok || keyEsc {
			return false
		}
		key := raw[i+1 : keyEnd-1]
		i = skipFlatJSONWS(raw, keyEnd)
		if i >= len(raw) || raw[i] != ':' {
			return false
		}
		i = skipFlatJSONWS(raw, i+1)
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
			return false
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
		for p, ord := range projCols {
			if string(key) == colNames[ord] {
				out[p] = dirtyJSONSpan{start: valStart, end: valEnd, set: true}
			}
		}
		i = skipFlatJSONWS(raw, valEnd)
		if i >= len(raw) {
			return false
		}
		if raw[i] == ',' {
			i = skipFlatJSONWS(raw, i+1)
			continue
		}
		if raw[i] == '}' {
			i = skipFlatJSONWS(raw, i+1)
			return i == len(raw)
		}
		return false
	}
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

const (
	wireFrameMaxRows       = 65536
	wireFrameMaxArenaBytes = 8 << 20
	wireFrameMaxEntries    = 16
)

// vrs1WireFrameEntry stores pre-encoded PGv3 DataRow bytes for every row of an
// immutable TableVRS1Index projection so clean PointPK reads become a single
// append/copy (~5 ns/row, 0 allocs) and live-patched int64 reads only re-encode
// the patched field(s) between immutable pre-encoded column spans.
type vrs1WireFrameEntry struct {
	owner     *durable.TableVRS1Index
	width     int
	projCols  []int
	colKinds  []durable.TypedColumnKind
	colOIDs   []int32
	formats   []int16
	frameOffs []uint32 // len = rowCount + 1
	colOffs   []uint32 // len = rowCount * width; byte offset from row start to col payload length prefix
	frames    []byte
	failed    bool
}

func (e *vrs1WireFrameEntry) matches(idx *durable.TableVRS1Index, projCols []int, colOIDs []int32, formats []int16) bool {
	if e == nil || e.owner != idx || e.width != len(colOIDs) || len(e.projCols) != len(projCols) {
		return false
	}
	for i := range projCols {
		if e.projCols[i] != projCols[i] || e.colOIDs[i] != colOIDs[i] || e.formats[i] != pgDirectFormatFor(formats, i) {
			return false
		}
	}
	return true
}

// encodeRange appends pre-encoded PGv3 DataRow frames for sorted rows
// [lo, hi) into dst in one contiguous copy when the span fits within a single
// buffer, or in chunked contiguous copies across flush calls when larger.
func (e *vrs1WireFrameEntry) encodeRange(
	dst []byte,
	lo, hi int,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	if e == nil || lo < 0 || hi <= lo || hi >= len(e.frameOffs) {
		return dst, 0, false, nil
	}
	totalStart := int(e.frameOffs[lo])
	totalEnd := int(e.frameOffs[hi])
	spanLen := totalEnd - totalStart
	if spanLen < 0 || totalEnd > len(e.frames) {
		return dst, 0, false, nil
	}
	if flush == nil || (spanLen <= pgDirectFlushAt && (len(dst)+spanLen <= cap(dst) || cap(dst) < pgDirectFlushAt)) {
		return append(dst, e.frames[totalStart:totalEnd]...), int64(hi - lo), true, nil
	}
	baseLen := len(dst)
	flushedAny := false
	emitted := int64(0)
	cur := lo
	for cur < hi {
		curStart := int(e.frameOffs[cur])
		avail := cap(dst) - len(dst)
		if avail > pgDirectFlushAt {
			avail = pgDirectFlushAt
		}
		rowLen := int(e.frameOffs[cur+1]) - curStart
		if len(dst) > 0 && rowLen > avail {
			if ferr := flush(dst); ferr != nil {
				if !flushedAny {
					return dst[:baseLen], 0, false, ferr
				}
				return dst[:0], emitted, true, ferr
			}
			dst = dst[:0]
			flushedAny = true
			avail = pgDirectFlushAt
		}
		if cap(dst) >= pgDirectFlushAt && len(dst)+rowLen > cap(dst) {
			// Cannot fit even one row inside fixed-cap inline buffer without growing.
			if ferr := flush(dst); ferr != nil {
				if !flushedAny {
					return dst[:baseLen], 0, false, ferr
				}
				return dst[:0], emitted, true, ferr
			}
			dst = dst[:0]
			flushedAny = true
			avail = pgDirectFlushAt
		}
		chunkLimit := curStart + max(avail, rowLen)
		if avail < pgDirectFlushAt && cap(dst) < pgDirectFlushAt {
			chunkLimit = curStart + max(pgDirectFlushAt, rowLen)
		}
		end := cur + 1
		for end < hi && int(e.frameOffs[end+1]) <= chunkLimit {
			end++
		}
		chunkEnd := int(e.frameOffs[end])
		dst = append(dst, e.frames[curStart:chunkEnd]...)
		emitted += int64(end - cur)
		cur = end
	}
	return dst, emitted, true, nil
}

func (e *vrs1WireFrameEntry) encodeRow(dst []byte, row int, lp *durable.VRS1LivePatch) ([]byte, bool) {
	if row < 0 || row+1 >= len(e.frameOffs) {
		return dst, false
	}
	fStart := e.frameOffs[row]
	fEnd := e.frameOffs[row+1]
	rowFrame := e.frames[fStart:fEnd]

	// Fast check: no live-patched projected int64 column -> single copy().
	anyLive := false
	if lp != nil {
		for i := range e.width {
			k := e.colKinds[i]
			if (k == durable.TypedColInt64 || k == durable.TypedColTimestamp) && lp.HasLiveColumn(e.projCols[i]) {
				anyLive = true
				break
			}
		}
	}
	if !anyLive {
		return append(dst, rowFrame...), true
	}

	// Partial patch: copy immutable column chunks and substitute live int64 field(s).
	baseLen := len(dst)
	outStart := len(dst)
	colBase := row * e.width
	// Copy 'D' + 4B len placeholder + 2B col count (7 bytes).
	dst = append(dst, rowFrame[:7]...)
	prev := uint32(7)
	for i := range e.width {
		cStart := e.colOffs[colBase+i]
		cEnd := uint32(len(rowFrame))
		if i+1 < e.width {
			cEnd = e.colOffs[colBase+i+1]
		}
		k := e.colKinds[i]
		if (k == durable.TypedColInt64 || k == durable.TypedColTimestamp) && lp.HasLiveColumn(e.projCols[i]) {
			lv, ok := lp.ReadLivePointRowInt64(row, e.projCols[i])
			if !ok {
				return dst[:baseLen], false
			}
			if cStart > prev {
				dst = append(dst, rowFrame[prev:cStart]...)
			}
			var encOK bool
			dst, encOK = appendPGDirectInt64(dst, lv, e.colOIDs[i], e.formats[i])
			if !encOK {
				return dst[:baseLen], false
			}
			prev = cEnd
		}
	}
	if int(prev) < len(rowFrame) {
		dst = append(dst, rowFrame[prev:]...)
	}
	rowLen := len(dst) - outStart - 1
	if rowLen > pgDirectMaxDataRowBytes {
		return dst[:baseLen], false
	}
	return pgv3enc.FinishDataRow(dst, outStart), true
}

var (
	vrs1WireFrameMu      sync.RWMutex
	vrs1WireFrameBuildMu sync.Mutex
	vrs1WireFrameCache   []*vrs1WireFrameEntry
)

func newVRS1WireFrameFailed(
	idx *durable.TableVRS1Index,
	projCols []int,
	colOIDs []int32,
	formats []int16,
) *vrs1WireFrameEntry {
	width := len(colOIDs)
	resolvedFmts := make([]int16, width)
	for i := range width {
		resolvedFmts[i] = pgDirectFormatFor(formats, i)
	}
	projCopy := make([]int, len(projCols))
	copy(projCopy, projCols)
	oidCopy := make([]int32, width)
	copy(oidCopy, colOIDs)
	return &vrs1WireFrameEntry{
		owner:    idx,
		width:    width,
		projCols: projCopy,
		colOIDs:  oidCopy,
		formats:  resolvedFmts,
		failed:   true,
	}
}

// tryEnsureFactCache warms vc.projCols without blocking siblings behind
// fc.buildMu when another goroutine is already decoding a cold column.
func (vc *stmtVRS1Cache) tryEnsureFactCache(idx *durable.TableVRS1Index) (bool, error) {
	if vc.factCacheOwner == idx && vc.factCache != nil && len(vc.projCols) == len(vc.plan.projCols) {
		return true, nil
	}
	fc := getOrBuildVRS1FactCache(idx)
	n := len(vc.plan.projCols)
	if cap(vc.projCols) < n {
		vc.projCols = make([]*vrs1ColBuf, n)
	} else {
		vc.projCols = vc.projCols[:n]
	}
	for i, col := range vc.plan.projCols {
		cb, ok, err := fc.getColTry(col, vc.plan.colKinds[i])
		if err != nil {
			vc.factCacheOwner = nil
			vc.factCache = nil
			clear(vc.projCols)
			return false, err
		}
		if !ok {
			vc.factCacheOwner = nil
			vc.factCache = nil
			clear(vc.projCols)
			return false, nil
		}
		vc.projCols[i] = cb
	}
	vc.factCache = fc
	vc.factCacheOwner = idx
	vc.densePKChecked = false
	vc.densePK = false
	vc.densePKMin = 0
	vc.densePKCount = 0
	vc.cellOwner = nil
	vc.cellCols = vc.cellCols[:0]
	vc.cellRawArena = vc.cellRawArena[:0]
	vc.cellTextArena = vc.cellTextArena[:0]
	return true, nil
}

func (vc *stmtVRS1Cache) ensureWireFrameEntry(idx *durable.TableVRS1Index, colOIDs []int32, formats []int16) *vrs1WireFrameEntry {
	plan := vc.plan
	if idx == nil || idx.RowCount <= 0 || idx.RowCount > wireFrameMaxRows || len(colOIDs) == 0 || len(colOIDs) != len(plan.projCols) {
		return nil
	}
	if vc.wfOwner == idx && vc.wfEntry.matches(idx, plan.projCols, colOIDs, formats) {
		if vc.wfEntry.failed {
			return nil
		}
		return vc.wfEntry
	}
	// Check shared global cache so 16 connections share one read-only byte arena.
	vrs1WireFrameMu.RLock()
	for _, e := range vrs1WireFrameCache {
		if e.matches(idx, plan.projCols, colOIDs, formats) {
			vrs1WireFrameMu.RUnlock()
			vc.wfOwner = idx
			vc.wfEntry = e
			if e.failed {
				return nil
			}
			return e
		}
	}
	vrs1WireFrameMu.RUnlock()

	// Singleflight non-blocking build: if another connection is already
	// materializing a shared wire-frame entry, return nil immediately so this
	// caller encodes directly from the cached VRS1 columns without piling up
	// 16 duplicate multi-megabyte builds.
	if !vrs1WireFrameBuildMu.TryLock() {
		return nil
	}
	defer vrs1WireFrameBuildMu.Unlock()
	vrs1WireFrameMu.RLock()
	for _, e := range vrs1WireFrameCache {
		if e.matches(idx, plan.projCols, colOIDs, formats) {
			vrs1WireFrameMu.RUnlock()
			vc.wfOwner = idx
			vc.wfEntry = e
			if e.failed {
				return nil
			}
			return e
		}
	}
	vrs1WireFrameMu.RUnlock()

	built := buildVRS1WireFrameEntry(idx, vc.projCols, plan.projCols, plan.colKinds, colOIDs, formats)
	if built == nil {
		// Negative-cache deterministic build declines (e.g., >8 MiB arena or
		// unencodable row value) so warm queries never retry and allocate.
		built = newVRS1WireFrameFailed(idx, plan.projCols, colOIDs, formats)
	}
	vrs1WireFrameMu.Lock()
	for _, e := range vrs1WireFrameCache {
		if e.matches(idx, plan.projCols, colOIDs, formats) {
			vrs1WireFrameMu.Unlock()
			vc.wfOwner = idx
			vc.wfEntry = e
			if e.failed {
				return nil
			}
			return e
		}
	}
	if len(vrs1WireFrameCache) >= wireFrameMaxEntries {
		copy(vrs1WireFrameCache, vrs1WireFrameCache[1:])
		vrs1WireFrameCache[len(vrs1WireFrameCache)-1] = built
	} else {
		vrs1WireFrameCache = append(vrs1WireFrameCache, built)
	}
	vrs1WireFrameMu.Unlock()
	vc.wfOwner = idx
	vc.wfEntry = built
	if built.failed {
		return nil
	}
	return built
}

func buildVRS1WireFrameEntry(
	idx *durable.TableVRS1Index,
	cols []*vrs1ColBuf,
	projCols []int,
	colKinds []durable.TypedColumnKind,
	colOIDs []int32,
	formats []int16,
) *vrs1WireFrameEntry {
	width := len(colOIDs)
	nRows := idx.RowCount
	if len(cols) != width || len(projCols) != width || len(colKinds) != width {
		return nil
	}
	resolvedFmts := make([]int16, width)
	for i := range width {
		resolvedFmts[i] = pgDirectFormatFor(formats, i)
	}
	frameOffs := make([]uint32, nRows+1)
	colOffs := make([]uint32, nRows*width)
	frames := make([]byte, 0, min(nRows*64, wireFrameMaxArenaBytes))
	for r := range nRows {
		rowStart := len(frames)
		frameOffs[r] = uint32(rowStart)
		var start int
		frames, start = pgv3enc.BeginDataRow(frames, uint16(width))
		colBase := r * width
		for i := range width {
			colOffs[colBase+i] = uint32(len(frames) - rowStart)
			cb := cols[i]
			if cb == nil || (len(cb.nulls) != 0 && (cb.nulls[r>>3]&(1<<(uint(r)&7))) != 0) {
				frames = pgv3enc.AppendNull(frames)
				continue
			}
			var ok bool
			switch cb.kind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				frames, ok = appendPGDirectInt64(frames, cb.ints[r], colOIDs[i], resolvedFmts[i])
			case durable.TypedColFloat64:
				frames, ok = appendPGDirectFloat64(frames, cb.floats[r], colOIDs[i], resolvedFmts[i])
			case durable.TypedColBool:
				frames, ok = appendPGDirectBool(frames, cb.bools[r], colOIDs[i], resolvedFmts[i])
			case durable.TypedColText:
				frames, ok = appendPGDirectText(frames, cb.tSpans[r], colOIDs[i], resolvedFmts[i])
			default:
				frames = pgv3enc.AppendNull(frames)
				ok = true
			}
			if !ok {
				return nil
			}
		}
		if len(frames)-start-1 > pgDirectMaxDataRowBytes {
			return nil
		}
		frames = pgv3enc.FinishDataRow(frames, start)
		if len(frames) > wireFrameMaxArenaBytes {
			return nil
		}
	}
	frameOffs[nRows] = uint32(len(frames))
	// Trim spare capacity so the shared arena retains only exact bytes.
	if cap(frames) > len(frames)+len(frames)/8 {
		trimmed := make([]byte, len(frames))
		copy(trimmed, frames)
		frames = trimmed
	}
	projCopy := make([]int, width)
	copy(projCopy, projCols)
	kindCopy := make([]durable.TypedColumnKind, width)
	copy(kindCopy, colKinds)
	oidCopy := make([]int32, width)
	copy(oidCopy, colOIDs)
	return &vrs1WireFrameEntry{
		owner:     idx,
		width:     width,
		projCols:  projCopy,
		colKinds:  kindCopy,
		colOIDs:   oidCopy,
		formats:   resolvedFmts,
		frameOffs: frameOffs,
		colOffs:   colOffs,
		frames:    frames,
	}
}

func encodeVRS1CachedRowLivePatchDirectPGv3(
	dst []byte,
	cols []*vrs1ColBuf,
	projCols []int,
	row int,
	lp *durable.VRS1LivePatch,
	colOIDs []int32,
	formats []int16,
) ([]byte, bool) {
	width := len(colOIDs)
	dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		cb := cols[i]
		if cb == nil {
			dst = pgv3enc.AppendNull(dst)
			continue
		}
		if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
			dst = pgv3enc.AppendNull(dst)
			continue
		}
		oid := colOIDs[i]
		fmtCode := pgDirectFormatFor(formats, i)
		var ok bool
		switch cb.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			iv := cb.ints[row]
			if lv, lok := lp.ReadLivePointRowInt64(row, projCols[i]); lok {
				iv = lv
			}
			dst, ok = appendPGDirectInt64(dst, iv, oid, fmtCode)
		case durable.TypedColFloat64:
			dst, ok = appendPGDirectFloat64(dst, cb.floats[row], oid, fmtCode)
		case durable.TypedColBool:
			dst, ok = appendPGDirectBool(dst, cb.bools[row], oid, fmtCode)
		case durable.TypedColText:
			dst, ok = appendPGDirectText(dst, cb.tSpans[row], oid, fmtCode)
		default:
			dst = pgv3enc.AppendNull(dst)
			ok = true
		}
		if !ok {
			return dst[:start], false
		}
	}
	rowLen := len(dst) - start - 1
	if rowLen > pgDirectMaxDataRowBytes {
		return dst[:start], false
	}
	return pgv3enc.FinishDataRow(dst, start), true
}

func encodeVRS1CachedRowDirectPGv3(
	dst []byte,
	cols []*vrs1ColBuf,
	row int,
	colOIDs []int32,
	formats []int16,
) ([]byte, bool) {
	width := len(colOIDs)
	dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		cb := cols[i]
		if cb == nil {
			dst = pgv3enc.AppendNull(dst)
			continue
		}
		if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
			dst = pgv3enc.AppendNull(dst)
			continue
		}
		oid := colOIDs[i]
		fmtCode := pgDirectFormatFor(formats, i)
		var ok bool
		switch cb.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			dst, ok = appendPGDirectInt64(dst, cb.ints[row], oid, fmtCode)
		case durable.TypedColFloat64:
			dst, ok = appendPGDirectFloat64(dst, cb.floats[row], oid, fmtCode)
		case durable.TypedColBool:
			dst, ok = appendPGDirectBool(dst, cb.bools[row], oid, fmtCode)
		case durable.TypedColText:
			dst, ok = appendPGDirectText(dst, cb.tSpans[row], oid, fmtCode)
		default:
			dst = pgv3enc.AppendNull(dst)
			ok = true
		}
		if !ok {
			return dst[:start], false
		}
	}
	rowLen := len(dst) - start - 1
	if rowLen > pgDirectMaxDataRowBytes {
		return dst[:start], false
	}
	return pgv3enc.FinishDataRow(dst, start), true
}

// WriteDirectPGv3 executes an eligible idle VRS1 SELECT and appends standard
// PostgreSQL v3 DataRow ('D') frames straight into dst, bypassing
// fastQueryResult, query.Cell materialization, and cursor iteration.
//
// Returns handled=false (with dst restored to its original length and no bytes
// flushed) whenever the statement, session state, column OIDs, format codes,
// or encountered values require the standard row encoder.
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
	width := len(colOIDs)
	if width == 0 || width > 1664 {
		return dst, 0, false, nil
	}
	if len(formats) != 0 && len(formats) != 1 && len(formats) != width {
		return dst, 0, false, nil
	}
	if 2+4*width > pgDirectMaxDataRowBytes {
		return dst, 0, false, nil
	}
	var anyFallible bool
	for i := range width {
		switch colOIDs[i] {
		case pgDirectOIDBool, pgDirectOIDInt8, pgDirectOIDFloat8,
			pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName, pgDirectOIDBPChar:
		case pgDirectOIDInt2, pgDirectOIDInt4, pgDirectOIDJSON:
			anyFallible = true
		default:
			return dst, 0, false, nil
		}
		f := pgDirectFormatFor(formats, i)
		if f != 0 && f != 1 {
			return dst, 0, false, nil
		}
	}

	if err := p.usable(); err != nil {
		return dst, 0, true, p.fail(err)
	}
	if !p.ReturnsRows() {
		return dst, 0, false, nil
	}
	op, err := p.beginCall(ctx, args, false)
	if err != nil {
		return dst, 0, true, p.fail(err)
	}
	if w, n, pHandled, pErr := p.tryWriteDirectPGv3Pipeline(ctx, dst, colOIDs, formats, op.args, flush); pHandled || pErr != nil {
		if pErr != nil {
			return w, n, true, p.fail(op.finish(pErr))
		}
		if err := op.finish(nil); err != nil {
			return w, n, true, p.fail(err)
		}
		return w, n, true, nil
	}
	r, ok, qErr := p.statement.tryExecVRS1Query(ctx, op.args)
	if !ok {
		_ = op.finish(nil)
		return dst, 0, false, nil
	}
	if qErr != nil {
		return dst, 0, true, p.fail(op.finish(qErr))
	}
	vr := r.(*vrs1Rows)
	warmIdx := vr.idx
	warmShape := vr.plan.shape
	warmVC := p.statement.vrs1Cache
	baseLen := len(dst)
	dst, rows, ok, err = encodeVRS1RowsDirectPGv3(dst, vr, colOIDs, formats, anyFallible, flush)
	vr.releaseToPool()
	if err != nil {
		return dst, rows, true, p.fail(op.finish(err))
	}
	if !ok {
		_ = op.finish(nil)
		return dst[:baseLen], 0, false, nil
	}
	if err := op.finish(nil); err != nil {
		return dst, rows, true, p.fail(err)
	}
	// Pre-warm shared fact-column and wire-frame caches on cold PointPK/RangePK
	// executions so subsequent concurrent bursts hit pre-encoded frames from
	// op=0 without triggering a multi-millisecond rebuild inside the hot window.
	if warmVC != nil && warmIdx != nil &&
		(warmShape == vrs1ShapePointPK || warmShape == vrs1ShapeRangePK) &&
		warmIdx.RowCount > 0 && warmIdx.RowCount <= wireFrameMaxRows &&
		(warmVC.factCacheOwner != warmIdx || warmVC.wfOwner != warmIdx) {
		if fcOK, fcErr := warmVC.tryEnsureFactCache(warmIdx); fcErr == nil && fcOK {
			_ = warmVC.ensureWireFrameEntry(warmIdx, colOIDs, formats)
		}
	}
	return dst, rows, true, nil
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

func encodeVRS1RowsDirectPGv3(
	dst []byte,
	r *vrs1Rows,
	colOIDs []int32,
	formats []int16,
	anyFallible bool,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	if r.closed || r.cur >= r.end {
		return dst, 0, true, nil
	}
	width := len(colOIDs)
	headers := r.plan.outHeaders
	if len(headers) != width {
		return dst, 0, false, nil
	}
	baseLen := len(dst)
	flushedAny := false

	// Fast path 1: SELECT COUNT(*)
	if r.plan.shape == vrs1ShapeCountAll {
		if width != 1 {
			return dst, 0, false, nil
		}
		dst, start := pgv3enc.BeginDataRow(dst, 1)
		var ok bool
		dst, ok = appendPGDirectInt64(dst, r.countVal, colOIDs[0], pgDirectFormatFor(formats, 0))
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
		return pgv3enc.FinishDataRow(dst, start), 1, true, nil
	}

	numRows := r.end - r.cur

	// Fast path 2: GROUP BY / scalar aggregate results.
	if r.isAgg {
		for outRow := range numRows {
			if flush != nil && outRow > 0 && len(dst) >= pgDirectFlushAt {
				if anyFallible {
					return dst[:baseLen], 0, false, nil
				}
				if err := flush(dst); err != nil {
					return dst[:0], int64(outRow), true, err
				}
				dst = dst[:0]
				flushedAny = true
			}
			pos := r.cur + outRow
			gi := r.groupOrder[pos]
			base := gi * r.numAggOutputs
			var start int
			dst, start = pgv3enc.BeginDataRow(dst, uint16(width))
			for i := range width {
				oid := colOIDs[i]
				fmtCode := pgDirectFormatFor(formats, i)
				if i >= r.numAggOutputs {
					dst = pgv3enc.AppendNull(dst)
					continue
				}
				ao := r.plan.aggOutputs[i]
				var ok bool
				if ao.agg == sqlast.AggNone {
					k := &r.groupKeys[gi]
					if k.isNull {
						dst = pgv3enc.AppendNull(dst)
						continue
					}
					switch r.plan.groupKind {
					case durable.TypedColInt64, durable.TypedColTimestamp:
						dst, ok = appendPGDirectInt64(dst, k.i64, oid, fmtCode)
					case durable.TypedColFloat64:
						dst, ok = appendPGDirectFloat64(dst, k.f64, oid, fmtCode)
					case durable.TypedColBool:
						dst, ok = appendPGDirectBool(dst, k.bol, oid, fmtCode)
					case durable.TypedColText:
						dst, ok = appendPGDirectText(dst, r.groupTextArena[k.tOff:k.tOff+k.tLen], oid, fmtCode)
					default:
						dst = pgv3enc.AppendNull(dst)
						ok = true
					}
					if !ok {
						if !flushedAny {
							return dst[:baseLen], 0, false, nil
						}
						return dst[:start], int64(outRow), false, nil
					}
					continue
				}
				acc := &r.groupAggs[base+i]
				if ao.agg == sqlast.AggCount {
					dst, ok = appendPGDirectInt64(dst, acc.count, oid, fmtCode)
					if !ok {
						if !flushedAny {
							return dst[:baseLen], 0, false, nil
						}
						return dst[:start], int64(outRow), false, nil
					}
					continue
				}
				if !acc.hasVal {
					dst = pgv3enc.AppendNull(dst)
					continue
				}
				switch ao.agg {
				case sqlast.AggSum:
					if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
						dst, ok = appendPGDirectInt64(dst, acc.sumI64, oid, fmtCode)
					} else {
						dst, ok = appendPGDirectFloat64(dst, acc.sumF64, oid, fmtCode)
					}
				case sqlast.AggAvg:
					if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
						dst, ok = appendPGDirectFloat64(dst, float64(acc.sumI64)/float64(acc.count), oid, fmtCode)
					} else {
						dst, ok = appendPGDirectFloat64(dst, acc.sumF64/float64(acc.count), oid, fmtCode)
					}
				case sqlast.AggMin:
					switch ao.colKind {
					case durable.TypedColInt64, durable.TypedColTimestamp:
						dst, ok = appendPGDirectInt64(dst, acc.minI64, oid, fmtCode)
					case durable.TypedColFloat64:
						dst, ok = appendPGDirectFloat64(dst, acc.minF64, oid, fmtCode)
					case durable.TypedColBool:
						dst, ok = appendPGDirectBool(dst, acc.minBol, oid, fmtCode)
					case durable.TypedColText:
						dst, ok = appendPGDirectText(dst, r.groupTextArena[acc.minOff:acc.minOff+acc.minLen], oid, fmtCode)
					default:
						dst = pgv3enc.AppendNull(dst)
						ok = true
					}
				case sqlast.AggMax:
					switch ao.colKind {
					case durable.TypedColInt64, durable.TypedColTimestamp:
						dst, ok = appendPGDirectInt64(dst, acc.maxI64, oid, fmtCode)
					case durable.TypedColFloat64:
						dst, ok = appendPGDirectFloat64(dst, acc.maxF64, oid, fmtCode)
					case durable.TypedColBool:
						dst, ok = appendPGDirectBool(dst, acc.maxBol, oid, fmtCode)
					case durable.TypedColText:
						dst, ok = appendPGDirectText(dst, r.groupTextArena[acc.maxOff:acc.maxOff+acc.maxLen], oid, fmtCode)
					default:
						dst = pgv3enc.AppendNull(dst)
						ok = true
					}
				default:
					return dst[:baseLen], 0, false, nil
				}
				if !ok {
					if !flushedAny {
						return dst[:baseLen], 0, false, nil
					}
					return dst[:start], int64(outRow), false, nil
				}
			}
			rowLen := len(dst) - start - 1
			if rowLen > pgDirectMaxDataRowBytes {
				return dst[:baseLen], 0, false, nil
			}
			dst = pgv3enc.FinishDataRow(dst, start)
		}
		return dst, int64(numRows), true, nil
	}

	// Fast path 3: Primary-key point lookup (1 row).
	if r.isPoint {
		dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
		for i := range width {
			if i >= len(r.plan.colKinds) || r.pointNul[i] {
				dst = pgv3enc.AppendNull(dst)
				continue
			}
			var ok bool
			oid := colOIDs[i]
			fmtCode := pgDirectFormatFor(formats, i)
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dst, ok = appendPGDirectInt64(dst, r.pointInt[i], oid, fmtCode)
			case durable.TypedColFloat64:
				dst, ok = appendPGDirectFloat64(dst, r.pointFlt[i], oid, fmtCode)
			case durable.TypedColBool:
				dst, ok = appendPGDirectBool(dst, r.pointBol[i], oid, fmtCode)
			case durable.TypedColText:
				dst, ok = appendPGDirectText(dst, r.pointTxt[i], oid, fmtCode)
			default:
				dst = pgv3enc.AppendNull(dst)
				ok = true
			}
			if !ok {
				return dst[:baseLen], 0, false, nil
			}
		}
		rowLen := len(dst) - start - 1
		if rowLen > pgDirectMaxDataRowBytes {
			return dst[:baseLen], 0, false, nil
		}
		return pgv3enc.FinishDataRow(dst, start), 1, true, nil
	}

	// Fast path 4: Range, scan, filter-scan, and ORDER BY LIMIT K rows.
	var colBufs [16]*vrs1ColBuf
	var colSlice []*vrs1ColBuf
	if width <= len(colBufs) {
		colSlice = colBufs[:width]
	} else {
		colSlice = make([]*vrs1ColBuf, width)
	}
	useCached := len(r.cachedCols) == width && !r.reverseSeq && !r.useRowList && !r.lateMat
	for i := range width {
		if useCached {
			colSlice[i] = r.cachedCols[i]
		} else if i < len(r.cachedCols) {
			colSlice[i] = r.cachedCols[i]
		} else if i < len(r.cols) {
			colSlice[i] = &r.cols[i]
		}
	}

	for outRow := range numRows {
		if flush != nil && outRow > 0 && len(dst) >= pgDirectFlushThreshold {
			if anyFallible {
				return dst[:baseLen], 0, false, nil
			}
			if err := flush(dst); err != nil {
				return dst[:0], int64(outRow), true, err
			}
			dst = dst[:0]
			flushedAny = true
		}
		pos := r.cur + outRow
		if r.reverseSeq {
			pos = r.end - 1 - outRow
		}
		row := pos
		if !r.reverseSeq && r.useRowList {
			row = r.rowList[pos]
		}

		var start int
		dst, start = pgv3enc.BeginDataRow(dst, uint16(width))
		for i := range width {
			oid := colOIDs[i]
			fmtCode := pgDirectFormatFor(formats, i)
			var ok bool
			if r.lateMat && r.lateMask[i] {
				if r.lateNuls[i][pos] {
					dst = pgv3enc.AppendNull(dst)
					continue
				}
				switch r.plan.colKinds[i] {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					dst, ok = appendPGDirectInt64(dst, r.lateInts[i][pos], oid, fmtCode)
				case durable.TypedColText:
					dst, ok = appendPGDirectText(dst, r.lateTxts[i][pos], oid, fmtCode)
				default:
					dst = pgv3enc.AppendNull(dst)
					ok = true
				}
				if !ok {
					if !flushedAny {
						return dst[:baseLen], 0, false, nil
					}
					return dst[:start], int64(outRow), false, nil
				}
				continue
			}
			cb := colSlice[i]
			if cb == nil {
				dst = pgv3enc.AppendNull(dst)
				continue
			}
			if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
				dst = pgv3enc.AppendNull(dst)
				continue
			}
			switch cb.kind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dst, ok = appendPGDirectInt64(dst, cb.ints[row], oid, fmtCode)
			case durable.TypedColFloat64:
				dst, ok = appendPGDirectFloat64(dst, cb.floats[row], oid, fmtCode)
			case durable.TypedColBool:
				dst, ok = appendPGDirectBool(dst, cb.bools[row], oid, fmtCode)
			case durable.TypedColText:
				dst, ok = appendPGDirectText(dst, cb.tSpans[row], oid, fmtCode)
			default:
				dst = pgv3enc.AppendNull(dst)
				ok = true
			}
			if !ok {
				if !flushedAny {
					return dst[:baseLen], 0, false, nil
				}
				return dst[:start], int64(outRow), false, nil
			}
		}
		rowLen := len(dst) - start - 1
		if rowLen > pgDirectMaxDataRowBytes {
			return dst[:baseLen], 0, false, nil
		}
		dst = pgv3enc.FinishDataRow(dst, start)
	}
	return dst, int64(numRows), true, nil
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

func appendPGDirectText(dst, text []byte, oid int32, _ int16) ([]byte, bool) {
	switch oid {
	case pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName, pgDirectOIDBPChar:
		return pgv3enc.AppendBytes(dst, text), true
	case pgDirectOIDJSON:
		for _, b := range text {
			if b < 0x20 || b >= 0x80 || b == '"' || b == '\\' {
				return dst, false
			}
		}
		n := uint32(len(text) + 2)
		dst = append(dst, byte(n>>24), byte(n>>16), byte(n>>8), byte(n), '"')
		dst = append(dst, text...)
		return append(dst, '"'), true
	default:
		return dst, false
	}
}

type vrs1WireBuildBuf struct {
	nodes    [exprjit.MaxOps]exprjit.Node
	wireCols [exprjit.MaxCols]exprjit.PipelineWireCol
}

var vrs1WireBuildPool = sync.Pool{
	New: func() any { return new(vrs1WireBuildBuf) },
}

// bindVRS1SimplePreds binds ExprCompare, ExprBetween, and ExprIsNull predicates
// over int64/timestamp/float64 columns without touching vrs1RowsPool.
func bindVRS1SimplePreds(preds []vrs1Pred, args []any, dst []vrs1BoundPred) (out []vrs1BoundPred, alwaysNone bool, ok bool) {
	out = dst[:0]
	for i := range preds {
		pr := &preds[i]
		if pr.kind != durable.TypedColInt64 && pr.kind != durable.TypedColTimestamp && pr.kind != durable.TypedColFloat64 {
			return nil, false, false
		}
		bp := vrs1BoundPred{
			col:      pr.col,
			kind:     pr.kind,
			exprKind: pr.exprKind,
			op:       pr.op,
			negated:  pr.negated,
		}
		switch pr.exprKind {
		case sqlast.ExprIsNull:
			out = append(out, bp)
		case sqlast.ExprCompare:
			if vrs1OperandIsNull(pr.val1, args) {
				return out, true, true
			}
			var vOK bool
			if pr.kind == durable.TypedColFloat64 {
				bp.f1, vOK = extractVRS1Float64Operand(pr.val1, args)
			} else {
				bp.i1, vOK = extractVRS1Int64Operand(pr.val1, args)
			}
			if !vOK {
				return nil, false, false
			}
			out = append(out, bp)
		case sqlast.ExprBetween:
			if vrs1OperandIsNull(pr.val1, args) || vrs1OperandIsNull(pr.val2, args) {
				return out, true, true
			}
			var ok1, ok2 bool
			if pr.kind == durable.TypedColFloat64 {
				bp.f1, ok1 = extractVRS1Float64Operand(pr.val1, args)
				bp.f2, ok2 = extractVRS1Float64Operand(pr.val2, args)
			} else {
				bp.i1, ok1 = extractVRS1Int64Operand(pr.val1, args)
				bp.i2, ok2 = extractVRS1Int64Operand(pr.val2, args)
			}
			if !ok1 || !ok2 {
				return nil, false, false
			}
			out = append(out, bp)
		default:
			return nil, false, false
		}
	}
	return out, false, true
}

// tryWriteDirectPGv3Pipeline executes eligible clean VRS1 filter-scan SELECTs
// directly through exprjit.CompiledPipeline(PipelineSinkDirectPGv3), bypassing
// vrs1RowsPool, r.rowList, and query.Cell materialization. Returns handled=false
// with zero bytes flushed whenever any precondition is not satisfied.
func (p *Prepared) tryWriteDirectPGv3Pipeline(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	args []any,
	flush func([]byte) error,
) (written []byte, rows int64, handled bool, err error) {
	s := p.statement
	c := p.session.conn
	vc := s.vrs1Cache
	if vc == nil || !vc.eligible || s.tree == nil || s.tree.Kind != sqlast.KindSelect ||
		s.tree.Select == nil || len(s.tree.Select.From) != 1 ||
		s.tree.Select.From[0].Kind != sqlast.RelationTable ||
		s.mutationCTE || s.mutation != nil || s.explain || s.referencesGraph ||
		s.tempOp || s.hasTempDep || s.portal != nil || s.outputProcedure() != nil ||
		s.views != nil || c.tx != nil || c.inExplicitTransaction() || c.clock.depth != 0 ||
		c.exec.Options.Graph != nil ||
		(c.db != nil && c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() != 0) {
		return dst, 0, false, nil
	}
	plan := vc.plan
	if plan.shape != vrs1ShapeFilterScan || plan.hasOrder || plan.hasLimit || plan.hasGroupBy || len(plan.preds) == 0 {
		return dst, 0, false, nil
	}
	width := len(colOIDs)
	if width == 0 || width > exprjit.MaxCols || width != len(plan.projCols) || len(plan.preds) > vrs1MaxInlinePreds {
		return dst, 0, false, nil
	}
	// Verify every projected column has a lossless 1:1 PGv3 wire encoding in PipelineSinkDirectPGv3.
	var wireKinds [exprjit.MaxCols]exprjit.PipelineWireColKind
	for i := range width {
		oid := colOIDs[i]
		kind := plan.colKinds[i]
		switch kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			if oid != pgDirectOIDInt8 {
				return dst, 0, false, nil
			}
			wireKinds[i] = exprjit.WireColInt64
		case durable.TypedColFloat64:
			if oid != pgDirectOIDFloat8 {
				return dst, 0, false, nil
			}
			wireKinds[i] = exprjit.WireColFloat64
		case durable.TypedColText:
			switch oid {
			case pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName, pgDirectOIDBPChar:
				wireKinds[i] = exprjit.WireColBytes
			default:
				return dst, 0, false, nil
			}
		default:
			return dst, 0, false, nil
		}
	}

	if err := contextCheckpoint(ctx); err != nil {
		return dst, 0, true, err
	}

	tableName := s.tree.Select.From[0].Name
	col, idx, ok := vc.resolveLiveVRS1Clean(c.db, tableName)
	if !ok || idx.RowCount < vrs1JITMinRows || !idx.MatchesTableState(col) {
		return dst, 0, false, nil
	}

	var stackPreds [vrs1MaxInlinePreds]vrs1BoundPred
	preds, alwaysNone, ok := bindVRS1SimplePreds(plan.preds, args, stackPreds[:0])
	if !ok {
		return dst, 0, false, nil
	}
	if alwaysNone {
		return dst, 0, true, nil
	}

	wb := vrs1WireBuildPool.Get().(*vrs1WireBuildBuf)
	defer vrs1WireBuildPool.Put(wb)

	var colSlotMap [exprjit.MaxCols]int
	var filterSlotCount int
	nodes, filterNode, ok := vrs1CompileFilterDAG(preds, wb.nodes[:0], &colSlotMap, &filterSlotCount)
	if !ok || filterNode < 0 {
		return dst, 0, false, nil
	}
	slotCount := filterSlotCount

	// Register projected wire columns; placing text columns at sIdx >= filterSlotCount
	// keeps Program.NumCols strictly over filter columns (int64/float64).
	wireColsBuf := &wb.wireCols
	var slotKinds [exprjit.MaxCols]durable.TypedColumnKind
	for sIdx := range filterSlotCount {
		for _, pr := range preds {
			if pr.col == colSlotMap[sIdx] {
				slotKinds[sIdx] = pr.kind
				break
			}
		}
	}
	addWireSlot := func(tCol int, kind durable.TypedColumnKind) (int, bool) {
		for sIdx := range slotCount {
			if colSlotMap[sIdx] == tCol {
				return sIdx, true
			}
		}
		if slotCount >= exprjit.MaxCols {
			return 0, false
		}
		sIdx := slotCount
		colSlotMap[sIdx] = tCol
		slotKinds[sIdx] = kind
		slotCount++
		return sIdx, true
	}
	for i := range width {
		sIdx, sOK := addWireSlot(plan.projCols[i], plan.colKinds[i])
		if !sOK {
			return dst, 0, false, nil
		}
		wireColsBuf[i] = exprjit.PipelineWireCol{
			ColIdx: sIdx,
			Kind:   wireKinds[i],
			Binary: pgDirectFormatFor(formats, i) == 1,
		}
	}
	wireCols := wireColsBuf[:width]

	// Bind all cached column slices (zero decode/copy on warm runs).
	var pCols exprjit.PipelineCols
	pCols.RowCount = idx.RowCount
	for sIdx := range slotCount {
		cb, nw, _, cerr := vc.ensureCachedWorkCol(idx, colSlotMap[sIdx], slotKinds[sIdx])
		if cerr != nil {
			return dst, 0, false, nil
		}
		switch slotKinds[sIdx] {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			pCols.Cols[sIdx] = cb.ints
		case durable.TypedColFloat64:
			pCols.F64Cols[sIdx] = cb.floats
		case durable.TypedColText:
			pCols.BytesCols[sIdx] = cb.tSpans
		default:
			return dst, 0, false, nil
		}
		if len(nw) != 0 {
			pCols.ColNulls[sIdx] = nw
		}
	}

	prog := exprjit.Program{
		Nodes:      nodes,
		NumCols:    filterSlotCount,
		FilterNode: filterNode,
		ValueNode:  -1,
		GroupCol:   -1,
	}
	fp := vrs1PipelineFingerprint(&prog, exprjit.PipelineSinkDirectPGv3, wireCols)
	pipeCP := lookupVRS1PipelineFast(fp)
	cached := true
	if pipeCP == nil {
		spec := exprjit.PipelineSpec{
			NumCols:    filterSlotCount,
			Nodes:      nodes,
			FilterNode: filterNode,
			ValueNode:  -1,
			GroupCol:   -1,
			Sink:       exprjit.PipelineSinkDirectPGv3,
			WireCols:   wireCols,
		}
		var perr error
		pipeCP, cached, perr = lookupOrCompileVRS1Pipeline(spec, fp)
		if perr != nil {
			return dst, 0, false, nil
		}
	}
	if !cached {
		defer pipeCP.Release()
	}

	sc := getVRS1PipelineScratch()
	defer putVRS1PipelineScratch(sc)

	baseLen := len(dst)
	if flush == nil || idx.RowCount <= 1024 {
		pRes, perr := pipeCP.ExecInto(sc, &pCols, nil, dst)
		if perr != nil {
			return dst[:baseLen], 0, false, nil
		}
		return pRes.Wire, int64(pRes.WireRows), true, nil
	}

	// Stream in 1,024-row word-aligned morsels so flush keeps cap(dst) bounded <= 64 KiB.
	const streamChunk = 1024
	var totalRows int64
	flushedAny := false
	curDst := dst
	for off := 0; off < idx.RowCount; off += streamChunk {
		if flushedAny || len(curDst) >= pgDirectFlushAt {
			if len(curDst) >= pgDirectFlushAt {
				if ferr := flush(curDst); ferr != nil {
					return curDst[:0], totalRows, true, ferr
				}
				curDst = curDst[:0]
				flushedAny = true
			}
		}
		end := min(off+streamChunk, idx.RowCount)
		wOff := off >> 6
		wEnd := (end + 63) >> 6
		var sub exprjit.PipelineCols
		sub.RowCount = end - off
		for sIdx := range slotCount {
			if pCols.Cols[sIdx] != nil {
				sub.Cols[sIdx] = pCols.Cols[sIdx][off:end]
			}
			if pCols.F64Cols[sIdx] != nil {
				sub.F64Cols[sIdx] = pCols.F64Cols[sIdx][off:end]
			}
			if pCols.BytesCols[sIdx] != nil {
				sub.BytesCols[sIdx] = pCols.BytesCols[sIdx][off:end]
			}
			if len(pCols.ColNulls[sIdx]) != 0 {
				sub.ColNulls[sIdx] = pCols.ColNulls[sIdx][wOff:wEnd]
			}
		}
		pRes, perr := pipeCP.ExecInto(sc, &sub, nil, curDst)
		if perr != nil {
			if !flushedAny {
				return dst[:baseLen], 0, false, nil
			}
			return curDst, totalRows, true, perr
		}
		curDst = pRes.Wire
		totalRows += int64(pRes.WireRows)
	}
	return curDst, totalRows, true, nil
}
