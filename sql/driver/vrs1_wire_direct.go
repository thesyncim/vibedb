package driver

import (
	"context"
	"encoding/binary"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/fastconv"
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
)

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
	c.db.mu.RLock()
	t := c.db.tables[tableName]
	if t == nil || t.collection == nil || t.meta != vc.meta ||
		t.meta.isUnpopulatedMatView() || t.meta.isMaterializedView() {
		c.db.mu.RUnlock()
		return dst, 0, false, nil
	}
	col := t.collection
	idx, delta, ok := col.AttachedVRS1LiveWithDelta()
	c.db.mu.RUnlock()
	if !ok || delta != nil || idx == nil || !idx.MatchesTableState(col) {
		return dst, 0, false, nil
	}
	if vc.factCacheOwner != idx || len(vc.projCols) != width {
		if plan.shape != vrs1ShapeCountAll {
			if err := vc.ensureFactCache(idx); err != nil {
				return dst, 0, false, nil
			}
		}
	}

	baseLen := len(dst)
	switch plan.shape {
	case vrs1ShapeCountAll:
		if width != 1 {
			return dst, 0, false, nil
		}
		start := len(dst)
		dst = append(dst, 'D', 0, 0, 0, 0, 0, 1)
		dst, ok = appendPGDirectInt64(dst, int64(idx.RowCount), colOIDs[0], pgDirectFormatFor(formats, 0))
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
		return dst, 1, true, nil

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
			return dst, 0, true, nil
		}
		dst, ok = encodeVRS1CachedRowDirectPGv3(dst, vc.projCols, row, colOIDs, formats)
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
		flushedAny := false
		numRows := hi - lo
		projCols := vc.projCols
		for outRow := range numRows {
			if flush != nil && outRow > 0 && len(dst) >= pgDirectFlushThreshold {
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

func encodeVRS1CachedRowDirectPGv3(
	dst []byte,
	cols []*vrs1ColBuf,
	row int,
	colOIDs []int32,
	formats []int16,
) ([]byte, bool) {
	width := len(colOIDs)
	start := len(dst)
	dst = append(dst, 'D', 0, 0, 0, 0, byte(width>>8), byte(width))
	for i := range width {
		cb := cols[i]
		if cb == nil {
			dst = append(dst, 0xff, 0xff, 0xff, 0xff)
			continue
		}
		if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
			dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
			dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(rowLen))
	return dst, true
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
	r, ok, qErr := p.statement.tryExecVRS1Query(ctx, op.args)
	if !ok {
		_ = op.finish(nil)
		return dst, 0, false, nil
	}
	if qErr != nil {
		return dst, 0, true, p.fail(op.finish(qErr))
	}
	vr := r.(*vrs1Rows)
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
		start := len(dst)
		dst = append(dst, 'D', 0, 0, 0, 0, 0, 1)
		var ok bool
		dst, ok = appendPGDirectInt64(dst, r.countVal, colOIDs[0], pgDirectFormatFor(formats, 0))
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
		return dst, 1, true, nil
	}

	numRows := r.end - r.cur

	// Fast path 2: GROUP BY / scalar aggregate results.
	if r.isAgg {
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
			gi := r.groupOrder[pos]
			base := gi * r.numAggOutputs
			start := len(dst)
			dst = append(dst, 'D', 0, 0, 0, 0, byte(width>>8), byte(width))
			for i := range width {
				oid := colOIDs[i]
				fmtCode := pgDirectFormatFor(formats, i)
				if i >= r.numAggOutputs {
					dst = append(dst, 0xff, 0xff, 0xff, 0xff)
					continue
				}
				ao := r.plan.aggOutputs[i]
				var ok bool
				if ao.agg == sqlast.AggNone {
					k := &r.groupKeys[gi]
					if k.isNull {
						dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
						dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
					dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
						dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
						dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
			binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(rowLen))
		}
		return dst, int64(numRows), true, nil
	}

	// Fast path 3: Primary-key point lookup (1 row).
	if r.isPoint {
		start := len(dst)
		dst = append(dst, 'D', 0, 0, 0, 0, byte(width>>8), byte(width))
		for i := range width {
			if i >= len(r.plan.colKinds) || r.pointNul[i] {
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(rowLen))
		return dst, 1, true, nil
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

		start := len(dst)
		dst = append(dst, 'D', 0, 0, 0, 0, byte(width>>8), byte(width))
		for i := range width {
			oid := colOIDs[i]
			fmtCode := pgDirectFormatFor(formats, i)
			var ok bool
			if r.lateMat && r.lateMask[i] {
				if r.lateNuls[i][pos] {
					dst = append(dst, 0xff, 0xff, 0xff, 0xff)
					continue
				}
				switch r.plan.colKinds[i] {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					dst, ok = appendPGDirectInt64(dst, r.lateInts[i][pos], oid, fmtCode)
				case durable.TypedColText:
					dst, ok = appendPGDirectText(dst, r.lateTxts[i][pos], oid, fmtCode)
				default:
					dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
				continue
			}
			if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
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
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(rowLen))
	}
	return dst, int64(numRows), true, nil
}

func appendPGDirectInt64(dst []byte, v int64, oid int32, format int16) ([]byte, bool) {
	switch oid {
	case pgDirectOIDInt8:
		if format == 1 {
			return binary.BigEndian.AppendUint64(append(dst, 0, 0, 0, 8), uint64(v)), true
		}
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = fastconv.AppendInt64(dst, v)
		binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
		return dst, true
	case pgDirectOIDInt4:
		if v != int64(int32(v)) {
			return dst, false
		}
		if format == 1 {
			return append(dst, 0, 0, 0, 4, byte(v>>24), byte(v>>16), byte(v>>8), byte(v)), true
		}
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = fastconv.AppendInt64(dst, v)
		binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
		return dst, true
	case pgDirectOIDInt2:
		if v != int64(int16(v)) {
			return dst, false
		}
		if format == 1 {
			return append(dst, 0, 0, 0, 2, byte(v>>8), byte(v)), true
		}
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = fastconv.AppendInt64(dst, v)
		binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
		return dst, true
	case pgDirectOIDFloat8:
		if format == 1 {
			return binary.BigEndian.AppendUint64(append(dst, 0, 0, 0, 8), math.Float64bits(float64(v))), true
		}
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = fastconv.AppendInt64(dst, v)
		binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
		return dst, true
	case pgDirectOIDJSON:
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = fastconv.AppendInt64(dst, v)
		binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
		return dst, true
	default:
		return dst, false
	}
}

func appendPGDirectFloat64(dst []byte, v float64, oid int32, format int16) ([]byte, bool) {
	switch oid {
	case pgDirectOIDFloat8:
		if format == 1 {
			return binary.BigEndian.AppendUint64(append(dst, 0, 0, 0, 8), math.Float64bits(v)), true
		}
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = appendPGFloat8Text(dst, v)
		binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
		return dst, true
	case pgDirectOIDJSON:
		// Decline oidJSON float64 so exact trailing-zero JSON spelling (e.g.
		// "125.00") is preserved verbatim by the fallback path.
		return dst, false
	default:
		return dst, false
	}
}

// appendPGFloat8Text matches pgwire.appendFloat8Text byte-for-byte.
func appendPGFloat8Text(dst []byte, v float64) []byte {
	switch abs := math.Abs(v); {
	case v != v:
		return append(dst, "NaN"...)
	case abs > math.MaxFloat64:
		if v < 0 {
			dst = append(dst, '-')
		}
		return append(dst, "Infinity"...)
	case abs >= 1e-4 && abs < 1e15 || abs == 0:
		return strconv.AppendFloat(dst, v, 'f', -1, 64)
	default:
		return strconv.AppendFloat(dst, v, 'e', -1, 64)
	}
}

func appendPGDirectBool(dst []byte, v bool, oid int32, format int16) ([]byte, bool) {
	switch oid {
	case pgDirectOIDBool:
		b := byte(0)
		if v {
			b = 1
		}
		if format == 0 {
			b = "ft"[b]
		}
		return append(dst, 0, 0, 0, 1, b), true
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
		dst = binary.BigEndian.AppendUint32(dst, uint32(len(text)))
		return append(dst, text...), true
	case pgDirectOIDJSON:
		for _, b := range text {
			if b < 0x20 || b >= 0x80 || b == '"' || b == '\\' {
				return dst, false
			}
		}
		dst = binary.BigEndian.AppendUint32(dst, uint32(len(text)+2))
		dst = append(dst, '"')
		dst = append(dst, text...)
		return append(dst, '"'), true
	default:
		return dst, false
	}
}
