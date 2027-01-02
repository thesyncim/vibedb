package driver

import (
	"context"
	"time"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func validateDurableColumnarWireShape(colOIDs []int32, formats []int16) (anyFallible, hasNumeric, ok bool) {
	width := len(colOIDs)
	if width == 0 || width > 1664 || (len(formats) != 0 && len(formats) != 1 && len(formats) != width) || 2+4*width > pgDirectMaxDataRowBytes {
		return false, false, false
	}
	for i := range width {
		f := pgDirectFormatFor(formats, i)
		if f != 0 && f != 1 {
			return false, false, false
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
		case pgDirectOIDNumeric:
			if f != 0 {
				return false, true, false
			}
			anyFallible = true
			hasNumeric = true
		case pgDirectOIDDate:
			if f != 0 {
				return false, true, false
			}
			hasNumeric = true
		case pgDirectOIDTimestamp, pgDirectOIDTimestamptz:
			if f == 1 {
				anyFallible = true
			}
			hasNumeric = true
		default:
			return false, false, false
		}
	}
	return anyFallible, hasNumeric, true
}

func (p *Prepared) checkDurableColumnarIdleSelect(
	ctx context.Context, colOIDs []int32, formats []int16, nArgs int,
) (anyFallible, ok bool, err error) {
	var hasNumeric bool
	anyFallible, hasNumeric, ok = validateDurableColumnarWireShape(colOIDs, formats)
	if !ok {
		return false, false, nil
	}
	s, c := p.statement, p.session.conn
	if !hasNumeric && s.computed == nil {
		return p.checkDirectDurableIdleSelect(ctx, colOIDs, formats, nArgs, false)
	}
	if !s.directIdleEligible || c.db == nil || c.tx != nil || c.inExplicitTransaction() || c.clock.depth != 0 ||
		c.pointExecution() != nil || s.outputProcedure() != nil ||
		c.exec.Options.Graph != nil ||
		(c.db.routines != nil && c.db.routines.Count() != 0) {
		return false, false, nil
	}
	if (s.computed != nil && !computedAllTemporalFoldable(s.computed)) || nArgs != s.NumInput() {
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

func (p *Prepared) writeDurableColumnarDirectPGv3(
	ctx context.Context, dst []byte, colOIDs []int32, formats []int16, args []any, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	anyFallible, ok, cerr := p.checkDurableColumnarIdleSelect(ctx, colOIDs, formats, len(args))
	if cerr != nil {
		return dst, 0, true, cerr
	}
	if !ok {
		return dst, 0, false, nil
	}
	s := p.statement
	baseLen := len(dst)
	for attempt := range 2 {
		sc := s.directColumnarScan()
		if sc == nil {
			return dst[:baseLen], 0, false, nil
		}
		out, n, handled, werr := p.execDurableColumnarScan(ctx, s, sc, dst[:baseLen], colOIDs, formats, args, anyFallible, flush)
		if handled || werr != nil || attempt == 1 || !sc.arrayNeedsReplan {
			return out, n, handled, werr
		}
	}
	return dst[:baseLen], 0, false, nil
}

func (sc *directColumnarScan) execPointLookup(
	s *stmt, dst []byte, colOIDs []int32, formats []int16, args []any,
) ([]byte, int64, bool, error) {
	pt := sc.point
	if len(colOIDs) != len(pt.plan.projPos) {
		return dst, 0, false, nil
	}
	if sc.limit != nil {
		lim, okL := resolveDurableIntArg(s, sc.limit, args)
		if !okL || lim < 0 {
			return dst, 0, false, nil
		}
		if lim == 0 {
			return dst, 0, true, nil
		}
	}
	var keyBuf [256]byte
	var key []byte
	if pt.paramIdx >= 0 {
		if pt.paramIdx >= len(args) {
			return dst, 0, false, nil
		}
		var match, keyOK bool
		key, match, keyOK = appendOrderedPrimaryScalarKey(keyBuf[:0], pt.pkType, args[pt.paramIdx], pt.maxKeyBytes)
		if !keyOK {
			return dst, 0, false, nil
		}
		if !match {
			return dst, 0, true, nil
		}
	} else {
		key = pt.literalKey
	}
	status, pErr := pt.plan.lookup(sc.table, key)
	if pErr != nil {
		return dst, 0, false, nil
	}
	switch status {
	case durable.PointAbsent:
		return dst, 0, true, nil
	case durable.PointHit:
		out, encOK := appendColumnarBatchRowPGv3(dst, &pt.plan.batch, pt.plan.projPos, colOIDs, formats)
		if !encOK {
			return dst, 0, false, nil
		}
		return out, 1, true, nil
	default:
		return dst, 0, false, nil
	}
}

func (p *Prepared) execDurableColumnarScan(
	ctx context.Context, s *stmt, sc *directColumnarScan, dst []byte, colOIDs []int32, formats []int16, args []any,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	if sc.distinctOn != nil {
		if len(sc.distinctOn.nowBinds) > 0 {
			sc.curNowMicros = resolveDurableNowMicros(ctx, p.session.conn)
		}
		return sc.execDistinctOn(ctx, dst, colOIDs, formats, args, anyFallible, flush)
	}
	if sc.groupBy != nil {
		if len(sc.groupBy.nowBinds) > 0 {
			sc.curNowMicros = resolveDurableNowMicros(ctx, p.session.conn)
		}
		return sc.execGroupBy(ctx, dst, colOIDs, formats, args, anyFallible, flush)
	}
	if sc.multiAgg != nil {
		if len(colOIDs) != len(sc.multiAgg.aggSpecs) {
			return dst, 0, false, nil
		}
		if sc.limit != nil {
			lim, okL := resolveDurableIntArg(s, sc.limit, args)
			if !okL || lim < 0 {
				return dst, 0, false, nil
			}
			if lim == 0 {
				return dst, 0, true, nil
			}
		}
		if len(sc.multiAgg.nowBinds) > 0 {
			sc.curNowMicros = resolveDurableNowMicros(ctx, p.session.conn)
		}
		out, n, handled := sc.execMultiAgg(dst, colOIDs, formats, args)
		return out, n, handled, nil
	}
	if sc.prefixRange != nil {
		return sc.execPrefixRange(ctx, dst, colOIDs, formats, s, args, anyFallible, flush)
	}
	if sc.topK != nil {
		return sc.execTopK(ctx, dst, colOIDs, formats, args, anyFallible, flush)
	}
	if sc.point != nil {
		return sc.execPointLookup(s, dst, colOIDs, formats, args)
	}
	return p.execColumnarTableScan(ctx, s, sc, dst, colOIDs, formats, args, anyFallible, flush)
}

func (p *Prepared) execColumnarTableScan(
	ctx context.Context, s *stmt, sc *directColumnarScan, dst []byte, colOIDs []int32, formats []int16, args []any,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	if len(colOIDs) != len(sc.cache.projPos) {
		return dst, 0, false, nil
	}
	var ok bool
	lim := int64(-1)
	if sc.limit != nil {
		if lim, ok = resolveDurableIntArg(s, sc.limit, args); !ok || lim < 0 {
			return dst, 0, false, nil
		}
		if lim == 0 {
			return dst, 0, true, nil
		}
	}
	cc := &sc.cache
	if !cc.ensureCols(sc.table, false) {
		return dst, 0, false, nil
	}
	if cc.rows == 0 {
		return dst, 0, true, nil
	}
	var sel []uint32
	totalRows := cc.rows
	if sc.whereProg.active() {
		if len(sc.whereNowBinds) > 0 {
			sc.curNowMicros = resolveDurableNowMicros(ctx, p.session.conn)
		}
		if sel, ok = sc.evalWhere(args); !ok {
			return dst, 0, false, nil
		}
		totalRows = len(sel)
	}
	if lim >= 0 && int64(totalRows) > lim {
		totalRows = int(lim)
		if sel != nil {
			sel = sel[:totalRows]
		}
	}
	if totalRows == 0 {
		return dst, 0, true, nil
	}
	projRows := cc.rows
	if sel == nil {
		projRows = totalRows
	}
	if len(sc.projs) > 0 && !sc.evalProjections(args, colOIDs, projRows) {
		return dst, 0, false, nil
	}
	baseLen := len(dst)
	if out, n, handled, err := cc.streamWireBinary(ctx, dst, baseLen, totalRows, sel, colOIDs, formats, flush); handled || err != nil {
		return out, n, handled, err
	}
	return cc.emitScanRowsPGv3(ctx, dst, baseLen, totalRows, sel, colOIDs, formats, anyFallible, flush)
}

func (c *directColumnarCache) emitScanRowsPGv3(
	ctx context.Context, dst []byte, baseLen, totalRows int, sel []uint32,
	colOIDs []int32, formats []int16, anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	flushedAny := false
	out := dst[:baseLen]
	if rowMax, okText := c.allInt8TextMeta(colOIDs, formats); okText && sel == nil {
		width := len(colOIDs)
		for k := range totalRows {
			if k&1023 == 0 {
				if err := contextCheckpoint(ctx); err != nil {
					return out[:0], int64(k), true, err
				}
			}
			out = c.appendInt8TextRow(out, k, width, rowMax)
			var stop bool
			var fErr error
			if out, _, _, stop, fErr = maybeFlushPGDirect(out, baseLen, k+1, anyFallible, &flushedAny, flush); stop {
				if fErr != nil {
					return out[:0], int64(k + 1), true, fErr
				}
				return out, 0, false, nil
			}
		}
		return out, int64(totalRows), true, nil
	}
	for k := range totalRows {
		if k&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return out[:0], int64(k), true, err
			}
		}
		row := k
		if sel != nil {
			row = int(sel[k])
		}
		rowStart := len(out)
		var okR bool
		if out, okR = c.appendRow(out, row, colOIDs, formats); !okR {
			return rollbackPGDirect(out, baseLen, rowStart, k, flushedAny)
		}
		var stop bool
		var fErr error
		if out, _, _, stop, fErr = maybeFlushPGDirect(out, baseLen, k+1, anyFallible, &flushedAny, flush); stop {
			if fErr != nil {
				return out[:0], int64(k + 1), true, fErr
			}
			return out, 0, false, nil
		}
	}
	return out, int64(totalRows), true, nil
}

func resolveDurableNowMicros(ctx context.Context, c *conn) int64 {
	if clock, ok := query.ContextClock(ctx); ok && clock.Transaction != 0 {
		return clock.Transaction
	}
	if c.clock.external && c.exec.Options.Clock.Transaction != 0 {
		return c.exec.Options.Clock.Transaction
	}
	return time.Now().UnixMicro()
}

func (c *directColumnarCache) streamWireBinary(
	ctx context.Context, dst []byte, baseLen, totalRows int, sel []uint32,
	colOIDs []int32, formats []int16, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	wb, specs, anyNulls, ok := c.wireBinaryMeta(colOIDs, formats)
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	fixedOnly := wb.Plan().FixedWidthOnly()
	maxRow := int(wb.Plan().MaxRowBytes())
	specSlice := specs[:len(colOIDs)]
	if flush == nil {
		need, maxSingle, okSz := c.wireBinaryNeedBytes(wb, specSlice, 0, totalRows, sel)
		if !okSz || need > pgDirectMaxDataRowBytes || maxSingle > pgDirectMaxDataRowBytes {
			return dst[:baseLen], 0, false, nil
		}
		if out, n, okW := c.encodeWireBinaryWithMeta(dst, baseLen, 0, totalRows, sel, wb, specSlice, anyNulls, need, 0); okW {
			return out, n, true, nil
		}
		return dst[:baseLen], 0, false, nil
	}
	chunkRows := 256 // multiple of 64 for zero-copy null-bitset slicing
	if fixedOnly {
		chunkRows = max(1, (pgDirectFlushAt-1)/maxRow)
		if sel == nil && anyNulls {
			chunkRows &^= 63
		}
	}
	if chunkRows == 0 {
		return dst[:baseLen], 0, false, nil
	}
	out := dst
	flushedAny := false
	for pos := 0; pos < totalRows; pos += chunkRows {
		if err := contextCheckpoint(ctx); err != nil {
			return out[:0], int64(pos), true, err
		}
		end := min(pos+chunkRows, totalRows)
		var chunkSel []uint32
		if sel != nil {
			chunkSel = sel[pos:end]
		}
		chunkBytes := (end - pos) * maxRow
		if !fixedOnly {
			var maxSingle int
			var okSz bool
			chunkBytes, maxSingle, okSz = c.wireBinaryNeedBytes(wb, specSlice, pos, end, chunkSel)
			if !okSz || maxSingle > pgDirectMaxDataRowBytes {
				if flushedAny {
					return out[:0], int64(pos), true, errColumnarWireFailed
				}
				return dst[:baseLen], 0, false, nil
			}
		}
		if len(out) > 0 && len(out)+chunkBytes > pgDirectFlushThreshold {
			if err := flush(out); err != nil {
				return out[:0], int64(pos), true, err
			}
			flushedAny, out = true, out[:0]
		}
		var okW bool
		if out, _, okW = c.encodeWireBinaryWithMeta(out, len(out), pos, end, chunkSel, wb, specSlice, anyNulls, chunkBytes, 0); !okW {
			if flushedAny {
				return out[:0], int64(pos), true, errColumnarWireFailed
			}
			return dst[:baseLen], 0, false, nil
		}
		if len(out) >= pgDirectFlushAt {
			if err := flush(out); err != nil {
				return out[:0], int64(end), true, err
			}
			flushedAny, out = true, out[:0]
		}
	}
	return out, int64(totalRows), true, nil
}
