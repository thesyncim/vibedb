package driver

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
)

type prefixExecState struct {
	lim        int64
	off        int64
	skipped    int64
	emitted    int64
	out        []byte
	flushedAny bool
	encFailed  bool
	ctxErr     error
	flushErr   error
}

func emitPrefixScalarRows(
	ctx context.Context,
	st *prefixExecState,
	pr *durableColumnarPrefixPlan,
	batch *columnbatch.Batch,
	row, endRow int,
	colOIDs []int32,
	formats []int16,
	dst []byte,
	baseLen int,
	anyFallible bool,
	flush func([]byte) error,
	checkLimit bool,
) error {
	for ; row < endRow; row++ {
		if st.emitted&1023 == 0 && st.emitted > 0 {
			if cErr := contextCheckpoint(ctx); cErr != nil {
				st.ctxErr = cErr
				return cErr
			}
		}
		rowStart := len(st.out)
		nextOut, okRow := appendColumnarBatchRowAtPGv3(st.out, batch, row, pr.projPos, colOIDs, formats)
		if !okRow {
			if !st.flushedAny {
				st.out = dst[:baseLen]
			} else {
				st.out = nextOut[:rowStart]
			}
			st.encFailed = true
			return errColumnarWireFailed
		}
		st.out = nextOut
		st.emitted++
		var stop bool
		var fErr error
		if st.out, _, _, stop, fErr = maybeFlushPGDirect(st.out, baseLen, int(st.emitted), anyFallible, &st.flushedAny, flush); stop {
			if fErr != nil {
				st.flushErr = fErr
				return fErr
			}
			st.encFailed = true
			return errColumnarWireFailed
		}
		if checkLimit && st.lim >= 0 && st.emitted >= st.lim {
			return errPrefixLimitStop
		}
	}
	return nil
}

func handlePrefixBatch(
	ctx context.Context,
	st *prefixExecState,
	pr *durableColumnarPrefixPlan,
	batch *columnbatch.Batch,
	startRow, endRow int,
	colOIDs []int32,
	formats []int16,
	dst []byte,
	baseLen int,
	anyFallible bool,
	flush func([]byte) error,
) error {
	row := startRow
	if st.skipped < st.off {
		skip := min(int64(endRow-row), st.off-st.skipped)
		st.skipped += skip
		row += int(skip)
		if row >= endRow {
			return nil
		}
	}
	chunkEnd := endRow
	if st.lim >= 0 && int64(chunkEnd-row) > st.lim-st.emitted {
		chunkEnd = row + int(st.lim-st.emitted)
	}
	if chunkEnd-row >= 8 {
		if (row&63) != 0 && prefixBatchHasNulls(batch, pr.projPos) {
			alignEnd := min(chunkEnd, (row+63)&^63)
			if err := emitPrefixScalarRows(ctx, st, pr, batch, row, alignEnd, colOIDs, formats, dst, baseLen, anyFallible, flush, false); err != nil {
				return err
			}
			row = alignEnd
			if st.lim >= 0 && st.emitted >= st.lim {
				return errPrefixLimitStop
			}
		}
		if chunkEnd-row >= 8 {
			var cErr, fErr error
			var used bool
			st.out, row, st.emitted, used, cErr, fErr = tryEncodePrefixBatchWireBinary(
				ctx, pr, batch, row, chunkEnd, colOIDs, formats, dst, st.out, baseLen, st.emitted, anyFallible, &st.flushedAny, flush,
			)
			if cErr != nil {
				st.ctxErr = cErr
				return cErr
			}
			if fErr != nil {
				st.flushErr = fErr
				return fErr
			}
			if used && st.lim >= 0 && st.emitted >= st.lim {
				return errPrefixLimitStop
			}
		}
	}
	return emitPrefixScalarRows(ctx, st, pr, batch, row, chunkEnd, colOIDs, formats, dst, baseLen, anyFallible, flush, true)
}

func (sc *directColumnarScan) execPrefixRange(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	s *stmt,
	args []any,
	anyFallible bool,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	return sc.execPrefixRangeCommon(ctx, dst, colOIDs, formats, s, args, nil, 0, anyFallible, flush)
}

func (sc *directColumnarScan) execPrefixRangeWireParams(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	s *stmt,
	params *[DirectWireMaxParams]DirectWireParam,
	paramCount int,
	anyFallible bool,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	return sc.execPrefixRangeCommon(ctx, dst, colOIDs, formats, s, nil, params, paramCount, anyFallible, flush)
}

func (sc *directColumnarScan) execPrefixRangeCommon(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	s *stmt,
	args []any,
	wireParams *[DirectWireMaxParams]DirectWireParam,
	wireCount int,
	anyFallible bool,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	pr := sc.prefixRange
	if pr == nil || len(colOIDs) != len(pr.projPos) {
		return dst, 0, false, nil
	}
	lim := int64(-1)
	if pr.limitOp != nil {
		var ok bool
		if lim, ok = pr.resolveLimitOffset(s, pr.limitOp, args, wireParams, wireCount); !ok || lim < 0 {
			return dst, 0, false, nil
		}
	}
	off := int64(0)
	if pr.offsetOp != nil {
		var ok bool
		if off, ok = pr.resolveLimitOffset(s, pr.offsetOp, args, wireParams, wireCount); !ok || off < 0 {
			return dst, 0, false, nil
		}
	}
	lower, upper, lowerExclusive, empty, ok := pr.bindBounds(args, wireParams, wireCount)
	if !ok {
		return dst, 0, false, nil
	}
	if empty || lim == 0 {
		return dst, 0, true, nil
	}
	baseLen := len(dst)
	st := prefixExecState{
		lim: lim,
		off: off,
		out: dst[:baseLen],
	}
	err := sc.table.ScanColumnarRangeInto(lower, upper, lowerExclusive, pr.fetchCols, &pr.batch, nil, func(batch *columnbatch.Batch, startRow, endRow int) error {
		return handlePrefixBatch(ctx, &st, pr, batch, startRow, endRow, colOIDs, formats, dst, baseLen, anyFallible, flush)
	})
	if errors.Is(err, errPrefixLimitStop) {
		return st.out, st.emitted, true, nil
	}
	if st.ctxErr != nil {
		return st.out[:0], st.emitted, true, st.ctxErr
	}
	if st.flushErr != nil {
		return st.out[:0], st.emitted, true, st.flushErr
	}
	if st.encFailed {
		if st.flushedAny {
			return st.out[:0], st.emitted, true, errColumnarWireFailed
		}
		return dst[:baseLen], 0, false, nil
	}
	if err != nil {
		if st.flushedAny {
			return st.out[:0], st.emitted, true, err
		}
		return dst[:baseLen], 0, false, nil
	}
	return st.out, st.emitted, true, nil
}

func prefixBatchHasNulls(batch *columnbatch.Batch, projPos []int) bool {
	for _, pos := range projPos {
		if batch.Cols[pos].HasNulls() {
			return true
		}
	}
	return false
}

func ensurePrefixStrViews(pr *durableColumnarPrefixPlan, width, colIdx, n int) []exprjit.StringView16 {
	if len(pr.strViews) < width {
		pr.strViews = make([][]exprjit.StringView16, width)
	}
	if cap(pr.strViews[colIdx]) < n {
		pr.strViews[colIdx] = make([]exprjit.StringView16, n)
	}
	return pr.strViews[colIdx][:n]
}

func ensurePrefixUUIDBufs(pr *durableColumnarPrefixPlan, width, colIdx, n int) ([]int64, []int64) {
	if len(pr.uuidHi) < width {
		pr.uuidHi = make([][]int64, width)
		pr.uuidLo = make([][]int64, width)
	}
	if cap(pr.uuidHi[colIdx]) < n {
		pr.uuidHi[colIdx] = make([]int64, n)
		pr.uuidLo[colIdx] = make([]int64, n)
	}
	return pr.uuidHi[colIdx][:n], pr.uuidLo[colIdx][:n]
}

func fillPrefixStrViews(dst []exprjit.StringView16, col *columnbatch.Column, row, chunkEnd int) bool {
	arenaLen := len(col.Arena)
	for k := range chunkEnd - row {
		r := row + k
		if col.IsNull(r) {
			dst[k] = exprjit.StringView16{}
			continue
		}
		off, ln := columnbatch.UnpackRef(col.Refs[r])
		if off < 0 || ln < 0 || off > arenaLen || ln > arenaLen-off || uint64(ln) > math.MaxUint32-4 {
			return false
		}
		if ln <= 12 {
			dst[k] = exprjit.MakeInlineStringView16(col.Arena[off : off+ln])
		} else {
			dst[k] = exprjit.StringView16{
				Len:    uint32(ln),
				Prefix: binary.BigEndian.Uint32(col.Arena[off : off+4]),
				Tail:   uint64(off),
			}
		}
	}
	return true
}

func ensurePrefixTSBufs(pr *durableColumnarPrefixPlan, width, colIdx, n int) []int64 {
	if len(pr.tsMicros) < width {
		pr.tsMicros = make([][]int64, width)
	}
	if cap(pr.tsMicros[colIdx]) < n {
		pr.tsMicros[colIdx] = make([]int64, n)
	}
	return pr.tsMicros[colIdx][:n]
}

func fillPrefixTSBufs(dst []int64, col *columnbatch.Column, row, n int, tKind typedColumnKind) bool {
	arenaLen := len(col.Arena)
	for k := range n {
		r := row + k
		if col.IsNull(r) {
			dst[k] = 0
			continue
		}
		off, ln := columnbatch.UnpackRef(col.Refs[r])
		if off < 0 || ln < 0 || off > arenaLen || ln > arenaLen-off {
			return false
		}
		v, tsOK := parseTemporalValue(tKind, byteview.String(col.Arena[off:off+ln]))
		if !tsOK || v < math.MinInt64+exprjit.PGEpochUnixMicros {
			return false
		}
		dst[k] = v
	}
	return true
}

func fillPrefixUUIDBufs(his, los []int64, col *columnbatch.Column, row, n int) bool {
	arenaLen := len(col.Arena)
	for k := range n {
		r := row + k
		if col.IsNull(r) {
			his[k], los[k] = 0, 0
			continue
		}
		off, ln := columnbatch.UnpackRef(col.Refs[r])
		if off < 0 || ln < 0 || off > arenaLen || ln > arenaLen-off {
			return false
		}
		hi, lo, uOK := parseCanonicalUUIDBiased(col.Arena[off : off+ln])
		if !uOK {
			return false
		}
		his[k], los[k] = hi, lo
	}
	return true
}

func colIntsInRange(col *columnbatch.Column, row, chunkEnd int, lo, hi int64) bool {
	for r := row; r < chunkEnd; r++ {
		if !col.IsNull(r) && (col.I64[r] < lo || col.I64[r] > hi) {
			return false
		}
	}
	return true
}

func preparePrefixBytesWireSpec(
	pr *durableColumnarPrefixPlan,
	col *columnbatch.Column,
	width, colIdx, row, chunkEnd int,
	oid int32,
	fmtCode int16,
) (exprjit.WireColSpec, bool) {
	n := chunkEnd - row
	if len(col.Refs) < chunkEnd {
		return exprjit.WireColSpec{}, false
	}
	switch oid {
	case pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName:
		if (fmtCode != 0 && fmtCode != 1) || !fillPrefixStrViews(ensurePrefixStrViews(pr, width, colIdx, n), col, row, chunkEnd) {
			return exprjit.WireColSpec{}, false
		}
		return exprjit.WireColSpec{Kind: exprjit.WireColStrView16, ColIdx: colIdx}, true
	case pgDirectOIDDate:
		if fmtCode != 0 || !fillPrefixStrViews(ensurePrefixStrViews(pr, width, colIdx, n), col, row, chunkEnd) {
			return exprjit.WireColSpec{}, false
		}
		return exprjit.WireColSpec{Kind: exprjit.WireColStrView16, ColIdx: colIdx}, true
	case pgDirectOIDTimestamp, pgDirectOIDTimestamptz:
		if fmtCode != 1 {
			return exprjit.WireColSpec{}, false
		}
		tKind := typedTimestamp
		if oid == pgDirectOIDTimestamptz {
			tKind = typedTimestampTZ
		}
		if !fillPrefixTSBufs(ensurePrefixTSBufs(pr, width, colIdx, n), col, row, n, tKind) {
			return exprjit.WireColSpec{}, false
		}
		return exprjit.WireColSpec{Kind: exprjit.WireColTimestamp64, ColIdx: colIdx}, true
	case pgDirectOIDUUID:
		if fmtCode == 0 {
			if !fillPrefixStrViews(ensurePrefixStrViews(pr, width, colIdx, n), col, row, chunkEnd) {
				return exprjit.WireColSpec{}, false
			}
			return exprjit.WireColSpec{Kind: exprjit.WireColStrView16, ColIdx: colIdx}, true
		}
		if fmtCode == 1 {
			his, los := ensurePrefixUUIDBufs(pr, width, colIdx, n)
			if !fillPrefixUUIDBufs(his, los, col, row, n) {
				return exprjit.WireColSpec{}, false
			}
			return exprjit.WireColSpec{Kind: exprjit.WireColUUID16Biased, ColIdx: colIdx}, true
		}
		return exprjit.WireColSpec{}, false
	default:
		return exprjit.WireColSpec{}, false
	}
}

func preparePrefixWireChunk(
	pr *durableColumnarPrefixPlan,
	batch *columnbatch.Batch,
	row, chunkEnd int,
	colOIDs []int32,
	formats []int16,
) (specs [exprjit.MaxCols]exprjit.WireColSpec, ok bool) {
	width := len(colOIDs)
	if width < 1 || width > exprjit.MaxCols || chunkEnd-row < 8 {
		return specs, false
	}
	for i := range width {
		fmtCode := pgDirectFormatFor(formats, i)
		col := &batch.Cols[pr.projPos[i]]
		if col.HasNulls() && ((row&63) != 0 || (row>>6) >= len(col.Nulls)) {
			return specs, false
		}
		switch col.Type {
		case columnbatch.TypeInt64:
			if len(col.I64) < chunkEnd {
				return specs, false
			}
			kind, okKind := wireColSpecForIntKind(colOIDs[i], fmtCode)
			if !okKind {
				return specs, false
			}
			if colOIDs[i] == pgDirectOIDInt4 && !colIntsInRange(col, row, chunkEnd, math.MinInt32, math.MaxInt32) {
				return specs, false
			}
			if colOIDs[i] == pgDirectOIDInt2 && !colIntsInRange(col, row, chunkEnd, math.MinInt16, math.MaxInt16) {
				return specs, false
			}
			specs[i] = exprjit.WireColSpec{Kind: kind, ColIdx: i}
		case columnbatch.TypeFloat64:
			if fmtCode != 1 || colOIDs[i] != pgDirectOIDFloat8 || len(col.F64) < chunkEnd {
				return specs, false
			}
			specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColFloat64, ColIdx: i}
		case columnbatch.TypeBool:
			kind, okBool := wireColSpecForBool(colOIDs[i], fmtCode)
			if !okBool {
				return specs, false
			}
			specs[i] = exprjit.WireColSpec{Kind: kind, ColIdx: i}
		case columnbatch.TypeBytes:
			spec, okBytes := preparePrefixBytesWireSpec(pr, col, width, i, row, chunkEnd, colOIDs[i], fmtCode)
			if !okBytes {
				return specs, false
			}
			specs[i] = spec
		default:
			return specs, false
		}
	}
	return specs, true
}

func prefixWireNeedBytes(
	batch *columnbatch.Batch,
	projPos []int,
	specs []exprjit.WireColSpec,
	strViews [][]exprjit.StringView16,
	baseRow, lo, hi int,
) (needBytes, maxRowBytes int, ok bool) {
	nRows := hi - lo
	if nRows <= 0 {
		return 0, 0, true
	}
	staticMax, hasStrView := wireSpecsStaticMaxRowBytes(specs)
	if !hasStrView {
		if staticMax > uint64(pgDirectMaxDataRowBytes) || nRows > math.MaxInt/int(staticMax) {
			return 0, 0, false
		}
		return nRows * int(staticMax), int(staticMax), true
	}
	total := uint64(0)
	maxRow := uint64(0)
	for r := lo; r < hi; r++ {
		rowBytes := uint64(7)
		for i := range specs {
			col := &batch.Cols[projPos[i]]
			if col.IsNull(r) {
				rowBytes += 4
				continue
			}
			if specs[i].Kind == exprjit.WireColStrView16 {
				sLen := uint64(strViews[i][r-baseRow].Len)
				if sLen > math.MaxUint32-4 || rowBytes > uint64(math.MaxUint32)-(4+sLen) {
					return 0, 0, false
				}
				rowBytes += 4 + sLen
				continue
			}
			rowBytes += wireColFixedBytes(specs[i].Kind)
		}
		if rowBytes > maxRow {
			maxRow = rowBytes
		}
		if rowBytes > uint64(math.MaxInt)-total {
			return 0, 0, false
		}
		total += rowBytes
	}
	return int(total), int(maxRow), true
}

func bindPrefixWireBatchCols(
	in *exprjit.WireBinaryInput,
	pr *durableColumnarPrefixPlan,
	batch *columnbatch.Batch,
	specs []exprjit.WireColSpec,
	baseRow, subRow, subEnd int,
) {
	width := len(specs)
	subN := subEnd - subRow
	for i := range width {
		col := &batch.Cols[pr.projPos[i]]
		switch specs[i].Kind {
		case exprjit.WireColFloat64:
			in.F64Cols[i] = col.F64[subRow:subEnd]
		case exprjit.WireColBool, exprjit.WireColBoolText:
			if len(pr.boolInts) < width {
				pr.boolInts = make([][]int64, width)
			}
			if cap(pr.boolInts[i]) < subN {
				pr.boolInts[i] = make([]int64, subN)
			}
			bBuf := pr.boolInts[i][:subN]
			for k := range subN {
				if col.Bool(subRow + k) {
					bBuf[k] = 1
				} else {
					bBuf[k] = 0
				}
			}
			in.Cols[i] = bBuf
		case exprjit.WireColTimestamp64:
			in.Cols[i] = pr.tsMicros[i][subRow-baseRow : subEnd-baseRow]
		case exprjit.WireColUUID16Biased:
			in.Cols[i] = pr.uuidHi[i][subRow-baseRow : subEnd-baseRow]
			in.UUIDLoCols[i] = pr.uuidLo[i][subRow-baseRow : subEnd-baseRow]
		case exprjit.WireColStrView16:
			in.StrCols[i] = pr.strViews[i][subRow-baseRow : subEnd-baseRow]
			in.StrArenas[i] = col.Arena
		default:
			in.Cols[i] = col.I64[subRow:subEnd]
		}
		if col.HasNulls() {
			in.ColNulls[i] = col.Nulls[subRow>>6:]
		}
	}
}

func tryEncodePrefixBatchWireBinary(
	ctx context.Context,
	pr *durableColumnarPrefixPlan,
	batch *columnbatch.Batch,
	row, chunkEnd int,
	colOIDs []int32,
	formats []int16,
	dst, out []byte,
	baseLen int,
	emitted int64,
	anyFallible bool,
	flushedAny *bool,
	flush func([]byte) error,
) (nextOut []byte, nextRow int, nextEmitted int64, used bool, ctxErr error, flushErr error) {
	width := len(colOIDs)
	specs, ok := preparePrefixWireChunk(pr, batch, row, chunkEnd, colOIDs, formats)
	if !ok {
		return out, row, emitted, false, nil, nil
	}
	wb, err := query.SharedExprJIT().CompileWire(specs[:width])
	if err != nil || wb == nil {
		return out, row, emitted, false, nil, nil
	}
	fixedOnly := wb.Plan().FixedWidthOnly()
	rowBytes := int(wb.Plan().MaxRowBytes())
	totalNeedBytes := (chunkEnd - row) * rowBytes
	maxSingle := rowBytes
	if !fixedOnly {
		var okSz bool
		totalNeedBytes, maxSingle, okSz = prefixWireNeedBytes(batch, pr.projPos, specs[:width], pr.strViews, row, row, chunkEnd)
		if !okSz || maxSingle > pgDirectMaxDataRowBytes {
			return out, row, emitted, false, nil, nil
		}
	}
	if anyFallible && flush != nil && (len(out)-baseLen)+totalNeedBytes >= pgDirectFlushThreshold {
		return out, row, emitted, false, nil, nil
	}
	startRow := row
	for subRow := row; subRow < chunkEnd; {
		if emitted > 0 {
			if cErr := contextCheckpoint(ctx); cErr != nil {
				return out, subRow, emitted, subRow > startRow, cErr, nil
			}
		}
		maxSubRows := 256
		if fixedOnly {
			maxSubRows = 1024
			if flush != nil && !anyFallible {
				if len(out) >= pgDirectFlushThreshold {
					if fErr := flush(out); fErr != nil {
						return out, subRow, emitted, subRow > startRow, nil, fErr
					}
					*flushedAny = true
					out = dst[:0]
				}
				maxSubRows = min(maxSubRows, max(64, ((pgDirectFlushThreshold-len(out))/rowBytes)&^63))
			}
		}
		subEnd := min(chunkEnd, subRow+maxSubRows)
		subN := subEnd - subRow
		needBytes := subN * rowBytes
		if !fixedOnly {
			var okSub bool
			needBytes, _, okSub = prefixWireNeedBytes(batch, pr.projPos, specs[:width], pr.strViews, row, subRow, subEnd)
			if !okSub {
				return out, subRow, emitted, subRow > startRow, nil, nil
			}
			if flush != nil && !anyFallible && len(out) > 0 && len(out)+needBytes > pgDirectFlushThreshold {
				if fErr := flush(out); fErr != nil {
					return out, subRow, emitted, subRow > startRow, nil, fErr
				}
				*flushedAny = true
				out = dst[:0]
			}
		}
		cur := len(out)
		if cap(out)-cur < needBytes {
			out = slices.Grow(out, needBytes)
		}
		in := wireBinaryInputPool.Get()
		in.RowCount = subN
		in.Out = out[cur : cur+needBytes]
		bindPrefixWireBatchCols(in, pr, batch, specs[:width], row, subRow, subEnd)
		written, emitErr := wb.Emit(in)
		wireBinaryInputPool.Put(in)
		if emitErr != nil {
			return out, subRow, emitted, subRow > startRow, nil, nil
		}
		out = out[:cur+written]
		emitted += int64(subN)
		subRow = subEnd
		if flush != nil && !anyFallible && len(out) >= pgDirectFlushThreshold {
			if fErr := flush(out); fErr != nil {
				return out, subRow, emitted, subRow > startRow, nil, fErr
			}
			*flushedAny = true
			out = dst[:0]
		}
	}
	return out, chunkEnd, emitted, true, nil, nil
}
