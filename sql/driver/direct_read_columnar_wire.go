package driver

import (
	"encoding/binary"
	"math"
	"strconv"
	"time"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibeexpr/sqldatetime"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/pgv3enc"
	"github.com/thesyncim/vibemem/memlife"
)

// appendColumnarBatchRowPGv3 encodes row 0 of a projected 1-row
// columnbatch.Batch straight into PostgreSQL v3 DataRow ('D') bytes with 0
// heap allocations when dst has sufficient capacity.
func appendColumnarBatchRowPGv3(
	dst []byte,
	batch *columnbatch.Batch,
	projPos []int,
	oids []int32,
	formats []int16,
) ([]byte, bool) {
	if batch == nil || batch.Rows == 0 || len(projPos) < len(oids) {
		return dst, false
	}
	return appendColumnarBatchRowAtPGv3(dst, batch, 0, projPos, oids, formats)
}

func appendColumnarBatchRowAtPGv3(
	dst []byte,
	batch *columnbatch.Batch,
	row int,
	projPos []int,
	oids []int32,
	formats []int16,
) ([]byte, bool) {
	width := len(oids)
	if width <= 8 && len(formats) <= 1 {
		var fmtCode int16
		if len(formats) == 1 {
			fmtCode = formats[0]
		}
		start := len(dst)
		perCol := 24
		if fmtCode == 1 {
			perCol = 12
		}
		need := 7 + width*perCol
		if cap(dst)-start >= need {
			buf := dst[:start+need]
			buf[start] = 'D'
			binary.BigEndian.PutUint16(buf[start+5:start+7], uint16(width))
			pos := start + 7
			for i := range width {
				col := &batch.Cols[projPos[i]]
				if col.Type == columnbatch.TypeInt64 && oids[i] == pgDirectOIDInt8 && !col.IsNull(row) {
					if fmtCode == 0 {
						pos = writeDirectInt64TextAt(buf, pos, col.I64[row])
					} else {
						buf[pos], buf[pos+1], buf[pos+2], buf[pos+3] = 0, 0, 0, 8
						binary.BigEndian.PutUint64(buf[pos+4:pos+12], uint64(col.I64[row]))
						pos += 12
					}
					continue
				}
				out := buf[:pos]
				for j := i; j < width; j++ {
					var ok bool
					out, ok = appendColumnarBatchCellAtPGv3(out, &batch.Cols[projPos[j]], row, oids[j], fmtCode)
					if !ok {
						return dst, false
					}
				}
				if len(out)-start-1 > pgDirectMaxDataRowBytes {
					return dst, false
				}
				return pgv3enc.FinishDataRow(out, start), true
			}
			binary.BigEndian.PutUint32(buf[start+1:start+5], uint32(pos-start-1))
			return buf[:pos], true
		}
	}
	out, start := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		var ok bool
		out, ok = appendColumnarBatchCellAtPGv3(out, &batch.Cols[projPos[i]], row, oids[i], pgDirectFormatFor(formats, i))
		if !ok {
			return dst, false
		}
	}
	if len(out)-start-1 > pgDirectMaxDataRowBytes {
		return dst, false
	}
	return pgv3enc.FinishDataRow(out, start), true
}

func appendColumnarBatchCellAtPGv3(dst []byte, col *columnbatch.Column, row int, oid int32, fmtCode int16) ([]byte, bool) {
	if col.IsNull(row) {
		return pgv3enc.AppendNull(dst), true
	}
	switch col.Type {
	case columnbatch.TypeInt64:
		if oid == pgDirectOIDFloat8 {
			return appendPGDirectFloat64(dst, float64(col.I64[row]), oid, fmtCode)
		}
		return appendPGDirectInt64(dst, col.I64[row], oid, fmtCode)
	case columnbatch.TypeDecimal:
		return appendPGDirectDecimal(dst, col.I64[row], col.Scale, oid, fmtCode)
	case columnbatch.TypeFloat64:
		return appendPGDirectFloat64(dst, col.F64[row], oid, fmtCode)
	case columnbatch.TypeBool:
		return appendPGDirectBool(dst, col.Bool(row), oid, fmtCode)
	case columnbatch.TypeBytes:
		return appendPGDirectColumnarBytes(dst, col.Bytes(row), oid, fmtCode)
	case columnbatch.TypeDynamic:
		if col.DynamicKindAt(row) != columnbatch.DynJSON {
			return dst, false
		}
		return appendPGDirectJSONRaw(dst, col.DynamicBytes(row), oid, fmtCode)
	default:
		return dst, false
	}
}

func appendPGDirectTemporalMicros(dst []byte, us int64, oid int32, fmtCode int16) ([]byte, bool) {
	if oid == pgDirectOIDText {
		if fmtCode != 0 {
			return dst, false
		}
		var buf [64]byte
		return pgv3enc.AppendBytes(dst, sqldatetime.AppendCanonicalTimestamptzUTC(buf[:0], time.UnixMicro(us).UTC())), true
	}
	if oid != pgDirectOIDTimestamp && oid != pgDirectOIDTimestamptz {
		return dst, false
	}
	if fmtCode == 1 {
		const epochMicros = pgv3enc.PGEpochUnix * 1_000_000
		if us < math.MinInt64+epochMicros {
			return dst, false
		}
		return pgv3enc.AppendInt64Bin(dst, us-epochMicros), true
	}
	if fmtCode != 0 {
		return dst, false
	}
	var buf [64]byte
	canon := sqldatetime.AppendCanonicalTimestamptzUTC(buf[:0], time.UnixMicro(us).UTC())
	return appendPGDirectTimestampText(dst, canon, oid == pgDirectOIDTimestamptz), true
}

func appendPGDirectTimestampText(dst, text []byte, withTZ bool) []byte {
	at := len(dst)
	out, ok := pgv3enc.AppendTimestampText(append(dst, 0, 0, 0, 0), text, withTZ)
	if !ok {
		out = append(out, text...)
	}
	binary.BigEndian.PutUint32(out[at:], uint32(len(out)-at-4))
	return out
}

func appendPGDirectColumnarBytes(dst, raw []byte, oid int32, fmtCode int16) ([]byte, bool) {
	switch oid {
	case pgDirectOIDDate:
		if fmtCode != 0 {
			return dst, false
		}
		return pgv3enc.AppendBytes(dst, raw), true
	case pgDirectOIDTimestamp, pgDirectOIDTimestamptz:
		withTZ := oid == pgDirectOIDTimestamptz
		if fmtCode == 1 {
			tKind := typedTimestamp
			if withTZ {
				tKind = typedTimestampTZ
			}
			us, ok := parseTemporalValue(tKind, byteview.String(raw))
			if !ok {
				return dst, false
			}
			return appendPGDirectTemporalMicros(dst, us, oid, fmtCode)
		}
		if fmtCode != 0 {
			return dst, false
		}
		if sqldatetime.IsCanonicalTimestamptzASCII(raw) {
			return appendPGDirectTimestampText(dst, raw, withTZ), true
		}
		var t time.Time
		var ok bool
		if withTZ {
			t, ok = sqldatetime.ParseTimestamp(byteview.String(raw))
		} else {
			t, ok = sqldatetime.ParseTimestampNoTZ(byteview.String(raw))
		}
		if ok {
			var buf [64]byte
			canon := sqldatetime.AppendCanonicalTimestamptzUTC(buf[:0], t)
			return appendPGDirectTimestampText(dst, canon, withTZ), true
		}
		return appendPGDirectTimestampText(dst, raw, withTZ), true
	default:
		return appendPGDirectText(dst, raw, oid, fmtCode)
	}
}

var wireBinaryInputPool = memlife.NewPool(
	func() *exprjit.WireBinaryInput { return &exprjit.WireBinaryInput{} },
	func(in *exprjit.WireBinaryInput) bool {
		*in = exprjit.WireBinaryInput{}
		return true
	},
)

func getCompiledWireBinary(width int, f64Mask uint32) *exprjit.CompiledWireBinary {
	if width <= 0 || width > exprjit.MaxCols {
		return nil
	}
	var specs [exprjit.MaxCols]exprjit.WireColSpec
	for i := range width {
		kind := exprjit.WireColInt64
		if f64Mask&(uint32(1)<<uint(i)) != 0 {
			kind = exprjit.WireColFloat64
		}
		specs[i] = exprjit.WireColSpec{Kind: kind, ColIdx: i}
	}
	wb, err := query.SharedExprJIT().CompileWire(specs[:width])
	if err != nil {
		return nil
	}
	return wb
}

func wireColSpecForIntKind(oid int32, fmtCode int16) (exprjit.PipelineWireColKind, bool) {
	if fmtCode != 0 && fmtCode != 1 {
		return 0, false
	}
	switch oid {
	case pgDirectOIDInt8:
		if fmtCode == 1 {
			return exprjit.WireColInt64, true
		}
		return exprjit.WireColInt64Text, true
	case pgDirectOIDInt4:
		if fmtCode == 1 {
			return exprjit.WireColInt4, true
		}
		return exprjit.WireColInt64Text, true
	case pgDirectOIDInt2:
		if fmtCode == 1 {
			return exprjit.WireColInt2, true
		}
		return exprjit.WireColInt64Text, true
	default:
		return 0, false
	}
}

func wireColSpecForBool(oid int32, fmtCode int16) (exprjit.PipelineWireColKind, bool) {
	if (fmtCode != 0 && fmtCode != 1) || oid != pgDirectOIDBool {
		return 0, false
	}
	if fmtCode == 1 {
		return exprjit.WireColBool, true
	}
	return exprjit.WireColBoolText, true
}

func wireColFixedBytes(kind exprjit.PipelineWireColKind) uint64 {
	switch kind {
	case exprjit.WireColInt64, exprjit.WireColFloat64, exprjit.WireColTimestamp64:
		return 12
	case exprjit.WireColInt4:
		return 8
	case exprjit.WireColInt2:
		return 6
	case exprjit.WireColBool, exprjit.WireColBoolText:
		return 5
	case exprjit.WireColUUID16, exprjit.WireColUUID16Biased:
		return 20
	case exprjit.WireColInt64Text:
		return 24
	default:
		return 0
	}
}

func wireSpecsStaticMaxRowBytes(specs []exprjit.WireColSpec) (staticMax uint64, hasStrView bool) {
	staticMax = 7
	for _, sp := range specs {
		if sp.Kind == exprjit.WireColStrView16 {
			hasStrView = true
			continue
		}
		staticMax += wireColFixedBytes(sp.Kind)
	}
	return staticMax, hasStrView
}

func (c *directColumnarCache) wireBinaryColSpec(col *directColumnarCol, colIdx int, oid int32, fmtCode int16) (exprjit.WireColSpec, bool) {
	switch col.typ {
	case columnbatch.TypeInt64:
		kind, ok := wireColSpecForIntKind(oid, fmtCode)
		if !ok {
			return exprjit.WireColSpec{}, false
		}
		if oid == pgDirectOIDInt4 && (!col.hasMinMax || col.loI64 < math.MinInt32 || col.hiI64 > math.MaxInt32) {
			return exprjit.WireColSpec{}, false
		}
		if oid == pgDirectOIDInt2 && (!col.hasMinMax || col.loI64 < math.MinInt16 || col.hiI64 > math.MaxInt16) {
			return exprjit.WireColSpec{}, false
		}
		return exprjit.WireColSpec{Kind: kind, ColIdx: colIdx}, true
	case columnbatch.TypeFloat64:
		if fmtCode != 1 || oid != pgDirectOIDFloat8 {
			return exprjit.WireColSpec{}, false
		}
		return exprjit.WireColSpec{Kind: exprjit.WireColFloat64, ColIdx: colIdx}, true
	case columnbatch.TypeBool:
		kind, ok := wireColSpecForBool(oid, fmtCode)
		if !ok {
			return exprjit.WireColSpec{}, false
		}
		return exprjit.WireColSpec{Kind: kind, ColIdx: colIdx}, true
	case columnbatch.TypeBytes:
		return c.wireBinaryBytesSpec(col, colIdx, oid, fmtCode)
	default:
		return exprjit.WireColSpec{}, false
	}
}

func (c *directColumnarCache) wireBinaryBytesSpec(col *directColumnarCol, colIdx int, oid int32, fmtCode int16) (exprjit.WireColSpec, bool) {
	switch oid {
	case pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName:
		if (fmtCode != 0 && fmtCode != 1) || !col.ensureStrViews(c.rows) {
			return exprjit.WireColSpec{}, false
		}
		return exprjit.WireColSpec{Kind: exprjit.WireColStrView16, ColIdx: colIdx}, true
	case pgDirectOIDDate:
		if fmtCode != 0 || !col.ensureStrViews(c.rows) {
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
		if !col.ensureTemporal(tKind, c.rows) || (col.hasMinMaxTS && col.loTS < math.MinInt64+exprjit.PGEpochUnixMicros) {
			return exprjit.WireColSpec{}, false
		}
		return exprjit.WireColSpec{Kind: exprjit.WireColTimestamp64, ColIdx: colIdx}, true
	case pgDirectOIDUUID:
		if fmtCode == 1 && col.ensureUUID(c.rows) {
			return exprjit.WireColSpec{Kind: exprjit.WireColUUID16Biased, ColIdx: colIdx}, true
		}
		if fmtCode == 0 && col.ensureStrViews(c.rows) {
			return exprjit.WireColSpec{Kind: exprjit.WireColStrView16, ColIdx: colIdx}, true
		}
		return exprjit.WireColSpec{}, false
	default:
		return exprjit.WireColSpec{}, false
	}
}

func (c *directColumnarCache) wireBinaryMeta(oids []int32, formats []int16) (wb *exprjit.CompiledWireBinary, specs [exprjit.MaxCols]exprjit.WireColSpec, anyNulls bool, ok bool) {
	width := len(oids)
	if width == 0 || width > exprjit.MaxCols {
		return nil, specs, false, false
	}
	for i := range width {
		col := c.outCol(i)
		anyNulls = anyNulls || col.hasNulls
		spec, okSpec := c.wireBinaryColSpec(col, i, oids[i], pgDirectFormatFor(formats, i))
		if !okSpec {
			return nil, specs, false, false
		}
		specs[i] = spec
	}
	var err error
	wb, err = query.SharedExprJIT().CompileWire(specs[:width])
	return wb, specs, anyNulls, err == nil && wb != nil
}

func (c *directColumnarCache) wireBinaryNeedBytes(
	wb *exprjit.CompiledWireBinary, specs []exprjit.WireColSpec, lo, hi int, selIdx []uint32,
) (needBytes int, maxRowBytes int, ok bool) {
	useSel := len(selIdx) > 0
	nRows := hi - lo
	if useSel {
		nRows = len(selIdx)
	}
	if nRows <= 0 {
		return 0, 0, true
	}
	if wb.Plan().FixedWidthOnly() {
		maxRow := int(wb.Plan().MaxRowBytes())
		if nRows > math.MaxInt/maxRow {
			return 0, 0, false
		}
		return nRows * maxRow, maxRow, true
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
	for k := range nRows {
		r := lo + k
		if useSel {
			r = int(selIdx[k])
			if r < 0 || r >= c.rows {
				return 0, 0, false
			}
		}
		rowBytes := uint64(7)
		for i := range specs {
			col := c.outCol(i)
			if col.isNull(r) {
				rowBytes += 4
				continue
			}
			if specs[i].Kind == exprjit.WireColStrView16 {
				sLen := uint64(col.strViews[r].Len)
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

func (c *directColumnarCache) tryEncodeWireBinary(
	dst []byte, start, lo, hi int, selIdx []uint32, oids []int32, formats []int16, maxBytes int,
) ([]byte, int64, bool) {
	wb, specs, anyNulls, ok := c.wireBinaryMeta(oids, formats)
	if !ok {
		return dst[:start], 0, false
	}
	if len(selIdx) == 0 && anyNulls && (lo&63) != 0 {
		return dst[:start], 0, false
	}
	needBytes, maxSingle, okSz := c.wireBinaryNeedBytes(wb, specs[:len(oids)], lo, hi, selIdx)
	if !okSz || maxSingle > pgDirectMaxDataRowBytes {
		return dst[:start], 0, false
	}
	return c.encodeWireBinaryWithMeta(dst, start, lo, hi, selIdx, wb, specs[:len(oids)], anyNulls, needBytes, maxBytes)
}

func (c *directColumnarCache) encodeWireBinaryWithMeta(
	dst []byte, start, lo, hi int, selIdx []uint32,
	wb *exprjit.CompiledWireBinary, specs []exprjit.WireColSpec, anyNulls bool, needBytes, maxBytes int,
) ([]byte, int64, bool) {
	useSel := len(selIdx) > 0
	var nRows int
	if useSel {
		nRows = len(selIdx)
	} else {
		if anyNulls && (lo&63) != 0 {
			return dst[:start], 0, false
		}
		nRows = hi - lo
	}
	if maxBytes > 0 && needBytes > maxBytes {
		return dst[:start], 0, false
	}
	out := dst[:start]
	if cap(out)-start < needBytes {
		next := make([]byte, start, max(cap(out)*2, start+needBytes))
		copy(next, out)
		out = next
	}
	in := wireBinaryInputPool.Get()
	defer wireBinaryInputPool.Put(in)
	in.Out = out[start : start+needBytes]
	rowLo, rowHi, nw := lo, hi, lo>>6
	if useSel {
		rowLo, rowHi, nw = 0, c.rows, 0
		in.RowCount, in.SelIndices = c.rows, selIdx
	} else {
		in.RowCount = nRows
	}
	for i := range specs {
		col := c.outCol(i)
		switch specs[i].Kind {
		case exprjit.WireColFloat64:
			in.F64Cols[i] = col.floats[rowLo:rowHi]
		case exprjit.WireColBool, exprjit.WireColBoolText:
			if !col.ensureBoolInts(c.rows) {
				return dst[:start], 0, false
			}
			in.Cols[i] = col.boolInts[rowLo:rowHi]
		case exprjit.WireColTimestamp64:
			in.Cols[i] = col.tsMicros[rowLo:rowHi]
		case exprjit.WireColUUID16, exprjit.WireColUUID16Biased:
			in.Cols[i] = col.uuidHi[rowLo:rowHi]
			in.UUIDLoCols[i] = col.uuidLo[rowLo:rowHi]
		case exprjit.WireColStrView16:
			in.StrCols[i] = col.strViews[rowLo:rowHi]
			in.StrArenas[i] = col.strArena.Bytes()
		default:
			in.Cols[i] = col.ints[rowLo:rowHi]
		}
		if col.hasNulls {
			in.ColNulls[i] = col.nulls[nw:]
		}
	}
	written, err := wb.Emit(in)
	if err != nil {
		return dst[:start], 0, false
	}
	return out[:start+written], int64(nRows), true
}

func appendScaledInt64Exact(dst []byte, v int64, scale int) []byte {
	if scale <= 0 {
		return strconv.AppendInt(dst, v, 10)
	}
	u := uint64(v)
	if v < 0 {
		u = 0 - u
		dst = append(dst, '-')
	}
	var digits [24]byte
	s := strconv.AppendUint(digits[:0], u, 10)
	if len(s) <= scale {
		dst = append(dst, '0', '.')
		for range scale - len(s) {
			dst = append(dst, '0')
		}
		return append(dst, s...)
	}
	split := len(s) - scale
	dst = append(dst, s[:split]...)
	dst = append(dst, '.')
	return append(dst, s[split:]...)
}

func appendPGDirectDecimal(dst []byte, v int64, scale int8, oid int32, format int16) ([]byte, bool) {
	if format != 0 || oid != pgDirectOIDNumeric {
		return dst, false
	}
	var buf [48]byte
	return pgv3enc.AppendBytes(dst, appendScaledInt64Exact(buf[:0], v, int(scale))), true
}

func (c *directColumnarCache) appendRow(dst []byte, row int, oids []int32, formats []int16) ([]byte, bool) {
	width := len(oids)
	out, rowStart := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		col := c.outCol(i)
		fmtCode := pgDirectFormatFor(formats, i)
		if col.isNull(row) {
			out = pgv3enc.AppendNull(out)
			continue
		}
		var ok bool
		switch col.typ {
		case columnbatch.TypeInt64:
			if oids[i] == pgDirectOIDFloat8 {
				out, ok = appendPGDirectFloat64(out, float64(col.ints[row]), oids[i], fmtCode)
			} else {
				out, ok = appendPGDirectInt64(out, col.ints[row], oids[i], fmtCode)
			}
		case columnbatch.TypeDecimal:
			out, ok = appendPGDirectDecimal(out, col.ints[row], col.scale, oids[i], fmtCode)
		case columnbatch.TypeFloat64:
			out, ok = appendPGDirectFloat64(out, col.floats[row], oids[i], fmtCode)
		case columnbatch.TypeBool:
			out, ok = appendPGDirectBool(out, col.boolVal(row), oids[i], fmtCode)
		case columnbatch.TypeBytes:
			if col.tsBuilt.Load() && col.tsOK && (oids[i] == pgDirectOIDTimestamptz || oids[i] == pgDirectOIDTimestamp) && col.tsKind != typedDate {
				out, ok = appendPGDirectTemporalMicros(out, col.tsMicros[row], oids[i], fmtCode)
			} else {
				off, ln := col.byteOff[row], col.byteLen[row]
				out, ok = appendPGDirectColumnarBytes(out, col.arena[off:off+ln], oids[i], fmtCode)
			}
		case columnbatch.TypeDynamic:
			off, ln := col.byteOff[row], col.byteLen[row]
			out, ok = appendPGDirectJSONRaw(out, col.arena[off:off+ln], oids[i], fmtCode)
		}
		if !ok {
			return dst, false
		}
	}
	return pgv3enc.FinishDataRow(out, rowStart), true
}

func (c *directColumnarCache) allInt8TextMeta(oids []int32, formats []int16) (int, bool) {
	width := len(oids)
	if !c.allInt8NoNull || len(c.projOverride) != 0 || width == 0 || width > 8 || len(formats) > 1 || (len(formats) == 1 && formats[0] != 0) {
		return 0, false
	}
	for i := range width {
		if oids[i] != pgDirectOIDInt8 {
			return 0, false
		}
	}
	return 7 + width*24, true
}

func (c *directColumnarCache) appendInt8TextRow(dst []byte, row, width, rowMax int) []byte {
	if cap(dst)-len(dst) < rowMax {
		next := make([]byte, len(dst), max(cap(dst)*2, len(dst)+rowMax))
		copy(next, dst)
		dst = next
	}
	pos := len(dst)
	buf := dst[:pos+rowMax]
	buf[pos] = 'D'
	binary.BigEndian.PutUint16(buf[pos+5:pos+7], uint16(width))
	cur := pos + 7
	for i := range width {
		cur = writeDirectInt64TextAt(buf, cur, c.cols[c.projPos[i]].ints[row])
	}
	binary.BigEndian.PutUint32(buf[pos+1:pos+5], uint32(cur-pos-1))
	return buf[:cur]
}

func (c *directColumnarCache) encodeRows(
	dst []byte,
	start int,
	lo, hi int,
	desc bool,
	oids []int32,
	formats []int16,
	maxBytes int,
	singleRow bool,
) ([]byte, int64, bool) {
	width := len(oids)
	projPos := c.projPos
	cols := c.cols
	nRows := hi - lo
	limit := maxBytes
	if singleRow {
		limit = maxBytes + 1
	}
	if !desc && nRows >= 4 {
		if out, rows, ok := c.tryEncodeWireBinary(dst, start, lo, hi, nil, oids, formats, limit); ok {
			return out, rows, true
		}
	}

	// Zero-overhead fast path: non-null BIGINT columns with uniform text format.
	if rowMax, okText := c.allInt8TextMeta(oids, formats); okText {
		if !desc && width == 3 && cap(dst)-start >= nRows*rowMax && nRows*rowMax <= maxBytes {
			buf := dst[:start+nRows*rowMax]
			pos := start
			c0 := cols[projPos[0]].ints[lo:hi]
			c1 := cols[projPos[1]].ints[lo:hi]
			c2 := cols[projPos[2]].ints[lo:hi]
			for k := range nRows {
				rowStart := pos
				buf[pos] = 'D'
				buf[pos+5], buf[pos+6] = 0, 3
				pos += 7
				pos = writeDirectInt64TextAt(buf, pos, c0[k])
				pos = writeDirectInt64TextAt(buf, pos, c1[k])
				pos = writeDirectInt64TextAt(buf, pos, c2[k])
				binary.BigEndian.PutUint32(buf[rowStart+1:rowStart+5], uint32(pos-rowStart-1))
			}
			return buf[:pos], int64(nRows), true
		}
		out := dst[:start]
		for k := range nRows {
			row := lo + k
			if desc {
				row = hi - 1 - k
			}
			out = c.appendInt8TextRow(out, row, width, rowMax)
			if len(out)-start > limit {
				return dst[:start], 0, false
			}
		}
		return out, int64(nRows), true
	}

	out := dst
	for k := range nRows {
		row := lo + k
		if desc {
			row = hi - 1 - k
		}
		var ok bool
		if out, ok = c.appendRow(out, row, oids, formats); !ok {
			return dst[:start], 0, false
		}
		if len(out)-start > limit {
			return dst[:start], 0, false
		}
	}
	return out, int64(nRows), true
}
