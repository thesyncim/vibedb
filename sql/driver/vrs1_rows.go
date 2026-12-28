package driver

import (
	sqldriver "database/sql/driver"
	"io"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func (r *vrs1Rows) materializeIntoResult(fr *fastQueryResult) (query.Cursor, error) {
	headers := r.plan.outHeaders
	if r.closed || r.cur >= r.end {
		fr.reset(headers, 0)
		return query.NewResultCursor(&fr.res)
	}
	if r.plan.shape == vrs1ShapeCountAll {
		return fr.setSingleInt64(headers, r.countVal)
	}
	numRows := r.end - r.cur
	numCols := len(headers)
	fr.reset(headers, numRows)
	cols := fr.res.Columns

	if r.isAgg {
		for outRow := range numRows {
			pos := r.cur + outRow
			gi := r.groupOrder[pos]
			base := gi * r.numAggOutputs
			for i := range numCols {
				if i >= r.numAggOutputs {
					cols[i].Cells[outRow] = query.NullCell()
					continue
				}
				ao := r.plan.aggOutputs[i]
				if ao.agg == sqlast.AggNone {
					k := &r.groupKeys[gi]
					if k.isNull {
						cols[i].Cells[outRow] = query.NullCell()
						continue
					}
					switch r.plan.groupKind {
					case durable.TypedColInt64, durable.TypedColTimestamp:
						cols[i].Cells[outRow] = query.Int64Cell(k.i64)
					case durable.TypedColFloat64:
						cols[i].Cells[outRow] = fr.appendFloat64Cell(k.f64)
					case durable.TypedColBool:
						cols[i].Cells[outRow] = query.BoolCell(k.bol)
					case durable.TypedColText:
						cell, err := fr.appendTextCell(r.groupTextArena[k.tOff : k.tOff+k.tLen])
						if err != nil {
							return query.Cursor{}, err
						}
						cols[i].Cells[outRow] = cell
					default:
						cols[i].Cells[outRow] = query.NullCell()
					}
					continue
				}
				acc := &r.groupAggs[base+i]
				if ao.agg == sqlast.AggCount {
					cols[i].Cells[outRow] = query.Int64Cell(acc.count)
					continue
				}
				if !acc.hasVal {
					cols[i].Cells[outRow] = query.NullCell()
					continue
				}
				switch ao.agg {
				case sqlast.AggSum:
					if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
						cols[i].Cells[outRow] = query.Int64Cell(acc.sumI64)
					} else {
						cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.sumF64)
					}
				case sqlast.AggAvg:
					if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
						cols[i].Cells[outRow] = fr.appendFloat64Cell(float64(acc.sumI64) / float64(acc.count))
					} else {
						cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.sumF64 / float64(acc.count))
					}
				case sqlast.AggMin:
					switch ao.colKind {
					case durable.TypedColInt64, durable.TypedColTimestamp:
						cols[i].Cells[outRow] = query.Int64Cell(acc.minI64)
					case durable.TypedColFloat64:
						cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.minF64)
					case durable.TypedColBool:
						cols[i].Cells[outRow] = query.BoolCell(acc.minBol)
					case durable.TypedColText:
						cell, err := fr.appendTextCell(r.groupTextArena[acc.minOff : acc.minOff+acc.minLen])
						if err != nil {
							return query.Cursor{}, err
						}
						cols[i].Cells[outRow] = cell
					default:
						cols[i].Cells[outRow] = query.NullCell()
					}
				case sqlast.AggMax:
					switch ao.colKind {
					case durable.TypedColInt64, durable.TypedColTimestamp:
						cols[i].Cells[outRow] = query.Int64Cell(acc.maxI64)
					case durable.TypedColFloat64:
						cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.maxF64)
					case durable.TypedColBool:
						cols[i].Cells[outRow] = query.BoolCell(acc.maxBol)
					case durable.TypedColText:
						cell, err := fr.appendTextCell(r.groupTextArena[acc.maxOff : acc.maxOff+acc.maxLen])
						if err != nil {
							return query.Cursor{}, err
						}
						cols[i].Cells[outRow] = cell
					default:
						cols[i].Cells[outRow] = query.NullCell()
					}
				}
			}
		}
		return query.NewResultCursor(&fr.res)
	}

	if r.isPoint {
		if len(r.cachedCells) == numCols {
			row := r.cur
			for i := range numCols {
				cols[i].Cells[0] = r.cachedCells[i][row]
			}
			return query.NewResultCursor(&fr.res)
		}
		for i := range numCols {
			if i >= len(r.plan.colKinds) || r.pointNul[i] {
				cols[i].Cells[0] = query.NullCell()
				continue
			}
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				cols[i].Cells[0] = query.Int64Cell(r.pointInt[i])
			case durable.TypedColFloat64:
				cols[i].Cells[0] = fr.appendFloat64Cell(r.pointFlt[i])
			case durable.TypedColBool:
				cols[i].Cells[0] = query.BoolCell(r.pointBol[i])
			case durable.TypedColText:
				cell, err := fr.appendTextCell(r.pointTxt[i])
				if err != nil {
					return query.Cursor{}, err
				}
				cols[i].Cells[0] = cell
			default:
				cols[i].Cells[0] = query.NullCell()
			}
		}
		return query.NewResultCursor(&fr.res)
	}

	if len(r.cachedCells) == numCols && !r.reverseSeq && !r.useRowList && !r.lateMat {
		lo, hi := r.cur, r.end
		for i := range numCols {
			copy(cols[i].Cells, r.cachedCells[i][lo:hi])
		}
		return query.NewResultCursor(&fr.res)
	}

	for i := range numCols {
		dst := cols[i].Cells
		var cb *vrs1ColBuf
		if i < len(r.cachedCols) {
			cb = &r.cachedCols[i]
		} else if i < len(r.cols) {
			cb = &r.cols[i]
		} else {
			for outRow := range numRows {
				dst[outRow] = query.NullCell()
			}
			continue
		}
		if r.lateMat && r.lateMask[i] {
			nuls := r.lateNuls[i]
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				ints := r.lateInts[i]
				for outRow := range numRows {
					pos := r.cur + outRow
					if r.reverseSeq {
						pos = r.end - 1 - outRow
					}
					if nuls[pos] {
						dst[outRow] = query.NullCell()
					} else {
						dst[outRow] = query.Int64Cell(ints[pos])
					}
				}
			case durable.TypedColText:
				txts := r.lateTxts[i]
				for outRow := range numRows {
					pos := r.cur + outRow
					if r.reverseSeq {
						pos = r.end - 1 - outRow
					}
					if nuls[pos] {
						dst[outRow] = query.NullCell()
						continue
					}
					cell, err := fr.appendTextCell(txts[pos])
					if err != nil {
						return query.Cursor{}, err
					}
					dst[outRow] = cell
				}
			default:
				for outRow := range numRows {
					dst[outRow] = query.NullCell()
				}
			}
			continue
		}
		nulls := cb.nulls
		hasNulls := len(nulls) != 0
		switch cb.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			ints := cb.ints
			if !r.reverseSeq && !r.useRowList && !hasNulls {
				base := r.cur
				for outRow := range numRows {
					dst[outRow] = query.Int64Cell(ints[base+outRow])
				}
			} else if !r.reverseSeq && !r.useRowList {
				base := r.cur
				for outRow := range numRows {
					row := base + outRow
					if (nulls[row>>3] & (1 << (uint(row) & 7))) != 0 {
						dst[outRow] = query.NullCell()
					} else {
						dst[outRow] = query.Int64Cell(ints[row])
					}
				}
			} else {
				for outRow := range numRows {
					var row int
					if r.reverseSeq {
						row = r.end - 1 - outRow
					} else {
						pos := r.cur + outRow
						row = pos
						if r.useRowList {
							row = r.rowList[pos]
						}
					}
					if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
						dst[outRow] = query.NullCell()
					} else {
						dst[outRow] = query.Int64Cell(ints[row])
					}
				}
			}
		case durable.TypedColFloat64:
			floats := cb.floats
			for outRow := range numRows {
				var row int
				if r.reverseSeq {
					row = r.end - 1 - outRow
				} else {
					pos := r.cur + outRow
					row = pos
					if r.useRowList {
						row = r.rowList[pos]
					}
				}
				if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					dst[outRow] = query.NullCell()
				} else {
					dst[outRow] = fr.appendFloat64Cell(floats[row])
				}
			}
		case durable.TypedColBool:
			bools := cb.bools
			for outRow := range numRows {
				var row int
				if r.reverseSeq {
					row = r.end - 1 - outRow
				} else {
					pos := r.cur + outRow
					row = pos
					if r.useRowList {
						row = r.rowList[pos]
					}
				}
				if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					dst[outRow] = query.NullCell()
				} else {
					dst[outRow] = query.BoolCell(bools[row])
				}
			}
		case durable.TypedColText:
			spans := cb.tSpans
			for outRow := range numRows {
				var row int
				if r.reverseSeq {
					row = r.end - 1 - outRow
				} else {
					pos := r.cur + outRow
					row = pos
					if r.useRowList {
						row = r.rowList[pos]
					}
				}
				if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					dst[outRow] = query.NullCell()
					continue
				}
				cell, err := fr.appendTextCell(spans[row])
				if err != nil {
					return query.Cursor{}, err
				}
				dst[outRow] = cell
			}
		default:
			for outRow := range numRows {
				dst[outRow] = query.NullCell()
			}
		}
	}
	return query.NewResultCursor(&fr.res)
}

func (r *vrs1Rows) Columns() []string { return r.plan.outHeaders }

func (r *vrs1Rows) Close() error {
	if r.closed {
		return nil
	}
	r.releaseToPool()
	return nil
}

func (r *vrs1Rows) Next(dest []sqldriver.Value) error {
	if r.closed || r.cur >= r.end {
		return io.EOF
	}
	var pos, row int
	if r.reverseSeq {
		r.end--
		pos = r.end
		row = r.end
	} else {
		pos = r.cur
		r.cur++
		row = pos
		if r.useRowList {
			row = r.rowList[pos]
		}
	}
	if r.plan.shape == vrs1ShapeCountAll {
		if len(dest) > 0 {
			dest[0] = r.countVal
		}
		return nil
	}
	if r.isAgg {
		gi := r.groupOrder[pos]
		base := gi * r.numAggOutputs
		var tsCols []sqlast.TimestampTypeKind
		if r.stmt != nil {
			tsCols = r.stmt.timestampCols
		}
		for i := range dest {
			if i >= r.numAggOutputs {
				dest[i] = nil
				continue
			}
			ao := r.plan.aggOutputs[i]
			if ao.agg == sqlast.AggNone {
				k := &r.groupKeys[gi]
				if k.isNull {
					dest[i] = nil
					continue
				}
				switch r.plan.groupKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					dest[i] = k.i64
				case durable.TypedColFloat64:
					dest[i] = k.f64
				case durable.TypedColBool:
					dest[i] = k.bol
				case durable.TypedColText:
					raw := r.groupTextArena[k.tOff : k.tOff+k.tLen]
					if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
						if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
							dest[i] = parsed
							continue
						}
					}
					if len(raw) == 0 {
						dest[i] = []byte{}
					} else {
						dest[i] = raw
					}
				}
				continue
			}
			acc := &r.groupAggs[base+i]
			if ao.agg == sqlast.AggCount {
				dest[i] = acc.count
				continue
			}
			if !acc.hasVal {
				dest[i] = nil
				continue
			}
			switch ao.agg {
			case sqlast.AggSum:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					dest[i] = acc.sumI64
				} else {
					dest[i] = acc.sumF64
				}
			case sqlast.AggAvg:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					dest[i] = float64(acc.sumI64) / float64(acc.count)
				} else {
					dest[i] = acc.sumF64 / float64(acc.count)
				}
			case sqlast.AggMin:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					dest[i] = acc.minI64
				case durable.TypedColFloat64:
					dest[i] = acc.minF64
				case durable.TypedColBool:
					dest[i] = acc.minBol
				case durable.TypedColText:
					raw := r.groupTextArena[acc.minOff : acc.minOff+acc.minLen]
					if len(raw) == 0 {
						dest[i] = []byte{}
					} else {
						dest[i] = raw
					}
				}
			case sqlast.AggMax:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					dest[i] = acc.maxI64
				case durable.TypedColFloat64:
					dest[i] = acc.maxF64
				case durable.TypedColBool:
					dest[i] = acc.maxBol
				case durable.TypedColText:
					raw := r.groupTextArena[acc.maxOff : acc.maxOff+acc.maxLen]
					if len(raw) == 0 {
						dest[i] = []byte{}
					} else {
						dest[i] = raw
					}
				}
			}
		}
		return nil
	}

	var tsCols []sqlast.TimestampTypeKind
	if r.stmt != nil {
		tsCols = r.stmt.timestampCols
	}
	if r.isPoint {
		for i := range dest {
			if i >= len(r.plan.colKinds) || r.pointNul[i] {
				dest[i] = nil
				continue
			}
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dest[i] = r.pointInt[i]
			case durable.TypedColFloat64:
				dest[i] = r.pointFlt[i]
			case durable.TypedColBool:
				dest[i] = r.pointBol[i]
			case durable.TypedColText:
				raw := r.pointTxt[i]
				if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
					if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
						dest[i] = parsed
						continue
					}
				}
				if len(raw) == 0 {
					dest[i] = []byte{}
				} else {
					dest[i] = raw
				}
			default:
				dest[i] = nil
			}
		}
		return nil
	}

	for i := range dest {
		var cb *vrs1ColBuf
		if i < len(r.cachedCols) {
			cb = &r.cachedCols[i]
		} else if i < len(r.cols) {
			cb = &r.cols[i]
		} else {
			dest[i] = nil
			continue
		}
		if r.lateMat && r.lateMask[i] {
			if r.lateNuls[i][pos] {
				dest[i] = nil
				continue
			}
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				dest[i] = r.lateInts[i][pos]
			case durable.TypedColText:
				raw := r.lateTxts[i][pos]
				if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
					if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
						dest[i] = parsed
						continue
					}
				}
				if len(raw) == 0 {
					dest[i] = []byte{}
				} else {
					dest[i] = raw
				}
			}
			continue
		}
		if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
			dest[i] = nil
			continue
		}
		switch cb.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			dest[i] = cb.ints[row]
		case durable.TypedColFloat64:
			dest[i] = cb.floats[row]
		case durable.TypedColBool:
			dest[i] = cb.bools[row]
		case durable.TypedColText:
			raw := cb.tSpans[row]
			if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
				if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
					dest[i] = parsed
					continue
				}
			}
			if len(raw) == 0 {
				dest[i] = []byte{}
			} else {
				dest[i] = raw
			}
		default:
			dest[i] = nil
		}
	}
	return nil
}
