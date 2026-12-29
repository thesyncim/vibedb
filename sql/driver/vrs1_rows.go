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
		return materializeVRS1AggIntoResult(
			fr, numCols, r.plan.groupKind, r.plan.aggOutputs,
			func(ao *vrs1AggOutput) (sqlast.AggKind, durable.TypedColumnKind) { return ao.agg, ao.colKind },
			r.numAggOutputs, r.groupOrder, r.cur, r.end,
			r.groupKeys, r.groupAggs, r.groupTextArena, r.groupTextArena,
			false, nil, nil, nil,
		)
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
					row := r.rowIndexAt(outRow)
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
				row := r.rowIndexAt(outRow)
				if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					dst[outRow] = query.NullCell()
				} else {
					dst[outRow] = fr.appendFloat64Cell(floats[row])
				}
			}
		case durable.TypedColBool:
			bools := cb.bools
			for outRow := range numRows {
				row := r.rowIndexAt(outRow)
				if hasNulls && (nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					dst[outRow] = query.NullCell()
				} else {
					dst[outRow] = query.BoolCell(bools[row])
				}
			}
		case durable.TypedColText:
			spans := cb.tSpans
			for outRow := range numRows {
				row := r.rowIndexAt(outRow)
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

func (r *vrs1Rows) rowIndexAt(outRow int) int {
	if r.reverseSeq {
		return r.end - 1 - outRow
	}
	pos := r.cur + outRow
	if r.useRowList {
		return r.rowList[pos]
	}
	return pos
}

func (r *vrs1Rows) Columns() []string { return r.plan.outHeaders }

func (r *vrs1Rows) Close() error {
	if r.closed {
		return nil
	}
	r.releaseToPool()
	return nil
}

func formatVRS1TextValue(raw []byte, tsCols []sqlast.TimestampTypeKind, i int) sqldriver.Value {
	if i < len(tsCols) && tsCols[i] != sqlast.TimestampTypeNone {
		if parsed, ok := parseDriverTimestampBytesForKind(raw, tsCols[i]); ok {
			return parsed
		}
	}
	if len(raw) == 0 {
		return []byte{}
	}
	return raw
}

func formatVRS1GroupKeyValue(k *vrs1GroupKey, kind durable.TypedColumnKind, arena []byte, tsCols []sqlast.TimestampTypeKind, i int) sqldriver.Value {
	if k.isNull {
		return nil
	}
	switch kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		return k.i64
	case durable.TypedColFloat64:
		return k.f64
	case durable.TypedColBool:
		return k.bol
	case durable.TypedColText:
		return formatVRS1TextValue(arena[k.tOff:k.tOff+k.tLen], tsCols, i)
	default:
		return nil
	}
}

func formatVRS1TypedVal(kind durable.TypedColumnKind, iVal int64, fVal float64, bVal bool, off, length uint32, arena []byte) sqldriver.Value {
	switch kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		return iVal
	case durable.TypedColFloat64:
		return fVal
	case durable.TypedColBool:
		return bVal
	case durable.TypedColText:
		return formatVRS1TextValue(arena[off:off+length], nil, 0)
	default:
		return nil
	}
}

func formatVRS1AggValue(acc *vrs1AggAcc, agg sqlast.AggKind, colKind durable.TypedColumnKind, arena []byte) sqldriver.Value {
	if agg == sqlast.AggCount {
		return acc.count
	}
	if !acc.hasVal {
		return nil
	}
	switch agg {
	case sqlast.AggSum:
		if colKind == durable.TypedColInt64 || colKind == durable.TypedColTimestamp {
			return acc.sumI64
		}
		return acc.sumF64
	case sqlast.AggAvg:
		if colKind == durable.TypedColInt64 || colKind == durable.TypedColTimestamp {
			return float64(acc.sumI64) / float64(acc.count)
		}
		return acc.sumF64 / float64(acc.count)
	case sqlast.AggMin:
		return formatVRS1TypedVal(colKind, acc.minI64, acc.minF64, acc.minBol, acc.minOff, acc.minLen, arena)
	case sqlast.AggMax:
		return formatVRS1TypedVal(colKind, acc.maxI64, acc.maxF64, acc.maxBol, acc.maxOff, acc.maxLen, arena)
	}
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
				dest[i] = formatVRS1GroupKeyValue(&r.groupKeys[gi], r.plan.groupKind, r.groupTextArena, tsCols, i)
				continue
			}
			dest[i] = formatVRS1AggValue(&r.groupAggs[base+i], ao.agg, ao.colKind, r.groupTextArena)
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
				dest[i] = formatVRS1TextValue(r.pointTxt[i], tsCols, i)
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
				dest[i] = formatVRS1TextValue(r.lateTxts[i][pos], tsCols, i)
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
			dest[i] = formatVRS1TextValue(cb.tSpans[row], tsCols, i)
		default:
			dest[i] = nil
		}
	}
	return nil
}
