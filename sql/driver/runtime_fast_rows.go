package driver

import (
	sqldriver "database/sql/driver"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

type fastQueryResult struct {
	res     query.Result
	cols    []query.ResultColumn
	cells   []query.Cell
	rawBuf  []byte
	textBuf []byte
}

var fastQueryResultPool = memlife.NewPool[fastQueryResult](nil, (*fastQueryResult).resetForPool)

func (fr *fastQueryResult) reset(headers []string, numRows int) {
	numCols := len(headers)
	fr.rawBuf = fr.rawBuf[:0]
	fr.textBuf = fr.textBuf[:0]
	if cap(fr.cols) < numCols {
		fr.cols = make([]query.ResultColumn, numCols)
	} else {
		fr.cols = fr.cols[:numCols]
	}
	totalCells := numCols * numRows
	if totalCells == 0 {
		fr.cells = fr.cells[:0]
		for i := range numCols {
			fr.cols[i] = query.ResultColumn{Header: headers[i]}
		}
	} else {
		if cap(fr.cells) < totalCells {
			fr.cells = make([]query.Cell, totalCells)
		} else {
			fr.cells = fr.cells[:totalCells]
		}
		for i := range numCols {
			start := i * numRows
			fr.cols[i] = query.ResultColumn{
				Header: headers[i],
				Cells:  fr.cells[start : start+numRows : start+numRows],
			}
		}
	}
	fr.res.Columns = fr.cols
	fr.res.RowCount = numRows
}

func (fr *fastQueryResult) setSingleInt64(headers []string, v int64) (query.Cursor, error) {
	fr.reset(headers, 1)
	if len(fr.res.Columns) > 0 {
		fr.res.Columns[0].Cells[0] = query.Int64Cell(v)
	}
	return query.NewResultCursor(&fr.res)
}

func (fr *fastQueryResult) appendFloat64Cell(v float64) query.Cell {
	start := len(fr.rawBuf)
	fr.rawBuf = pginput.AppendFloat8(fr.rawBuf, v)
	return query.FloatSpellingCell(v, fr.rawBuf[start:len(fr.rawBuf):len(fr.rawBuf)])
}

func (fr *fastQueryResult) appendTextCell(raw []byte) (query.Cell, error) {
	simple := true
	for _, b := range raw {
		if b < 0x20 || b >= 0x80 || b == '"' || b == '\\' {
			simple = false
			break
		}
	}
	if simple {
		start := len(fr.rawBuf)
		fr.rawBuf = append(fr.rawBuf, '"')
		fr.rawBuf = append(fr.rawBuf, raw...)
		fr.rawBuf = append(fr.rawBuf, '"')
		return query.QuotedStringCell(fr.rawBuf[start:len(fr.rawBuf):len(fr.rawBuf)]), nil
	}
	tStart := len(fr.textBuf)
	fr.textBuf = append(fr.textBuf, raw...)
	text := byteview.String(fr.textBuf[tStart:len(fr.textBuf):len(fr.textBuf)])
	var cell query.Cell
	var err error
	fr.rawBuf, cell, err = query.AppendTextCell(fr.rawBuf, text)
	return cell, err
}

func (fr *fastQueryResult) resetForPool() bool {
	fr.res = query.Result{}
	fr.cells = memlife.ResetSlice(fr.cells, 16384)
	fr.cols = memlife.ResetSlice(fr.cols, 1024)
	fr.rawBuf = memlife.ReuseBytes(fr.rawBuf, 1<<20)
	fr.textBuf = memlife.ReuseBytes(fr.textBuf, 1<<20)
	return true
}

func (fr *fastQueryResult) release() {
	fastQueryResultPool.Put(fr)
}

func (p *Prepared) finishFastResult(op *preparedCall, dst *Cursor, fr *fastQueryResult, cur query.Cursor, err error) error {
	if err != nil {
		fr.release()
		return p.fail(op.finish(err))
	}
	rowset := p.session.conn.resetRows(p.statement, cur, nil)
	p.session.conn.open = true
	if err = op.finish(nil); err != nil {
		_ = rowset.Close()
		fr.release()
		return p.fail(err)
	}
	*dst = Cursor{session: p.session, prepared: p, rows: rowset, fastResult: fr}
	p.session.current = dst
	return nil
}

func (p *Prepared) finishFastJoinRows(op *preparedCall, dst *Cursor, src sqldriver.Rows) error {
	fr := fastQueryResultPool.Get()
	jr := src.(*vrs1JoinRows)
	cur, err := jr.materializeIntoResult(fr)
	jr.releaseToPool()
	return p.finishFastResult(op, dst, fr, cur, err)
}

func materializeVRS1AggIntoResult[A any](
	fr *fastQueryResult,
	numCols int,
	groupKind durable.TypedColumnKind,
	aggOutputs []A,
	aggOf func(*A) (sqlast.AggKind, durable.TypedColumnKind),
	numAggOutputs int,
	groupOrder []int,
	cur, end int,
	groupKeys []vrs1GroupKey,
	groupAggs []vrs1AggAcc,
	groupTextArena []byte,
	aggTextArena []byte,
	fastSumMode bool,
	groupHits []int64,
	fastCounts []int64,
	fastSums []int64,
) (query.Cursor, error) {
	numRows := end - cur
	cols := fr.res.Columns
	for outRow := range numRows {
		gi := groupOrder[cur+outRow]
		base := gi * numAggOutputs
		for i := range numCols {
			if i >= numAggOutputs {
				cols[i].Cells[outRow] = query.NullCell()
				continue
			}
			agg, colKind := aggOf(&aggOutputs[i])
			if agg == sqlast.AggNone {
				k := &groupKeys[gi]
				if k.isNull {
					cols[i].Cells[outRow] = query.NullCell()
					continue
				}
				switch groupKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					cols[i].Cells[outRow] = query.Int64Cell(k.i64)
				case durable.TypedColFloat64:
					cols[i].Cells[outRow] = fr.appendFloat64Cell(k.f64)
				case durable.TypedColBool:
					cols[i].Cells[outRow] = query.BoolCell(k.bol)
				case durable.TypedColText:
					cell, err := fr.appendTextCell(groupTextArena[k.tOff : k.tOff+k.tLen])
					if err != nil {
						return query.Cursor{}, err
					}
					cols[i].Cells[outRow] = cell
				default:
					cols[i].Cells[outRow] = query.NullCell()
				}
				continue
			}
			if fastSumMode {
				if agg == sqlast.AggCount {
					cols[i].Cells[outRow] = query.Int64Cell(groupHits[gi])
					continue
				}
				cnt := fastCounts[gi]
				if cnt == 0 {
					cols[i].Cells[outRow] = query.NullCell()
					continue
				}
				if agg == sqlast.AggSum {
					cols[i].Cells[outRow] = query.Int64Cell(fastSums[gi])
				} else {
					cols[i].Cells[outRow] = fr.appendFloat64Cell(float64(fastSums[gi]) / float64(cnt))
				}
				continue
			}
			acc := &groupAggs[base+i]
			if agg == sqlast.AggCount {
				cols[i].Cells[outRow] = query.Int64Cell(acc.count)
				continue
			}
			if !acc.hasVal {
				cols[i].Cells[outRow] = query.NullCell()
				continue
			}
			switch agg {
			case sqlast.AggSum:
				if colKind == durable.TypedColInt64 || colKind == durable.TypedColTimestamp {
					cols[i].Cells[outRow] = query.Int64Cell(acc.sumI64)
				} else {
					cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.sumF64)
				}
			case sqlast.AggAvg:
				if colKind == durable.TypedColInt64 || colKind == durable.TypedColTimestamp {
					cols[i].Cells[outRow] = fr.appendFloat64Cell(float64(acc.sumI64) / float64(acc.count))
				} else {
					cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.sumF64 / float64(acc.count))
				}
			case sqlast.AggMin:
				switch colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					cols[i].Cells[outRow] = query.Int64Cell(acc.minI64)
				case durable.TypedColFloat64:
					cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.minF64)
				case durable.TypedColBool:
					cols[i].Cells[outRow] = query.BoolCell(acc.minBol)
				case durable.TypedColText:
					cell, err := fr.appendTextCell(aggTextArena[acc.minOff : acc.minOff+acc.minLen])
					if err != nil {
						return query.Cursor{}, err
					}
					cols[i].Cells[outRow] = cell
				default:
					cols[i].Cells[outRow] = query.NullCell()
				}
			case sqlast.AggMax:
				switch colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					cols[i].Cells[outRow] = query.Int64Cell(acc.maxI64)
				case durable.TypedColFloat64:
					cols[i].Cells[outRow] = fr.appendFloat64Cell(acc.maxF64)
				case durable.TypedColBool:
					cols[i].Cells[outRow] = query.BoolCell(acc.maxBol)
				case durable.TypedColText:
					cell, err := fr.appendTextCell(aggTextArena[acc.maxOff : acc.maxOff+acc.maxLen])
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

func (r *vrs1JoinRows) materializeIntoResult(fr *fastQueryResult) (query.Cursor, error) {
	headers := r.plan.outHeaders
	if r.closed || r.cur >= r.end {
		fr.reset(headers, 0)
		return query.NewResultCursor(&fr.res)
	}
	fr.reset(headers, r.end-r.cur)
	keys, keyArena := r.groupKeysAndArena()
	return materializeVRS1AggIntoResult(
		fr, len(headers), r.plan.groupKind, r.plan.aggOutputs,
		func(ao *vrs1JoinAggOutput) (sqlast.AggKind, durable.TypedColumnKind) { return ao.agg, ao.colKind },
		r.numAggOutputs, r.groupOrder, r.cur, r.end,
		keys, r.groupAggs, keyArena, r.aggTextArena,
		r.fastSumMode, r.groupHits, r.fastCounts, r.fastSums,
	)
}

func (p *Prepared) finishComplexRouterRows(op *preparedCall, dst *Cursor, src sqldriver.Rows) error {
	fr := fastQueryResultPool.Get()
	cr := src.(*complexRouterRows)
	cur, err := cr.materializeIntoResult(fr)
	_ = cr.Close()
	return p.finishFastResult(op, dst, fr, cur, err)
}

func (p *Prepared) finishFastRows(op *preparedCall, dst *Cursor, src sqldriver.Rows, isVRS1 bool) error {
	fr := fastQueryResultPool.Get()
	var cur query.Cursor
	var err error
	if isVRS1 {
		vr := src.(*vrs1Rows)
		cur, err = vr.materializeIntoResult(fr)
		vr.releaseToPool()
	} else {
		pr := src.(*pgftsCountRows)
		cols := pr.cols
		val := pr.val
		_ = pr.Close()
		cur, err = fr.setSingleInt64(cols, val)
	}
	return p.finishFastResult(op, dst, fr, cur, err)
}
