package driver

import (
	sqldriver "database/sql/driver"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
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

func (p *Prepared) finishComplexRouterRows(op *preparedCall, dst *Cursor, src sqldriver.Rows) error {
	fr := fastQueryResultPool.Get()
	cr := src.(*complexRouterRows)
	cur, err := cr.materializeIntoResult(fr)
	_ = cr.Close()
	return p.finishFastResult(op, dst, fr, cur, err)
}

func (p *Prepared) finishFastRows(op *preparedCall, dst *Cursor, src sqldriver.Rows) error {
	fr := fastQueryResultPool.Get()
	pr := src.(*pgftsCountRows)
	cols := pr.cols
	val := pr.val
	_ = pr.Close()
	cur, err := fr.setSingleInt64(cols, val)
	return p.finishFastResult(op, dst, fr, cur, err)
}
