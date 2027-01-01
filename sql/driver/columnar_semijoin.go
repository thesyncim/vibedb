package driver

import (
	"context"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

type columnarSemiJoinMatch struct {
	mode        columnbatch.JoinMode
	dimTable    *table
	factJoinCol int
	dimJoinCol  int
	factPreds   []query.CompressedPredicate
	dimPreds    []query.CompressedPredicate
	dimWhere    *sqlast.Expr
	factWhere   *sqlast.Expr
}

func matchColumnarExistsSubquery(sub *sqlast.SelectStmt, factTbl, dimTbl *table, args []any, sc *columnarJoinScratch) (factCol, dimCol int, ok bool) {
	if sub == nil || sub.Set != nil || sub.With != nil || sub.GroupBy != nil || sub.Having != nil ||
		len(sub.OrderBy) > 0 || sub.Limit != nil || sub.Offset != nil || sub.Correlation == nil {
		return -1, -1, false
	}
	if len(sub.From) != 1 || sub.From[0].Kind != sqlast.RelationTable || sub.Where == nil {
		return -1, -1, false
	}
	var termsBuf [16]*sqlast.Expr
	terms := flattenAndExprs(sub.Where, termsBuf[:0])
	factCol, dimCol = -1, -1
	for _, term := range terms {
		if term.Kind == sqlast.ExprCompare && term.Op == sqlast.OpEq && !term.Negated && term.Subquery == nil && term.RightPath != nil {
			if outerCol, bound := lookupCorrKey(sub.Correlation, term.RightPath); bound {
				if factCol >= 0 {
					return -1, -1, false // multi-column correlation falls back
				}
				dc, dok := dimTbl.resolveTopLevelColumnIndex(term.Path)
				fc, fok := factTbl.resolveTopLevelColumnIndex(&sqlast.PathExpr{Segments: []sqlast.Segment{{Key: outerCol}}})
				if !dok || !fok {
					return -1, -1, false
				}
				factCol, dimCol = fc, dc
				continue
			}
			if outerCol, bound := lookupCorrKey(sub.Correlation, term.Path); bound {
				if factCol >= 0 {
					return -1, -1, false
				}
				dc, dok := dimTbl.resolveTopLevelColumnIndex(term.RightPath)
				fc, fok := factTbl.resolveTopLevelColumnIndex(&sqlast.PathExpr{Segments: []sqlast.Segment{{Key: outerCol}}})
				if !dok || !fok {
					return -1, -1, false
				}
				factCol, dimCol = fc, dc
				continue
			}
		}
		if term.Subquery != nil || term.RightPath != nil {
			return -1, -1, false
		}
		sc.tmpPreds[0] = sc.tmpPreds[0][:0]
		sc.tmpPreds[1] = sc.tmpPreds[1][:0]
		if !extractJoinCompressedPreds(term, [2]*table{dimTbl, factTbl}, args, sc, &sc.tmpPreds) || len(sc.tmpPreds[1]) != 0 {
			return -1, -1, false
		}
		sc.preds[1] = append(sc.preds[1], sc.tmpPreds[0]...)
	}
	if factCol < 0 || dimCol < 0 {
		return -1, -1, false
	}
	return factCol, dimCol, true
}

func matchColumnarInSubquery(term *sqlast.Expr, factTbl, dimTbl *table, args []any, sc *columnarJoinScratch) (factCol, dimCol int, ok bool) {
	// Strictly decline NOT IN to preserve SQL 3VL NULL-in-subquery semantics.
	if term.Negated || term.Subquery == nil || term.Path == nil {
		return -1, -1, false
	}
	sub := term.Subquery
	if sub.Set != nil || sub.With != nil || sub.GroupBy != nil || sub.Having != nil ||
		len(sub.OrderBy) > 0 || sub.Limit != nil || sub.Offset != nil || sub.Correlation != nil {
		return -1, -1, false
	}
	if len(sub.From) != 1 || sub.From[0].Kind != sqlast.RelationTable || len(sub.Columns) != 1 {
		return -1, -1, false
	}
	col := &sub.Columns[0]
	if col.Agg != sqlast.AggNone || col.Scalar != nil || col.Window != nil || col.Path == nil {
		return -1, -1, false
	}
	fc, fok := factTbl.resolveTopLevelColumnIndex(term.Path)
	dc, dok := dimTbl.resolveTopLevelColumnIndex(col.Path)
	if !fok || !dok {
		return -1, -1, false
	}
	if sub.Where != nil {
		sc.tmpPreds[0] = sc.tmpPreds[0][:0]
		sc.tmpPreds[1] = sc.tmpPreds[1][:0]
		if !extractJoinCompressedPreds(sub.Where, [2]*table{dimTbl, factTbl}, args, sc, &sc.tmpPreds) || len(sc.tmpPreds[1]) != 0 {
			return -1, -1, false
		}
		sc.preds[1] = append(sc.preds[1], sc.tmpPreds[0]...)
	}
	return fc, dc, true
}

func (s *stmt) matchColumnarSemiJoinLocked(sel *sqlast.SelectStmt, factTbl *table, args []any, sc *columnarJoinScratch) (columnarSemiJoinMatch, bool) {
	var m columnarSemiJoinMatch
	var termsBuf [16]*sqlast.Expr
	terms := flattenAndExprs(sel.Where, termsBuf[:0])
	foundSub := false
	for _, term := range terms {
		switch term.Kind {
		case sqlast.ExprNot:
			if foundSub || len(term.Kids) != 1 || term.Kids[0].Kind != sqlast.ExprExists {
				return m, false
			}
			ex := term.Kids[0]
			if ex.Subquery == nil || len(ex.Subquery.From) != 1 || ex.Subquery.From[0].Kind != sqlast.RelationTable {
				return m, false
			}
			dimTbl := s.conn.db.tables.get(ex.Subquery.From[0].Name)
			if dimTbl == nil || !dimTbl.isColumnar() || len(dimTbl.columnarCols) == 0 {
				return m, false
			}
			fc, dc, ok := matchColumnarExistsSubquery(ex.Subquery, factTbl, dimTbl, args, sc)
			if !ok {
				return m, false
			}
			mode := columnbatch.JoinAnti
			if ex.Negated {
				mode = columnbatch.JoinSemi
			}
			m.mode, m.dimTable, m.factJoinCol, m.dimJoinCol, m.dimWhere = mode, dimTbl, fc, dc, ex.Subquery.Where
			foundSub = true
		case sqlast.ExprExists:
			if foundSub || term.Subquery == nil || len(term.Subquery.From) != 1 || term.Subquery.From[0].Kind != sqlast.RelationTable {
				return m, false
			}
			dimTbl := s.conn.db.tables.get(term.Subquery.From[0].Name)
			if dimTbl == nil || !dimTbl.isColumnar() || len(dimTbl.columnarCols) == 0 {
				return m, false
			}
			fc, dc, ok := matchColumnarExistsSubquery(term.Subquery, factTbl, dimTbl, args, sc)
			if !ok {
				return m, false
			}
			mode := columnbatch.JoinSemi
			if term.Negated {
				mode = columnbatch.JoinAnti
			}
			m.mode, m.dimTable, m.factJoinCol, m.dimJoinCol, m.dimWhere = mode, dimTbl, fc, dc, term.Subquery.Where
			foundSub = true
		case sqlast.ExprIn:
			if term.Subquery == nil {
				sc.tmpPreds[0] = sc.tmpPreds[0][:0]
				sc.tmpPreds[1] = sc.tmpPreds[1][:0]
				if !extractJoinCompressedPreds(term, [2]*table{factTbl, nil}, args, sc, &sc.tmpPreds) || len(sc.tmpPreds[1]) != 0 {
					return m, false
				}
				sc.preds[0] = append(sc.preds[0], sc.tmpPreds[0]...)
				continue
			}
			if foundSub || term.Negated || len(term.Subquery.From) != 1 || term.Subquery.From[0].Kind != sqlast.RelationTable {
				return m, false
			}
			dimTbl := s.conn.db.tables.get(term.Subquery.From[0].Name)
			if dimTbl == nil || !dimTbl.isColumnar() || len(dimTbl.columnarCols) == 0 {
				return m, false
			}
			fc, dc, ok := matchColumnarInSubquery(term, factTbl, dimTbl, args, sc)
			if !ok {
				return m, false
			}
			m.mode, m.dimTable, m.factJoinCol, m.dimJoinCol, m.dimWhere = columnbatch.JoinSemi, dimTbl, fc, dc, term.Subquery.Where
			foundSub = true
		default:
			if term.Subquery != nil || term.RightPath != nil {
				return m, false
			}
			sc.tmpPreds[0] = sc.tmpPreds[0][:0]
			sc.tmpPreds[1] = sc.tmpPreds[1][:0]
			if !extractJoinCompressedPreds(term, [2]*table{factTbl, nil}, args, sc, &sc.tmpPreds) || len(sc.tmpPreds[1]) != 0 {
				return m, false
			}
			sc.preds[0] = append(sc.preds[0], sc.tmpPreds[0]...)
		}
	}
	if !foundSub {
		return m, false
	}
	m.factPreds = sc.preds[0]
	m.dimPreds = sc.preds[1]
	ft := factTbl.columnarCols[m.factJoinCol].Type
	dt := m.dimTable.columnarCols[m.dimJoinCol].Type
	if ft != dt {
		return m, false
	}
	switch ft {
	case columnbatch.TypeInt64, columnbatch.TypeBytes:
	case columnbatch.TypeDecimal:
		if factTbl.columnarCols[m.factJoinCol].Scale != 0 || m.dimTable.columnarCols[m.dimJoinCol].Scale != 0 {
			return m, false
		}
	default:
		return m, false
	}
	return m, true
}

func (s *stmt) buildColumnarOutputsInto(sel *sqlast.SelectStmt, tbls [2]*table, grouped bool, groupSide uint8, groupCol int, dst []query.CompressedJoinOutput) ([]query.CompressedJoinOutput, bool) {
	headers := s.query.Columns()
	if len(headers) != len(sel.Columns) {
		return nil, false
	}
	outputs := dst[:0]
	if cap(outputs) < len(sel.Columns) {
		outputs = make([]query.CompressedJoinOutput, len(sel.Columns))
	} else {
		outputs = outputs[:len(sel.Columns)]
	}
	for i := range sel.Columns {
		rc := &sel.Columns[i]
		if rc.AggDistinct || rc.AggFilter != nil || rc.Window != nil || rc.Scalar != nil {
			return nil, false
		}
		out := query.CompressedJoinOutput{Header: headers[i]}
		switch rc.Agg {
		case sqlast.AggNone:
			var cok bool
			out.Side, out.Col, cok = resolveJoinSideCol(tbls, rc.Path)
			if !cok {
				return nil, false
			}
			out.Kind = query.JoinOutputGroupKey
			if grouped && (out.Side != groupSide || out.Col != groupCol) {
				return nil, false
			}
		case sqlast.AggCount:
			if rc.Path == nil || len(rc.Path.Segments) == 0 {
				out.Kind = query.JoinOutputCountStar
			} else {
				var cok bool
				out.Side, out.Col, cok = resolveJoinSideCol(tbls, rc.Path)
				if !cok {
					return nil, false
				}
				out.Kind = query.JoinOutputCountCol
			}
		case sqlast.AggSum, sqlast.AggAvg, sqlast.AggMin, sqlast.AggMax:
			var cok bool
			out.Side, out.Col, cok = resolveJoinSideCol(tbls, rc.Path)
			if !cok {
				return nil, false
			}
			ct := tbls[out.Side].columnarCols[out.Col].Type
			if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeDecimal && ct != columnbatch.TypeFloat64 {
				return nil, false
			}
			switch rc.Agg {
			case sqlast.AggSum:
				out.Kind = query.JoinOutputSum
			case sqlast.AggAvg:
				out.Kind = query.JoinOutputAvg
			case sqlast.AggMin:
				out.Kind = query.JoinOutputMin
			case sqlast.AggMax:
				out.Kind = query.JoinOutputMax
			}
		default:
			return nil, false
		}
		outputs[i] = out
	}
	return outputs, true
}

func buildColumnarOrdersInto(sel *sqlast.SelectStmt, tbls [2]*table, outputs []query.CompressedJoinOutput, headers []string, dst []query.CompressedJoinOrder) ([]query.CompressedJoinOrder, bool) {
	orders := dst[:0]
	for i := range sel.OrderBy {
		ot := &sel.OrderBy[i]
		if ot.Nulls != 0 || ot.Scalar != nil {
			return nil, false
		}
		outIdx := -1
		if ot.Output > 0 {
			if ot.Output <= len(outputs) {
				outIdx = ot.Output - 1
			}
		} else if ot.Path != nil && len(ot.Path.Segments) == 1 && !ot.Path.Segments[0].IsIndex {
			if ot.Path.Source == 0 || ot.Path.Source == 1 {
				ci, cok := tbls[ot.Path.Source].resolveTopLevelColumnIndex(ot.Path)
				if cok {
					for oi := range outputs {
						if outputs[oi].Kind == query.JoinOutputGroupKey && outputs[oi].Side == uint8(ot.Path.Source) && outputs[oi].Col == ci {
							outIdx = oi
							break
						}
					}
				}
			}
			if outIdx < 0 {
				name := ot.Path.Segments[0].Key
				for oi := range headers {
					if headers[oi] == name {
						outIdx = oi
						break
					}
				}
			}
		}
		if outIdx < 0 {
			return nil, false
		}
		orders = append(orders, query.CompressedJoinOrder{OutCol: outIdx, Desc: ot.Desc})
	}
	return orders, true
}

// tryExecColumnarSemiJoinLocked intercepts single-table USING columnar SELECTs
// whose WHERE contains one EXISTS, NOT EXISTS, or IN (SELECT ...) int64
// semi/anti-join against another USING columnar table, executing directly via
// query.CompressedDictEquiJoinInto's native Bloom + Hash-Join engine.
//
// Caller holds s.conn.db.mu.RLock(). When handled == true, the lock has been
// released; when handled == false, the lock remains held for fallback.
func (s *stmt) tryExecColumnarSemiJoinLocked(ctx context.Context, args []any) (*rows, bool, error) {
	if s == nil || s.conn == nil || s.conn.tx != nil || s.tree == nil || s.tree.Kind != sqlast.KindSelect {
		return nil, false, nil
	}
	sel := s.tree.Select
	if sel == nil || sel.With != nil || sel.Distinct || sel.Having != nil || len(sel.Windows) != 0 ||
		len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.Where == nil || len(sel.GroupBy) > 1 {
		return nil, false, nil
	}
	factTbl := s.conn.db.tables.get(sel.From[0].Name)
	if factTbl == nil || !factTbl.isColumnar() || len(factTbl.columnarCols) == 0 {
		return nil, false, nil
	}
	sc := s.conn.ensureColJoin()
	sc.reset()
	m, ok := s.matchColumnarSemiJoinLocked(sel, factTbl, args, sc)
	if !ok {
		return nil, false, nil
	}
	tbls := [2]*table{factTbl, nil}
	grouped := len(sel.GroupBy) == 1
	var groupSide uint8
	groupCol := -1
	if grouped {
		var gok bool
		groupSide, groupCol, gok = resolveJoinSideCol(tbls, sel.GroupBy[0])
		if !gok || groupSide != 0 {
			return nil, false, nil
		}
	}
	outputs, ok := s.buildColumnarOutputsInto(sel, tbls, grouped, groupSide, groupCol, sc.outputs)
	if !ok {
		return nil, false, nil
	}
	sc.outputs = outputs
	hasLimit, limit, offset := false, 0, 0
	if sel.Limit != nil {
		if sel.FetchWithTies() {
			return nil, false, nil
		}
		v, vok := parseOperandInt64(*sel.Limit, args)
		if !vok || v < 0 {
			return nil, false, nil
		}
		hasLimit, limit = true, int(v)
	}
	if sel.Offset != nil {
		v, vok := parseOperandInt64(*sel.Offset, args)
		if !vok || v < 0 {
			return nil, false, nil
		}
		offset = int(v)
	}
	orders, ordersOK := buildColumnarOrdersInto(sel, tbls, outputs, s.query.Columns(), sc.orders)
	if !ordersOK {
		return nil, false, nil
	}
	sc.orders = orders

	fOK, fErr := s.snapshotTableOrPartitionsIntoLocked(factTbl, sel.Where, 0, args, &sc.factSnap, &sc.factPartPool, &sc.factSnaps)
	if fErr != nil {
		s.conn.db.mu.RUnlock()
		return nil, true, fErr
	}
	if !fOK {
		return nil, false, nil
	}
	dOK, dErr := s.snapshotTableOrPartitionsIntoLocked(m.dimTable, m.dimWhere, 0, args, &sc.dimSnap, &sc.dimPartPool, &sc.dimSnaps)
	if dErr != nil {
		closeDurableSnapshots(sc.factSnaps)
		s.conn.db.mu.RUnlock()
		return nil, true, dErr
	}
	if !dOK {
		closeDurableSnapshots(sc.factSnaps)
		return nil, false, nil
	}
	s.conn.db.mu.RUnlock()

	factSnaps, dimSnaps := sc.factSnaps, sc.dimSnaps
	var totalFactRows uint64
	for _, sn := range factSnaps {
		totalFactRows += sn.Len()
	}
	workers := driverDynamicWorkers(s.conn.exec.Options.Workers, totalFactRows, false)
	cur, handled, err := query.CompressedDictEquiJoinInto(&s.conn.exec, query.CompressedJoinSpec{
		JoinMode:  m.mode,
		FactSnaps: factSnaps,
		FactCol:   m.factJoinCol,
		FactPreds: m.factPreds,
		DimSnaps:  dimSnaps,
		DimCol:    m.dimJoinCol,
		DimPreds:  m.dimPreds,
		Grouped:   grouped,
		GroupSide: groupSide,
		GroupCol:  groupCol,
		Outputs:   outputs,
		Order:     orders,
		HasLimit:  hasLimit,
		Limit:     limit,
		Offset:    offset,
		Workers:   workers,
	})
	closeDurableSnapshots(factSnaps)
	closeDurableSnapshots(dimSnaps)
	if err != nil {
		return nil, true, err
	}
	if !handled {
		if lerr := rlockContext(ctx, &s.conn.db.mu); lerr != nil {
			return nil, true, lerr
		}
		return nil, false, nil
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cur, nil), true, nil
}
