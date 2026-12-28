package query

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// tryRunFileBSI dispatches supported single-table queries directly onto an
// attached snapshot-pinned FileBSIBundle. Returns (false, nil) on any
// unsupported query shape or stale/missing bundle so execution fails closed
// to the standard query engine.
func (p *plan) tryRunFileBSI(e *Exec, snapshot *durable.Snapshot, stats ExecStats) (bool, error) {
	b := lookupFileBSI(snapshot)
	if b == nil {
		return false, nil
	}
	// Quick shape filter before acquiring scratch.
	if p.runtimeSQLPaths || len(p.groupPostOrder) > 0 {
		return false, nil
	}
	sc := b.scratch.Get()
	defer b.releaseScratch(sc, snapshot.Len())

	if !p.compileBSIWhere(b, sc) {
		return false, nil
	}

	// Shape 1: single-row aggregates (COUNT(*), SUM/MIN/MAX/AVG of BSI1 int col).
	if p.singleRow && !p.grouped {
		return p.runFileBSIScalarAgg(e, b, sc, stats)
	}
	// Shape 2: GROUP BY single VBD1 dict col with COUNT(*) and/or SUM(int col).
	if p.grouped && len(p.groupCols) == 1 {
		return p.runFileBSIGroupBy(e, b, sc, stats)
	}
	// Shape 3: SELECT int_col ORDER BY int_col ASC|DESC [NULLS FIRST|LAST] LIMIT K.
	if !p.grouped && !p.hasAggregate && p.hasLimit && len(p.order) == 1 && len(p.columns) == 1 {
		return p.runFileBSITopK(e, b, sc, stats)
	}
	return false, nil
}

func (p *plan) runFileBSIScalarAgg(e *Exec, b *FileBSIBundle, sc *fileBSIScratch, stats ExecStats) (bool, error) {
	if p.hasLimit && p.limit == 0 {
		e.Stats = stats
		return true, e.Result.prepare(p, 0)
	}
	var sumView *storeio.BSIView
	var costTarget *storeio.BSIView
	var colViewsBuf [8]*storeio.BSIView
	var colViews []*storeio.BSIView
	if len(p.columns) <= len(colViewsBuf) {
		colViews = colViewsBuf[:len(p.columns)]
	} else {
		colViews = make([]*storeio.BSIView, len(p.columns))
	}
	needCount := false
	needMinMax := false
	for c, col := range p.columns {
		switch col.agg {
		case aggCount:
			if col.value >= 0 {
				return false, nil // COUNT(col) needs non-null mask; decline cleanly
			}
			needCount = true
		case aggSum:
			if col.argType.IsFloat() || col.num < 0 || col.num >= len(p.numPaths) || b.Int == nil {
				return false, nil
			}
			iv, ok := b.Int.Column(p.numPaths[col.num].indexPath())
			if !ok {
				return false, nil
			}
			if sumView != nil && sumView != iv {
				return false, nil
			}
			sumView = iv
			costTarget = iv
			colViews[c] = iv
		case aggMin, aggMax:
			if col.num < 0 || col.num >= len(p.numPaths) || b.Int == nil {
				return false, nil
			}
			iv, ok := b.Int.Column(p.numPaths[col.num].indexPath())
			if !ok {
				return false, nil
			}
			if costTarget == nil {
				costTarget = iv
			}
			colViews[c] = iv
			needMinMax = true
		default:
			return false, nil
		}
	}
	if ok, _ := sc.shouldUse(stats, bsiShapeScalarAgg, costTarget, nil); !ok {
		return false, nil
	}

	var matchCnt uint64
	var sumVal int64
	var sumNN, sumOK bool = false, true
	var maskV *storeio.RoaringView
	if needMinMax || len(sc.fdPreds) > 0 {
		var hasMask bool
		var err error
		maskV, hasMask, err = sc.buildMaskView(b)
		if err != nil {
			return true, err
		}
		if hasMask && maskV == nil {
			matchCnt = 0
		} else if sumView != nil {
			sumVal, sumNN, sumOK, err = sumView.Sum(maskV, &sc.dict.BSI)
			if err != nil {
				return true, err
			}
			if !sumOK {
				return false, nil // overflow -> exact decimal fallback
			}
			if maskV != nil {
				matchCnt = maskV.Count()
			} else {
				matchCnt = uint64(sumView.Rows())
			}
		} else if maskV != nil {
			matchCnt = maskV.Count()
		} else if needCount {
			matchCnt = stats.RowsTotal
		}
	} else {
		// Ultra-fast chunk-fused path (zero VRP1 framing, zero CRC32C, dead-chunk skip)!
		if len(sc.dictPreds) == 0 && len(sc.intPreds) == 0 {
			matchCnt = stats.RowsTotal
			if sumView != nil {
				var err error
				sumVal, sumNN, sumOK, err = sumView.Sum(nil, &sc.dict.BSI)
				if err != nil {
					return true, err
				}
				if !sumOK {
					return false, nil
				}
			}
		} else {
			matchCnt, sumVal, sumNN, sumOK = storeio.CompoundCountSum(sc.dictPreds, sc.intPreds, sumView, &sc.topk)
			if !sumOK {
				return false, nil // overflow -> exact decimal fallback
			}
		}
	}

	if err := e.Result.prepare(p, 1); err != nil {
		return true, err
	}
	for c, col := range p.columns {
		var cell Cell
		switch col.agg {
		case aggCount:
			cell = Cell{kind: TypeNumber, flag: cellInteger, word: matchCnt}
		case aggSum:
			if !sumNN {
				cell = Cell{kind: TypeNull, raw: nullBytes}
			} else {
				cell = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(sumVal)}
			}
		case aggMin:
			mv, ok, err := colViews[c].Min(maskV, &sc.dict.BSI)
			if err != nil {
				return true, err
			}
			if !ok {
				cell = Cell{kind: TypeNull, raw: nullBytes}
			} else {
				cell = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(mv)}
			}
		case aggMax:
			mv, ok, err := colViews[c].Max(maskV, &sc.dict.BSI)
			if err != nil {
				return true, err
			}
			if !ok {
				cell = Cell{kind: TypeNull, raw: nullBytes}
			} else {
				cell = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(mv)}
			}
		}
		if err := e.Result.admitResultCell(cell); err != nil {
			return true, err
		}
		e.Result.Columns[c].Cells[0] = cell
	}
	if sc.usedVCCFD {
		e.Options.EngineStats.SetEngine(ExplainEngineVCC1)
	} else {
		e.Options.EngineStats.SetEngine(ExplainEngineBSI1)
	}
	stats.Workers = 1
	e.Stats = stats
	return true, nil
}

func (p *plan) runFileBSIGroupBy(e *Exec, b *FileBSIBundle, sc *fileBSIScratch, stats ExecStats) (bool, error) {
	if b.Dict == nil {
		return false, nil
	}
	gc := p.groupCols[0]
	if gc < 0 || gc >= len(p.valuePaths) {
		return false, nil
	}
	dv, ok := b.Dict.Column(p.valuePaths[gc].indexPath())
	if !ok {
		return false, nil
	}
	// Check ORDER BY: only empty or single ORDER BY groupCol ASC/DESC supported here.
	descOrder := false
	nullsFirst := false
	if len(p.order) > 1 {
		return false, nil
	}
	if len(p.order) == 1 {
		if p.order[0].slot != 0 {
			return false, nil
		}
		switch p.order[0].dir {
		case Asc:
			descOrder, nullsFirst = false, false
		case AscNullsFirst:
			descOrder, nullsFirst = false, true
		case Desc:
			descOrder, nullsFirst = true, true
		case DescNullsLast:
			descOrder, nullsFirst = true, false
		default:
			return false, nil
		}
	}

	var aggView *storeio.BSIView
	for _, col := range p.columns {
		switch col.agg {
		case aggNone:
			if col.slot != 0 {
				return false, nil
			}
		case aggCount:
			if col.value >= 0 {
				return false, nil
			}
		case aggSum:
			if col.argType.IsFloat() || col.num < 0 || col.num >= len(p.numPaths) || b.Int == nil {
				return false, nil
			}
			iv, ok := b.Int.Column(p.numPaths[col.num].indexPath())
			if !ok {
				return false, nil
			}
			if aggView != nil && aggView != iv {
				return false, nil
			}
			aggView = iv
		default:
			return false, nil
		}
	}
	if ok, _ := sc.shouldUse(stats, bsiShapeGroupBy, aggView, dv); !ok {
		return false, nil
	}

	maskV, hasMask, err := sc.buildMaskView(b)
	if err != nil {
		return true, err
	}
	if hasMask && maskV == nil {
		e.Stats = stats
		return true, e.Result.prepare(p, 0)
	}

	overflow := false
	nonNullRows := uint64(0)
	var nnGroupSum int64
	nnGroupHasAny := false
	nnGroupSumOvf := false
	err = dv.GroupByStringCountSum(maskV, aggView, &sc.dict, func(val []byte, count uint64, sum int64, sumNN, sumOK bool) bool {
		if !sumOK {
			overflow = true
			return false
		}
		nonNullRows += count
		if sumNN {
			nnGroupHasAny = true
			if !nnGroupSumOvf {
				next, ok := checkedAddInt64(nnGroupSum, sum)
				if ok {
					nnGroupSum = next
				} else {
					nnGroupSumOvf = true
				}
			}
		}
		// Copy key bytes into sc.keySlab (0 allocs warm) so Result writes safely.
		off := len(sc.keySlab)
		sc.keySlab = append(sc.keySlab, val...)
		sc.grpRows = append(sc.grpRows, fileBSIGroupRow{
			key:        sc.keySlab[off:len(sc.keySlab):len(sc.keySlab)],
			count:      count,
			sum:        sum,
			sumNonNull: sumNN,
		})
		return true
	})
	if err != nil {
		return true, err
	}
	if overflow {
		return false, nil // exact decimal fallback
	}

	// Check NULL group if dv has any NULL rows matching maskV.
	var totalMatched uint64
	if maskV != nil {
		totalMatched = maskV.Count()
	} else {
		totalMatched = uint64(dv.Rows())
	}
	if totalMatched > nonNullRows {
		nullCnt := totalMatched - nonNullRows
		var nSum int64
		var nNN, nOK bool = false, true
		if aggView != nil {
			if maskV != nil {
				sc.nullBuf, err = storeio.AndNotInto(sc.nullBuf[:0], maskV, dv.BSI().EBM(), &sc.rp)
				if err != nil {
					return true, err
				}
				if err := storeio.OpenVRP1Into(sc.nullBuf, &sc.nullView); err != nil {
					return true, err
				}
				nSum, nNN, nOK, err = aggView.Sum(&sc.nullView, &sc.dict.BSI)
			} else {
				// Reuse non-null group sum computed above when it did not overflow int64.
				var tSum int64
				var tNN, tOK bool
				tSum, tNN, tOK, err = aggView.Sum(nil, &sc.dict.BSI)
				if err == nil && tOK {
					nnSum, nnOK := nnGroupSum, !nnGroupSumOvf
					if !nnOK {
						nnSum, _, nnOK, err = aggView.Sum(dv.BSI().EBM(), &sc.dict.BSI)
					}
					if err == nil && nnOK {
						nOK = true
						nSum = tSum - nnSum
						nNN = tNN && (!nnGroupHasAny || aggView.NonNullCount() > storeio.CountAnd(aggView.EBM(), dv.BSI().EBM()))
						if !nNN {
							nSum = 0
						}
					} else {
						nOK = nnOK
					}
				} else {
					nOK = tOK
				}
			}
			if err != nil {
				return true, err
			}
			if !nOK {
				return false, nil
			}
		}
		sc.grpRows = append(sc.grpRows, fileBSIGroupRow{
			isNull:     true,
			count:      nullCnt,
			sum:        nSum,
			sumNonNull: nNN,
		})
	}

	// Groups are ALREADY strictly sorted ascending by key; only reverse/place NULL if requested!
	rows := sc.grpRows
	hasNull := len(rows) > 0 && rows[len(rows)-1].isNull
	if descOrder {
		nonNull := rows
		if hasNull {
			nonNull = rows[:len(rows)-1]
		}
		slices.Reverse(nonNull)
	}
	if hasNull && nullsFirst {
		nullRow := rows[len(rows)-1]
		copy(rows[1:], rows[:len(rows)-1])
		rows[0] = nullRow
	}
	if p.hasLimit && p.limit < len(rows) {
		rows = rows[:p.limit]
	}

	if err := e.Result.prepare(p, len(rows)); err != nil {
		return true, err
	}
	for r, gr := range rows {
		for c, col := range p.columns {
			var cell Cell
			switch col.agg {
			case aggNone:
				if gr.isNull {
					cell = Cell{kind: TypeNull, raw: nullBytes}
				} else {
					copied := e.Result.fileData.appendBytes(gr.key)
					txt := byteview.String(copied)
					rawJSON := e.Result.fileData.appendJSONString(txt)
					cell = Cell{kind: TypeString, text: txt, raw: rawJSON}
				}
			case aggCount:
				cell = Cell{kind: TypeNumber, flag: cellInteger, word: gr.count}
			case aggSum:
				if !gr.sumNonNull {
					cell = Cell{kind: TypeNull, raw: nullBytes}
				} else {
					cell = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(gr.sum)}
				}
			}
			if err := e.Result.admitResultCell(cell); err != nil {
				return true, err
			}
			e.Result.Columns[c].Cells[r] = cell
		}
	}
	if sc.usedVCCFD {
		e.Options.EngineStats.SetEngine(ExplainEngineVCC1)
	} else {
		e.Options.EngineStats.SetEngine(ExplainEngineVBD1)
	}
	stats.Workers = 1
	e.Stats = stats
	return true, nil
}

func (p *plan) runFileBSITopK(e *Exec, b *FileBSIBundle, sc *fileBSIScratch, stats ExecStats) (bool, error) {
	if b.Int == nil || p.limit < 0 {
		return false, nil
	}
	ord := p.order[0]
	if ord.value < 0 || ord.value >= len(p.valuePaths) {
		return false, nil
	}
	col := p.columns[0]
	if col.agg != aggNone || col.value != ord.value {
		return false, nil
	}
	iv, ok := b.Int.Column(p.valuePaths[ord.value].indexPath())
	if !ok {
		return false, nil
	}
	var desc, nullsFirst bool
	switch ord.dir {
	case Asc:
		desc, nullsFirst = false, false
	case AscNullsFirst:
		desc, nullsFirst = false, true
	case Desc:
		desc, nullsFirst = true, true
	case DescNullsLast:
		desc, nullsFirst = true, false
	default:
		return false, nil
	}
	if p.limit == 0 {
		e.Stats = stats
		return true, e.Result.prepare(p, 0)
	}
	if ok, _ := sc.shouldUse(stats, bsiShapeTopK, iv, nil); !ok {
		return false, nil
	}
	maskV, hasMask, err := sc.buildMaskView(b)
	if err != nil {
		return true, err
	}
	if hasMask && maskV == nil {
		e.Stats = stats
		return true, e.Result.prepare(p, 0)
	}
	sc.topKOut = iv.TopKInto(sc.topKOut[:0], maskV, p.limit, desc, nullsFirst, &sc.topk)
	if err := e.Result.prepare(p, len(sc.topKOut)); err != nil {
		return true, err
	}
	for r, ent := range sc.topKOut {
		var cell Cell
		if ent.IsNull {
			cell = Cell{kind: TypeNull, raw: nullBytes}
		} else {
			cell = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(ent.Value)}
		}
		if err := e.Result.admitResultCell(cell); err != nil {
			return true, err
		}
		e.Result.Columns[0].Cells[r] = cell
	}
	if sc.usedVCCFD {
		e.Options.EngineStats.SetEngine(ExplainEngineVCC1)
	} else {
		e.Options.EngineStats.SetEngine(ExplainEngineBSI1)
	}
	stats.Workers = 1
	e.Stats = stats
	return true, nil
}
