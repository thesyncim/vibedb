package driver

import (
	"math"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func (r *vrs1JoinRows) execCollapsed(factIdx *durable.TableVRS1Index, plan *vrs1JoinPlan, cd *vrs1CollapsedDims, limit int64) (bool, error) {
	if cd.numGroups == 0 {
		r.collapsedMode = true
		r.collapseRef = cd
		r.numGroups = 0
		r.finishOrder(limit)
		return true, nil
	}

	fkSlot, err := r.loadFactCol(factIdx, plan.tables[1].leftCol, durable.TypedColInt64)
	if err != nil {
		return false, err
	}
	var factPreds []vrs1BoundPred
	var factPredSlots []int
	for i := range r.boundPreds {
		bp := &r.boundPreds[i]
		if bp.tbl != 0 {
			continue
		}
		slot, lerr := r.loadFactCol(factIdx, bp.pred.col, bp.pred.kind)
		if lerr != nil {
			return false, lerr
		}
		factPreds = append(factPreds, bp.pred)
		factPredSlots = append(factPredSlots, slot)
	}
	var aggSlots [8]int
	var aggSlotSlice []int
	if len(plan.aggOutputs) <= len(aggSlots) {
		aggSlotSlice = aggSlots[:len(plan.aggOutputs)]
	} else {
		aggSlotSlice = make([]int, len(plan.aggOutputs))
	}
	for i, ao := range plan.aggOutputs {
		if ao.agg == sqlast.AggNone || ao.col < 0 {
			aggSlotSlice[i] = -1
			continue
		}
		slot, lerr := r.loadFactCol(factIdx, ao.col, ao.colKind)
		if lerr != nil {
			return false, lerr
		}
		aggSlotSlice[i] = slot
	}

	G := cd.numGroups
	nOut := r.numAggOutputs
	if cap(r.groupHits) < G {
		r.groupHits = make([]int64, G)
	} else {
		r.groupHits = r.groupHits[:G]
		clear(r.groupHits)
	}

	r.collapsedMode = true
	r.collapseRef = cd
	r.numGroups = G

	fkBuf := &r.factCols[fkSlot]
	fkInts := fkBuf.ints
	fkNulls := fkBuf.nulls
	hasFKNulls := len(fkNulls) != 0
	rowCount := len(fkInts)
	groupHits := r.groupHits
	dead := r.factDead
	denseToGroup := cd.denseToGroup
	d1MinPK := cd.d1MinPK
	d1Span := uint64(len(denseToGroup))

	// L1-hot flat single-pass path when dense dim1 and no fact WHERE preds.
	if cd.d1IsDense && len(factPreds) == 0 && nOut == 2 && plan.aggOutputs[0].agg == sqlast.AggNone {
		ao1 := plan.aggOutputs[1]
		if (ao1.agg == sqlast.AggSum || ao1.agg == sqlast.AggAvg) && ao1.colKind == durable.TypedColInt64 {
			vb := &r.factCols[aggSlotSlice[1]]
			vals := vb.ints
			vNulls := vb.nulls
			hasVNulls := len(vNulls) != 0
			if cap(r.fastSums) < G {
				r.fastSums = make([]int64, G)
			} else {
				r.fastSums = r.fastSums[:G]
				clear(r.fastSums)
			}
			if cap(r.fastCounts) < G {
				r.fastCounts = make([]int64, G)
			} else {
				r.fastCounts = r.fastCounts[:G]
				clear(r.fastCounts)
			}
			fastSums := r.fastSums
			fastCounts := r.fastCounts
			if !hasFKNulls && !hasVNulls {
				for row := 0; row < rowCount; row++ {
					if dead != nil && dead[row>>6]&(1<<(uint(row)&63)) != 0 {
						continue
					}
					off := uint64(fkInts[row]) - uint64(d1MinPK)
					if off >= d1Span {
						continue
					}
					g := denseToGroup[off]
					if g < 0 {
						continue
					}
					v := vals[row]
					cur := fastSums[g]
					if (cur > 0 && v > math.MaxInt64-cur) || (cur < 0 && v < math.MinInt64-cur) {
						return false, nil
					}
					fastSums[g] = cur + v
					fastCounts[g]++
					groupHits[g]++
				}
			} else {
				for row := 0; row < rowCount; row++ {
					if dead != nil && dead[row>>6]&(1<<(uint(row)&63)) != 0 {
						continue
					}
					if hasFKNulls && (fkNulls[row>>3]&(1<<(uint(row)&7))) != 0 {
						continue
					}
					off := uint64(fkInts[row]) - uint64(d1MinPK)
					if off >= d1Span {
						continue
					}
					g := denseToGroup[off]
					if g < 0 {
						continue
					}
					groupHits[g]++
					if hasVNulls && (vNulls[row>>3]&(1<<(uint(row)&7))) != 0 {
						continue
					}
					v := vals[row]
					cur := fastSums[g]
					if (cur > 0 && v > math.MaxInt64-cur) || (cur < 0 && v < math.MinInt64-cur) {
						return false, nil
					}
					fastSums[g] = cur + v
					fastCounts[g]++
				}
			}
			r.fastSumMode = true
			r.finishOrder(limit)
			return true, nil
		}
		if ao1.agg == sqlast.AggCount && ao1.col < 0 {
			for row := 0; row < rowCount; row++ {
				if dead != nil && dead[row>>6]&(1<<(uint(row)&63)) != 0 {
					continue
				}
				if hasFKNulls && (fkNulls[row>>3]&(1<<(uint(row)&7))) != 0 {
					continue
				}
				off := uint64(fkInts[row]) - uint64(d1MinPK)
				if off >= d1Span {
					continue
				}
				g := denseToGroup[off]
				if g < 0 {
					continue
				}
				groupHits[g]++
			}
			r.fastSumMode = true
			r.finishOrder(limit)
			return true, nil
		}
	}

	needAgg := G * nOut
	if cap(r.groupAggs) < needAgg {
		r.groupAggs = make([]vrs1AggAcc, needAgg)
	} else {
		r.groupAggs = r.groupAggs[:needAgg]
		clear(r.groupAggs)
	}
	groupAggs := r.groupAggs

	for row := 0; row < rowCount; row++ {
		if dead != nil && dead[row>>6]&(1<<(uint(row)&63)) != 0 {
			continue
		}
		if hasFKNulls && (fkNulls[row>>3]&(1<<(uint(row)&7))) != 0 {
			continue
		}
		if len(factPreds) != 0 {
			matched := true
			for pi := range factPreds {
				if !factPreds[pi].evalColPred(&r.factCols[factPredSlots[pi]], row) {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
		}
		if !cd.d1IsDense {
			return false, nil
		}
		off := uint64(fkInts[row]) - uint64(d1MinPK)
		if off >= d1Span {
			continue
		}
		g := denseToGroup[off]
		if g < 0 {
			continue
		}
		groupHits[g]++
		base := int(g) * nOut
		for a, ao := range plan.aggOutputs {
			if ao.agg == sqlast.AggNone {
				continue
			}
			var cb *vrs1ColBuf
			if aggSlotSlice[a] >= 0 {
				cb = &r.factCols[aggSlotSlice[a]]
			}
			if !r.updateAgg(&groupAggs[base+a], ao, cb, row) {
				return false, nil
			}
		}
	}

	r.finishOrder(limit)
	return true, nil
}

func (r *vrs1JoinRows) execGeneral(
	idxs [vrs1JoinMaxTables]*durable.TableVRS1Index,
	dimTables [vrs1JoinMaxTables]*vrs1DimTable,
	plan *vrs1JoinPlan,
	limit int64,
) (bool, error) {
	return r.execGeneralWithMode(idxs, dimTables, plan, limit, true, query.StrategyOriginal)
}

func (r *vrs1JoinRows) execGeneralWithMode(
	idxs [vrs1JoinMaxTables]*durable.TableVRS1Index,
	dimTables [vrs1JoinMaxTables]*vrs1DimTable,
	plan *vrs1JoinPlan,
	limit int64,
	adaptive bool,
	fixedStrategy query.AdaptiveMorselStrategy,
) (bool, error) {
	if plan.hasGroupBy {
		r.gtbl.reset(plan.groupKind)
	} else {
		r.allocSingleEmptyGroup()
	}

	// Preload FK columns for every join stage.
	var factFKSlots [vrs1JoinMaxTables]int
	var dimFKCols [vrs1JoinMaxTables]*vrs1ColBuf
	for t := 1; t < plan.numTables; t++ {
		src := plan.tables[t].joinLeft
		col := plan.tables[t].leftCol
		if src == 0 {
			slot, err := r.loadFactCol(idxs[0], col, durable.TypedColInt64)
			if err != nil {
				return false, err
			}
			factFKSlots[t] = slot
		} else {
			cb, err := dimTables[src].getCol(col, durable.TypedColInt64)
			if err != nil {
				return false, err
			}
			dimFKCols[t] = cb
		}
	}

	// Preload predicate columns per table (stack-backed for common shapes).
	var predsByTbl [vrs1JoinMaxTables][]vrs1BoundPred
	var predsArr [vrs1JoinMaxTables][4]vrs1BoundPred
	var factPredSlots [vrs1JoinMaxTables][]int
	var factPredSlotsArr [4]int
	var dimPredCols [vrs1JoinMaxTables][]vrs1ColBuf
	var dimPredColsArr [vrs1JoinMaxTables][4]vrs1ColBuf
	for t := range vrs1JoinMaxTables {
		predsByTbl[t] = predsArr[t][:0]
		dimPredCols[t] = dimPredColsArr[t][:0]
	}
	factPredSlots[0] = factPredSlotsArr[:0]
	for i := range r.boundPreds {
		bp := &r.boundPreds[i]
		predsByTbl[bp.tbl] = append(predsByTbl[bp.tbl], bp.pred)
		if bp.tbl == 0 {
			slot, err := r.loadFactCol(idxs[0], bp.pred.col, bp.pred.kind)
			if err != nil {
				return false, err
			}
			factPredSlots[0] = append(factPredSlots[0], slot)
		} else {
			cb, err := dimTables[bp.tbl].getCol(bp.pred.col, bp.pred.kind)
			if err != nil {
				return false, err
			}
			dimPredCols[bp.tbl] = append(dimPredCols[bp.tbl], *cb)
		}
	}

	// Preload GROUP BY column.
	grpFactSlot := -1
	var grpDimCol *vrs1ColBuf
	if plan.hasGroupBy {
		if plan.groupTbl == 0 {
			slot, err := r.loadFactCol(idxs[0], plan.groupCol, plan.groupKind)
			if err != nil {
				return false, err
			}
			grpFactSlot = slot
		} else {
			cb, err := dimTables[plan.groupTbl].getCol(plan.groupCol, plan.groupKind)
			if err != nil {
				return false, err
			}
			grpDimCol = cb
		}
	}

	// Preload aggregate columns (stack-backed for <= 8 outputs).
	nOut := r.numAggOutputs
	aggOutputs := plan.aggOutputs
	var aggFactSlotsArr [8]int
	var aggDimColsArr [8]vrs1ColBuf
	var aggFactSlots []int
	var aggDimCols []vrs1ColBuf
	if nOut <= len(aggFactSlotsArr) {
		aggFactSlots = aggFactSlotsArr[:nOut]
		aggDimCols = aggDimColsArr[:nOut]
	} else {
		aggFactSlots = make([]int, nOut)
		aggDimCols = make([]vrs1ColBuf, nOut)
	}
	for i, ao := range aggOutputs {
		aggFactSlots[i] = -1
		if ao.agg == sqlast.AggNone || ao.col < 0 {
			continue
		}
		if ao.tbl == 0 {
			slot, err := r.loadFactCol(idxs[0], ao.col, ao.colKind)
			if err != nil {
				return false, err
			}
			aggFactSlots[i] = slot
		} else {
			cb, err := dimTables[ao.tbl].getCol(ao.col, ao.colKind)
			if err != nil {
				return false, err
			}
			aggDimCols[i] = *cb
		}
	}

	factRows := idxs[0].RowCount
	if r.factDelta != nil {
		factRows += r.factDelta.RowCount
	}
	dead := r.factDead
	stage1Hash := plan.numTables >= 2 && plan.tables[1].joinLeft == 0 &&
		dimTables[1] != nil && !dimTables[1].isDense && len(dimTables[1].semiBits) != 0

	accumulateRow := func(frow int, rows *[vrs1JoinMaxTables]int) bool {
		gi := 0
		if plan.hasGroupBy {
			var gcb *vrs1ColBuf
			if plan.groupTbl == 0 {
				gcb = &r.factCols[grpFactSlot]
			} else {
				gcb = grpDimCol
			}
			gi = r.gtbl.ensureFromCol(gcb, rows[plan.groupTbl], plan.groupKind)
			if (gi+1)*nOut > len(r.groupAggs) {
				r.ensureAggSlot(gi)
			}
		}
		base := gi * nOut
		groupAggs := r.groupAggs
		for a, ao := range aggOutputs {
			if ao.agg == sqlast.AggNone {
				continue
			}
			var cb *vrs1ColBuf
			var targetRow int
			if ao.col >= 0 {
				if ao.tbl == 0 {
					cb = &r.factCols[aggFactSlots[a]]
					targetRow = frow
				} else {
					cb = &aggDimCols[a]
					targetRow = rows[ao.tbl]
				}
			}
			if !r.updateAgg(&groupAggs[base+a], ao, cb, targetRow) {
				return false
			}
		}
		return true
	}

	runRange := func(start, end int, useSemiFilter, countPilot bool) (probes, hits uint64, ok bool) {
		var rows [vrs1JoinMaxTables]int
		d1 := dimTables[1]
		var semiBits []uint64
		var semiMask uint64
		var d1Slots []vrs1DimHashSlot
		var d1Mask uint64
		if useSemiFilter && d1 != nil {
			semiBits = d1.semiBits
			semiMask = d1.semiMask
			d1Slots = d1.hashSlots
			d1Mask = d1.hashMask
		}
		hasSemi := len(semiBits) != 0
		if hasSemi && !countPilot && len(predsByTbl[0]) == 0 && plan.tables[1].joinLeft == 0 {
			fkBuf := &r.factCols[factFKSlots[1]]
			fkInts := fkBuf.ints
			fkNulls := fkBuf.nulls
			hasFKNulls := len(fkNulls) != 0
			for frow := start; frow < end; frow++ {
				if dead != nil && dead[frow>>6]&(1<<(uint(frow)&63)) != 0 {
					continue
				}
				if hasFKNulls && (fkNulls[frow>>3]&(1<<(uint(frow)&7))) != 0 {
					continue
				}
				fk := fkInts[frow]
				h := uint64(fk) * vrs1JoinHashMul
				pat := (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 6) & 63))
				if d1.delta == nil && semiBits[(h>>32)&semiMask]&pat != pat {
					continue
				}
				idx := h & d1Mask
				dr := -1
				for {
					s := d1Slots[idx]
					if s.row < 0 {
						break
					}
					if s.key == fk {
						dr = int(s.row)
						break
					}
					idx = (idx + 1) & d1Mask
				}
				if d1.delta != nil {
					dr = d1.current(fk, dr)
				}
				if dr < 0 {
					continue
				}
				if len(predsByTbl[1]) != 0 && !matchColPreds(predsByTbl[1], dimPredCols[1], dr) {
					continue
				}
				rows[0] = frow
				rows[1] = dr
				rowOK := true
				for t := 2; t < plan.numTables; t++ {
					src := plan.tables[t].joinLeft
					var buf *vrs1ColBuf
					if src == 0 {
						buf = &r.factCols[factFKSlots[t]]
					} else {
						buf = dimFKCols[t]
					}
					pr := rows[src]
					if buf.isNull(pr) {
						rowOK = false
						break
					}
					tr := dimTables[t].probe(buf.ints[pr])
					if tr < 0 {
						rowOK = false
						break
					}
					if len(predsByTbl[t]) != 0 && !matchColPreds(predsByTbl[t], dimPredCols[t], tr) {
						rowOK = false
						break
					}
					rows[t] = tr
				}
				if !rowOK {
					continue
				}
				if !accumulateRow(frow, &rows) {
					return probes, hits, false
				}
			}
			return 0, 0, true
		}
		for frow := start; frow < end; frow++ {
			if dead != nil && dead[frow>>6]&(1<<(uint(frow)&63)) != 0 {
				continue
			}
			rows[0] = frow
			if len(predsByTbl[0]) != 0 {
				matched := true
				for pi := range predsByTbl[0] {
					if !predsByTbl[0][pi].evalColPred(&r.factCols[factPredSlots[0][pi]], frow) {
						matched = false
						break
					}
				}
				if !matched {
					continue
				}
			}
			rowOK := true
			for t := 1; t < plan.numTables; t++ {
				src := plan.tables[t].joinLeft
				var fkBuf *vrs1ColBuf
				if src == 0 {
					fkBuf = &r.factCols[factFKSlots[t]]
				} else {
					fkBuf = dimFKCols[t]
				}
				pr := rows[src]
				if fkBuf.isNull(pr) {
					rowOK = false
					break
				}
				var dr int
				if t == 1 && hasSemi {
					fk := fkBuf.ints[pr]
					h := uint64(fk) * vrs1JoinHashMul
					pat := (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 6) & 63))
					if d1.delta == nil && semiBits[(h>>32)&semiMask]&pat != pat {
						rowOK = false
						break
					}
					dr = d1.probe(fk)
				} else {
					if countPilot && t == 1 {
						probes++
					}
					dr = dimTables[t].probe(fkBuf.ints[pr])
					if countPilot && t == 1 && dr >= 0 {
						hits++
					}
				}
				if dr < 0 {
					rowOK = false
					break
				}
				if len(predsByTbl[t]) != 0 && !matchColPreds(predsByTbl[t], dimPredCols[t], dr) {
					rowOK = false
					break
				}
				rows[t] = dr
			}
			if !rowOK {
				continue
			}
			if !accumulateRow(frow, &rows) {
				return probes, hits, false
			}
		}
		return probes, hits, true
	}

	if adaptive && stage1Hash && factRows > vrs1AdaptivePilotRows {
		pilotEnd := vrs1AdaptivePilotRows
		pilotProbes, pilotHits, ok := runRange(0, pilotEnd, false, true)
		if !ok {
			return false, nil
		}
		var ex query.AdaptiveMorselExecutor
		cfg := query.AdaptiveMorselConfig{
			PilotRows:            vrs1AdaptivePilotRows,
			EstLeftCard:          uint64(factRows),
			EstRightCard:         uint64(dimTables[1].rowCount),
			EstSelectivity:       0.50,
			SemiJoinSelThreshold: 0.05,
			MaxErrorRatio:        4.0,
		}
		strategy, obsSel, _ := ex.ChooseStrategy(cfg, pilotProbes, pilotHits, dimTables[1].rowCount)

		r.adaptiveStrategy = strategy
		r.adaptivePilotRows = pilotProbes
		r.adaptivePilotHits = pilotHits
		r.adaptiveObsSel = obsSel
		r.adaptiveFlipped = strategy == query.StrategySemiJoinBitset

		useSemi := strategy == query.StrategySemiJoinBitset
		if _, _, ok := runRange(pilotEnd, factRows, useSemi, false); !ok {
			return false, nil
		}
	} else {
		useSemi := !adaptive && fixedStrategy == query.StrategySemiJoinBitset && stage1Hash
		if _, _, ok := runRange(0, factRows, useSemi, false); !ok {
			return false, nil
		}
		r.adaptiveStrategy = fixedStrategy
	}

	if plan.hasGroupBy {
		r.numGroups = r.gtbl.numGroups
	}
	r.finishOrder(limit)
	return true, nil
}
