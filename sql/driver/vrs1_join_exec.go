package driver

import (
	"bytes"
	"cmp"
	sqldriver "database/sql/driver"
	"io"
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

type vrs1BoundJoinPred struct {
	tbl  int
	pred vrs1BoundPred
}

var vrs1JoinRowsPool = sync.Pool{New: func() any { return new(vrs1JoinRows) }}

type vrs1JoinGroupTable struct {
	numGroups    int
	keys         []vrs1GroupKey
	textArena    []byte
	slots        []vrs1GroupSlot
	mask         uint64
	hasNullGroup bool
	nullGroupIdx int
	boolGroupIdx [2]int
}

func (g *vrs1JoinGroupTable) reset(keyKind durable.TypedColumnKind) {
	g.numGroups = 0
	g.keys = g.keys[:0]
	g.textArena = g.textArena[:0]
	g.hasNullGroup = false
	g.nullGroupIdx = -1
	g.boolGroupIdx = [2]int{-1, -1}
	if keyKind == durable.TypedColBool {
		return
	}
	if len(g.slots) == 0 {
		g.slots = make([]vrs1GroupSlot, vrs1MaxGroupInitSlots)
	}
	for i := range g.slots {
		g.slots[i].groupIdx = -1
	}
	g.mask = uint64(len(g.slots) - 1)
}

func (g *vrs1JoinGroupTable) allocKey(key vrs1GroupKey) int {
	gi := g.numGroups
	g.numGroups++
	g.keys = append(g.keys, key)
	return gi
}

func (g *vrs1JoinGroupTable) grow(keyKind durable.TypedColumnKind) {
	newCap := len(g.slots) * 2
	if newCap < vrs1MaxGroupInitSlots {
		newCap = vrs1MaxGroupInitSlots
	}
	if cap(g.slots) < newCap {
		g.slots = make([]vrs1GroupSlot, newCap)
	} else {
		g.slots = g.slots[:newCap]
	}
	for i := range g.slots {
		g.slots[i].groupIdx = -1
	}
	g.mask = uint64(newCap - 1)
	for gi := 0; gi < g.numGroups; gi++ {
		k := &g.keys[gi]
		if k.isNull {
			continue
		}
		var h uint64
		switch keyKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			h = uint64(k.i64) * vrs1JoinHashMul
		case durable.TypedColFloat64:
			f := k.f64
			if f == 0 {
				f = 0
			}
			h = math.Float64bits(f) * vrs1JoinHashMul
		case durable.TypedColText:
			h = vrs1HashBytes(g.textArena[k.tOff : k.tOff+k.tLen])
		}
		pos := h & g.mask
		for g.slots[pos].groupIdx >= 0 {
			pos = (pos + 1) & g.mask
		}
		g.slots[pos] = vrs1GroupSlot{hash: h, groupIdx: int32(gi)}
	}
}

func (g *vrs1JoinGroupTable) ensureFromCol(cb *vrs1ColBuf, row int, keyKind durable.TypedColumnKind) int {
	if isColNull(cb, row) {
		if g.hasNullGroup {
			return g.nullGroupIdx
		}
		gi := g.allocKey(vrs1GroupKey{isNull: true})
		g.hasNullGroup = true
		g.nullGroupIdx = gi
		return gi
	}
	if keyKind == durable.TypedColBool {
		idx := 0
		if cb.bools[row] {
			idx = 1
		}
		if gi := g.boolGroupIdx[idx]; gi >= 0 {
			return gi
		}
		gi := g.allocKey(vrs1GroupKey{bol: idx == 1})
		g.boolGroupIdx[idx] = gi
		return gi
	}
	var h uint64
	var key vrs1GroupKey
	var rawText []byte
	switch keyKind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		v := cb.ints[row]
		key.i64 = v
		h = uint64(v) * vrs1JoinHashMul
	case durable.TypedColFloat64:
		v := cb.floats[row]
		if v == 0 {
			v = 0
		}
		key.f64 = v
		h = math.Float64bits(v) * vrs1JoinHashMul
	case durable.TypedColText:
		rawText = cb.tSpans[row]
		h = vrs1HashBytes(rawText)
	}
	if (g.numGroups+1)*2 > len(g.slots) {
		g.grow(keyKind)
	}
	pos := h & g.mask
	for {
		sl := g.slots[pos]
		if sl.groupIdx < 0 {
			break
		}
		if sl.hash == h {
			gi := int(sl.groupIdx)
			ek := &g.keys[gi]
			match := false
			switch keyKind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				match = ek.i64 == key.i64
			case durable.TypedColFloat64:
				match = ek.f64 == key.f64
			case durable.TypedColText:
				match = bytes.Equal(g.textArena[ek.tOff:ek.tOff+ek.tLen], rawText)
			}
			if match {
				return gi
			}
		}
		pos = (pos + 1) & g.mask
	}
	if keyKind == durable.TypedColText {
		key.tOff = uint32(len(g.textArena))
		key.tLen = uint32(len(rawText))
		g.textArena = append(g.textArena, rawText...)
	}
	gi := g.allocKey(key)
	g.slots[pos] = vrs1GroupSlot{hash: h, groupIdx: int32(gi)}
	return gi
}

type vrs1JoinRows struct {
	conn   *conn
	stmt   *stmt
	plan   vrs1JoinPlan
	cur    int
	end    int
	closed bool

	scratch    storeio.VRT1StripeScratch
	boundPreds []vrs1BoundJoinPred

	// Fact projected columns (borrowed from immutable vrs1FactColCache).
	factCache *vrs1FactColCache
	factCols  []vrs1ColBuf
	factMap   []int // col ordinal -> index in factCols

	// Changes to the fact table, and a bit per row that no longer counts.
	factDelta   *durable.VRS1DeltaOverlay
	factDead    []uint64
	factDeadBuf []uint64

	// IN-list reusable slices.
	inI64 []int64
	inF64 []float64
	inBol []bool
	inStr []string

	// Group & aggregate storage.
	numAggOutputs int
	numGroups     int
	collapsedMode bool
	fastSumMode   bool // flat L1-hot fastSums/fastCounts for 2-col (group, SUM/AVG/COUNT)
	collapseRef   *vrs1CollapsedDims
	gtbl          vrs1JoinGroupTable
	groupAggs     []vrs1AggAcc // flat [g*numAggOutputs + a]
	fastSums      []int64
	fastCounts    []int64
	groupHits     []int64
	aggTextArena  []byte // MIN/MAX text scratch for this execution
	groupOrder    []int

	// Adaptive morsel pilot telemetry (zero pointers, reset per run).
	adaptiveStrategy  query.AdaptiveMorselStrategy
	adaptivePilotRows uint64
	adaptivePilotHits uint64
	adaptiveObsSel    float64
	adaptiveFlipped   bool
}

func (r *vrs1JoinRows) reset(c *conn, s *stmt, plan vrs1JoinPlan) {
	r.conn = c
	r.stmt = s
	r.plan = plan
	r.cur = 0
	r.end = 0
	r.closed = false
	r.numAggOutputs = len(plan.aggOutputs)
	r.numGroups = 0
	r.collapsedMode = false
	r.fastSumMode = false
	r.collapseRef = nil
	r.factCache = nil
	r.factDelta, r.factDead = nil, nil
	r.factMap = r.factMap[:0]
	r.factCols = r.factCols[:0]
	r.aggTextArena = r.aggTextArena[:0]
	r.groupOrder = r.groupOrder[:0]
	r.groupAggs = r.groupAggs[:0]
	r.groupHits = r.groupHits[:0]
	r.adaptiveStrategy = query.StrategyOriginal
	r.adaptivePilotRows = 0
	r.adaptivePilotHits = 0
	r.adaptiveObsSel = 0
	r.adaptiveFlipped = false
}

func (r *vrs1JoinRows) releaseToPool() {
	r.closed = true
	if r.conn != nil {
		r.conn.open = false
	}
	r.conn = nil
	r.stmt = nil
	r.collapseRef = nil
	r.factCache = nil
	r.factDelta, r.factDead = nil, nil
	clear(r.factCols)
	vrs1JoinRowsPool.Put(r)
}

func (r *vrs1JoinRows) loadFactCol(idx *durable.TableVRS1Index, col int, kind durable.TypedColumnKind) (int, error) {
	for i, existing := range r.factMap {
		if existing == col {
			return i, nil
		}
	}
	cb, err := r.factCache.liveCol(r.factDelta, col, kind)
	if err != nil {
		return -1, err
	}
	slot := len(r.factMap)
	r.factCols = append(r.factCols, *cb)
	r.factMap = append(r.factMap, col)
	return slot, nil
}

func (r *vrs1JoinRows) allocSingleEmptyGroup() {
	r.numGroups = 1
	need := r.numAggOutputs
	if cap(r.groupAggs) < need {
		r.groupAggs = make([]vrs1AggAcc, need)
	} else {
		r.groupAggs = r.groupAggs[:need]
		clear(r.groupAggs)
	}
}

func (r *vrs1JoinRows) ensureAggSlot(gi int) {
	need := (gi + 1) * r.numAggOutputs
	if need <= len(r.groupAggs) {
		return
	}
	if cap(r.groupAggs) >= need {
		old := len(r.groupAggs)
		r.groupAggs = r.groupAggs[:need]
		clear(r.groupAggs[old:need])
		return
	}
	newCap := cap(r.groupAggs) * 2
	if newCap < need {
		newCap = need
	}
	if newCap < 16*r.numAggOutputs {
		newCap = 16 * r.numAggOutputs
	}
	grown := make([]vrs1AggAcc, need, newCap)
	copy(grown, r.groupAggs)
	r.groupAggs = grown
}

func (r *vrs1JoinRows) updateAgg(acc *vrs1AggAcc, ao vrs1JoinAggOutput, cb *vrs1ColBuf, row int) bool {
	if ao.agg == sqlast.AggCount {
		if ao.col < 0 || !isColNull(cb, row) {
			acc.count++
		}
		return true
	}
	if isColNull(cb, row) {
		return true
	}
	acc.count++
	switch ao.agg {
	case sqlast.AggSum, sqlast.AggAvg:
		if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
			v := cb.ints[row]
			if (acc.sumI64 > 0 && v > math.MaxInt64-acc.sumI64) || (acc.sumI64 < 0 && v < math.MinInt64-acc.sumI64) {
				return false // overflow -> exact fallback
			}
			acc.sumI64 += v
			acc.hasVal = true
		} else {
			acc.sumF64 += cb.floats[row]
			acc.hasVal = true
		}
	case sqlast.AggMin:
		switch ao.colKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			v := cb.ints[row]
			if !acc.hasVal || v < acc.minI64 {
				acc.minI64 = v
				acc.hasVal = true
			}
		case durable.TypedColFloat64:
			v := cb.floats[row]
			if !acc.hasVal || v < acc.minF64 {
				acc.minF64 = v
				acc.hasVal = true
			}
		case durable.TypedColBool:
			v := cb.bools[row]
			if !acc.hasVal || (!v && acc.minBol) {
				acc.minBol = v
				acc.hasVal = true
			}
		case durable.TypedColText:
			raw := cb.tSpans[row]
			if !acc.hasVal || bytes.Compare(raw, r.aggTextArena[acc.minOff:acc.minOff+acc.minLen]) < 0 {
				acc.minOff = uint32(len(r.aggTextArena))
				acc.minLen = uint32(len(raw))
				r.aggTextArena = append(r.aggTextArena, raw...)
				acc.hasVal = true
			}
		}
	case sqlast.AggMax:
		switch ao.colKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			v := cb.ints[row]
			if !acc.hasVal || v > acc.maxI64 {
				acc.maxI64 = v
				acc.hasVal = true
			}
		case durable.TypedColFloat64:
			v := cb.floats[row]
			if !acc.hasVal || v > acc.maxF64 {
				acc.maxF64 = v
				acc.hasVal = true
			}
		case durable.TypedColBool:
			v := cb.bools[row]
			if !acc.hasVal || (v && !acc.maxBol) {
				acc.maxBol = v
				acc.hasVal = true
			}
		case durable.TypedColText:
			raw := cb.tSpans[row]
			if !acc.hasVal || bytes.Compare(raw, r.aggTextArena[acc.maxOff:acc.maxOff+acc.maxLen]) > 0 {
				acc.maxOff = uint32(len(r.aggTextArena))
				acc.maxLen = uint32(len(raw))
				r.aggTextArena = append(r.aggTextArena, raw...)
				acc.hasVal = true
			}
		}
	}
	return true
}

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
				if !evalColPred(&factPreds[pi], &r.factCols[factPredSlots[pi]], row) {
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
					if isColNull(buf, pr) {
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
					if !evalColPred(&predsByTbl[0][pi], &r.factCols[factPredSlots[0][pi]], frow) {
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
				if isColNull(fkBuf, pr) {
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
		sc := vrs1AdaptiveMorselPool.Get().(*query.AdaptiveMorselScratch)
		sc.Reset()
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
		vrs1AdaptiveMorselPool.Put(sc)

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

func (r *vrs1JoinRows) groupKeysAndArena() ([]vrs1GroupKey, []byte) {
	if r.collapsedMode && r.collapseRef != nil {
		return r.collapseRef.groupKeys, r.collapseRef.textArena
	}
	return r.gtbl.keys, r.gtbl.textArena
}

func (r *vrs1JoinRows) finishOrder(limit int64) {
	ord := r.groupOrder[:0]
	if r.collapsedMode {
		for g := 0; g < r.numGroups; g++ {
			if g < len(r.groupHits) && r.groupHits[g] > 0 {
				ord = append(ord, g)
			}
		}
	} else {
		for g := 0; g < r.numGroups; g++ {
			ord = append(ord, g)
		}
	}
	if r.plan.hasOrder && len(ord) > 1 {
		outOrd := r.plan.orderOutputOrd
		ao := r.plan.aggOutputs[outOrd]
		keys, keyArena := r.groupKeysAndArena()
		nOut := r.numAggOutputs
		desc := r.plan.orderDesc
		nullsFirst := r.plan.orderNullsFirst
		groupKind := r.plan.groupKind
		slices.SortFunc(ord, func(ga, gb int) int {
			c := r.compareOutput(ga, gb, outOrd, ao, groupKind, keys, keyArena, nOut, desc, nullsFirst)
			if c == 0 {
				return cmp.Compare(ga, gb)
			}
			return c
		})
	}
	if r.plan.hasLimit && limit >= 0 && int64(len(ord)) > limit {
		ord = ord[:int(limit)]
	}
	r.groupOrder = ord
	r.cur = 0
	r.end = len(ord)
}

func (r *vrs1JoinRows) compareOutput(
	ga, gb, outOrd int,
	ao vrs1JoinAggOutput,
	groupKind durable.TypedColumnKind,
	keys []vrs1GroupKey,
	keyArena []byte,
	nOut int,
	desc, nullsFirst bool,
) int {
	var aNull, bNull bool
	var c int
	if ao.agg == sqlast.AggNone {
		ka, kb := &keys[ga], &keys[gb]
		aNull, bNull = ka.isNull, kb.isNull
		if aNull || bNull {
			return cmpNulls(aNull, bNull, nullsFirst)
		}
		switch groupKind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			c = cmp.Compare(ka.i64, kb.i64)
		case durable.TypedColFloat64:
			c = cmp.Compare(ka.f64, kb.f64)
		case durable.TypedColBool:
			c = cmpBool(ka.bol, kb.bol)
		case durable.TypedColText:
			c = bytes.Compare(keyArena[ka.tOff:ka.tOff+ka.tLen], keyArena[kb.tOff:kb.tOff+kb.tLen])
		}
	} else if r.fastSumMode {
		if ao.agg == sqlast.AggCount {
			c = cmp.Compare(r.groupHits[ga], r.groupHits[gb])
		} else {
			ca, cb := r.fastCounts[ga], r.fastCounts[gb]
			aNull, bNull = ca == 0, cb == 0
			if aNull || bNull {
				return cmpNulls(aNull, bNull, nullsFirst)
			}
			if ao.agg == sqlast.AggSum {
				c = cmp.Compare(r.fastSums[ga], r.fastSums[gb])
			} else {
				fa := float64(r.fastSums[ga]) / float64(ca)
				fb := float64(r.fastSums[gb]) / float64(cb)
				c = cmp.Compare(fa, fb)
			}
		}
	} else {
		aa, ab := &r.groupAggs[ga*nOut+outOrd], &r.groupAggs[gb*nOut+outOrd]
		if ao.agg == sqlast.AggCount {
			c = cmp.Compare(aa.count, ab.count)
		} else {
			aNull, bNull = !aa.hasVal, !ab.hasVal
			if aNull || bNull {
				return cmpNulls(aNull, bNull, nullsFirst)
			}
			switch ao.agg {
			case sqlast.AggSum:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					c = cmp.Compare(aa.sumI64, ab.sumI64)
				} else {
					c = cmp.Compare(aa.sumF64, ab.sumF64)
				}
			case sqlast.AggAvg:
				var fa, fb float64
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					fa = float64(aa.sumI64) / float64(aa.count)
					fb = float64(ab.sumI64) / float64(ab.count)
				} else {
					fa = aa.sumF64 / float64(aa.count)
					fb = ab.sumF64 / float64(ab.count)
				}
				c = cmp.Compare(fa, fb)
			case sqlast.AggMin:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					c = cmp.Compare(aa.minI64, ab.minI64)
				case durable.TypedColFloat64:
					c = cmp.Compare(aa.minF64, ab.minF64)
				case durable.TypedColBool:
					c = cmpBool(aa.minBol, ab.minBol)
				case durable.TypedColText:
					c = bytes.Compare(r.aggTextArena[aa.minOff:aa.minOff+aa.minLen], r.aggTextArena[ab.minOff:ab.minOff+ab.minLen])
				}
			case sqlast.AggMax:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					c = cmp.Compare(aa.maxI64, ab.maxI64)
				case durable.TypedColFloat64:
					c = cmp.Compare(aa.maxF64, ab.maxF64)
				case durable.TypedColBool:
					c = cmpBool(aa.maxBol, ab.maxBol)
				case durable.TypedColText:
					c = bytes.Compare(r.aggTextArena[aa.maxOff:aa.maxOff+aa.maxLen], r.aggTextArena[ab.maxOff:ab.maxOff+ab.maxLen])
				}
			}
		}
	}
	if desc {
		return -c
	}
	return c
}

func cmpNulls(aNull, bNull, nullsFirst bool) int {
	if aNull && bNull {
		return 0
	}
	if aNull {
		if nullsFirst {
			return -1
		}
		return 1
	}
	if nullsFirst {
		return 1
	}
	return -1
}

func cmpBool(a, b bool) int {
	if a == b {
		return 0
	}
	if !a && b {
		return -1
	}
	return 1
}

func (r *vrs1JoinRows) Columns() []string { return r.plan.outHeaders }

func (r *vrs1JoinRows) Close() error {
	if r.closed {
		return nil
	}
	r.releaseToPool()
	return nil
}

func (r *vrs1JoinRows) Next(dest []sqldriver.Value) error {
	if r.closed || r.cur >= r.end {
		return io.EOF
	}
	pos := r.cur
	r.cur++
	gi := r.groupOrder[pos]
	base := gi * r.numAggOutputs
	keys, keyArena := r.groupKeysAndArena()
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
			k := &keys[gi]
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
				raw := keyArena[k.tOff : k.tOff+k.tLen]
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
		if r.fastSumMode {
			if ao.agg == sqlast.AggCount {
				dest[i] = r.groupHits[gi]
				continue
			}
			cnt := r.fastCounts[gi]
			if cnt == 0 {
				dest[i] = nil
				continue
			}
			if ao.agg == sqlast.AggSum {
				dest[i] = r.fastSums[gi]
			} else {
				dest[i] = float64(r.fastSums[gi]) / float64(cnt)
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
				raw := r.aggTextArena[acc.minOff : acc.minOff+acc.minLen]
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
				raw := r.aggTextArena[acc.maxOff : acc.maxOff+acc.maxLen]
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
