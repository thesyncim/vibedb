package driver

import (
	"github.com/thesyncim/vibedb/internal/exprjit"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// tryExecVRS1AggJIT executes eligible ungrouped aggregates and single-column
// int64 GROUP BY SUM/COUNT/AVG queries through internal/exprjit (ARM64 NEON /
// x86_64 AVX2) directly over cached TableVRS1Index columns.
//
// When delta != nil, the base stripe is JIT-scanned in full and exact O(D)
// delta compensation removes deleted/updated base rows and adds live delta rows
// (falling back cleanly for MIN/MAX or potential int64 overflow).
func (r *vrs1Rows) tryExecVRS1AggJIT(
	vc *stmtVRS1Cache,
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	plan vrs1QueryPlan,
	preds []vrs1BoundPred,
	activePreds int,
	lo, hi int,
	limit int64,
) (bool, error) {
	if vc == nil || hi-lo < vrs1JITMinRows {
		return false, nil
	}
	if !plan.hasGroupBy {
		return r.execVRS1UngroupedAggJIT(vc, idx, delta, plan, preds, activePreds, lo, hi)
	}
	return r.execVRS1GroupByAggJIT(vc, idx, delta, plan, preds, activePreds, lo, hi, limit)
}

func (r *vrs1Rows) execVRS1UngroupedAggJIT(
	vc *stmtVRS1Cache,
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	plan vrs1QueryPlan,
	preds []vrs1BoundPred,
	activePreds int,
	lo, hi int,
) (bool, error) {
	nAgg := len(plan.aggOutputs)
	if nAgg == 0 {
		return false, nil
	}
	hasCountStar := false
	hasMinMax := false
	valCol := -1
	valKind := durable.TypedColumnKind(0)
	for _, ao := range plan.aggOutputs {
		switch ao.agg {
		case sqlast.AggCount:
			if ao.col < 0 {
				hasCountStar = true
				continue
			}
			if ao.colKind != durable.TypedColInt64 && ao.colKind != durable.TypedColTimestamp {
				return false, nil
			}
			if valCol < 0 {
				valCol, valKind = ao.col, ao.colKind
			} else if valCol != ao.col {
				return false, nil
			}
		case sqlast.AggSum, sqlast.AggAvg:
			if ao.colKind != durable.TypedColInt64 && ao.colKind != durable.TypedColTimestamp {
				return false, nil
			}
			if valCol < 0 {
				valCol, valKind = ao.col, ao.colKind
			} else if valCol != ao.col {
				return false, nil
			}
		case sqlast.AggMin, sqlast.AggMax:
			if ao.colKind != durable.TypedColInt64 && ao.colKind != durable.TypedColTimestamp {
				return false, nil
			}
			hasMinMax = true
			if valCol < 0 {
				valCol, valKind = ao.col, ao.colKind
			} else if valCol != ao.col {
				return false, nil
			}
		default:
			return false, nil
		}
	}

	// Ensure work columns are loaded from the immutable fact cache.
	var colSlotMap [exprjit.MaxCols]int
	var slotCount int
	findOrAddSlot := func(col int, kind durable.TypedColumnKind) (uint8, *vrs1ColBuf, []uint64, bool, bool) {
		for s := range slotCount {
			if colSlotMap[s] == col {
				cb, nw, safe, err := vc.ensureCachedWorkCol(idx, col, kind)
				if err != nil {
					return 0, nil, nil, false, false
				}
				return uint8(s), cb, nw, safe, true
			}
		}
		if slotCount >= exprjit.MaxCols {
			return 0, nil, nil, false, false
		}
		cb, nw, safe, err := vc.ensureCachedWorkCol(idx, col, kind)
		if err != nil {
			return 0, nil, nil, false, false
		}
		s := uint8(slotCount)
		colSlotMap[slotCount] = col
		slotCount++
		return s, cb, nw, safe, true
	}

	// Compile predicates if present (zero-alloc via fixed arrays on r).
	var in exprjit.EvalInput
	in.RowCount = hi - lo
	nodes := r.jitNodes[:0]
	filterNode := -1
	if activePreds > 0 {
		var ok bool
		nodes, filterNode, ok = vrs1CompileFilterDAG(preds, r.jitNodes[:0], &colSlotMap, &slotCount)
		if !ok {
			return false, nil
		}
		for i := range preds {
			if preds[i].skip {
				continue
			}
			var s uint8
			for k := range slotCount {
				if colSlotMap[k] == preds[i].col {
					s = uint8(k)
					break
				}
			}
			cb, nw, _, err := vc.ensureCachedWorkCol(idx, preds[i].col, preds[i].kind)
			if err != nil {
				return false, nil
			}
			if preds[i].kind == durable.TypedColFloat64 {
				in.F64Cols[s] = cb.floats[lo:hi]
			} else {
				in.Cols[s] = cb.ints[lo:hi]
			}
			if len(nw) != 0 {
				if lo != 0 {
					return false, nil
				}
				in.ColNulls[s] = nw
			}
		}
	}

	var valCB *vrs1ColBuf
	var valNulls []uint64
	var valSafe bool
	var sink exprjit.SinkKind
	valueNode := -1
	if valCol < 0 {
		// Pure COUNT(*) query.
		sink = exprjit.SinkCount
		if len(nodes) == 0 {
			// Ensure program has >= 1 node (VerifyIR requires len(Nodes) >= 1).
			nodes = append(nodes, exprjit.Node{Op: exprjit.OpConstI64, Imm: 1, A: -1, B: -1, C: -1})
		}
	} else {
		var ok bool
		var vSlot uint8
		vSlot, valCB, valNulls, valSafe, ok = findOrAddSlot(valCol, valKind)
		if !ok {
			return false, nil
		}
		if hasCountStar && len(valNulls) != 0 {
			// SinkMinMaxSumCount counts non-NULL value rows, not COUNT(*).
			return false, nil
		}
		if !valSafe {
			return false, nil
		}
		if lo != 0 && len(valNulls) != 0 {
			return false, nil
		}
		in.Cols[vSlot] = valCB.ints[lo:hi]
		if len(valNulls) != 0 {
			in.ColNulls[vSlot] = valNulls
		}
		if len(nodes) >= cap(nodes) {
			return false, nil
		}
		valueNode = len(nodes)
		nodes = append(nodes, exprjit.Node{Op: exprjit.OpColRef, Col: vSlot, A: -1, B: -1, C: -1})
		if hasMinMax {
			sink = exprjit.SinkMinMaxSumCount
		} else {
			sink = exprjit.SinkSumI64
		}
	}

	prog := exprjit.Program{
		Nodes:      nodes,
		NumCols:    slotCount,
		FilterNode: filterNode,
		ValueNode:  valueNode,
		GroupCol:   -1,
		Sink:       sink,
	}
	var res exprjit.EvalResult
	if sink == exprjit.SinkCount || sink == exprjit.SinkSumI64 {
		pSink := exprjit.PipelineSinkCount
		if sink == exprjit.SinkSumI64 {
			pSink = exprjit.PipelineSinkSumI64
		}
		fp := vrs1PipelineFingerprint(&prog, pSink, nil)
		pipeCP := lookupVRS1PipelineFast(fp)
		cached := true
		if pipeCP == nil {
			spec := exprjit.PipelineSpec{
				NumCols:    slotCount,
				Nodes:      nodes,
				FilterNode: filterNode,
				ValueNode:  valueNode,
				GroupCol:   -1,
				Sink:       pSink,
			}
			var perr error
			pipeCP, cached, perr = lookupOrCompileVRS1Pipeline(spec, fp)
			if perr != nil {
				return false, nil
			}
		}
		if !cached {
			defer pipeCP.Release()
		}
		sc := vrs1PipelineScratchPool.Get()
		defer vrs1PipelineScratchPool.Put(sc)
		pCols := exprjit.PipelineCols{
			RowCount: in.RowCount,
			Cols:     in.Cols,
			F64Cols:  in.F64Cols,
			ColNulls: in.ColNulls,
		}
		pRes, perr := pipeCP.ExecInto(sc, &pCols, nil, nil)
		if perr != nil {
			return false, nil
		}
		res.Count = pRes.Count
		res.Sum = pRes.SumI64
	} else {
		cp, err := vc.compileAggJIT(&prog)
		if err != nil {
			return false, nil
		}
		if err := cp.Eval(&in, &res); err != nil {
			return false, nil
		}
	}

	sumI64 := res.Sum
	countI64 := int64(res.Count)
	minI64 := res.Min
	maxI64 := res.Max
	hasMin := res.HasMin
	hasVal := res.Count > 0 && valCol >= 0

	// Apply exact O(D) delta compensation when buffered writes are pending.
	if delta != nil {
		// Ensure predicate columns point at cached slices for evalPredAt on base rows.
		for i := range preds {
			if preds[i].skip {
				continue
			}
			slot, err := r.loadCachedOrWorkCol(vc, idx, preds[i].col, preds[i].kind)
			if err != nil {
				return false, nil
			}
			preds[i].bufIdx = slot
		}
		subtractBase := func(br int) bool {
			if br < lo || br >= hi {
				return true
			}
			if activePreds > 0 && !r.rowMatches(preds, br) {
				return true
			}
			if valCol < 0 {
				countI64--
				return true
			}
			if len(valCB.nulls) != 0 && (valCB.nulls[br>>3]&(1<<(uint(br)&7))) != 0 {
				return true
			}
			if hasMinMax && (valCB.ints[br] <= minI64 || valCB.ints[br] >= maxI64) {
				// The next smallest or largest value takes a look at every row.
				return false
			}
			var ok bool
			sumI64, ok = vrs1SafeSubI64(sumI64, valCB.ints[br])
			if !ok {
				return false
			}
			countI64--
			return true
		}
		for _, br := range delta.DeadBase {
			if !subtractBase(int(br)) {
				return false, nil
			}
		}
		for dr := range delta.RowCount {
			if delta.RowDead(dr) {
				continue
			}
			if activePreds > 0 && !vrs1DeltaRowMatches(delta, preds, dr) {
				continue
			}
			if lo != 0 || hi != idx.RowCount {
				// Narrowed PK range must also check PK bounds on delta rows.
				if !vrs1DeltaRowInPKRange(delta, dr, idx, preds) {
					continue
				}
			}
			if valCol < 0 {
				countI64++
				continue
			}
			if delta.IsNull(valCol, dr) {
				if hasCountStar {
					// COUNT(*) counts this row and the value's COUNT does not.
					return false, nil
				}
				continue
			}
			if v := delta.Ints[valCol][dr]; hasMinMax {
				if !hasMin {
					minI64, maxI64, hasMin = v, v, true
				}
				minI64, maxI64 = min(minI64, v), max(maxI64, v)
			}
			var ok bool
			sumI64, ok = vrs1SafeAddI64(sumI64, delta.Ints[valCol][dr])
			if !ok {
				return false, nil
			}
			countI64++
		}
		hasVal = countI64 > 0 && valCol >= 0
	}

	r.allocGroup(vrs1GroupKey{})
	for ai, ao := range plan.aggOutputs {
		acc := &r.groupAggs[ai]
		acc.count = countI64
		switch ao.agg {
		case sqlast.AggCount:
			// count already set
		case sqlast.AggSum, sqlast.AggAvg:
			acc.sumI64 = sumI64
			acc.hasVal = hasVal
		case sqlast.AggMin:
			acc.minI64 = minI64
			acc.hasVal = hasVal && hasMin
		case sqlast.AggMax:
			acc.maxI64 = maxI64
			acc.hasVal = hasVal && hasMin
		}
	}
	r.groupOrder = append(r.groupOrder, 0)
	r.cur, r.end = 0, 1
	return true, nil
}

func (r *vrs1Rows) execVRS1GroupByAggJIT(
	vc *stmtVRS1Cache,
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	plan vrs1QueryPlan,
	preds []vrs1BoundPred,
	activePreds int,
	lo, hi int,
	limit int64,
) (bool, error) {
	if plan.groupKind != durable.TypedColInt64 && plan.groupKind != durable.TypedColTimestamp {
		return false, nil
	}
	if activePreds > 0 {
		// Delegate filtered GROUP BY to the Go loop for now (keeps cache compact).
		return false, nil
	}
	valCol := -1
	valKind := durable.TypedColumnKind(0)
	for _, ao := range plan.aggOutputs {
		switch ao.agg {
		case sqlast.AggNone:
			continue
		case sqlast.AggCount:
			if ao.col < 0 {
				continue
			}
			if ao.colKind != durable.TypedColInt64 && ao.colKind != durable.TypedColTimestamp {
				return false, nil
			}
			if valCol < 0 {
				valCol, valKind = ao.col, ao.colKind
			} else if valCol != ao.col {
				return false, nil
			}
		case sqlast.AggSum, sqlast.AggAvg:
			if ao.colKind != durable.TypedColInt64 && ao.colKind != durable.TypedColTimestamp {
				return false, nil
			}
			if valCol < 0 {
				valCol, valKind = ao.col, ao.colKind
			} else if valCol != ao.col {
				return false, nil
			}
		default:
			return false, nil
		}
	}
	if valCol < 0 {
		// Pure GROUP BY COUNT(*) without a SUM/AVG value column.
		return false, nil
	}

	gCB, gNulls, _, err := vc.ensureCachedWorkCol(idx, plan.groupCol, plan.groupKind)
	if err != nil || len(gNulls) != 0 {
		return false, nil
	}
	vCB, vNulls, vSafe, err := vc.ensureCachedWorkCol(idx, valCol, valKind)
	if err != nil || len(vNulls) != 0 || !vSafe {
		return false, nil
	}

	numCols := 2
	vSlot := uint8(1)
	if plan.groupCol == valCol {
		numCols = 1
		vSlot = 0
	}
	nodes := r.jitNodes[:1]
	nodes[0] = exprjit.Node{Op: exprjit.OpColRef, Col: vSlot, A: -1, B: -1, C: -1}
	prog := exprjit.Program{
		Nodes:      nodes,
		NumCols:    numCols,
		FilterNode: -1,
		ValueNode:  0,
		GroupCol:   0,
		Sink:       exprjit.SinkHashGroupSum,
	}

	fp := vrs1PipelineFingerprint(&prog, exprjit.PipelineSinkHashGroupSum, nil)
	pipeCP := lookupVRS1PipelineFast(fp)
	cached := true
	if pipeCP == nil {
		spec := exprjit.PipelineSpec{
			NumCols:    numCols,
			Nodes:      nodes,
			FilterNode: -1,
			ValueNode:  0,
			GroupCol:   0,
			Sink:       exprjit.PipelineSinkHashGroupSum,
		}
		var perr error
		pipeCP, cached, perr = lookupOrCompileVRS1Pipeline(spec, fp)
		if perr != nil {
			return false, nil
		}
	}
	if !cached {
		defer pipeCP.Release()
	}

	sc := vrs1PipelineScratchPool.Get()
	defer vrs1PipelineScratchPool.Put(sc)

	hashCap := vrs1JITHashMinCap
	pCols := exprjit.PipelineCols{
		RowCount: hi - lo,
	}
	pCols.Cols[0] = gCB.ints[lo:hi]
	if numCols == 2 {
		pCols.Cols[1] = vCB.ints[lo:hi]
	}

	for {
		vrs1EnsurePipeHash(sc, hashCap)
		pRes, perr := pipeCP.ExecInto(sc, &pCols, nil, nil)
		if perr != nil {
			return false, nil
		}
		if !pRes.HashOverflow {
			break
		}
		hashCap *= 2
		if hashCap > vrs1JITHashMaxCap {
			return false, nil
		}
	}

	hashKeys := sc.HashKeys[:hashCap]
	hashSums := sc.HashSums[:hashCap]
	hashCounts := sc.HashCounts[:hashCap]

	// Apply exact O(D) delta compensation directly on the pooled hash table.
	if delta != nil {
		mask := uint64(hashCap - 1)
		addEntry := func(key, val int64) bool {
			slot := exprjit.HashMix64(uint64(key)) & mask
			for range hashCap {
				if hashCounts[slot] == 0 {
					hashKeys[slot] = key
					hashSums[slot] = val
					hashCounts[slot] = 1
					return true
				}
				if hashKeys[slot] == key {
					next, ok := vrs1SafeAddI64(hashSums[slot], val)
					if !ok {
						return false
					}
					hashSums[slot] = next
					hashCounts[slot]++
					return true
				}
				slot = (slot + 1) & mask
			}
			return false
		}
		// Add before taking away, so that no group empties while keys that
		// probed past it are still being looked up.
		for dr := range delta.RowCount {
			if delta.RowDead(dr) {
				continue
			}
			if delta.IsNull(plan.groupCol, dr) || delta.IsNull(valCol, dr) {
				// NULL group or NULL value in delta: fall back to general Go path.
				return false, nil
			}
			if !addEntry(delta.Ints[plan.groupCol][dr], delta.Ints[valCol][dr]) {
				return false, nil
			}
		}
		// Every row taken away is in the table, so its group is too. A group
		// that reaches zero rows on the way still has others behind it.
		subEntry := func(key, val int64) bool {
			slot := exprjit.HashMix64(uint64(key)) & mask
			for range hashCap {
				if hashCounts[slot] != 0 && hashKeys[slot] == key {
					next, ok := vrs1SafeSubI64(hashSums[slot], val)
					if !ok {
						return false
					}
					hashSums[slot] = next
					hashCounts[slot]--
					return true
				}
				slot = (slot + 1) & mask
			}
			return false
		}
		for _, br := range delta.DeadBase {
			i := int(br)
			if i >= lo && i < hi && !subEntry(gCB.ints[i], vCB.ints[i]) {
				return false, nil
			}
		}
	}

	// Copy active groups (count > 0) into r.groupKeys / r.groupAggs for ordering & output.
	nAgg := len(plan.aggOutputs)
	for slot := range hashCap {
		cnt := hashCounts[slot]
		if cnt == 0 {
			continue
		}
		gi := r.allocGroup(vrs1GroupKey{i64: hashKeys[slot]})
		base := gi * nAgg
		s := hashSums[slot]
		c := int64(cnt)
		for ai := range nAgg {
			agg := plan.aggOutputs[ai].agg
			if agg == sqlast.AggNone {
				continue
			}
			acc := &r.groupAggs[base+ai]
			acc.count = c
			if agg == sqlast.AggSum || agg == sqlast.AggAvg {
				acc.sumI64 = s
				acc.hasVal = true
			}
		}
	}
	r.finishAggOrder(plan, limit)
	return true, nil
}
