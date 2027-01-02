package query

import (
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

func (p *plan) setColumnarAggScale(aggs []columnarAggState, scale int8) {
	for ci, pc := range p.columns {
		if pc.agg != aggCount {
			aggs[ci].scale = scale
		}
	}
}

func (p *plan) mergeVCSDAggResult(aggs []columnarAggState, hasVal bool, valType columnbatch.ColType, res *exprjit.EvalResult) {
	cnt := int64(res.Count)
	for ci, pc := range p.columns {
		st := &aggs[ci]
		st.count += cnt
		if hasVal && pc.agg != aggCount {
			st.colType = valType
			if valType == columnbatch.TypeFloat64 {
				st.sumF64 += res.SumF64
				if res.HasMin {
					mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, res.MinF64, res.MaxF64)
				}
			} else {
				st.sumI64 += res.Sum
				if res.HasMin {
					mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, res.Min, res.Max)
				}
			}
		}
	}
}

func (p *plan) evalVCSDFilterAgg(
	valToBatch []int, s *vcsdJITScratch, cols []*vcsdCachedCol,
	nCols, valIdx int, hasVal, hasMinMax bool,
) (exprjit.EvalResult, bool) {
	b := newVCSDExprBuilder(valToBatch, s.slots[:nCols], s.types[:nCols], nCols, s.nodesBuf[:], &s.in)
	if cols != nil {
		b.attachVCSDScratch(s, cols)
	} else {
		b.setStrViewSlots(s.strColSlot[:nCols])
		b.setScales(s.scales[:nCols])
		b.probeKeys = &s.probeKeys
		b.probeOcc = &s.probeOcc
	}
	filtNode, ok := b.lower(p.where)
	if !ok {
		return exprjit.EvalResult{}, false
	}
	valueNode, sink := -1, exprjit.SinkCount
	var valType columnbatch.ColType
	if hasVal {
		valType = s.types[valIdx]
		vn := b.colNodeIdx[valIdx]
		if vn < 0 {
			var okV bool
			if vn, okV = b.emitColRef(valIdx, valType); !okV {
				return exprjit.EvalResult{}, false
			}
		}
		valueNode = int(vn)
		sink = columnarAggJITSink(valType, hasMinMax)
	}
	prog := exprjit.Program{Nodes: b.nodes, NumCols: b.effectiveNumCols(), FilterNode: int(filtNode), ValueNode: valueNode, GroupCol: -1, Sink: sink, FloatMode: exprjit.FloatStrict}
	s.res = exprjit.EvalResult{}
	if err := getVCSDInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return exprjit.EvalResult{}, false
	}
	if hasVal && valType == columnbatch.TypeFloat64 && math.IsInf(s.res.SumF64, 0) {
		return exprjit.EvalResult{}, false
	}
	return s.res, true
}

func evalVCSDCachedWhereIndices(p *plan, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, rowCount int) (int, bool) {
	if matched, ok := tryEvalVCSDCachedStrEqIndices(p, snapshot, projCols, sc, -1); ok {
		return matched, true
	}
	s := vcsdJITPool.Get()
	defer vcsdJITPool.Put(s)
	var fPhys [exprjit.MaxCols]int
	nf := 0
	if !collectVCSDWhereSlots(p.where, sc.valToBatch, s.slots[:], &nf) || !resolveVCSDPhysCols(s.slots[:nf], projCols, fPhys[:nf]) {
		return 0, false
	}
	fCols := s.cols[:nf]
	if _, _, hit := lookupVCSDCachedColsN(snapshot, fPhys[:nf], fCols); !hit {
		return 0, false
	}
	defer releaseVCSDCols(fCols)
	populateVCSDSidecars(s, sc, fPhys[:nf])
	s.in.RowCount = rowCount
	if !bindVCSDCachedCols(s, fCols) {
		return 0, false
	}
	eb := newVCSDExprBuilder(sc.valToBatch, s.slots[:nf], s.types[:nf], nf, s.nodesBuf[:], &s.in)
	eb.attachVCSDScratch(s, fCols)
	fn, ok := eb.lower(p.where)
	if !ok {
		return 0, false
	}
	sc.strSelIdx = growKeepCap(sc.strSelIdx, rowCount)
	s.in.OutIndices = sc.strSelIdx[:rowCount]
	prog := exprjit.Program{Nodes: eb.nodes, NumCols: eb.effectiveNumCols(), FilterNode: int(fn), ValueNode: -1, GroupCol: -1, Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict}
	s.res = exprjit.EvalResult{}
	if err := getVCSDInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return 0, false
	}
	return int(s.res.Count), true
}

func evalVCSDCachedWhereIndicesLimited(
	p *plan, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, rowCount, limit int,
) (int, bool) {
	if matched, ok := tryEvalVCSDCachedStrEqIndices(p, snapshot, projCols, sc, limit); ok {
		return matched, true
	}
	if limit < 0 || rowCount <= 2048 {
		return evalVCSDCachedWhereIndices(p, snapshot, projCols, sc, rowCount)
	}
	s := vcsdJITPool.Get()
	defer vcsdJITPool.Put(s)
	var fPhys [exprjit.MaxCols]int
	nf := 0
	if !collectVCSDWhereSlots(p.where, sc.valToBatch, s.slots[:], &nf) || !resolveVCSDPhysCols(s.slots[:nf], projCols, fPhys[:nf]) {
		return 0, false
	}
	fCols := s.cols[:nf]
	if _, _, hit := lookupVCSDCachedColsN(snapshot, fPhys[:nf], fCols); !hit {
		return 0, false
	}
	defer releaseVCSDCols(fCols)
	populateVCSDSidecars(s, sc, fPhys[:nf])
	if !bindVCSDCachedCols(s, fCols) {
		return 0, false
	}
	eb := newVCSDExprBuilder(sc.valToBatch, s.slots[:nf], s.types[:nf], nf, s.nodesBuf[:], &s.in)
	eb.attachVCSDScratch(s, fCols)
	fn, ok := eb.lower(p.where)
	if !ok {
		return 0, false
	}
	prog := exprjit.Program{Nodes: eb.nodes, NumCols: eb.effectiveNumCols(), FilterNode: int(fn), ValueNode: -1, GroupCol: -1, Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict}
	jit := getVCSDInstantJIT()
	sc.strSelIdx = growKeepCap(sc.strSelIdx, rowCount)
	out := sc.strSelIdx[:rowCount]
	total := 0
	// Scan in 64-row-aligned chunks so selective queries stay zero-decode fast
	// while non-selective bounded LIMIT queries exit early.
	chunkCap := 2048
	for off := 0; off < rowCount && total < limit; {
		n := min(chunkCap, rowCount-off)
		s.in.RowCount = n
		wOff := off >> 6
		wEnd := (off + n + 63) >> 6
		for i := range nf {
			c := fCols[i]
			switch c.colType {
			case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool:
				s.in.Cols[i] = c.vals[off : off+n]
				if c.hasNulls {
					s.in.ColNulls[i] = c.nulls[wOff:wEnd]
				}
			case columnbatch.TypeFloat64:
				s.in.F64Cols[i] = c.f64[off : off+n]
				if c.hasNulls {
					s.in.ColNulls[i] = c.nulls[wOff:wEnd]
				}
			case columnbatch.TypeBytes:
				ss := s.strColSlot[i]
				s.in.StrViewCols[ss] = c.strViews[off : off+n]
				if c.hasNulls {
					s.in.StrViewNulls[ss] = c.nulls[wOff:wEnd]
				}
				switch s.bytesMode[i] {
				case vcsdBytesTS:
					s.in.Cols[i] = c.tsMicros[off : off+n]
					if c.hasNulls {
						s.in.ColNulls[i] = c.nulls[wOff:wEnd]
					}
				case vcsdBytesUUID:
					s.in.Cols[i] = c.uuidHi[off : off+n]
					loIdx := s.uuidLoIdx[i]
					s.in.Cols[loIdx] = c.uuidLo[off : off+n]
					if c.hasNulls {
						s.in.ColNulls[i] = c.nulls[wOff:wEnd]
						s.in.ColNulls[loIdx] = c.nulls[wOff:wEnd]
					}
				case vcsdBytesDict:
					s.in.Cols[i] = c.dictCodes[off : off+n]
				}
			}
		}
		s.in.OutIndices = out[total : total+n]
		s.res = exprjit.EvalResult{}
		if err := jit.Eval(&prog, &s.in, &s.res); err != nil {
			return 0, false
		}
		take := min(int(s.res.Count), limit-total)
		if off != 0 {
			for k := total; k < total+take; k++ {
				out[k] += uint32(off)
			}
		}
		total += take
		off += n
		if chunkCap < 16384 {
			chunkCap *= 2
		}
	}
	return total, true
}

func gatherVCSDStrAgg(vCol *vcsdCachedCol, idxs []uint32) (exprjit.EvalResult, bool) {
	var cnt uint64
	if vCol.colType == columnbatch.TypeInt64 || vCol.colType == columnbatch.TypeDecimal {
		var sum, mn, mx int64
		for _, r := range idxs {
			ri := int(r)
			if vCol.hasNulls && (vCol.nulls[ri>>6]&(1<<uint(ri&63))) != 0 {
				continue
			}
			v := vCol.vals[ri]
			sum += v
			if cnt == 0 {
				mn, mx = v, v
			} else {
				mn, mx = min(mn, v), max(mx, v)
			}
			cnt++
		}
		return exprjit.EvalResult{Count: cnt, Sum: sum, Min: mn, Max: mx, HasMin: cnt > 0}, true
	}
	var sum, mn, mx float64
	for _, r := range idxs {
		ri := int(r)
		if vCol.hasNulls && (vCol.nulls[ri>>6]&(1<<uint(ri&63))) != 0 {
			continue
		}
		v := vCol.f64[ri]
		sum += v
		if math.IsInf(sum, 0) {
			return exprjit.EvalResult{}, false
		}
		if cnt == 0 {
			mn, mx = v, v
		} else {
			mn, mx = float64MinPG(mn, v), float64MaxPG(mx, v)
		}
		cnt++
	}
	return exprjit.EvalResult{Count: cnt, SumF64: sum, MinF64: mn, MaxF64: mx, HasMin: cnt > 0}, true
}

func (p *plan) tryRunFileColumnarStrView16Agg(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
	hasVal, hasMinMax, hasCountStar bool, valNumPath int,
) (bool, error) {
	op, target, ok := strView16OpOf(p.where)
	if !ok {
		return false, nil
	}
	wCol := p.where.col
	if p.where.kind == predNot && len(p.where.kids) == 1 {
		wCol = p.where.kids[0].col
	}
	if wCol < 0 || wCol >= len(sc.valToBatch) {
		return false, nil
	}
	fSlot := sc.valToBatch[wCol]
	if fSlot < 0 || fSlot >= len(projCols) {
		return false, nil
	}
	fPhys, vPhys := projCols[fSlot], -1
	if p.where.kind == predCmp && p.where.lit.kind == kindString && !p.where.insensitive {
		if sc.sidecarAt(fPhys) == ColumnarSidecarDate || sc.sidecarAt(fPhys) == ColumnarSidecarTimestamp {
			if _, _, okTS := parseVCSDTemporalBytes(target); okTS {
				return false, nil
			}
		}
		if sc.sidecarAt(fPhys) == ColumnarSidecarUUID {
			if _, _, okUUID := parseVCSDCanonicalUUID(target); okUUID {
				return false, nil
			}
		}
	}
	if hasVal {
		if vSlot := sc.numToBatch[valNumPath]; vSlot < 0 || vSlot >= len(projCols) {
			return false, nil
		} else {
			vPhys = projCols[vSlot]
		}
	}
	fCol, vCol, batches, peakRows, hit := lookupVCSDStrCols(snapshot, fPhys, vPhys)
	if !hit {
		return false, nil
	}
	defer fCol.release()
	if vCol != fCol {
		defer vCol.release()
	}
	if fCol.colType != columnbatch.TypeBytes ||
		(isStrViewCaseInsensitive(op) && len(target) > 0 && (!fCol.allASCII || !vcsdBytesAllASCII(target))) ||
		(hasVal && ((vCol.colType != columnbatch.TypeInt64 && vCol.colType != columnbatch.TypeDecimal && vCol.colType != columnbatch.TypeFloat64) ||
			((vCol.colType == columnbatch.TypeInt64 || vCol.colType == columnbatch.TypeDecimal) && !vCol.safeSum) ||
			(vCol.colType == columnbatch.TypeFloat64 && (vCol.hasInf || vCol.hasNaN)) ||
			(hasCountStar && vCol.hasNulls))) {
		return false, nil
	}
	n := len(fCol.strViews)
	var res exprjit.EvalResult
	usedWorkers := vcsdStrWorkerCount(n, stats.Workers)
	if op == exprjit.StrOpEq && len(fCol.strPrints) == n {
		if hasVal {
			sc.strSelIdx = growKeepCap(sc.strSelIdx, n)
			cnt := evalVCSDStrEqIndicesPar(sc, fCol, target, sc.strSelIdx[:n], -1, stats.Workers)
			if res, ok = gatherVCSDStrAgg(vCol, sc.strSelIdx[:cnt]); !ok {
				return false, nil
			}
		} else {
			res.Count = evalVCSDStrEqCountPar(sc, fCol, target, stats.Workers)
		}
	} else if !hasVal {
		if cnt, handled := tryEvalVCSDStrFastCountPar(sc, op, fCol, target, stats.Workers); handled {
			res.Count = cnt
		} else {
			cp := getVCSDStrView16(op, false)
			if cp == nil {
				return false, nil
			}
			cnt, err := evalVCSDStrView16CountPar(sc, cp, fCol, target, stats.Workers)
			if err != nil {
				return false, nil
			}
			res.Count = cnt
		}
	} else {
		cp := getVCSDStrView16(op, true)
		if cp == nil {
			return false, nil
		}
		sc.strSelIdx = growKeepCap(sc.strSelIdx, n)
		cnt, err := evalVCSDStrView16IndicesPar(sc, cp, fCol, target, sc.strSelIdx[:n], -1, stats.Workers)
		if err != nil {
			return false, nil
		}
		if res, ok = gatherVCSDStrAgg(vCol, sc.strSelIdx[:cnt]); !ok {
			return false, nil
		}
	}
	sc.aggs = p.resetColumnarAggs(sc.aggs)
	p.mergeVCSDAggResult(sc.aggs, hasVal, vCol.colType, &res)
	if hasVal && vCol.colType == columnbatch.TypeDecimal {
		p.setColumnarAggScale(sc.aggs, vCol.scale)
	}
	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}
	e.finishFileColumnarStats(stats, usedWorkers, len(projCols), uint64(n), batches, peakRows)
	return true, nil
}

func (p *plan) tryRunFileColumnarFilterAggJIT(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	hasVal, hasMinMax, hasCountStar, valNumPath, ok := p.matchVCSDAggSinks()
	if !ok {
		return false, nil
	}
	if handled, err := p.tryRunFileColumnarStrView16Agg(e, snapshot, projCols, sc, stats, hasVal, hasMinMax, hasCountStar, valNumPath); handled || err != nil {
		return handled, err
	}
	s := vcsdJITPool.Get()
	defer vcsdJITPool.Put(s)
	var physBuf [exprjit.MaxCols]int
	nCols, valIdx := 0, -1
	if !collectVCSDWhereSlots(p.where, sc.valToBatch, s.slots[:], &nCols) {
		return false, nil
	}
	if hasVal {
		vSlot := sc.numToBatch[valNumPath]
		if vSlot < 0 || vSlot >= len(projCols) {
			return false, nil
		}
		if valIdx, ok = internVCSDValSlot(s, &nCols, vSlot); !ok {
			return false, nil
		}
	}
	if !resolveVCSDPhysCols(s.slots[:nCols], projCols, physBuf[:nCols]) {
		return false, nil
	}
	cols := s.cols[:nCols]
	batches, peakRows, hit := lookupVCSDCachedColsN(snapshot, physBuf[:nCols], cols)
	if !hit {
		return false, nil
	}
	defer releaseVCSDCols(cols)
	populateVCSDSidecars(s, sc, physBuf[:nCols])
	if !bindVCSDCachedCols(s, cols) {
		return false, nil
	}
	var valType columnbatch.ColType
	if hasVal {
		valType = s.types[valIdx]
		if valType == columnbatch.TypeBool ||
			((valType == columnbatch.TypeInt64 || valType == columnbatch.TypeDecimal) && !cols[valIdx].safeSum) ||
			(valType == columnbatch.TypeFloat64 && cols[valIdx].hasInf) ||
			(hasCountStar && cols[valIdx].hasNulls) {
			return false, nil
		}
	}
	s.in.RowCount = vcsdColRowCount(cols[0], s.types[0])
	res, ok := p.evalVCSDFilterAgg(sc.valToBatch, s, cols, nCols, valIdx, hasVal, hasMinMax)
	if !ok {
		return false, nil
	}
	sc.aggs = p.resetColumnarAggs(sc.aggs)
	p.mergeVCSDAggResult(sc.aggs, hasVal, valType, &res)
	if hasVal && valType == columnbatch.TypeDecimal {
		p.setColumnarAggScale(sc.aggs, cols[valIdx].scale)
	}
	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(s.in.RowCount), batches, peakRows)
	return true, nil
}

func aggSpecOp(kind aggKind, t columnbatch.ColType) (exprjit.AggOp, bool) {
	switch kind {
	case aggCount:
		return exprjit.AggCount, true
	case aggSum, aggAvg:
		if t == columnbatch.TypeFloat64 {
			return exprjit.AggSumF64, true
		}
		return exprjit.AggSumI64, true
	case aggMin:
		if t == columnbatch.TypeFloat64 {
			return exprjit.AggMinF64, true
		}
		return exprjit.AggMinI64, true
	case aggMax:
		if t == columnbatch.TypeFloat64 {
			return exprjit.AggMaxF64, true
		}
		return exprjit.AggMaxI64, true
	default:
		return exprjit.AggNone, false
	}
}

func collectVCSDMultiAggCols(
	p *plan, sc *fileColumnarScratch, projCols []int,
	s *vcsdJITScratch, nCols *int, aggColIdx []int,
) bool {
	for ci, pc := range p.columns {
		aggColIdx[ci] = -1
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				continue
			}
			if pc.value >= len(sc.valToBatch) {
				return false
			}
			vSlot := sc.valToBatch[pc.value]
			if vSlot < 0 || vSlot >= len(projCols) {
				return false
			}
			idx, ok := internVCSDValSlot(s, nCols, vSlot)
			if !ok {
				return false
			}
			aggColIdx[ci] = idx
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(sc.numToBatch) {
				return false
			}
			vSlot := sc.numToBatch[pc.num]
			if vSlot < 0 || vSlot >= len(projCols) {
				return false
			}
			idx, ok := internVCSDValSlot(s, nCols, vSlot)
			if !ok {
				return false
			}
			aggColIdx[ci] = idx
		default:
			return false
		}
	}
	return true
}

func validateVCSDMultiAggCols(p *plan, aggColIdx []int, types []columnbatch.ColType, cols []*vcsdCachedCol) bool {
	for ci, pc := range p.columns {
		idx := aggColIdx[ci]
		if idx < 0 {
			continue
		}
		c := cols[idx]
		t := types[idx]
		switch pc.agg {
		case aggSum, aggAvg:
			if t != columnbatch.TypeInt64 && t != columnbatch.TypeDecimal && t != columnbatch.TypeFloat64 {
				return false
			}
			if (t == columnbatch.TypeInt64 || t == columnbatch.TypeDecimal) && !c.safeSum {
				return false
			}
			if t == columnbatch.TypeFloat64 && (c.hasNaN || c.hasInf) {
				return false
			}
		case aggMin, aggMax:
			if t != columnbatch.TypeInt64 && t != columnbatch.TypeDecimal && t != columnbatch.TypeFloat64 {
				return false
			}
			if t == columnbatch.TypeFloat64 && (c.hasNaN || c.hasInf) {
				return false
			}
		}
	}
	return true
}

func buildVCSDMultiAggSpecs(
	p *plan, b *vcsdExprBuilder, aggColIdx []int, types []columnbatch.ColType, dst []exprjit.AggSpec,
) bool {
	for ci, pc := range p.columns {
		idx := aggColIdx[ci]
		if pc.agg == aggCount && idx < 0 {
			dst[ci] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
			continue
		}
		if idx < 0 {
			return false
		}
		t := types[idx]
		op, ok := aggSpecOp(pc.agg, t)
		if !ok {
			return false
		}
		vn, ok := b.emitColRefCached(idx, t)
		if !ok {
			return false
		}
		dst[ci] = exprjit.AggSpec{Op: op, ValueNode: vn}
	}
	return true
}

func (p *plan) tryRunFileColumnarMultiAggJIT(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	if p == nil || len(p.columns) == 0 || len(p.columns) > exprjit.MaxAggs {
		return false, nil
	}
	s := vcsdJITPool.Get()
	defer vcsdJITPool.Put(s)

	var physBuf [exprjit.MaxCols]int
	var aggColIdx [exprjit.MaxAggs]int
	var aggSpecs [exprjit.MaxAggs]exprjit.AggSpec

	nCols := 0
	if p.where != nil && !collectVCSDWhereSlots(p.where, sc.valToBatch, s.slots[:], &nCols) {
		return false, nil
	}
	if !collectVCSDMultiAggCols(p, sc, projCols, s, &nCols, aggColIdx[:len(p.columns)]) || nCols == 0 {
		return false, nil
	}
	if !resolveVCSDPhysCols(s.slots[:nCols], projCols, physBuf[:nCols]) {
		return false, nil
	}
	cols := s.cols[:nCols]
	batches, peakRows, hit := lookupVCSDCachedColsN(snapshot, physBuf[:nCols], cols)
	if !hit {
		return false, nil
	}
	defer releaseVCSDCols(cols)
	populateVCSDSidecars(s, sc, physBuf[:nCols])
	if !bindVCSDCachedCols(s, cols) || !validateVCSDMultiAggCols(p, aggColIdx[:len(p.columns)], s.types[:nCols], cols) {
		return false, nil
	}
	s.in.RowCount = vcsdColRowCount(cols[0], s.types[0])
	if s.in.RowCount == 0 {
		return false, nil
	}

	b := newVCSDExprBuilder(sc.valToBatch, s.slots[:nCols], s.types[:nCols], nCols, s.nodesBuf[:], &s.in)
	b.attachVCSDScratch(s, cols)
	filtNode := -1
	if p.where != nil {
		fn, ok := b.lower(p.where)
		if !ok {
			return false, nil
		}
		filtNode = int(fn)
	}
	if !buildVCSDMultiAggSpecs(p, &b, aggColIdx[:len(p.columns)], s.types[:nCols], aggSpecs[:len(p.columns)]) {
		return false, nil
	}

	prog := exprjit.Program{
		Nodes:      b.nodes,
		NumCols:    b.effectiveNumCols(),
		FilterNode: filtNode,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkMultiAgg,
		FloatMode:  exprjit.FloatStrict,
		Aggs:       aggSpecs[:len(p.columns)],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSDInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return false, nil
	}

	sc.aggs = p.resetColumnarAggs(sc.aggs)
	for ci, pc := range p.columns {
		ar := &s.res.AggResults[ci]
		st := &sc.aggs[ci]
		if pc.agg == aggCount {
			st.count = int64(ar.Count)
			continue
		}
		t := s.types[aggColIdx[ci]]
		if aggSpecs[ci].Op == exprjit.AggSumF64 && math.IsInf(ar.SumF64, 0) {
			return false, nil
		}
		st.colType = t
		st.scale = cols[aggColIdx[ci]].scale
		st.count = int64(ar.Count)
		switch pc.agg {
		case aggSum, aggAvg:
			if t == columnbatch.TypeFloat64 {
				st.sumF64 = ar.SumF64
			} else {
				st.sumI64 = ar.SumI64
			}
		case aggMin:
			if ar.HasVal {
				st.hasExtreme = true
				if t == columnbatch.TypeFloat64 {
					st.minF64 = ar.MinF64
				} else {
					st.minI64 = ar.MinI64
				}
			}
		case aggMax:
			if ar.HasVal {
				st.hasExtreme = true
				if t == columnbatch.TypeFloat64 {
					st.maxF64 = ar.MaxF64
				} else {
					st.maxI64 = ar.MaxI64
				}
			}
		}
	}
	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(s.in.RowCount), batches, peakRows)
	return true, nil
}

// tryAccumulateColumnarBatchJIT runs streaming per-batch InstantJIT directly
// over an L1/L2-resident columnbatch.Batch with no row cap (scales across
// ScanColumnarParallel workers). Returns false to fall back to accumulateBatch.
func tryAccumulateColumnarBatchJIT(
	p *plan, sc *fileColumnarScratch, b *columnbatch.Batch, aggs []columnarAggState,
) bool {
	if b.Rows == 0 {
		return false
	}
	hasVal, hasMinMax, hasCountStar, valNumPath, ok := p.matchVCSDAggSinks()
	if !ok {
		return false
	}
	s := vcsdJITPool.Get()
	defer vcsdJITPool.Put(s)
	nCols, valIdx := 0, -1
	if !collectVCSDWhereSlots(p.where, sc.valToBatch, s.slots[:], &nCols) {
		return false
	}
	if hasVal {
		vSlot := sc.numToBatch[valNumPath]
		if vSlot < 0 || vSlot >= len(b.Cols) {
			return false
		}
		if valIdx, ok = internVCSDValSlot(s, &nCols, vSlot); !ok {
			return false
		}
	}
	nullWords := (b.Rows + 63) >> 6
	s.in.RowCount = b.Rows
	for i := range nCols {
		sl := s.slots[i]
		if sl >= len(b.Cols) {
			return false
		}
		col := &b.Cols[sl]
		if col.Type != columnbatch.TypeInt64 && col.Type != columnbatch.TypeFloat64 {
			return false
		}
		s.types[i] = col.Type
		if col.Type == columnbatch.TypeFloat64 {
			src := col.F64[:b.Rows]
			for r, v := range src {
				if !col.IsNull(r) && (math.IsNaN(v) || (hasVal && i == valIdx && math.IsInf(v, 0))) {
					return false
				}
			}
			s.in.F64Cols[i] = src
		} else {
			s.in.Cols[i] = col.I64[:b.Rows]
		}
		if col.HasNulls() {
			if len(col.Nulls) < nullWords {
				return false
			}
			s.in.ColNulls[i] = col.Nulls[:nullWords]
		}
	}
	var valType columnbatch.ColType
	if hasVal {
		valType = s.types[valIdx]
		vCol := &b.Cols[s.slots[valIdx]]
		if (hasCountStar && vCol.HasNulls()) || (valType == columnbatch.TypeInt64 && !vcsdInt64SliceSafeSum(vCol.I64[:b.Rows])) {
			return false
		}
	}
	res, ok := p.evalVCSDFilterAgg(sc.valToBatch, s, nil, nCols, valIdx, hasVal, hasMinMax)
	if !ok {
		return false
	}
	if res.Count == 0 {
		return true
	}
	if hasVal {
		for ci, pc := range p.columns {
			if pc.agg == aggSum || pc.agg == aggAvg {
				if valType == columnbatch.TypeFloat64 {
					if _, ok := checkedAddFloat64(aggs[ci].sumF64, res.SumF64); !ok {
						return false
					}
				} else if _, ok := checkedAddInt64(aggs[ci].sumI64, res.Sum); !ok {
					return false
				}
			}
		}
	}
	p.mergeVCSDAggResult(aggs, hasVal, valType, &res)
	return true
}
