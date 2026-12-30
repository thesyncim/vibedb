package query

import (
	"cmp"
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	vcsbGroupInitHashCap  = 1024
	vcsbGroupMaxHashCap   = 1 << 19 // 524,288 (>= 2x vcsbCacheMaxRows)
	vcsbGroupMaxRetainCap = 1 << 18 // 262,144 max retained hash capacity in pool
)

type vcsbGroupMultiAggScratch struct {
	hashKeys      []int64
	hashKeys2     []int64
	hashCounts    []uint64
	hashTouched   []uint32
	hashAggVals   [exprjit.MaxAggs][]int64
	hashAggCounts [exprjit.MaxAggs][]uint64
	order         []int32
}

var vcsbGroupMultiAggPool = memlife.NewPool(
	func() *vcsbGroupMultiAggScratch { return &vcsbGroupMultiAggScratch{} },
	func(gs *vcsbGroupMultiAggScratch) bool {
		return cap(gs.hashKeys) <= vcsbGroupMaxRetainCap && cap(gs.hashAggCounts[0]) <= vcsbGroupMaxRetainCap
	},
)

func (gs *vcsbGroupMultiAggScratch) ensureAggBufs(size, nAggs int, aggOps []exprjit.AggOp) {
	for ai := range nAggs {
		if cap(gs.hashAggCounts[ai]) < size {
			gs.hashAggCounts[ai] = make([]uint64, size)
		} else {
			gs.hashAggCounts[ai] = gs.hashAggCounts[ai][:size]
		}
		if aggOps[ai] != exprjit.AggCount {
			if cap(gs.hashAggVals[ai]) < size {
				gs.hashAggVals[ai] = make([]int64, size)
			} else {
				gs.hashAggVals[ai] = gs.hashAggVals[ai][:size]
			}
		}
	}
}

func (gs *vcsbGroupMultiAggScratch) ensureHashBufs(hCap, nAggs int, needKey2 bool, aggOps []exprjit.AggOp) {
	if cap(gs.hashKeys) < hCap {
		gs.hashKeys = make([]int64, hCap)
	} else {
		gs.hashKeys = gs.hashKeys[:hCap]
	}
	if needKey2 {
		if cap(gs.hashKeys2) < hCap {
			gs.hashKeys2 = make([]int64, hCap)
		} else {
			gs.hashKeys2 = gs.hashKeys2[:hCap]
		}
	}
	if cap(gs.hashCounts) < hCap {
		gs.hashCounts = make([]uint64, hCap)
	} else {
		gs.hashCounts = gs.hashCounts[:hCap]
	}
	if cap(gs.hashTouched) < hCap {
		gs.hashTouched = make([]uint32, hCap)
	} else {
		gs.hashTouched = gs.hashTouched[:hCap]
	}
	gs.ensureAggBufs(hCap, nAggs, aggOps)
}

func (gs *vcsbGroupMultiAggScratch) clearFull(n, nAggs int, aggOps []exprjit.AggOp, clearHashCounts bool) {
	if clearHashCounts {
		clear(gs.hashCounts[:n])
	}
	for ai := range nAggs {
		clear(gs.hashAggCounts[ai][:n])
		if aggOps[ai] != exprjit.AggCount {
			clear(gs.hashAggVals[ai][:n])
		}
	}
}

func (gs *vcsbGroupMultiAggScratch) clearTouched(touched []uint32, nAggs int, aggOps []exprjit.AggOp) {
	for _, slot := range touched {
		gs.hashCounts[slot] = 0
		for ai := range nAggs {
			gs.hashAggCounts[ai][slot] = 0
			if aggOps[ai] != exprjit.AggCount {
				gs.hashAggVals[ai][slot] = 0
			}
		}
	}
}

type vcsbGroupMultiAggSpec struct {
	nGroupCols   int
	groupColIdx  [2]int
	colAggSlot   [exprjit.MaxAggs]int
	colValIdx    [exprjit.MaxAggs]int
	aggOps       [exprjit.MaxAggs]exprjit.AggOp
	nAggs        int
	presenceSlot int
	hasSumF64    bool
}

func (p *plan) matchColumnarGroupMultiAgg() bool {
	if p == nil || !p.grouped || len(p.groupPostOrder) != 0 ||
		len(p.columns) == 0 || len(p.columns) > exprjit.MaxAggs {
		return false
	}
	nGrp := len(p.groupCols)
	if nGrp != 1 && nGrp != 2 {
		return false
	}
	for _, o := range p.order {
		if o.slot < 0 || o.slot >= nGrp {
			return false
		}
	}
	for _, pc := range p.columns {
		switch pc.agg {
		case aggNone:
			if pc.slot < 0 || pc.slot >= nGrp {
				return false
			}
		case aggCount:
			if pc.value >= 0 && pc.value >= len(p.valuePaths) {
				return false
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func collectVCSBGroupMultiAggCols(
	p *plan, sc *fileColumnarScratch, projCols []int,
	s *vcsbJITScratch, nCols *int, spec *vcsbGroupMultiAggSpec,
) bool {
	spec.nGroupCols = len(p.groupCols)
	for gi, vp := range p.groupCols {
		if vp < 0 || vp >= len(sc.valToBatch) {
			return false
		}
		gSlot := sc.valToBatch[vp]
		if gSlot < 0 || gSlot >= len(projCols) {
			return false
		}
		idx, ok := internVCSBValSlot(s, nCols, gSlot)
		if !ok {
			return false
		}
		spec.groupColIdx[gi] = idx
	}
	spec.nAggs = 0
	spec.presenceSlot = -1
	for ci, pc := range p.columns {
		spec.colAggSlot[ci] = -1
		spec.colValIdx[ci] = -1
		switch pc.agg {
		case aggNone:
			continue
		case aggCount:
			if pc.value < 0 {
				if spec.presenceSlot < 0 {
					spec.presenceSlot = spec.nAggs
				}
				spec.colAggSlot[ci] = spec.nAggs
				spec.nAggs++
				continue
			}
			vSlot := sc.valToBatch[pc.value]
			if vSlot < 0 || vSlot >= len(projCols) {
				return false
			}
			idx, ok := internVCSBValSlot(s, nCols, vSlot)
			if !ok {
				return false
			}
			spec.colValIdx[ci] = idx
			spec.colAggSlot[ci] = spec.nAggs
			spec.nAggs++
		case aggSum, aggAvg, aggMin, aggMax:
			vSlot := sc.numToBatch[pc.num]
			if vSlot < 0 || vSlot >= len(projCols) {
				return false
			}
			idx, ok := internVCSBValSlot(s, nCols, vSlot)
			if !ok {
				return false
			}
			spec.colValIdx[ci] = idx
			spec.colAggSlot[ci] = spec.nAggs
			spec.nAggs++
		default:
			return false
		}
	}
	return spec.nAggs > 0
}

func validateVCSBGroupMultiAggCols(
	p *plan, spec *vcsbGroupMultiAggSpec, types []columnbatch.ColType, cols []*vcsbCachedCol,
) (anyAggNulls bool, ok bool) {
	for gi := range spec.nGroupCols {
		c := cols[spec.groupColIdx[gi]]
		if c.colType != columnbatch.TypeInt64 || c.hasNulls {
			return false, false
		}
	}
	for ci, pc := range p.columns {
		idx := spec.colValIdx[ci]
		if idx < 0 {
			continue
		}
		c := cols[idx]
		t := types[idx]
		if c.hasNulls {
			anyAggNulls = true
		}
		switch pc.agg {
		case aggSum, aggAvg:
			if t == columnbatch.TypeInt64 && !c.safeSum {
				return false, false
			}
			if t == columnbatch.TypeFloat64 && (c.hasNaN || c.hasInf) {
				return false, false
			}
		case aggMin, aggMax:
			if t == columnbatch.TypeFloat64 && (c.hasNaN || c.hasInf) {
				return false, false
			}
		}
	}
	return anyAggNulls, true
}

func buildVCSBGroupAggSpecs(
	p *plan, b *vcsbExprBuilder, spec *vcsbGroupMultiAggSpec,
	types []columnbatch.ColType, dst []exprjit.AggSpec,
) bool {
	for ci, pc := range p.columns {
		ai := spec.colAggSlot[ci]
		if ai < 0 {
			continue
		}
		if pc.agg == aggCount && pc.value < 0 {
			dst[ai] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
			spec.aggOps[ai] = exprjit.AggCount
			continue
		}
		idx := spec.colValIdx[ci]
		t := types[idx]
		op, ok := aggSpecOp(pc.agg, t)
		if !ok {
			return false
		}
		vn, ok := b.emitColRefCached(idx, t)
		if !ok {
			return false
		}
		dst[ai] = exprjit.AggSpec{Op: op, ValueNode: vn}
		spec.aggOps[ai] = op
		if op == exprjit.AggSumF64 {
			spec.hasSumF64 = true
		}
	}
	return true
}

func scanDenseGroupBound(keys []int64, denseCap int) (maxKey int, dense bool) {
	capU := uint64(denseCap)
	for _, k := range keys {
		if uint64(k) >= capU {
			return 0, false
		}
		if int(k) > maxKey {
			maxKey = int(k)
		}
	}
	return maxKey, true
}

func (p *plan) emitVCSBGroupMultiAgg(
	e *Exec, gs *vcsbGroupMultiAggScratch, spec *vcsbGroupMultiAggSpec,
	types []columnbatch.ColType, isDense bool,
) (bool, error) {
	order := gs.order
	if !isDense && len(p.order) > 0 && len(order) > 1 {
		keys1 := gs.hashKeys
		keys2 := gs.hashKeys2
		slices.SortFunc(order, func(a, b int32) int {
			for _, o := range p.order {
				var c int
				if o.slot == 0 {
					c = cmp.Compare(keys1[a], keys1[b])
				} else {
					c = cmp.Compare(keys2[a], keys2[b])
				}
				if c != 0 {
					return applyOrderDir(c, o.dir)
				}
			}
			return cmp.Compare(a, b)
		})
	}
	outRows := len(order)
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	if spec.hasSumF64 {
		for ci, pc := range p.columns {
			if pc.agg != aggSum && pc.agg != aggAvg {
				continue
			}
			if types[spec.colValIdx[ci]] != columnbatch.TypeFloat64 {
				continue
			}
			ai := spec.colAggSlot[ci]
			counts := gs.hashAggCounts[ai]
			vals := gs.hashAggVals[ai]
			for row := range outRows {
				sl := order[row]
				if counts[sl] > 0 && math.IsInf(math.Float64frombits(uint64(vals[sl])), 0) {
					return false, nil
				}
			}
		}
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	for ci, pc := range p.columns {
		cells := r.Columns[ci].Cells
		if pc.agg == aggNone {
			if isDense {
				for row := range outRows {
					cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(int64(order[row]))}
				}
			} else if pc.slot == 0 {
				keys := gs.hashKeys
				for row := range outRows {
					cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(keys[order[row]])}
				}
			} else {
				keys2 := gs.hashKeys2
				for row := range outRows {
					cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(keys2[order[row]])}
				}
			}
			continue
		}
		ai := spec.colAggSlot[ci]
		counts := gs.hashAggCounts[ai]
		if pc.agg == aggCount {
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: counts[order[row]]}
			}
			continue
		}
		vals := gs.hashAggVals[ai]
		t := types[spec.colValIdx[ci]]
		for row := range outRows {
			sl := order[row]
			cnt := counts[sl]
			if cnt == 0 {
				cells[row] = nullCell()
				continue
			}
			if t == columnbatch.TypeFloat64 {
				fv := math.Float64frombits(uint64(vals[sl]))
				if pc.agg == aggAvg {
					cells[row] = columnarFloatAvgCell(fv, int64(cnt))
				} else {
					cells[row] = Cell{kind: TypeNumber, word: uint64(vals[sl])}
				}
			} else if pc.agg == aggAvg {
				acc := aggAcc{smallCoeff: vals[sl], numN: int(cnt)}
				cell, err := e.Workspace.exactAverageCell(&acc)
				if err != nil {
					return true, err
				}
				cells[row] = r.ownFileCell(cell)
			} else {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(vals[sl])}
			}
		}
	}
	r.RowCount = outRows
	return true, nil
}

func (p *plan) runVCSBDenseGroupMultiAgg(
	e *Exec, s *vcsbJITScratch, gs *vcsbGroupMultiAggScratch,
	spec *vcsbGroupMultiAggSpec, nodes []exprjit.Node, nCols, filtNode int,
	aggSpecs []exprjit.AggSpec, denseLimit int,
) (bool, error) {
	nAggs := spec.nAggs
	gs.ensureAggBufs(vcsbDenseGroupCap, nAggs, spec.aggOps[:nAggs])
	defer gs.clearFull(denseLimit, nAggs, spec.aggOps[:nAggs], false)

	for ai := range nAggs {
		s.in.HashAggCounts[ai] = gs.hashAggCounts[ai][:vcsbDenseGroupCap]
		if spec.aggOps[ai] != exprjit.AggCount {
			s.in.HashAggVals[ai] = gs.hashAggVals[ai][:vcsbDenseGroupCap]
		}
	}
	prog := exprjit.Program{
		Nodes:      nodes,
		NumCols:    nCols,
		FilterNode: filtNode,
		ValueNode:  -1,
		GroupCol:   spec.groupColIdx[0],
		MaxGroups:  vcsbDenseGroupCap,
		Sink:       exprjit.SinkGroupMultiAgg,
		FloatMode:  exprjit.FloatStrict,
		Aggs:       aggSpecs[:nAggs],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return false, nil
	}

	order := gs.order[:0]
	desc := len(p.order) == 1 && p.order[0].dir.descending()
	checkAll := spec.presenceSlot < 0
	var pres []uint64
	if !checkAll {
		pres = gs.hashAggCounts[spec.presenceSlot]
	}
	collect := func(g int) {
		present := false
		if !checkAll {
			present = pres[g] > 0
		} else {
			for ai := range nAggs {
				if gs.hashAggCounts[ai][g] > 0 {
					present = true
					break
				}
			}
		}
		if present {
			order = append(order, int32(g))
		}
	}
	if desc {
		for g := denseLimit - 1; g >= 0; g-- {
			collect(g)
		}
	} else {
		for g := range denseLimit {
			collect(g)
		}
	}
	gs.order = order
	return p.emitVCSBGroupMultiAgg(e, gs, spec, s.types[:nCols], true)
}

func (p *plan) runVCSBHashGroupMultiAgg(
	e *Exec, s *vcsbJITScratch, gs *vcsbGroupMultiAggScratch,
	spec *vcsbGroupMultiAggSpec, nodes []exprjit.Node, nCols, filtNode int,
	aggSpecs []exprjit.AggSpec,
) (bool, error) {
	nAggs := spec.nAggs
	needKey2 := spec.nGroupCols == 2
	hCap := vcsbGroupInitHashCap
	if cap(gs.hashKeys) >= vcsbGroupInitHashCap {
		hCap = cap(gs.hashKeys)
		if hCap&(hCap-1) != 0 {
			hCap = vcsbGroupInitHashCap
		}
	}
	for {
		gs.ensureHashBufs(hCap, nAggs, needKey2, spec.aggOps[:nAggs])
		s.in.HashKeys = gs.hashKeys[:hCap]
		if needKey2 {
			s.in.HashKeys2 = gs.hashKeys2[:hCap]
		} else {
			s.in.HashKeys2 = nil
		}
		s.in.HashCounts = gs.hashCounts[:hCap]
		s.in.HashTouched = gs.hashTouched[:hCap]
		for ai := range nAggs {
			s.in.HashAggCounts[ai] = gs.hashAggCounts[ai][:hCap]
			if spec.aggOps[ai] != exprjit.AggCount {
				s.in.HashAggVals[ai] = gs.hashAggVals[ai][:hCap]
			}
		}
		prog := exprjit.Program{
			Nodes:        nodes,
			NumCols:      nCols,
			FilterNode:   filtNode,
			ValueNode:    -1,
			GroupCol:     spec.groupColIdx[0],
			HasGroupCol2: needKey2,
			Sink:         exprjit.SinkHashGroupMultiAgg,
			FloatMode:    exprjit.FloatStrict,
			Aggs:         aggSpecs[:nAggs],
		}
		if needKey2 {
			prog.GroupCol2 = spec.groupColIdx[1]
		}
		s.res = exprjit.EvalResult{}
		if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
			gs.clearFull(hCap, nAggs, spec.aggOps[:nAggs], true)
			return false, nil
		}
		if !s.res.HashOverflow {
			break
		}
		gs.clearFull(hCap, nAggs, spec.aggOps[:nAggs], true)
		if hCap >= vcsbGroupMaxHashCap {
			return false, nil
		}
		hCap <<= 1
	}

	touchedValid := int(s.res.HashTouchedLen) <= len(gs.hashTouched)
	if touchedValid {
		defer gs.clearTouched(gs.hashTouched[:s.res.HashTouchedLen], nAggs, spec.aggOps[:nAggs])
	} else {
		defer gs.clearFull(hCap, nAggs, spec.aggOps[:nAggs], true)
	}
	order := gs.order[:0]
	if touchedValid {
		for _, sl := range gs.hashTouched[:s.res.HashTouchedLen] {
			order = append(order, int32(sl))
		}
	} else {
		for sl := range hCap {
			if gs.hashCounts[sl] > 0 {
				order = append(order, int32(sl))
			}
		}
	}
	gs.order = order
	return p.emitVCSBGroupMultiAgg(e, gs, spec, s.types[:nCols], false)
}

func (p *plan) tryRunFileColumnarGroupMultiAggJIT(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	if !p.matchColumnarGroupMultiAgg() {
		return false, nil
	}
	if p.hasLimit && p.limit == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
		return true, nil
	}
	s := vcsbJITPool.Get()
	defer vcsbJITPool.Put(s)

	var spec vcsbGroupMultiAggSpec
	var physBuf [exprjit.MaxCols]int
	var cols [exprjit.MaxCols]*vcsbCachedCol
	var aggSpecs [exprjit.MaxAggs]exprjit.AggSpec

	nCols := 0
	if p.where != nil && !collectVCSBWhereSlots(p.where, sc.valToBatch, s.slots[:], &nCols) {
		return false, nil
	}
	if !collectVCSBGroupMultiAggCols(p, sc, projCols, s, &nCols, &spec) {
		return false, nil
	}
	if !resolveVCSBPhysCols(s.slots[:nCols], projCols, physBuf[:nCols]) {
		return false, nil
	}
	batches, peakRows, hit := lookupVCSBCachedColsN(snapshot, physBuf[:nCols], cols[:nCols])
	if !hit {
		return false, nil
	}
	defer releaseVCSBCols(cols[:nCols])
	if !bindVCSBCachedCols(s, cols[:nCols]) {
		return false, nil
	}
	anyAggNulls, ok := validateVCSBGroupMultiAggCols(p, &spec, s.types[:nCols], cols[:nCols])
	if !ok {
		return false, nil
	}
	s.in.RowCount = vcsbColRowCount(cols[0], s.types[0])
	if s.in.RowCount == 0 {
		return false, nil
	}

	b := newVCSBExprBuilder(sc.valToBatch, s.slots[:nCols], s.types[:nCols], nCols, s.nodesBuf[:], &s.in)
	filtNode := -1
	if p.where != nil {
		fn, ok := b.lower(p.where)
		if !ok {
			return false, nil
		}
		filtNode = int(fn)
	}
	if !buildVCSBGroupAggSpecs(p, &b, &spec, s.types[:nCols], aggSpecs[:]) {
		return false, nil
	}

	useDense := false
	denseLimit := 0
	if spec.nGroupCols == 1 {
		if maxKey, ok := scanDenseGroupBound(cols[spec.groupColIdx[0]].vals, vcsbDenseGroupCap); ok {
			if !anyAggNulls || spec.presenceSlot >= 0 {
				useDense, denseLimit = true, maxKey+1
			} else if spec.nAggs < exprjit.MaxAggs {
				spec.presenceSlot = spec.nAggs
				aggSpecs[spec.nAggs] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
				spec.aggOps[spec.nAggs] = exprjit.AggCount
				spec.nAggs++
				useDense, denseLimit = true, maxKey+1
			}
		}
	}

	gs := vcsbGroupMultiAggPool.Get()
	defer vcsbGroupMultiAggPool.Put(gs)

	var handled bool
	var err error
	if useDense {
		handled, err = p.runVCSBDenseGroupMultiAgg(e, s, gs, &spec, b.nodes, nCols, filtNode, aggSpecs[:], denseLimit)
	} else {
		handled, err = p.runVCSBHashGroupMultiAgg(e, s, gs, &spec, b.nodes, nCols, filtNode, aggSpecs[:])
	}
	if !handled || err != nil {
		return handled, err
	}
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(s.in.RowCount), batches, peakRows)
	return true, nil
}
