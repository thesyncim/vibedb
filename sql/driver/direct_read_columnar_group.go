package driver

import (
	"slices"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	durableDenseMaxGroups = 4096
	durableHashInitCap    = 1024
	durableHashMaxCap     = 1 << 18
)

type durableGroupOutCol struct {
	isKey     bool
	keyIdx    int
	aggIdx    int
	agg       sqlast.AggKind
	isFloat   bool
	isDecimal bool
	colPos    int // physical col index during build, remapped to cc.cols index after sort
}

type durableGroupOrderTerm struct {
	outCol int
	desc   bool
}

type durableGroupKeySpec struct {
	phys      [2]int
	typs      [2]columnbatch.ColType
	truncUnit [2]int64
	truncWeek [2]bool
	truncExpr [2]*sqlast.ScalarExpr
	exprCols  [2]int
}

type durableGroupByPlan struct {
	s             *stmt
	is2Col        bool
	grpCols       [2]int
	grpTyps       [2]columnbatch.ColType
	grpTruncUnit  [2]int64
	grpTruncWeek  [2]bool
	grpTruncExpr  [2]*sqlast.ScalarExpr
	grpTruncBuf   [2][]int64
	grpTruncGen   [2]uint64
	grpTruncRows  [2]int
	cols          []int
	colKinds      []durableColKind
	floatCols     []int
	params        []durableParamBind
	decs          []durableDecimalBind
	temporalBinds []durableTemporalBind
	uuidBinds     []durableUUIDBind
	nowBinds      []durableNowBind
	maxTruncUnit  int64
	strCols       []int
	strTgts       []durableStrTargetBind
	probeSets     []durableProbeSet
	bitsets       []durableBitsetBind
	arrays        []durableArrayBind
	strProbes     []durableStrProbeSet
	bounds        []durableBoundNode
	maxPrec       bool
	usesFloat     bool
	aggBounds     []int
	aggSpecs      []durableMultiAggCol
	jitAggs       []exprjit.AggSpec
	nodes         []exprjit.Node
	numExprCols   int
	filtNode      int
	grpExprCol0   int
	grpExprCol1   int
	presenceAgg   int
	outCols       []durableGroupOutCol
	orderBy       []durableGroupOrderTerm
	hashProg      durableExprProg
	denseProg     durableExprProg
	denseMaxGrp   int
}

type durableGroupScratch struct {
	keys      []int64
	keys2     []int64
	counts    []uint64
	touched   []uint32
	aggVals   [exprjit.MaxAggs][]int64
	aggCounts [exprjit.MaxAggs][]uint64
	argRows   [exprjit.MaxAggs][]int64
	order     []uint32
	dirtyCap  int
	dirtyAggs int
}

func isArgRowAgg(op exprjit.AggOp) bool {
	return op == exprjit.AggArgMaxI64 || op == exprjit.AggArgMinI64
}

func (s *durableGroupScratch) ensureHash(capN int, aggs []exprjit.AggSpec, is2Col bool) {
	if len(s.keys) < capN {
		s.keys = make([]int64, capN)
	}
	if is2Col && len(s.keys2) < capN {
		s.keys2 = make([]int64, capN)
	}
	if len(s.counts) < capN {
		s.counts = make([]uint64, capN)
	}
	if len(s.touched) < capN {
		s.touched = make([]uint32, capN)
	}
	for ai, a := range aggs {
		if len(s.aggCounts[ai]) < capN {
			s.aggCounts[ai] = make([]uint64, capN)
		}
		if a.Op != exprjit.AggCount && len(s.aggVals[ai]) < capN {
			s.aggVals[ai] = make([]int64, capN)
		}
		if isArgRowAgg(a.Op) && len(s.argRows[ai]) < capN {
			s.argRows[ai] = make([]int64, capN)
		}
	}
}

func (s *durableGroupScratch) ensureDense(capN int, aggs []exprjit.AggSpec) {
	for ai, a := range aggs {
		if len(s.aggCounts[ai]) < capN {
			s.aggCounts[ai] = make([]uint64, capN)
		}
		if a.Op != exprjit.AggCount && len(s.aggVals[ai]) < capN {
			s.aggVals[ai] = make([]int64, capN)
		}
		if isArgRowAgg(a.Op) && len(s.argRows[ai]) < capN {
			s.argRows[ai] = make([]int64, capN)
		}
	}
}

func (s *durableGroupScratch) clearTouched(touched []uint32, capN, nAggs int, is2Col bool) {
	if is2Col {
		keys, keys2, counts := s.keys, s.keys2, s.counts
		for _, slot := range touched {
			keys[slot] = 0
			keys2[slot] = 0
			counts[slot] = 0
		}
	} else {
		keys, counts := s.keys, s.counts
		for _, slot := range touched {
			keys[slot] = 0
			counts[slot] = 0
		}
	}
	for ai := range nAggs {
		cnt := s.aggCounts[ai]
		if len(cnt) < capN {
			continue
		}
		val := s.aggVals[ai]
		arg := s.argRows[ai]
		hasVal := len(val) >= capN
		hasArg := len(arg) >= capN
		switch {
		case hasVal && hasArg:
			for _, slot := range touched {
				cnt[slot] = 0
				val[slot] = 0
				arg[slot] = 0
			}
		case hasVal:
			for _, slot := range touched {
				cnt[slot] = 0
				val[slot] = 0
			}
		case hasArg:
			for _, slot := range touched {
				cnt[slot] = 0
				arg[slot] = 0
			}
		default:
			for _, slot := range touched {
				cnt[slot] = 0
			}
		}
	}
	s.dirtyCap = 0
	s.dirtyAggs = 0
}

func (s *durableGroupScratch) clearFull(capN, nAggs int, isHash, is2Col bool) {
	if isHash {
		clear(s.keys[:min(capN, len(s.keys))])
		if is2Col {
			clear(s.keys2[:min(capN, len(s.keys2))])
		}
		clear(s.counts[:min(capN, len(s.counts))])
	}
	for ai := range nAggs {
		if len(s.aggCounts[ai]) > 0 {
			clear(s.aggCounts[ai][:min(capN, len(s.aggCounts[ai]))])
		}
		if len(s.aggVals[ai]) > 0 {
			clear(s.aggVals[ai][:min(capN, len(s.aggVals[ai]))])
		}
		if len(s.argRows[ai]) > 0 {
			clear(s.argRows[ai][:min(capN, len(s.argRows[ai]))])
		}
	}
	s.dirtyCap = 0
	s.dirtyAggs = 0
}

var durableGroupScratchPool = memlife.NewPool(
	func() *durableGroupScratch { return &durableGroupScratch{} },
	func(s *durableGroupScratch) bool {
		if s.dirtyCap > 0 {
			s.clearFull(s.dirtyCap, s.dirtyAggs, true, len(s.keys2) > 0)
		}
		s.order = s.order[:0]
		return true
	},
)

func matchGroupDateTrunc(se *sqlast.ScalarExpr, cSchema *query.ColumnarSchema, colKinds []typedColumnKind) (phys int, unit int64, isWeek bool, ok bool) {
	if se == nil || se.Kind != sqlast.ScalarFunc || se.Value.Kind != sqlast.OperandString ||
		!strings.EqualFold(se.Value.Text, "date_trunc") || len(se.Whens) != 2 {
		return -1, 0, false, false
	}
	uArg, cArg := se.Whens[0].Result, se.Whens[1].Result
	if uArg == nil || uArg.Kind != sqlast.ScalarLiteral || uArg.Value.Kind != sqlast.OperandString {
		return -1, 0, false, false
	}
	if cArg == nil || cArg.Kind != sqlast.ScalarPath || cArg.Path == nil {
		return -1, 0, false, false
	}
	unit, isWeek, ok = groupDateTruncUnit(uArg.Value.Text)
	if !ok {
		return -1, 0, false, false
	}
	name, okC := directColumn(cArg.Path)
	if !okC {
		return -1, 0, false, false
	}
	phys = cSchema.IndexOf(name)
	if phys < 0 || phys >= len(cSchema.Types) || cSchema.Types[phys] != columnbatch.TypeBytes {
		return -1, 0, false, false
	}
	if phys >= len(colKinds) || (colKinds[phys] != typedTimestamp && colKinds[phys] != typedTimestampTZ) {
		return -1, 0, false, false
	}
	return phys, unit, isWeek, true
}

func (b *durableWhereBuilder) allocTruncGroupSlot(phys int) (int, bool) {
	if len(b.exprPhys) >= exprjit.MaxCols {
		return -1, false
	}
	slot := len(b.exprPhys)
	for len(b.exprKinds) < slot {
		b.exprKinds = append(b.exprKinds, dColDefault)
	}
	b.exprPhys = append(b.exprPhys, phys)
	b.exprKinds = append(b.exprKinds, dColTemporalTrunc)
	if !slices.Contains(b.scanCols, phys) {
		b.scanCols = append(b.scanCols, phys)
	}
	return slot, true
}

func collectGroupKeys(
	wb *durableWhereBuilder, sel *sqlast.SelectStmt, grpScalars []*sqlast.ScalarExpr,
	cSchema *query.ColumnarSchema, colKinds []typedColumnKind,
) (durableGroupKeySpec, bool) {
	var gk durableGroupKeySpec
	g := 0
	for _, path := range sel.GroupBy {
		name, ok := directColumn(path)
		if !ok {
			return gk, false
		}
		phys := cSchema.IndexOf(name)
		if phys < 0 || phys >= len(cSchema.Types) {
			return gk, false
		}
		typ := cSchema.Types[phys]
		switch typ {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool:
		case columnbatch.TypeBytes:
			if phys < len(colKinds) && !isPlainBytewiseTextKind(colKinds[phys]) {
				return gk, false
			}
		default:
			return gk, false
		}
		ni, _, _, okC := wb.groupColNode(path)
		if !okC {
			return gk, false
		}
		gk.phys[g] = phys
		gk.typs[g] = typ
		gk.exprCols[g] = int(wb.nodes[ni].Col)
		g++
	}
	for _, se := range grpScalars {
		phys, unit, isWeek, okT := matchGroupDateTrunc(se, cSchema, colKinds)
		if !okT {
			return gk, false
		}
		slot, okS := wb.allocTruncGroupSlot(phys)
		if !okS {
			return gk, false
		}
		gk.phys[g] = phys
		gk.typs[g] = columnbatch.TypeBytes
		gk.truncUnit[g] = unit
		gk.truncWeek[g] = isWeek
		gk.truncExpr[g] = se
		gk.exprCols[g] = slot
		g++
	}
	return gk, true
}

func (sc *directColumnarScan) planGroupBy(s *stmt, cSchema *query.ColumnarSchema, colKinds []typedColumnKind, sel *sqlast.SelectStmt, headers []string) ([]int, bool) {
	grpScalars := sel.GroupByScalarExprs()
	nGrp := len(sel.GroupBy) + len(grpScalars)
	if nGrp < 1 || nGrp > 2 || len(sel.Columns) == 0 || len(sel.Columns) != len(headers) {
		return nil, false
	}
	wb := durableWhereBuilder{s: s, cSchema: cSchema, colKinds: colKinds, allowInSets: true, ext: durableWhereExtForSelect(s, cSchema, sel)}
	gk, ok := collectGroupKeys(&wb, sel, grpScalars, cSchema, colKinds)
	if !ok {
		return nil, false
	}
	filtNode := -1
	if sel.Where != nil {
		fn, okW := wb.lowerWithJSONB(sel.Where)
		if !okW || !wb.extValid() {
			return nil, false
		}
		filtNode = int(fn)
	}
	outCols, aggSpecs, jitAggs, aggBounds, ok := buildDurableGroupCols(&wb, sel, gk.phys[:nGrp], gk.typs[:nGrp], gk.truncExpr[:nGrp])
	if !ok {
		return nil, false
	}
	presenceAgg := -1
	for i, sp := range aggSpecs {
		if sp.agg == sqlast.AggCount && sp.isStar {
			presenceAgg = i
			break
		}
	}
	if presenceAgg < 0 && len(jitAggs) < exprjit.MaxAggs {
		presenceAgg = len(jitAggs)
		jitAggs = append(jitAggs, exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1})
	}
	if len(jitAggs) == 0 {
		return nil, false
	}
	orderBy, ok := resolveDurableGroupOrderBy(sel, cSchema, gk.phys[:nGrp], gk.truncExpr[:nGrp])
	if !ok {
		return nil, false
	}
	grpCol2 := -1
	if nGrp == 2 {
		grpCol2 = gk.exprCols[1]
	}
	if len(wb.nodes) == 0 {
		if _, okN := wb.push(exprjit.ColRef(uint8(gk.exprCols[0]))); !okN {
			return nil, false
		}
	}
	var hashProg durableExprProg
	if !hashProg.init(exprjit.Program{
		Nodes: wb.nodes, NumCols: len(wb.exprPhys),
		FilterNode: filtNode, ValueNode: -1,
		GroupCol: gk.exprCols[0], GroupCol2: grpCol2, HasGroupCol2: nGrp == 2,
		Sink: exprjit.SinkHashGroupMultiAgg, FloatMode: exprjit.FloatStrict,
		Aggs: jitAggs,
	}) {
		return nil, false
	}
	scanCols := wb.scanCols
	slices.Sort(scanCols)
	grpPos := [2]int{slices.Index(scanCols, gk.phys[0]), -1}
	if nGrp == 2 {
		grpPos[1] = slices.Index(scanCols, gk.phys[1])
	}
	for i := range outCols {
		if outCols[i].isDecimal {
			outCols[i].colPos = slices.Index(scanCols, outCols[i].colPos)
		}
	}
	for i := range aggSpecs {
		if aggSpecs[i].isDecimal {
			aggSpecs[i].colPos = slices.Index(scanCols, aggSpecs[i].colPos)
		}
	}
	sc.groupBy = &durableGroupByPlan{
		s:             s,
		is2Col:        nGrp == 2,
		grpCols:       grpPos,
		grpTyps:       gk.typs,
		grpTruncUnit:  gk.truncUnit,
		grpTruncWeek:  gk.truncWeek,
		grpTruncExpr:  gk.truncExpr,
		cols:          remapWhereArrayCols(wb.exprPhys, scanCols),
		colKinds:      wb.exprKinds,
		floatCols:     remapIndices(wb.floatPhys, scanCols),
		params:        wb.params,
		decs:          remapDecBinds(wb.decs, scanCols),
		temporalBinds: wb.temporalBinds,
		uuidBinds:     wb.uuidBinds,
		nowBinds:      wb.nowBinds,
		maxTruncUnit:  wb.maxTruncUnit,
		strCols:       remapIndices(wb.strPhys, scanCols),
		strTgts:       wb.strTgts,
		probeSets:     remapProbeSets(wb.probeSets, scanCols),
		bitsets:       remapBitsets(wb.bitsets, scanCols),
		arrays:        wb.extArrays(),
		strProbes:     wb.extStrProbes(),
		bounds:        remapBounds(wb.bounds, scanCols),
		maxPrec:       wb.maxI64Prec,
		usesFloat:     wb.usesFloat,
		aggBounds:     aggBounds,
		aggSpecs:      aggSpecs,
		jitAggs:       jitAggs,
		nodes:         wb.nodes,
		numExprCols:   len(wb.exprPhys),
		filtNode:      filtNode,
		grpExprCol0:   gk.exprCols[0],
		grpExprCol1:   grpCol2,
		presenceAgg:   presenceAgg,
		outCols:       outCols,
		orderBy:       orderBy,
		hashProg:      hashProg,
	}
	return scanCols, true
}

func buildDurableGroupCols(
	wb *durableWhereBuilder, sel *sqlast.SelectStmt, grpPhys []int, grpTyps []columnbatch.ColType, grpTruncExpr []*sqlast.ScalarExpr,
) (outCols []durableGroupOutCol, aggSpecs []durableMultiAggCol, jitAggs []exprjit.AggSpec, aggBounds []int, ok bool) {
	outCols = make([]durableGroupOutCol, len(sel.Columns))
	for i := range sel.Columns {
		c := &sel.Columns[i]
		if c.AggDistinct || c.AggFilter != nil || c.Window != nil {
			return nil, nil, nil, nil, false
		}
		agg, path, scalar, isAgg := colAggSpec(c)
		if !isAgg {
			if c.Scalar != nil {
				kIdx := -1
				for k, te := range grpTruncExpr {
					if te != nil && sqlast.SameScalarExpr(c.Scalar, te) {
						kIdx = k
						break
					}
				}
				if kIdx < 0 {
					return nil, nil, nil, nil, false
				}
				outCols[i] = durableGroupOutCol{isKey: true, keyIdx: kIdx, colPos: grpPhys[kIdx]}
				continue
			}
			if c.Path == nil {
				return nil, nil, nil, nil, false
			}
			name, okC := directColumn(c.Path)
			if !okC {
				return nil, nil, nil, nil, false
			}
			phys := wb.cSchema.IndexOf(name)
			kIdx := -1
			for k := range grpPhys {
				if grpTruncExpr[k] == nil && grpPhys[k] == phys {
					kIdx = k
					break
				}
			}
			if kIdx < 0 {
				return nil, nil, nil, nil, false
			}
			isDec := grpTyps[kIdx] == columnbatch.TypeDecimal
			outCols[i] = durableGroupOutCol{isKey: true, keyIdx: kIdx, isDecimal: isDec, colPos: phys}
			continue
		}
		if len(jitAggs) >= exprjit.MaxAggs {
			return nil, nil, nil, nil, false
		}
		ai := len(jitAggs)
		if agg == sqlast.AggCount && path == nil && scalar == nil {
			jitAggs = append(jitAggs, exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1})
			aggSpecs = append(aggSpecs, durableMultiAggCol{agg: agg, isStar: true})
			aggBounds = append(aggBounds, -1)
			outCols[i] = durableGroupOutCol{aggIdx: ai, agg: agg}
			continue
		}
		var ev durableExprVal
		var okE bool
		var isDec bool
		var colPhys int
		if scalar != nil {
			ev, okE = wb.lowerScalar(scalar, false)
		} else {
			var typ columnbatch.ColType
			ev.node, ev.bound, colPhys, typ, okE = wb.colNodeWithPhys(path)
			if okE {
				switch typ {
				case columnbatch.TypeFloat64:
					ev.isFloat = true
				case columnbatch.TypeDecimal:
					if agg == sqlast.AggAvg {
						return nil, nil, nil, nil, false
					}
					isDec = true
				case columnbatch.TypeInt64:
				case columnbatch.TypeBool:
					if agg != sqlast.AggCount {
						return nil, nil, nil, nil, false
					}
				default:
					return nil, nil, nil, nil, false
				}
			}
		}
		if !okE {
			return nil, nil, nil, nil, false
		}
		op, okOp := aggOpForKind(agg, ev.isFloat)
		if !okOp {
			return nil, nil, nil, nil, false
		}
		jitAggs = append(jitAggs, exprjit.AggSpec{Op: op, ValueNode: ev.node})
		aggSpecs = append(aggSpecs, durableMultiAggCol{agg: agg, isFloat: ev.isFloat, isDecimal: isDec, colPos: colPhys})
		aggBounds = append(aggBounds, ev.bound)
		outCols[i] = durableGroupOutCol{aggIdx: ai, agg: agg, isFloat: ev.isFloat, isDecimal: isDec, colPos: colPhys}
	}
	return outCols, aggSpecs, jitAggs, aggBounds, true
}

func resolveDurableGroupOrderBy(sel *sqlast.SelectStmt, cSchema *query.ColumnarSchema, grpPhys []int, grpTruncExpr []*sqlast.ScalarExpr) ([]durableGroupOrderTerm, bool) {
	if len(sel.OrderBy) == 0 {
		return nil, true
	}
	terms := make([]durableGroupOrderTerm, len(sel.OrderBy))
	for i := range sel.OrderBy {
		ord := &sel.OrderBy[i]
		if ord.Nulls != 0 {
			return nil, false
		}
		if ord.Output > 0 {
			if ord.Output > len(sel.Columns) {
				return nil, false
			}
			terms[i] = durableGroupOrderTerm{outCol: ord.Output - 1, desc: ord.Desc}
			continue
		}
		if ord.Scalar != nil {
			found := -1
			for ci := range sel.Columns {
				rc := &sel.Columns[ci]
				if rc.Agg == sqlast.AggNone && rc.Scalar != nil && sqlast.SameScalarExpr(ord.Scalar, rc.Scalar) {
					found = ci
					break
				}
			}
			if found < 0 {
				return nil, false
			}
			terms[i] = durableGroupOrderTerm{outCol: found, desc: ord.Desc}
			continue
		}
		name, ok := directColumn(ord.Path)
		if !ok {
			return nil, false
		}
		found := -1
		if ord.Path != nil && len(ord.Path.Segments) == 1 && !ord.Path.Segments[0].IsIndex {
			for ci := range sel.Columns {
				if rc := &sel.Columns[ci]; rc.Alias != "" && rc.Alias == ord.Path.Segments[0].Key {
					found = ci
					break
				}
			}
		}
		if found < 0 {
			phys := cSchema.IndexOf(name)
			hasPlain := false
			for k := range grpPhys {
				if grpTruncExpr[k] == nil && grpPhys[k] == phys {
					hasPlain = true
					break
				}
			}
			if !hasPlain {
				return nil, false
			}
			for ci := range sel.Columns {
				rc := &sel.Columns[ci]
				if rc.Agg == sqlast.AggNone && rc.Scalar == nil && rc.Path != nil {
					if cn, okC := directColumn(rc.Path); okC && cSchema.IndexOf(cn) == phys {
						found = ci
						break
					}
				}
			}
		}
		if found < 0 {
			return nil, false
		}
		terms[i] = durableGroupOrderTerm{outCol: found, desc: ord.Desc}
	}
	return terms, true
}
