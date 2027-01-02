package driver

import (
	"context"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
)

type durableDistinctOnPlan struct {
	s               *stmt
	keyPos          int
	keyTyp          columnbatch.ColType
	keyIsTemporal   bool
	keyDesc         bool
	hasScore        bool
	scoreDesc       bool
	scoreNullsFirst bool
	hasNullTieAgg   bool
	nullTieAgg      int
	scoreAgg        int
	presenceAgg     int
	requireSortedPK bool
	cols            []int
	colKinds        []durableColKind
	floatCols       []int
	params          []durableParamBind
	decs            []durableDecimalBind
	temporalBinds   []durableTemporalBind
	uuidBinds       []durableUUIDBind
	nowBinds        []durableNowBind
	maxTruncUnit    int64
	strCols         []int
	strTgts         []durableStrTargetBind
	probeSets       []durableProbeSet
	bitsets         []durableBitsetBind
	bounds          []durableBoundNode
	maxPrec         bool
	usesFloat       bool
	jitAggs         []exprjit.AggSpec
	nodes           []exprjit.Node
	numExprCols     int
	filtNode        int
	grpExprCol      int
	hashProg        durableExprProg
	denseProg       durableExprProg
	denseMaxGrp     int
}

func whereGuaranteesNotNull(ex *sqlast.Expr, colName string) bool {
	if ex == nil {
		return false
	}
	if ex.Kind == sqlast.ExprIsNull && ex.Negated && ex.Subquery == nil {
		if n, ok := directColumn(ex.Path); ok && n == colName {
			return true
		}
		return false
	}
	if ex.Kind == sqlast.ExprAnd {
		for _, kid := range ex.Kids {
			if whereGuaranteesNotNull(kid, colName) {
				return true
			}
		}
	}
	return false
}

func isDistinctOnKeyType(typ columnbatch.ColType, kind typedColumnKind) (isTemporal, ok bool) {
	switch typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool:
		return false, true
	case columnbatch.TypeBytes:
		if isTemporalTypedKind(kind) {
			return true, true
		}
		return false, isPlainBytewiseTextKind(kind)
	default:
		return false, false
	}
}

func resolveDistinctOnOrder(
	t *table, cSchema *query.ColumnarSchema, colKinds []typedColumnKind,
	sel *sqlast.SelectStmt, keyPhys int,
) (keyDesc bool, hasScore bool, scorePhys int, scorePath *sqlast.PathExpr, scoreIsTemporal, scoreDesc, scoreNullsFirst, requireSortedPK, ok bool) {
	nOrd := len(sel.OrderBy)
	if nOrd < 1 || nOrd > 3 {
		return
	}
	ord0Path, ord0Scalar, ok0 := resolveDurableTopKTerm(sel, &sel.OrderBy[0])
	if !ok0 || ord0Scalar != nil || ord0Path == nil {
		return
	}
	ord0Name, okN0 := directColumn(ord0Path)
	if !okN0 || cSchema.IndexOf(ord0Name) != keyPhys {
		return
	}
	keyDesc = sel.OrderBy[0].Desc
	// Key NULLs always bail in execDistinctOn, so NULLS FIRST/LAST on key is safe.
	if nOrd == 1 {
		ok = true
		return
	}
	ord1 := &sel.OrderBy[1]
	ord1Path, ord1Scalar, ok1 := resolveDurableTopKTerm(sel, ord1)
	if !ok1 || ord1Scalar != nil || ord1Path == nil {
		return
	}
	ord1Name, okN1 := directColumn(ord1Path)
	if !okN1 {
		return
	}
	scorePhys = cSchema.IndexOf(ord1Name)
	if scorePhys < 0 || scorePhys >= len(cSchema.Types) {
		return
	}
	scoreTyp := cSchema.Types[scorePhys]
	var scoreKind typedColumnKind
	if scorePhys < len(colKinds) {
		scoreKind = colKinds[scorePhys]
	}
	switch {
	case scoreTyp == columnbatch.TypeInt64 || scoreTyp == columnbatch.TypeDecimal:
	case scoreTyp == columnbatch.TypeBytes && isTemporalTypedKind(scoreKind):
		scoreIsTemporal = true
	default:
		return
	}
	hasScore = true
	scorePath = ord1Path
	scoreDesc = ord1.Desc
	scoreNullsFirst = durableNullsFirst(ord1.Desc, ord1.Nulls)
	if nOrd == 2 {
		ok = true
		return
	}
	ord2 := &sel.OrderBy[2]
	if ord2.Desc || ord2.Nulls != 0 {
		return
	}
	if t.meta == nil || t.meta.PrimaryKey == "" || len(t.meta.PrimaryKeys) != 0 || t.meta.PrimaryKey[0] != '/' {
		return
	}
	ord2Path, ord2Scalar, ok2 := resolveDurableTopKTerm(sel, ord2)
	if !ok2 || ord2Scalar != nil || ord2Path == nil {
		return
	}
	ord2Name, okN2 := directColumn(ord2Path)
	if !okN2 || ord2Name != t.meta.PrimaryKey[1:] {
		return
	}
	pkPhys := cSchema.IndexOf(ord2Name)
	if pkPhys < 0 || pkPhys >= len(cSchema.Types) || cSchema.Types[pkPhys] != columnbatch.TypeInt64 {
		return
	}
	requireSortedPK = true
	ok = true
	return
}

func appendDistinctOnAggs(
	wb *durableWhereBuilder,
	cSchema *query.ColumnarSchema,
	sel *sqlast.SelectStmt,
	hasScore bool,
	scorePhys int,
	scorePath *sqlast.PathExpr,
	scoreIsTemporal, scoreDesc, scoreNullsFirst bool,
) (jitAggs []exprjit.AggSpec, nullTieAgg int, hasNullTieAgg, ok bool) {
	jitAggs = make([]exprjit.AggSpec, 0, 3)
	nullTieAgg = -1
	if !hasScore {
		z, okZ := wb.push(exprjit.ConstI64(0))
		if !okZ {
			return nil, -1, false, false
		}
		jitAggs = append(jitAggs, exprjit.AggSpec{Op: exprjit.AggArgMinI64, ValueNode: z})
		jitAggs = append(jitAggs, exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1})
		return jitAggs, -1, false, true
	}
	var scoreNode int32
	var okS bool
	if scoreIsTemporal {
		scoreNode, okS = wb.temporalColNode(scorePhys)
	} else {
		scoreNode, _, _, _, okS = wb.colNodeWithPhys(scorePath)
	}
	if !okS {
		return nil, -1, false, false
	}
	op := exprjit.AggArgMinI64
	if scoreDesc {
		op = exprjit.AggArgMaxI64
	}
	jitAggs = append(jitAggs, exprjit.AggSpec{Op: op, ValueNode: scoreNode})
	jitAggs = append(jitAggs, exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1})
	if whereGuaranteesNotNull(sel.Where, cSchema.Columns[scorePhys]) {
		return jitAggs, -1, false, true
	}
	if scoreNullsFirst {
		if len(wb.nodes) <= exprjit.MaxOps-4 {
			isN, ok1 := wb.push(exprjit.Unary(exprjit.OpIsNull, scoreNode))
			z, ok2 := wb.push(exprjit.ConstI64(0))
			o, ok3 := wb.push(exprjit.ConstI64(1))
			selN, ok4 := wb.push(exprjit.Ternary(exprjit.OpSelect, isN, z, o))
			if ok1 && ok2 && ok3 && ok4 {
				nullTieAgg = len(jitAggs)
				hasNullTieAgg = true
				jitAggs = append(jitAggs, exprjit.AggSpec{Op: exprjit.AggArgMinI64, ValueNode: selN})
			}
		}
	} else if len(wb.nodes) <= exprjit.MaxOps-1 {
		if z, okZ := wb.push(exprjit.ConstI64(0)); okZ {
			nullTieAgg = len(jitAggs)
			hasNullTieAgg = true
			jitAggs = append(jitAggs, exprjit.AggSpec{Op: exprjit.AggArgMinI64, ValueNode: z})
		}
	}
	return jitAggs, nullTieAgg, hasNullTieAgg, true
}

func (sc *directColumnarScan) planDistinctOn(
	s *stmt, t *table, cSchema *query.ColumnarSchema, colKinds []typedColumnKind,
	sel *sqlast.SelectStmt, headers []string,
) (scanCols, projPos []int, pkIdx, pkPos int, ok bool) {
	keys := sel.DistinctOnExprs()
	if len(keys) != 1 || keys[0] == nil || keys[0].Kind != sqlast.ScalarPath || keys[0].Path == nil {
		return nil, nil, 0, 0, false
	}
	kName, okK := directColumn(keys[0].Path)
	if !okK {
		return nil, nil, 0, 0, false
	}
	keyPhys := cSchema.IndexOf(kName)
	if keyPhys < 0 || keyPhys >= len(cSchema.Types) {
		return nil, nil, 0, 0, false
	}
	var keyKind typedColumnKind
	if keyPhys < len(colKinds) {
		keyKind = colKinds[keyPhys]
	}
	keyTyp := cSchema.Types[keyPhys]
	keyIsTemporal, okT := isDistinctOnKeyType(keyTyp, keyKind)
	if !okT {
		return nil, nil, 0, 0, false
	}
	projPhys, scanCols, hasComputed, okP := collectScanProjCols(cSchema, sel, headers)
	if !okP || hasComputed {
		return nil, nil, 0, 0, false
	}
	keyDesc, hasScore, scorePhys, scorePath, scoreIsTemporal, scoreDesc, scoreNullsFirst, requireSortedPK, okO :=
		resolveDistinctOnOrder(t, cSchema, colKinds, sel, keyPhys)
	if !okO {
		return nil, nil, 0, 0, false
	}
	if !slices.Contains(scanCols, keyPhys) {
		scanCols = append(scanCols, keyPhys)
	}
	if requireSortedPK {
		pkIdx = cSchema.IndexOf(t.meta.PrimaryKey[1:])
		if !slices.Contains(scanCols, pkIdx) {
			scanCols = append(scanCols, pkIdx)
		}
	}
	wb := durableWhereBuilder{s: s, cSchema: cSchema, colKinds: colKinds, scanCols: scanCols, allowInSets: true}
	var grpExprCol int
	if keyIsTemporal {
		slot, okS := wb.bindTypedCol(keyPhys, dColTemporal)
		if !okS {
			return nil, nil, 0, 0, false
		}
		grpExprCol = int(slot)
	} else {
		ni, _, _, okC := wb.groupColNode(keys[0].Path)
		if !okC {
			return nil, nil, 0, 0, false
		}
		grpExprCol = int(wb.nodes[ni].Col)
	}
	filtNode := -1
	if sel.Where != nil {
		fn, okW := wb.lowerWithJSONB(sel.Where)
		if !okW {
			return nil, nil, 0, 0, false
		}
		filtNode = int(fn)
	}
	jitAggs, nullTieAgg, hasNullTieAgg, okA := appendDistinctOnAggs(
		&wb, cSchema, sel, hasScore, scorePhys, scorePath, scoreIsTemporal, scoreDesc, scoreNullsFirst,
	)
	if !okA {
		return nil, nil, 0, 0, false
	}
	var hashProg durableExprProg
	if !hashProg.init(exprjit.Program{
		Nodes: wb.nodes, NumCols: len(wb.exprPhys),
		FilterNode: filtNode, ValueNode: -1,
		GroupCol: grpExprCol, GroupCol2: -1,
		Sink: exprjit.SinkHashGroupMultiAgg, FloatMode: exprjit.FloatStrict,
		Aggs: jitAggs,
	}) {
		return nil, nil, 0, 0, false
	}
	scanCols = wb.scanCols
	slices.Sort(scanCols)
	if requireSortedPK {
		pkPos = slices.Index(scanCols, pkIdx)
	}
	projPos = make([]int, len(projPhys))
	for i, phys := range projPhys {
		projPos[i] = slices.Index(scanCols, phys)
	}
	sc.distinctOn = newDurableDistinctOnPlan(
		s, &wb, scanCols, keyPhys, keyTyp, keyIsTemporal, keyDesc,
		hasScore, scoreDesc, scoreNullsFirst, hasNullTieAgg, nullTieAgg,
		requireSortedPK, jitAggs, filtNode, grpExprCol, hashProg,
	)
	return scanCols, projPos, pkIdx, pkPos, true
}

func newDurableDistinctOnPlan(
	s *stmt, wb *durableWhereBuilder, scanCols []int,
	keyPhys int, keyTyp columnbatch.ColType, keyIsTemporal, keyDesc bool,
	hasScore, scoreDesc, scoreNullsFirst, hasNullTieAgg bool, nullTieAgg int,
	requireSortedPK bool, jitAggs []exprjit.AggSpec, filtNode, grpExprCol int,
	hashProg durableExprProg,
) *durableDistinctOnPlan {
	return &durableDistinctOnPlan{
		s:               s,
		keyPos:          slices.Index(scanCols, keyPhys),
		keyTyp:          keyTyp,
		keyIsTemporal:   keyIsTemporal,
		keyDesc:         keyDesc,
		hasScore:        hasScore,
		scoreDesc:       scoreDesc,
		scoreNullsFirst: scoreNullsFirst,
		hasNullTieAgg:   hasNullTieAgg,
		nullTieAgg:      nullTieAgg,
		scoreAgg:        0,
		presenceAgg:     1,
		requireSortedPK: requireSortedPK,
		cols:            remapIndices(wb.exprPhys, scanCols),
		colKinds:        wb.exprKinds,
		floatCols:       remapIndices(wb.floatPhys, scanCols),
		params:          wb.params,
		decs:            remapDecBinds(wb.decs, scanCols),
		temporalBinds:   wb.temporalBinds,
		uuidBinds:       wb.uuidBinds,
		nowBinds:        wb.nowBinds,
		maxTruncUnit:    wb.maxTruncUnit,
		strCols:         remapIndices(wb.strPhys, scanCols),
		strTgts:         wb.strTgts,
		probeSets:       remapProbeSets(wb.probeSets, scanCols),
		bitsets:         remapBitsets(wb.bitsets, scanCols),
		bounds:          remapBounds(wb.bounds, scanCols),
		maxPrec:         wb.maxI64Prec,
		usesFloat:       wb.usesFloat,
		jitAggs:         jitAggs,
		nodes:           wb.nodes,
		numExprCols:     len(wb.exprPhys),
		filtNode:        filtNode,
		grpExprCol:      grpExprCol,
		hashProg:        hashProg,
	}
}

func (dp *durableDistinctOnPlan) ensureDenseProg(hi int64) bool {
	need := 64
	for need <= int(hi) && need < durableDenseMaxGroups {
		need <<= 1
	}
	if int(hi) >= need || need > durableDenseMaxGroups {
		return false
	}
	if dp.denseProg.active() && dp.denseMaxGrp >= need {
		return true
	}
	var cp durableExprProg
	if !cp.init(exprjit.Program{
		Nodes: dp.nodes, NumCols: dp.numExprCols,
		FilterNode: dp.filtNode, ValueNode: -1,
		GroupCol: dp.grpExprCol, GroupCol2: -1, MaxGroups: need,
		Sink: exprjit.SinkGroupMultiAgg, FloatMode: exprjit.FloatStrict,
		Aggs: dp.jitAggs,
	}) {
		return false
	}
	dp.denseProg, dp.denseMaxGrp = cp, need
	return true
}

func bindDistinctOnAggSlices(in *exprjit.EvalInput, gs *durableGroupScratch, aggs []exprjit.AggSpec, capN int) {
	for ai, a := range aggs {
		in.HashAggCounts[ai] = gs.aggCounts[ai][:capN]
		if a.Op != exprjit.AggCount {
			in.HashAggVals[ai] = gs.aggVals[ai][:capN]
		}
		if isArgRowAgg(a.Op) {
			in.HashAggArgRows[ai] = gs.argRows[ai][:capN]
		}
	}
}

func cmpDistinctOnSlot(a, b uint32, cc *directColumnarCache, dp *durableDistinctOnPlan, gs *durableGroupScratch, useDense bool) int {
	var va, vb int64
	if useDense {
		va, vb = int64(a), int64(b)
	} else {
		va, vb = gs.keys[a], gs.keys[b]
	}
	var cmp int
	if dp.keyTyp == columnbatch.TypeBytes && !dp.keyIsTemporal {
		gc := cc.cols[dp.keyPos]
		cmp = compareStrView16(gc.dictViews[va], gc.dictViews[vb], gc.strArena.Bytes())
	} else if va < vb {
		cmp = -1
	} else if va > vb {
		cmp = 1
	}
	if dp.keyDesc {
		return -cmp
	}
	return cmp
}

func sortDistinctOnOrder(order []uint32, cc *directColumnarCache, dp *durableDistinctOnPlan, gs *durableGroupScratch, useDense bool) {
	n := len(order)
	if n <= 1 {
		return
	}
	if useDense && (dp.keyTyp != columnbatch.TypeBytes || dp.keyIsTemporal) {
		if dp.keyDesc {
			for i, j := 0, n-1; i < j; i, j = i+1, j-1 {
				order[i], order[j] = order[j], order[i]
			}
		}
		return
	}
	siftDown := func(lo, hi int) {
		root := lo
		for {
			child := root*2 + 1
			if child >= hi {
				return
			}
			if child+1 < hi && cmpDistinctOnSlot(order[child], order[child+1], cc, dp, gs, useDense) < 0 {
				child++
			}
			if cmpDistinctOnSlot(order[root], order[child], cc, dp, gs, useDense) >= 0 {
				return
			}
			order[root], order[child] = order[child], order[root]
			root = child
		}
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		order[0], order[end] = order[end], order[0]
		siftDown(0, end)
	}
}

func evalDistinctOnDense(
	cc *directColumnarCache, dp *durableDistinctOnPlan, in *exprjit.EvalInput, gs *durableGroupScratch,
) (capN int, res exprjit.EvalResult, ok bool) {
	capN = dp.denseMaxGrp
	gs.ensureDense(capN, dp.jitAggs)
	gs.dirtyCap, gs.dirtyAggs = capN, len(dp.jitAggs)
	bindDistinctOnAggSlices(in, gs, dp.jitAggs, capN)
	dp.denseProg.applyColRanges(cc, dp.cols)
	if err := dp.denseProg.eval(in, &res); err != nil {
		gs.clearFull(capN, len(dp.jitAggs), false, false)
		return 0, res, false
	}
	gs.order = gs.order[:0]
	pCnt := gs.aggCounts[dp.presenceAgg][:capN]
	for g := range capN {
		if pCnt[g] > 0 {
			gs.order = append(gs.order, uint32(g))
		}
	}
	return capN, res, true
}

func evalDistinctOnHash(
	cc *directColumnarCache, dp *durableDistinctOnPlan, in *exprjit.EvalInput, gs *durableGroupScratch,
) (capN int, res exprjit.EvalResult, ok bool) {
	okH := false
	for capN = durableHashInitCap; capN <= durableHashMaxCap; capN <<= 1 {
		gs.ensureHash(capN, dp.jitAggs, false)
		gs.dirtyCap, gs.dirtyAggs = capN, len(dp.jitAggs)
		in.HashKeys = gs.keys[:capN]
		in.HashCounts = gs.counts[:capN]
		in.HashTouched = gs.touched[:capN]
		bindDistinctOnAggSlices(in, gs, dp.jitAggs, capN)
		res = exprjit.EvalResult{}
		dp.hashProg.applyColRanges(cc, dp.cols)
		if err := dp.hashProg.eval(in, &res); err != nil {
			gs.clearFull(capN, len(dp.jitAggs), true, false)
			return 0, res, false
		}
		if !res.HashOverflow {
			okH = true
			break
		}
		gs.clearFull(capN, len(dp.jitAggs), true, false)
	}
	if !okH {
		return 0, res, false
	}
	gs.order = gs.order[:0]
	if res.HashTouchedLen <= uint64(len(gs.touched)) {
		gs.order = append(gs.order, gs.touched[:res.HashTouchedLen]...)
	} else {
		for slot := range capN {
			if gs.counts[slot] > 0 {
				gs.order = append(gs.order, uint32(slot))
			}
		}
	}
	return capN, res, true
}

func (sc *directColumnarScan) execDistinctOn(
	ctx context.Context, dst []byte, colOIDs []int32, formats []int16, args []any,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	dp := sc.distinctOn
	if len(colOIDs) != len(sc.cache.projPos) {
		return dst, 0, false, nil
	}
	lim := int64(-1)
	if sc.limit != nil {
		var ok bool
		if lim, ok = resolveDurableIntArg(dp.s, sc.limit, args); !ok || lim < 0 {
			return dst, 0, false, nil
		}
	}
	off := int64(0)
	if sc.offset != nil {
		var ok bool
		if off, ok = resolveDurableIntArg(dp.s, sc.offset, args); !ok || off < 0 {
			return dst, 0, false, nil
		}
	}
	if lim == 0 {
		return dst, 0, true, nil
	}
	cc := &sc.cache
	if !cc.ensureCols(sc.table, dp.requireSortedPK) {
		return dst, 0, false, nil
	}
	if cc.rows == 0 {
		return dst, 0, true, nil
	}
	g0 := cc.cols[dp.keyPos]
	if g0.hasNulls {
		return dst, 0, false, nil
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	if !prepareDurableEvalInputTyped(
		cc, dp.cols, dp.colKinds, dp.floatCols, dp.usesFloat, dp.maxPrec,
		dp.params, dp.decs, dp.temporalBinds, dp.uuidBinds, dp.nowBinds, dp.maxTruncUnit, sc.curNowMicros,
		dp.strCols, dp.strTgts, dp.bounds,
		&sc.boundBuf, &sc.strTargetBuf, args, in,
	) || !bindDurableInSets(dp.probeSets, dp.bitsets, cc, args, in) {
		return dst, 0, false, nil
	}

	gs := durableGroupScratchPool.Get()
	defer durableGroupScratchPool.Put(gs)

	useDense := false
	if !dp.keyIsTemporal {
		switch dp.keyTyp {
		case columnbatch.TypeBool:
			useDense = dp.ensureDenseProg(1)
		case columnbatch.TypeBytes:
			nDict := len(g0.dictViews)
			useDense = nDict > 0 && nDict <= durableDenseMaxGroups && dp.ensureDenseProg(int64(nDict-1))
		default:
			useDense = g0.hasMinMax && g0.loI64 >= 0 && g0.hiI64 < durableDenseMaxGroups && dp.ensureDenseProg(g0.hiI64)
		}
	}
	var capN int
	var res exprjit.EvalResult
	var okEval bool
	if useDense {
		capN, res, okEval = evalDistinctOnDense(cc, dp, in, gs)
	} else {
		capN, res, okEval = evalDistinctOnHash(cc, dp, in, gs)
	}
	if !okEval {
		return dst, 0, false, nil
	}
	defer func() {
		if !useDense && res.HashTouchedLen <= uint64(len(gs.touched)) {
			gs.clearTouched(gs.touched[:res.HashTouchedLen], capN, len(dp.jitAggs), false)
		} else {
			gs.clearFull(capN, len(dp.jitAggs), !useDense, false)
		}
	}()

	// Verify NULL score handling before emitting any row.
	if dp.hasScore && !dp.hasNullTieAgg {
		sCnt := gs.aggCounts[dp.scoreAgg]
		pCnt := gs.aggCounts[dp.presenceAgg]
		for _, slot := range gs.order {
			if (!dp.scoreNullsFirst && sCnt[slot] == 0) || (dp.scoreNullsFirst && sCnt[slot] < pCnt[slot]) {
				return dst, 0, false, nil
			}
		}
	}
	sortDistinctOnOrder(gs.order, cc, dp, gs, useDense)
	if off >= int64(len(gs.order)) {
		return dst, 0, true, nil
	}
	order := gs.order[int(off):]
	if lim >= 0 && int64(len(order)) > lim {
		order = order[:int(lim)]
	}
	return emitDistinctOnRowsPGv3(ctx, dst, cc, dp, order, gs, colOIDs, formats, anyFallible, flush)
}

func emitDistinctOnRowsPGv3(
	ctx context.Context, dst []byte, cc *directColumnarCache, dp *durableDistinctOnPlan,
	order []uint32, gs *durableGroupScratch, colOIDs []int32, formats []int16,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	baseLen := len(dst)
	out := dst[:baseLen]
	flushedAny := false
	sCnt := gs.aggCounts[dp.scoreAgg]
	pCnt := gs.aggCounts[dp.presenceAgg]
	scoreRows := gs.argRows[dp.scoreAgg]
	var nullRows []int64
	if dp.hasNullTieAgg {
		nullRows = gs.argRows[dp.nullTieAgg]
	}
	for k, slot := range order {
		if k&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return out[:0], int64(k), true, err
			}
		}
		var winRow int64
		if dp.hasScore && dp.hasNullTieAgg && ((!dp.scoreNullsFirst && sCnt[slot] == 0) || (dp.scoreNullsFirst && sCnt[slot] < pCnt[slot])) {
			winRow = nullRows[slot]
		} else {
			winRow = scoreRows[slot]
		}
		rowStart := len(out)
		var okR bool
		if out, okR = cc.appendRow(out, int(winRow), colOIDs, formats); !okR {
			return rollbackPGDirect(out, baseLen, rowStart, k, flushedAny)
		}
		var stop bool
		var fErr error
		if out, _, _, stop, fErr = maybeFlushPGDirect(out, baseLen, k+1, anyFallible, &flushedAny, flush); stop {
			if fErr != nil {
				return out[:0], int64(k + 1), true, fErr
			}
			return out, 0, false, nil
		}
	}
	return out, int64(len(order)), true, nil
}
