package driver

import (
	"slices"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
)

const (
	durableTopKMaxKeep    = 1024
	durableTopKMaxTieKeys = 15
)

type durableTopKKeySpec struct {
	pos        int
	typ        columnbatch.ColType
	kind       typedColumnKind
	isUUIDLo   bool
	isJSONBStr bool
	jsonbKey   string
	desc       bool
	nullsFirst bool
}

type durableTopKOrderSpec struct {
	ordPhys         int
	ordTyp          columnbatch.ColType
	ordKind         typedColumnKind
	isScalarOrder   bool
	isTemporalOrder bool
	isUUIDOrder     bool
	isJSONBStrOrder bool
	isJSONBNumOrder bool
	jsonbKey        string
}

type durableTopKPlan struct {
	s               *stmt
	orderPos        int
	ordExprCol      int
	ordKind         typedColumnKind
	isTemporalOrder bool
	isUUIDOrder     bool
	isJSONBStrOrder bool
	isJSONBNumOrder bool
	jsonbKey        string
	desc            bool
	nullsFirst      bool
	isFloat         bool
	isScalarOrder   bool
	ordHasNullOp    bool
	hasFilter       bool
	prog            exprjit.Program
	colRanges       [exprjit.MaxCols]exprjit.ColRange
	cols            []int
	colKinds        []durableColKind
	floatCols       []int
	params          []durableParamBind
	decs            []durableDecimalBind
	temporalBinds   []durableTemporalBind
	uuidBinds       []durableUUIDBind
	maxTruncUnit    int64
	strCols         []int
	strTgts         []durableStrTargetBind
	probeSets       []durableProbeSet
	bitsets         []durableBitsetBind
	arrays          []durableArrayBind
	strProbes       []durableStrProbeSet
	bounds          []durableBoundNode
	maxPrec         bool
	usesFloat       bool
	tieKeys         []durableTopKKeySpec
	tieCC           *directColumnarCache
	curOrdI64       []int64
	curOrdF64       []float64
	curOrdNulls     []uint64
	curOrdHasNulls  bool
	curOrdViews     []exprjit.StringView16
	curOrdArena     []byte
	tieBreakFn      func(rowA, rowB int32) int
	tkExec          *exprjit.DynamicTopKExecutor
	tkCap           int
	idxBuf          []int32
	outI64          []int64
	outF64          []float64
	winNull         []bool
	rowBuf          []uint32
	evalVals        [exprjit.MaxOps]int64
	evalNulls       [exprjit.MaxOps]bool
}

func durableNullsFirst(desc bool, nulls sqlast.WindowNullOrder) bool {
	switch nulls {
	case sqlast.WindowNullsFirst:
		return true
	case sqlast.WindowNullsLast:
		return false
	default:
		// PostgreSQL default: ASC -> NULLS LAST, DESC -> NULLS FIRST.
		return desc
	}
}

func resolveDurableTopKTerm(sel *sqlast.SelectStmt, ord *sqlast.OrderTerm) (path *sqlast.PathExpr, scalar *sqlast.ScalarExpr, ok bool) {
	if ord.Output > 0 {
		if ord.Output > len(sel.Columns) {
			return nil, nil, false
		}
		rc := &sel.Columns[ord.Output-1]
		if rc.Agg != sqlast.AggNone || rc.Window != nil {
			return nil, nil, false
		}
		return rc.Path, rc.Scalar, rc.Path != nil || rc.Scalar != nil
	}
	return ord.Path, ord.Scalar, ord.Path != nil || ord.Scalar != nil
}

func isDurableTopKPrimaryType(typ columnbatch.ColType) bool {
	return typ == columnbatch.TypeInt64 || typ == columnbatch.TypeFloat64 ||
		typ == columnbatch.TypeDecimal || typ == columnbatch.TypeBool
}

func isDurableTopKTieType(typ columnbatch.ColType) bool {
	return isDurableTopKPrimaryType(typ) || typ == columnbatch.TypeBytes
}

func resolveDurableTopKJSONBOrder(cSchema *query.ColumnarSchema, ordPath *sqlast.PathExpr, ordScalar *sqlast.ScalarExpr) (phys int, key string, isNum, ok bool) {
	extract := func(p *sqlast.PathExpr) (int, string, bool) {
		if p == nil || p.JSONStep || len(p.Segments) != 2 || p.Segments[0].IsIndex || p.Segments[1].IsIndex {
			return -1, "", false
		}
		idx := cSchema.IndexOf(p.Segments[0].Key)
		if idx < 0 || idx >= len(cSchema.Types) || cSchema.Types[idx] != columnbatch.TypeDynamic {
			return -1, "", false
		}
		return idx, p.Segments[1].Key, true
	}
	if ordScalar != nil {
		matchExtract := func(se *sqlast.ScalarExpr) (int, string, bool) {
			if se != nil && se.Kind == sqlast.ScalarCast && se.Cast == sqlast.ScalarCastText && se.CastHint == sqlast.ScalarCastHintNone {
				se = se.Left
			}
			if se == nil {
				return -1, "", false
			}
			if se.Kind == sqlast.ScalarPath {
				return extract(se.Path)
			}
			if se.Kind == sqlast.ScalarFunc && se.Value.Kind == sqlast.OperandString &&
				strings.EqualFold(se.Value.Text, "jsonb_extract_path_text") && len(se.Whens) == 2 {
				colArg, keyArg := se.Whens[0].Result, se.Whens[1].Result
				if colArg != nil && colArg.Kind == sqlast.ScalarPath && colArg.Path != nil && !colArg.Path.JSONStep &&
					len(colArg.Path.Segments) == 1 && !colArg.Path.Segments[0].IsIndex &&
					keyArg != nil && keyArg.Kind == sqlast.ScalarLiteral && keyArg.Value.Kind == sqlast.OperandString {
					idx := cSchema.IndexOf(colArg.Path.Segments[0].Key)
					if idx >= 0 && idx < len(cSchema.Types) && cSchema.Types[idx] == columnbatch.TypeDynamic {
						return idx, keyArg.Value.Text, true
					}
				}
			}
			return -1, "", false
		}
		if isJSONBNumericCast(ordScalar) {
			if phys, key, ok = matchExtract(ordScalar.Left); ok {
				return phys, key, true, true
			}
		}
		if phys, key, ok = matchExtract(ordScalar); ok {
			return phys, key, false, true
		}
		return -1, "", false, false
	}
	phys, key, ok = extract(ordPath)
	return phys, key, false, ok
}

func resolveDurableTopKOrder0(
	cSchema *query.ColumnarSchema, colKinds []typedColumnKind, ordPath *sqlast.PathExpr, ordScalar *sqlast.ScalarExpr,
) (durableTopKOrderSpec, bool) {
	colKindAt := func(phys int) typedColumnKind {
		if phys >= 0 && phys < len(colKinds) {
			return colKinds[phys]
		}
		return typedNone
	}
	if jPhys, jKey, jNum, isJSONB := resolveDurableTopKJSONBOrder(cSchema, ordPath, ordScalar); isJSONB {
		return durableTopKOrderSpec{
			ordPhys:         jPhys,
			ordTyp:          columnbatch.TypeDynamic,
			isJSONBStrOrder: !jNum,
			isJSONBNumOrder: jNum,
			jsonbKey:        jKey,
		}, true
	}
	if ordScalar != nil {
		return durableTopKOrderSpec{ordPhys: -1, isScalarOrder: true}, true
	}
	ordName, ok := directColumn(ordPath)
	if !ok {
		return durableTopKOrderSpec{}, false
	}
	ordPhys := cSchema.IndexOf(ordName)
	if ordPhys < 0 || ordPhys >= len(cSchema.Types) {
		return durableTopKOrderSpec{}, false
	}
	ordTyp := cSchema.Types[ordPhys]
	ordKind := colKindAt(ordPhys)
	spec := durableTopKOrderSpec{ordPhys: ordPhys, ordTyp: ordTyp, ordKind: ordKind}
	switch {
	case ordTyp == columnbatch.TypeBytes && isTemporalTypedKind(ordKind):
		spec.isTemporalOrder = true
	case ordTyp == columnbatch.TypeBytes && ordKind == typedUUID:
		spec.isUUIDOrder = true
	case !isDurableTopKPrimaryType(ordTyp):
		return durableTopKOrderSpec{}, false
	}
	return spec, true
}

func bindDurableTopKOrderCol(tp *durableTopKPlan, cc *directColumnarCache) bool {
	tp.curOrdI64, tp.curOrdF64, tp.curOrdNulls, tp.curOrdHasNulls = nil, nil, nil, false
	tp.curOrdViews, tp.curOrdArena = nil, nil
	if tp.isScalarOrder {
		return true
	}
	ordCol := cc.cols[tp.orderPos]
	switch {
	case tp.isTemporalOrder:
		if !ordCol.ensureTemporal(cc.colKind(tp.orderPos), cc.rows) {
			return false
		}
		tp.curOrdI64, tp.curOrdNulls, tp.curOrdHasNulls = ordCol.tsMicros, ordCol.nulls, ordCol.hasNulls
	case tp.isUUIDOrder:
		if !ordCol.ensureUUID(cc.rows) {
			return false
		}
		tp.curOrdI64, tp.curOrdNulls, tp.curOrdHasNulls = ordCol.uuidHi, ordCol.nulls, ordCol.hasNulls
	case tp.isJSONBStrOrder:
		j, okJ := ordCol.ensureJSONB(cc.rows)
		if !okJ {
			return false
		}
		kd := j.getKeyData(tp.jsonbKey)
		pfx, views, arena, nulls, okP := j.ensureStrPrefixBE(kd)
		if !okP {
			return false
		}
		tp.curOrdI64, tp.curOrdNulls, tp.curOrdHasNulls = pfx, nulls, true
		tp.curOrdViews, tp.curOrdArena = views, arena
	case tp.isJSONBNumOrder:
		j, okJ := ordCol.ensureJSONB(cc.rows)
		if !okJ {
			return false
		}
		kd := j.getKeyData(tp.jsonbKey)
		_, f64s, nulls, _, okN := j.ensureNumericCast(kd)
		if !okN {
			return false
		}
		tp.curOrdF64, tp.curOrdNulls, tp.curOrdHasNulls = f64s, nulls, true
	case tp.isFloat:
		if ordCol.hasNaN {
			return false
		}
		tp.curOrdF64, tp.curOrdNulls, tp.curOrdHasNulls = ordCol.floats, ordCol.nulls, ordCol.hasNulls
	case ordCol.typ == columnbatch.TypeBool:
		if !ordCol.ensureBoolInts(cc.rows) {
			return false
		}
		tp.curOrdI64, tp.curOrdNulls, tp.curOrdHasNulls = ordCol.boolInts, ordCol.nulls, ordCol.hasNulls
	default:
		tp.curOrdI64, tp.curOrdNulls, tp.curOrdHasNulls = ordCol.ints, ordCol.nulls, ordCol.hasNulls
	}
	return true
}

func collectTopKTieKeys(
	cSchema *query.ColumnarSchema, colKinds []typedColumnKind, sel *sqlast.SelectStmt,
	ord0 *sqlast.OrderTerm, ordSpec *durableTopKOrderSpec, nullsFirst0 bool, scanCols []int,
) ([]durableTopKKeySpec, []int, bool) {
	colKindAt := func(phys int) typedColumnKind {
		if phys >= 0 && phys < len(colKinds) {
			return colKinds[phys]
		}
		return typedNone
	}
	var tieKeys []durableTopKKeySpec
	if ordSpec.isUUIDOrder {
		tieKeys = append(tieKeys, durableTopKKeySpec{
			pos: ordSpec.ordPhys, typ: columnbatch.TypeBytes, kind: typedUUID,
			isUUIDLo: true, desc: ord0.Desc, nullsFirst: nullsFirst0,
		})
	} else if ordSpec.isJSONBStrOrder {
		tieKeys = append(tieKeys, durableTopKKeySpec{
			pos: ordSpec.ordPhys, typ: columnbatch.TypeDynamic,
			isJSONBStr: true, jsonbKey: ordSpec.jsonbKey, desc: ord0.Desc, nullsFirst: nullsFirst0,
		})
	}
	for i := 1; i < len(sel.OrderBy); i++ {
		ti := &sel.OrderBy[i]
		tPath, tScalar, okT := resolveDurableTopKTerm(sel, ti)
		if !okT || tScalar != nil || tPath == nil {
			return nil, nil, false
		}
		tName, okN := directColumn(tPath)
		if !okN {
			return nil, nil, false
		}
		tPhys := cSchema.IndexOf(tName)
		if tPhys < 0 || tPhys >= len(cSchema.Types) || !isDurableTopKTieType(cSchema.Types[tPhys]) {
			return nil, nil, false
		}
		if cSchema.Types[tPhys] == columnbatch.TypeBytes {
			tk := colKindAt(tPhys)
			if !isPlainBytewiseTextKind(tk) && !isTemporalTypedKind(tk) && tk != typedUUID {
				return nil, nil, false
			}
		}
		if !slices.Contains(scanCols, tPhys) {
			scanCols = append(scanCols, tPhys)
		}
		tieKeys = append(tieKeys, durableTopKKeySpec{
			pos: tPhys, typ: cSchema.Types[tPhys], kind: colKindAt(tPhys),
			desc: ti.Desc, nullsFirst: durableNullsFirst(ti.Desc, ti.Nulls),
		})
	}
	return tieKeys, scanCols, true
}

type topKWhereState struct {
	filtNode         int
	usesFloat        bool
	nWhereFloats     int
	exprPhys         []int
	floatPhys        []int
	strPhys          []int
	bounds           []durableBoundNode
	useDynamicFilter bool
}

func (sc *directColumnarScan) planTopKWhere(
	wb *durableWhereBuilder, sel *sqlast.SelectStmt, ordSpec *durableTopKOrderSpec,
) (topKWhereState, bool) {
	st := topKWhereState{filtNode: -1, useDynamicFilter: true}
	if sel.Where == nil {
		return st, true
	}
	root, okW := wb.lowerWithJSONB(sel.Where)
	if !okW || !wb.extValid() || len(wb.nowBinds) > 0 {
		return st, false
	}
	st.filtNode = int(root)
	st.exprPhys, st.floatPhys, st.strPhys = wb.exprPhys, wb.floatPhys, wb.strPhys
	st.usesFloat, st.nWhereFloats = wb.usesFloat, len(wb.floatPhys)
	if wb.hasArith || wb.maxI64Prec {
		st.bounds = wb.bounds
	}
	// Keep native SinkFilterIndices + topKSelect*Sel for StrView16 filters
	// (and programs near MaxOps/MaxParams) on bare-column primary keys.
	// Measured on vibeexpr v0.8.0 (orders9b 40k, Apple M4 Max, -count=3):
	// DynamicTopKExecutor is still 1.19x-2.23x slower across all 4 shapes
	// (EqPaid 89.4 vs 74.9 us, IsNotNull 105.6 vs 64.0 us,
	// NotEq3VL 544.4 vs 244.1 us, IsNull 114.0 vs 59.7 us).
	if len(st.strPhys) > 0 || len(wb.nodes) > exprjit.MaxOps-3 || wb.nParam >= exprjit.MaxParams {
		if ordSpec.isScalarOrder {
			return st, false
		}
		st.useDynamicFilter = false
		var wp durableExprProg
		if !wp.init(exprjit.Program{
			Nodes: wb.nodes, NumCols: len(wb.exprPhys),
			FilterNode: st.filtNode, ValueNode: -1, GroupCol: -1,
			Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict,
		}) {
			return st, false
		}
		sc.bindWhereFromBuilder(wp, wb)
		if !slices.Contains(wb.scanCols, ordSpec.ordPhys) {
			wb.scanCols = append(wb.scanCols, ordSpec.ordPhys)
		}
	}
	return st, true
}

func buildTopKProg(
	wb *durableWhereBuilder, ordPath *sqlast.PathExpr, ordScalar *sqlast.ScalarExpr,
	ordSpec *durableTopKOrderSpec, filtNode int,
) (prog exprjit.Program, ordExprCol int, isFloat bool, ok bool) {
	ordExprCol = -1
	isFloat = ordSpec.ordTyp == columnbatch.TypeFloat64 || ordSpec.isJSONBNumOrder
	var ordNode int32
	var okO bool
	switch {
	case ordSpec.isScalarOrder:
		ev, okS := wb.lowerScalar(ordScalar, false)
		if !okS || len(wb.strPhys) > 0 || len(wb.decs) > 0 || !topKExprRowSupported(wb.nodes, int(ev.node)) {
			return prog, -1, false, false
		}
		ordNode, isFloat, okO = ev.node, ev.isFloat, true
	case ordSpec.isTemporalOrder:
		ordNode, okO = wb.temporalColNode(ordSpec.ordPhys)
	case ordSpec.isUUIDOrder:
		if sHi, okS := wb.bindTypedCol(ordSpec.ordPhys, dColUUIDHi); okS {
			ordNode, okO = wb.push(exprjit.ColRef(sHi))
		}
	case ordSpec.isJSONBStrOrder:
		ordNode, okO = wb.jsonbNode(ordSpec.ordPhys, jsonbModeStrPrefixBE, ordSpec.jsonbKey)
	case ordSpec.isJSONBNumOrder:
		ordNode, okO = wb.jsonbNode(ordSpec.ordPhys, jsonbModeF64, ordSpec.jsonbKey)
	default:
		ordNode, _, _, okO = wb.colNodeWithBound(ordPath)
	}
	if !okO {
		return prog, -1, false, false
	}
	if !ordSpec.isScalarOrder {
		ordExprCol = int(wb.nodes[ordNode].Col)
	}
	sink := exprjit.SinkTopKI64
	if isFloat {
		sink = exprjit.SinkTopKF64
	}
	prog = exprjit.Program{
		Nodes: wb.nodes, NumCols: len(wb.exprPhys),
		FilterNode: filtNode, ValueNode: int(ordNode), GroupCol: -1,
		Sink: sink, FloatMode: exprjit.FloatStrict,
	}
	if _, err := exprjit.VerifyIR(&prog); err != nil {
		return prog, -1, false, false
	}
	return prog, ordExprCol, isFloat, true
}

func initTopKPlan(
	s *stmt, wb *durableWhereBuilder, scanCols []int, ordSpec *durableTopKOrderSpec,
	ord0 *sqlast.OrderTerm, nullsFirst0 bool, ordExprCol int, isFloat bool,
	ws *topKWhereState, prog exprjit.Program, tieKeys []durableTopKKeySpec,
) *durableTopKPlan {
	ordPos := -1
	if ordSpec.ordPhys >= 0 {
		ordPos = slices.Index(scanCols, ordSpec.ordPhys)
	}
	tp := &durableTopKPlan{
		s:               s,
		orderPos:        ordPos,
		ordExprCol:      ordExprCol,
		ordKind:         ordSpec.ordKind,
		isTemporalOrder: ordSpec.isTemporalOrder,
		isUUIDOrder:     ordSpec.isUUIDOrder,
		isJSONBStrOrder: ordSpec.isJSONBStrOrder,
		isJSONBNumOrder: ordSpec.isJSONBNumOrder,
		jsonbKey:        ordSpec.jsonbKey,
		desc:            ord0.Desc,
		nullsFirst:      nullsFirst0,
		isFloat:         isFloat,
		isScalarOrder:   ordSpec.isScalarOrder,
		ordHasNullOp:    ordSpec.isScalarOrder && topKExprNodeHasNullOp(wb.nodes),
		hasFilter:       ws.filtNode >= 0 && ws.useDynamicFilter,
		prog:            prog,
		cols:            remapWhereArrayCols(wb.exprPhys, scanCols),
		colKinds:        wb.exprKinds,
		usesFloat:       ws.usesFloat || (ordSpec.isScalarOrder && wb.usesFloat),
		tieKeys:         tieKeys,
	}
	if len(tieKeys) > 0 {
		tp.tieBreakFn = tp.compareTie
	}
	if tp.hasFilter || tp.isScalarOrder {
		if tp.isScalarOrder {
			tp.floatCols = remapIndices(wb.floatPhys, scanCols)
		} else if ws.nWhereFloats <= len(wb.floatPhys) {
			tp.floatCols = remapIndices(wb.floatPhys[:ws.nWhereFloats], scanCols)
		}
		tp.bounds = remapBounds(wb.bounds, scanCols)
		tp.params = wb.params
		tp.decs = remapDecBinds(wb.decs, scanCols)
		tp.temporalBinds = wb.temporalBinds
		tp.uuidBinds = wb.uuidBinds
		tp.maxTruncUnit = wb.maxTruncUnit
		tp.strCols = remapIndices(wb.strPhys, scanCols)
		tp.strTgts = wb.strTgts
		tp.probeSets = remapProbeSets(wb.probeSets, scanCols)
		tp.bitsets = remapBitsets(wb.bitsets, scanCols)
		tp.arrays = wb.extArrays()
		tp.strProbes = wb.extStrProbes()
		tp.maxPrec = wb.maxI64Prec
	}
	return tp
}

func (sc *directColumnarScan) planTopK(s *stmt, cSchema *query.ColumnarSchema, sel *sqlast.SelectStmt, headers []string) bool {
	if len(sel.OrderBy) == 0 || len(sel.OrderBy) > 1+durableTopKMaxTieKeys || sel.Limit == nil || sel.FetchWithTies() {
		return false
	}
	var colKinds []typedColumnKind
	if len(sel.From) > 0 && s != nil && s.conn != nil && s.conn.db != nil {
		if t := s.conn.db.tables.get(sel.From[0].Name); t != nil {
			colKinds = columnarTypedKinds(t.meta, cSchema)
		}
	}
	ord0 := &sel.OrderBy[0]
	ordPath, ordScalar, okTerm := resolveDurableTopKTerm(sel, ord0)
	if !okTerm {
		return false
	}
	ordSpec, okSpec := resolveDurableTopKOrder0(cSchema, colKinds, ordPath, ordScalar)
	if !okSpec {
		return false
	}
	projPhys, scanCols, hasComputed, ok := collectScanProjCols(cSchema, sel, headers)
	if !ok {
		return false
	}
	if ordSpec.ordPhys >= 0 && !slices.Contains(scanCols, ordSpec.ordPhys) {
		scanCols = append(scanCols, ordSpec.ordPhys)
	}
	nullsFirst0 := durableNullsFirst(ord0.Desc, ord0.Nulls)
	tieKeys, scanCols, ok := collectTopKTieKeys(cSchema, colKinds, sel, ord0, &ordSpec, nullsFirst0, scanCols)
	if !ok {
		return false
	}
	wb := durableWhereBuilder{s: s, cSchema: cSchema, colKinds: colKinds, scanCols: scanCols, ext: durableWhereExtForSelect(s, cSchema, sel)}
	ws, ok := sc.planTopKWhere(&wb, sel, &ordSpec)
	if !ok {
		return false
	}
	var prog exprjit.Program
	ordExprCol := -1
	isFloat := ordSpec.ordTyp == columnbatch.TypeFloat64 || ordSpec.isJSONBNumOrder
	if !sc.whereProg.active() {
		var okP bool
		prog, ordExprCol, isFloat, okP = buildTopKProg(&wb, ordPath, ordScalar, &ordSpec, ws.filtNode)
		if !okP {
			return false
		}
	}
	scanCols = wb.scanCols
	if hasComputed {
		if scanCols, ok = sc.planProjections(s, cSchema, sel, scanCols); !ok {
			sc.whereProg.clear()
			return false
		}
	}
	slices.Sort(scanCols)
	if sc.whereProg.active() {
		sc.remapWhereCols(ws.exprPhys, ws.floatPhys[:ws.nWhereFloats], ws.strPhys, ws.bounds, scanCols)
	}
	for i := range tieKeys {
		tieKeys[i].pos = slices.Index(scanCols, tieKeys[i].pos)
	}
	sc.initProjCache(s, cSchema, colKinds, scanCols, projPhys)
	sc.topK = initTopKPlan(s, &wb, scanCols, &ordSpec, ord0, nullsFirst0, ordExprCol, isFloat, &ws, prog, tieKeys)
	return true
}

func collectScanProjCols(cSchema *query.ColumnarSchema, sel *sqlast.SelectStmt, headers []string) (projPhys, scanCols []int, hasComputed, ok bool) {
	for _, c := range sel.Columns {
		if c.Window != nil || c.Agg != sqlast.AggNone {
			return nil, nil, false, false
		}
		if c.Scalar != nil {
			hasComputed = true
			projPhys = append(projPhys, -1)
			continue
		}
		if c.Path == nil {
			return nil, nil, false, false
		}
		if len(c.Path.Segments) == 0 {
			if len(sel.Columns) != 1 || len(headers) != len(cSchema.Columns) {
				return nil, nil, false, false
			}
			for i, name := range cSchema.Columns {
				if headers[i] != name || i >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[i]) {
					return nil, nil, false, false
				}
				projPhys, scanCols = append(projPhys, i), append(scanCols, i)
			}
			break
		}
		name, okC := directColumn(c.Path)
		idx := cSchema.IndexOf(name)
		if !okC || idx < 0 || idx >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[idx]) {
			return nil, nil, false, false
		}
		projPhys = append(projPhys, idx)
		if !slices.Contains(scanCols, idx) {
			scanCols = append(scanCols, idx)
		}
	}
	if len(projPhys) == 0 || len(projPhys) > dirtyJSONMaxProjCols || len(projPhys) != len(headers) {
		return nil, nil, false, false
	}
	return projPhys, scanCols, hasComputed, true
}
