package driver

import (
	"context"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibekit/pgv3enc"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	durableTopKMaxKeep    = 1024
	durableTopKMaxTieKeys = 15
	durableDenseMaxGroups = 4096
	durableHashInitCap    = 1024
	durableHashMaxCap     = 1 << 18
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
	for _, slot := range touched {
		s.keys[slot] = 0
		if is2Col {
			s.keys2[slot] = 0
		}
		s.counts[slot] = 0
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
		for _, slot := range touched {
			cnt[slot] = 0
			if hasVal {
				val[slot] = 0
			}
			if hasArg {
				arg[slot] = 0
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

func topKExprNodeHasNullOp(nodes []exprjit.Node) bool {
	for i := range nodes {
		switch nodes[i].Op {
		case exprjit.OpNullIf, exprjit.OpSelect, exprjit.OpF64Select, exprjit.OpCoalesce, exprjit.OpF64Coalesce:
			return true
		}
	}
	return false
}

func topKExprRowSupported(nodes []exprjit.Node, valIdx int) bool {
	if valIdx < 0 || valIdx >= len(nodes) || len(nodes) > exprjit.MaxOps {
		return false
	}
	for i := range nodes {
		switch nodes[i].Op {
		case exprjit.OpColRef, exprjit.OpF64ColRef, exprjit.OpConstI64, exprjit.OpF64Const,
			exprjit.OpParamI64, exprjit.OpParamF64, exprjit.OpI64ToF64,
			exprjit.OpAdd, exprjit.OpSub, exprjit.OpMul, exprjit.OpDivConst, exprjit.OpNeg,
			exprjit.OpF64Add, exprjit.OpF64Sub, exprjit.OpF64Mul, exprjit.OpF64Div, exprjit.OpF64Neg,
			exprjit.OpMin2, exprjit.OpMax2, exprjit.OpF64Min2, exprjit.OpF64Max2,
			exprjit.OpCoalesce, exprjit.OpF64Coalesce, exprjit.OpNullIf,
			exprjit.OpSelect, exprjit.OpF64Select,
			exprjit.OpEq, exprjit.OpNe, exprjit.OpLt, exprjit.OpLe, exprjit.OpGt, exprjit.OpGe,
			exprjit.OpF64Eq, exprjit.OpF64Ne, exprjit.OpF64Lt, exprjit.OpF64Le, exprjit.OpF64Gt, exprjit.OpF64Ge,
			exprjit.OpAnd, exprjit.OpOr, exprjit.OpNot,
			exprjit.OpIsNull, exprjit.OpIsNotNull, exprjit.OpF64IsNull, exprjit.OpF64IsNotNull,
			exprjit.OpIsDistinctFrom, exprjit.OpInBitset64, exprjit.OpBetween:
		default:
			return false
		}
	}
	return true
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
	colKindAt := func(phys int) typedColumnKind {
		if phys >= 0 && phys < len(colKinds) {
			return colKinds[phys]
		}
		return typedNone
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
			return false
		}
		tName, okN := directColumn(tPath)
		if !okN {
			return false
		}
		tPhys := cSchema.IndexOf(tName)
		if tPhys < 0 || tPhys >= len(cSchema.Types) || !isDurableTopKTieType(cSchema.Types[tPhys]) {
			return false
		}
		if cSchema.Types[tPhys] == columnbatch.TypeBytes {
			tk := colKindAt(tPhys)
			if !isPlainBytewiseTextKind(tk) && !isTemporalTypedKind(tk) && tk != typedUUID {
				return false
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
	wb := durableWhereBuilder{s: s, cSchema: cSchema, colKinds: colKinds, scanCols: scanCols, ext: durableWhereExtForSelect(s, cSchema, sel)}
	filtNode := -1
	whereUsesFloat := false
	nWhereFloats := 0
	var whereExprPhys, whereFloatPhys, whereStrPhys []int
	var whereBounds []durableBoundNode
	useDynamicFilter := true
	if sel.Where != nil {
		root, okW := wb.lowerWithJSONB(sel.Where)
		if !okW || !wb.extValid() || len(wb.nowBinds) > 0 {
			return false
		}
		filtNode = int(root)
		whereExprPhys, whereFloatPhys, whereStrPhys = wb.exprPhys, wb.floatPhys, wb.strPhys
		whereUsesFloat, nWhereFloats = wb.usesFloat, len(wb.floatPhys)
		if wb.hasArith || wb.maxI64Prec {
			whereBounds = wb.bounds
		}
		// Keep native SinkFilterIndices + topKSelect*Sel for StrView16 filters
		// (and programs near MaxOps/MaxParams) on bare-column primary keys.
		// Measured on vibeexpr v0.8.0 (orders9b 40k, Apple M4 Max, -count=3):
		// DynamicTopKExecutor is still 1.19x-2.23x slower across all 4 shapes
		// (EqPaid 89.4 vs 74.9 us, IsNotNull 105.6 vs 64.0 us,
		// NotEq3VL 544.4 vs 244.1 us, IsNull 114.0 vs 59.7 us).
		if len(whereStrPhys) > 0 || len(wb.nodes) > exprjit.MaxOps-3 || wb.nParam >= exprjit.MaxParams {
			if ordSpec.isScalarOrder {
				return false
			}
			useDynamicFilter = false
			var wp durableExprProg
			if !wp.init(exprjit.Program{
				Nodes: wb.nodes, NumCols: len(wb.exprPhys),
				FilterNode: filtNode, ValueNode: -1, GroupCol: -1,
				Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict,
			}) {
				return false
			}
			sc.whereProg, sc.whereParams, sc.usesFloatWhere = wp, wb.params, whereUsesFloat
			sc.whereColKinds = wb.exprKinds
			sc.whereDecs = wb.decs
			sc.whereTemporalBinds = wb.temporalBinds
			sc.whereUUIDBinds = wb.uuidBinds
			sc.whereMaxTruncUnit = wb.maxTruncUnit
			sc.whereStrTgts = wb.strTgts
			sc.whereProbeSets = wb.probeSets
			sc.whereBitsets = wb.bitsets
			sc.whereArrays = wb.extArrays()
			sc.whereStrProbes = wb.extStrProbes()
			sc.whereMaxPrec = wb.maxI64Prec
			if !slices.Contains(wb.scanCols, ordSpec.ordPhys) {
				wb.scanCols = append(wb.scanCols, ordSpec.ordPhys)
			}
		}
	}
	var prog exprjit.Program
	ordExprCol := -1
	isFloat := ordSpec.ordTyp == columnbatch.TypeFloat64 || ordSpec.isJSONBNumOrder
	if !sc.whereProg.active() {
		var ordNode int32
		var okO bool
		switch {
		case ordSpec.isScalarOrder:
			ev, okS := wb.lowerScalar(ordScalar, false)
			if !okS || len(wb.strPhys) > 0 || len(wb.decs) > 0 || !topKExprRowSupported(wb.nodes, int(ev.node)) {
				return false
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
			return false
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
		if len(sc.whereArrays) > 0 {
			sc.whereCols = remapWhereArrayCols(whereExprPhys, scanCols)
		} else {
			sc.whereCols = remapIndices(whereExprPhys, scanCols)
		}
		sc.whereFloatCols = remapIndices(whereFloatPhys[:nWhereFloats], scanCols)
		sc.whereStrCols = remapIndices(whereStrPhys, scanCols)
		if len(sc.whereDecs) > 0 {
			sc.whereDecs = remapDecBinds(sc.whereDecs, scanCols)
		}
		if len(sc.whereProbeSets) > 0 {
			sc.whereProbeSets = remapProbeSets(sc.whereProbeSets, scanCols)
		}
		if len(sc.whereBitsets) > 0 {
			sc.whereBitsets = remapBitsets(sc.whereBitsets, scanCols)
		}
		if len(whereBounds) > 0 {
			sc.whereBounds = remapBounds(whereBounds, scanCols)
		}
	}
	for i := range tieKeys {
		tieKeys[i].pos = slices.Index(scanCols, tieKeys[i].pos)
	}
	projPos := make([]int, len(projPhys))
	for i, phys := range projPhys {
		if phys >= 0 {
			projPos[i] = slices.Index(scanCols, phys)
		}
	}
	sc.cache.initPlan(s.conn.db, sc.tableID, cSchema, scanCols, projPos, 0, 0, false)
	sc.cache.setColKinds(colKinds)
	if len(sc.projs) > 0 {
		sc.projOverride = make([]*directColumnarCol, len(projPhys))
		for j := range sc.projs {
			pp := &sc.projs[j]
			pp.cols = remapIndices(pp.cols, scanCols)
			pp.floatCols = remapIndices(pp.floatCols, scanCols)
			pp.bounds = remapBounds(pp.bounds, scanCols)
			sc.projOverride[pp.outColIdx] = &pp.out
		}
		sc.cache.projOverride = sc.projOverride
	}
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
		hasFilter:       filtNode >= 0 && useDynamicFilter,
		prog:            prog,
		cols:            remapWhereArrayCols(wb.exprPhys, scanCols),
		colKinds:        wb.exprKinds,
		usesFloat:       whereUsesFloat || (ordSpec.isScalarOrder && wb.usesFloat),
		tieKeys:         tieKeys,
	}
	if len(tieKeys) > 0 {
		tp.tieBreakFn = tp.compareTie
	}
	if tp.hasFilter || tp.isScalarOrder {
		if tp.isScalarOrder {
			tp.floatCols = remapIndices(wb.floatPhys, scanCols)
			tp.bounds = remapBounds(wb.bounds, scanCols)
		} else {
			if nWhereFloats <= len(wb.floatPhys) {
				tp.floatCols = remapIndices(wb.floatPhys[:nWhereFloats], scanCols)
			}
			tp.bounds = remapBounds(wb.bounds, scanCols)
		}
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
	sc.topK = tp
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

func (tp *durableTopKPlan) ensureExec(k int) (*exprjit.DynamicTopKExecutor, error) {
	if tp.tkExec != nil && tp.tkCap == k {
		return tp.tkExec, nil
	}
	tk, err := exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
		K:          k,
		MinMode:    !tp.desc,
		NullsFirst: tp.nullsFirst,
		TieBreak:   tp.tieBreakFn,
		Cache:      query.SharedExprJIT().Cache(),
	})
	if err != nil {
		return nil, err
	}
	tp.tkExec, tp.tkCap = tk, k
	return tk, nil
}

func cmpTopKF64PG(a, b float64) int {
	aNaN, bNaN := math.IsNaN(a), math.IsNaN(b)
	if aNaN || bNaN {
		if aNaN && bNaN {
			return 0
		}
		if aNaN {
			return 1
		}
		return -1
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func (tp *durableTopKPlan) compareTie(rowA, rowB int32) int {
	cc := tp.tieCC
	ra, rb := int(rowA), int(rowB)
	for i := range tp.tieKeys {
		tk := &tp.tieKeys[i]
		col := cc.cols[tk.pos]
		var aNull, bNull bool
		if tk.isJSONBStr {
			if tp.curOrdHasNulls {
				aNull = (tp.curOrdNulls[ra>>6] & (uint64(1) << uint(ra&63))) != 0
				bNull = (tp.curOrdNulls[rb>>6] & (uint64(1) << uint(rb&63))) != 0
			}
		} else if col.hasNulls {
			aNull = (col.nulls[ra>>6] & (uint64(1) << uint(ra&63))) != 0
			bNull = (col.nulls[rb>>6] & (uint64(1) << uint(rb&63))) != 0
		}
		if aNull || bNull {
			if aNull && bNull {
				continue
			}
			if aNull == tk.nullsFirst {
				return -1
			}
			return 1
		}
		var c int
		switch tk.typ {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			va, vb := col.ints[ra], col.ints[rb]
			if va < vb {
				c = -1
			} else if va > vb {
				c = 1
			}
		case columnbatch.TypeFloat64:
			c = cmpTopKF64PG(col.floats[ra], col.floats[rb])
		case columnbatch.TypeBool:
			ba := (col.bools[ra>>6] >> uint(ra&63)) & 1
			bb := (col.bools[rb>>6] >> uint(rb&63)) & 1
			if ba < bb {
				c = -1
			} else if ba > bb {
				c = 1
			}
		case columnbatch.TypeBytes:
			switch {
			case tk.isUUIDLo:
				va, vb := col.uuidLo[ra], col.uuidLo[rb]
				if va < vb {
					c = -1
				} else if va > vb {
					c = 1
				}
			case isTemporalTypedKind(tk.kind):
				va, vb := col.tsMicros[ra], col.tsMicros[rb]
				if va < vb {
					c = -1
				} else if va > vb {
					c = 1
				}
			case tk.kind == typedUUID:
				ha, hb := col.uuidHi[ra], col.uuidHi[rb]
				if ha < hb {
					c = -1
				} else if ha > hb {
					c = 1
				} else if la, lb := col.uuidLo[ra], col.uuidLo[rb]; la < lb {
					c = -1
				} else if la > lb {
					c = 1
				}
			default:
				c = compareStrView16(col.strViews[ra], col.strViews[rb], col.strArena.Bytes())
			}
		case columnbatch.TypeDynamic:
			if tk.isJSONBStr {
				c = compareStrView16(tp.curOrdViews[ra], tp.curOrdViews[rb], tp.curOrdArena)
			}
		}
		if c != 0 {
			if tk.desc {
				return -c
			}
			return c
		}
	}
	return 0
}

func topKWinnerBetterI64(ai int32, as int64, aNull bool, bi int32, bs int64, bNull bool, desc, nullsFirst bool, tieBreak func(int32, int32) int) bool {
	if aNull || bNull {
		if aNull != bNull {
			return aNull == nullsFirst
		}
	} else if as != bs {
		if desc {
			return as > bs
		}
		return as < bs
	}
	if tieBreak != nil {
		if c := tieBreak(ai, bi); c != 0 {
			return c < 0
		}
	}
	return ai < bi
}

func topKWinnerBetterF64(ai int32, as float64, aNull bool, bi int32, bs float64, bNull bool, desc, nullsFirst bool, tieBreak func(int32, int32) int) bool {
	if aNull || bNull {
		if aNull != bNull {
			return aNull == nullsFirst
		}
	} else if as != bs {
		if desc {
			return as > bs
		}
		return as < bs
	}
	if tieBreak != nil {
		if c := tieBreak(ai, bi); c != 0 {
			return c < 0
		}
	}
	return ai < bi
}

func sortTopKI64Full(idxs []int32, scores []int64, nulls []bool, desc, nullsFirst bool, tieBreak func(int32, int32) int) {
	for i := 1; i < len(idxs); i++ {
		iv, sv, nv, j := idxs[i], scores[i], nulls[i], i-1
		for j >= 0 && topKWinnerBetterI64(iv, sv, nv, idxs[j], scores[j], nulls[j], desc, nullsFirst, tieBreak) {
			idxs[j+1], scores[j+1], nulls[j+1] = idxs[j], scores[j], nulls[j]
			j--
		}
		idxs[j+1], scores[j+1], nulls[j+1] = iv, sv, nv
	}
}

func sortTopKF64Full(idxs []int32, scores []float64, nulls []bool, desc, nullsFirst bool, tieBreak func(int32, int32) int) {
	for i := 1; i < len(idxs); i++ {
		iv, sv, nv, j := idxs[i], scores[i], nulls[i], i-1
		for j >= 0 && topKWinnerBetterF64(iv, sv, nv, idxs[j], scores[j], nulls[j], desc, nullsFirst, tieBreak) {
			idxs[j+1], scores[j+1], nulls[j+1] = idxs[j], scores[j], nulls[j]
			j--
		}
		idxs[j+1], scores[j+1], nulls[j+1] = iv, sv, nv
	}
}

func evalTopKExprRow(nodes []exprjit.Node, valIdx, r int, in *exprjit.EvalInput, vals *[exprjit.MaxOps]int64, nulls *[exprjit.MaxOps]bool) (int64, bool) {
	w, bit := r>>6, uint64(1)<<uint(r&63)
	for i := range nodes {
		n := &nodes[i]
		switch n.Op {
		case exprjit.OpColRef:
			cNull := in.ColNulls[n.Col]
			if len(cNull) > w && (cNull[w]&bit) != 0 {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = in.Cols[n.Col][r], false
			}
		case exprjit.OpF64ColRef:
			cNull := in.ColNulls[n.Col]
			if len(cNull) > w && (cNull[w]&bit) != 0 {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = int64(math.Float64bits(in.F64Cols[n.Col][r])), false
			}
		case exprjit.OpConstI64, exprjit.OpF64Const:
			vals[i], nulls[i] = n.Imm, false
		case exprjit.OpParamI64:
			vals[i], nulls[i] = in.ParamsI64[n.Imm], false
		case exprjit.OpParamF64:
			vals[i], nulls[i] = int64(math.Float64bits(in.ParamsF64[n.Imm])), false
		case exprjit.OpI64ToF64:
			if nulls[n.A] {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = int64(math.Float64bits(float64(vals[n.A]))), false
			}
		case exprjit.OpNeg:
			vals[i], nulls[i] = -vals[n.A], nulls[n.A]
		case exprjit.OpF64Neg:
			if nulls[n.A] {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = int64(math.Float64bits(-math.Float64frombits(uint64(vals[n.A])))), false
			}
		case exprjit.OpNot:
			if nulls[n.A] {
				vals[i], nulls[i] = 0, true
			} else if vals[n.A] == 0 {
				vals[i], nulls[i] = 1, false
			} else {
				vals[i], nulls[i] = 0, false
			}
		case exprjit.OpIsNull:
			nulls[i] = false
			if nulls[n.A] {
				vals[i] = 1
			} else {
				vals[i] = 0
			}
		case exprjit.OpIsNotNull:
			nulls[i] = false
			if !nulls[n.A] {
				vals[i] = 1
			} else {
				vals[i] = 0
			}
		case exprjit.OpF64IsNull:
			nulls[i] = false
			if nulls[n.A] {
				vals[i] = 1
			} else {
				vals[i] = 0
			}
		case exprjit.OpF64IsNotNull:
			nulls[i] = false
			if !nulls[n.A] {
				vals[i] = 1
			} else {
				vals[i] = 0
			}
		case exprjit.OpCoalesce, exprjit.OpF64Coalesce:
			if !nulls[n.A] {
				vals[i], nulls[i] = vals[n.A], false
			} else {
				vals[i], nulls[i] = vals[n.B], nulls[n.B]
			}
		case exprjit.OpNullIf:
			if nulls[n.A] || (!nulls[n.B] && vals[n.A] == vals[n.B]) {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = vals[n.A], false
			}
		case exprjit.OpSelect, exprjit.OpF64Select:
			if !nulls[n.A] && vals[n.A] != 0 {
				vals[i], nulls[i] = vals[n.B], nulls[n.B]
			} else {
				vals[i], nulls[i] = vals[n.C], nulls[n.C]
			}
		case exprjit.OpIsDistinctFrom:
			nulls[i] = false
			if nulls[n.A] != nulls[n.B] || (!nulls[n.A] && vals[n.A] != vals[n.B]) {
				vals[i] = 1
			} else {
				vals[i] = 0
			}
		case exprjit.OpDivConst:
			if nulls[n.A] || n.Imm == 0 {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = vals[n.A]/n.Imm, false
			}
		case exprjit.OpInBitset64:
			if nulls[n.A] {
				vals[i], nulls[i] = 0, true
			} else {
				off := uint64(vals[n.A]) - uint64(n.Imm)
				if off < 64 && (n.Mask&(uint64(1)<<off)) != 0 {
					vals[i], nulls[i] = 1, false
				} else {
					vals[i], nulls[i] = 0, false
				}
			}
		case exprjit.OpBetween:
			if nulls[n.A] || nulls[n.B] || nulls[n.C] {
				vals[i], nulls[i] = 0, true
			} else if vals[n.A] >= vals[n.B] && vals[n.A] <= vals[n.C] {
				vals[i], nulls[i] = 1, false
			} else {
				vals[i], nulls[i] = 0, false
			}
		case exprjit.OpAnd:
			if (!nulls[n.A] && vals[n.A] == 0) || (!nulls[n.B] && vals[n.B] == 0) {
				vals[i], nulls[i] = 0, false
			} else if nulls[n.A] || nulls[n.B] {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = 1, false
			}
		case exprjit.OpOr:
			if (!nulls[n.A] && vals[n.A] != 0) || (!nulls[n.B] && vals[n.B] != 0) {
				vals[i], nulls[i] = 1, false
			} else if nulls[n.A] || nulls[n.B] {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = 0, false
			}
		default:
			evalTopKBinOp(n.Op, vals[n.A], nulls[n.A], vals[n.B], nulls[n.B], &vals[i], &nulls[i])
		}
	}
	return vals[valIdx], nulls[valIdx]
}

func evalTopKBinOp(op exprjit.Op, a int64, aNull bool, b int64, bNull bool, outV *int64, outN *bool) {
	if aNull || bNull {
		*outV, *outN = 0, true
		return
	}
	*outN = false
	switch op {
	case exprjit.OpAdd:
		*outV = a + b
	case exprjit.OpSub:
		*outV = a - b
	case exprjit.OpMul:
		*outV = a * b
	case exprjit.OpMin2:
		*outV = min(a, b)
	case exprjit.OpMax2:
		*outV = max(a, b)
	case exprjit.OpEq:
		*outV = b2i(a == b)
	case exprjit.OpNe:
		*outV = b2i(a != b)
	case exprjit.OpLt:
		*outV = b2i(a < b)
	case exprjit.OpLe:
		*outV = b2i(a <= b)
	case exprjit.OpGt:
		*outV = b2i(a > b)
	case exprjit.OpGe:
		*outV = b2i(a >= b)
	default:
		fa, fb := math.Float64frombits(uint64(a)), math.Float64frombits(uint64(b))
		switch op {
		case exprjit.OpF64Add:
			*outV = int64(math.Float64bits(fa + fb))
		case exprjit.OpF64Sub:
			*outV = int64(math.Float64bits(fa - fb))
		case exprjit.OpF64Mul:
			*outV = int64(math.Float64bits(fa * fb))
		case exprjit.OpF64Div:
			*outV = int64(math.Float64bits(fa / fb))
		case exprjit.OpF64Min2:
			*outV = int64(math.Float64bits(min(fa, fb)))
		case exprjit.OpF64Max2:
			*outV = int64(math.Float64bits(max(fa, fb)))
		case exprjit.OpF64Eq:
			*outV = b2i(fa == fb)
		case exprjit.OpF64Ne:
			*outV = b2i(fa != fb)
		case exprjit.OpF64Lt:
			*outV = b2i(fa < fb)
		case exprjit.OpF64Le:
			*outV = b2i(fa <= fb)
		case exprjit.OpF64Gt:
			*outV = b2i(fa > fb)
		case exprjit.OpF64Ge:
			*outV = b2i(fa >= fb)
		}
	}
}

func b2i(v bool) int64 {
	if v {
		return 1
	}
	return 0
}

func sortTopKI64InPlace(idxs []int32, scores []int64, desc bool) {
	for i := 1; i < len(idxs); i++ {
		iv, sv, j := idxs[i], scores[i], i-1
		for j >= 0 && ((desc && sv > scores[j]) || (!desc && sv < scores[j]) || (sv == scores[j] && iv < idxs[j])) {
			idxs[j+1], scores[j+1] = idxs[j], scores[j]
			j--
		}
		idxs[j+1], scores[j+1] = iv, sv
	}
}

func sortTopKF64InPlace(idxs []int32, scores []float64, desc bool) {
	for i := 1; i < len(idxs); i++ {
		iv, sv, j := idxs[i], scores[i], i-1
		for j >= 0 && ((desc && sv > scores[j]) || (!desc && sv < scores[j]) || (sv == scores[j] && iv < idxs[j])) {
			idxs[j+1], scores[j+1] = idxs[j], scores[j]
			j--
		}
		idxs[j+1], scores[j+1] = iv, sv
	}
}

func copyTopKIndices(idxs []int32, off int, out []uint32) []uint32 {
	if off >= len(idxs) {
		return out[:0]
	}
	win := idxs[off:]
	out = growSlice(out, len(win))
	for i, idx := range win {
		out[i] = uint32(idx)
	}
	return out[:len(win)]
}

func finishTopKI64(idxs []int32, scores []int64, off int, desc bool, out []uint32) []uint32 {
	sortTopKI64InPlace(idxs, scores, desc)
	return copyTopKIndices(idxs, off, out)
}

func finishTopKF64(idxs []int32, scores []float64, off int, desc bool, out []uint32) []uint32 {
	sortTopKF64InPlace(idxs, scores, desc)
	return copyTopKIndices(idxs, off, out)
}

// topKSelectI64Sel maintains a bounded binary heap of the best k row indices
// from sel ranked by scores[r] with lowest-row-index tie-breaking (matching
// vibeexpr's DynamicTopKExecutor semantics), returning the kept row indices in
// sorted best-first order in outRows.
//
// Retained for filtered shapes where vibeexpr v0.6.2's DynamicTopKExecutor is
// slower than native SinkFilterIndices + zero-copy heap selection:
//   - StrView16 durable filters (1.21x-1.66x slower under DynamicTopKExecutor
//     because OpStrView16Cmp uses scalar spill code evaluated before $cutoff).
//   - In-memory filters on compressed non-order columns (1.44x slower under
//     DynamicTopKExecutor because CompressedCols are not sliced per morsel).
func topKSelectI64Sel(sel []uint32, scores []int64, k int, desc bool, heapIdx []int32, heapScore []int64, outRows []uint32) []uint32 {
	if k <= 0 || len(sel) == 0 {
		return outRows[:0]
	}
	n := 0
	if desc {
		for _, r := range sel {
			s := scores[r]
			idx := int32(r)
			if n < k {
				heapIdx[n], heapScore[n] = idx, s
				i := n
				n++
				for i > 0 {
					p := (i - 1) >> 1
					ps, pi := heapScore[p], heapIdx[p]
					if s > ps || (s == ps && idx < pi) {
						break
					}
					heapIdx[i], heapScore[i] = pi, ps
					heapIdx[p], heapScore[p] = idx, s
					i = p
				}
				continue
			}
			if s < heapScore[0] || (s == heapScore[0] && idx >= heapIdx[0]) {
				continue
			}
			heapIdx[0], heapScore[0] = idx, s
			i := 0
			for {
				l := (i << 1) + 1
				if l >= k {
					break
				}
				w, ws, wi := l, heapScore[l], heapIdx[l]
				if rc := l + 1; rc < k {
					if cs, ci := heapScore[rc], heapIdx[rc]; cs < ws || (cs == ws && ci > wi) {
						w, ws, wi = rc, cs, ci
					}
				}
				if ws < s || (ws == s && wi > idx) {
					heapIdx[i], heapScore[i] = wi, ws
					heapIdx[w], heapScore[w] = idx, s
					i = w
				} else {
					break
				}
			}
		}
	} else {
		for _, r := range sel {
			s := scores[r]
			idx := int32(r)
			if n < k {
				heapIdx[n], heapScore[n] = idx, s
				i := n
				n++
				for i > 0 {
					p := (i - 1) >> 1
					ps, pi := heapScore[p], heapIdx[p]
					if s < ps || (s == ps && idx < pi) {
						break
					}
					heapIdx[i], heapScore[i] = pi, ps
					heapIdx[p], heapScore[p] = idx, s
					i = p
				}
				continue
			}
			if s > heapScore[0] || (s == heapScore[0] && idx >= heapIdx[0]) {
				continue
			}
			heapIdx[0], heapScore[0] = idx, s
			i := 0
			for {
				l := (i << 1) + 1
				if l >= k {
					break
				}
				w, ws, wi := l, heapScore[l], heapIdx[l]
				if rc := l + 1; rc < k {
					if cs, ci := heapScore[rc], heapIdx[rc]; cs > ws || (cs == ws && ci > wi) {
						w, ws, wi = rc, cs, ci
					}
				}
				if ws > s || (ws == s && wi > idx) {
					heapIdx[i], heapScore[i] = wi, ws
					heapIdx[w], heapScore[w] = idx, s
					i = w
				} else {
					break
				}
			}
		}
	}
	return finishTopKI64(heapIdx[:n], heapScore[:n], 0, desc, outRows)
}

// topKSelectF64Sel is the float64 counterpart to topKSelectI64Sel (ignoring NaN).
func topKSelectF64Sel(sel []uint32, scores []float64, k int, desc bool, heapIdx []int32, heapScore []float64, outRows []uint32) []uint32 {
	if k <= 0 || len(sel) == 0 {
		return outRows[:0]
	}
	n := 0
	for _, r := range sel {
		s := scores[r]
		if math.IsNaN(s) {
			continue
		}
		idx := int32(r)
		if n < k {
			heapIdx[n], heapScore[n] = idx, s
			i := n
			n++
			for i > 0 {
				p := (i - 1) >> 1
				ps, pi := heapScore[p], heapIdx[p]
				if !((desc && (s < ps || (s == ps && idx > pi))) || (!desc && (s > ps || (s == ps && idx > pi)))) {
					break
				}
				heapIdx[i], heapScore[i] = pi, ps
				heapIdx[p], heapScore[p] = idx, s
				i = p
			}
			continue
		}
		rs, ri := heapScore[0], heapIdx[0]
		if desc {
			if s < rs || (s == rs && idx >= ri) {
				continue
			}
		} else if s > rs || (s == rs && idx >= ri) {
			continue
		}
		heapIdx[0], heapScore[0] = idx, s
		i := 0
		for {
			l := (i << 1) + 1
			if l >= k {
				break
			}
			w := l
			ws, wi := heapScore[l], heapIdx[l]
			if rc := l + 1; rc < k {
				cs, ci := heapScore[rc], heapIdx[rc]
				if (desc && (cs < ws || (cs == ws && ci > wi))) || (!desc && (cs > ws || (cs == ws && ci > wi))) {
					w, ws, wi = rc, cs, ci
				}
			}
			if (desc && (ws < s || (ws == s && wi > idx))) || (!desc && (ws > s || (ws == s && wi > idx))) {
				heapIdx[i], heapScore[i] = wi, ws
				heapIdx[w], heapScore[w] = idx, s
				i = w
			} else {
				break
			}
		}
	}
	return finishTopKF64(heapIdx[:n], heapScore[:n], 0, desc, outRows)
}

func topKSelectI64SelFull(
	sel []uint32, scores []int64, colNulls []uint64, hasNulls bool, k int,
	desc, nullsFirst bool, tieBreak func(int32, int32) int,
	heapIdx []int32, heapScore []int64, heapNull []bool, outRows []uint32,
) []uint32 {
	if k <= 0 || len(sel) == 0 {
		return outRows[:0]
	}
	n := 0
	for _, r := range sel {
		idx := int32(r)
		isN := hasNulls && (colNulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
		var s int64
		if !isN {
			s = scores[r]
		}
		if n < k {
			heapIdx[n], heapScore[n], heapNull[n] = idx, s, isN
			i := n
			n++
			for i > 0 {
				p := (i - 1) >> 1
				if topKWinnerBetterI64(idx, s, isN, heapIdx[p], heapScore[p], heapNull[p], desc, nullsFirst, tieBreak) {
					break
				}
				heapIdx[i], heapScore[i], heapNull[i] = heapIdx[p], heapScore[p], heapNull[p]
				heapIdx[p], heapScore[p], heapNull[p] = idx, s, isN
				i = p
			}
			continue
		}
		if !topKWinnerBetterI64(idx, s, isN, heapIdx[0], heapScore[0], heapNull[0], desc, nullsFirst, tieBreak) {
			continue
		}
		heapIdx[0], heapScore[0], heapNull[0] = idx, s, isN
		i := 0
		for {
			l := (i << 1) + 1
			if l >= k {
				break
			}
			w := l
			if rc := l + 1; rc < k && !topKWinnerBetterI64(heapIdx[rc], heapScore[rc], heapNull[rc], heapIdx[l], heapScore[l], heapNull[l], desc, nullsFirst, tieBreak) {
				w = rc
			}
			if topKWinnerBetterI64(heapIdx[w], heapScore[w], heapNull[w], idx, s, isN, desc, nullsFirst, tieBreak) {
				break
			}
			heapIdx[i], heapScore[i], heapNull[i] = heapIdx[w], heapScore[w], heapNull[w]
			heapIdx[w], heapScore[w], heapNull[w] = idx, s, isN
			i = w
		}
	}
	sortTopKI64Full(heapIdx[:n], heapScore[:n], heapNull[:n], desc, nullsFirst, tieBreak)
	return copyTopKIndices(heapIdx[:n], 0, outRows)
}

func topKSelectF64SelFull(
	sel []uint32, scores []float64, colNulls []uint64, hasNulls bool, k int,
	desc, nullsFirst bool, tieBreak func(int32, int32) int,
	heapIdx []int32, heapScore []float64, heapNull []bool, outRows []uint32,
) []uint32 {
	if k <= 0 || len(sel) == 0 {
		return outRows[:0]
	}
	n := 0
	for _, r := range sel {
		idx := int32(r)
		isN := hasNulls && (colNulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
		var s float64
		if !isN {
			s = scores[r]
			if math.IsNaN(s) {
				continue
			}
		}
		if n < k {
			heapIdx[n], heapScore[n], heapNull[n] = idx, s, isN
			i := n
			n++
			for i > 0 {
				p := (i - 1) >> 1
				if topKWinnerBetterF64(idx, s, isN, heapIdx[p], heapScore[p], heapNull[p], desc, nullsFirst, tieBreak) {
					break
				}
				heapIdx[i], heapScore[i], heapNull[i] = heapIdx[p], heapScore[p], heapNull[p]
				heapIdx[p], heapScore[p], heapNull[p] = idx, s, isN
				i = p
			}
			continue
		}
		if !topKWinnerBetterF64(idx, s, isN, heapIdx[0], heapScore[0], heapNull[0], desc, nullsFirst, tieBreak) {
			continue
		}
		heapIdx[0], heapScore[0], heapNull[0] = idx, s, isN
		i := 0
		for {
			l := (i << 1) + 1
			if l >= k {
				break
			}
			w := l
			if rc := l + 1; rc < k && !topKWinnerBetterF64(heapIdx[rc], heapScore[rc], heapNull[rc], heapIdx[l], heapScore[l], heapNull[l], desc, nullsFirst, tieBreak) {
				w = rc
			}
			if topKWinnerBetterF64(heapIdx[w], heapScore[w], heapNull[w], idx, s, isN, desc, nullsFirst, tieBreak) {
				break
			}
			heapIdx[i], heapScore[i], heapNull[i] = heapIdx[w], heapScore[w], heapNull[w]
			heapIdx[w], heapScore[w], heapNull[w] = idx, s, isN
			i = w
		}
	}
	sortTopKF64Full(heapIdx[:n], heapScore[:n], heapNull[:n], desc, nullsFirst, tieBreak)
	return copyTopKIndices(heapIdx[:n], 0, outRows)
}

func (tp *durableTopKPlan) finishWinners(
	idxs []int32, cnt int, off int, cc *directColumnarCache, in *exprjit.EvalInput, anyInputNull bool,
) []uint32 {
	if cnt == 0 {
		return tp.rowBuf[:0]
	}
	if !tp.isScalarOrder {
		if !tp.curOrdHasNulls && len(tp.tieKeys) == 0 {
			if tp.isFloat {
				return finishTopKF64(idxs[:cnt], tp.outF64[:cnt], off, tp.desc, tp.rowBuf)
			}
			return finishTopKI64(idxs[:cnt], tp.outI64[:cnt], off, tp.desc, tp.rowBuf)
		}
		tp.winNull = growSlice(tp.winNull, cnt)
		winNull := tp.winNull[:cnt]
		colNulls, hasNulls := tp.curOrdNulls, tp.curOrdHasNulls
		if tp.isFloat {
			scores := tp.outF64[:cnt]
			vals := tp.curOrdF64
			for i, idx := range idxs[:cnt] {
				r := int(idx)
				isN := hasNulls && (colNulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
				winNull[i] = isN
				if !isN {
					scores[i] = vals[r]
				}
			}
			sortTopKF64Full(idxs[:cnt], scores, winNull, tp.desc, tp.nullsFirst, tp.tieBreakFn)
			return copyTopKIndices(idxs[:cnt], off, tp.rowBuf)
		}
		scores := tp.outI64[:cnt]
		vals := tp.curOrdI64
		for i, idx := range idxs[:cnt] {
			r := int(idx)
			isN := hasNulls && (colNulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
			winNull[i] = isN
			if !isN {
				scores[i] = vals[r]
			}
		}
		sortTopKI64Full(idxs[:cnt], scores, winNull, tp.desc, tp.nullsFirst, tp.tieBreakFn)
		return copyTopKIndices(idxs[:cnt], off, tp.rowBuf)
	}
	if !anyInputNull && !tp.ordHasNullOp && len(tp.tieKeys) == 0 {
		if tp.isFloat {
			return finishTopKF64(idxs[:cnt], tp.outF64[:cnt], off, tp.desc, tp.rowBuf)
		}
		return finishTopKI64(idxs[:cnt], tp.outI64[:cnt], off, tp.desc, tp.rowBuf)
	}
	tp.winNull = growSlice(tp.winNull, cnt)
	winNull := tp.winNull[:cnt]
	if tp.isFloat {
		scores := tp.outF64[:cnt]
		for i, idx := range idxs[:cnt] {
			raw, isN := evalTopKExprRow(tp.prog.Nodes, tp.prog.ValueNode, int(idx), in, &tp.evalVals, &tp.evalNulls)
			winNull[i] = isN
			if !isN {
				scores[i] = math.Float64frombits(uint64(raw))
			}
		}
		sortTopKF64Full(idxs[:cnt], scores, winNull, tp.desc, tp.nullsFirst, tp.tieBreakFn)
		return copyTopKIndices(idxs[:cnt], off, tp.rowBuf)
	}
	scores := tp.outI64[:cnt]
	for i, idx := range idxs[:cnt] {
		raw, isN := evalTopKExprRow(tp.prog.Nodes, tp.prog.ValueNode, int(idx), in, &tp.evalVals, &tp.evalNulls)
		winNull[i] = isN
		if !isN {
			scores[i] = raw
		}
	}
	sortTopKI64Full(idxs[:cnt], scores, winNull, tp.desc, tp.nullsFirst, tp.tieBreakFn)
	return copyTopKIndices(idxs[:cnt], off, tp.rowBuf)
}

func (sc *directColumnarScan) execTopK(
	ctx context.Context, dst []byte, colOIDs []int32, formats []int16, args []any,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	tp := sc.topK
	if len(colOIDs) != len(sc.cache.projPos) {
		return dst, 0, false, nil
	}
	lim, ok := resolveDurableIntArg(tp.s, sc.limit, args)
	if !ok || lim < 0 || lim > durableTopKMaxKeep {
		return dst, 0, false, nil
	}
	off := int64(0)
	if sc.offset != nil {
		if off, ok = resolveDurableIntArg(tp.s, sc.offset, args); !ok || off < 0 || off > durableTopKMaxKeep {
			return dst, 0, false, nil
		}
	}
	if lim+off > durableTopKMaxKeep {
		return dst, 0, false, nil
	}
	if lim == 0 {
		return dst, 0, true, nil
	}
	cc := &sc.cache
	if !cc.ensureCols(sc.table, false) {
		return dst, 0, false, nil
	}
	if cc.rows == 0 || off >= int64(cc.rows) {
		return dst, 0, true, nil
	}
	for i := range tp.tieKeys {
		tk := &tp.tieKeys[i]
		col := cc.cols[tk.pos]
		if tk.typ == columnbatch.TypeBytes {
			switch {
			case isTemporalTypedKind(tk.kind):
				if !col.ensureTemporal(cc.colKind(tk.pos), cc.rows) {
					return dst, 0, false, nil
				}
			case tk.kind == typedUUID || tk.isUUIDLo:
				if !col.ensureUUID(cc.rows) {
					return dst, 0, false, nil
				}
			default:
				if !col.ensureStrViews(cc.rows) {
					return dst, 0, false, nil
				}
			}
		}
		if tk.typ == columnbatch.TypeFloat64 && col.hasNaN {
			return dst, 0, false, nil
		}
	}
	if !bindDurableTopKOrderCol(tp, cc) {
		return dst, 0, false, nil
	}
	tp.tieCC = cc
	defer func() {
		tp.tieCC = nil
		tp.curOrdI64, tp.curOrdF64, tp.curOrdNulls, tp.curOrdHasNulls = nil, nil, nil, false
		tp.curOrdViews, tp.curOrdArena = nil, nil
	}()

	var outRows []uint32
	if sc.whereProg.active() {
		sel, okW := sc.evalWhere(args)
		if !okW {
			return dst, 0, false, nil
		}
		if len(sel) == 0 || off >= int64(len(sel)) {
			return dst, 0, true, nil
		}
		nKeep := int(min(lim+off, int64(len(sel))))
		tp.idxBuf = growSlice(tp.idxBuf, nKeep)
		tp.rowBuf = growSlice(tp.rowBuf, nKeep)
		useFull := tp.curOrdHasNulls || len(tp.tieKeys) > 0
		if useFull {
			tp.winNull = growSlice(tp.winNull, nKeep)
		}
		if tp.isFloat {
			tp.outF64 = growSlice(tp.outF64, nKeep)
			if useFull {
				outRows = topKSelectF64SelFull(sel, tp.curOrdF64, tp.curOrdNulls, tp.curOrdHasNulls, nKeep, tp.desc, tp.nullsFirst, tp.tieBreakFn, tp.idxBuf[:nKeep], tp.outF64[:nKeep], tp.winNull[:nKeep], tp.rowBuf[:nKeep])
			} else {
				outRows = topKSelectF64Sel(sel, tp.curOrdF64, nKeep, tp.desc, tp.idxBuf[:nKeep], tp.outF64[:nKeep], tp.rowBuf[:nKeep])
			}
		} else {
			tp.outI64 = growSlice(tp.outI64, nKeep)
			if useFull {
				outRows = topKSelectI64SelFull(sel, tp.curOrdI64, tp.curOrdNulls, tp.curOrdHasNulls, nKeep, tp.desc, tp.nullsFirst, tp.tieBreakFn, tp.idxBuf[:nKeep], tp.outI64[:nKeep], tp.winNull[:nKeep], tp.rowBuf[:nKeep])
			} else {
				outRows = topKSelectI64Sel(sel, tp.curOrdI64, nKeep, tp.desc, tp.idxBuf[:nKeep], tp.outI64[:nKeep], tp.rowBuf[:nKeep])
			}
		}
		if int(off) >= len(outRows) {
			return dst, 0, true, nil
		}
		outRows = outRows[int(off):]
	} else {
		nKeep := int(min(lim+off, int64(cc.rows)))
		tk, err := tp.ensureExec(nKeep)
		if err != nil {
			return dst, 0, false, nil
		}
		in := durableWhereInputPool.Get()
		defer durableWhereInputPool.Put(in)
		anyInputNull := false
		if tp.hasFilter || tp.isScalarOrder {
			if !prepareDurableEvalInputTyped(
				cc, tp.cols, tp.colKinds, tp.floatCols, tp.usesFloat, tp.maxPrec,
				tp.params, tp.decs, tp.temporalBinds, tp.uuidBinds, nil, tp.maxTruncUnit, 0,
				tp.strCols, tp.strTgts, tp.bounds,
				&sc.boundBuf, &sc.strTargetBuf, args, in,
			) || !bindDurableInSets(tp.probeSets, tp.bitsets, cc, args, in) ||
				!bindDurableArrayWhere(sc.table, tp.arrays, cc, args, in, &sc.arrayNeedsReplan) ||
				!bindDurableStrProbes(tp.strProbes, args, in) {
				return dst, 0, false, nil
			}
			applyDurableColRangesToProg(&tp.prog, &tp.colRanges, cc, tp.cols)
			for _, pos := range tp.cols {
				if pos >= 0 && cc.cols[pos].hasNulls {
					anyInputNull = true
					break
				}
			}
			if !anyInputNull {
				for i := range tp.arrays {
					if ab := &tp.arrays[i]; (ab.sidecar != nil && ab.sidecar.rowNulls != nil) || ab.hasNullSlot {
						anyInputNull = true
						break
					}
				}
			}
			if tp.isJSONBNumOrder && tp.ordExprCol >= 0 {
				in.F64Cols[tp.ordExprCol] = tp.curOrdF64[:cc.rows]
				in.ColNulls[tp.ordExprCol] = tp.curOrdNulls
				anyInputNull = true
			} else if tp.isJSONBStrOrder && tp.ordExprCol >= 0 {
				in.Cols[tp.ordExprCol] = tp.curOrdI64[:cc.rows]
				in.ColNulls[tp.ordExprCol] = tp.curOrdNulls
				anyInputNull = true
			}
		} else {
			in.RowCount = cc.rows
			if tp.isFloat {
				in.F64Cols[0] = tp.curOrdF64[:cc.rows]
			} else {
				in.Cols[0] = tp.curOrdI64[:cc.rows]
			}
			if tp.curOrdHasNulls {
				in.ColNulls[0] = tp.curOrdNulls
				anyInputNull = true
			}
		}
		tp.idxBuf = growSlice(tp.idxBuf, nKeep)
		var cnt int
		if tp.isFloat {
			tp.outF64 = growSlice(tp.outF64, nKeep)
			cnt, _, err = tk.EvalTopKF64(&tp.prog, in, tp.idxBuf[:nKeep], tp.outF64[:nKeep])
		} else {
			tp.outI64 = growSlice(tp.outI64, nKeep)
			cnt, _, err = tk.EvalTopKI64(&tp.prog, in, tp.idxBuf[:nKeep], tp.outI64[:nKeep])
		}
		if err != nil {
			return dst, 0, false, nil
		}
		tp.rowBuf = tp.finishWinners(tp.idxBuf, cnt, int(off), cc, in, anyInputNull)
		outRows = tp.rowBuf
		if len(outRows) == 0 {
			return dst, 0, true, nil
		}
	}
	if len(sc.projs) > 0 && !sc.evalProjections(args, colOIDs, cc.rows) {
		return dst, 0, false, nil
	}
	baseLen := len(dst)
	if out, n, handled, werr := cc.streamWireBinary(ctx, dst, baseLen, len(outRows), outRows, colOIDs, formats, flush); handled || werr != nil {
		return out, n, handled, werr
	}
	out := dst[:baseLen]
	flushedAny := false
	for k, r := range outRows {
		rowStart := len(out)
		var okR bool
		if out, okR = cc.appendRow(out, int(r), colOIDs, formats); !okR {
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
	return out, int64(len(outRows)), true, nil
}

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

func (sc *directColumnarScan) planGroupBy(s *stmt, cSchema *query.ColumnarSchema, colKinds []typedColumnKind, sel *sqlast.SelectStmt, headers []string) ([]int, bool) {
	grpScalars := sel.GroupByScalarExprs()
	nGrp := len(sel.GroupBy) + len(grpScalars)
	if nGrp < 1 || nGrp > 2 || len(sel.Columns) == 0 || len(sel.Columns) != len(headers) {
		return nil, false
	}
	var grpPhys [2]int
	var grpTyps [2]columnbatch.ColType
	var grpTruncUnit [2]int64
	var grpTruncWeek [2]bool
	var grpTruncExpr [2]*sqlast.ScalarExpr
	wb := durableWhereBuilder{s: s, cSchema: cSchema, colKinds: colKinds, allowInSets: true, ext: durableWhereExtForSelect(s, cSchema, sel)}
	var grpExprCols [2]int
	g := 0
	for _, path := range sel.GroupBy {
		name, ok := directColumn(path)
		if !ok {
			return nil, false
		}
		phys := cSchema.IndexOf(name)
		if phys < 0 || phys >= len(cSchema.Types) {
			return nil, false
		}
		typ := cSchema.Types[phys]
		switch typ {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool:
		case columnbatch.TypeBytes:
			if phys < len(colKinds) && !isPlainBytewiseTextKind(colKinds[phys]) {
				return nil, false
			}
		default:
			return nil, false
		}
		grpPhys[g] = phys
		grpTyps[g] = typ
		ni, _, _, okC := wb.groupColNode(path)
		if !okC {
			return nil, false
		}
		grpExprCols[g] = int(wb.nodes[ni].Col)
		g++
	}
	for _, se := range grpScalars {
		phys, unit, isWeek, okT := matchGroupDateTrunc(se, cSchema, colKinds)
		if !okT {
			return nil, false
		}
		slot, okS := wb.allocTruncGroupSlot(phys)
		if !okS {
			return nil, false
		}
		grpPhys[g] = phys
		grpTyps[g] = columnbatch.TypeBytes
		grpTruncUnit[g] = unit
		grpTruncWeek[g] = isWeek
		grpTruncExpr[g] = se
		grpExprCols[g] = slot
		g++
	}
	filtNode := -1
	if sel.Where != nil {
		fn, ok := wb.lowerWithJSONB(sel.Where)
		if !ok || !wb.extValid() {
			return nil, false
		}
		filtNode = int(fn)
	}
	outCols, aggSpecs, jitAggs, aggBounds, ok := buildDurableGroupCols(&wb, sel, grpPhys[:nGrp], grpTyps[:nGrp], grpTruncExpr[:nGrp])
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
	orderBy, ok := resolveDurableGroupOrderBy(sel, cSchema, grpPhys[:nGrp], grpTruncExpr[:nGrp])
	if !ok {
		return nil, false
	}
	grpCol2 := -1
	if nGrp == 2 {
		grpCol2 = grpExprCols[1]
	}
	if len(wb.nodes) == 0 {
		if _, okN := wb.push(exprjit.ColRef(uint8(grpExprCols[0]))); !okN {
			return nil, false
		}
	}
	var hashProg durableExprProg
	if !hashProg.init(exprjit.Program{
		Nodes: wb.nodes, NumCols: len(wb.exprPhys),
		FilterNode: filtNode, ValueNode: -1,
		GroupCol: grpExprCols[0], GroupCol2: grpCol2, HasGroupCol2: nGrp == 2,
		Sink: exprjit.SinkHashGroupMultiAgg, FloatMode: exprjit.FloatStrict,
		Aggs: jitAggs,
	}) {
		return nil, false
	}
	scanCols := wb.scanCols
	slices.Sort(scanCols)
	grpPos := [2]int{slices.Index(scanCols, grpPhys[0]), -1}
	if nGrp == 2 {
		grpPos[1] = slices.Index(scanCols, grpPhys[1])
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
		grpTyps:       grpTyps,
		grpTruncUnit:  grpTruncUnit,
		grpTruncWeek:  grpTruncWeek,
		grpTruncExpr:  grpTruncExpr,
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
		grpExprCol0:   grpExprCols[0],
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

func (gp *durableGroupByPlan) fillTruncKey(g int, cc *directColumnarCache, in *exprjit.EvalInput) bool {
	unit := gp.grpTruncUnit[g]
	if unit <= 0 {
		return true
	}
	col := cc.cols[gp.grpCols[g]]
	if !col.ensureTemporal(cc.colKind(gp.grpCols[g]), cc.rows) || col.tsKind == typedDate {
		return false
	}
	if gp.grpTruncGen[g] != cc.gen || gp.grpTruncRows[g] != cc.rows {
		if cap(gp.grpTruncBuf[g]) < cc.rows {
			gp.grpTruncBuf[g] = make([]int64, cc.rows)
		}
		dst := gp.grpTruncBuf[g][:cc.rows]
		src := col.tsMicros[:cc.rows]
		isWeek := gp.grpTruncWeek[g]
		for i, ts := range src {
			v, ok := floorTruncMicros(ts, unit, isWeek)
			if !ok {
				return false
			}
			dst[i] = v
		}
		gp.grpTruncBuf[g] = dst
		gp.grpTruncGen[g] = cc.gen
		gp.grpTruncRows[g] = cc.rows
	}
	exprCol := gp.grpExprCol0
	if g == 1 {
		exprCol = gp.grpExprCol1
	}
	in.Cols[exprCol] = gp.grpTruncBuf[g][:cc.rows]
	return true
}

func (gp *durableGroupByPlan) ensureDenseProg(hi int64) bool {
	need := 64
	for need <= int(hi) && need < durableDenseMaxGroups {
		need <<= 1
	}
	if int(hi) >= need || need > durableDenseMaxGroups {
		return false
	}
	if gp.denseProg.active() && gp.denseMaxGrp >= need {
		return true
	}
	var dp durableExprProg
	if !dp.init(exprjit.Program{
		Nodes: gp.nodes, NumCols: gp.numExprCols,
		FilterNode: gp.filtNode, ValueNode: -1,
		GroupCol: gp.grpExprCol0, GroupCol2: -1, MaxGroups: need,
		Sink: exprjit.SinkGroupMultiAgg, FloatMode: exprjit.FloatStrict,
		Aggs: gp.jitAggs,
	}) {
		return false
	}
	gp.denseProg, gp.denseMaxGrp = dp, need
	return true
}

func (sc *directColumnarScan) execGroupBy(
	ctx context.Context, dst []byte, colOIDs []int32, formats []int16, args []any,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	gp := sc.groupBy
	if len(colOIDs) != len(gp.outCols) {
		return dst, 0, false, nil
	}
	lim := int64(-1)
	if sc.limit != nil {
		var ok bool
		if lim, ok = resolveDurableIntArg(gp.s, sc.limit, args); !ok || lim < 0 {
			return dst, 0, false, nil
		}
	}
	off := int64(0)
	if sc.offset != nil {
		var ok bool
		if off, ok = resolveDurableIntArg(gp.s, sc.offset, args); !ok || off < 0 {
			return dst, 0, false, nil
		}
	}
	if lim == 0 {
		return dst, 0, true, nil
	}
	cc := &sc.cache
	if sc.table != nil {
		if !cc.ensureCols(sc.table, false) {
			return dst, 0, false, nil
		}
	} else {
		cc.rows = 0
	}
	if cc.rows == 0 {
		return dst, 0, true, nil
	}
	g0 := cc.cols[gp.grpCols[0]]
	if g0.hasNulls || (gp.is2Col && cc.cols[gp.grpCols[1]].hasNulls) {
		return dst, 0, false, nil
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	if !prepareDurableEvalInputTyped(
		cc, gp.cols, gp.colKinds, gp.floatCols, gp.usesFloat, gp.maxPrec,
		gp.params, gp.decs, gp.temporalBinds, gp.uuidBinds, gp.nowBinds, gp.maxTruncUnit, sc.curNowMicros,
		gp.strCols, gp.strTgts, gp.bounds,
		&sc.boundBuf, &sc.strTargetBuf, args, in,
	) || !bindDurableInSets(gp.probeSets, gp.bitsets, cc, args, in) ||
		!bindDurableArrayWhere(sc.table, gp.arrays, cc, args, in, &sc.arrayNeedsReplan) ||
		!bindDurableStrProbes(gp.strProbes, args, in) {
		return dst, 0, false, nil
	}
	if !gp.fillTruncKey(0, cc, in) || (gp.is2Col && !gp.fillTruncKey(1, cc, in)) {
		return dst, 0, false, nil
	}
	for ai, sp := range gp.aggSpecs {
		if (sp.agg == sqlast.AggSum || sp.agg == sqlast.AggAvg) && !sp.isFloat {
			iv := &sc.boundBuf[gp.aggBounds[ai]]
			if !iv.isNull && !sumFitsInt64(iv.loI, iv.hiI, cc.rows) {
				return dst, 0, false, nil
			}
		}
	}

	gs := durableGroupScratchPool.Get()
	defer durableGroupScratchPool.Put(gs)

	useDense := false
	if !gp.is2Col && gp.presenceAgg >= 0 && gp.grpTruncUnit[0] == 0 {
		switch gp.grpTyps[0] {
		case columnbatch.TypeBool:
			useDense = gp.ensureDenseProg(1)
		case columnbatch.TypeBytes:
			nDict := len(g0.dictViews)
			useDense = nDict > 0 && nDict <= durableDenseMaxGroups && gp.ensureDenseProg(int64(nDict-1))
		default:
			useDense = g0.hasMinMax && g0.loI64 >= 0 && g0.hiI64 < durableDenseMaxGroups && gp.ensureDenseProg(g0.hiI64)
		}
	}
	var capN int
	var res exprjit.EvalResult
	if useDense {
		capN = gp.denseMaxGrp
		gs.ensureDense(capN, gp.jitAggs)
		gs.dirtyCap, gs.dirtyAggs = capN, len(gp.jitAggs)
		for ai, a := range gp.jitAggs {
			in.HashAggCounts[ai] = gs.aggCounts[ai][:capN]
			if a.Op != exprjit.AggCount {
				in.HashAggVals[ai] = gs.aggVals[ai][:capN]
			}
		}
		gp.denseProg.applyColRanges(cc, gp.cols)
		if err := gp.denseProg.eval(in, &res); err != nil {
			gs.clearFull(capN, len(gp.jitAggs), false, false)
			return dst, 0, false, nil
		}
		gs.order = gs.order[:0]
		pCnt := gs.aggCounts[gp.presenceAgg][:capN]
		for g := range capN {
			if pCnt[g] > 0 {
				gs.order = append(gs.order, uint32(g))
			}
		}
	} else {
		okH := false
		for capN = durableHashInitCap; capN <= durableHashMaxCap; capN <<= 1 {
			gs.ensureHash(capN, gp.jitAggs, gp.is2Col)
			gs.dirtyCap, gs.dirtyAggs = capN, len(gp.jitAggs)
			in.HashKeys = gs.keys[:capN]
			if gp.is2Col {
				in.HashKeys2 = gs.keys2[:capN]
			}
			in.HashCounts = gs.counts[:capN]
			in.HashTouched = gs.touched[:capN]
			for ai, a := range gp.jitAggs {
				in.HashAggCounts[ai] = gs.aggCounts[ai][:capN]
				if a.Op != exprjit.AggCount {
					in.HashAggVals[ai] = gs.aggVals[ai][:capN]
				}
			}
			res = exprjit.EvalResult{}
			gp.hashProg.applyColRanges(cc, gp.cols)
			if err := gp.hashProg.eval(in, &res); err != nil {
				gs.clearFull(capN, len(gp.jitAggs), true, gp.is2Col)
				return dst, 0, false, nil
			}
			if !res.HashOverflow {
				okH = true
				break
			}
			gs.clearFull(capN, len(gp.jitAggs), true, gp.is2Col)
		}
		if !okH {
			return dst, 0, false, nil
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
	}
	defer func() {
		if !useDense && res.HashTouchedLen <= uint64(len(gs.touched)) {
			gs.clearTouched(gs.touched[:res.HashTouchedLen], capN, len(gp.jitAggs), gp.is2Col)
		} else {
			gs.clearFull(capN, len(gp.jitAggs), !useDense, gp.is2Col)
		}
	}()

	if !validateGroupFloatResults(gp.aggSpecs, gs, gs.order) {
		return dst, 0, false, nil
	}
	if len(gp.orderBy) > 0 && len(gs.order) > 1 {
		sortGroupOrder(gs.order, cc, gp, gs, useDense)
	}
	if off >= int64(len(gs.order)) {
		return dst, 0, true, nil
	}
	order := gs.order[int(off):]
	if lim >= 0 && int64(len(order)) > lim {
		order = order[:int(lim)]
	}
	return emitGroupRowsPGv3(ctx, dst, cc, gp, order, gs, useDense, colOIDs, formats, anyFallible, flush)
}

func validateGroupFloatResults(specs []durableMultiAggCol, gs *durableGroupScratch, slots []uint32) bool {
	for ai, sp := range specs {
		if !sp.isFloat || (sp.agg != sqlast.AggSum && sp.agg != sqlast.AggAvg) {
			continue
		}
		cnts := gs.aggCounts[ai]
		vals := gs.aggVals[ai]
		for _, slot := range slots {
			c := cnts[slot]
			if c == 0 {
				continue
			}
			sum := math.Float64frombits(uint64(vals[slot]))
			if math.IsInf(sum, 0) || math.IsNaN(sum) {
				return false
			}
			if sp.agg == sqlast.AggAvg {
				avg := sum / float64(c)
				if math.IsInf(avg, 0) || math.IsNaN(avg) {
					return false
				}
			}
		}
	}
	return true
}

func cmpGroupSlot(a, b uint32, cc *directColumnarCache, gp *durableGroupByPlan, gs *durableGroupScratch, useDense bool) int {
	outCols, terms := gp.outCols, gp.orderBy
	for _, t := range terms {
		oc := outCols[t.outCol]
		var cmp int
		if oc.isKey {
			var va, vb int64
			if useDense {
				va, vb = int64(a), int64(b)
			} else if oc.keyIdx == 0 {
				va, vb = gs.keys[a], gs.keys[b]
			} else {
				va, vb = gs.keys2[a], gs.keys2[b]
			}
			if gp.grpTyps[oc.keyIdx] == columnbatch.TypeBytes && gp.grpTruncUnit[oc.keyIdx] == 0 {
				gc := cc.cols[gp.grpCols[oc.keyIdx]]
				cmp = compareStrView16(gc.dictViews[va], gc.dictViews[vb], gc.strArena.Bytes())
			} else if va < vb {
				cmp = -1
			} else if va > vb {
				cmp = 1
			}
		} else {
			ca, cb := gs.aggCounts[oc.aggIdx][a], gs.aggCounts[oc.aggIdx][b]
			aNull := oc.agg != sqlast.AggCount && ca == 0
			bNull := oc.agg != sqlast.AggCount && cb == 0
			if aNull && bNull {
				cmp = 0
			} else if aNull {
				// PostgreSQL default: NULLS LAST for ASC, NULLS FIRST for DESC.
				if t.desc {
					return -1
				}
				return 1
			} else if bNull {
				if t.desc {
					return 1
				}
				return -1
			} else if oc.agg == sqlast.AggCount {
				if ca < cb {
					cmp = -1
				} else if ca > cb {
					cmp = 1
				}
			} else if oc.agg == sqlast.AggAvg {
				var fa, fb float64
				if oc.isFloat {
					fa = math.Float64frombits(uint64(gs.aggVals[oc.aggIdx][a])) / float64(ca)
					fb = math.Float64frombits(uint64(gs.aggVals[oc.aggIdx][b])) / float64(cb)
				} else {
					fa = float64(gs.aggVals[oc.aggIdx][a]) / float64(ca)
					fb = float64(gs.aggVals[oc.aggIdx][b]) / float64(cb)
				}
				if fa < fb {
					cmp = -1
				} else if fa > fb {
					cmp = 1
				}
			} else if oc.isFloat {
				fa := math.Float64frombits(uint64(gs.aggVals[oc.aggIdx][a]))
				fb := math.Float64frombits(uint64(gs.aggVals[oc.aggIdx][b]))
				if fa < fb {
					cmp = -1
				} else if fa > fb {
					cmp = 1
				}
			} else {
				va, vb := gs.aggVals[oc.aggIdx][a], gs.aggVals[oc.aggIdx][b]
				if va < vb {
					cmp = -1
				} else if va > vb {
					cmp = 1
				}
			}
		}
		if cmp != 0 {
			if t.desc {
				return -cmp
			}
			return cmp
		}
	}
	return 0
}

func sortGroupOrder(order []uint32, cc *directColumnarCache, gp *durableGroupByPlan, gs *durableGroupScratch, useDense bool) {
	// In-place iterative heapsort: guaranteed O(n log n) worst case and 0 allocs/op.
	n := len(order)
	siftDown := func(lo, hi int) {
		root := lo
		for {
			child := root*2 + 1
			if child >= hi {
				return
			}
			if child+1 < hi && cmpGroupSlot(order[child], order[child+1], cc, gp, gs, useDense) < 0 {
				child++
			}
			if cmpGroupSlot(order[root], order[child], cc, gp, gs, useDense) >= 0 {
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

func emitGroupRowsPGv3(
	ctx context.Context, dst []byte, cc *directColumnarCache, gp *durableGroupByPlan, order []uint32,
	gs *durableGroupScratch, useDense bool, colOIDs []int32, formats []int16,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	outCols := gp.outCols
	baseLen := len(dst)
	out := dst[:baseLen]
	width := len(outCols)
	flushedAny := false
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for k, slot := range order {
		if k&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return out[:0], int64(k), true, err
			}
		}
		var rowStart int
		out, rowStart = pgv3enc.BeginDataRow(out, uint16(width))
		for i, oc := range outCols {
			oid, fmtCode := colOIDs[i], pgDirectFormatFor(formats, i)
			var ok bool
			if oc.isKey {
				var key int64
				if useDense {
					key = int64(slot)
				} else if oc.keyIdx == 0 {
					key = gs.keys[slot]
				} else {
					key = gs.keys2[slot]
				}
				if gp.grpTruncUnit[oc.keyIdx] > 0 {
					out, ok = appendPGDirectTemporalMicros(out, key, oid, fmtCode)
				} else {
					switch gp.grpTyps[oc.keyIdx] {
					case columnbatch.TypeBytes:
						gc := cc.cols[gp.grpCols[oc.keyIdx]]
						raw := strView16Bytes(gc.dictViews[key], gc.strArena.Bytes(), &inlineBuf)
						out, ok = appendPGDirectText(out, raw, oid, fmtCode)
					case columnbatch.TypeBool:
						out, ok = appendPGDirectBool(out, key != 0, oid, fmtCode)
					case columnbatch.TypeDecimal:
						out, ok = appendPGDirectDecimal(out, key, cc.cols[gp.grpCols[oc.keyIdx]].scale, oid, fmtCode)
					default:
						out, ok = appendPGDirectInt64(out, key, oid, fmtCode)
					}
				}
			} else {
				cnt := gs.aggCounts[oc.aggIdx][slot]
				var raw int64
				if oc.agg != sqlast.AggCount {
					raw = gs.aggVals[oc.aggIdx][slot]
				}
				if oc.isDecimal && oc.agg != sqlast.AggCount {
					if cnt == 0 {
						out, ok = pgv3enc.AppendNull(out), true
					} else {
						out, ok = appendPGDirectDecimal(out, raw, cc.cols[oc.colPos].scale, oid, fmtCode)
					}
				} else {
					out, ok = appendDurableGroupAggCell(out, oc.agg, oc.isFloat, cnt, raw, oid, fmtCode)
				}
			}
			if !ok {
				return rollbackPGDirect(out, baseLen, rowStart, k, flushedAny)
			}
		}
		out = pgv3enc.FinishDataRow(out, rowStart)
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

func appendDurableGroupAggCell(dst []byte, agg sqlast.AggKind, isFloat bool, cnt uint64, raw int64, oid int32, fmtCode int16) ([]byte, bool) {
	if agg == sqlast.AggCount {
		return appendPGDirectInt64(dst, int64(cnt), oid, fmtCode)
	}
	if cnt == 0 {
		return pgv3enc.AppendNull(dst), true
	}
	if agg == sqlast.AggAvg {
		if isFloat {
			return appendPGDirectFloat64(dst, math.Float64frombits(uint64(raw))/float64(cnt), oid, fmtCode)
		}
		return appendPGDirectFloat64(dst, float64(raw)/float64(cnt), oid, fmtCode)
	}
	if isFloat {
		return appendPGDirectFloat64(dst, math.Float64frombits(uint64(raw)), oid, fmtCode)
	}
	return appendPGDirectInt64(dst, raw, oid, fmtCode)
}
