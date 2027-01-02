package driver

import (
	"errors"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

var (
	errColumnarWireFailed = errors.New("vibedb: native wire binary encoding failed mid-stream")
	durableWhereInputPool = memlife.NewPool(
		func() *exprjit.EvalInput { return &exprjit.EvalInput{} },
		func(in *exprjit.EvalInput) bool {
			*in = exprjit.EvalInput{}
			return true
		},
	)
)

type durableParamBind struct {
	argIdx       int
	slot         uint8
	isFloat      bool
	exactNumeric bool
}

type directColumnarScan struct {
	epoch              *catalogLayoutEpoch
	table              *durable.Table
	tableID            uint64
	cache              directColumnarCache
	limit              *sqlast.Operand
	offset             *sqlast.Operand
	whereProg          durableExprProg
	whereCols          []int // exprCol -> index in cache.cols
	whereColKinds      []durableColKind
	whereFloatCols     []int // float cols in cache.cols needing NaN/Inf check
	whereParams        []durableParamBind
	whereDecs          []durableDecimalBind
	whereTemporalBinds []durableTemporalBind
	whereUUIDBinds     []durableUUIDBind
	whereNowBinds      []durableNowBind
	whereMaxTruncUnit  int64
	curNowMicros       int64
	whereStrCols       []int // strViewCol -> index in cache.cols
	whereStrTgts       []durableStrTargetBind
	whereProbeSets     []durableProbeSet
	whereBitsets       []durableBitsetBind
	whereArrays        []durableArrayBind
	whereStrProbes     []durableStrProbeSet
	whereBounds        []durableBoundNode
	whereMaxPrec       bool
	usesFloatWhere     bool
	arrayNeedsReplan   bool
	projs              []durableProjPlan
	projOverride       []*directColumnarCol
	multiAgg           *durableMultiAggPlan
	topK               *durableTopKPlan
	groupBy            *durableGroupByPlan
	distinctOn         *durableDistinctOnPlan
	point              *durableColumnarPointPlan
	prefixRange        *durableColumnarPrefixPlan
	boundBuf           []durableBoundInterval
	selBuf             []uint32
	strTargetBuf       [exprjit.MaxStrViewCols][]byte
}

type durableColumnarPointPlan struct {
	pkType      columnbatch.ColType
	maxKeyBytes int
	paramIdx    int // -1 for literal
	literalKey  []byte
	plan        columnarPointPlan
}

func resolveDirectSelectCols(sel *sqlast.SelectStmt, cSchema *query.ColumnarSchema, headers []string) ([]string, bool) {
	if len(sel.Columns) == 1 && sel.Columns[0].Agg == sqlast.AggNone && sel.Columns[0].Window == nil &&
		sel.Columns[0].Scalar == nil && sel.Columns[0].Path != nil && len(sel.Columns[0].Path.Segments) == 0 {
		if len(headers) != len(cSchema.Columns) {
			return nil, false
		}
		for i, name := range cSchema.Columns {
			if headers[i] != name || i >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[i]) {
				return nil, false
			}
		}
		return cSchema.Columns, true
	}
	cols := make([]string, 0, len(sel.Columns))
	for _, c := range sel.Columns {
		if c.Agg != sqlast.AggNone || c.Window != nil || c.Scalar != nil || c.Path == nil {
			return nil, false
		}
		name, ok := directColumn(c.Path)
		if !ok {
			return nil, false
		}
		idx := cSchema.IndexOf(name)
		if idx < 0 || idx >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[idx]) {
			return nil, false
		}
		cols = append(cols, name)
	}
	if len(cols) == 0 || len(cols) != len(headers) {
		return nil, false
	}
	return cols, true
}

func resolveDirectParamIdx(s *stmt, ordinal int) (int, bool) {
	if len(s.paramOrder) > 0 {
		if ordinal < 0 || ordinal >= len(s.paramOrder) {
			return 0, false
		}
		idx := s.paramOrder[ordinal] - 1
		return idx, idx >= 0 && idx < s.NumInput()
	}
	return ordinal, ordinal >= 0 && ordinal < s.NumInput()
}

func resolveDurableIntArg(s *stmt, op *sqlast.Operand, args []any) (int64, bool) {
	if op.Kind == sqlast.OperandNumber {
		v, err := strconv.ParseInt(op.Text, 10, 64)
		return v, err == nil
	}
	if op.Kind != sqlast.OperandParam {
		return 0, false
	}
	idx, ok := resolveDirectParamIdx(s, op.Ordinal)
	if !ok || idx >= len(args) {
		return 0, false
	}
	return coerceDurableIntArg(args[idx])
}

func coerceDurableIntArg(raw any) (int64, bool) {
	switch x := raw.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case *int64:
		if x != nil {
			return *x, true
		}
	case *int:
		if x != nil {
			return int64(*x), true
		}
	}
	return 0, false
}

func coerceDurableFloatArg(raw any) (float64, bool) {
	switch x := raw.(type) {
	case float64:
		return x, !math.IsNaN(x)
	case float32:
		f := float64(x)
		return f, !math.IsNaN(f)
	case *float64:
		if x != nil {
			return *x, !math.IsNaN(*x)
		}
	default:
		v, ok := coerceDurableIntArg(raw)
		return float64(v), ok
	}
	return 0, false
}

func (sc *directColumnarScan) bindWhereFromBuilder(wp durableExprProg, wb *durableWhereBuilder) {
	sc.whereProg = wp
	sc.whereParams = wb.params
	sc.usesFloatWhere = wb.usesFloat
	sc.whereColKinds = wb.exprKinds
	sc.whereDecs = wb.decs
	sc.whereTemporalBinds = wb.temporalBinds
	sc.whereUUIDBinds = wb.uuidBinds
	sc.whereNowBinds = wb.nowBinds
	sc.whereMaxTruncUnit = wb.maxTruncUnit
	sc.whereStrTgts = wb.strTgts
	sc.whereProbeSets = wb.probeSets
	sc.whereBitsets = wb.bitsets
	sc.whereArrays = wb.extArrays()
	sc.whereStrProbes = wb.extStrProbes()
	sc.whereMaxPrec = wb.maxI64Prec
}

func (sc *directColumnarScan) remapWhereCols(
	whereExprPhys, whereFloatPhys, whereStrPhys []int, whereBounds []durableBoundNode, scanCols []int,
) {
	if len(sc.whereArrays) > 0 {
		sc.whereCols = remapWhereArrayCols(whereExprPhys, scanCols)
	} else {
		sc.whereCols = remapIndices(whereExprPhys, scanCols)
	}
	sc.whereFloatCols = remapIndices(whereFloatPhys, scanCols)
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

func (sc *directColumnarScan) initProjCache(
	s *stmt, cSchema *query.ColumnarSchema, colKinds []typedColumnKind, scanCols, projPhys []int,
) {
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
}

func (s *stmt) directColumnarScan() *directColumnarScan {
	db := s.conn.db
	if db.closedAtomic.Load() {
		return nil
	}
	epoch := db.layoutEpoch.Load()
	if epoch == nil {
		return nil
	}
	sc := s.directColScan
	if sc == nil || sc.epoch != epoch || sc.arrayNeedsReplan || (sc.table == nil && sc.multiAgg != nil) {
		db.mu.RLock()
		prev := sc
		sc = &directColumnarScan{epoch: db.layoutEpoch.Load()}
		if prev != nil {
			sc.cache, sc.selBuf = prev.cache, prev.selBuf[:0]
		}
		if t := db.tables.get(s.tree.Select.From[0].Name); t != nil {
			sc.plan(s, t)
		}
		db.mu.RUnlock()
		s.directColScan = sc
	}
	if sc.table == nil && sc.multiAgg == nil && sc.groupBy == nil && sc.distinctOn == nil {
		return nil
	}
	return sc
}

func planDurablePointLookup(
	s *stmt, t *table, sel *sqlast.SelectStmt, cSchema *query.ColumnarSchema,
	colKinds []typedColumnKind, headers []string,
) *durableColumnarPointPlan {
	if s.computed != nil || len(sel.OrderBy) != 0 || len(sel.GroupBy) != 0 || sel.Where == nil ||
		sel.Where.Kind != sqlast.ExprCompare || sel.Where.Op != sqlast.OpEq ||
		sel.Where.Negated || sel.Where.Subquery != nil || sel.Where.RightPath != nil ||
		sel.Where.ScalarLeft != nil || sel.Where.ScalarRight != nil ||
		sel.Where.Agg != sqlast.AggNone || t.meta.Schema == nil ||
		t.meta.PrimaryKey == "" || len(t.meta.PrimaryKeys) != 0 ||
		t.meta.PrimaryKey[0] != '/' || len(headers) == 0 || len(headers) > dirtyJSONMaxProjCols {
		return nil
	}
	pkName := t.meta.PrimaryKey[1:]
	if wName, wOK := directColumn(sel.Where.Path); !wOK || wName != pkName {
		return nil
	}
	pkIdx := cSchema.IndexOf(pkName)
	if pkIdx < 0 || pkIdx >= len(cSchema.Types) {
		return nil
	}
	pkType := cSchema.Types[pkIdx]
	pkKind := typedNone
	if pkIdx < len(colKinds) {
		pkKind = colKinds[pkIdx]
	}
	if pkType != columnbatch.TypeInt64 && (pkType != columnbatch.TypeBytes || !isPlainBytewiseTextKind(pkKind)) && pkType != columnbatch.TypeBool {
		return nil
	}
	limits, lErr := t.mutationLimits()
	if lErr != nil {
		return nil
	}
	projCols, pOK := resolveDirectSelectCols(sel, cSchema, headers)
	if !pOK {
		return nil
	}
	pt := &durableColumnarPointPlan{
		pkType:      pkType,
		maxKeyBytes: limits.MaxKeyBytes,
		paramIdx:    -1,
	}
	boundOK := false
	switch sel.Where.Value.Kind {
	case sqlast.OperandParam:
		if idx, ok := resolveDirectParamIdx(s, sel.Where.Value.Ordinal); ok {
			pt.paramIdx = idx
			boundOK = true
		}
	case sqlast.OperandString:
		if pkType == columnbatch.TypeBytes {
			var keyBuf [256]byte
			if k, match, ok := appendOrderedPrimaryScalarKey(keyBuf[:0], pkType, sel.Where.Value.Text, limits.MaxKeyBytes); ok && match {
				pt.literalKey = append([]byte(nil), k...)
				boundOK = true
			}
		}
	case sqlast.OperandNumber:
		if pkType == columnbatch.TypeInt64 {
			if v, err := strconv.ParseInt(sel.Where.Value.Text, 10, 64); err == nil {
				var keyBuf [16]byte
				if k, match, ok := appendOrderedPrimaryScalarKey(keyBuf[:0], pkType, v, limits.MaxKeyBytes); ok && match {
					pt.literalKey = append([]byte(nil), k...)
					boundOK = true
				}
			}
		}
	case sqlast.OperandBool:
		if pkType == columnbatch.TypeBool {
			var keyBuf [4]byte
			if k, match, ok := appendOrderedPrimaryScalarKey(keyBuf[:0], pkType, sel.Where.Value.Bool, limits.MaxKeyBytes); ok && match {
				pt.literalKey = append([]byte(nil), k...)
				boundOK = true
			}
		}
	}
	if !boundOK || !pt.plan.bind(cSchema, "", projCols) {
		return nil
	}
	return pt
}

func (sc *directColumnarScan) planScanWhere(
	s *stmt, t *table, sel *sqlast.SelectStmt, cSchema *query.ColumnarSchema,
	colKinds []typedColumnKind, scanCols []int,
) (newScanCols, exprPhys, floatPhys, strPhys []int, bounds []durableBoundNode, ok bool) {
	if sel.Where == nil {
		return scanCols, nil, nil, nil, nil, true
	}
	wb := durableWhereBuilder{
		s:           s,
		cSchema:     cSchema,
		colKinds:    colKinds,
		scanCols:    scanCols,
		allowInSets: true,
		ext:         newDurableWhereExt(t.collection, t.meta, cSchema),
	}
	root, okW := wb.lowerWithJSONB(sel.Where)
	if !okW || !wb.extValid() {
		return nil, nil, nil, nil, nil, false
	}
	var wp durableExprProg
	if !wp.init(exprjit.Program{
		Nodes: wb.nodes, NumCols: len(wb.exprPhys),
		FilterNode: int(root), ValueNode: -1, GroupCol: -1,
		Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict,
	}) {
		return nil, nil, nil, nil, nil, false
	}
	sc.bindWhereFromBuilder(wp, &wb)
	if wb.hasArith || wb.maxI64Prec {
		bounds = wb.bounds
	}
	return wb.scanCols, wb.exprPhys, wb.floatPhys, wb.strPhys, bounds, true
}

func (sc *directColumnarScan) plan(s *stmt, t *table) {
	sc.table = nil
	sc.tableID = t.ensureSlabTableID()
	if t.meta == nil || !t.meta.Columnar || t.meta.isMaterializedView() || t.meta.Partitioning != nil ||
		t.columnarSchema == nil || len(t.columnarSchema.Columns) == 0 || s.query == nil {
		return
	}
	sel := s.tree.Select
	if len(sel.GroupBy) == 0 && len(sel.GroupByScalarExprs()) == 0 && len(sel.DistinctOnExprs()) == 0 &&
		t.collection == nil && !isDirectAggSelect(sel) {
		return
	}
	if from := &sel.From[0]; len(sel.From) != 1 || from.Query != nil || from.Lateral != nil ||
		sel.With != nil || sel.Set != nil || sel.Distinct || sel.DistinctGrouped ||
		sel.Having != nil || len(sel.Windows) != 0 ||
		sel.FetchWithTies() || sel.LockMode != 0 || sel.Correlation != nil {
		return
	}
	cSchema, headers := t.columnarSchema, s.query.Columns()
	colKinds := columnarTypedKinds(t.meta, cSchema)
	if sc.planSpecialShape(s, t, sel, cSchema, colKinds, headers) {
		return
	}
	if sel.Offset != nil || len(sel.OrderBy) > 0 {
		return
	}
	if pt := planDurablePointLookup(s, t, sel, cSchema, colKinds, headers); pt != nil {
		sc.point = pt
		sc.limit = sel.Limit
		sc.table = t.collection
		return
	}
	projPhys, scanCols, hasComputed, ok := collectScanProjCols(cSchema, sel, headers)
	if !ok {
		return
	}
	var whereExprPhys, whereFloatPhys, whereStrPhys []int
	var whereBounds []durableBoundNode
	if scanCols, whereExprPhys, whereFloatPhys, whereStrPhys, whereBounds, ok = sc.planScanWhere(s, t, sel, cSchema, colKinds, scanCols); !ok {
		return
	}
	if hasComputed {
		if scanCols, ok = sc.planProjections(s, cSchema, sel, scanCols); !ok {
			sc.whereProg.clear()
			return
		}
	}
	slices.Sort(scanCols)
	if sc.whereProg.active() {
		sc.remapWhereCols(whereExprPhys, whereFloatPhys, whereStrPhys, whereBounds, scanCols)
	}
	sc.initProjCache(s, cSchema, colKinds, scanCols, projPhys)
	sc.limit, sc.table = sel.Limit, t.collection
}

func (sc *directColumnarScan) planSpecialShape(
	s *stmt, t *table, sel *sqlast.SelectStmt, cSchema *query.ColumnarSchema,
	colKinds []typedColumnKind, headers []string,
) bool {
	if len(sel.DistinctOnExprs()) > 0 {
		if s.computed == nil && len(sel.GroupBy) == 0 && len(sel.GroupByScalarExprs()) == 0 && t.collection != nil {
			if scanCols, projPos, pkIdx, pkPos, ok := sc.planDistinctOn(s, t, cSchema, colKinds, sel, headers); ok {
				sc.cache.initPlan(s.conn.db, sc.tableID, cSchema, scanCols, projPos, pkIdx, pkPos, false)
				sc.cache.setColKinds(colKinds)
				sc.limit, sc.offset, sc.table = sel.Limit, sel.Offset, t.collection
			}
		}
		return true
	}
	if len(sel.GroupBy) > 0 || len(sel.GroupByScalarExprs()) > 0 {
		if s.computed == nil {
			if scanCols, ok := sc.planGroupBy(s, cSchema, colKinds, sel, headers); ok {
				sc.cache.initPlan(s.conn.db, sc.tableID, cSchema, scanCols, nil, 0, 0, false)
				sc.cache.setColKinds(colKinds)
				sc.limit, sc.offset, sc.table = sel.Limit, sel.Offset, t.collection
			}
		}
		return true
	}
	if isDirectAggSelect(sel) {
		if len(sel.OrderBy) == 0 && sel.Offset == nil {
			if scanCols, ok := sc.planMultiAgg(s, cSchema, colKinds, sel, headers); ok {
				sc.cache.initPlan(s.conn.db, sc.tableID, cSchema, scanCols, nil, 0, 0, false)
				sc.cache.setColKinds(colKinds)
				sc.limit, sc.table = sel.Limit, t.collection
			}
		}
		return true
	}
	if s.computed == nil && sel.Where != nil && t.collection != nil {
		if pr := planDurableColumnarPrefix(s, t, sel, cSchema, headers); pr != nil {
			sc.prefixRange = pr
			sc.limit, sc.offset, sc.table = sel.Limit, sel.Offset, t.collection
			return true
		}
	}
	if len(sel.OrderBy) > 0 {
		if s.computed == nil && sel.Limit != nil && t.collection != nil {
			if sc.planTopK(s, cSchema, sel, headers) {
				sc.limit, sc.offset, sc.table = sel.Limit, sel.Offset, t.collection
			}
		}
		return true
	}
	return false
}

func (sc *directColumnarScan) evalWhere(args []any) ([]uint32, bool) {
	if len(sc.whereArrays) > 0 || len(sc.whereStrProbes) > 0 {
		return sc.evalWhereExt(args)
	}
	cc := &sc.cache
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	if !prepareDurableEvalInputTyped(
		cc, sc.whereCols, sc.whereColKinds, sc.whereFloatCols, sc.usesFloatWhere, sc.whereMaxPrec,
		sc.whereParams, sc.whereDecs, sc.whereTemporalBinds, sc.whereUUIDBinds, sc.whereNowBinds,
		sc.whereMaxTruncUnit, sc.curNowMicros,
		sc.whereStrCols, sc.whereStrTgts, sc.whereBounds,
		&sc.boundBuf, &sc.strTargetBuf, args, in,
	) || !bindDurableInSets(sc.whereProbeSets, sc.whereBitsets, cc, args, in) {
		return nil, false
	}
	if cap(sc.selBuf) < cc.rows {
		sc.selBuf = make([]uint32, cc.rows)
	}
	in.OutIndices = sc.selBuf[:cc.rows]
	var res exprjit.EvalResult
	sc.whereProg.applyColRanges(cc, sc.whereCols)
	if err := sc.whereProg.eval(in, &res); err != nil {
		return nil, false
	}
	return sc.selBuf[:res.Count], true
}
