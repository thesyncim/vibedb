package driver

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"time"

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

func (b *durableWhereBuilder) negateIf(idx int32, ok, neg bool) (int32, bool) {
	if !ok || !neg {
		return idx, ok
	}
	return b.push(exprjit.Unary(exprjit.OpNot, idx))
}

func (b *durableWhereBuilder) lower(ex *sqlast.Expr) (int32, bool) {
	if ex == nil || ex.Subquery != nil || ex.Agg != sqlast.AggNone {
		return -1, false
	}
	if ex.Kind == sqlast.ExprScalarCompare || (ex.Kind == sqlast.ExprCompare && (ex.ScalarLeft != nil || ex.ScalarRight != nil)) {
		return b.lowerScalarCompare(ex)
	}
	switch ex.Kind {
	case sqlast.ExprConstant:
		if ex.Value.Kind != sqlast.OperandBool {
			return -1, false
		}
		var v int64
		if ex.Value.Bool {
			v = 1
		}
		idx, ok := b.push(exprjit.ConstI64(v))
		return b.negateIf(idx, ok, ex.Negated)
	case sqlast.ExprScalarTruth:
		return b.lowerScalarTruth(ex)
	case sqlast.ExprScalarIsNull:
		return b.lowerScalarIsNull(ex)
	case sqlast.ExprIn:
		return b.lowerIn(ex)
	case sqlast.ExprArrayQuant:
		return b.lowerArrayQuantParam(ex)
	case sqlast.ExprCompare:
		if phys, k, isTyped := b.typedColPhys(ex.Path); isTyped {
			if isTemporalTypedKind(k) {
				return b.lowerTemporalCompare(ex, phys, k)
			}
			if k == typedUUID {
				return b.lowerUUIDCompare(ex, phys)
			}
		}
		if phys, isBytes := b.bytesColPhys(ex.Path); isBytes {
			return b.lowerStrCompare(ex, phys)
		}
		lhs, _, colPhys, typ, ok := b.colNodeWithPhys(ex.Path)
		if !ok {
			return -1, false
		}
		if typ == columnbatch.TypeBool {
			return b.lowerBoolCompare(ex, lhs)
		}
		isF64 := typ == columnbatch.TypeFloat64
		isDec := typ == columnbatch.TypeDecimal
		op, okOp := exprCompareOp(ex.Op)
		if !okOp {
			return -1, false
		}
		if isF64 {
			op = exprjit.OpF64Eq + (op - exprjit.OpEq)
		}
		var rhs int32
		if ex.RightPath != nil {
			if isDec {
				return -1, false
			}
			var rTyp columnbatch.ColType
			if rhs, rTyp, ok = b.colNode(ex.RightPath); !ok || rTyp != typ {
				return -1, false
			}
		} else if isDec {
			if rhs, ok = b.bindDecimalOperand(&ex.Value, colPhys); !ok {
				return -1, false
			}
		} else if !isF64 && ex.Value.Kind == sqlast.OperandNumber {
			if _, err := strconv.ParseInt(ex.Value.Text, 10, 64); err != nil {
				return b.lowerInt64VsDecimalLit(lhs, op, ex.Value.Text, ex.Negated)
			} else if rhs, ok = b.operandNode(&ex.Value, false); !ok {
				return -1, false
			}
		} else if rhs, ok = b.operandNode(&ex.Value, isF64); !ok {
			return -1, false
		}
		idx, ok := b.push(exprjit.Binary(op, lhs, rhs))
		return b.negateIf(idx, ok, ex.Negated)
	case sqlast.ExprLike:
		return b.lowerStrLike(ex)
	case sqlast.ExprBetween:
		if len(ex.List) != 2 || ex.RightPath != nil {
			return -1, false
		}
		if phys, k, isTyped := b.typedColPhys(ex.Path); isTyped {
			if isTemporalTypedKind(k) {
				return b.lowerTemporalBetween(ex, phys, k)
			}
			if k == typedUUID {
				return b.lowerUUIDBetween(ex, phys)
			}
		}
		lhs, _, colPhys, typ, ok := b.colNodeWithPhys(ex.Path)
		if !ok || typ == columnbatch.TypeBool {
			return -1, false
		}
		isF64 := typ == columnbatch.TypeFloat64
		var lo, hi int32
		var ok1, ok2 bool
		if typ == columnbatch.TypeDecimal {
			lo, ok1 = b.bindDecimalOperand(&ex.List[0], colPhys)
			hi, ok2 = b.bindDecimalOperand(&ex.List[1], colPhys)
		} else {
			lo, ok1 = b.operandNode(&ex.List[0], isF64)
			hi, ok2 = b.operandNode(&ex.List[1], isF64)
		}
		if !ok1 || !ok2 {
			return -1, false
		}
		op := exprjit.OpBetween
		if isF64 {
			op = exprjit.OpF64Between
		}
		idx, ok := b.push(exprjit.Ternary(op, lhs, lo, hi))
		return b.negateIf(idx, ok, ex.Negated)
	case sqlast.ExprIsNull:
		if phys, k, isTyped := b.typedColPhys(ex.Path); isTyped {
			if isTemporalTypedKind(k) {
				return b.lowerTemporalIsNull(phys, ex.Negated)
			}
			if k == typedUUID {
				return b.lowerUUIDIsNull(phys, ex.Negated)
			}
		}
		if phys, isBytes := b.bytesColPhys(ex.Path); isBytes {
			return b.lowerStrIsNull(phys, ex.Negated)
		}
		lhs, typ, ok := b.colNode(ex.Path)
		if !ok {
			return -1, false
		}
		op := exprjit.OpIsNull
		if ex.Negated {
			op = exprjit.OpIsNotNull
		}
		if typ == columnbatch.TypeFloat64 {
			if ex.Negated {
				op = exprjit.OpF64IsNotNull
			} else {
				op = exprjit.OpF64IsNull
			}
		}
		return b.push(exprjit.Unary(op, lhs))
	case sqlast.ExprAnd, sqlast.ExprOr:
		if len(ex.Kids) == 0 {
			return -1, false
		}
		comb := exprjit.OpAnd
		if ex.Kind == sqlast.ExprOr {
			comb = exprjit.OpOr
		}
		acc := int32(-1)
		for _, kid := range ex.Kids {
			sub, ok := b.lower(kid)
			if !ok {
				return -1, false
			}
			if acc < 0 {
				acc = sub
			} else if acc, ok = b.push(exprjit.Binary(comb, acc, sub)); !ok {
				return -1, false
			}
		}
		return acc, true
	case sqlast.ExprNot:
		if len(ex.Kids) != 1 {
			return -1, false
		}
		sub, ok := b.lower(ex.Kids[0])
		return b.negateIf(sub, ok, true)
	}
	return -1, false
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
	if len(sel.DistinctOnExprs()) > 0 {
		if s.computed != nil || len(sel.GroupBy) > 0 || len(sel.GroupByScalarExprs()) > 0 || t.collection == nil {
			return
		}
		scanCols, projPos, pkIdx, pkPos, ok := sc.planDistinctOn(s, t, cSchema, colKinds, sel, headers)
		if !ok {
			return
		}
		sc.cache.initPlan(s.conn.db, sc.tableID, cSchema, scanCols, projPos, pkIdx, pkPos, false)
		sc.cache.setColKinds(colKinds)
		sc.limit, sc.offset, sc.table = sel.Limit, sel.Offset, t.collection
		return
	}
	if len(sel.GroupBy) > 0 || len(sel.GroupByScalarExprs()) > 0 {
		if s.computed != nil {
			return
		}
		scanCols, ok := sc.planGroupBy(s, cSchema, colKinds, sel, headers)
		if !ok {
			return
		}
		sc.cache.initPlan(s.conn.db, sc.tableID, cSchema, scanCols, nil, 0, 0, false)
		sc.cache.setColKinds(colKinds)
		sc.limit, sc.offset, sc.table = sel.Limit, sel.Offset, t.collection
		return
	}
	if isDirectAggSelect(sel) {
		if len(sel.OrderBy) != 0 || sel.Offset != nil {
			return
		}
		scanCols, ok := sc.planMultiAgg(s, cSchema, colKinds, sel, headers)
		if !ok {
			return
		}
		sc.cache.initPlan(s.conn.db, sc.tableID, cSchema, scanCols, nil, 0, 0, false)
		sc.cache.setColKinds(colKinds)
		sc.limit, sc.table = sel.Limit, t.collection
		return
	}
	if s.computed == nil && len(sel.DistinctOnExprs()) == 0 && len(sel.GroupByScalarExprs()) == 0 &&
		sel.Where != nil && t.collection != nil {
		if pr := planDurableColumnarPrefix(s, t, sel, cSchema, headers); pr != nil {
			sc.prefixRange = pr
			sc.limit, sc.offset, sc.table = sel.Limit, sel.Offset, t.collection
			return
		}
	}
	if len(sel.OrderBy) > 0 {
		if s.computed != nil || sel.Limit == nil || t.collection == nil {
			return
		}
		if !sc.planTopK(s, cSchema, sel, headers) {
			return
		}
		sc.limit, sc.offset, sc.table = sel.Limit, sel.Offset, t.collection
		return
	}
	if sel.Offset != nil {
		return
	}
	if s.computed == nil && len(sel.OrderBy) == 0 && len(sel.GroupBy) == 0 && sel.Where != nil &&
		sel.Where.Kind == sqlast.ExprCompare && sel.Where.Op == sqlast.OpEq &&
		!sel.Where.Negated && sel.Where.Subquery == nil && sel.Where.RightPath == nil &&
		sel.Where.ScalarLeft == nil && sel.Where.ScalarRight == nil &&
		sel.Where.Agg == sqlast.AggNone && t.meta.Schema != nil &&
		t.meta.PrimaryKey != "" && len(t.meta.PrimaryKeys) == 0 &&
		t.meta.PrimaryKey[0] == '/' && len(headers) > 0 && len(headers) <= dirtyJSONMaxProjCols {
		pkName := t.meta.PrimaryKey[1:]
		if wName, wOK := directColumn(sel.Where.Path); wOK && wName == pkName {
			pkIdx := cSchema.IndexOf(pkName)
			if pkIdx >= 0 && pkIdx < len(cSchema.Types) {
				pkType := cSchema.Types[pkIdx]
				pkKind := typedNone
				if pkIdx < len(colKinds) {
					pkKind = colKinds[pkIdx]
				}
				if pkType == columnbatch.TypeInt64 || (pkType == columnbatch.TypeBytes && isPlainBytewiseTextKind(pkKind)) || pkType == columnbatch.TypeBool {
					if limits, lErr := t.mutationLimits(); lErr == nil {
						projCols, pOK := resolveDirectSelectCols(sel, cSchema, headers)
						if pOK {
							pt := &durableColumnarPointPlan{
								pkType:      pkType,
								maxKeyBytes: limits.MaxKeyBytes,
								paramIdx:    -1,
							}
							boundOK := false
							if sel.Where.Value.Kind == sqlast.OperandParam {
								if idx, ok := resolveDirectParamIdx(s, sel.Where.Value.Ordinal); ok {
									pt.paramIdx = idx
									boundOK = true
								}
							} else if sel.Where.Value.Kind == sqlast.OperandString && pkType == columnbatch.TypeBytes {
								var keyBuf [256]byte
								if k, match, ok := appendOrderedPrimaryScalarKey(keyBuf[:0], pkType, sel.Where.Value.Text, limits.MaxKeyBytes); ok && match {
									pt.literalKey = append([]byte(nil), k...)
									boundOK = true
								}
							} else if sel.Where.Value.Kind == sqlast.OperandNumber && pkType == columnbatch.TypeInt64 {
								if v, err := strconv.ParseInt(sel.Where.Value.Text, 10, 64); err == nil {
									var keyBuf [16]byte
									if k, match, ok := appendOrderedPrimaryScalarKey(keyBuf[:0], pkType, v, limits.MaxKeyBytes); ok && match {
										pt.literalKey = append([]byte(nil), k...)
										boundOK = true
									}
								}
							} else if sel.Where.Value.Kind == sqlast.OperandBool && pkType == columnbatch.TypeBool {
								var keyBuf [4]byte
								if k, match, ok := appendOrderedPrimaryScalarKey(keyBuf[:0], pkType, sel.Where.Value.Bool, limits.MaxKeyBytes); ok && match {
									pt.literalKey = append([]byte(nil), k...)
									boundOK = true
								}
							}
							if boundOK && pt.plan.bind(cSchema, "", projCols) {
								sc.point = pt
								sc.limit = sel.Limit
								sc.table = t.collection
								return
							}
						}
					}
				}
			}
		}
	}
	var projPhys, scanCols []int
	hasComputed := false
	for _, c := range sel.Columns {
		if c.Window != nil || c.Agg != sqlast.AggNone {
			return
		}
		if c.Scalar != nil {
			hasComputed = true
			projPhys = append(projPhys, -1)
			continue
		}
		if c.Path == nil {
			return
		}
		if len(c.Path.Segments) == 0 {
			if len(sel.Columns) != 1 || len(headers) != len(cSchema.Columns) {
				return
			}
			for i, name := range cSchema.Columns {
				if headers[i] != name || i >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[i]) {
					return
				}
				projPhys, scanCols = append(projPhys, i), append(scanCols, i)
			}
			break
		}
		name, ok := directColumn(c.Path)
		idx := cSchema.IndexOf(name)
		if !ok || idx < 0 || idx >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[idx]) {
			return
		}
		projPhys = append(projPhys, idx)
		if !slices.Contains(scanCols, idx) {
			scanCols = append(scanCols, idx)
		}
	}
	if len(projPhys) == 0 || len(projPhys) > dirtyJSONMaxProjCols || len(projPhys) != len(headers) {
		return
	}
	var whereExprPhys, whereFloatPhys, whereStrPhys []int
	var whereBounds []durableBoundNode
	if sel.Where != nil {
		wb := durableWhereBuilder{
			s:           s,
			cSchema:     cSchema,
			colKinds:    colKinds,
			scanCols:    scanCols,
			allowInSets: true,
			ext:         newDurableWhereExt(t.collection, t.meta, cSchema),
		}
		root, ok := wb.lowerWithJSONB(sel.Where)
		if !ok || !wb.extValid() {
			return
		}
		var wp durableExprProg
		if !wp.init(exprjit.Program{
			Nodes: wb.nodes, NumCols: len(wb.exprPhys),
			FilterNode: int(root), ValueNode: -1, GroupCol: -1,
			Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict,
		}) {
			return
		}
		scanCols = wb.scanCols
		whereExprPhys, whereFloatPhys, whereStrPhys = wb.exprPhys, wb.floatPhys, wb.strPhys
		sc.whereProg, sc.whereParams, sc.usesFloatWhere = wp, wb.params, wb.usesFloat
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
		if wb.hasArith || wb.maxI64Prec {
			whereBounds = wb.bounds
		}
	}
	if hasComputed {
		var ok bool
		if scanCols, ok = sc.planProjections(s, cSchema, sel, scanCols); !ok {
			sc.whereProg.clear()
			return
		}
	}
	slices.Sort(scanCols)
	if sc.whereProg.active() {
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
	sc.limit, sc.table = sel.Limit, t.collection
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

func validateDurableColumnarWireShape(colOIDs []int32, formats []int16) (anyFallible, hasNumeric, ok bool) {
	width := len(colOIDs)
	if width == 0 || width > 1664 || (len(formats) != 0 && len(formats) != 1 && len(formats) != width) || 2+4*width > pgDirectMaxDataRowBytes {
		return false, false, false
	}
	for i := range width {
		f := pgDirectFormatFor(formats, i)
		if f != 0 && f != 1 {
			return false, false, false
		}
		switch colOIDs[i] {
		case pgDirectOIDBool, pgDirectOIDInt8, pgDirectOIDFloat8,
			pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName:
		case pgDirectOIDUUID:
			if f == 1 {
				anyFallible = true
			}
		case pgDirectOIDInt2, pgDirectOIDInt4, pgDirectOIDJSON:
			anyFallible = true
		case pgDirectOIDNumeric:
			if f != 0 {
				return false, true, false
			}
			anyFallible = true
			hasNumeric = true
		case pgDirectOIDDate:
			if f != 0 {
				return false, true, false
			}
			hasNumeric = true
		case pgDirectOIDTimestamp, pgDirectOIDTimestamptz:
			if f == 1 {
				anyFallible = true
			}
			hasNumeric = true
		default:
			return false, false, false
		}
	}
	return anyFallible, hasNumeric, true
}

func (p *Prepared) checkDurableColumnarIdleSelect(
	ctx context.Context, colOIDs []int32, formats []int16, nArgs int,
) (anyFallible, ok bool, err error) {
	var hasNumeric bool
	anyFallible, hasNumeric, ok = validateDurableColumnarWireShape(colOIDs, formats)
	if !ok {
		return false, false, nil
	}
	s, c := p.statement, p.session.conn
	if !hasNumeric && s.computed == nil {
		return p.checkDirectDurableIdleSelect(ctx, colOIDs, formats, nArgs, false)
	}
	if !s.directIdleEligible || c.db == nil || c.tx != nil || c.inExplicitTransaction() || c.clock.depth != 0 ||
		c.pointExecution() != nil || s.outputProcedure() != nil ||
		c.exec.Options.Graph != nil ||
		(c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() != 0) {
		return false, false, nil
	}
	if (s.computed != nil && !computedAllTemporalFoldable(s.computed)) || nArgs != s.NumInput() {
		return false, false, nil
	}
	if c.usable(ctx) != nil || c.open || s.checkRBAC() != nil {
		return false, false, nil
	}
	if err = contextCheckpoint(ctx); err != nil {
		return anyFallible, false, err
	}
	return anyFallible, true, nil
}

func (p *Prepared) writeDurableColumnarDirectPGv3(
	ctx context.Context, dst []byte, colOIDs []int32, formats []int16, args []any, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	anyFallible, ok, cerr := p.checkDurableColumnarIdleSelect(ctx, colOIDs, formats, len(args))
	if cerr != nil {
		return dst, 0, true, cerr
	}
	if !ok {
		return dst, 0, false, nil
	}
	s := p.statement
	baseLen := len(dst)
	for attempt := range 2 {
		sc := s.directColumnarScan()
		if sc == nil {
			return dst[:baseLen], 0, false, nil
		}
		out, n, handled, werr := p.execDurableColumnarScan(ctx, s, sc, dst[:baseLen], colOIDs, formats, args, anyFallible, flush)
		if handled || werr != nil || attempt == 1 || !sc.arrayNeedsReplan {
			return out, n, handled, werr
		}
	}
	return dst[:baseLen], 0, false, nil
}

func (p *Prepared) execDurableColumnarScan(
	ctx context.Context, s *stmt, sc *directColumnarScan, dst []byte, colOIDs []int32, formats []int16, args []any,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	if sc.distinctOn != nil {
		if len(sc.distinctOn.nowBinds) > 0 {
			sc.curNowMicros = resolveDurableNowMicros(ctx, p.session.conn)
		}
		return sc.execDistinctOn(ctx, dst, colOIDs, formats, args, anyFallible, flush)
	}
	if sc.groupBy != nil {
		if len(sc.groupBy.nowBinds) > 0 {
			sc.curNowMicros = resolveDurableNowMicros(ctx, p.session.conn)
		}
		return sc.execGroupBy(ctx, dst, colOIDs, formats, args, anyFallible, flush)
	}
	if sc.multiAgg != nil {
		if len(colOIDs) != len(sc.multiAgg.aggSpecs) {
			return dst, 0, false, nil
		}
		if sc.limit != nil {
			lim, okL := resolveDurableIntArg(s, sc.limit, args)
			if !okL || lim < 0 {
				return dst, 0, false, nil
			}
			if lim == 0 {
				return dst, 0, true, nil
			}
		}
		if len(sc.multiAgg.nowBinds) > 0 {
			sc.curNowMicros = resolveDurableNowMicros(ctx, p.session.conn)
		}
		out, n, handled := sc.execMultiAgg(dst, colOIDs, formats, args)
		return out, n, handled, nil
	}
	if sc.prefixRange != nil {
		return sc.execPrefixRange(ctx, dst, colOIDs, formats, s, args, anyFallible, flush)
	}
	if sc.topK != nil {
		return sc.execTopK(ctx, dst, colOIDs, formats, args, anyFallible, flush)
	}
	if pt := sc.point; pt != nil {
		if len(colOIDs) != len(pt.plan.projPos) {
			return dst, 0, false, nil
		}
		if sc.limit != nil {
			lim, okL := resolveDurableIntArg(s, sc.limit, args)
			if !okL || lim < 0 {
				return dst, 0, false, nil
			}
			if lim == 0 {
				return dst, 0, true, nil
			}
		}
		var keyBuf [256]byte
		var key []byte
		if pt.paramIdx >= 0 {
			if pt.paramIdx >= len(args) {
				return dst, 0, false, nil
			}
			var match, keyOK bool
			key, match, keyOK = appendOrderedPrimaryScalarKey(keyBuf[:0], pt.pkType, args[pt.paramIdx], pt.maxKeyBytes)
			if !keyOK {
				return dst, 0, false, nil
			}
			if !match {
				return dst, 0, true, nil
			}
		} else {
			key = pt.literalKey
		}
		status, pErr := pt.plan.lookup(sc.table, key)
		if pErr != nil {
			return dst, 0, false, nil
		}
		switch status {
		case durable.PointAbsent:
			return dst, 0, true, nil
		case durable.PointHit:
			out, encOK := appendColumnarBatchRowPGv3(dst, &pt.plan.batch, pt.plan.projPos, colOIDs, formats)
			if !encOK {
				return dst, 0, false, nil
			}
			return out, 1, true, nil
		default:
			return dst, 0, false, nil
		}
	}
	if len(colOIDs) != len(sc.cache.projPos) {
		return dst, 0, false, nil
	}
	var ok bool
	lim := int64(-1)
	if sc.limit != nil {
		if lim, ok = resolveDurableIntArg(s, sc.limit, args); !ok || lim < 0 {
			return dst, 0, false, nil
		}
		if lim == 0 {
			return dst, 0, true, nil
		}
	}
	cc := &sc.cache
	if !cc.ensureCols(sc.table, false) {
		return dst, 0, false, nil
	}
	if cc.rows == 0 {
		return dst, 0, true, nil
	}
	var sel []uint32
	totalRows := cc.rows
	if sc.whereProg.active() {
		if len(sc.whereNowBinds) > 0 {
			sc.curNowMicros = resolveDurableNowMicros(ctx, p.session.conn)
		}
		if sel, ok = sc.evalWhere(args); !ok {
			return dst, 0, false, nil
		}
		totalRows = len(sel)
	}
	if lim >= 0 && int64(totalRows) > lim {
		totalRows = int(lim)
		if sel != nil {
			sel = sel[:totalRows]
		}
	}
	if totalRows == 0 {
		return dst, 0, true, nil
	}
	projRows := cc.rows
	if sel == nil {
		projRows = totalRows
	}
	if len(sc.projs) > 0 && !sc.evalProjections(args, colOIDs, projRows) {
		return dst, 0, false, nil
	}

	baseLen := len(dst)
	if out, n, handled, err := cc.streamWireBinary(ctx, dst, baseLen, totalRows, sel, colOIDs, formats, flush); handled || err != nil {
		return out, n, handled, err
	}
	flushedAny := false
	out := dst[:baseLen]
	if rowMax, okText := cc.allInt8TextMeta(colOIDs, formats); okText && sel == nil {
		width := len(colOIDs)
		for k := range totalRows {
			if k&1023 == 0 {
				if err := contextCheckpoint(ctx); err != nil {
					return out[:0], int64(k), true, err
				}
			}
			out = cc.appendInt8TextRow(out, k, width, rowMax)
			var stop bool
			var fErr error
			if out, _, _, stop, fErr = maybeFlushPGDirect(out, baseLen, k+1, anyFallible, &flushedAny, flush); stop {
				if fErr != nil {
					return out[:0], int64(k + 1), true, fErr
				}
				return out, 0, false, nil
			}
		}
		return out, int64(totalRows), true, nil
	}
	for k := range totalRows {
		if k&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return out[:0], int64(k), true, err
			}
		}
		row := k
		if sel != nil {
			row = int(sel[k])
		}
		rowStart := len(out)
		var okR bool
		if out, okR = cc.appendRow(out, row, colOIDs, formats); !okR {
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
	return out, int64(totalRows), true, nil
}

func resolveDurableNowMicros(ctx context.Context, c *conn) int64 {
	if clock, ok := query.ContextClock(ctx); ok && clock.Transaction != 0 {
		return clock.Transaction
	}
	if c.clock.external && c.exec.Options.Clock.Transaction != 0 {
		return c.exec.Options.Clock.Transaction
	}
	return time.Now().UnixMicro()
}

func (c *directColumnarCache) streamWireBinary(
	ctx context.Context, dst []byte, baseLen, totalRows int, sel []uint32,
	colOIDs []int32, formats []int16, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	wb, specs, anyNulls, ok := c.wireBinaryMeta(colOIDs, formats)
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	fixedOnly := wb.Plan().FixedWidthOnly()
	maxRow := int(wb.Plan().MaxRowBytes())
	specSlice := specs[:len(colOIDs)]
	if flush == nil {
		need, maxSingle, okSz := c.wireBinaryNeedBytes(wb, specSlice, 0, totalRows, sel)
		if !okSz || need > pgDirectMaxDataRowBytes || maxSingle > pgDirectMaxDataRowBytes {
			return dst[:baseLen], 0, false, nil
		}
		if out, n, okW := c.encodeWireBinaryWithMeta(dst, baseLen, 0, totalRows, sel, wb, specSlice, anyNulls, need, 0); okW {
			return out, n, true, nil
		}
		return dst[:baseLen], 0, false, nil
	}
	chunkRows := 256 // multiple of 64 for zero-copy null-bitset slicing
	if fixedOnly {
		chunkRows = max(1, (pgDirectFlushAt-1)/maxRow)
		if sel == nil && anyNulls {
			chunkRows &^= 63
		}
	}
	if chunkRows == 0 {
		return dst[:baseLen], 0, false, nil
	}
	out := dst
	flushedAny := false
	for pos := 0; pos < totalRows; pos += chunkRows {
		if err := contextCheckpoint(ctx); err != nil {
			return out[:0], int64(pos), true, err
		}
		end := min(pos+chunkRows, totalRows)
		var chunkSel []uint32
		if sel != nil {
			chunkSel = sel[pos:end]
		}
		chunkBytes := (end - pos) * maxRow
		if !fixedOnly {
			var maxSingle int
			var okSz bool
			chunkBytes, maxSingle, okSz = c.wireBinaryNeedBytes(wb, specSlice, pos, end, chunkSel)
			if !okSz || maxSingle > pgDirectMaxDataRowBytes {
				if flushedAny {
					return out[:0], int64(pos), true, errColumnarWireFailed
				}
				return dst[:baseLen], 0, false, nil
			}
		}
		if len(out) > 0 && len(out)+chunkBytes > pgDirectFlushThreshold {
			if err := flush(out); err != nil {
				return out[:0], int64(pos), true, err
			}
			flushedAny, out = true, out[:0]
		}
		var okW bool
		if out, _, okW = c.encodeWireBinaryWithMeta(out, len(out), pos, end, chunkSel, wb, specSlice, anyNulls, chunkBytes, 0); !okW {
			if flushedAny {
				return out[:0], int64(pos), true, errColumnarWireFailed
			}
			return dst[:baseLen], 0, false, nil
		}
		if len(out) >= pgDirectFlushAt {
			if err := flush(out); err != nil {
				return out[:0], int64(end), true, err
			}
			flushedAny, out = true, out[:0]
		}
	}
	return out, int64(totalRows), true, nil
}
