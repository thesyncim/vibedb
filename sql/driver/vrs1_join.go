package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"sync"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	vrs1JoinMaxTables           = 4
	vrs1JoinMaxDenseSpan        = 1 << 20 // 4 MiB max per dense PK int32 lookup table
	vrs1JoinMaxDenseFactor      = 4
	vrs1JoinMaxCollapseDimRows  = 262144
	vrs1JoinDimCacheMaxEntries  = 64
	vrs1JoinFactCacheMaxEntries = 16
	vrs1JoinHashMul             = uint64(0x9e3779b97f4a7c15)
	vrs1AdaptivePilotRows       = 512
	vrs1SemiFilterMinDimRows    = 64
)

var vrs1AdaptiveMorselPool = sync.Pool{
	New: func() any { return &query.AdaptiveMorselScratch{} },
}

type vrs1JoinTableSpec struct {
	tableName string
	joinLeft  int // table index in [0, i) for i >= 1; -1 for driving table 0
	leftCol   int // column ordinal in tables[joinLeft]
	rightCol  int // column ordinal in tables[i]
}

type vrs1JoinPred struct {
	tbl  int
	pred vrs1Pred
}

type vrs1JoinAggOutput struct {
	agg     sqlast.AggKind // AggNone means the GROUP BY key
	tbl     int            // table index; -1 for COUNT(*)
	col     int            // column ordinal; -1 for COUNT(*)
	colKind durable.TypedColumnKind
	isTime  bool
}

type vrs1JoinPlan struct {
	numTables  int
	tables     [vrs1JoinMaxTables]vrs1JoinTableSpec
	outHeaders []string

	preds       []vrs1JoinPred
	hasDimParam bool

	hasGroupBy  bool
	groupTbl    int
	groupCol    int
	groupKind   durable.TypedColumnKind
	groupIsTime bool

	aggOutputs []vrs1JoinAggOutput

	hasOrder        bool
	orderOutputOrd  int
	orderDesc       bool
	orderNullsFirst bool

	hasLimit bool
	limitOp  sqlast.Operand

	collapseEligible bool // fact(0) -> dim1(1) -> optional dims(2..), all aggs on fact or COUNT(*), static dim preds
}

type stmtVRS1JoinCache struct {
	metas    [vrs1JoinMaxTables]*tableMeta
	schemas  [vrs1JoinMaxTables]*durable.TypedTupleSchema
	pkCols   [vrs1JoinMaxTables]int
	colNames [vrs1JoinMaxTables][]string
	plan     vrs1JoinPlan
	eligible bool

	// Single-goroutine stmt-local cache of immutable dimension lookup tables,
	// optional fact projected columns, and optional snowflake collapse mapping.
	// Verified by pointer equality on the immutable *durable.TableVRS1Index handles.
	dimTables    [vrs1JoinMaxTables]*vrs1DimTable
	collapse     *vrs1CollapsedDims
	collapseIdxs [vrs1JoinMaxTables]*durable.TableVRS1Index
}

func (s *stmt) matchVRS1JoinQuery(
	metas [vrs1JoinMaxTables]*tableMeta,
	schemas [vrs1JoinMaxTables]*durable.TypedTupleSchema,
	colNames [vrs1JoinMaxTables][]string,
	numTables int,
) (vrs1JoinPlan, bool) {
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil {
		return vrs1JoinPlan{}, false
	}
	sel := s.tree.Select
	if sel.With != nil || sel.Distinct || sel.DistinctGrouped ||
		sel.Having != nil || len(sel.Windows) != 0 ||
		len(sel.OrderBy) > 1 || sel.Offset != nil ||
		sel.Set != nil || sel.LockMode != 0 || sel.Correlation != nil {
		return vrs1JoinPlan{}, false
	}
	if len(sel.Columns) == 0 || len(sel.GroupBy) > 1 || len(sel.From) != numTables || numTables < 2 || numTables > vrs1JoinMaxTables {
		return vrs1JoinPlan{}, false
	}

	plan := vrs1JoinPlan{
		numTables:      numTables,
		groupTbl:       -1,
		groupCol:       -1,
		orderOutputOrd: -1,
	}
	plan.tables[0] = vrs1JoinTableSpec{
		tableName: sel.From[0].Name,
		joinLeft:  -1,
		leftCol:   -1,
		rightCol:  -1,
	}
	for i := 1; i < numTables; i++ {
		fr := sel.From[i]
		if fr.Kind != sqlast.RelationTable || fr.Query != nil || fr.Join != sqlast.JoinInner {
			return vrs1JoinPlan{}, false
		}
		if fr.On == nil || fr.On.Residual || len(fr.On.Keys) != 1 {
			return vrs1JoinPlan{}, false
		}
		jk := fr.On.Keys[0]
		if jk.Left == nil || jk.Right == nil {
			return vrs1JoinPlan{}, false
		}
		leftSrc := jk.Left.Source
		rightSrc := jk.Right.Source
		if leftSrc < 0 || leftSrc >= i || rightSrc != i {
			return vrs1JoinPlan{}, false
		}
		leftCol, okL := vrs1FindColumn(colNames[leftSrc], jk.Left)
		rightCol, okR := vrs1FindColumn(colNames[rightSrc], jk.Right)
		if !okL || !okR {
			return vrs1JoinPlan{}, false
		}
		lk, errL := schemas[leftSrc].ColumnKind(leftCol)
		rk, errR := schemas[rightSrc].ColumnKind(rightCol)
		if errL != nil || errR != nil || lk != durable.TypedColInt64 || rk != durable.TypedColInt64 {
			return vrs1JoinPlan{}, false
		}
		if vrs1ColumnIsTemporal(metas[leftSrc], leftCol) || vrs1ColumnIsTemporal(metas[rightSrc], rightCol) {
			return vrs1JoinPlan{}, false
		}
		plan.tables[i] = vrs1JoinTableSpec{
			tableName: fr.Name,
			joinLeft:  leftSrc,
			leftCol:   leftCol,
			rightCol:  rightCol,
		}
	}

	// WHERE predicates (conjunctive AND across any joined table).
	if sel.Where != nil {
		addJoinPred := func(e *sqlast.Expr) bool {
			if e == nil || e.Path == nil || e.Path.Source < 0 || e.Path.Source >= numTables {
				return false
			}
			tblIdx := e.Path.Source
			compiled, ok := vrs1CompileOnePred(e, metas[tblIdx], schemas[tblIdx], colNames[tblIdx])
			if !ok {
				return false
			}
			if tblIdx > 0 && vrs1PredHasParam(compiled) {
				plan.hasDimParam = true
			}
			plan.preds = append(plan.preds, vrs1JoinPred{tbl: tblIdx, pred: compiled})
			return true
		}
		if sel.Where.Kind == sqlast.ExprAnd {
			if len(sel.Where.Kids) == 0 || len(sel.Where.Kids) > 32 {
				return vrs1JoinPlan{}, false
			}
			plan.preds = make([]vrs1JoinPred, 0, len(sel.Where.Kids))
			for _, e := range sel.Where.Kids {
				if !addJoinPred(e) {
					return vrs1JoinPlan{}, false
				}
			}
		} else {
			plan.preds = make([]vrs1JoinPred, 0, 1)
			if !addJoinPred(sel.Where) {
				return vrs1JoinPlan{}, false
			}
		}
	}

	if sel.Limit != nil {
		plan.hasLimit = true
		plan.limitOp = *sel.Limit
	}

	// GROUP BY.
	if len(sel.GroupBy) == 1 {
		gp := sel.GroupBy[0]
		if gp == nil || gp.Source < 0 || gp.Source >= numTables {
			return vrs1JoinPlan{}, false
		}
		gc, found := vrs1FindColumn(colNames[gp.Source], gp)
		if !found {
			return vrs1JoinPlan{}, false
		}
		gk, err := schemas[gp.Source].ColumnKind(gc)
		if err != nil {
			return vrs1JoinPlan{}, false
		}
		plan.hasGroupBy = true
		plan.groupTbl = gp.Source
		plan.groupCol = gc
		plan.groupKind = gk
		plan.groupIsTime = vrs1ColumnIsTemporal(metas[gp.Source], gc)
	}

	// SELECT list (require aggregate/grouped query shape).
	hasAgg := plan.hasGroupBy
	allAggsOnFact := true
	plan.aggOutputs = make([]vrs1JoinAggOutput, len(sel.Columns))
	for i, rc := range sel.Columns {
		if rc.AggDistinct || rc.AggFilter != nil || rc.Window != nil || rc.Scalar != nil {
			return vrs1JoinPlan{}, false
		}
		if rc.Agg == sqlast.AggNone {
			if !plan.hasGroupBy || rc.Path == nil || rc.Path.Source != plan.groupTbl {
				return vrs1JoinPlan{}, false
			}
			col, found := vrs1FindColumn(colNames[plan.groupTbl], rc.Path)
			if !found || col != plan.groupCol {
				return vrs1JoinPlan{}, false
			}
			plan.aggOutputs[i] = vrs1JoinAggOutput{
				agg:     sqlast.AggNone,
				tbl:     plan.groupTbl,
				col:     col,
				colKind: plan.groupKind,
				isTime:  plan.groupIsTime,
			}
			continue
		}
		hasAgg = true
		switch rc.Agg {
		case sqlast.AggCount:
			if rc.Path == nil {
				plan.aggOutputs[i] = vrs1JoinAggOutput{agg: sqlast.AggCount, tbl: -1, col: -1}
				continue
			}
			if rc.Path.Source < 0 || rc.Path.Source >= numTables {
				return vrs1JoinPlan{}, false
			}
			col, found := vrs1FindColumn(colNames[rc.Path.Source], rc.Path)
			if !found {
				return vrs1JoinPlan{}, false
			}
			kind, err := schemas[rc.Path.Source].ColumnKind(col)
			if err != nil {
				return vrs1JoinPlan{}, false
			}
			if rc.Path.Source != 0 {
				allAggsOnFact = false
			}
			plan.aggOutputs[i] = vrs1JoinAggOutput{agg: sqlast.AggCount, tbl: rc.Path.Source, col: col, colKind: kind}
		case sqlast.AggSum, sqlast.AggAvg:
			if rc.Path == nil || rc.Path.Source < 0 || rc.Path.Source >= numTables {
				return vrs1JoinPlan{}, false
			}
			col, found := vrs1FindColumn(colNames[rc.Path.Source], rc.Path)
			if !found {
				return vrs1JoinPlan{}, false
			}
			kind, err := schemas[rc.Path.Source].ColumnKind(col)
			if err != nil || (kind != durable.TypedColInt64 && kind != durable.TypedColFloat64) {
				return vrs1JoinPlan{}, false
			}
			if rc.Path.Source != 0 {
				allAggsOnFact = false
			}
			plan.aggOutputs[i] = vrs1JoinAggOutput{agg: rc.Agg, tbl: rc.Path.Source, col: col, colKind: kind}
		case sqlast.AggMin, sqlast.AggMax:
			if rc.Path == nil || rc.Path.Source < 0 || rc.Path.Source >= numTables {
				return vrs1JoinPlan{}, false
			}
			col, found := vrs1FindColumn(colNames[rc.Path.Source], rc.Path)
			if !found || vrs1ColumnIsTemporal(metas[rc.Path.Source], col) {
				return vrs1JoinPlan{}, false
			}
			kind, err := schemas[rc.Path.Source].ColumnKind(col)
			if err != nil {
				return vrs1JoinPlan{}, false
			}
			if rc.Path.Source != 0 {
				allAggsOnFact = false
			}
			plan.aggOutputs[i] = vrs1JoinAggOutput{agg: rc.Agg, tbl: rc.Path.Source, col: col, colKind: kind}
		default:
			return vrs1JoinPlan{}, false
		}
	}
	if !hasAgg {
		return vrs1JoinPlan{}, false
	}

	plan.outHeaders = s.query.Columns()
	if len(plan.outHeaders) != len(plan.aggOutputs) {
		return vrs1JoinPlan{}, false
	}

	// ORDER BY.
	if len(sel.OrderBy) == 1 {
		if !plan.hasGroupBy {
			return vrs1JoinPlan{}, false
		}
		term := sel.OrderBy[0]
		if term.Scalar != nil {
			return vrs1JoinPlan{}, false
		}
		ord := -1
		if term.Output > 0 {
			if term.Output > len(plan.aggOutputs) {
				return vrs1JoinPlan{}, false
			}
			ord = term.Output - 1
		} else {
			if term.Path == nil || term.Path.Source != plan.groupTbl {
				return vrs1JoinPlan{}, false
			}
			col, found := vrs1FindColumn(colNames[plan.groupTbl], term.Path)
			if !found || col != plan.groupCol {
				return vrs1JoinPlan{}, false
			}
			for i, ao := range plan.aggOutputs {
				if ao.agg == sqlast.AggNone {
					ord = i
					break
				}
			}
			if ord < 0 {
				return vrs1JoinPlan{}, false
			}
		}
		if plan.aggOutputs[ord].agg == sqlast.AggNone && plan.groupIsTime {
			return vrs1JoinPlan{}, false
		}
		plan.hasOrder = true
		plan.orderOutputOrd = ord
		plan.orderDesc = term.Desc
		plan.orderNullsFirst = (term.Desc && term.Nulls != sqlast.WindowNullsLast) || (!term.Desc && term.Nulls == sqlast.WindowNullsFirst)
	}

	// Check snowflake collapse eligibility:
	// GROUP BY on a dim table (>= 1), every agg on fact (0) or COUNT(*),
	// no parameterized dim predicates, and all dims 2..n-1 chain onto dims >= 1.
	collapseOK := plan.hasGroupBy && plan.groupTbl >= 1 && allAggsOnFact && !plan.hasDimParam
	if collapseOK {
		for t := 2; t < numTables; t++ {
			if plan.tables[t].joinLeft < 1 {
				collapseOK = false
				break
			}
		}
	}
	plan.collapseEligible = collapseOK
	return plan, true
}

func (s *stmt) tryExecVRS1JoinQuery(ctx context.Context, args []any) (sqldriver.Rows, bool, error) {
	if s.query == nil || s.conn == nil || s.conn.db == nil || s.conn.pointRead != nil ||
		s.conn.tx != nil || s.conn.inExplicitTransaction() || s.conn.clock.depth != 0 ||
		s.mutationCTE || s.mutation != nil || s.explain || s.referencesGraph ||
		s.tempOp || s.hasTempDep || s.portal != nil || s.outputProcedure() != nil ||
		s.views != nil || s.conn.exec.Options.Graph != nil ||
		(s.conn.db.wasmFuncs != nil && s.conn.db.wasmFuncs.Count() != 0) {
		return nil, false, nil
	}
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil {
		return nil, false, nil
	}
	sel := s.tree.Select
	numTables := len(sel.From)
	if numTables < 2 || numTables > vrs1JoinMaxTables {
		return nil, false, nil
	}
	for i := 0; i < numTables; i++ {
		if sel.From[i].Kind != sqlast.RelationTable || sel.From[i].Query != nil {
			return nil, false, nil
		}
		if i > 0 && sel.From[i].Join != sqlast.JoinInner {
			return nil, false, nil
		}
	}

	c := s.conn
	var cols [vrs1JoinMaxTables]*durable.Table
	var metas [vrs1JoinMaxTables]*tableMeta
	var idxs [vrs1JoinMaxTables]*durable.TableVRS1Index
	var deltas [vrs1JoinMaxTables]*durable.VRS1DeltaOverlay
	var needBuild [vrs1JoinMaxTables]bool
	anyBig := false
	anyMissing := false

	c.db.mu.RLock()
	for i := 0; i < numTables; i++ {
		t := c.db.tables[sel.From[i].Name]
		if t == nil || t.collection == nil || t.meta == nil || t.meta.isUnpopulatedMatView() || t.meta.isMaterializedView() {
			c.db.mu.RUnlock()
			return nil, false, nil
		}
		cols[i] = t.collection
		metas[i] = t.meta
		var live bool
		idxs[i], deltas[i], live = t.collection.AttachedVRS1LiveWithDelta()
		if t.collection.Len() >= vrs1AutoBuildMinRows {
			anyBig = true
		}
		if !live {
			if !c.copiesColumns(t.meta) {
				c.db.mu.RUnlock()
				return nil, false, nil
			}
			needBuild[i] = true
			anyMissing = true
		}
	}
	c.db.mu.RUnlock()

	if anyMissing && !anyBig {
		return nil, false, nil
	}

	jc := s.vrs1JoinCache
	metaMatch := jc != nil && jc.plan.numTables == numTables
	if metaMatch {
		for i := 0; i < numTables; i++ {
			if jc.metas[i] != metas[i] {
				metaMatch = false
				break
			}
		}
	}
	if metaMatch {
		if !jc.eligible {
			return nil, false, nil
		}
	} else {
		var schemas [vrs1JoinMaxTables]*durable.TypedTupleSchema
		var pkCols [vrs1JoinMaxTables]int
		var colNames [vrs1JoinMaxTables][]string
		for i := 0; i < numTables; i++ {
			sc, pk, names, ok := compileTableVRS1Schema(metas[i])
			if !ok {
				s.vrs1JoinCache = &stmtVRS1JoinCache{metas: metas, eligible: false, plan: vrs1JoinPlan{numTables: numTables}}
				return nil, false, nil
			}
			schemas[i] = sc
			pkCols[i] = pk
			colNames[i] = names
		}
		plan, matched := s.matchVRS1JoinQuery(metas, schemas, colNames, numTables)
		if !matched {
			s.vrs1JoinCache = &stmtVRS1JoinCache{metas: metas, eligible: false, plan: vrs1JoinPlan{numTables: numTables}}
			return nil, false, nil
		}
		jc = &stmtVRS1JoinCache{
			metas:    metas,
			schemas:  schemas,
			pkCols:   pkCols,
			colNames: colNames,
			plan:     plan,
			eligible: true,
		}
		s.vrs1JoinCache = jc
	}

	// Identical validation & RBAC contract as queryRows.
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		clear(args)
		return nil, true, err
	}
	args, err := s.completeArgs(args)
	if err != nil {
		clear(args)
		return nil, true, err
	}
	if err := c.usable(ctx); err != nil {
		clear(args)
		return nil, true, err
	}
	if c.open {
		clear(args)
		return nil, true, errCursorOpen()
	}
	if err := s.checkRBAC(); err != nil {
		clear(args)
		return nil, true, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		clear(args)
		return nil, true, err
	}

	// Auto-build VRS1 for any missing joined table when at least one table qualifies.
	for i := 0; i < numTables; i++ {
		if !needBuild[i] {
			continue
		}
		var err error
		if idxs[i], deltas[i], err = cols[i].BuildVRS1(jc.schemas[i], jc.pkCols[i]); err != nil {
			return nil, false, nil
		}
	}

	plan := jc.plan
	var limit int64 = -1
	if plan.hasLimit {
		if vrs1OperandIsNull(plan.limitOp, args) {
			limit = -1
		} else {
			lv, ok := extractVRS1Int64Operand(plan.limitOp, args)
			if !ok || lv < 0 {
				return nil, false, nil
			}
			limit = lv
		}
	}

	// Acquire / validate immutable fact column cache & dimension lookup tables.
	fc := getOrBuildVRS1FactCache(idxs[0])
	var dimTables [vrs1JoinMaxTables]*vrs1DimTable
	for i := 1; i < numTables; i++ {
		dt := jc.dimTables[i]
		if dt == nil || dt.owner != idxs[i] || dt.keyCol != plan.tables[i].rightCol {
			built, err := getOrBuildVRS1DimTable(idxs[i], plan.tables[i].rightCol)
			if err != nil {
				return nil, false, nil
			}
			jc.dimTables[i] = built
			dt = built
		}
		if dt.delta != deltas[i] {
			if base, err := getOrBuildVRS1DimTable(idxs[i], plan.tables[i].rightCol); err != nil {
				return nil, false, nil
			} else if deltas[i] == nil {
				dt = base
			} else if dt, err = base.withDelta(deltas[i]); err != nil {
				return nil, false, nil
			}
			jc.dimTables[i] = dt
		}
		if dt.duplicate {
			// Non-unique dim key -> exact standard executor preserves multiplicity.
			return nil, false, nil
		}
		dimTables[i] = dt
	}

	r := vrs1JoinRowsPool.Get().(*vrs1JoinRows)
	r.reset(c, s, plan)
	r.factCache = fc
	if r.factDelta = deltas[0]; r.factDelta != nil {
		r.factDead = r.factDelta.AppendDead(r.factDeadBuf[:0], idxs[0].RowCount)
		if r.factDead != nil {
			r.factDeadBuf = r.factDead
		}
	}

	// Bind predicates using caller arguments.
	r.boundPreds = r.boundPreds[:0]
	r.inI64 = r.inI64[:0]
	r.inF64 = r.inF64[:0]
	r.inBol = r.inBol[:0]
	r.inStr = r.inStr[:0]
	alwaysNone := false
	for _, jp := range plan.preds {
		bp, ok, none := bindVRS1JoinPred(jp.pred, args, r)
		if !ok {
			r.releaseToPool()
			return nil, false, nil
		}
		if none {
			alwaysNone = true
		}
		r.boundPreds = append(r.boundPreds, vrs1BoundJoinPred{tbl: jp.tbl, pred: bp})
	}

	// Handle zero-row short-circuit cleanly.
	if alwaysNone || (plan.hasLimit && limit == 0) {
		clear(args)
		if !plan.hasGroupBy && !(plan.hasLimit && limit == 0) {
			r.allocSingleEmptyGroup()
		}
		r.finishOrder(limit)
		c.open = true
		return r, true, nil
	}

	handled := false
	if plan.collapseEligible {
		cd := jc.collapse
		cdOK := cd != nil
		for i := 1; i < numTables; i++ {
			cdOK = cdOK && deltas[i] == nil
		}
		if cdOK {
			for i := 1; i < numTables; i++ {
				if jc.collapseIdxs[i] != idxs[i] {
					cdOK = false
					break
				}
			}
		}
		if !cdOK {
			var builtOK bool
			cd, builtOK, err = buildVRS1CollapsedDims(&plan, dimTables)
			if err != nil {
				r.releaseToPool()
				return nil, false, nil
			}
			if builtOK {
				jc.collapse = cd
				for i := 1; i < numTables; i++ {
					jc.collapseIdxs[i] = idxs[i]
				}
			} else {
				cd = nil
			}
		}
		if cd != nil {
			handled, err = r.execCollapsed(idxs[0], &plan, cd, limit)
		}
	}
	if !handled && err == nil {
		handled, err = r.execGeneral(idxs, dimTables, &plan, limit)
	}
	if err != nil || !handled {
		r.releaseToPool()
		return nil, false, nil
	}

	clear(args)
	c.open = true
	return r, true, nil
}
