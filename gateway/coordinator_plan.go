package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/distribution"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

type coordinatorSourcePlan struct {
	tables        []string
	dispatch      *plan
	explanation   Explanation
	joinPlan      *queryplanner.JoinTreePlan
	liveColumns   map[string][]string
	fullyFiltered map[string]bool
}

// planCoordinator is shared by execution and EXPLAIN. Every physical source is
// routed from its complete consumer domain before any shard is contacted.
func (e *Executor) planCoordinator(ctx context.Context, snap *Snapshot, q Query, prepared *PreparedPlan, profile Profile, args []any) (*coordinatorSourcePlan, error) {
	tables := coordinatorPhysicalTables(prepared.statement.Select)
	groups := make(map[distribution.DistributionName][]int)
	var distributions []distribution.DistributionName
	for i, table := range tables {
		placement, _, _, ok := snap.plannerTableFor(table)
		if !ok {
			return nil, &PlanError{Table: table, Reason: "no placement in pinned catalog generation", cause: ErrTableNotPlaced}
		}
		if _, ok := groups[placement.Distribution]; !ok {
			distributions = append(distributions, placement.Distribution)
		}
		groups[placement.Distribution] = append(groups[placement.Distribution], i)
	}
	constraints, err := coordinatorConstraints(snap, prepared.statement.Select, args)
	if err != nil {
		return nil, err
	}
	// Check equivalence-class contradictions across inner-joined tables
	// (e.g. a.k = 'x' AND b.k = 'y' AND a.k = b.k => empty result, 0 shards).
	if coordinatorEquivContradictory(prepared.statement.Select, args) {
		for _, table := range tables {
			if c, ok := constraints[table]; ok {
				for i := range c {
					c[i] = distribution.EmptyDomain()
				}
			}
		}
	}
	localFilters, fullyFiltered := coordinatorLocalSourceFiltersWithStatus(prepared.statement.Select, args)
	liveCols := coordinatorLiveColumns(prepared.statement.Select)
	all := &plan{generation: snap.Generation()}
	var description strings.Builder
	description.WriteString("CoordinatorQuery (shared SQL engine; bounded source materialization)")
	var joinPlanPtr *queryplanner.JoinTreePlan
	if jp, ok := optimizeCoordinatorJoinPlan(snap, prepared.statement.Select, profile); ok && jp.Root != nil {
		joinPlanPtr = &jp
		leaves := jp.Root.Leaves()
		orderNames := make([]string, 0, len(leaves))
		for _, idx := range leaves {
			if idx >= 0 && idx < len(prepared.statement.Select.From) {
				name := prepared.statement.Select.From[idx].Alias
				if name == "" {
					name = prepared.statement.Select.From[idx].Name
				}
				orderNames = append(orderNames, name)
			}
		}
		fmt.Fprintf(&description, "\n  JoinPlan algorithm=%s est_rows=%.1f strategy=%s pairs=%d order=[%s]",
			jp.Algorithm, jp.Root.EstimatedRows, jp.Root.Strategy, jp.CsgCmpPairs, strings.Join(orderNames, ","))
	}
	scanReadCut := q.ReadCut
	scanReadCutPinned := q.ReadCutPinned
	if profile.ReadPolicy == shardservice.ReadStale && (!scanReadCutPinned || scanReadCut.IsEmpty()) {
		var cutErr error
		if scanReadCut, cutErr = profile.staleReadCut(e.hlcClock(), q.ReadCut); cutErr != nil {
			return nil, cutErr
		}
		scanReadCutPinned = true
	}
	var explanation Explanation
	available := 0
	for _, name := range distributions {
		byShard := make(map[distribution.ShardID]int)
		countedManifest := false
		for _, index := range groups[name] {
			scan := Query{
				SQL:           `SELECT "$doc" FROM ` + quoteSQLIdentifier(tables[index]),
				Class:         q.Class,
				ReadCut:       scanReadCut,
				ReadCutPinned: scanReadCutPinned,
				ReadAsOf:      q.ReadAsOf,
			}
			scanPrepared, prepareErr := snap.Prepare(ctx, scan.SQL)
			if prepareErr != nil {
				return nil, prepareErr
			}
			bound, bindErr := scanPrepared.Bind(nil)
			if bindErr != nil {
				return nil, bindErr
			}
			bound.constraints = constraints[tables[index]]
			routed, routeErr := e.routeContext(ctx, snap, &scan, bound, profile)
			if routeErr != nil {
				return nil, routeErr
			}
			if !countedManifest {
				available += bound.manifest.ShardCount()
				countedManifest = true
			}
			if routed.scatter > all.scatter {
				all.scatter = routed.scatter
			}
			fragment, projectedCols, isProjected := coordinatorSourceFragment(tables[index], index, liveCols)
			if isProjected {
				fmt.Fprintf(&description, "\n  Source %q distribution=%q shards=%d/%d route=%s reason=%s projection=[%s]", tables[index], name, len(routed.calls), bound.manifest.ShardCount(), routed.kind, routed.scatter, strings.Join(projectedCols, ","))
			} else {
				fmt.Fprintf(&description, "\n  Source %q distribution=%q shards=%d/%d route=%s reason=%s projection=*", tables[index], name, len(routed.calls), bound.manifest.ShardCount(), routed.kind, routed.scatter)
			}
			explanation.Cost = explanation.Cost.Plus(routed.physical.Cost)
			explanation.Planning.PlanNodes += routed.planning.PlanNodes
			placement, _, _, _ := snap.plannerTableFor(tables[index])
			filter, params := coordinatorSourceFilter(placement.Columns, bound.constraints)
			if lf, ok := localFilters[tables[index]]; ok && lf.sql != "" {
				if filter == "" {
					filter = " WHERE " + lf.sql
				} else {
					filter += " AND " + lf.sql
				}
				params = append(params, lf.params...)
			}
			fragment += filter
			for _, call := range routed.calls {
				fmt.Fprintf(&description, "\n    Shard %q allocation=%d epoch=%d", call.target.Shard, call.target.AllocationGeneration, call.target.OwnershipEpoch)
				if prior, exists := byShard[call.target.Shard]; exists {
					all.calls[prior].req.SQL += " UNION ALL " + fragment
					all.calls[prior].req.Params = append(all.calls[prior].req.Params, params...)
					// Each relation can route via a different subset of keys.
					// The common snapshot must fence their complete union.
					// The existing call already owns the full shard access scope.
					continue
				}
				call.req.SQL = fragment
				call.req.Params = append([]shardservice.Param(nil), params...)
				call.req.PrimaryKeyRead = shardservice.PrimaryKeyReadRequest{}
				// Full shard scopes remain a conservative fence for the combined
				// relation scan, including unbound placement ordinals.
				call.req.BucketBits, call.req.AccessScopes = wholeShardAccessScope(bound.manifest, call.target, bound.spec.EffectiveBucketBits())
				byShard[call.target.Shard] = len(all.calls)
				all.calls = append(all.calls, call)
			}
		}
	}

	switch {
	case len(all.calls) == 0:
		all.kind, all.scatter = distribution.RouteEmpty, ScatterNone
	case len(all.calls) == 1:
		all.kind, all.scatter = distribution.RouteSingle, ScatterNone
	case len(all.calls) == available || all.scatter != ScatterNone:
		all.kind = distribution.RouteScatter
		if all.scatter == ScatterNone {
			all.scatter = ScatterAllShards
		}
	default:
		all.kind = distribution.RouteTargeted
	}
	if all.kind == distribution.RouteScatter && profile.Policy.Admission == distribution.AdmissionTargetedOnly {
		return nil, distribution.ErrScatterRejected
	}
	limits := distribution.NewRoutePolicy(profile.Policy.Admission, profile.Policy.Limits).Limits
	if len(all.calls) > limits.MaxTargetShards {
		return nil, &distribution.TargetLimitError{Limit: limits.MaxTargetShards, Count: len(all.calls)}
	}
	explanation.PhysicalPlan = description.String()
	explanation.PlanFingerprint = fmt.Sprintf("%x", sha256.Sum256([]byte(q.SQL+"\x00"+explanation.PhysicalPlan)))
	explanation.RouteKind, explanation.ScatterReason = all.kind, all.scatter
	explanation.Shards, explanation.Generation = len(all.calls), snap.Generation()
	explanation.Planning.PlanNodes++
	return &coordinatorSourcePlan{
		tables:        tables,
		dispatch:      all,
		explanation:   explanation,
		joinPlan:      joinPlanPtr,
		liveColumns:   liveCols,
		fullyFiltered: fullyFiltered,
	}, nil
}

func (e *Executor) explainCoordinator(ctx context.Context, snap *Snapshot, q Query, prepared *PreparedPlan, profile Profile, args []any) (*Explanation, error) {
	types, err := postgresQueryParameterTypes(q.ParamTypes, prepared.params)
	if err != nil {
		return nil, err
	}
	compiled, err := query.PrepareParsedStatementWithParameterTypes(q.SQL, prepared.statement.Select, types)
	if err != nil {
		return nil, err
	}
	compiled.Release()
	if err := sqldriver.ValidateSQLPathComparisonDomains(q.SQL, prepared.statement.Select, snap.declaredSQLPathDomain); err != nil {
		return nil, err
	}
	sourcePlan, err := e.planCoordinator(ctx, snap, q, prepared, profile, args)
	if err != nil {
		return nil, err
	}
	return &sourcePlan.explanation, nil
}

// coordinatorSourceFilter emits necessary key predicates for source rows. Only
// top-level pointer fields are translated: nested array/object pointer spelling
// needs a separate semantic proof. Shard routing still uses every ordinal.
func coordinatorSourceFilter(columns []string, domains distribution.BoundConstraints) (string, []shardservice.Param) {
	var b strings.Builder
	var params []shardservice.Param
	for i, pointer := range columns {
		if i >= len(domains) || domains[i].Kind != distribution.DomainFinite || len(domains[i].Values) == 0 || !strings.HasPrefix(pointer, "/") || strings.Contains(pointer[1:], "/") {
			continue
		}
		field := strings.ReplaceAll(strings.ReplaceAll(pointer[1:], "~1", "/"), "~0", "~")
		if b.Len() == 0 {
			b.WriteString(" WHERE ")
		} else {
			b.WriteString(" AND ")
		}
		b.WriteString(quoteSQLIdentifier(field))
		b.WriteString(" IN (")
		for j, value := range domains[i].Values {
			if j != 0 {
				b.WriteByte(',')
			}
			b.WriteByte('?')
			if text, ok := value.StringValue(); ok {
				params = append(params, shardservice.StringParam(text))
			} else if number, ok := value.NumberSpelling(); ok {
				params = append(params, shardservice.NumberParam(number))
			}
		}
		b.WriteByte(')')
	}
	return b.String(), params
}

type coordinatorLocalFilter struct {
	sql    string
	params []shardservice.Param
}

// coordinatorEquivContradictory uses planner.EquivClasses to detect
// unsatisfiable conjunctive equality chains across INNER-joined sources
// (e.g. a.k = 1 AND b.k = 2 AND a.k = b.k).
func coordinatorEquivContradictory(stmt *sqlast.SelectStmt, args []any) bool {
	if stmt == nil || stmt.Set != nil || stmt.With != nil || stmt.Correlation != nil || len(stmt.From) == 0 {
		return false
	}
	// Only safe when all joins are INNER / CROSS and there is no outer join
	// or HAVING COUNT(*)=0 style empty-group survival.
	if stmt.Having != nil || len(stmt.GroupBy) == 0 && coordinatorSelectHasAggregate(stmt) {
		return false
	}
	for i := 1; i < len(stmt.From); i++ {
		if stmt.From[i].Join != sqlast.JoinInner && stmt.From[i].Join != sqlast.JoinCross {
			return false
		}
	}
	eq := queryplanner.NewEquivClasses()
	colIDs := make(map[string]queryplanner.ColumnID)
	nextID := queryplanner.ColumnID(1)
	internCol := func(path *sqlast.PathExpr) (queryplanner.ColumnID, bool) {
		if path == nil || path.MergedUsing != 0 || len(path.Segments) == 0 {
			return 0, false
		}
		key := strconv.Itoa(path.Source) + ":" + string(path.AppendPointer(nil))
		if id, ok := colIDs[key]; ok {
			return id, true
		}
		id := nextID
		nextID++
		colIDs[key] = id
		return id, true
	}
	for i := 1; i < len(stmt.From); i++ {
		if stmt.From[i].On == nil {
			continue
		}
		for _, k := range stmt.From[i].On.Keys {
			l, okL := internCol(k.Left)
			r, okR := internCol(k.Right)
			if okL && okR {
				eq.AddEquality(l, r)
			}
		}
	}
	var walk func(*sqlast.Expr)
	walk = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				walk(kid)
			}
			return
		}
		if key, val, ok := sqlast.NullSafeEqualityPathOperand(e); ok {
			if val.Kind == sqlast.OperandNull {
				return
			}
			id, ok := internCol(key)
			if !ok {
				return
			}
			if valJSON, ok := operandCanonicalJSON(val, args); ok {
				eq.AddConstant(id, valJSON)
			}
			return
		}
		if e.Kind != sqlast.ExprCompare || e.Op != sqlast.OpEq || e.Negated || e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil {
			return
		}
		if e.RightPath != nil {
			l, okL := internCol(e.Path)
			r, okR := internCol(e.RightPath)
			if okL && okR {
				eq.AddEquality(l, r)
			}
			return
		}
		id, ok := internCol(e.Path)
		if !ok {
			return
		}
		if valJSON, ok := operandCanonicalJSON(e.Value, args); ok {
			eq.AddConstant(id, valJSON)
		}
	}
	walk(stmt.Where)
	return eq.Contradictory()
}

func coordinatorSelectHasAggregate(stmt *sqlast.SelectStmt) bool {
	if stmt == nil {
		return false
	}
	for _, c := range stmt.Columns {
		if c.Agg != sqlast.AggNone {
			return true
		}
	}
	return false
}

func operandCanonicalJSON(op sqlast.Operand, args []any) (string, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		s, err := queryplanner.CanonicalStatisticString(op.Text)
		return s, err == nil
	case sqlast.OperandNumber:
		s, err := queryplanner.CanonicalScalarJSON(op.Text)
		return s, err == nil && s != "null"
	case sqlast.OperandBool:
		if op.Bool {
			return "true", true
		}
		return "false", true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return "", false
		}
		switch v := args[op.Ordinal].(type) {
		case string:
			s, err := queryplanner.CanonicalStatisticString(v)
			return s, err == nil
		case *string:
			if v == nil {
				return "", false
			}
			s, err := queryplanner.CanonicalStatisticString(*v)
			return s, err == nil
		case []byte:
			encoded, err := queryplanner.AppendCanonicalStatisticStringBytes(nil, v)
			return string(encoded), err == nil
		case bool:
			if v {
				return "true", true
			}
			return "false", true
		case *bool:
			if v == nil {
				return "", false
			}
			if *v {
				return "true", true
			}
			return "false", true
		case query.Number:
			s, err := queryplanner.CanonicalScalarJSON(string(v))
			return s, err == nil && s != "null"
		case *query.Number:
			if v == nil {
				return "", false
			}
			s, err := queryplanner.CanonicalScalarJSON(string(*v))
			return s, err == nil && s != "null"
		case vibejson.RawValue:
			encoded, err := queryplanner.AppendCanonicalScalarJSON(nil, v.Src)
			if err != nil || bytes.Equal(encoded, []byte("null")) {
				return "", false
			}
			return string(encoded), true
		case int:
			s, err := queryplanner.CanonicalScalarJSON(strconv.Itoa(v))
			return s, err == nil
		case int8:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatInt(int64(v), 10))
			return s, err == nil
		case int16:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatInt(int64(v), 10))
			return s, err == nil
		case int32:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatInt(int64(v), 10))
			return s, err == nil
		case int64:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatInt(v, 10))
			return s, err == nil
		case *int64:
			if v == nil {
				return "", false
			}
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatInt(*v, 10))
			return s, err == nil
		case uint:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatUint(uint64(v), 10))
			return s, err == nil
		case uint8:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatUint(uint64(v), 10))
			return s, err == nil
		case uint16:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatUint(uint64(v), 10))
			return s, err == nil
		case uint32:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatUint(uint64(v), 10))
			return s, err == nil
		case uint64:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatUint(v, 10))
			return s, err == nil
		case float32:
			f := float64(v)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return "", false
			}
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatFloat(f, 'g', -1, 32))
			return s, err == nil
		case float64:
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return "", false
			}
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatFloat(v, 'g', -1, 64))
			return s, err == nil
		case *float64:
			if v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) {
				return "", false
			}
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatFloat(*v, 'g', -1, 64))
			return s, err == nil
		}
	}
	return "", false
}

// coordinatorCountTableRefs counts every physical table reference across
// the entire SelectStmt graph, including nested subqueries in WHERE, HAVING,
// SELECT scalar/window/FILTER expressions, JOIN ON, ORDER BY, GROUP BY scalars,
// CTEs, derived tables, and UNION/set branches.
func coordinatorCountTableRefs(root *sqlast.SelectStmt) map[string]int {
	counts := make(map[string]int)
	seen := make(map[*sqlast.SelectStmt]bool)
	var walkSelect func(*sqlast.SelectStmt)
	var walkSet func(*sqlast.SetExpr)
	var walkExpr func(*sqlast.Expr)
	var walkScalar func(*sqlast.ScalarExpr)
	var walkWindowSpec func(sqlast.WindowSpec)

	walkScalar = func(s *sqlast.ScalarExpr) {
		if s == nil {
			return
		}
		walkScalar(s.Left)
		walkScalar(s.Right)
		walkScalar(s.Else)
		for _, arm := range s.Whens {
			walkExpr(arm.Predicate)
			walkScalar(arm.Match)
			walkScalar(arm.Result)
		}
	}
	walkWindowSpec = func(spec sqlast.WindowSpec) {
		for _, p := range spec.PartitionScalars {
			walkScalar(p)
		}
		for _, o := range spec.OrderBy {
			walkScalar(o.Scalar)
		}
	}
	walkExpr = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		walkSelect(e.Subquery)
		walkScalar(e.ScalarLeft)
		walkScalar(e.ScalarRight)
		for _, kid := range e.Kids {
			walkExpr(kid)
		}
	}
	walkSet = func(e *sqlast.SetExpr) {
		if e == nil {
			return
		}
		walkSelect(e.Select)
		walkSelect(e.First)
		if e.Table != nil {
			ref := e.Table.Ref
			if ref.Kind == sqlast.RelationTable {
				counts[ref.Name]++
			} else {
				walkSelect(ref.Query)
			}
		}
		walkSet(e.Left)
		walkSet(e.Right)
		walkSet(e.Child)
	}
	walkSelect = func(s *sqlast.SelectStmt) {
		if s == nil || seen[s] {
			return
		}
		seen[s] = true
		if s.With != nil {
			for _, cte := range s.With.CTEs {
				walkSelect(cte.Query)
			}
		}
		if s.Set != nil {
			walkSet(s.Set.Root)
			return
		}
		for _, ref := range s.From {
			if ref.Kind == sqlast.RelationTable {
				counts[ref.Name]++
			} else {
				walkSelect(ref.Query)
			}
			if ref.On != nil {
				walkExpr(ref.On.Expr)
			}
		}
		walkExpr(s.Where)
		walkExpr(s.Having)
		for _, c := range s.Columns {
			walkScalar(c.Scalar)
			walkExpr(c.AggFilter)
			for _, o := range c.AggOrder {
				walkScalar(o.Scalar)
			}
			if c.Window != nil {
				walkScalar(c.Window.ArgumentScalar)
				walkWindowSpec(c.Window.Spec)
			}
		}
		for _, w := range s.Windows {
			walkWindowSpec(w.Spec)
		}
		for _, o := range s.OrderBy {
			walkScalar(o.Scalar)
		}
		for _, gs := range s.GroupByScalarExprs() {
			walkScalar(gs)
		}
	}
	walkSelect(root)
	return counts
}

// coordinatorLocalSourceFilters extracts provably safe single-table conjunctive
// local predicates (including range, inequality, IN, IS NULL / IS NOT NULL, and
// equivalence-class / directional LEFT JOIN constant equalities) for direct
// shard pushdown. Tables that appear more than once anywhere in the statement
// (including self-joins and nested subqueries), sit on the nullable side of an
// outer join, or participate in CTEs/set ops/correlations are conservatively
// skipped.
func coordinatorLocalSourceFilters(stmt *sqlast.SelectStmt, args []any) map[string]coordinatorLocalFilter {
	filters, _ := coordinatorLocalSourceFiltersWithStatus(stmt, args)
	return filters
}

func coordinatorLocalSourceFiltersWithStatus(stmt *sqlast.SelectStmt, args []any) (map[string]coordinatorLocalFilter, map[string]bool) {
	if stmt == nil || stmt.Set != nil || stmt.With != nil || stmt.Correlation != nil || stmt.Where == nil || len(stmt.From) == 0 {
		return nil, nil
	}
	// Count occurrences of every physical table across the entire statement
	// (including nested subqueries) and identify outer-nullable sources.
	tableCount := coordinatorCountTableRefs(stmt)
	nullable := make([]bool, len(stmt.From))
	hasRightOrFull := false
	for i, ref := range stmt.From {
		if ref.Kind != sqlast.RelationTable || ref.Query != nil {
			return nil, nil
		}
		if i > 0 {
			switch ref.Join {
			case sqlast.JoinLeft:
				nullable[i] = true
			case sqlast.JoinRight:
				hasRightOrFull = true
				for prev := 0; prev < i; prev++ {
					nullable[prev] = true
				}
			case sqlast.JoinFull:
				hasRightOrFull = true
				for prev := 0; prev <= i; prev++ {
					nullable[prev] = true
				}
			}
		}
	}

	type builder struct {
		clauses []string
		params  []shardservice.Param
	}
	type eqKey struct {
		table string
		col   string
		kind  shardservice.ParamKind
		text  string
		bval  bool
	}
	type srcCol struct {
		src int
		col string
	}
	byTable := make(map[string]*builder)
	seenEq := make(map[eqKey]bool)
	propagatedConsts := make(map[srcCol]shardservice.Param)
	hasPushedDirect := make([]bool, len(stmt.From))
	unpushedLocal := make([]bool, len(stmt.From))

	addClause := func(table, clause string, params []shardservice.Param) {
		b, ok := byTable[table]
		if !ok {
			b = &builder{}
			byTable[table] = b
		}
		b.clauses = append(b.clauses, clause)
		b.params = append(b.params, params...)
	}
	addEqConst := func(src int, colKey string, param shardservice.Param, recordDirect bool) {
		if src < 0 || src >= len(stmt.From) || !isSafeProjectedColumnName(colKey) {
			return
		}
		table := stmt.From[src].Name
		if tableCount[table] != 1 {
			return
		}
		ek := eqKey{
			table: table,
			col:   colKey,
			kind:  param.Kind,
			text:  string(param.Bytes),
			bval:  param.Bool,
		}
		if seenEq[ek] {
			return
		}
		seenEq[ek] = true
		addClause(table, quoteSQLIdentifier(colKey)+" = ?", []shardservice.Param{param})
		if recordDirect {
			hasPushedDirect[src] = true
		}
	}

	markUnpushed := func(e *sqlast.Expr) {
		if s, ok := coordinatorExprSingleSource(e, len(stmt.From)); ok {
			unpushedLocal[s] = true
		}
	}

	var visit func(*sqlast.Expr)
	visit = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				visit(kid)
			}
			return
		}
		if e.Path == nil || e.Path.MergedUsing != 0 || len(e.Path.Segments) != 1 || e.Path.Segments[0].IsIndex ||
			e.RightPath != nil || e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil {
			markUnpushed(e)
			return
		}
		src := e.Path.Source
		if src < 0 || src >= len(stmt.From) || nullable[src] {
			markUnpushed(e)
			return
		}
		colKey := e.Path.Segments[0].Key
		if !isSafeProjectedColumnName(colKey) {
			markUnpushed(e)
			return
		}
		table := stmt.From[src].Name
		if tableCount[table] != 1 {
			markUnpushed(e)
			return
		}
		col := quoteSQLIdentifier(colKey)
		var clause string
		var params []shardservice.Param

		switch e.Kind {
		case sqlast.ExprCompare:
			if e.Negated {
				markUnpushed(e)
				return
			}
			opSQL, ok := sqlCmpOpText(e.Op)
			if !ok {
				markUnpushed(e)
				return
			}
			param, ok := operandToShardParam(e.Value, args)
			if !ok {
				markUnpushed(e)
				return
			}
			if e.Op == sqlast.OpEq {
				propagatedConsts[srcCol{src: src, col: colKey}] = param
				addEqConst(src, colKey, param, true)
				return
			}
			clause = col + " " + opSQL + " ?"
			params = []shardservice.Param{param}
		case sqlast.ExprIsNull:
			if e.Negated {
				clause = col + " IS NOT NULL"
			} else {
				clause = col + " IS NULL"
			}
		case sqlast.ExprIn:
			if e.Negated || len(e.List) == 0 {
				markUnpushed(e)
				return
			}
			var sb strings.Builder
			sb.WriteString(col)
			sb.WriteString(" IN (")
			for i, item := range e.List {
				param, ok := operandToShardParam(item, args)
				if !ok {
					markUnpushed(e)
					return
				}
				if i > 0 {
					sb.WriteByte(',')
				}
				sb.WriteByte('?')
				params = append(params, param)
			}
			sb.WriteByte(')')
			clause = sb.String()
		default:
			markUnpushed(e)
			return
		}
		addClause(table, clause, params)
		hasPushedDirect[src] = true
	}
	visit(stmt.Where)

	// Propagate conjunctive constant equalities across INNER equijoins (via
	// EquivClasses) and directionally across LEFT JOIN ON keys (from preserved
	// non-nullable left inputs to right inputs when no RIGHT/FULL join follows).
	if len(stmt.From) > 1 {
		implied := coordinatorImpliedConstantPredicates(stmt, []coordinatorPredicate{{expr: stmt.Where, base: 0}}, args)
		for _, ic := range implied {
			e := ic.expr
			if e == nil || e.Path == nil || e.Path.MergedUsing != 0 ||
				len(e.Path.Segments) != 1 || e.Path.Segments[0].IsIndex {
				continue
			}
			src := e.Path.Source
			if src < 0 || src >= len(stmt.From) || nullable[src] {
				continue
			}
			param, ok := operandToShardParam(e.Value, args)
			if !ok {
				continue
			}
			colKey := e.Path.Segments[0].Key
			propagatedConsts[srcCol{src: src, col: colKey}] = param
			addEqConst(src, colKey, param, false)
		}
		if !hasRightOrFull && len(propagatedConsts) > 0 {
			for i := 1; i < len(stmt.From); i++ {
				ref := stmt.From[i]
				if (ref.Join != sqlast.JoinInner && ref.Join != sqlast.JoinLeft) || ref.On == nil {
					continue
				}
				for _, k := range ref.On.Keys {
					if k.Left == nil || k.Right == nil ||
						k.Left.MergedUsing != 0 || k.Right.MergedUsing != 0 ||
						len(k.Left.Segments) != 1 || len(k.Right.Segments) != 1 ||
						k.Left.Segments[0].IsIndex || k.Right.Segments[0].IsIndex {
						continue
					}
					if param, ok := propagatedConsts[srcCol{src: k.Left.Source, col: k.Left.Segments[0].Key}]; ok {
						rCol := k.Right.Segments[0].Key
						propagatedConsts[srcCol{src: k.Right.Source, col: rCol}] = param
						addEqConst(k.Right.Source, rCol, param, false)
					}
				}
			}
		}
	}

	if len(byTable) == 0 {
		return nil, nil
	}
	out := make(map[string]coordinatorLocalFilter, len(byTable))
	for table, b := range byTable {
		out[table] = coordinatorLocalFilter{
			sql:    strings.Join(b.clauses, " AND "),
			params: b.params,
		}
	}
	var fullyFiltered map[string]bool
	for i, ref := range stmt.From {
		if !nullable[i] && tableCount[ref.Name] == 1 && hasPushedDirect[i] && !unpushedLocal[i] {
			if fullyFiltered == nil {
				fullyFiltered = make(map[string]bool)
			}
			fullyFiltered[ref.Name] = true
		}
	}
	return out, fullyFiltered
}

// coordinatorExprSingleSource reports whether e references paths from exactly
// one FROM source (and contains no subqueries).
func coordinatorExprSingleSource(e *sqlast.Expr, numSources int) (int, bool) {
	if e == nil || numSources <= 0 {
		return -1, false
	}
	found := -1
	valid := true
	var walkExpr func(*sqlast.Expr)
	var walkScalar func(*sqlast.ScalarExpr)
	notePath := func(p *sqlast.PathExpr) {
		if p == nil || !valid {
			return
		}
		if p.MergedUsing != 0 || p.Source < 0 || p.Source >= numSources {
			valid = false
			return
		}
		if found == -1 {
			found = p.Source
		} else if found != p.Source {
			valid = false
		}
	}
	walkScalar = func(s *sqlast.ScalarExpr) {
		if s == nil || !valid {
			return
		}
		notePath(s.Path)
		walkScalar(s.Left)
		walkScalar(s.Right)
		walkScalar(s.Else)
		for _, arm := range s.Whens {
			walkExpr(arm.Predicate)
			walkScalar(arm.Match)
			walkScalar(arm.Result)
		}
	}
	walkExpr = func(x *sqlast.Expr) {
		if x == nil || !valid {
			return
		}
		if x.Subquery != nil {
			valid = false
			return
		}
		notePath(x.Path)
		notePath(x.RightPath)
		walkScalar(x.ScalarLeft)
		walkScalar(x.ScalarRight)
		for _, kid := range x.Kids {
			walkExpr(kid)
		}
	}
	walkExpr(e)
	if !valid || found < 0 {
		return -1, false
	}
	return found, true
}

func sqlCmpOpText(op sqlast.CmpOp) (string, bool) {
	switch op {
	case sqlast.OpEq:
		return "=", true
	case sqlast.OpNe:
		return "!=", true
	case sqlast.OpLt:
		return "<", true
	case sqlast.OpLe:
		return "<=", true
	case sqlast.OpGt:
		return ">", true
	case sqlast.OpGe:
		return ">=", true
	default:
		return "", false
	}
}

func operandToShardParam(op sqlast.Operand, args []any) (shardservice.Param, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		return shardservice.StringParam(op.Text), true
	case sqlast.OperandNumber:
		return shardservice.NumberParam(op.Text), true
	case sqlast.OperandBool:
		return shardservice.BoolParam(op.Bool), true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return shardservice.Param{}, false
		}
		switch v := args[op.Ordinal].(type) {
		case string:
			return shardservice.StringParam(v), true
		case *string:
			if v == nil {
				return shardservice.Param{}, false
			}
			return shardservice.StringParam(*v), true
		case []byte:
			return shardservice.StringParam(string(v)), true
		case bool:
			return shardservice.BoolParam(v), true
		case *bool:
			if v == nil {
				return shardservice.Param{}, false
			}
			return shardservice.BoolParam(*v), true
		case query.Number:
			raw := vibejson.RawValue{Src: byteview.Bytes(string(v))}
			spelling, ok := raw.NumberBytes()
			if !ok {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(string(spelling)), true
		case *query.Number:
			if v == nil {
				return shardservice.Param{}, false
			}
			raw := vibejson.RawValue{Src: byteview.Bytes(string(*v))}
			spelling, ok := raw.NumberBytes()
			if !ok {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(string(spelling)), true
		case vibejson.RawValue:
			if spelling, ok := v.NumberBytes(); ok {
				return shardservice.NumberParam(string(spelling)), true
			}
			canonical, err := queryplanner.AppendCanonicalScalarJSON(nil, v.Src)
			if err != nil {
				return shardservice.Param{}, false
			}
			switch {
			case bytes.Equal(canonical, []byte("true")):
				return shardservice.BoolParam(true), true
			case bytes.Equal(canonical, []byte("false")):
				return shardservice.BoolParam(false), true
			case len(canonical) >= 2 && canonical[0] == '"':
				var text string
				if err := vibejson.Unmarshal(canonical, &text); err == nil {
					return shardservice.StringParam(text), true
				}
			}
		case int:
			return shardservice.NumberParam(strconv.Itoa(v)), true
		case int8:
			return shardservice.NumberParam(strconv.FormatInt(int64(v), 10)), true
		case int16:
			return shardservice.NumberParam(strconv.FormatInt(int64(v), 10)), true
		case int32:
			return shardservice.NumberParam(strconv.FormatInt(int64(v), 10)), true
		case int64:
			return shardservice.NumberParam(strconv.FormatInt(v, 10)), true
		case *int64:
			if v == nil {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(strconv.FormatInt(*v, 10)), true
		case uint:
			return shardservice.NumberParam(strconv.FormatUint(uint64(v), 10)), true
		case uint8:
			return shardservice.NumberParam(strconv.FormatUint(uint64(v), 10)), true
		case uint16:
			return shardservice.NumberParam(strconv.FormatUint(uint64(v), 10)), true
		case uint32:
			return shardservice.NumberParam(strconv.FormatUint(uint64(v), 10)), true
		case uint64:
			return shardservice.NumberParam(strconv.FormatUint(v, 10)), true
		case float32:
			f := float64(v)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(strconv.FormatFloat(f, 'g', -1, 32)), true
		case float64:
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(strconv.FormatFloat(v, 'g', -1, 64)), true
		case *float64:
			if v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(strconv.FormatFloat(*v, 'g', -1, 64)), true
		}
	}
	return shardservice.Param{}, false
}

// coordinatorMaxProjectedColumns caps the number of top-level columns packed
// into a shard-side json_build_object(...) call, keeping well below the SQL
// parser's 1024-argument scalar function limit.
const coordinatorMaxProjectedColumns = 256

func quoteSQLStringLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func isSafeProjectedColumnName(col string) bool {
	if col == "" || col == "$doc" || col == "$key" {
		return false
	}
	return !strings.ContainsRune(col, 0) && utf8.ValidString(col)
}

// coordinatorSourceFragment builds the shard-side SQL fragment for reading one
// coordinator physical source relation. When liveCols proves a finite set of
// top-level columns suffices for the entire outer query, the shard packs only
// those columns via json_build_object(...) so unused wide payload columns never
// cross the wire or enter coordinator JSON indexing. Whenever any construct
// requires the full document (or cannot be proven safe), it falls back cleanly
// to the explicit "$doc" projection.
func coordinatorSourceFragment(table string, index int, liveCols map[string][]string) (sqlText string, projected []string, isProjected bool) {
	quotedTable := quoteSQLIdentifier(table)
	if liveCols != nil {
		if cols, ok := liveCols[table]; ok && len(cols) <= coordinatorMaxProjectedColumns {
			var b strings.Builder
			b.WriteString("SELECT json_build_object(")
			for i, col := range cols {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteString(quoteSQLStringLiteral(col))
				b.WriteByte(',')
				b.WriteString(quoteSQLIdentifier(col))
			}
			fmt.Fprintf(&b, ") AS __doc, %d AS __source FROM %s", index, quotedTable)
			return b.String(), cols, true
		}
	}
	// Every source names its document alike: shards that hold different tables
	// must still answer with one result schema.
	return fmt.Sprintf(`SELECT "$doc" AS __doc, %d AS __source FROM %s`, index, quotedTable), nil, false
}

// coordinatorLiveColumns computes the sorted list of top-level column names
// actually referenced per physical source table across the entire statement
// graph (SELECT, scalar/func/CASE/aggregate FILTER/window expressions, WHERE,
// JOIN ON/USING, GROUP BY paths & scalars, HAVING, ORDER BY, DISTINCT ON,
// CTEs, derived tables, LATERAL, correlated/uncorrelated subqueries, and set
// operations).
//
// A table present in the returned map is strictly proven safe to project to
// exactly those top-level columns (including []string{} when zero columns are
// needed, e.g. SELECT COUNT(*)). Any table omitted from the map (or nil return)
// must fall back to the full document.
func coordinatorLiveColumns(root *sqlast.SelectStmt) map[string][]string {
	if root == nil {
		return nil
	}

	tableCols := make(map[string]map[string]struct{})
	wildcardTable := make(map[string]bool)
	visitedCTE := make(map[*sqlast.SelectStmt]bool)
	visitedStmt := make(map[*sqlast.SelectStmt]bool)
	failClosed := false

	ensureTable := func(name string) map[string]struct{} {
		cols, ok := tableCols[name]
		if !ok {
			cols = make(map[string]struct{})
			tableCols[name] = cols
		}
		return cols
	}

	markSourceTargetWildcard := func(stmt *sqlast.SelectStmt, source int) {
		if stmt == nil || source < 0 || source >= len(stmt.From) {
			failClosed = true
			return
		}
		ref := stmt.From[source]
		if ref.Kind == sqlast.RelationTable {
			ensureTable(ref.Name)
			wildcardTable[ref.Name] = true
			return
		}
		// Missingness / containment semantics on a derived/CTE column can
		// depend on underlying missing keys; conservatively keep all rows full.
		failClosed = true
	}

	recordColumn := func(stmt *sqlast.SelectStmt, source int, segments []sqlast.Segment) {
		if stmt == nil || source < 0 || source >= len(stmt.From) {
			failClosed = true
			return
		}
		ref := stmt.From[source]
		if ref.Kind != sqlast.RelationTable {
			// Derived tables and CTEs are walked independently; any column they
			// expose is already recorded against the base tables they read.
			return
		}
		cols := ensureTable(ref.Name)
		if len(segments) == 0 || segments[0].IsIndex {
			wildcardTable[ref.Name] = true
			return
		}
		key := segments[0].Key
		if !isSafeProjectedColumnName(key) {
			wildcardTable[ref.Name] = true
			return
		}
		cols[key] = struct{}{}
	}

	var walkSelect func(s *sqlast.SelectStmt, ancestors []*sqlast.SelectStmt, extraCorr *sqlast.CorrelationSpec, inExists bool)
	var walkCTE func(cteQuery *sqlast.SelectStmt)
	var walkSet func(e *sqlast.SetExpr, ancestors []*sqlast.SelectStmt, extraCorr *sqlast.CorrelationSpec)

	walkCTE = func(cteQuery *sqlast.SelectStmt) {
		if cteQuery == nil || visitedCTE[cteQuery] || failClosed {
			return
		}
		visitedCTE[cteQuery] = true
		walkSelect(cteQuery, nil, nil, false)
	}

	walkSet = func(e *sqlast.SetExpr, ancestors []*sqlast.SelectStmt, extraCorr *sqlast.CorrelationSpec) {
		if e == nil || failClosed {
			return
		}
		switch e.Kind {
		case sqlast.SetSelectExpr:
			walkSelect(e.Select, ancestors, extraCorr, false)
		case sqlast.SetValuesExpr:
			// Literal VALUES rows read no base tables.
		case sqlast.SetTableExpr:
			if e.Table == nil {
				failClosed = true
				return
			}
			ref := e.Table.Ref
			switch ref.Kind {
			case sqlast.RelationTable:
				ensureTable(ref.Name)
				wildcardTable[ref.Name] = true
			case sqlast.RelationCTE:
				walkCTE(ref.Query)
			case sqlast.RelationDerived:
				walkSelect(ref.Query, ancestors, ref.Lateral, false)
			default:
				failClosed = true
			}
		case sqlast.SetBinaryExpr:
			walkSet(e.Left, ancestors, extraCorr)
			walkSet(e.Right, ancestors, extraCorr)
		case sqlast.SetGroupExpr:
			walkSet(e.Child, ancestors, extraCorr)
		default:
			failClosed = true
		}
	}

	walkSelect = func(s *sqlast.SelectStmt, ancestors []*sqlast.SelectStmt, extraCorr *sqlast.CorrelationSpec, inExists bool) {
		if s == nil || failClosed {
			return
		}
		if visitedStmt[s] {
			return
		}
		visitedStmt[s] = true

		if s.With != nil {
			for _, cte := range s.With.CTEs {
				if cte.MutationSQL != "" {
					failClosed = true
					return
				}
			}
		}

		// Record all correlated ancestor bindings and index correlated PathExpr
		// pointers so local scope walking does not misinterpret outer Source indices.
		var corrMap map[*sqlast.PathExpr]sqlast.CorrelationBinding
		registerCorr := func(spec *sqlast.CorrelationSpec) {
			if spec == nil || failClosed {
				return
			}
			for _, b := range spec.Bindings {
				if b.Depth <= 0 || b.Depth > len(ancestors) {
					failClosed = true
					return
				}
				anc := ancestors[len(ancestors)-b.Depth]
				recordColumn(anc, b.Source, b.Segments)
			}
			if len(spec.References) > 0 && corrMap == nil {
				corrMap = make(map[*sqlast.PathExpr]sqlast.CorrelationBinding, len(spec.References))
			}
			for _, r := range spec.References {
				if r.Binding < 0 || r.Binding >= len(spec.Bindings) {
					failClosed = true
					return
				}
				corrMap[r.Path] = spec.Bindings[r.Binding]
			}
		}
		registerCorr(s.Correlation)
		registerCorr(extraCorr)
		if failClosed {
			return
		}

		if s.Set != nil {
			walkSet(s.Set.Root, ancestors, extraCorr)
			return
		}

		addPath := func(p *sqlast.PathExpr) {
			if p == nil || failClosed {
				return
			}
			if corrMap != nil {
				if _, ok := corrMap[p]; ok {
					// Already recorded against its ancestor scope via registerCorr.
					return
				}
			}
			if p.MergedUsing != 0 {
				if len(p.Segments) == 0 {
					limit := min(int(p.MergedUsing), len(s.From))
					for prev := 0; prev < limit; prev++ {
						markSourceTargetWildcard(s, prev)
					}
					return
				}
				// Merged USING columns are also recorded for both join sides via
				// From[i].On.Keys; record p.Source defensively as well.
				recordColumn(s, p.Source, p.Segments)
				return
			}
			recordColumn(s, p.Source, p.Segments)
		}

		markPathWildcard := func(p *sqlast.PathExpr) {
			if p == nil || failClosed {
				failClosed = true
				return
			}
			if corrMap != nil {
				if b, ok := corrMap[p]; ok {
					if b.Depth <= 0 || b.Depth > len(ancestors) {
						failClosed = true
						return
					}
					markSourceTargetWildcard(ancestors[len(ancestors)-b.Depth], b.Source)
					return
				}
			}
			if p.MergedUsing != 0 {
				failClosed = true
				return
			}
			markSourceTargetWildcard(s, p.Source)
		}

		childAncestors := append(ancestors, s)
		var walkExpr func(*sqlast.Expr)
		var walkScalar func(*sqlast.ScalarExpr)
		var walkWindowSpec func(sqlast.WindowSpec)

		walkScalar = func(sc *sqlast.ScalarExpr) {
			if sc == nil || failClosed {
				return
			}
			switch sc.Kind {
			case sqlast.ScalarPath:
				addPath(sc.Path)
			case sqlast.ScalarLiteral, sqlast.ScalarNull:
				// Source-independent constant.
			case sqlast.ScalarUnary, sqlast.ScalarBinary, sqlast.ScalarCast:
				addPath(sc.Path)
				walkScalar(sc.Left)
				walkScalar(sc.Right)
			case sqlast.ScalarAggregate:
				// Argument (Path or Left), FILTER (Right) and ordered
				// input (Whens) all read input rows.
				addPath(sc.Path)
				walkScalar(sc.Left)
				walkScalar(sc.Right)
				for _, arm := range sc.Whens {
					walkScalar(arm.Match)
				}
			case sqlast.ScalarCase:
				walkScalar(sc.Left)
				walkScalar(sc.Else)
				for _, arm := range sc.Whens {
					walkExpr(arm.Predicate)
					walkScalar(arm.Match)
					walkScalar(arm.Result)
				}
			case sqlast.ScalarPredicate:
				for _, arm := range sc.Whens {
					walkExpr(arm.Predicate)
				}
			case sqlast.ScalarFunc:
				for _, arm := range sc.Whens {
					walkExpr(arm.Predicate)
					walkScalar(arm.Match)
					walkScalar(arm.Result)
				}
			case sqlast.ScalarScore:
				failClosed = true
			default:
				failClosed = true
			}
		}

		walkWindowSpec = func(spec sqlast.WindowSpec) {
			for _, p := range spec.PartitionBy {
				addPath(p)
			}
			for _, sc := range spec.PartitionScalars {
				walkScalar(sc)
			}
			for _, o := range spec.OrderBy {
				addPath(o.Path)
				walkScalar(o.Scalar)
			}
		}

		walkExpr = func(e *sqlast.Expr) {
			if e == nil || failClosed {
				return
			}
			switch e.Kind {
			case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
				for _, kid := range e.Kids {
					walkExpr(kid)
				}
			case sqlast.ExprConstant:
				// Source-independent boolean literal.
			case sqlast.ExprExists:
				walkSelect(e.Subquery, childAncestors, nil, true)
			case sqlast.ExprCompare, sqlast.ExprIn, sqlast.ExprBetween, sqlast.ExprIsNull,
				sqlast.ExprLike, sqlast.ExprRegex, sqlast.ExprJSONExists, sqlast.ExprArrayQuant,
				sqlast.ExprScalarCompare, sqlast.ExprScalarIsNull, sqlast.ExprScalarTruth:
				addPath(e.Path)
				addPath(e.RightPath)
				walkScalar(e.ScalarLeft)
				walkScalar(e.ScalarRight)
				if e.Subquery != nil {
					walkSelect(e.Subquery, childAncestors, nil, false)
				}
			case sqlast.ExprIsMissing:
				// json_build_object encodes absent top-level fields as explicit
				// JSON null, which alters IS [NOT] MISSING semantics.
				markPathWildcard(e.Path)
			case sqlast.ExprContains:
				addPath(e.Path)
				// Top-level containment against JSON null (or an opaque bound
				// parameter that may be JSON null) distinguishes absent vs null.
				if e.Path == nil || len(e.Path.Segments) <= 1 {
					if e.Value.Kind != sqlast.OperandJSON || strings.TrimSpace(e.Value.Text) == "null" {
						markPathWildcard(e.Path)
					}
				}
			case sqlast.ExprMatch:
				markPathWildcard(e.Path)
			default:
				failClosed = true
			}
		}

		for i, ref := range s.From {
			switch ref.Kind {
			case sqlast.RelationTable:
				ensureTable(ref.Name)
			case sqlast.RelationCTE:
				walkCTE(ref.Query)
			case sqlast.RelationDerived:
				walkSelect(ref.Query, childAncestors, ref.Lateral, false)
			default:
				failClosed = true
			}
			if ref.On != nil {
				walkExpr(ref.On.Expr)
				for _, k := range ref.On.Keys {
					addPath(k.Left)
					addPath(k.Right)
				}
				if ref.On.Using && len(ref.On.Keys) < len(ref.On.UsingColumns) {
					for prev := 0; prev <= i; prev++ {
						markSourceTargetWildcard(s, prev)
					}
				}
			}
		}

		// EXISTS never observes its SELECT-list values when there is no
		// DISTINCT/OFFSET deduplication; the SQL parser even lowers EXISTS
		// (SELECT 1 FROM ...) to a dummy empty-segment path. Skipping bare
		// whole-doc projections here keeps EXISTS subqueries prunable while
		// still walking any expressions/aggregates/filters that can affect rows.
		discardExistsWholeDoc := inExists && !s.Distinct && len(s.DistinctOnExprs()) == 0 && s.Offset == nil
		for _, c := range s.Columns {
			if !(discardExistsWholeDoc && c.Agg == sqlast.AggNone && c.Path != nil && len(c.Path.Segments) == 0 && c.Scalar == nil && c.Window == nil) {
				addPath(c.Path)
			}
			walkScalar(c.Scalar)
			walkExpr(c.AggFilter)
			for _, o := range c.AggOrder {
				addPath(o.Path)
				walkScalar(o.Scalar)
			}
			if c.Window != nil {
				addPath(c.Window.Argument)
				walkScalar(c.Window.ArgumentScalar)
				walkWindowSpec(c.Window.Spec)
			}
		}
		for _, w := range s.Windows {
			walkWindowSpec(w.Spec)
		}
		walkExpr(s.Where)
		walkExpr(s.Having)
		for _, d := range s.DistinctOnExprs() {
			walkScalar(d)
		}
		for _, g := range s.GroupBy {
			addPath(g)
		}
		for _, gs := range s.GroupByScalarExprs() {
			walkScalar(gs)
		}
		for _, o := range s.OrderBy {
			addPath(o.Path)
			walkScalar(o.Scalar)
		}
	}

	walkSelect(root, nil, nil, false)
	if failClosed || len(tableCols) == 0 {
		return nil
	}
	out := make(map[string][]string, len(tableCols))
	for table, colSet := range tableCols {
		if wildcardTable[table] || len(colSet) > coordinatorMaxProjectedColumns {
			continue
		}
		cols := make([]string, 0, len(colSet))
		for c := range colSet {
			cols = append(cols, c)
		}
		slices.Sort(cols)
		out[table] = cols
	}
	return out
}
