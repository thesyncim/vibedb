package gateway

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type coordinatorSourcePlan struct {
	tables      []string
	dispatch    *plan
	explanation Explanation
	joinPlan    *queryplanner.JoinTreePlan
	liveColumns map[string][]string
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
	localFilters := coordinatorLocalSourceFilters(prepared.statement.Select, args)
	liveCols := coordinatorLiveColumns(prepared.statement.Select)
	all := &plan{generation: snap.Generation()}
	var description strings.Builder
	description.WriteString("CoordinatorQuery (shared SQL engine; bounded source materialization)")
	var joinPlanPtr *queryplanner.JoinTreePlan
	if jp, ok := optimizeCoordinatorJoinPlan(snap, prepared.statement.Select, profile); ok && jp.Root != nil {
		joinPlanPtr = &jp
		fmt.Fprintf(&description, "\n  JoinPlan algorithm=%s est_rows=%.1f strategy=%s pairs=%d",
			jp.Algorithm, jp.Root.EstimatedRows, jp.Root.Strategy, jp.CsgCmpPairs)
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
				SQL:           "SELECT * FROM " + quoteSQLIdentifier(tables[index]),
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
			fmt.Fprintf(&description, "\n  Source %q distribution=%q shards=%d/%d route=%s reason=%s", tables[index], name, len(routed.calls), bound.manifest.ShardCount(), routed.kind, routed.scatter)
			explanation.Cost = explanation.Cost.Plus(routed.physical.Cost)
			explanation.Planning.PlanNodes += routed.planning.PlanNodes
			fragment := fmt.Sprintf("SELECT *, %d AS __source FROM %s", index, quoteSQLIdentifier(tables[index]))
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
		tables:      tables,
		dispatch:    all,
		explanation: explanation,
		joinPlan:    joinPlanPtr,
		liveColumns: liveCols,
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
		if path == nil || path.MergedUsing != 0 || len(path.Segments) != 1 {
			return 0, false
		}
		key := strconv.Itoa(path.Source) + ":" + path.Segments[0].Key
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
		s, err := queryplanner.CanonicalScalarJSON(`"` + strings.ReplaceAll(strings.ReplaceAll(op.Text, `\`, `\\`), `"`, `\"`) + `"`)
		return s, err == nil
	case sqlast.OperandNumber:
		s, err := queryplanner.CanonicalScalarJSON(op.Text)
		return s, err == nil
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
			s, err := queryplanner.CanonicalScalarJSON(`"` + strings.ReplaceAll(strings.ReplaceAll(v, `\`, `\\`), `"`, `\"`) + `"`)
			return s, err == nil
		case int64:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatInt(v, 10))
			return s, err == nil
		case int:
			s, err := queryplanner.CanonicalScalarJSON(strconv.Itoa(v))
			return s, err == nil
		case float64:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatFloat(v, 'g', -1, 64))
			return s, err == nil
		case bool:
			if v {
				return "true", true
			}
			return "false", true
		}
	}
	return "", false
}

// coordinatorLocalSourceFilters extracts provably safe single-table conjunctive
// local predicates (including range, inequality, IN, and IS NULL / IS NOT NULL)
// for direct shard pushdown. Tables that appear more than once (self-joins),
// sit on the nullable side of an outer join, or participate in CTEs/set ops/
// correlations are conservatively skipped.
func coordinatorLocalSourceFilters(stmt *sqlast.SelectStmt, args []any) map[string]coordinatorLocalFilter {
	if stmt == nil || stmt.Set != nil || stmt.With != nil || stmt.Correlation != nil || stmt.Where == nil || len(stmt.From) == 0 {
		return nil
	}
	// Count occurrences of every physical table and identify outer-nullable sources.
	tableCount := make(map[string]int, len(stmt.From))
	nullable := make([]bool, len(stmt.From))
	for i, ref := range stmt.From {
		if ref.Kind != sqlast.RelationCollection || ref.Query != nil {
			return nil
		}
		tableCount[ref.Name]++
		if i > 0 {
			switch ref.Join {
			case sqlast.JoinLeft:
				nullable[i] = true
			case sqlast.JoinRight:
				for prev := 0; prev < i; prev++ {
					nullable[prev] = true
				}
			case sqlast.JoinFull:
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
	byTable := make(map[string]*builder)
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
		if e.Path == nil || e.Path.MergedUsing != 0 || len(e.Path.Segments) != 1 ||
			e.RightPath != nil || e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil {
			return
		}
		src := e.Path.Source
		if src < 0 || src >= len(stmt.From) || nullable[src] {
			return
		}
		table := stmt.From[src].Name
		if tableCount[table] != 1 {
			return
		}
		col := quoteSQLIdentifier(e.Path.Segments[0].Key)
		var clause string
		var params []shardservice.Param

		switch e.Kind {
		case sqlast.ExprCompare:
			if e.Negated {
				return
			}
			opSQL, ok := sqlCmpOpText(e.Op)
			if !ok {
				return
			}
			param, ok := operandToShardParam(e.Value, args)
			if !ok {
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
				return
			}
			var sb strings.Builder
			sb.WriteString(col)
			sb.WriteString(" IN (")
			for i, item := range e.List {
				param, ok := operandToShardParam(item, args)
				if !ok {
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
			return
		}
		b, ok := byTable[table]
		if !ok {
			b = &builder{}
			byTable[table] = b
		}
		b.clauses = append(b.clauses, clause)
		b.params = append(b.params, params...)
	}
	visit(stmt.Where)

	if len(byTable) == 0 {
		return nil
	}
	out := make(map[string]coordinatorLocalFilter, len(byTable))
	for table, b := range byTable {
		out[table] = coordinatorLocalFilter{
			sql:    strings.Join(b.clauses, " AND "),
			params: b.params,
		}
	}
	return out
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
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return shardservice.Param{}, false
		}
		switch v := args[op.Ordinal].(type) {
		case string:
			return shardservice.StringParam(v), true
		case int64:
			return shardservice.NumberParam(strconv.FormatInt(v, 10)), true
		case int:
			return shardservice.NumberParam(strconv.Itoa(v)), true
		case float64:
			return shardservice.NumberParam(strconv.FormatFloat(v, 'g', -1, 64)), true
		}
	}
	return shardservice.Param{}, false
}

// coordinatorLiveColumns computes the sorted list of top-level column names
// actually referenced per source table across SELECT, WHERE, JOIN ON, GROUP BY,
// HAVING, and ORDER BY (returning nil for tables accessed via SELECT *).
func coordinatorLiveColumns(stmt *sqlast.SelectStmt) map[string][]string {
	if stmt == nil || stmt.Set != nil || len(stmt.From) == 0 {
		return nil
	}
	colsBySource := make([]map[string]bool, len(stmt.From))
	wildcard := make([]bool, len(stmt.From))
	for i := range colsBySource {
		colsBySource[i] = make(map[string]bool)
	}
	addPath := func(p *sqlast.PathExpr) {
		if p == nil || p.Source < 0 || p.Source >= len(stmt.From) {
			return
		}
		if len(p.Segments) == 0 {
			wildcard[p.Source] = true
			return
		}
		colsBySource[p.Source][p.Segments[0].Key] = true
	}
	var walkExpr func(*sqlast.Expr)
	var walkScalar func(*sqlast.ScalarExpr)
	walkScalar = func(s *sqlast.ScalarExpr) {
		if s == nil {
			return
		}
		addPath(s.Path)
		walkScalar(s.Left)
		walkScalar(s.Right)
		walkScalar(s.Else)
		for _, arm := range s.Whens {
			walkExpr(arm.Predicate)
			walkScalar(arm.Match)
			walkScalar(arm.Result)
		}
	}
	walkExpr = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		addPath(e.Path)
		addPath(e.RightPath)
		walkScalar(e.ScalarLeft)
		walkScalar(e.ScalarRight)
		for _, k := range e.Kids {
			walkExpr(k)
		}
	}
	for _, c := range stmt.Columns {
		addPath(c.Path)
		walkScalar(c.Scalar)
	}
	walkExpr(stmt.Where)
	walkExpr(stmt.Having)
	for _, g := range stmt.GroupBy {
		addPath(g)
	}
	for _, o := range stmt.OrderBy {
		addPath(o.Path)
		walkScalar(o.Scalar)
	}
	for _, ref := range stmt.From {
		if ref.On != nil {
			walkExpr(ref.On.Expr)
			for _, k := range ref.On.Keys {
				addPath(k.Left)
				addPath(k.Right)
			}
		}
	}
	out := make(map[string][]string, len(stmt.From))
	for i, ref := range stmt.From {
		if ref.Kind != sqlast.RelationCollection || wildcard[i] {
			continue
		}
		cols := make([]string, 0, len(colsBySource[i]))
		for c := range colsBySource[i] {
			cols = append(cols, c)
		}
		slices.Sort(cols)
		if existing, ok := out[ref.Name]; ok {
			for _, c := range cols {
				if !slices.Contains(existing, c) {
					existing = append(existing, c)
				}
			}
			slices.Sort(existing)
			out[ref.Name] = existing
		} else {
			out[ref.Name] = cols
		}
	}
	return out
}
