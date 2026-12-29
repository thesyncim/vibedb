package gateway

import (
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (p *BoundPlan) ValidateRoute(route distribution.Route) error {
	if p == nil {
		return &PlanError{Reason: "nil bound plan", cause: ErrDistributedPlanUnsupported}
	}
	if p.alwaysReason != "" {
		return &PlanError{Table: p.table, Reason: p.alwaysReason, cause: ErrDistributedPlanUnsupported}
	}
	if len(route.Targets) == 0 {
		if p.emptyReason != "" {
			return &PlanError{Table: p.table, Reason: p.emptyReason, cause: ErrDistributedPlanUnsupported}
		}
		return nil
	}
	if len(route.Targets) <= 1 || p.multiReason == "" {
		return nil
	}
	return &PlanError{Table: p.table, Reason: p.multiReason, cause: ErrDistributedPlanUnsupported}
}

// emptyRouteSemanticBoundary separates route pruning from SQL cardinality.
// Ordinary scans and grouped aggregates over no shards are empty, while an
// ungrouped global aggregate still produces one identity row. Only an exact
// algebraic program handled by emptyAggregateResult may use either shortcut;
// every other aggregate shape fails closed instead of erasing SQL semantics.
func emptyRouteSemanticBoundary(
	stmt *sqlast.SelectStmt,
	aggregateSupported bool,
	groupedSupported bool,
	multiReason string,
) string {
	if stmt == nil || !selectHasAggregate(stmt) {
		return ""
	}
	if aggregateSupported && stmt.Having == nil && len(stmt.Windows) == 0 &&
		(groupedSupported || (!stmt.Distinct && stmt.Offset == nil && stmt.Limit == nil)) {
		return ""
	}
	if multiReason != "" {
		return multiReason
	}
	return "aggregate over an empty route requires coordinator evaluation"
}

func selectHasAggregate(stmt *sqlast.SelectStmt) bool {
	for i := range stmt.Columns {
		if stmt.Columns[i].Agg != sqlast.AggNone || scalarHasAggregate(stmt.Columns[i].Scalar) {
			return true
		}
	}
	for i := range stmt.OrderBy {
		if scalarHasAggregate(stmt.OrderBy[i].Scalar) {
			return true
		}
	}
	return exprHasAggregate(stmt.Having)
}

// joinProvesColocation accepts a newly joined physical relation only when each
// of its shard-key ordinals is equated to the same ordinal of an already proven
// colocated input. Hash/range placement then guarantees every matching pair is
// resident on the same shard, so shard-local joins plus a gateway merge are
// globally complete for INNER and LEFT joins.
func joinProvesColocation(on *sqlast.JoinCond, source int, placements []distribution.TablePlacement) bool {
	if on == nil || source <= 0 || source >= len(placements) {
		return false
	}
	joined := placements[source]
	var buf [64]byte
	for ordinal, column := range joined.Columns {
		matched := false
		for _, key := range on.Keys {
			if key.Right == nil || key.Right.Source != source ||
				string(key.Right.AppendPointer(buf[:0])) != column || key.Left == nil ||
				key.Left.Source < 0 || key.Left.Source >= source {
				continue
			}
			left := placements[key.Left.Source]
			if ordinal < len(left.Columns) &&
				string(key.Left.AppendPointer(buf[:0])) == left.Columns[ordinal] {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return len(joined.Columns) != 0
}

func planOrder(stmt *sqlast.SelectStmt, reason string) ([]OrderKey, string) {
	if len(stmt.OrderBy) == 0 {
		return nil, reason
	}
	order := make([]OrderKey, len(stmt.OrderBy))
	for i, term := range stmt.OrderBy {
		output := term.Output - 1
		if term.Output == 0 {
			output = projectedPathIndex(stmt.Columns, term.Path)
		}
		if output < 0 || output >= len(stmt.Columns) {
			return nil, firstPlanReason(reason,
				"ORDER BY keys outside the projected row require hidden merge columns")
		}
		col := &stmt.Columns[output]
		if (term.Path != nil && requiresSemanticComparison(term.Path.Type)) ||
			(col.Path != nil && requiresSemanticComparison(col.Path.Type)) ||
			scalarRequiresSemanticComparison(term.Scalar) ||
			scalarRequiresSemanticComparison(col.Scalar) {
			return nil, firstPlanReason(reason,
				"ORDER BY on INTERVAL, TIMETZ, or JSONB requires coordinator semantic ordering")
		}
		order[i] = OrderKey{Column: output, Desc: term.Desc, Nulls: term.Nulls}
	}
	return order, reason
}

func projectedPathIndex(columns []sqlast.ResultColumn, want *sqlast.PathExpr) int {
	for i := range columns {
		if samePlanPath(columns[i].Path, want) {
			return i
		}
	}
	return -1
}

func samePlanPath(a, b *sqlast.PathExpr) bool {
	if a == nil || b == nil || a.Source != b.Source || a.MergedUsing != b.MergedUsing ||
		len(a.Segments) != len(b.Segments) {
		return false
	}
	for i := range a.Segments {
		if a.Segments[i] != b.Segments[i] {
			return false
		}
	}
	return true
}

func (p *BoundPlan) requiresShardSQLRewrite() bool {
	return p != nil && (p.avg != nil || p.limitOffset != nil)
}

func multiShardSemanticBoundary(
	stmt *sqlast.SelectStmt,
	reason string,
	aggregateSupported bool,
	groupedAggregateSupported bool,
	ftsSupported bool,
	limitOffsetSupported bool,
) string {
	switch {
	case stmt.Distinct && (!groupedAggregateSupported || !stmt.DistinctGrouped):
		return firstPlanReason(reason, "DISTINCT requires a bounded global deduplicator")
	case len(stmt.DistinctOnExprs()) != 0:
		return firstPlanReason(reason, "DISTINCT ON requires a bounded global deduplicator")
	case len(stmt.GroupByScalarExprs()) != 0:
		return firstPlanReason(reason, "computed GROUP BY expressions require coordinator evaluation")
	case len(stmt.GroupBy) != 0 && !groupedAggregateSupported:
		return firstPlanReason(reason, "GROUP BY requires a partial-aggregate combiner")
	case stmt.Having != nil:
		return firstPlanReason(reason, "HAVING requires global aggregate evaluation")
	case len(stmt.Windows) != 0:
		return firstPlanReason(reason, "window functions require global partition planning")
	case stmt.Offset != nil && !groupedAggregateSupported && !ftsSupported && !limitOffsetSupported:
		return firstPlanReason(reason, "OFFSET requires distributed top-k rewriting")
	case stmt.FetchWithTies():
		return firstPlanReason(reason, "FETCH ... WITH TIES requires coordinator evaluation")
	case aggregateSupported && !groupedAggregateSupported && (stmt.Limit != nil || stmt.Offset != nil):
		return firstPlanReason(reason, "aggregate LIMIT/OFFSET requires coordinator-side rewriting")
	case selectHasScore(stmt) && !ftsSupported:
		return firstPlanReason(reason, "SCORE() requires global corpus BM25 statistics")
	}
	if aggregateSupported {
		return reason
	}
	for i := range stmt.Columns {
		if stmt.Columns[i].Agg != sqlast.AggNone {
			return firstPlanReason(reason, "aggregates require an algebraic partial-aggregate combiner")
		}
		if scalarHasAggregate(stmt.Columns[i].Scalar) {
			return firstPlanReason(reason, "scalar aggregates require an algebraic partial-aggregate combiner")
		}
		if stmt.Columns[i].Window != nil {
			return firstPlanReason(reason, "window functions require global partition planning")
		}
	}
	return reason
}

// distributedExtremeOrders is each distributed aggregate column's argument
// domain: a MIN or MAX takes its argument's ordering, so the exchange merges
// typed text, date/time and interval states as the shards ordered them, and
// a SUM (or the SUM an AVG lowers to) over float8 merges as doubles. Columns
// a distributed AVG appends are COUNTs.
func distributedExtremeOrders(stmt *sqlast.SelectStmt, width int) []aggregateArg {
	if width == 0 {
		return nil
	}
	orders := make([]aggregateArg, width)
	for i := range stmt.Columns {
		if i >= width {
			break
		}
		column := &stmt.Columns[i]
		if column.Path == nil {
			continue
		}
		switch column.Agg {
		case sqlast.AggMin, sqlast.AggMax:
			orders[i].order = query.ExtremeOrderOf(column.Path.Type)
		case sqlast.AggSum, sqlast.AggAvg:
			// AVG lowers to a shard SUM (planDistributedAVG).
			orders[i].float8 = column.Path.Type.IsFloat()
		}
	}
	return orders
}

// planDistributedAggregates recognizes the algebraic aggregate subset whose
// shard-local states can be merged exactly across shards: COUNT by addition,
// SUM by exact-decimal addition, MIN/MAX by exact value comparison, and AVG by
// lowering each AVG(x) into shard-local (SUM(x), COUNT(x)) partial aggregates
// finalized as exact SUM/COUNT on the gateway.
func planDistributedAggregates(
	stmt *sqlast.SelectStmt,
	sqlText string,
	reason string,
) ([]sqlast.AggKind, []int, []string, *preparedAVGPlan, string) {
	if stmt == nil || len(stmt.Columns) == 0 {
		return nil, nil, nil, nil, reason
	}
	if len(stmt.GroupByScalarExprs()) != 0 {
		return nil, nil, nil, nil, firstPlanReason(reason,
			"computed GROUP BY expressions require coordinator evaluation")
	}
	grouped := len(stmt.GroupBy) != 0
	groupKeys := make([]int, 0, len(stmt.GroupBy))
	for key := range stmt.GroupBy {
		projectedKey := false
		for column := range stmt.Columns {
			projected := &stmt.Columns[column]
			if projected.Agg == sqlast.AggNone && projected.Scalar == nil && projected.Window == nil &&
				samePlanPath(projected.Path, stmt.GroupBy[key]) {
				projectedKey = true
				break
			}
		}
		if !projectedKey {
			return nil, nil, nil, nil, firstPlanReason(reason,
				"every GROUP BY key must be projected for distributed finalization")
		}
	}
	kinds := make([]sqlast.AggKind, len(stmt.Columns))
	headers := make([]string, len(stmt.Columns))
	hasAggregate := false
	hasAvg := false
	for i := range stmt.Columns {
		column := &stmt.Columns[i]
		if column.Scalar != nil || column.Window != nil {
			if scalarHasAggregate(column.Scalar) {
				return nil, nil, nil, nil, firstPlanReason(reason,
					"scalar aggregates require an algebraic expression combiner")
			}
			return nil, nil, nil, nil, reason
		}
		if column.Agg != sqlast.AggNone {
			if column.AggDistinct {
				return nil, nil, nil, nil, firstPlanReason(reason,
					"DISTINCT aggregates require global deduplication")
			}
			if column.AggFilter != nil {
				return nil, nil, nil, nil, firstPlanReason(reason,
					"filtered aggregates require coordinator evaluation")
			}
		}
		switch column.Agg {
		case sqlast.AggCount, sqlast.AggSum, sqlast.AggMin, sqlast.AggMax:
			kinds[i] = column.Agg
			hasAggregate = true
		case sqlast.AggAvg:
			if column.Path == nil {
				return nil, nil, nil, nil, firstPlanReason(reason,
					"AVG requires shard-local SUM and COUNT state")
			}
			kinds[i] = sqlast.AggAvg
			hasAggregate = true
			hasAvg = true
		case sqlast.AggNone:
			if !grouped || column.Path == nil {
				return nil, nil, nil, nil, reason
			}
			isKey := false
			for _, key := range stmt.GroupBy {
				if samePlanPath(column.Path, key) {
					isKey = true
					break
				}
			}
			if !isKey {
				return nil, nil, nil, nil, reason
			}
			groupKeys = append(groupKeys, i)
		default:
			return nil, nil, nil, nil, firstPlanReason(reason, "aggregate has no distributed combiner")
		}
		headers[i] = distributedResultHeader(column)
	}
	if !grouped && !hasAggregate {
		return nil, nil, nil, nil, reason
	}
	if hasAvg {
		avgPlan, shardKinds, shardHeaders, ok := planDistributedAVG(stmt, sqlText, kinds, headers)
		if !ok {
			return nil, nil, nil, nil, firstPlanReason(reason,
				"AVG requires shard-local SUM and COUNT state")
		}
		return shardKinds, groupKeys, shardHeaders, avgPlan, reason
	}
	return kinds, groupKeys, headers, nil, reason
}

func distributedResultHeader(column *sqlast.ResultColumn) string {
	if column.Alias != "" {
		return column.Alias
	}
	if column.Agg == sqlast.AggNone && column.Path != nil {
		return string(column.Path.AppendSpec(nil))
	}
	if column.Agg == sqlast.AggCount && column.Path == nil {
		return "count(*)"
	}
	var specBuf [64]byte
	var spec []byte
	if column.Path != nil {
		spec = column.Path.AppendSpec(specBuf[:0])
	}
	var outBuf [80]byte
	out := appendLowerIdent(outBuf[:0], column.Agg.String())
	out = append(out, '(')
	out = append(out, spec...)
	out = append(out, ')')
	return string(out)
}

func scalarHasAggregate(expr *sqlast.ScalarExpr) bool {
	if expr == nil {
		return false
	}
	if expr.Kind == sqlast.ScalarAggregate || expr.Agg != sqlast.AggNone ||
		scalarHasAggregate(expr.Left) || scalarHasAggregate(expr.Right) ||
		scalarHasAggregate(expr.Else) {
		return true
	}
	for i := range expr.Whens {
		if exprHasAggregate(expr.Whens[i].Predicate) ||
			scalarHasAggregate(expr.Whens[i].Match) || scalarHasAggregate(expr.Whens[i].Result) {
			return true
		}
	}
	return false
}

func selectHasScore(stmt *sqlast.SelectStmt) bool {
	if stmt == nil {
		return false
	}
	for i := range stmt.Columns {
		if scalarHasScore(stmt.Columns[i].Scalar) {
			return true
		}
	}
	for i := range stmt.OrderBy {
		if scalarHasScore(stmt.OrderBy[i].Scalar) {
			return true
		}
	}
	return exprHasScore(stmt.Where) || exprHasScore(stmt.Having)
}

func scalarHasScore(expr *sqlast.ScalarExpr) bool {
	if expr == nil {
		return false
	}
	if expr.Kind == sqlast.ScalarScore ||
		scalarHasScore(expr.Left) || scalarHasScore(expr.Right) ||
		scalarHasScore(expr.Else) {
		return true
	}
	for i := range expr.Whens {
		if exprHasScore(expr.Whens[i].Predicate) ||
			scalarHasScore(expr.Whens[i].Match) || scalarHasScore(expr.Whens[i].Result) {
			return true
		}
	}
	return false
}

func exprHasScore(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	if scalarHasScore(expr.ScalarLeft) || scalarHasScore(expr.ScalarRight) {
		return true
	}
	for _, kid := range expr.Kids {
		if exprHasScore(kid) {
			return true
		}
	}
	return false
}

func exprHasAggregate(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	if expr.Agg != sqlast.AggNone || scalarHasAggregate(expr.ScalarLeft) ||
		scalarHasAggregate(expr.ScalarRight) {
		return true
	}
	for _, kid := range expr.Kids {
		if exprHasAggregate(kid) {
			return true
		}
	}
	return false
}

// allRouteSemanticBoundary identifies shapes that are not made complete merely
// by pruning the driving table to one shard. Their nested relation can still
// require data owned elsewhere, so they fail before any dispatch until the
// planner can build an explicit distributed subplan.
func allRouteSemanticBoundary(stmt *sqlast.SelectStmt, reason string) string {
	switch {
	case stmt.Set != nil:
		return firstPlanReason(reason, "set expressions require a distributed set combiner")
	case stmt.With != nil:
		return firstPlanReason(reason, "CTEs require a distributed relation plan")
	case selectHasPhysicalPredicateSubquery(stmt):
		return firstPlanReason(reason, "physical predicate subqueries require a distributed subplan")
	default:
		return reason
	}
}

// selectHasPhysicalPredicateSubquery reports whether an expression of stmt,
// in any clause, holds a query that reads a stored table.
func selectHasPhysicalPredicateSubquery(stmt *sqlast.SelectStmt) bool {
	if stmt == nil {
		return false
	}
	found := false
	_ = sqlast.EachSubquery(stmt, func(q *sqlast.SelectStmt) error {
		found = found || sqlast.AnyTable(q, func(*sqlast.TableRef) bool { return true })
		return nil
	})
	return found
}

// validatePlanPhysicalTables performs lexical catalog binding before routing.
// Even a dormant CTE or a predicate made unreachable by contradictory shard
// constraints must still report an unknown table, matching ordinary SQL name
// resolution rather than letting route pruning erase a semantic error.
func (snap *Snapshot) validatePlanPhysicalTables(stmt *sqlast.SelectStmt) error {
	return sqlast.WalkSelectStatements(stmt, func(s *sqlast.SelectStmt) error {
		for i := range s.From {
			ref := &s.From[i]
			if ref.Kind != sqlast.RelationTable {
				continue
			}
			if _, _, _, ok := snap.plannerTableFor(ref.Name); !ok {
				return &PlanError{Table: ref.Name, Reason: "no placement in pinned catalog generation", cause: ErrTableNotPlaced}
			}
		}
		return nil
	})
}

func firstPlanReason(current, candidate string) string {
	if current != "" {
		return current
	}
	return candidate
}

func bindPlanLimit(limit *sqlast.Operand, args []any) (int, error) {
	return bindPlanOperand(limit, args, "LIMIT")
}

func bindPlanOperand(limit *sqlast.Operand, args []any, name string) (int, error) {
	if limit == nil {
		return 0, nil
	}
	var spelling []byte
	switch limit.Kind {
	case sqlast.OperandNumber:
		spelling = byteview.Bytes(limit.Text)
	case sqlast.OperandParam:
		if limit.Ordinal < 0 || limit.Ordinal >= len(args) {
			return 0, fmt.Errorf("%w: %s parameter %d is not bound", ErrPlanParameters, name, limit.Ordinal+1)
		}
		switch value := args[limit.Ordinal].(type) {
		case vibejson.RawValue:
			var ok bool
			spelling, ok = value.NumberBytes()
			if !ok {
				return 0, fmt.Errorf("%w: %s requires an integer", ErrPlanParameters, name)
			}
		case query.Number:
			spelling = byteview.Bytes(string(value))
		case *query.Number:
			if value == nil {
				return 0, fmt.Errorf("%w: %s requires an integer", ErrPlanParameters, name)
			}
			spelling = byteview.Bytes(string(*value))
		case int:
			if value < 0 || uint64(value) > 1<<31-1 {
				return 0, fmt.Errorf("%w: invalid %s integer", ErrPlanParameters, name)
			}
			return value, nil
		case int64:
			if value < 0 || uint64(value) > 1<<31-1 {
				return 0, fmt.Errorf("%w: invalid %s integer", ErrPlanParameters, name)
			}
			return int(value), nil
		case uint64:
			if value > 1<<31-1 {
				return 0, fmt.Errorf("%w: invalid %s integer", ErrPlanParameters, name)
			}
			return int(value), nil
		default:
			return 0, fmt.Errorf("%w: %s requires an integer, got %T", ErrPlanParameters, name, value)
		}
	default:
		return 0, fmt.Errorf("%w: %s is not numeric", ErrPlanParameters, name)
	}
	value, ok := parseLimitUint31(spelling)
	if !ok {
		return 0, fmt.Errorf("%w: invalid %s %q", ErrPlanParameters, name, spelling)
	}
	return value, nil
}

// parseLimitUint31 accepts only the SQL runtime's unsigned base-10 LIMIT
// spelling without materializing a string.
func parseLimitUint31(spelling []byte) (int, bool) {
	if len(spelling) == 0 {
		return 0, false
	}
	var value uint64
	for _, c := range spelling {
		if c < '0' || c > '9' {
			return 0, false
		}
		value = value*10 + uint64(c-'0')
		if value > 1<<31-1 {
			return 0, false
		}
	}
	return int(value), true
}
