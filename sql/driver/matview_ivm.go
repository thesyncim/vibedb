package driver

import (
	"context"
	"fmt"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// MatViewIVMKind classifies whether a materialized view query can be maintained
// incrementally via the DBSP Z-Set operators in package query.
type MatViewIVMKind uint8

const (
	// MatViewIVMUnsupported indicates the view requires full matViewRows refresh.
	MatViewIVMUnsupported MatViewIVMKind = iota
	// MatViewIVMFilterProject covers single-table filter/project views.
	MatViewIVMFilterProject
	// MatViewIVMGroupAgg covers single-table GROUP BY with COUNT/SUM/AVG/MIN/MAX.
	MatViewIVMGroupAgg
	// MatViewIVMEquiJoin covers two-table inner equijoins without residual predicates.
	MatViewIVMEquiJoin
)

// String returns a concise label for k.
func (k MatViewIVMKind) String() string {
	switch k {
	case MatViewIVMFilterProject:
		return "filter_project"
	case MatViewIVMGroupAgg:
		return "group_agg"
	case MatViewIVMEquiJoin:
		return "equijoin"
	default:
		return "unsupported"
	}
}

// MatViewIVMPlan describes the incremental maintenance classification for a view query.
type MatViewIVMPlan struct {
	Kind   MatViewIVMKind
	Reason string
}

// MatViewIVMStats summarizes tracker maintenance state and fallback counters.
type MatViewIVMStats struct {
	Kind             MatViewIVMKind
	Reason           string
	NeedsFullRefresh bool
	DeltasApplied    uint64
	FullRefreshes    uint64
	LiveEntries      int
}

// ClassifyMatViewIVM inspects querySQL and determines whether DBSP incremental
// maintenance supports its shape or whether it must fall back to matViewRows.
func ClassifyMatViewIVM(querySQL string) MatViewIVMPlan {
	stmt, err := sqlast.Parse(querySQL)
	if err != nil {
		return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: fmt.Sprintf("parse error: %v", err)}
	}
	if stmt.Set != nil {
		return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: "set operations not supported"}
	}
	if stmt.With != nil {
		return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: "CTEs not supported"}
	}
	if len(stmt.Windows) > 0 || hasWindowColumn(stmt.Columns) {
		return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: "window functions not supported"}
	}
	if stmt.Distinct || len(stmt.DistinctOnExprs()) > 0 {
		return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: "DISTINCT not supported"}
	}
	if stmt.Having != nil {
		return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: "HAVING not supported"}
	}
	if len(stmt.OrderBy) > 0 || stmt.Limit != nil || stmt.Offset != nil {
		return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: "ORDER BY/LIMIT/OFFSET not supported"}
	}
	return classifyIVMFromAndCols(stmt)
}

func hasWindowColumn(cols []sqlast.ResultColumn) bool {
	for i := range cols {
		if cols[i].Window != nil {
			return true
		}
	}
	return false
}

func classifyIVMFromAndCols(stmt *sqlast.SelectStmt) MatViewIVMPlan {
	if len(stmt.From) == 0 || len(stmt.From) > 2 {
		return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: "requires 1 or 2 base tables"}
	}
	for i := range stmt.From {
		if stmt.From[i].Kind != sqlast.RelationTable {
			return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: "only physical base tables supported"}
		}
	}
	hasAgg := false
	for i := range stmt.Columns {
		col := &stmt.Columns[i]
		if col.Agg == sqlast.AggNone {
			continue
		}
		hasAgg = true
		if col.AggDistinct || col.AggFilter != nil {
			return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: "DISTINCT/FILTER aggregates not supported"}
		}
		switch col.Agg {
		case sqlast.AggCount, sqlast.AggSum, sqlast.AggAvg, sqlast.AggMin, sqlast.AggMax:
		default:
			return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: "unsupported aggregate function"}
		}
	}
	if len(stmt.From) == 2 {
		if hasAgg || len(stmt.GroupBy) > 0 || len(stmt.GroupByScalarExprs()) > 0 {
			return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: "join with aggregation not supported"}
		}
		join := &stmt.From[1]
		if join.Join != sqlast.JoinInner || join.On == nil || join.On.Residual || len(join.On.Keys) == 0 {
			return MatViewIVMPlan{Kind: MatViewIVMUnsupported, Reason: "only inner equijoins without residual predicates supported"}
		}
		return MatViewIVMPlan{Kind: MatViewIVMEquiJoin}
	}
	if hasAgg || len(stmt.GroupBy) > 0 || len(stmt.GroupByScalarExprs()) > 0 {
		return MatViewIVMPlan{Kind: MatViewIVMGroupAgg}
	}
	return MatViewIVMPlan{Kind: MatViewIVMFilterProject}
}

// MatViewIVMTracker connects base-table Z-Set deltas to incremental
// materialized-view maintenance with an explicit fallback flag for unsupported
// view shapes or invalidated state.
type MatViewIVMTracker struct {
	name             string
	query            string
	plan             MatViewIVMPlan
	needsFullRefresh bool
	fallbackReason   string
	deltasApplied    uint64
	fullRefreshes    uint64

	filter  func(query.ZRow) bool
	project func(query.ZRow) query.ZRow

	rows *query.ZSet
	agg  *query.DBSPGroupAgg
	join *query.DBSPEquiJoin
	out  *query.ZJoinSet
}

// NewMatViewIVMTracker classifies querySQL and initializes the matching DBSP
// operator state when incremental maintenance is supported.
func NewMatViewIVMTracker(name, querySQL string) *MatViewIVMTracker {
	plan := ClassifyMatViewIVM(querySQL)
	t := &MatViewIVMTracker{
		name:  name,
		query: querySQL,
		plan:  plan,
	}
	switch plan.Kind {
	case MatViewIVMFilterProject:
		t.rows = query.NewZSet(16)
	case MatViewIVMGroupAgg:
		t.agg = query.NewDBSPGroupAgg()
	case MatViewIVMEquiJoin:
		t.join = query.NewDBSPEquiJoin()
		t.out = query.NewZJoinSet(16)
	default:
		t.needsFullRefresh = true
		t.fallbackReason = plan.Reason
	}
	return t
}

// Close releases off-heap Z-Set leases held by t.
func (t *MatViewIVMTracker) Close() {
	if t == nil {
		return
	}
	t.rows.Close()
	t.join.Close()
}

// SetFilter configures an optional linear selection predicate for filter/project
// or pre-aggregation views.
func (t *MatViewIVMTracker) SetFilter(pred func(query.ZRow) bool) { t.filter = pred }

// SetProject configures an optional linear projection function for filter/project views.
func (t *MatViewIVMTracker) SetProject(fn func(query.ZRow) query.ZRow) { t.project = fn }

// SupportsIncremental reports whether the view shape is handled by DBSP operators.
func (t *MatViewIVMTracker) SupportsIncremental() bool {
	return t != nil && t.plan.Kind != MatViewIVMUnsupported
}

// NeedsFullRefresh reports whether the caller must fall back to full matViewRows refresh.
func (t *MatViewIVMTracker) NeedsFullRefresh() bool {
	return t == nil || t.needsFullRefresh
}

// MarkNeedsFullRefresh forces fallback to full refresh until state is reset.
func (t *MatViewIVMTracker) MarkNeedsFullRefresh(reason string) {
	t.needsFullRefresh = true
	t.fallbackReason = reason
}

// RefreshIncremental applies a single-table Z-Set delta to the view state.
// Returns (false, 0) when the view requires a full matViewRows fallback refresh.
func (t *MatViewIVMTracker) RefreshIncremental(delta *query.ZSet) (bool, int) {
	if !t.SupportsIncremental() || t.needsFullRefresh {
		t.needsFullRefresh = true
		return false, 0
	}
	if delta == nil || delta.Len() == 0 {
		return true, 0
	}
	switch t.plan.Kind {
	case MatViewIVMFilterProject:
		eff := t.transformDelta(delta)
		defer eff.Close()
		changed := eff.Len()
		t.rows.Merge(eff)
		t.deltasApplied++
		return true, changed
	case MatViewIVMGroupAgg:
		eff := t.filterDelta(delta)
		defer eff.Close()
		changed := t.agg.Apply(eff)
		t.deltasApplied++
		return true, changed
	case MatViewIVMEquiJoin:
		jd := t.join.Step(delta, nil)
		t.out.Merge(jd)
		t.deltasApplied++
		return true, jd.Len()
	default:
		t.needsFullRefresh = true
		return false, 0
	}
}

// RefreshJoinIncremental applies simultaneous left and right base-table Z-Set
// deltas to an equijoin materialized view via the exact bilinear join rule.
func (t *MatViewIVMTracker) RefreshJoinIncremental(leftDelta, rightDelta *query.ZSet) (bool, *query.ZJoinSet) {
	if t.plan.Kind != MatViewIVMEquiJoin || t.needsFullRefresh {
		t.needsFullRefresh = true
		return false, nil
	}
	jd := t.join.Step(leftDelta, rightDelta)
	t.out.Merge(jd)
	t.deltasApplied++
	return true, jd
}

func (t *MatViewIVMTracker) filterDelta(delta *query.ZSet) *query.ZSet {
	if t.filter == nil {
		return delta.Clone()
	}
	return delta.DeltaFilter(t.filter)
}

func (t *MatViewIVMTracker) transformDelta(delta *query.ZSet) *query.ZSet {
	if t.filter == nil && t.project == nil {
		return delta.Clone()
	}
	cur := delta
	var filtered *query.ZSet
	if t.filter != nil {
		filtered = delta.DeltaFilter(t.filter)
		cur = filtered
	}
	if t.project == nil {
		return cur
	}
	proj := cur.DeltaProject(t.project)
	if filtered != nil {
		filtered.Close()
	}
	return proj
}

// ResetIncrementalState re-seeds single-table operator state from a full base
// snapshot after a full refresh and clears the fallback flag if supported.
func (t *MatViewIVMTracker) ResetIncrementalState(base *query.ZSet) {
	t.fullRefreshes++
	switch t.plan.Kind {
	case MatViewIVMFilterProject:
		t.rows.Reset()
		if base != nil {
			eff := t.transformDelta(base)
			t.rows.Merge(eff)
			eff.Close()
		}
		t.needsFullRefresh = false
		t.fallbackReason = ""
	case MatViewIVMGroupAgg:
		t.agg = query.NewDBSPGroupAgg()
		if base != nil {
			eff := t.filterDelta(base)
			t.agg.Apply(eff)
			eff.Close()
		}
		t.needsFullRefresh = false
		t.fallbackReason = ""
	default:
		t.needsFullRefresh = true
	}
}

// FallbackRefresh runs the existing full matViewRows refresh path on conn c.
func (t *MatViewIVMTracker) FallbackRefresh(ctx context.Context, c *conn, outputs []string) ([]seedDocument, error) {
	t.fullRefreshes++
	return c.collectMaterializedViewRows(ctx, t.query, outputs)
}

// MaterializedRows returns the live filter/project rows in deterministic order.
func (t *MatViewIVMTracker) MaterializedRows() []query.ZEntry {
	if t.rows == nil {
		return nil
	}
	return t.rows.Entries()
}

// GroupResults returns the live GROUP BY aggregate results sorted by key.
func (t *MatViewIVMTracker) GroupResults() []query.DBSPGroupResult {
	if t.agg == nil {
		return nil
	}
	return t.agg.Results()
}

// JoinResults returns the live equijoin rows in deterministic order.
func (t *MatViewIVMTracker) JoinResults() []query.ZJoinEntry {
	if t.out == nil {
		return nil
	}
	return t.out.Entries()
}

// Stats returns the tracker's current classification, counters, and fallback state.
func (t *MatViewIVMTracker) Stats() MatViewIVMStats {
	st := MatViewIVMStats{
		Kind:             t.plan.Kind,
		Reason:           t.fallbackReason,
		NeedsFullRefresh: t.needsFullRefresh,
		DeltasApplied:    t.deltasApplied,
		FullRefreshes:    t.fullRefreshes,
	}
	switch t.plan.Kind {
	case MatViewIVMFilterProject:
		st.LiveEntries = t.rows.Len()
	case MatViewIVMGroupAgg:
		st.LiveEntries = t.agg.Len()
	case MatViewIVMEquiJoin:
		st.LiveEntries = t.out.Len()
	}
	return st
}
