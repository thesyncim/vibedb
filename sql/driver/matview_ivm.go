package driver

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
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
	mu               sync.Mutex
	name             string
	query            string
	plan             MatViewIVMPlan
	outputs          []string
	colKinds         []ivmOutColKind
	needsFullRefresh bool
	fallbackReason   string
	deltasApplied    uint64
	fullRefreshes    uint64
	pendingLeft      *query.ZSet
	pendingRight     *query.ZSet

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
	t.mu.Lock()
	defer t.mu.Unlock()
	t.clearPendingLocked()
	t.rows.Close()
	t.join.Close()
}

func (t *MatViewIVMTracker) invalidateLocked(reason string) {
	t.clearPendingLocked()
	t.fullRefreshes++
	t.needsFullRefresh = true
	t.fallbackReason = reason
}

func (t *MatViewIVMTracker) invalidate(reason string) {
	t.mu.Lock()
	t.invalidateLocked(reason)
	t.mu.Unlock()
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
	t.mu.Lock()
	t.needsFullRefresh = true
	t.fallbackReason = reason
	t.mu.Unlock()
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

type ivmOutColKind uint8

const (
	ivmOutInvalid ivmOutColKind = iota
	ivmOutKey
	ivmOutVal
	ivmOutCountAll
	ivmOutCountVal
	ivmOutSum
	ivmOutAvg
	ivmOutMin
	ivmOutMax
	ivmOutLeftVal
	ivmOutRightVal
)

func (t *MatViewIVMTracker) clearPendingLocked() {
	if t.pendingLeft != nil {
		t.pendingLeft.Close()
		t.pendingLeft = nil
	}
	if t.pendingRight != nil {
		t.pendingRight.Close()
		t.pendingRight = nil
	}
}

func classifyIVMOutputCols(kind MatViewIVMKind, querySQL string, outputs []string) []ivmOutColKind {
	stmt, err := sqlast.Parse(querySQL)
	if err != nil || len(stmt.Columns) != len(outputs) {
		return nil
	}
	cols := make([]ivmOutColKind, len(stmt.Columns))
	switch kind {
	case MatViewIVMFilterProject:
		if len(cols) != 2 || stmt.Columns[0].Scalar != nil || stmt.Columns[1].Scalar != nil ||
			stmt.Columns[0].Path == nil || stmt.Columns[1].Path == nil {
			return nil
		}
		return []ivmOutColKind{ivmOutKey, ivmOutVal}
	case MatViewIVMGroupAgg:
		for i := range stmt.Columns {
			c := &stmt.Columns[i]
			if c.Scalar != nil {
				return nil
			}
			switch c.Agg {
			case sqlast.AggNone:
				if c.Path == nil {
					return nil
				}
				cols[i] = ivmOutKey
			case sqlast.AggCount:
				if c.Path == nil {
					cols[i] = ivmOutCountAll
				} else {
					cols[i] = ivmOutCountVal
				}
			case sqlast.AggSum:
				cols[i] = ivmOutSum
			case sqlast.AggAvg:
				cols[i] = ivmOutAvg
			case sqlast.AggMin:
				cols[i] = ivmOutMin
			case sqlast.AggMax:
				cols[i] = ivmOutMax
			default:
				return nil
			}
		}
		return cols
	case MatViewIVMEquiJoin:
		if len(cols) != 3 {
			return nil
		}
		return []ivmOutColKind{ivmOutKey, ivmOutLeftVal, ivmOutRightVal}
	default:
		return nil
	}
}

func (d *database) dropMatViewIVMLocked(name string) {
	if tr, ok := d.matViewIVM[name]; ok {
		delete(d.matViewIVM, name)
		tr.Close()
	}
}

func (d *database) closeAllMatViewIVMLocked() {
	for name, tr := range d.matViewIVM {
		tr.Close()
		delete(d.matViewIVM, name)
	}
	d.matViewIVM = nil
}

// RegisterMatViewIVM registers an incremental DBSP tracker for materialized
// view name and seeds it with base (nil for an empty starting state).
// Unsupported view shapes remain registered with NeedsFullRefresh=true so
// REFRESH MATERIALIZED VIEW seamlessly falls back to full refresh.
func (c *conn) RegisterMatViewIVM(name string, base *query.ZSet) (*MatViewIVMTracker, error) {
	d := c.db
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, fmt.Errorf("vibedb: database is closed")
	}
	tbl := d.tables.get(name)
	if tbl == nil || !tbl.meta.isMaterializedView() {
		return nil, fmt.Errorf("vibedb: %q is not a materialized view", name)
	}
	if prev, ok := d.matViewIVM[name]; ok {
		prev.Close()
	}
	mv := tbl.meta.MaterializedView
	tr := NewMatViewIVMTracker(name, mv.Query)
	tr.outputs = slices.Clone(mv.Outputs)
	tr.colKinds = classifyIVMOutputCols(tr.plan.Kind, mv.Query, tr.outputs)
	if tr.SupportsIncremental() && base != nil {
		tr.ResetIncrementalState(base)
		tr.fullRefreshes = 0
	}
	if d.matViewIVM == nil {
		d.matViewIVM = make(map[string]*MatViewIVMTracker)
	}
	d.matViewIVM[name] = tr
	return tr, nil
}

// QueueMatViewIVMDelta stages a base-table Z-Set delta (and optional right
// delta for equijoin views) to be applied on the next REFRESH MATERIALIZED VIEW.
func (c *conn) QueueMatViewIVMDelta(name string, leftDelta, rightDelta *query.ZSet) error {
	d := c.db
	d.mu.RLock()
	tr := d.matViewIVM[name]
	d.mu.RUnlock()
	if tr == nil {
		return fmt.Errorf("vibedb: materialized view %q has no IVM tracker", name)
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if !tr.SupportsIncremental() || tr.needsFullRefresh {
		return nil
	}
	if leftDelta != nil && leftDelta.Len() > 0 {
		if tr.pendingLeft == nil {
			tr.pendingLeft = leftDelta.Clone()
		} else {
			tr.pendingLeft.Merge(leftDelta)
		}
	}
	if rightDelta != nil && rightDelta.Len() > 0 {
		if tr.pendingRight == nil {
			tr.pendingRight = rightDelta.Clone()
		} else {
			tr.pendingRight.Merge(rightDelta)
		}
	}
	return nil
}

func (c *conn) tryBuildIncrementalMatView(
	ctx context.Context,
	tr *MatViewIVMTracker,
	candidate *table,
) (*matViewStore, bool, error) {
	if tr == nil {
		return nil, false, nil
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if !tr.SupportsIncremental() || tr.needsFullRefresh || len(tr.colKinds) == 0 ||
		(tr.pendingLeft == nil && tr.pendingRight == nil) {
		return nil, false, nil
	}
	var applied bool
	if tr.plan.Kind == MatViewIVMEquiJoin {
		applied, _ = tr.RefreshJoinIncremental(tr.pendingLeft, tr.pendingRight)
	} else if tr.pendingRight == nil {
		applied, _ = tr.RefreshIncremental(tr.pendingLeft)
	}
	tr.clearPendingLocked()
	if !applied {
		return nil, false, nil
	}
	docs, ok := encodeMatViewIVMDocs(tr)
	if !ok {
		tr.needsFullRefresh = true
		tr.fallbackReason = "negative multiplicity or unsupported output encoding"
		return nil, false, nil
	}
	b, err := c.writeMatViewDocs(ctx, candidate, docs)
	if err != nil {
		tr.needsFullRefresh = true
		tr.fallbackReason = err.Error()
		return nil, false, err
	}
	return b, true, nil
}

func appendIVMGroupField(dst []byte, kind ivmOutColKind, r query.DBSPGroupResult) []byte {
	switch kind {
	case ivmOutKey:
		return strconv.AppendInt(dst, r.Key, 10)
	case ivmOutCountAll:
		return strconv.AppendInt(dst, r.CountAll, 10)
	case ivmOutCountVal:
		return strconv.AppendInt(dst, r.CountVal, 10)
	case ivmOutSum:
		return appendIVMIntOrNull(dst, r.Sum, r.CountVal == 0)
	case ivmOutAvg:
		if !r.HasAvg {
			return append(dst, "null"...)
		}
		return strconv.AppendFloat(dst, r.Avg, 'g', -1, 64)
	case ivmOutMin:
		return appendIVMIntOrNull(dst, r.Min, !r.HasMinMax)
	default:
		return appendIVMIntOrNull(dst, r.Max, !r.HasMinMax)
	}
}

func encodeMatViewIVMDocs(tr *MatViewIVMTracker) ([]seedDocument, bool) {
	keyJSON := make([][]byte, len(tr.outputs))
	for i, name := range tr.outputs {
		keyJSON[i] = appendJSONString(nil, name)
	}
	var docs []seedDocument
	var buf []byte
	emitRow := func(weight int64, writeFields func([]byte) []byte) bool {
		if weight < 0 {
			return false
		}
		for range weight {
			k := string(appendMatViewRowKey(nil, uint64(len(docs))))
			buf = append(writeFields(append(buf[:0], '{')), '}')
			docs = append(docs, seedDocument{key: k, document: append([]byte(nil), buf...)})
		}
		return true
	}
	appendKV := func(dst []byte, idx int, v int64, isNull bool) []byte {
		if idx > 0 {
			dst = append(dst, ',')
		}
		return appendIVMIntOrNull(append(append(dst, keyJSON[idx]...), ':'), v, isNull)
	}
	switch tr.plan.Kind {
	case MatViewIVMFilterProject:
		for _, e := range tr.rows.Entries() {
			if !emitRow(e.Weight, func(dst []byte) []byte {
				dst = appendKV(dst, 0, e.Row.Key, false)
				return appendKV(dst, 1, e.Row.Val, e.Row.ValNull)
			}) {
				return nil, false
			}
		}
	case MatViewIVMGroupAgg:
		for _, r := range tr.agg.Results() {
			if !emitRow(1, func(dst []byte) []byte {
				for i, kind := range tr.colKinds {
					if i > 0 {
						dst = append(dst, ',')
					}
					dst = appendIVMGroupField(append(append(dst, keyJSON[i]...), ':'), kind, r)
				}
				return dst
			}) {
				return nil, false
			}
		}
	case MatViewIVMEquiJoin:
		for _, e := range tr.out.Entries() {
			if !emitRow(e.Weight, func(dst []byte) []byte {
				dst = appendKV(dst, 0, e.Row.Key, false)
				dst = appendKV(dst, 1, e.Row.LeftVal, e.Row.LeftNull)
				return appendKV(dst, 2, e.Row.RightVal, e.Row.RightNull)
			}) {
				return nil, false
			}
		}
	default:
		return nil, false
	}
	return docs, true
}

func appendIVMIntOrNull(dst []byte, v int64, isNull bool) []byte {
	if isNull {
		return append(dst, "null"...)
	}
	return strconv.AppendInt(dst, v, 10)
}

func (c *conn) writeMatViewDocs(ctx context.Context, candidate *table, docs []seedDocument) (*matViewStore, error) {
	b, err := c.createMatViewStore(ctx, candidate)
	if err != nil {
		return nil, err
	}
	b.rows = int64(len(docs))
	step := max(b.collection.MaxBatchDocuments(), 1)
	for i := 0; i < len(docs) && err == nil; i += step {
		chunk := docs[i:min(i+step, len(docs))]
		err = b.collection.Update(func(batch *durable.WriteBatch) error {
			for _, doc := range chunk {
				if putErr := batch.Put([]byte(doc.key), doc.document); putErr != nil {
					return putErr
				}
			}
			return nil
		})
	}
	if err != nil {
		c.db.mu.Lock()
		defer c.db.mu.Unlock()
		if dErr := b.discardLocked(c.db); dErr != nil {
			err = fmt.Errorf("%w; discard: %v", err, dErr)
		}
		return nil, err
	}
	return b, nil
}
