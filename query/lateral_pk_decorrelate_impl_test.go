package query

import (
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"math/bits"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// LateralPKTableInfo declares the primary-key and optional soft-delete metadata
// required to prove a correlated LATERAL subquery returns at most one row.
type LateralPKTableInfo struct {
	TableName     string
	TenantCol     string
	PKCol         string
	SoftDeleteCol string
	HasUniquePK   bool
	PKNullFree    bool
}

// LateralPKDeclineReason explains why DetectLateralPKDecorrelationReason
// declined to rewrite a statement.
type LateralPKDeclineReason uint8

const (
	LateralPKDeclineNone LateralPKDeclineReason = iota
	LateralPKDeclineInvalidInput
	LateralPKDeclineJoinKind
	LateralPKDeclineJoinCond
	LateralPKDeclineInnerShape
	LateralPKDeclineLimitNotOne
	LateralPKDeclineMissingPKPredicate
	LateralPKDeclineUnsupportedPredicate
	LateralPKDeclineVolatileExpr
	LateralPKDeclineOrderByMismatch
	LateralPKDeclineOuterCTE
)

// LateralPKDecorrelationPlan captures verified rewrite metadata produced by
// DetectLateralPKDecorrelation.
type LateralPKDecorrelationPlan struct {
	OuterAlias           string
	InnerAlias           string
	InnerTableName       string
	OuterKeyCol          string
	TenantIsParam        bool
	TenantParamOrdinal   int
	TenantLiteral        string
	FilterSoftDelete     bool
	SoftDeleteCol        string
	OuterCTEName         string
	OuterCTEMaterialized bool
	OuterCTELimit        int64
	RowOrderCol          string
	ElideRowNumber       bool
	ElideOrderBy         bool
	InnerProjectedCols   []string
}

// DetectLateralPKDecorrelation reports whether stmt matches the single-row
// correlated PK lookup shape.
func DetectLateralPKDecorrelation(stmt *sqlast.SelectStmt, info LateralPKTableInfo) (LateralPKDecorrelationPlan, bool) {
	plan, reason := DetectLateralPKDecorrelationReason(stmt, info)
	return plan, reason == LateralPKDeclineNone
}

// DetectLateralPKDecorrelationReason runs the same strict proof check as
// DetectLateralPKDecorrelation and returns the specific decline reason.
func DetectLateralPKDecorrelationReason(stmt *sqlast.SelectStmt, info LateralPKTableInfo) (LateralPKDecorrelationPlan, LateralPKDeclineReason) {
	var plan LateralPKDecorrelationPlan
	if stmt == nil || info.TableName == "" || info.TenantCol == "" || info.PKCol == "" || !info.HasUniquePK {
		return plan, LateralPKDeclineInvalidInput
	}
	if stmt.Set != nil || stmt.Distinct || stmt.GroupBy != nil || stmt.Having != nil || len(stmt.Windows) > 0 || stmt.LockMode != 0 {
		return plan, LateralPKDeclineInnerShape
	}
	if len(stmt.From) != 2 {
		return plan, LateralPKDeclineJoinKind
	}
	outerRef, innerRef := &stmt.From[0], &stmt.From[1]
	if innerRef.Join != sqlast.JoinInner {
		return plan, LateralPKDeclineJoinKind
	}
	if innerRef.Kind != sqlast.RelationDerived || innerRef.Query == nil || innerRef.Lateral == nil {
		return plan, LateralPKDeclineInnerShape
	}
	if innerRef.On == nil || innerRef.On.Using || innerRef.On.Expr == nil ||
		innerRef.On.Expr.Kind != sqlast.ExprConstant || !innerRef.On.Expr.Value.Bool {
		return plan, LateralPKDeclineJoinCond
	}

	projCols, reason := validateLateralPKInner(innerRef.Query, info)
	if reason != LateralPKDeclineNone {
		return plan, reason
	}
	if reason = parseLateralPKWhere(innerRef.Query.Where, innerRef.Lateral, info, &plan); reason != LateralPKDeclineNone {
		return plan, reason
	}
	if reason = inspectLateralPKCTE(stmt, outerRef, &plan); reason != LateralPKDeclineNone {
		return plan, reason
	}
	if reason = validateLateralPKOrderBy(stmt, &plan); reason != LateralPKDeclineNone {
		return plan, reason
	}
	plan.OuterAlias, plan.InnerAlias = outerRef.Alias, innerRef.Alias
	plan.InnerTableName, plan.SoftDeleteCol, plan.InnerProjectedCols = info.TableName, info.SoftDeleteCol, projCols
	return plan, LateralPKDeclineNone
}

func validateLateralPKInner(inner *sqlast.SelectStmt, info LateralPKTableInfo) ([]string, LateralPKDeclineReason) {
	if inner.Set != nil || inner.With != nil || inner.Distinct || inner.GroupBy != nil ||
		inner.Having != nil || len(inner.OrderBy) > 0 || len(inner.Windows) > 0 ||
		inner.Offset != nil || inner.LockMode != 0 ||
		len(inner.From) != 1 || inner.From[0].Kind != sqlast.RelationTable ||
		inner.From[0].Lateral != nil || inner.From[0].Name != info.TableName ||
		len(inner.Columns) == 0 {
		return nil, LateralPKDeclineInnerShape
	}
	if inner.Limit == nil || inner.Limit.Kind != sqlast.OperandNumber {
		return nil, LateralPKDeclineLimitNotOne
	}
	if limVal, err := strconv.ParseInt(inner.Limit.Text, 10, 64); err != nil || limVal != 1 {
		return nil, LateralPKDeclineLimitNotOne
	}
	projCols := make([]string, 0, len(inner.Columns))
	for i := range inner.Columns {
		col := &inner.Columns[i]
		if col.Agg != sqlast.AggNone || col.Window != nil {
			return nil, LateralPKDeclineInnerShape
		}
		if col.Scalar != nil {
			if lateralScalarHasFunc(col.Scalar) {
				return nil, LateralPKDeclineVolatileExpr
			}
			continue
		}
		if col.Path == nil || col.Path.Source != 0 {
			return nil, LateralPKDeclineInnerShape
		}
		name := col.Alias
		if name == "" {
			if len(col.Path.Segments) == 1 && !col.Path.Segments[0].IsIndex {
				name = col.Path.Segments[0].Key
			} else {
				name = "*"
			}
		}
		projCols = append(projCols, name)
	}
	return projCols, LateralPKDeclineNone
}

func parseLateralPKWhere(where *sqlast.Expr, spec *sqlast.CorrelationSpec, info LateralPKTableInfo, plan *LateralPKDecorrelationPlan) LateralPKDeclineReason {
	if where == nil {
		return LateralPKDeclineMissingPKPredicate
	}
	var hasTenant, hasPK bool
	for _, term := range lateralFlattenAnd(where, nil) {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.Path == nil {
				return LateralPKDeclineUnsupportedPredicate
			}
			colName, ok := lateralSimpleCol(term.Path)
			if !ok {
				return LateralPKDeclineUnsupportedPredicate
			}
			if colName == info.TenantCol {
				if hasTenant || term.RightPath != nil || term.Subquery != nil {
					return LateralPKDeclineUnsupportedPredicate
				}
				switch term.Value.Kind {
				case sqlast.OperandParam:
					plan.TenantIsParam, plan.TenantParamOrdinal = true, term.Value.Ordinal
				case sqlast.OperandString, sqlast.OperandNumber:
					plan.TenantLiteral = term.Value.Text
				default:
					return LateralPKDeclineUnsupportedPredicate
				}
				hasTenant = true
			} else if colName == info.PKCol {
				if hasPK || term.RightPath == nil || term.Subquery != nil {
					return LateralPKDeclineUnsupportedPredicate
				}
				bIdx := correlationReferenceBinding(spec, term.RightPath)
				if bIdx < 0 || bIdx >= len(spec.Bindings) {
					return LateralPKDeclineMissingPKPredicate
				}
				b := spec.Bindings[bIdx]
				if b.Depth != 1 || b.Source != 0 || len(b.Segments) != 1 || b.Segments[0].IsIndex || b.Segments[0].Key == "" {
					return LateralPKDeclineMissingPKPredicate
				}
				plan.OuterKeyCol, hasPK = b.Segments[0].Key, true
			} else {
				return LateralPKDeclineUnsupportedPredicate
			}
		case sqlast.ExprIsNull:
			colName, ok := lateralSimpleCol(term.Path)
			if term.Negated || info.SoftDeleteCol == "" || !ok || colName != info.SoftDeleteCol || plan.FilterSoftDelete {
				return LateralPKDeclineUnsupportedPredicate
			}
			plan.FilterSoftDelete = true
		default:
			return LateralPKDeclineUnsupportedPredicate
		}
	}
	if !hasTenant || !hasPK {
		return LateralPKDeclineMissingPKPredicate
	}
	return LateralPKDeclineNone
}

func inspectLateralPKCTE(stmt *sqlast.SelectStmt, outerRef *sqlast.TableRef, plan *LateralPKDecorrelationPlan) LateralPKDeclineReason {
	if stmt.With == nil {
		return LateralPKDeclineNone
	}
	if stmt.With.Recursive || len(stmt.With.CTEs) != 1 {
		return LateralPKDeclineOuterCTE
	}
	cte := &stmt.With.CTEs[0]
	if outerRef.Name != cte.Name || cte.Query == nil {
		return LateralPKDeclineOuterCTE
	}
	plan.OuterCTEName = cte.Name
	plan.OuterCTEMaterialized = cte.Materialization == sqlast.CTEMaterialized
	if cte.Query.Limit != nil && cte.Query.Limit.Kind == sqlast.OperandNumber {
		if v, err := strconv.ParseInt(cte.Query.Limit.Text, 10, 64); err == nil && v >= 0 {
			plan.OuterCTELimit = v
		}
	}
	for i := range cte.Query.Columns {
		if c := &cte.Query.Columns[i]; c.Window != nil && c.Window.Kind == sqlast.WindowRowNumber {
			plan.RowOrderCol = c.Alias
			if plan.RowOrderCol == "" {
				plan.RowOrderCol = "row_number"
			}
			break
		}
	}
	return LateralPKDeclineNone
}

func validateLateralPKOrderBy(stmt *sqlast.SelectStmt, plan *LateralPKDecorrelationPlan) LateralPKDeclineReason {
	if len(stmt.OrderBy) == 0 {
		return LateralPKDeclineNone
	}
	if len(stmt.OrderBy) != 1 || stmt.OrderBy[0].Desc || stmt.OrderBy[0].Scalar != nil {
		return LateralPKDeclineOrderByMismatch
	}
	ordName := ""
	if stmt.OrderBy[0].Path != nil {
		ordName, _ = lateralSimpleCol(stmt.OrderBy[0].Path)
	} else if out := stmt.OrderBy[0].Output; out >= 1 && out <= len(stmt.Columns) {
		oc := &stmt.Columns[out-1]
		if oc.Alias != "" {
			ordName = oc.Alias
		} else if oc.Path != nil {
			ordName, _ = lateralSimpleCol(oc.Path)
		}
	}
	if ordName == "" || plan.RowOrderCol == "" || ordName != plan.RowOrderCol {
		return LateralPKDeclineOrderByMismatch
	}
	plan.ElideOrderBy, plan.ElideRowNumber = true, true
	return LateralPKDeclineNone
}

func lateralFlattenAnd(e *sqlast.Expr, dst []*sqlast.Expr) []*sqlast.Expr {
	if e == nil {
		return dst
	}
	if e.Kind == sqlast.ExprAnd {
		for _, k := range e.Kids {
			dst = lateralFlattenAnd(k, dst)
		}
		return dst
	}
	return append(dst, e)
}

func lateralSimpleCol(p *sqlast.PathExpr) (string, bool) {
	if p == nil || len(p.Segments) != 1 || p.Segments[0].IsIndex || p.Segments[0].Key == "" {
		return "", false
	}
	return p.Segments[0].Key, true
}

func lateralScalarHasFunc(e *sqlast.ScalarExpr) bool {
	return walkScalarExpr(e, func(n *sqlast.ScalarExpr) bool {
		if n.Kind != sqlast.ScalarFunc {
			return false
		}
		name := n.Value.Text
		return !sqlscalar.EqualFoldASCII(name, "abs") && !sqlscalar.EqualFoldASCII(name, "lower") &&
			!sqlscalar.EqualFoldASCII(name, "upper") && !sqlscalar.EqualFoldASCII(name, "coalesce")
	}, nil)
}

// ============================================================================
// Fused Zero-Alloc Batched PK Lookup Engine (0 unsafe, 0 B/op warm)
// ============================================================================

const (
	lateralPKCtrlEmpty = uint64(0x8080808080808080)
	lateralPKOnes      = uint64(0x0101010101010101)
	lateralPKLows      = uint64(0x7f7f7f7f7f7f7f7f)
	lateralPKSeed      = uint64(0x9e3779b97f4a7c15)
	lateralPKMul       = uint64(0xbf58476d1ce4e5b9)
)

// LateralPKEntityRow is a pointer-free entity record inserted into LateralPKTable.
type LateralPKEntityRow struct {
	TenantID  uint64
	ID        int64
	HasDelete bool
	DeletedAt int64
	Score     int64
}

// LateralPKOuterRow is a single outer tuple feeding the decorrelated LATERAL lookup.
type LateralPKOuterRow struct {
	EntityID int64
	IsNull   bool
	OuterTag int64
}

// LateralPKOutputRow is one joined output row emitted in exact outer order.
type LateralPKOutputRow struct {
	OuterIdx  uint32
	EntityIdx uint32
	OuterTag  int64
	EntityID  int64
	Score     int64
}

// LateralPKTable is a pointer-free, zero-unsafe, 8-way SWAR open-addressed
// primary-key index on (tenant_id, id).
type LateralPKTable struct {
	ctrls     []uint64
	slots     []uint32
	groupMask uint64
	tenants   []uint64
	ids       []int64
	hasDelete []uint8
	deletedAt []int64
	scores    []int64
}

// NewLateralPKTable builds a pointer-free (tenant_id, id) PK index over rows.
func NewLateralPKTable(rows []LateralPKEntityRow) *LateralPKTable {
	n := len(rows)
	groups := 1
	for groups*8 < (n*4+2)/3 {
		groups <<= 1
	}
	t := &LateralPKTable{
		ctrls: make([]uint64, groups), slots: make([]uint32, groups*8), groupMask: uint64(groups - 1),
		tenants: make([]uint64, n), ids: make([]int64, n),
		hasDelete: make([]uint8, n), deletedAt: make([]int64, n), scores: make([]int64, n),
	}
	for i := range t.ctrls {
		t.ctrls[i] = lateralPKCtrlEmpty
	}
	for i, r := range rows {
		t.tenants[i], t.ids[i], t.deletedAt[i], t.scores[i] = r.TenantID, r.ID, r.DeletedAt, r.Score
		if r.HasDelete {
			t.hasDelete[i] = 1
		}
		h := lateralPKHash(r.TenantID, r.ID)
		tag, g := uint8((h>>32)&0x7f), h&t.groupMask
		for {
			cw := t.ctrls[g]
			if empty := cw & lateralPKCtrlEmpty; empty != 0 {
				lane := bits.TrailingZeros64(empty) >> 3
				shift := uint(lane << 3)
				t.ctrls[g] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
				t.slots[g*8+uint64(lane)] = uint32(i + 1)
				break
			}
			g = (g + 1) & t.groupMask
		}
	}
	return t
}

func lateralPKHash(tenantID uint64, id int64) uint64 {
	hi, lo := bits.Mul64(tenantID^(uint64(id)*lateralPKSeed), lateralPKMul)
	return hi ^ lo
}

// Lookup probes (tenantID, id) using 8-way borrow-free SWAR control matching.
func (t *LateralPKTable) Lookup(tenantID uint64, id int64) (uint32, bool) {
	if t == nil || len(t.ctrls) == 0 {
		return 0, false
	}
	h := lateralPKHash(tenantID, id)
	g := h & t.groupMask
	return t.probeFrom(tenantID, id, h, g, t.ctrls[g])
}

func (t *LateralPKTable) probeFrom(tenantID uint64, id int64, h, g, cw uint64) (uint32, bool) {
	rep := lateralPKOnes * uint64((h>>32)&0x7f)
	ctrls, slots, tenants, ids, mask := t.ctrls, t.slots, t.tenants, t.ids, t.groupMask
	for {
		x := cw ^ rep
		match := ^(((x & lateralPKLows) + lateralPKLows) | x) & lateralPKCtrlEmpty
		base := g * 8
		for match != 0 {
			lane := bits.TrailingZeros64(match) >> 3
			idx := slots[base+uint64(lane)] - 1
			if tenants[idx] == tenantID && ids[idx] == id {
				return idx, true
			}
			match &= match - 1
		}
		if cw&lateralPKCtrlEmpty != 0 {
			return 0, false
		}
		g = (g + 1) & mask
		cw = ctrls[g]
	}
}

// LateralPKScratch holds caller-owned reusable buffers and execution counters.
type LateralPKScratch struct {
	Out            []LateralPKOutputRow
	Hits           uint64
	Misses         uint64
	NullSkipped    uint64
	DeletedSkipped uint64
}

// ExecuteInner evaluates the decorrelated inner JOIN LATERAL primary-key
// lookup in exact outer row order with 0 B/op warm when sc.Out has capacity.
func (table *LateralPKTable) ExecuteInner(
	tenantID uint64, outer []LateralPKOuterRow, filterSoftDelete bool, outerLimit int, sc *LateralPKScratch,
) []LateralPKOutputRow {
	if sc == nil {
		sc = &LateralPKScratch{}
	}
	sc.Out = sc.Out[:0]
	sc.Hits, sc.Misses, sc.NullSkipped, sc.DeletedSkipped = 0, 0, 0, 0
	if table == nil || len(table.ctrls) == 0 || len(outer) == 0 {
		return sc.Out
	}
	n := len(outer)
	if outerLimit > 0 && outerLimit < n {
		n = outerLimit
	}
	out, ctrls, hasDelete, scores, mask := sc.Out, table.ctrls, table.hasDelete, table.scores, table.groupMask
	emit := func(outerIdx int, orow LateralPKOuterRow, idx uint32, ok bool) {
		if !ok {
			sc.Misses++
			return
		}
		if filterSoftDelete && hasDelete[idx] != 0 {
			sc.DeletedSkipped++
			return
		}
		sc.Hits++
		out = append(out, LateralPKOutputRow{
			OuterIdx: uint32(outerIdx), EntityIdx: idx, OuterTag: orow.OuterTag, EntityID: orow.EntityID, Score: scores[idx],
		})
	}
	probeOne := func(outerIdx int, orow LateralPKOuterRow) {
		if orow.IsNull {
			sc.NullSkipped++
			return
		}
		h := lateralPKHash(tenantID, orow.EntityID)
		g := h & mask
		idx, ok := table.probeFrom(tenantID, orow.EntityID, h, g, ctrls[g])
		emit(outerIdx, orow, idx, ok)
	}
	i := 0
	for ; i+4 <= n; i += 4 {
		o0, o1, o2, o3 := outer[i], outer[i+1], outer[i+2], outer[i+3]
		if !o0.IsNull && !o1.IsNull && !o2.IsNull && !o3.IsNull {
			h0, h1 := lateralPKHash(tenantID, o0.EntityID), lateralPKHash(tenantID, o1.EntityID)
			h2, h3 := lateralPKHash(tenantID, o2.EntityID), lateralPKHash(tenantID, o3.EntityID)
			g0, g1, g2, g3 := h0&mask, h1&mask, h2&mask, h3&mask
			hs := [4]uint64{h0, h1, h2, h3}
			gs := [4]uint64{g0, g1, g2, g3}
			cws := [4]uint64{ctrls[g0], ctrls[g1], ctrls[g2], ctrls[g3]}
			os := [4]LateralPKOuterRow{o0, o1, o2, o3}
			for j := range 4 {
				idx, ok := table.probeFrom(tenantID, os[j].EntityID, hs[j], gs[j], cws[j])
				emit(i+j, os[j], idx, ok)
			}
			continue
		}
		for j := range 4 {
			probeOne(i+j, outer[i+j])
		}
	}
	for ; i < n; i++ {
		probeOne(i, outer[i])
	}
	sc.Out = out
	return out
}
