package query

import (
	"math/bits"
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// LateralPKTableInfo declares the primary-key and optional soft-delete metadata
// required to prove that a correlated LATERAL subquery returns at most one row
// per outer tuple.
type LateralPKTableInfo struct {
	TableName     string
	TenantCol     string // e.g. "tenant_id"
	PKCol         string // e.g. "id"
	SoftDeleteCol string // optional, e.g. "deleted_at"
	HasUniquePK   bool   // true iff (TenantCol, PKCol) is a verified UNIQUE/PRIMARY KEY
	PKNullFree    bool   // true iff PKCol is NOT NULL
}

// LateralPKDeclineReason explains why DetectLateralPKDecorrelationReason
// declined to rewrite a statement. Every non-zero reason fails closed to the
// general nested-loop LATERAL execution path.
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

// LateralPKDecorrelationPlan captures the verified rewrite metadata produced by
// DetectLateralPKDecorrelation. When ElideRowNumber and ElideOrderBy are true,
// the fused executor replaces ROW_NUMBER() materialization, nested-loop
// LATERAL re-execution, and the final ORDER BY _row_order sort with a single
// batched PK lookup in exact outer order.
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
// correlated PK lookup shape:
//
//	[WITH filtered AS [MATERIALIZED] (... ROW_NUMBER() OVER (...) AS _row_order ... LIMIT K)]
//	SELECT ...
//	FROM filtered
//	JOIN LATERAL (
//	    SELECT ... FROM entities
//	    WHERE tenant_id = ? AND id = filtered.entity_id [AND deleted_at IS NULL]
//	    LIMIT 1
//	) AS e ON true
//	[ORDER BY _row_order ASC]
//
// Any shape violation, missing PK proof, non-INNER join, extra predicate,
// volatile expression, or unsupported ORDER BY fails closed with ok=false.
func DetectLateralPKDecorrelation(stmt *sqlast.SelectStmt, info LateralPKTableInfo) (LateralPKDecorrelationPlan, bool) {
	plan, reason := DetectLateralPKDecorrelationReason(stmt, info)
	return plan, reason == LateralPKDeclineNone
}

// DetectLateralPKDecorrelationReason runs the same strict proof check as
// DetectLateralPKDecorrelation and returns the specific decline reason on failure.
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

	outerRef := &stmt.From[0]
	innerRef := &stmt.From[1]
	if innerRef.Join != sqlast.JoinInner {
		return plan, LateralPKDeclineJoinKind
	}
	if innerRef.Kind != sqlast.RelationDerived || innerRef.Query == nil || innerRef.Lateral == nil {
		return plan, LateralPKDeclineInnerShape
	}
	// Require ON true with no residual or extra join predicates.
	if innerRef.On == nil || innerRef.On.Using || innerRef.On.Expr == nil ||
		innerRef.On.Expr.Kind != sqlast.ExprConstant || !innerRef.On.Expr.Value.Bool {
		return plan, LateralPKDeclineJoinCond
	}

	inner := innerRef.Query
	if inner.Set != nil || inner.With != nil || inner.Distinct || inner.GroupBy != nil ||
		inner.Having != nil || len(inner.OrderBy) > 0 || len(inner.Windows) > 0 ||
		inner.Offset != nil || inner.LockMode != 0 {
		return plan, LateralPKDeclineInnerShape
	}
	if len(inner.From) != 1 || inner.From[0].Kind != sqlast.RelationTable ||
		inner.From[0].Lateral != nil || inner.From[0].Name != info.TableName {
		return plan, LateralPKDeclineInnerShape
	}
	// Must have exact literal LIMIT 1.
	if inner.Limit == nil || inner.Limit.Kind != sqlast.OperandNumber {
		return plan, LateralPKDeclineLimitNotOne
	}
	limVal, err := strconv.ParseInt(inner.Limit.Text, 10, 64)
	if err != nil || limVal != 1 {
		return plan, LateralPKDeclineLimitNotOne
	}

	// Validate inner SELECT projections contain no aggregates, windows, or volatile functions.
	if len(inner.Columns) == 0 {
		return plan, LateralPKDeclineInnerShape
	}
	projCols := make([]string, 0, len(inner.Columns))
	for i := range inner.Columns {
		col := &inner.Columns[i]
		if col.Agg != sqlast.AggNone || col.Window != nil {
			return plan, LateralPKDeclineInnerShape
		}
		if col.Scalar != nil {
			if lateralScalarHasFunc(col.Scalar) {
				return plan, LateralPKDeclineVolatileExpr
			}
			continue
		}
		if col.Path == nil || col.Path.Source != 0 {
			return plan, LateralPKDeclineInnerShape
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

	// Parse inner WHERE strictly as AND conjunction of:
	//   tenant_id = <param | literal>
	//   id = <correlated outer column>
	//   [deleted_at IS NULL]
	if inner.Where == nil {
		return plan, LateralPKDeclineMissingPKPredicate
	}
	var hasTenant, hasPK, hasSoftDel bool
	var tenantIsParam bool
	var tenantParamOrd int
	var tenantLit, outerKeyCol string
	terms := lateralFlattenAnd(inner.Where, nil)
	for _, term := range terms {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.Path == nil {
				return plan, LateralPKDeclineUnsupportedPredicate
			}
			colName, ok := lateralSimpleCol(term.Path)
			if !ok {
				return plan, LateralPKDeclineUnsupportedPredicate
			}
			if colName == info.TenantCol {
				if hasTenant || term.RightPath != nil || term.Subquery != nil {
					return plan, LateralPKDeclineUnsupportedPredicate
				}
				switch term.Value.Kind {
				case sqlast.OperandParam:
					tenantIsParam = true
					tenantParamOrd = term.Value.Ordinal
				case sqlast.OperandString, sqlast.OperandNumber:
					tenantLit = term.Value.Text
				default:
					return plan, LateralPKDeclineUnsupportedPredicate
				}
				hasTenant = true
				continue
			}
			if colName == info.PKCol {
				if hasPK || term.RightPath == nil || term.Subquery != nil {
					return plan, LateralPKDeclineUnsupportedPredicate
				}
				// Verify RightPath is a correlated outer binding referencing From[0].
				outerCol, bound := lateralLookupOuterBinding(innerRef.Lateral, term.RightPath)
				if !bound {
					return plan, LateralPKDeclineMissingPKPredicate
				}
				outerKeyCol = outerCol
				hasPK = true
				continue
			}
			return plan, LateralPKDeclineUnsupportedPredicate

		case sqlast.ExprIsNull:
			if term.Negated || info.SoftDeleteCol == "" || term.Path == nil {
				return plan, LateralPKDeclineUnsupportedPredicate
			}
			colName, ok := lateralSimpleCol(term.Path)
			if !ok || colName != info.SoftDeleteCol || hasSoftDel {
				return plan, LateralPKDeclineUnsupportedPredicate
			}
			hasSoftDel = true

		default:
			return plan, LateralPKDeclineUnsupportedPredicate
		}
	}
	if !hasTenant || !hasPK {
		return plan, LateralPKDeclineMissingPKPredicate
	}

	// Inspect optional outer WITH CTE for redundant ROW_NUMBER() + LIMIT K.
	var cteName, rowOrderCol string
	var cteMat bool
	var cteLimit int64
	if stmt.With != nil {
		if stmt.With.Recursive || len(stmt.With.CTEs) != 1 {
			return plan, LateralPKDeclineOuterCTE
		}
		cte := &stmt.With.CTEs[0]
		if outerRef.Name != cte.Name || cte.Query == nil {
			return plan, LateralPKDeclineOuterCTE
		}
		cteName = cte.Name
		cteMat = cte.Materialization == sqlast.CTEMaterialized
		if cte.Query.Limit != nil && cte.Query.Limit.Kind == sqlast.OperandNumber {
			if v, err := strconv.ParseInt(cte.Query.Limit.Text, 10, 64); err == nil && v >= 0 {
				cteLimit = v
			}
		}
		for i := range cte.Query.Columns {
			c := &cte.Query.Columns[i]
			if c.Window != nil && c.Window.Kind == sqlast.WindowRowNumber {
				if c.Alias != "" {
					rowOrderCol = c.Alias
				} else {
					rowOrderCol = "row_number"
				}
				break
			}
		}
	}

	// Verify outer ORDER BY (if present) only orders ascending by the CTE's _row_order column.
	var elideRowNum, elideOrderBy bool
	if len(stmt.OrderBy) > 0 {
		if len(stmt.OrderBy) != 1 || stmt.OrderBy[0].Desc || stmt.OrderBy[0].Scalar != nil {
			return plan, LateralPKDeclineOrderByMismatch
		}
		ordName := ""
		if stmt.OrderBy[0].Path != nil {
			if name, ok := lateralSimpleCol(stmt.OrderBy[0].Path); ok {
				ordName = name
			}
		} else if stmt.OrderBy[0].Output >= 1 && stmt.OrderBy[0].Output <= len(stmt.Columns) {
			oc := &stmt.Columns[stmt.OrderBy[0].Output-1]
			if oc.Alias != "" {
				ordName = oc.Alias
			} else if oc.Path != nil {
				ordName, _ = lateralSimpleCol(oc.Path)
			}
		}
		if ordName == "" || (rowOrderCol != "" && ordName != rowOrderCol) {
			return plan, LateralPKDeclineOrderByMismatch
		}
		if rowOrderCol == "" {
			// Accept direct _row_order ordering even without a WITH clause.
			return plan, LateralPKDeclineOrderByMismatch
		}
		elideOrderBy = true
		elideRowNum = true
	}

	plan = LateralPKDecorrelationPlan{
		OuterAlias:           outerRef.Alias,
		InnerAlias:           innerRef.Alias,
		InnerTableName:       info.TableName,
		OuterKeyCol:          outerKeyCol,
		TenantIsParam:        tenantIsParam,
		TenantParamOrdinal:   tenantParamOrd,
		TenantLiteral:        tenantLit,
		FilterSoftDelete:     hasSoftDel,
		SoftDeleteCol:        info.SoftDeleteCol,
		OuterCTEName:         cteName,
		OuterCTEMaterialized: cteMat,
		OuterCTELimit:        cteLimit,
		RowOrderCol:          rowOrderCol,
		ElideRowNumber:       elideRowNum,
		ElideOrderBy:         elideOrderBy,
		InnerProjectedCols:   projCols,
	}
	return plan, LateralPKDeclineNone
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

func lateralLookupOuterBinding(spec *sqlast.CorrelationSpec, rp *sqlast.PathExpr) (string, bool) {
	if spec == nil || rp == nil {
		return "", false
	}
	for _, ref := range spec.References {
		if ref.Path == rp && ref.Binding >= 0 && ref.Binding < len(spec.Bindings) {
			b := spec.Bindings[ref.Binding]
			if b.Depth == 1 && b.Source == 0 && len(b.Segments) == 1 && !b.Segments[0].IsIndex && b.Segments[0].Key != "" {
				return b.Segments[0].Key, true
			}
			return "", false
		}
	}
	return "", false
}

func lateralScalarHasFunc(e *sqlast.ScalarExpr) bool {
	if e == nil {
		return false
	}
	if e.Kind == sqlast.ScalarFunc {
		// Conservatively decline any function call unless provably immutable.
		name := e.Value.Text
		if !equalFoldASCII(name, "abs") && !equalFoldASCII(name, "lower") &&
			!equalFoldASCII(name, "upper") && !equalFoldASCII(name, "coalesce") {
			return true
		}
	}
	if lateralScalarHasFunc(e.Left) || lateralScalarHasFunc(e.Right) {
		return true
	}
	for _, w := range e.Whens {
		if lateralScalarHasFunc(w.Result) {
			return true
		}
	}
	return false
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

// LateralPKTable is a 100% pointer-free (noscan), zero-unsafe, 8-way SWAR
// open-addressed primary-key index on (tenant_id, id) backed by flat SoA slices.
type LateralPKTable struct {
	ctrls     []uint64 // len = numGroups (8 ctrl bytes/word, 0x80 == empty)
	slots     []uint32 // len = numGroups * 8 (1-based row index, 0 == empty)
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
	needSlots := (n*4 + 2) / 3 // <= 75% load
	groups := 1
	for groups*8 < needSlots {
		groups <<= 1
	}
	t := &LateralPKTable{
		ctrls:     make([]uint64, groups),
		slots:     make([]uint32, groups*8),
		groupMask: uint64(groups - 1),
		tenants:   make([]uint64, n),
		ids:       make([]int64, n),
		hasDelete: make([]uint8, n),
		deletedAt: make([]int64, n),
		scores:    make([]int64, n),
	}
	for i := range t.ctrls {
		t.ctrls[i] = lateralPKCtrlEmpty
	}
	for i, r := range rows {
		t.tenants[i] = r.TenantID
		t.ids[i] = r.ID
		if r.HasDelete {
			t.hasDelete[i] = 1
		}
		t.deletedAt[i] = r.DeletedAt
		t.scores[i] = r.Score
		h := lateralPKHash(r.TenantID, r.ID)
		tag := uint8((h >> 32) & 0x7f)
		g := h & t.groupMask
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
	x := tenantID ^ (uint64(id) * lateralPKSeed)
	hi, lo := bits.Mul64(x, lateralPKMul)
	return hi ^ lo
}

// Lookup probes (tenantID, id) using 8-way borrow-free SWAR control matching.
// Returns (rowIdx, true) on hit, or (0, false) on miss. Zero unsafe, zero allocs.
func (t *LateralPKTable) Lookup(tenantID uint64, id int64) (uint32, bool) {
	if t == nil || len(t.ctrls) == 0 {
		return 0, false
	}
	h := lateralPKHash(tenantID, id)
	tag := uint8((h >> 32) & 0x7f)
	rep := lateralPKOnes * uint64(tag)
	g := h & t.groupMask
	mask := t.groupMask
	for {
		cw := t.ctrls[g]
		x := cw ^ rep
		match := ^(((x & lateralPKLows) + lateralPKLows) | x) & lateralPKCtrlEmpty
		base := g * 8
		for match != 0 {
			lane := bits.TrailingZeros64(match) >> 3
			idx := t.slots[base+uint64(lane)] - 1
			if t.tenants[idx] == tenantID && t.ids[idx] == id {
				return idx, true
			}
			match &= match - 1
		}
		if cw&lateralPKCtrlEmpty != 0 {
			return 0, false
		}
		g = (g + 1) & mask
	}
}

// LateralPKScratch holds caller-owned reusable buffers and execution counters
// so LateralPKTable.ExecuteInner runs with 0 B/op, 0 allocs/op warm.
type LateralPKScratch struct {
	Out            []LateralPKOutputRow
	Hits           uint64
	Misses         uint64
	NullSkipped    uint64
	DeletedSkipped uint64
}

// ExecuteInner evaluates the decorrelated inner JOIN LATERAL
// primary-key lookup in exact outer row order without ROW_NUMBER()
// materialization or ORDER BY _row_order sorting.
//
// Missing and soft-deleted entities (when filterSoftDelete is true) are dropped
// to match inner JOIN LATERAL semantics. Duplicate outer keys preserve their
// exact outer order. Allocates 0 B/op, 0 allocs/op when sc.Out has capacity.
func (table *LateralPKTable) ExecuteInner(
	tenantID uint64,
	outer []LateralPKOuterRow,
	filterSoftDelete bool,
	outerLimit int,
	sc *LateralPKScratch,
) []LateralPKOutputRow {
	if sc == nil {
		sc = &LateralPKScratch{}
	}
	sc.Out = sc.Out[:0]
	sc.Hits = 0
	sc.Misses = 0
	sc.NullSkipped = 0
	sc.DeletedSkipped = 0
	if table == nil || len(table.ctrls) == 0 || len(outer) == 0 {
		return sc.Out
	}
	n := len(outer)
	if outerLimit > 0 && outerLimit < n {
		n = outerLimit
	}
	out := sc.Out
	ctrls := table.ctrls
	slots := table.slots
	tenants := table.tenants
	ids := table.ids
	hasDelete := table.hasDelete
	scores := table.scores
	mask := table.groupMask

	lookup := func(id int64) (uint32, bool) {
		h := lateralPKHash(tenantID, id)
		tag := uint8((h >> 32) & 0x7f)
		rep := lateralPKOnes * uint64(tag)
		g := h & mask
		for {
			cw := ctrls[g]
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
		}
	}

	i := 0
	// 4-way batched SWAR probe overlaps independent ctrl-word cache misses
	// while emitting matched output rows in exact outer order.
	for ; i+4 <= n; i += 4 {
		o0, o1, o2, o3 := outer[i], outer[i+1], outer[i+2], outer[i+3]
		if !o0.IsNull && !o1.IsNull && !o2.IsNull && !o3.IsNull {
			h0 := lateralPKHash(tenantID, o0.EntityID)
			h1 := lateralPKHash(tenantID, o1.EntityID)
			h2 := lateralPKHash(tenantID, o2.EntityID)
			h3 := lateralPKHash(tenantID, o3.EntityID)
			cw0 := ctrls[h0&mask]
			cw1 := ctrls[h1&mask]
			cw2 := ctrls[h2&mask]
			cw3 := ctrls[h3&mask]

			hs := [4]uint64{h0, h1, h2, h3}
			cws := [4]uint64{cw0, cw1, cw2, cw3}
			os := [4]LateralPKOuterRow{o0, o1, o2, o3}
			for j := range 4 {
				h := hs[j]
				orow := os[j]
				tag := uint8((h >> 32) & 0x7f)
				rep := lateralPKOnes * uint64(tag)
				g := h & mask
				cw := cws[j]
				var idx uint32
				var ok bool
				for {
					x := cw ^ rep
					match := ^(((x & lateralPKLows) + lateralPKLows) | x) & lateralPKCtrlEmpty
					base := g * 8
					for match != 0 {
						lane := bits.TrailingZeros64(match) >> 3
						cand := slots[base+uint64(lane)] - 1
						if tenants[cand] == tenantID && ids[cand] == orow.EntityID {
							idx = cand
							ok = true
							break
						}
						match &= match - 1
					}
					if ok || cw&lateralPKCtrlEmpty != 0 {
						break
					}
					g = (g + 1) & mask
					cw = ctrls[g]
				}
				if !ok {
					sc.Misses++
					continue
				}
				if filterSoftDelete && hasDelete[idx] != 0 {
					sc.DeletedSkipped++
					continue
				}
				sc.Hits++
				out = append(out, LateralPKOutputRow{
					OuterIdx:  uint32(i + j),
					EntityIdx: idx,
					OuterTag:  orow.OuterTag,
					EntityID:  orow.EntityID,
					Score:     scores[idx],
				})
			}
			continue
		}
		for j := range 4 {
			orow := outer[i+j]
			if orow.IsNull {
				sc.NullSkipped++
				continue
			}
			idx, ok := lookup(orow.EntityID)
			if !ok {
				sc.Misses++
				continue
			}
			if filterSoftDelete && hasDelete[idx] != 0 {
				sc.DeletedSkipped++
				continue
			}
			sc.Hits++
			out = append(out, LateralPKOutputRow{
				OuterIdx:  uint32(i + j),
				EntityIdx: idx,
				OuterTag:  orow.OuterTag,
				EntityID:  orow.EntityID,
				Score:     scores[idx],
			})
		}
	}
	for ; i < n; i++ {
		orow := outer[i]
		if orow.IsNull {
			sc.NullSkipped++
			continue
		}
		idx, ok := lookup(orow.EntityID)
		if !ok {
			sc.Misses++
			continue
		}
		if filterSoftDelete && hasDelete[idx] != 0 {
			sc.DeletedSkipped++
			continue
		}
		sc.Hits++
		out = append(out, LateralPKOutputRow{
			OuterIdx:  uint32(i),
			EntityIdx: idx,
			OuterTag:  orow.OuterTag,
			EntityID:  orow.EntityID,
			Score:     scores[idx],
		})
	}
	sc.Out = out
	return out
}
