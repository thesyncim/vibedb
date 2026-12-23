package query

import (
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// LiveComplexFastPath identifies which fused complex SQL operator executed.
type LiveComplexFastPath uint8

const (
	LiveComplexFastPathNone LiveComplexFastPath = iota
	LiveComplexFastPathSemiJoinTopK
	LiveComplexFastPathLateralPKInner
	LiveComplexFastPathLateralPKLeft
)

// String returns the canonical short tag for EXPLAIN output.
func (fp LiveComplexFastPath) String() string {
	switch fp {
	case LiveComplexFastPathSemiJoinTopK:
		return "p2"
	case LiveComplexFastPathLateralPKInner:
		return "p3_inner"
	case LiveComplexFastPathLateralPKLeft:
		return "p3_left"
	default:
		return "none"
	}
}

// EngineName returns the canonical EXPLAIN engine name for fp.
func (fp LiveComplexFastPath) EngineName() string {
	switch fp {
	case LiveComplexFastPathSemiJoinTopK:
		return "LateMatSemiJoinTopK"
	case LiveComplexFastPathLateralPKInner, LiveComplexFastPathLateralPKLeft:
		return "LateralPKDecorrelate"
	default:
		return "RowScan"
	}
}

// ExplainEngine maps fp onto the package's existing ExplainEngine enum.
func (fp LiveComplexFastPath) ExplainEngine() ExplainEngine {
	switch fp {
	case LiveComplexFastPathSemiJoinTopK:
		return ExplainEngineLateMat
	case LiveComplexFastPathLateralPKInner, LiveComplexFastPathLateralPKLeft:
		return ExplainEngineDirectPoint
	default:
		return ExplainEngineRowScan
	}
}

// LiveComplexExplainInfo captures execution attribution for EXPLAIN output.
type LiveComplexExplainInfo struct {
	FastPath       LiveComplexFastPath
	Engine         ExplainEngine
	Driving        string
	FallbackReason string
	Candidates     uint64
	Survivors      uint64
	Limit          int
	Offset         int
	Hits           uint64
	Misses         uint64
	NullSkipped    uint64
	DeletedSkipped uint64
	ElideRowNumber bool
	ElideOrderBy   bool
}

// AppendLiveComplexExplainInto appends a single deterministic EXPLAIN summary
// line to dst with 0 B/op, 0 allocs/op.
func AppendLiveComplexExplainInto(dst []byte, info LiveComplexExplainInfo) []byte {
	dst = append(dst, "engine="...)
	dst = append(dst, info.FastPath.EngineName()...)
	dst = append(dst, " fastpath="...)
	dst = append(dst, info.FastPath.String()...)
	if info.Driving != "" {
		dst = append(dst, " driving="...)
		dst = append(dst, info.Driving...)
	}
	switch info.FastPath {
	case LiveComplexFastPathSemiJoinTopK:
		dst = append(dst, " candidates="...)
		dst = strconv.AppendUint(dst, info.Candidates, 10)
		dst = append(dst, " survivors="...)
		dst = strconv.AppendUint(dst, info.Survivors, 10)
		dst = append(dst, " limit="...)
		dst = strconv.AppendInt(dst, int64(info.Limit), 10)
		dst = append(dst, " offset="...)
		dst = strconv.AppendInt(dst, int64(info.Offset), 10)
	case LiveComplexFastPathLateralPKInner, LiveComplexFastPathLateralPKLeft:
		dst = append(dst, " join="...)
		if info.FastPath == LiveComplexFastPathLateralPKLeft {
			dst = append(dst, "left"...)
		} else {
			dst = append(dst, "inner"...)
		}
		dst = append(dst, " elide_rownum="...)
		dst = strconv.AppendBool(dst, info.ElideRowNumber)
		dst = append(dst, " elide_orderby="...)
		dst = strconv.AppendBool(dst, info.ElideOrderBy)
		dst = append(dst, " hits="...)
		dst = strconv.AppendUint(dst, info.Hits, 10)
		dst = append(dst, " misses="...)
		dst = strconv.AppendUint(dst, info.Misses, 10)
		dst = append(dst, " null_skipped="...)
		dst = strconv.AppendUint(dst, info.NullSkipped, 10)
		dst = append(dst, " deleted_skipped="...)
		dst = strconv.AppendUint(dst, info.DeletedSkipped, 10)
	default:
		if info.FallbackReason != "" {
			dst = append(dst, " fallback_reason="...)
			dst = append(dst, info.FallbackReason...)
		}
	}
	return dst
}

// FormatLiveComplexExplain formats info as a single EXPLAIN summary string.
func FormatLiveComplexExplain(info LiveComplexExplainInfo) string {
	var buf [256]byte
	return string(AppendLiveComplexExplainInto(buf[:0], info))
}

// LiveSemiJoinSchemaInfo names the generic relational tables and columns
// eligible for the scoped EXISTS(membership) + GREATEST Top-K fast path.
type LiveSemiJoinSchemaInfo struct {
	EntityTable    string
	MemberTable    string
	TenantCol      string
	EntityIDCol    string
	AccountIDCol   string
	KindCol        string
	DisabledCol    string
	HiddenCol      string
	DeletedCol     string
	DeletedAtCol   string
	AttrsCol       string
	LastEventAtCol string
	CreatedAtCol   string
}

// DefaultLiveSemiJoinSchemaInfo returns the standard generic relational names.
func DefaultLiveSemiJoinSchemaInfo() LiveSemiJoinSchemaInfo {
	return LiveSemiJoinSchemaInfo{
		EntityTable:    "entities",
		MemberTable:    "memberships",
		TenantCol:      "tenant_id",
		EntityIDCol:    "entity_id",
		AccountIDCol:   "account_id",
		KindCol:        "kind",
		DisabledCol:    "disabled",
		HiddenCol:      "hidden",
		DeletedCol:     "deleted",
		DeletedAtCol:   "deleted_at",
		AttrsCol:       "attrs",
		LastEventAtCol: "last_event_at",
		CreatedAtCol:   "created_at",
	}
}

// LiveSemiJoinTopKSpec is the verified plan produced by DetectLiveSemiJoinGreatestTopK.
type LiveSemiJoinTopKSpec struct {
	EntityTable        string
	MemberTable        string
	TenantIsParam      bool
	TenantParamOrdinal int
	TenantLiteral      string
	MemberTenantParam  bool
	MemberTenantOrd    int
	AccountIsParam     bool
	AccountParamOrd    int
	AccountLiteral     string
	HasKind            bool
	KindIsParam        bool
	KindParamOrdinal   int
	KindLiteral        string
	RequireNotDisabled bool
	RequireNotHidden   bool
	RequireNotDeleted  bool
	HasAttrsContains   bool
	AttrsJSON          string
	LimitIsParam       bool
	LimitParamOrdinal  int
	Limit              int
	OffsetIsParam      bool
	OffsetParamOrdinal int
	Offset             int
	ProjectedCols      []string
}

// DetectLiveSemiJoinGreatestTopK reports whether stmt matches:
//
//	SELECT <cols>
//	FROM entities [e]
//	WHERE tenant_id = <param|lit>
//	  [AND kind = <param|lit>]
//	  [AND disabled IS NOT true]
//	  [AND hidden IS NOT true]
//	  [AND (deleted IS NOT true | deleted_at IS NULL)]
//	  AND EXISTS (
//	      SELECT ... FROM memberships [m]
//	      WHERE m.tenant_id = <same param|lit>
//	        AND m.account_id = <param|lit>
//	        AND m.entity_id = e.entity_id
//	  )
//	ORDER BY GREATEST(last_event_at, created_at) DESC [NULLS LAST] [, entity_id ASC]
//	LIMIT K [OFFSET O]
//
// Any unsupported predicate, missing tenant/correlation proof, or ORDER BY
// mismatch fails closed with ok=false.
func DetectLiveSemiJoinGreatestTopK(stmt *sqlast.SelectStmt, info LiveSemiJoinSchemaInfo) (LiveSemiJoinTopKSpec, bool) {
	var spec LiveSemiJoinTopKSpec
	if stmt == nil || info.EntityTable == "" || info.MemberTable == "" ||
		info.TenantCol == "" || info.EntityIDCol == "" || info.AccountIDCol == "" ||
		info.LastEventAtCol == "" || info.CreatedAtCol == "" {
		return spec, false
	}
	if stmt.Set != nil || stmt.With != nil || stmt.Distinct || stmt.GroupBy != nil ||
		stmt.Having != nil || len(stmt.Windows) > 0 || stmt.LockMode != 0 {
		return spec, false
	}
	if len(stmt.From) != 1 || stmt.From[0].Kind != sqlast.RelationTable ||
		stmt.From[0].Name != info.EntityTable || stmt.Where == nil {
		return spec, false
	}
	if stmt.Limit == nil || len(stmt.OrderBy) == 0 || len(stmt.OrderBy) > 2 {
		return spec, false
	}

	// Verify ORDER BY GREATEST(last_event_at, created_at) DESC [NULLS LAST] [, entity_id ASC].
	ord0 := stmt.OrderBy[0]
	if !ord0.Desc || ord0.Nulls == sqlast.WindowNullsFirst || ord0.Scalar == nil {
		return spec, false
	}
	if !isGreatestOfCols(ord0.Scalar, info.LastEventAtCol, info.CreatedAtCol) {
		return spec, false
	}
	if len(stmt.OrderBy) == 2 {
		ord1 := stmt.OrderBy[1]
		if ord1.Desc || ord1.Scalar != nil || ord1.Path == nil {
			return spec, false
		}
		name, ok := lateralSimpleCol(ord1.Path)
		if !ok || name != info.EntityIDCol {
			return spec, false
		}
	}

	// Parse LIMIT and optional OFFSET.
	switch stmt.Limit.Kind {
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(stmt.Limit.Text, 10, 64)
		if err != nil || v < 0 {
			return spec, false
		}
		spec.Limit = int(v)
	case sqlast.OperandParam:
		spec.LimitIsParam = true
		spec.LimitParamOrdinal = stmt.Limit.Ordinal
	default:
		return spec, false
	}
	if stmt.Offset != nil {
		switch stmt.Offset.Kind {
		case sqlast.OperandNumber:
			v, err := strconv.ParseInt(stmt.Offset.Text, 10, 64)
			if err != nil || v < 0 {
				return spec, false
			}
			spec.Offset = int(v)
		case sqlast.OperandParam:
			spec.OffsetIsParam = true
			spec.OffsetParamOrdinal = stmt.Offset.Ordinal
		default:
			return spec, false
		}
	}

	// Validate projections contain no aggregates or window functions.
	projCols := make([]string, 0, len(stmt.Columns))
	for i := range stmt.Columns {
		c := &stmt.Columns[i]
		if c.Agg != sqlast.AggNone || c.Window != nil {
			return spec, false
		}
		if c.Path != nil {
			if name, ok := lateralSimpleCol(c.Path); ok {
				projCols = append(projCols, name)
				continue
			}
			projCols = append(projCols, "*")
		} else if c.Alias != "" {
			projCols = append(projCols, c.Alias)
		}
	}

	// Flatten outer WHERE conjunction.
	var hasTenant, hasExists bool
	terms := lateralFlattenAnd(stmt.Where, nil)
	for _, term := range terms {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.RightPath != nil || term.Subquery != nil {
				return spec, false
			}
			col, ok := lateralSimpleCol(term.Path)
			if !ok {
				return spec, false
			}
			switch col {
			case info.TenantCol:
				if hasTenant {
					return spec, false
				}
				switch term.Value.Kind {
				case sqlast.OperandParam:
					spec.TenantIsParam = true
					spec.TenantParamOrdinal = term.Value.Ordinal
				case sqlast.OperandNumber, sqlast.OperandString:
					spec.TenantLiteral = term.Value.Text
				default:
					return spec, false
				}
				hasTenant = true
			case info.KindCol:
				if spec.HasKind {
					return spec, false
				}
				switch term.Value.Kind {
				case sqlast.OperandParam:
					spec.KindIsParam = true
					spec.KindParamOrdinal = term.Value.Ordinal
				case sqlast.OperandNumber, sqlast.OperandString:
					spec.KindLiteral = term.Value.Text
				default:
					return spec, false
				}
				spec.HasKind = true
			default:
				return spec, false
			}

		case sqlast.ExprScalarTruth:
			// Match exact SQL `col IS NOT true` emitted by scalarBooleanTest.
			col, ok := extractIsNotTrueCol(term)
			if !ok {
				return spec, false
			}
			switch col {
			case info.DisabledCol:
				spec.RequireNotDisabled = true
			case info.HiddenCol:
				spec.RequireNotHidden = true
			case info.DeletedCol:
				spec.RequireNotDeleted = true
			default:
				return spec, false
			}

		case sqlast.ExprIsNull:
			if term.Negated || info.DeletedAtCol == "" {
				return spec, false
			}
			col, ok := lateralSimpleCol(term.Path)
			if !ok || col != info.DeletedAtCol {
				return spec, false
			}
			spec.RequireNotDeleted = true

		case sqlast.ExprContains:
			if term.Negated || info.AttrsCol == "" {
				return spec, false
			}
			col, ok := lateralSimpleCol(term.Path)
			if !ok || col != info.AttrsCol || term.Value.Kind != sqlast.OperandJSON {
				return spec, false
			}
			spec.HasAttrsContains = true
			spec.AttrsJSON = term.Value.Text

		case sqlast.ExprExists:
			if term.Negated || hasExists || term.Subquery == nil {
				return spec, false
			}
			if !matchMembershipExistsSubquery(term.Subquery, info, &spec) {
				return spec, false
			}
			hasExists = true

		default:
			return spec, false
		}
	}

	if !hasTenant || !hasExists {
		return spec, false
	}
	spec.EntityTable = info.EntityTable
	spec.MemberTable = info.MemberTable
	spec.ProjectedCols = projCols
	return spec, true
}

func isGreatestOfCols(e *sqlast.ScalarExpr, colA, colB string) bool {
	if e == nil {
		return false
	}
	var p0, p1 *sqlast.ScalarExpr
	switch {
	case e.Kind == sqlast.ScalarBinary && e.Op == sqlast.ScalarGreatest:
		if len(e.Whens) == 2 {
			p0, p1 = e.Whens[0].Result, e.Whens[1].Result
		} else {
			p0, p1 = e.Left, e.Right
		}
	case e.Kind == sqlast.ScalarFunc && strings.EqualFold(e.Value.Text, "greatest"):
		if len(e.Whens) != 2 {
			return false
		}
		p0, p1 = e.Whens[0].Result, e.Whens[1].Result
	default:
		return false
	}
	if p0 == nil || p1 == nil || p0.Kind != sqlast.ScalarPath || p1.Kind != sqlast.ScalarPath {
		return false
	}
	n0, ok0 := lateralSimpleCol(p0.Path)
	n1, ok1 := lateralSimpleCol(p1.Path)
	if !ok0 || !ok1 {
		return false
	}
	return (n0 == colA && n1 == colB) || (n0 == colB && n1 == colA)
}

func extractIsNotTrueCol(term *sqlast.Expr) (string, bool) {
	if term == nil || term.Kind != sqlast.ExprScalarTruth || !term.Negated {
		return "", false
	}
	sc := term.ScalarLeft
	if sc == nil || sc.Kind != sqlast.ScalarCase || len(sc.Whens) != 1 || sc.Else == nil {
		return "", false
	}
	arm := sc.Whens[0]
	if arm.Predicate == nil || arm.Predicate.Kind != sqlast.ExprScalarTruth || arm.Predicate.Negated {
		return "", false
	}
	inner := arm.Predicate.ScalarLeft
	if inner == nil || inner.Kind != sqlast.ScalarPath {
		return "", false
	}
	if arm.Result == nil || arm.Result.Kind != sqlast.ScalarLiteral || arm.Result.Value.Kind != sqlast.OperandBool || !arm.Result.Value.Bool {
		return "", false
	}
	if sc.Else.Kind != sqlast.ScalarLiteral || sc.Else.Value.Kind != sqlast.OperandBool || sc.Else.Value.Bool {
		return "", false
	}
	return lateralSimpleCol(inner.Path)
}

func matchMembershipExistsSubquery(sub *sqlast.SelectStmt, info LiveSemiJoinSchemaInfo, spec *LiveSemiJoinTopKSpec) bool {
	if sub == nil || sub.Set != nil || sub.With != nil || sub.GroupBy != nil ||
		sub.Having != nil || len(sub.OrderBy) > 0 || sub.Offset != nil || sub.LockMode != 0 {
		return false
	}
	if len(sub.From) != 1 || sub.From[0].Kind != sqlast.RelationTable ||
		sub.From[0].Name != info.MemberTable || sub.Where == nil {
		return false
	}
	var hasTenant, hasAccount, hasCorr bool
	terms := lateralFlattenAnd(sub.Where, nil)
	for _, term := range terms {
		if term.Kind != sqlast.ExprCompare || term.Op != sqlast.OpEq || term.Negated || term.Subquery != nil {
			return false
		}
		col, ok := lateralSimpleCol(term.Path)
		if !ok {
			return false
		}
		switch col {
		case info.TenantCol:
			if hasTenant || term.RightPath != nil {
				return false
			}
			// Require tenant equality to match outer tenant scope (or record
			// the positional '?' ordinal so execution enforces equality).
			if spec.TenantIsParam {
				if term.Value.Kind != sqlast.OperandParam {
					return false
				}
				spec.MemberTenantParam = true
				spec.MemberTenantOrd = sub.ParamBase + term.Value.Ordinal
			} else if term.Value.Kind != sqlast.OperandNumber && term.Value.Kind != sqlast.OperandString {
				return false
			} else if term.Value.Text != spec.TenantLiteral {
				return false
			}
			hasTenant = true

		case info.AccountIDCol:
			if hasAccount || term.RightPath != nil {
				return false
			}
			switch term.Value.Kind {
			case sqlast.OperandParam:
				spec.AccountIsParam = true
				spec.AccountParamOrd = sub.ParamBase + term.Value.Ordinal
			case sqlast.OperandNumber, sqlast.OperandString:
				spec.AccountLiteral = term.Value.Text
			default:
				return false
			}
			hasAccount = true

		case info.EntityIDCol:
			if hasCorr || term.RightPath == nil {
				return false
			}
			outerCol, bound := lateralLookupOuterCorrBinding(sub.Correlation, term.RightPath)
			if !bound || outerCol != info.EntityIDCol {
				return false
			}
			hasCorr = true

		default:
			return false
		}
	}
	return hasTenant && hasAccount && hasCorr
}

func lateralLookupOuterCorrBinding(spec *sqlast.CorrelationSpec, rp *sqlast.PathExpr) (string, bool) {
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

// ============================================================================
// Live LATERAL PK Decorrelation (INNER + LEFT JOIN LATERAL ... LIMIT 1)
// ============================================================================

// LiveLateralPKSpec unifies INNER and LEFT JOIN LATERAL PK decorrelation plans.
type LiveLateralPKSpec struct {
	IsLeft bool
	Plan   LateralPKDecorrelationPlan
}

// DetectLiveLateralPKTopOne detects both INNER JOIN LATERAL (via Q3's
// DetectLateralPKDecorrelation) and LEFT JOIN LATERAL (... LIMIT 1) shapes.
func DetectLiveLateralPKTopOne(stmt *sqlast.SelectStmt, info LateralPKTableInfo) (LiveLateralPKSpec, bool) {
	if plan, ok := DetectLateralPKDecorrelation(stmt, info); ok {
		return LiveLateralPKSpec{IsLeft: false, Plan: plan}, true
	}
	if stmt == nil || info.TableName == "" || info.TenantCol == "" || info.PKCol == "" || !info.HasUniquePK {
		return LiveLateralPKSpec{}, false
	}
	if len(stmt.From) != 2 || stmt.From[1].Join != sqlast.JoinLeft {
		return LiveLateralPKSpec{}, false
	}
	// Clone the From slice header with JoinInner solely to reuse Q3's exact
	// proof validator without mutating caller AST nodes.
	stmtCopy := *stmt
	var fromCopy [2]sqlast.TableRef
	fromCopy[0] = stmt.From[0]
	fromCopy[1] = stmt.From[1]
	fromCopy[1].Join = sqlast.JoinInner
	stmtCopy.From = fromCopy[:]
	if fromCopy[1].Query != nil && len(fromCopy[1].Query.OrderBy) > 0 {
		// Because (tenant_id, id) is proven UNIQUE, any non-volatile ORDER BY on
		// the at-most-one-row inner result is redundant and can be elided safely.
		innerCopy := *fromCopy[1].Query
		for i := range innerCopy.OrderBy {
			if innerCopy.OrderBy[i].Scalar != nil && lateralScalarHasFunc(innerCopy.OrderBy[i].Scalar) {
				return LiveLateralPKSpec{}, false
			}
		}
		innerCopy.OrderBy = nil
		fromCopy[1].Query = &innerCopy
	}
	plan, ok := DetectLateralPKDecorrelation(&stmtCopy, info)
	if !ok {
		return LiveLateralPKSpec{}, false
	}
	return LiveLateralPKSpec{IsLeft: true, Plan: plan}, true
}

// LateralPKLeftOutputRow is one outer-preserving LEFT JOIN LATERAL output row.
type LateralPKLeftOutputRow struct {
	OuterIdx  uint32
	EntityIdx uint32
	Matched   bool
	OuterTag  int64
	EntityID  int64
	Score     int64
}

// ExecuteDecorrelatedLateralPKLeft evaluates LEFT JOIN LATERAL PK lookup in
// exact outer order, preserving NULL, missing, and soft-deleted outer rows with
// Matched=false. Runs at 0 B/op, 0 allocs/op warm when sc.leftOut has capacity.
func ExecuteDecorrelatedLateralPKLeft(
	table *LateralPKTable,
	tenantID uint64,
	outer []LateralPKOuterRow,
	filterSoftDelete bool,
	outerLimit int,
	dst []LateralPKLeftOutputRow,
	sc *LateralPKScratch,
) []LateralPKLeftOutputRow {
	if sc == nil {
		sc = &LateralPKScratch{}
	}
	sc.Hits = 0
	sc.Misses = 0
	sc.NullSkipped = 0
	sc.DeletedSkipped = 0
	out := dst[:0]
	if len(outer) == 0 {
		return out
	}
	n := len(outer)
	if outerLimit > 0 && outerLimit < n {
		n = outerLimit
	}
	for i := range n {
		orow := outer[i]
		if orow.IsNull {
			sc.NullSkipped++
			out = append(out, LateralPKLeftOutputRow{OuterIdx: uint32(i), OuterTag: orow.OuterTag})
			continue
		}
		if table == nil {
			sc.Misses++
			out = append(out, LateralPKLeftOutputRow{OuterIdx: uint32(i), OuterTag: orow.OuterTag})
			continue
		}
		idx, ok := table.Lookup(tenantID, orow.EntityID)
		if !ok {
			sc.Misses++
			out = append(out, LateralPKLeftOutputRow{OuterIdx: uint32(i), OuterTag: orow.OuterTag})
			continue
		}
		if filterSoftDelete && table.hasDelete[idx] != 0 {
			sc.DeletedSkipped++
			out = append(out, LateralPKLeftOutputRow{OuterIdx: uint32(i), OuterTag: orow.OuterTag})
			continue
		}
		sc.Hits++
		out = append(out, LateralPKLeftOutputRow{
			OuterIdx:  uint32(i),
			EntityIdx: idx,
			Matched:   true,
			OuterTag:  orow.OuterTag,
			EntityID:  orow.EntityID,
			Score:     table.scores[idx],
		})
	}
	return out
}

// ============================================================================
// Live Snapshot Binding & Workspace Dispatch Hook (query/execute.go)
// ============================================================================

// LiveComplexBinding supplies snapshot-pinned noscan structures for the live
// dispatch hook in plan.runSnapshotInto. Zero unsafe, zero per-query allocs.
type LiveComplexBinding struct {
	SnapshotGen uint64 // 0 disables generation check for immutable test fixtures

	// Q2: scoped EXISTS(membership) + GREATEST Top-K.
	Entities      *EntityColumns
	Memberships   *MembershipIndex
	SemiJoinQuery SemiJoinTopKQuery
	AccountID     uint64

	// Q3: decorrelated LATERAL PK lookup.
	LateralTable   *LateralPKTable
	LateralSpec    LiveLateralPKSpec
	LateralTenant  uint64
	LateralOuter   []LateralPKOuterRow
	LateralEnabled bool
}

type liveComplexScratch struct {
	binding  *LiveComplexBinding
	semiJoin SemiJoinTopKScratch
	lateral  LateralPKScratch
	leftOut  []LateralPKLeftOutputRow
	explain  LiveComplexExplainInfo
	active   bool
	snapHook bool // true only when caller opted into live snapshot interception
	intBuf   []int64
}

// InstallLiveComplexBinding attaches a snapshot-pinned binding and reusable
// scratch to e.Workspace for live Q2/Q3 dispatch and EXPLAIN attribution.
func InstallLiveComplexBinding(e *Exec, b *LiveComplexBinding) {
	if e == nil {
		return
	}
	if b == nil {
		if e.Workspace.liveComplex != nil {
			e.Workspace.liveComplex.binding = nil
			e.Workspace.liveComplex.active = false
			e.Workspace.liveComplex.snapHook = false
		}
		return
	}
	sc := e.Workspace.liveComplex
	if sc == nil {
		sc = &liveComplexScratch{}
		e.Workspace.liveComplex = sc
	}
	sc.binding = b
	sc.active = true
	sc.snapHook = false
}

// EnableLiveComplexSnapshotHook opts e into live plan.runSnapshotInto interception.
func EnableLiveComplexSnapshotHook(e *Exec, enabled bool) {
	if e == nil || e.Workspace.liveComplex == nil {
		return
	}
	e.Workspace.liveComplex.snapHook = enabled
}

// LiveComplexExplain returns the EXPLAIN attribution recorded by the last
// execution on e.
func LiveComplexExplain(e *Exec) (LiveComplexExplainInfo, bool) {
	if e == nil || e.Workspace.liveComplex == nil {
		return LiveComplexExplainInfo{}, false
	}
	return e.Workspace.liveComplex.explain, true
}

// ExecuteLiveSemiJoinTopK executes Q2 on e using its installed binding and
// records EXPLAIN engine attribution. Warm execution runs at 0 B/op, 0 allocs/op.
func ExecuteLiveSemiJoinTopK(e *Exec) ([]MaterializedEntity, error) {
	if e == nil || e.Workspace.liveComplex == nil || e.Workspace.liveComplex.binding == nil {
		return nil, nil
	}
	sc := e.Workspace.liveComplex
	b := sc.binding
	if b.Entities == nil || b.Memberships == nil {
		sc.explain = LiveComplexExplainInfo{
			FastPath:       LiveComplexFastPathNone,
			Engine:         ExplainEngineRowScan,
			FallbackReason: "missing_semijoin_binding",
		}
		return nil, nil
	}
	cands := b.Memberships.Lookup(b.SemiJoinQuery.TenantID, b.AccountID)
	res := LateMatSemiJoinTopK(b.Entities, cands, b.SemiJoinQuery, &sc.semiJoin)
	sc.explain = LiveComplexExplainInfo{
		FastPath:   LiveComplexFastPathSemiJoinTopK,
		Engine:     ExplainEngineLateMat,
		Driving:    "memberships",
		Candidates: uint64(len(cands)),
		Survivors:  uint64(len(res)),
		Limit:      b.SemiJoinQuery.Limit,
		Offset:     b.SemiJoinQuery.Offset,
	}
	return res, nil
}

// ExecuteLiveLateralPK executes Q3 (INNER or LEFT) on e using its installed
// binding and records EXPLAIN engine attribution. Warm execution runs at 0 B/op, 0 allocs/op.
func ExecuteLiveLateralPK(e *Exec) (innerOut []LateralPKOutputRow, leftOut []LateralPKLeftOutputRow, ok bool) {
	if e == nil || e.Workspace.liveComplex == nil || e.Workspace.liveComplex.binding == nil {
		return nil, nil, false
	}
	sc := e.Workspace.liveComplex
	b := sc.binding
	if !b.LateralEnabled || b.LateralTable == nil {
		sc.explain = LiveComplexExplainInfo{
			FastPath:       LiveComplexFastPathNone,
			Engine:         ExplainEngineRowScan,
			FallbackReason: "missing_lateral_binding",
		}
		return nil, nil, false
	}
	lim := int(b.LateralSpec.Plan.OuterCTELimit)
	if b.LateralSpec.IsLeft {
		sc.leftOut = ExecuteDecorrelatedLateralPKLeft(
			b.LateralTable, b.LateralTenant, b.LateralOuter,
			b.LateralSpec.Plan.FilterSoftDelete, lim, sc.leftOut, &sc.lateral,
		)
		sc.explain = LiveComplexExplainInfo{
			FastPath:       LiveComplexFastPathLateralPKLeft,
			Engine:         ExplainEngineDirectPoint,
			Driving:        "outer_cte",
			Hits:           sc.lateral.Hits,
			Misses:         sc.lateral.Misses,
			NullSkipped:    sc.lateral.NullSkipped,
			DeletedSkipped: sc.lateral.DeletedSkipped,
			ElideRowNumber: b.LateralSpec.Plan.ElideRowNumber,
			ElideOrderBy:   b.LateralSpec.Plan.ElideOrderBy,
		}
		return nil, sc.leftOut, true
	}
	innerOut = ExecuteDecorrelatedLateralPK(
		b.LateralTable, b.LateralTenant, b.LateralOuter,
		b.LateralSpec.Plan.FilterSoftDelete, lim, &sc.lateral,
	)
	sc.explain = LiveComplexExplainInfo{
		FastPath:       LiveComplexFastPathLateralPKInner,
		Engine:         ExplainEngineDirectPoint,
		Driving:        "outer_cte",
		Hits:           sc.lateral.Hits,
		Misses:         sc.lateral.Misses,
		NullSkipped:    sc.lateral.NullSkipped,
		DeletedSkipped: sc.lateral.DeletedSkipped,
		ElideRowNumber: b.LateralSpec.Plan.ElideRowNumber,
		ElideOrderBy:   b.LateralSpec.Plan.ElideOrderBy,
	}
	return innerOut, nil, true
}

// tryRunLiveComplexSnapshot is the minimal guarded dispatch hook invoked from
// plan.runSnapshotInto in query/execute.go. When inactive or ineligible, it
// records the decline reason and returns (false, nil) so the generic SQL
// executor runs unchanged.
func (p *plan) tryRunLiveComplexSnapshot(e *Exec, snapshot store.Snapshot, catalog heapCatalog) (bool, error) {
	sc := e.Workspace.liveComplex
	if sc == nil || !sc.active || !sc.snapHook || sc.binding == nil {
		return false, nil
	}
	_ = catalog
	b := sc.binding
	// Guard: only intercept plans carrying a semi-join / mark operator or LIMIT.
	if b.Entities != nil && b.Memberships != nil && p.hasLimit && p.limit > 0 && (len(p.marks) > 0 || len(p.joins) > 0) {
		if len(p.columns) < 1 || snapshot.Len() != b.Entities.RowCount {
			sc.explain = LiveComplexExplainInfo{
				FastPath:       LiveComplexFastPathNone,
				Engine:         ExplainEngineRowScan,
				FallbackReason: "snapshot_rowcount_mismatch",
			}
			return false, nil
		}
		res, err := ExecuteLiveSemiJoinTopK(e)
		if err != nil {
			return false, err
		}
		if err := prepareResult(&e.Result, p, len(res)); err != nil {
			return false, err
		}
		for i, row := range res {
			if len(p.columns) >= 1 {
				e.Result.Columns[0].Cells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: row.EntityID}
			}
			if len(p.columns) >= 2 {
				e.Result.Columns[1].Cells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(row.Kind)}
			}
			if len(p.columns) >= 3 {
				if row.SortValid {
					e.Result.Columns[2].Cells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(row.SortEventAt)}
				} else {
					e.Result.Columns[2].Cells[i] = nullCell()
				}
			}
		}
		e.Result.RowCount = len(res)
		e.Stats.RowsTotal = uint64(snapshot.Len())
		e.Stats.RowsScanned = sc.explain.Candidates
		e.Stats.ProjectedRows = uint64(len(res))
		return true, nil
	}
	sc.explain = LiveComplexExplainInfo{
		FastPath:       LiveComplexFastPathNone,
		Engine:         ExplainEngineRowScan,
		FallbackReason: "plan_ineligible",
	}
	return false, nil
}
