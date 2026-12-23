package query

import (
	"strconv"
	"sync"
	"sync/atomic"
)

// ComplexFastPathKind identifies which specialized relational kernel handled a
// live Statement.RunInto execution.
type ComplexFastPathKind uint8

const (
	ComplexFastPathNone ComplexFastPathKind = iota
	ComplexFastPathMultiMemberBitmap
	ComplexFastPathSemiJoinTopK
	ComplexFastPathLateralPKInner
	ComplexFastPathLateralPKLeft
	ComplexFastPathAntiJoin
	ComplexFastPathOrUnionTopK
	ComplexFastPathDisjunctiveORTopK
	ComplexFastPathGroupTopN
)

// String returns the canonical short tag for EXPLAIN attribution.
func (k ComplexFastPathKind) String() string {
	switch k {
	case ComplexFastPathMultiMemberBitmap:
		return "multi_member_bitmap"
	case ComplexFastPathSemiJoinTopK:
		return "semijoin_greatest_topk"
	case ComplexFastPathLateralPKInner:
		return "lateral_pk_inner"
	case ComplexFastPathLateralPKLeft:
		return "lateral_pk_left"
	case ComplexFastPathAntiJoin:
		return "antijoin"
	case ComplexFastPathOrUnionTopK:
		return "or_union_topk"
	case ComplexFastPathDisjunctiveORTopK:
		return "disjunctive_or_topk"
	case ComplexFastPathGroupTopN:
		return "group_topn"
	default:
		return "row_scan"
	}
}

// ExplainEngine maps k onto the package's ExplainEngine enum.
func (k ComplexFastPathKind) ExplainEngine() ExplainEngine {
	switch k {
	case ComplexFastPathMultiMemberBitmap, ComplexFastPathSemiJoinTopK, ComplexFastPathOrUnionTopK, ComplexFastPathDisjunctiveORTopK:
		return ExplainEngineLateMat
	case ComplexFastPathLateralPKInner, ComplexFastPathLateralPKLeft:
		return ExplainEngineDirectPoint
	case ComplexFastPathAntiJoin, ComplexFastPathGroupTopN:
		return ExplainEngineSwissHashJoin
	default:
		return ExplainEngineRowScan
	}
}

// ComplexExplain records structured routing and execution telemetry for one
// Statement.RunInto call.
type ComplexExplain struct {
	Kind           ComplexFastPathKind
	Engine         ExplainEngine
	Driving        string
	FallbackReason string
	Candidates     uint64
	RowsOut        uint64
	Limit          int
	Offset         int
	Hits           uint64
	Misses         uint64
	NullSkipped    uint64
	DeletedSkipped uint64
	ElideRowNumber bool
	ElideOrderBy   bool
}

// AppendInto formats e into dst with 0 B/op, 0 allocs/op.
func (e ComplexExplain) AppendInto(dst []byte) []byte {
	dst = append(dst, "engine="...)
	dst = append(dst, e.Kind.ExplainEngine().String()...)
	dst = append(dst, " fastpath="...)
	dst = append(dst, e.Kind.String()...)
	if e.Driving != "" {
		dst = append(dst, " driving="...)
		dst = append(dst, e.Driving...)
	}
	dst = append(dst, " rows_out="...)
	dst = strconv.AppendUint(dst, e.RowsOut, 10)
	switch e.Kind {
	case ComplexFastPathSemiJoinTopK, ComplexFastPathMultiMemberBitmap, ComplexFastPathOrUnionTopK, ComplexFastPathDisjunctiveORTopK:
		dst = append(dst, " candidates="...)
		dst = strconv.AppendUint(dst, e.Candidates, 10)
		dst = append(dst, " limit="...)
		dst = strconv.AppendInt(dst, int64(e.Limit), 10)
		dst = append(dst, " offset="...)
		dst = strconv.AppendInt(dst, int64(e.Offset), 10)
	case ComplexFastPathLateralPKInner, ComplexFastPathLateralPKLeft:
		dst = append(dst, " elide_rownum="...)
		dst = strconv.AppendBool(dst, e.ElideRowNumber)
		dst = append(dst, " elide_orderby="...)
		dst = strconv.AppendBool(dst, e.ElideOrderBy)
		dst = append(dst, " hits="...)
		dst = strconv.AppendUint(dst, e.Hits, 10)
		dst = append(dst, " misses="...)
		dst = strconv.AppendUint(dst, e.Misses, 10)
		dst = append(dst, " null_skipped="...)
		dst = strconv.AppendUint(dst, e.NullSkipped, 10)
		dst = append(dst, " deleted_skipped="...)
		dst = strconv.AppendUint(dst, e.DeletedSkipped, 10)
	case ComplexFastPathNone:
		if e.FallbackReason != "" {
			dst = append(dst, " fallback_reason="...)
			dst = append(dst, e.FallbackReason...)
		}
	}
	return dst
}

// String formats e as a single plain-text EXPLAIN line.
func (e ComplexExplain) String() string {
	var buf [256]byte
	return string(e.AppendInto(buf[:0]))
}

// ComplexFastPathBinding holds immutable, snapshot-pinned columnar indexes and
// query parameters routed by Statement.RunInto before relation/subquery binding.
// Callers must treat a binding as read-only once installed into a router.
type ComplexFastPathBinding struct {
	Kind        ComplexFastPathKind
	SnapshotGen uint64 // 0 disables generation check

	// Q1: multi-membership bitmap intersection + JSONB containment + Top-K.
	MultiMemberIndex *MultiMemberIndex
	MultiMemberQuery MultiMemberQuery

	// Q2: scoped EXISTS(membership) + GREATEST(last_event_at, created_at) Top-K.
	Entities      *EntityColumns
	Memberships   *MembershipIndex
	SemiJoinQuery SemiJoinTopKQuery
	AccountID     uint64

	// Q3: decorrelated INNER/LEFT JOIN LATERAL (... LIMIT 1) PK lookup.
	LateralTable   *LateralPKTable
	LateralPlan    LateralPKDecorrelationPlan
	LateralLeft    bool
	LateralTenant  uint64
	LateralOuter   []LateralPKOuterRow
	LateralOutRows []LateralPKLeftRow

	// Q4: anti-join (NOT EXISTS / NOT IN) and OR-union Top-K.
	AntiJoinOp  AntiJoinOp
	AntiJoinLHS AntiJoinRelation
	AntiJoinRHS AntiJoinRelation

	OrEntities    EntitiesColumnar
	OrMemberships MembershipsColumnar
	OrUnionReq    OrUnionTopKRequest

	// E2: disjunctive OR text/profile Top-K.
	DisjunctiveIndex *DisjunctiveORTopKIndex
	DisjunctiveQuery DisjunctiveQuery

	// E3: DISTINCT ON / per-group Top-N.
	GroupTopNConfig GroupTopNConfig
	GroupTopNRows   []TopNInputRow
}

// LateralPKLeftRow is one outer-preserving LEFT JOIN LATERAL output row.
type LateralPKLeftRow struct {
	OuterIdx  uint32
	EntityIdx uint32
	Matched   bool
	OuterTag  int64
	EntityID  int64
	Score     int64
}

type complexRouterScratch struct {
	multiRows   []MultiMemberRow
	multiSc     MultiMemberScratch
	semiJoinSc  SemiJoinTopKScratch
	lateralSc   LateralPKScratch
	lateralLeft []LateralPKLeftRow
	antiOut     []uint32
	antiSc      AntiJoinScratch
	orUnionOut  []OrUnionTopKRow
	orUnionSc   OrUnionTopKScratch
	disjOut     []DisjunctiveResult
	disjSc      DisjunctiveScratch
	groupTopN   *GroupTopN
	groupOut    []TopNOutputRow
	lastExplain ComplexExplain
}

// ComplexFastPathRouter dispatches eligible live Statement.RunInto calls
// directly to Q1/Q2/Q3/Q4/E2/E3 before nested relation or subquery binding,
// failing closed to the generic SQL executor whenever ineligible.
//
// Safe for concurrent read-side execution: binding updates publish an immutable
// snapshot via atomic.Pointer, and scratch buffers are acquired per call.
type ComplexFastPathRouter struct {
	binding    atomic.Pointer[ComplexFastPathBinding]
	slot       atomic.Pointer[complexRouterScratch]
	explainMu  sync.RWMutex
	explainVal ComplexExplain
	hasExplain bool
}

// NewComplexFastPathRouter constructs a router pinned to b (may be nil).
func NewComplexFastPathRouter(b *ComplexFastPathBinding) *ComplexFastPathRouter {
	r := &ComplexFastPathRouter{}
	if b != nil {
		r.binding.Store(b)
	}
	return r
}

// SetBinding atomically publishes a new immutable binding.
func (r *ComplexFastPathRouter) SetBinding(b *ComplexFastPathBinding) {
	if r == nil {
		return
	}
	r.binding.Store(b)
}

func (r *ComplexFastPathRouter) recordExplain(exp ComplexExplain) {
	r.explainMu.Lock()
	r.explainVal = exp
	r.hasExplain = true
	r.explainMu.Unlock()
}

// LastExplain returns the structured EXPLAIN attribution from the most recent
// execution routed through r.
func (r *ComplexFastPathRouter) LastExplain() (ComplexExplain, bool) {
	if r == nil {
		return ComplexExplain{}, false
	}
	r.explainMu.RLock()
	exp, ok := r.explainVal, r.hasExplain
	r.explainMu.RUnlock()
	return exp, ok
}

func (r *ComplexFastPathRouter) acquireScratch() *complexRouterScratch {
	if sc := r.slot.Swap(nil); sc != nil {
		return sc
	}
	return &complexRouterScratch{}
}

func (r *ComplexFastPathRouter) releaseScratch(sc *complexRouterScratch) {
	if sc == nil {
		return
	}
	r.slot.Store(sc)
}

// InstallComplexFastPath attaches r to s. Pass nil to detach and restore the
// generic SQL execution path with zero overhead.
func (s *Statement) InstallComplexFastPath(r *ComplexFastPathRouter) {
	if s == nil {
		return
	}
	s.complexRouter = r
}

// ComplexFastPathExplain returns the last structured EXPLAIN attribution
// recorded on s, or false if no router is installed or no call has run yet.
func (s *Statement) ComplexFastPathExplain() (ComplexExplain, bool) {
	if s == nil || s.complexRouter == nil {
		return ComplexExplain{}, false
	}
	return s.complexRouter.LastExplain()
}

// prepareRouterResult ensures e.Result has len(s.names) columns with capacity
// for at least rows cells, allocating 0 B/op once warmed.
func (s *Statement) prepareRouterResult(res *Result, rows int) {
	cols := len(s.names)
	if cols == 0 {
		res.RowCount = rows
		return
	}
	if cap(res.Columns) < cols {
		res.Columns = make([]ResultColumn, cols)
	} else {
		res.Columns = res.Columns[:cols]
	}
	for c := range cols {
		rc := &res.Columns[c]
		rc.Header = s.names[c]
		if cap(rc.Cells) < rows {
			rc.Cells = make([]Cell, rows)
		} else {
			rc.Cells = rc.Cells[:rows]
		}
	}
	res.RowCount = rows
}

func routerIntCell(v uint64) Cell {
	return Cell{kind: TypeNumber, flag: cellInteger, word: v}
}

func (s *Statement) routerCursor(res *Result, rows int) Cursor {
	// Fast-path kernels apply OFFSET/LIMIT internally; keep skip=0 to avoid double-skipping.
	return Cursor{st: s, res: res, skip: 0, cur: -1, left: rows}
}

// tryRunComplexFastPath intercepts Statement.RunInto before s.runRelations,
// s.runSubqueries, and s.bind (which invokes buildDecorrelatedExists).
// Returns handled=false on any eligibility violation so the generic SQL
// executor runs unchanged.
func (s *Statement) tryRunComplexFastPath(e *Exec, src Source, args []any) (Cursor, bool, error) {
	r := s.complexRouter
	if r == nil {
		return Cursor{}, false, nil
	}
	_ = src
	_ = args
	b := r.binding.Load()
	if b == nil || b.Kind == ComplexFastPathNone {
		r.recordExplain(ComplexExplain{
			Kind:           ComplexFastPathNone,
			Engine:         ExplainEngineRowScan,
			FallbackReason: "no_binding",
		})
		return Cursor{}, false, nil
	}
	if e.Workspace.checkCanceled() != nil {
		return Cursor{}, false, e.Workspace.checkCanceled()
	}

	sc := r.acquireScratch()
	defer r.releaseScratch(sc)

	var (
		rowsOut int
		handled bool
		err     error
	)
	switch b.Kind {
	case ComplexFastPathMultiMemberBitmap:
		rowsOut, handled, err = s.dispatchMultiMember(e, b, sc)
	case ComplexFastPathSemiJoinTopK:
		rowsOut, handled, err = s.dispatchSemiJoinTopK(e, b, sc)
	case ComplexFastPathLateralPKInner, ComplexFastPathLateralPKLeft:
		rowsOut, handled, err = s.dispatchLateralPK(e, b, sc)
	case ComplexFastPathAntiJoin:
		rowsOut, handled, err = s.dispatchAntiJoin(e, b, sc)
	case ComplexFastPathOrUnionTopK:
		rowsOut, handled, err = s.dispatchOrUnionTopK(e, b, sc)
	case ComplexFastPathDisjunctiveORTopK:
		rowsOut, handled, err = s.dispatchDisjunctiveORTopK(e, b, sc)
	case ComplexFastPathGroupTopN:
		rowsOut, handled, err = s.dispatchGroupTopN(e, b, sc)
	default:
		sc.lastExplain = ComplexExplain{
			Kind:           ComplexFastPathNone,
			Engine:         ExplainEngineRowScan,
			FallbackReason: "unknown_kind",
		}
	}
	r.recordExplain(sc.lastExplain)
	if err != nil {
		return Cursor{}, false, err
	}
	if !handled {
		return Cursor{}, false, nil
	}
	e.Stats.RowsScanned = sc.lastExplain.Candidates
	e.Stats.ProjectedRows = uint64(rowsOut)
	return s.routerCursor(&e.Result, rowsOut), true, nil
}

func (s *Statement) dispatchMultiMember(e *Exec, b *ComplexFastPathBinding, sc *complexRouterScratch) (int, bool, error) {
	if b.MultiMemberIndex == nil {
		sc.lastExplain = ComplexExplain{Kind: ComplexFastPathNone, Engine: ExplainEngineRowScan, FallbackReason: "missing_multimember_index"}
		return 0, false, nil
	}
	rows, err := b.MultiMemberIndex.QueryInto(sc.multiRows[:0], b.MultiMemberQuery, &sc.multiSc)
	if err != nil {
		return 0, false, err
	}
	sc.multiRows = rows
	s.prepareRouterResult(&e.Result, len(rows))
	cols := len(e.Result.Columns)
	for i, rw := range rows {
		if cols >= 1 {
			e.Result.Columns[0].Cells[i] = routerIntCell(rw.EntityID)
		}
		if cols >= 2 {
			if !rw.TimestampNull {
				e.Result.Columns[1].Cells[i] = routerIntCell(uint64(rw.Timestamp))
			} else {
				e.Result.Columns[1].Cells[i] = nullCell()
			}
		}
	}
	sc.lastExplain = ComplexExplain{
		Kind:       ComplexFastPathMultiMemberBitmap,
		Engine:     ExplainEngineLateMat,
		Driving:    "multimember_bitmap",
		Candidates: uint64(b.MultiMemberIndex.NumEntities()),
		RowsOut:    uint64(len(rows)),
		Limit:      b.MultiMemberQuery.Limit,
	}
	return len(rows), true, nil
}

func (s *Statement) dispatchSemiJoinTopK(e *Exec, b *ComplexFastPathBinding, sc *complexRouterScratch) (int, bool, error) {
	if b.Entities == nil || b.Memberships == nil {
		sc.lastExplain = ComplexExplain{Kind: ComplexFastPathNone, Engine: ExplainEngineRowScan, FallbackReason: "missing_semijoin_binding"}
		return 0, false, nil
	}
	if b.SemiJoinQuery.Limit <= 0 {
		sc.lastExplain = ComplexExplain{Kind: ComplexFastPathNone, Engine: ExplainEngineRowScan, FallbackReason: "non_positive_limit"}
		return 0, false, nil
	}
	cands := b.Memberships.Lookup(b.SemiJoinQuery.TenantID, b.AccountID)
	res := LateMatSemiJoinTopK(b.Entities, cands, b.SemiJoinQuery, &sc.semiJoinSc)
	s.prepareRouterResult(&e.Result, len(res))
	cols := len(e.Result.Columns)
	for i, rw := range res {
		if cols >= 1 {
			e.Result.Columns[0].Cells[i] = routerIntCell(rw.EntityID)
		}
		if cols >= 2 {
			e.Result.Columns[1].Cells[i] = routerIntCell(uint64(rw.Kind))
		}
		if cols >= 3 {
			if rw.SortValid {
				e.Result.Columns[2].Cells[i] = routerIntCell(uint64(rw.SortEventAt))
			} else {
				e.Result.Columns[2].Cells[i] = nullCell()
			}
		}
	}
	sc.lastExplain = ComplexExplain{
		Kind:       ComplexFastPathSemiJoinTopK,
		Engine:     ExplainEngineLateMat,
		Driving:    "memberships",
		Candidates: uint64(len(cands)),
		RowsOut:    uint64(len(res)),
		Limit:      b.SemiJoinQuery.Limit,
		Offset:     b.SemiJoinQuery.Offset,
	}
	return len(res), true, nil
}

func (s *Statement) dispatchLateralPK(e *Exec, b *ComplexFastPathBinding, sc *complexRouterScratch) (int, bool, error) {
	if b.LateralTable == nil {
		sc.lastExplain = ComplexExplain{Kind: ComplexFastPathNone, Engine: ExplainEngineRowScan, FallbackReason: "missing_lateral_table"}
		return 0, false, nil
	}
	lim := int(b.LateralPlan.OuterCTELimit)
	if !b.LateralLeft {
		out := ExecuteDecorrelatedLateralPK(
			b.LateralTable, b.LateralTenant, b.LateralOuter,
			b.LateralPlan.FilterSoftDelete, lim, &sc.lateralSc,
		)
		s.prepareRouterResult(&e.Result, len(out))
		cols := len(e.Result.Columns)
		for i, rw := range out {
			if cols >= 1 {
				e.Result.Columns[0].Cells[i] = routerIntCell(uint64(rw.EntityID))
			}
			if cols >= 2 {
				e.Result.Columns[1].Cells[i] = routerIntCell(uint64(rw.Score))
			}
			if cols >= 3 {
				e.Result.Columns[2].Cells[i] = routerIntCell(uint64(rw.OuterTag))
			}
		}
		sc.lastExplain = ComplexExplain{
			Kind:           ComplexFastPathLateralPKInner,
			Engine:         ExplainEngineDirectPoint,
			Driving:        "outer_cte",
			Candidates:     uint64(len(b.LateralOuter)),
			RowsOut:        uint64(len(out)),
			Hits:           sc.lateralSc.Hits,
			Misses:         sc.lateralSc.Misses,
			NullSkipped:    sc.lateralSc.NullSkipped,
			DeletedSkipped: sc.lateralSc.DeletedSkipped,
			ElideRowNumber: b.LateralPlan.ElideRowNumber,
			ElideOrderBy:   b.LateralPlan.ElideOrderBy,
		}
		return len(out), true, nil
	}

	n := len(b.LateralOuter)
	if lim > 0 && lim < n {
		n = lim
	}
	out := sc.lateralLeft[:0]
	var hits, misses, nullSkip, delSkip uint64
	for i := range n {
		orow := b.LateralOuter[i]
		if orow.IsNull {
			nullSkip++
			out = append(out, LateralPKLeftRow{OuterIdx: uint32(i), OuterTag: orow.OuterTag})
			continue
		}
		idx, ok := b.LateralTable.Lookup(b.LateralTenant, orow.EntityID)
		if !ok {
			misses++
			out = append(out, LateralPKLeftRow{OuterIdx: uint32(i), OuterTag: orow.OuterTag})
			continue
		}
		if b.LateralPlan.FilterSoftDelete && b.LateralTable.hasDelete[idx] != 0 {
			delSkip++
			out = append(out, LateralPKLeftRow{OuterIdx: uint32(i), OuterTag: orow.OuterTag})
			continue
		}
		hits++
		out = append(out, LateralPKLeftRow{
			OuterIdx:  uint32(i),
			EntityIdx: idx,
			Matched:   true,
			OuterTag:  orow.OuterTag,
			EntityID:  orow.EntityID,
			Score:     b.LateralTable.scores[idx],
		})
	}
	sc.lateralLeft = out
	s.prepareRouterResult(&e.Result, len(out))
	cols := len(e.Result.Columns)
	for i, rw := range out {
		if cols >= 1 {
			e.Result.Columns[0].Cells[i] = routerIntCell(uint64(rw.OuterTag))
		}
		if cols >= 2 {
			if rw.Matched {
				e.Result.Columns[1].Cells[i] = routerIntCell(uint64(rw.EntityID))
			} else {
				e.Result.Columns[1].Cells[i] = nullCell()
			}
		}
		if cols >= 3 {
			if rw.Matched {
				e.Result.Columns[2].Cells[i] = routerIntCell(uint64(rw.Score))
			} else {
				e.Result.Columns[2].Cells[i] = nullCell()
			}
		}
	}
	sc.lastExplain = ComplexExplain{
		Kind:           ComplexFastPathLateralPKLeft,
		Engine:         ExplainEngineDirectPoint,
		Driving:        "outer_cte",
		Candidates:     uint64(n),
		RowsOut:        uint64(len(out)),
		Hits:           hits,
		Misses:         misses,
		NullSkipped:    nullSkip,
		DeletedSkipped: delSkip,
		ElideRowNumber: b.LateralPlan.ElideRowNumber,
		ElideOrderBy:   b.LateralPlan.ElideOrderBy,
	}
	return len(out), true, nil
}

func (s *Statement) dispatchAntiJoin(e *Exec, b *ComplexFastPathBinding, sc *complexRouterScratch) (int, bool, error) {
	rows, _, err := EvalAntiJoinInto(sc.antiOut[:0], b.AntiJoinOp, b.AntiJoinLHS, b.AntiJoinRHS, &sc.antiSc)
	if err != nil {
		return 0, false, err
	}
	sc.antiOut = rows
	s.prepareRouterResult(&e.Result, len(rows))
	if len(e.Result.Columns) >= 1 {
		for i, rIdx := range rows {
			e.Result.Columns[0].Cells[i] = routerIntCell(uint64(rIdx))
		}
	}
	sc.lastExplain = ComplexExplain{
		Kind:       ComplexFastPathAntiJoin,
		Engine:     ExplainEngineSwissHashJoin,
		Driving:    "antijoin_lhs",
		Candidates: uint64(len(b.AntiJoinLHS.Keys)),
		RowsOut:    uint64(len(rows)),
	}
	return len(rows), true, nil
}

func (s *Statement) dispatchOrUnionTopK(e *Exec, b *ComplexFastPathBinding, sc *complexRouterScratch) (int, bool, error) {
	rows, stats, err := EvalOrUnionTopKInto(sc.orUnionOut[:0], b.OrEntities, b.OrMemberships, b.OrUnionReq, &sc.orUnionSc)
	if err != nil {
		return 0, false, err
	}
	sc.orUnionOut = rows
	s.prepareRouterResult(&e.Result, len(rows))
	cols := len(e.Result.Columns)
	for i, rw := range rows {
		if cols >= 1 {
			e.Result.Columns[0].Cells[i] = routerIntCell(uint64(rw.EntityID))
		}
		if cols >= 2 {
			if !rw.SortNull {
				e.Result.Columns[1].Cells[i] = routerIntCell(uint64(rw.SortTS))
			} else {
				e.Result.Columns[1].Cells[i] = nullCell()
			}
		}
	}
	sc.lastExplain = ComplexExplain{
		Kind:       ComplexFastPathOrUnionTopK,
		Engine:     ExplainEngineLateMat,
		Driving:    "or_union",
		Candidates: stats.EntitiesScored,
		RowsOut:    uint64(len(rows)),
		Limit:      b.OrUnionReq.Limit,
	}
	return len(rows), true, nil
}

func (s *Statement) dispatchDisjunctiveORTopK(e *Exec, b *ComplexFastPathBinding, sc *complexRouterScratch) (int, bool, error) {
	if b.DisjunctiveIndex == nil {
		sc.lastExplain = ComplexExplain{Kind: ComplexFastPathNone, Engine: ExplainEngineRowScan, FallbackReason: "missing_disjunctive_index"}
		return 0, false, nil
	}
	rows := b.DisjunctiveIndex.SearchTopKInto(b.DisjunctiveQuery, sc.disjOut[:0], &sc.disjSc)
	sc.disjOut = rows
	s.prepareRouterResult(&e.Result, len(rows))
	cols := len(e.Result.Columns)
	for i, rw := range rows {
		if cols >= 1 {
			e.Result.Columns[0].Cells[i] = routerIntCell(uint64(rw.EntityID))
		}
		if cols >= 2 {
			if rw.SortValid {
				e.Result.Columns[1].Cells[i] = routerIntCell(uint64(rw.SortKey))
			} else {
				e.Result.Columns[1].Cells[i] = nullCell()
			}
		}
	}
	sc.lastExplain = ComplexExplain{
		Kind:       ComplexFastPathDisjunctiveORTopK,
		Engine:     ExplainEngineLateMat,
		Driving:    "disjunctive_index",
		Candidates: uint64(b.DisjunctiveIndex.NumEntities()),
		RowsOut:    uint64(len(rows)),
		Limit:      b.DisjunctiveQuery.Limit,
		Offset:     b.DisjunctiveQuery.Offset,
	}
	return len(rows), true, nil
}

func (s *Statement) dispatchGroupTopN(e *Exec, b *ComplexFastPathBinding, sc *complexRouterScratch) (int, bool, error) {
	if sc.groupTopN == nil {
		sc.groupTopN = NewGroupTopN(b.GroupTopNConfig)
	} else {
		sc.groupTopN.Reset()
	}
	for _, row := range b.GroupTopNRows {
		if row.GroupNull {
			sc.groupTopN.ObserveNullGroup(row.Entry)
		} else {
			sc.groupTopN.Observe(row.GroupKey, row.Entry)
		}
	}
	out := sc.groupTopN.EmitInto(sc.groupOut[:0])
	sc.groupOut = out
	s.prepareRouterResult(&e.Result, len(out))
	cols := len(e.Result.Columns)
	for i, rw := range out {
		if cols >= 1 {
			if rw.GroupNull {
				e.Result.Columns[0].Cells[i] = nullCell()
			} else {
				e.Result.Columns[0].Cells[i] = routerIntCell(rw.GroupKey)
			}
		}
		if cols >= 2 {
			e.Result.Columns[1].Cells[i] = routerIntCell(uint64(rw.Entry.RowID))
		}
	}
	sc.lastExplain = ComplexExplain{
		Kind:       ComplexFastPathGroupTopN,
		Engine:     ExplainEngineSwissHashJoin,
		Driving:    "group_topn",
		Candidates: uint64(len(b.GroupTopNRows)),
		RowsOut:    uint64(len(out)),
	}
	return len(out), true, nil
}
