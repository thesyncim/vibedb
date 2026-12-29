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

var complexFastPathNames = [...]string{
	ComplexFastPathNone:              "row_scan",
	ComplexFastPathMultiMemberBitmap: "multi_member_bitmap",
	ComplexFastPathSemiJoinTopK:      "semijoin_greatest_topk",
	ComplexFastPathLateralPKInner:    "lateral_pk_inner",
	ComplexFastPathLateralPKLeft:     "lateral_pk_left",
	ComplexFastPathAntiJoin:          "antijoin",
	ComplexFastPathOrUnionTopK:       "or_union_topk",
	ComplexFastPathDisjunctiveORTopK: "disjunctive_or_topk",
	ComplexFastPathGroupTopN:         "group_topn",
}

// String returns the canonical short tag for EXPLAIN attribution.
func (k ComplexFastPathKind) String() string {
	if int(k) < len(complexFastPathNames) {
		return complexFastPathNames[k]
	}
	return "row_scan"
}

// ExplainEngine maps k onto the package's ExplainEngine enum.
func (k ComplexFastPathKind) ExplainEngine() ExplainEngine {
	switch k {
	case ComplexFastPathMultiMemberBitmap, ComplexFastPathSemiJoinTopK,
		ComplexFastPathOrUnionTopK, ComplexFastPathDisjunctiveORTopK:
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
	case ComplexFastPathSemiJoinTopK, ComplexFastPathMultiMemberBitmap,
		ComplexFastPathOrUnionTopK, ComplexFastPathDisjunctiveORTopK:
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
type ComplexFastPathBinding struct {
	Kind        ComplexFastPathKind
	SnapshotGen uint64 // 0 disables generation check

	MultiMemberIndex *MultiMemberIndex
	MultiMemberQuery MultiMemberQuery

	Entities      *EntityColumns
	Memberships   *MembershipIndex
	SemiJoinQuery SemiJoinTopKQuery
	AccountID     uint64

	LateralTable   *LateralPKTable
	LateralPlan    LateralPKDecorrelationPlan
	LateralLeft    bool
	LateralTenant  uint64
	LateralOuter   []LateralPKOuterRow
	LateralOutRows []LateralPKLeftRow

	AntiJoinOp  AntiJoinOp
	AntiJoinLHS AntiJoinRelation
	AntiJoinRHS AntiJoinRelation

	OrEntities    EntitiesColumnar
	OrMemberships MembershipsColumnar
	OrUnionReq    OrUnionTopKRequest

	DisjunctiveIndex *DisjunctiveORTopKIndex
	DisjunctiveQuery DisjunctiveQuery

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

// ComplexFastPathRouter dispatches eligible live Statement.RunInto calls to
// the unified fast-path kernels, failing closed to the generic SQL executor.
type ComplexFastPathRouter struct {
	binding    atomic.Pointer[ComplexFastPathBinding]
	slot       atomic.Pointer[complexRouterScratch]
	explainMu  sync.RWMutex
	explainVal ComplexExplain
	hasExplain bool
}

// NewRouter constructs a router pinned to b (may be nil).
func (b *ComplexFastPathBinding) NewRouter() *ComplexFastPathRouter {
	r := &ComplexFastPathRouter{}
	if b != nil {
		r.binding.Store(b)
	}
	return r
}

// SetBinding atomically publishes a new immutable binding.
func (r *ComplexFastPathRouter) SetBinding(b *ComplexFastPathBinding) {
	if r != nil {
		r.binding.Store(b)
	}
}

func (r *ComplexFastPathRouter) recordExplain(exp ComplexExplain) {
	r.explainMu.Lock()
	r.explainVal, r.hasExplain = exp, true
	r.explainMu.Unlock()
}

// LastExplain returns the structured EXPLAIN attribution from the most recent call.
func (r *ComplexFastPathRouter) LastExplain() (ComplexExplain, bool) {
	if r == nil {
		return ComplexExplain{}, false
	}
	r.explainMu.RLock()
	exp, ok := r.explainVal, r.hasExplain
	r.explainMu.RUnlock()
	return exp, ok
}

// InstallComplexFastPath attaches r to s. Pass nil to detach.
func (s *Statement) InstallComplexFastPath(r *ComplexFastPathRouter) {
	if s != nil {
		s.complexRouter = r
	}
}

// ComplexFastPathExplain returns the last structured EXPLAIN attribution on s.
func (s *Statement) ComplexFastPathExplain() (ComplexExplain, bool) {
	if s == nil || s.complexRouter == nil {
		return ComplexExplain{}, false
	}
	return s.complexRouter.LastExplain()
}

// prepareRouterResult ensures res has len(s.names) columns sized for rows cells.
func (s *Statement) prepareRouterResult(res *Result, rows int) {
	cols := len(s.names)
	res.RowCount = rows
	if cols == 0 {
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
}

func routerIntCell(v uint64) Cell { return Cell{kind: TypeNumber, flag: cellInteger, word: v} }

func routerOptIntCell(v uint64, valid bool) Cell {
	if valid {
		return routerIntCell(v)
	}
	return nullCell()
}

func (s *Statement) routerCursor(res *Result, rows int) Cursor {
	return Cursor{st: s, res: res, skip: 0, cur: -1, left: rows}
}

func routerFallback(sc *complexRouterScratch, reason string) (int, bool, error) {
	sc.lastExplain = ComplexExplain{Kind: ComplexFastPathNone, Engine: ExplainEngineRowScan, FallbackReason: reason}
	return 0, false, nil
}

// tryRunComplexFastPath intercepts Statement.RunInto before generic binding.
func (s *Statement) tryRunComplexFastPath(e *Exec, _ Source, _ []any) (Cursor, bool, error) {
	r := s.complexRouter
	if r == nil {
		return Cursor{}, false, nil
	}
	b := r.binding.Load()
	if b == nil || b.Kind == ComplexFastPathNone {
		r.recordExplain(ComplexExplain{Kind: ComplexFastPathNone, Engine: ExplainEngineRowScan, FallbackReason: "no_binding"})
		return Cursor{}, false, nil
	}
	if err := e.Workspace.cancel.err(); err != nil {
		return Cursor{}, false, err
	}
	sc := r.slot.Swap(nil)
	if sc == nil {
		sc = &complexRouterScratch{}
	}
	defer r.slot.Store(sc)

	rowsOut, handled, err := s.dispatchComplex(e, b, sc)
	r.recordExplain(sc.lastExplain)
	if err != nil || !handled {
		return Cursor{}, false, err
	}
	e.Stats.RowsScanned = sc.lastExplain.Candidates
	e.Stats.ProjectedRows = uint64(rowsOut)
	return s.routerCursor(&e.Result, rowsOut), true, nil
}

func (s *Statement) dispatchComplex(e *Exec, b *ComplexFastPathBinding, sc *complexRouterScratch) (int, bool, error) {
	switch b.Kind {
	case ComplexFastPathMultiMemberBitmap:
		if b.MultiMemberIndex == nil {
			return routerFallback(sc, "missing_multimember_index")
		}
		rows, err := b.MultiMemberIndex.QueryInto(sc.multiRows[:0], b.MultiMemberQuery, &sc.multiSc)
		if err != nil {
			return 0, false, err
		}
		sc.multiRows = rows
		s.prepareRouterResult(&e.Result, len(rows))
		for i, rw := range rows {
			s.setPairCells(&e.Result, i, rw.EntityID, uint64(rw.Timestamp), !rw.TimestampNull)
		}
		sc.lastExplain = ComplexExplain{
			Kind: b.Kind, Engine: ExplainEngineLateMat, Driving: "multimember_bitmap",
			Candidates: uint64(b.MultiMemberIndex.NumEntities()), RowsOut: uint64(len(rows)),
			Limit: b.MultiMemberQuery.Limit,
		}
		return len(rows), true, nil

	case ComplexFastPathSemiJoinTopK:
		if b.Entities == nil || b.Memberships == nil {
			return routerFallback(sc, "missing_semijoin_binding")
		}
		if b.SemiJoinQuery.Limit <= 0 {
			return routerFallback(sc, "non_positive_limit")
		}
		cands := b.Memberships.Lookup(b.SemiJoinQuery.TenantID, b.AccountID)
		rows := b.Entities.LateMatSemiJoinTopK(cands, b.SemiJoinQuery, &sc.semiJoinSc)
		s.prepareRouterResult(&e.Result, len(rows))
		cols := e.Result.Columns
		for i, rw := range rows {
			if len(cols) >= 1 {
				cols[0].Cells[i] = routerIntCell(rw.EntityID)
			}
			if len(cols) >= 2 {
				cols[1].Cells[i] = routerIntCell(uint64(rw.Kind))
			}
			if len(cols) >= 3 {
				cols[2].Cells[i] = routerOptIntCell(uint64(rw.SortEventAt), rw.SortValid)
			}
		}
		sc.lastExplain = ComplexExplain{
			Kind: b.Kind, Engine: ExplainEngineLateMat, Driving: "memberships",
			Candidates: uint64(len(cands)), RowsOut: uint64(len(rows)),
			Limit: b.SemiJoinQuery.Limit, Offset: b.SemiJoinQuery.Offset,
		}
		return len(rows), true, nil

	case ComplexFastPathLateralPKInner, ComplexFastPathLateralPKLeft:
		return s.dispatchLateralPK(e, b, sc)

	case ComplexFastPathAntiJoin:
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
			Kind: b.Kind, Engine: ExplainEngineSwissHashJoin, Driving: "antijoin_lhs",
			Candidates: uint64(len(b.AntiJoinLHS.Keys)), RowsOut: uint64(len(rows)),
		}
		return len(rows), true, nil

	case ComplexFastPathOrUnionTopK:
		rows, stats, err := EvalOrUnionTopKInto(sc.orUnionOut[:0], b.OrEntities, b.OrMemberships, b.OrUnionReq, &sc.orUnionSc)
		if err != nil {
			return 0, false, err
		}
		sc.orUnionOut = rows
		s.prepareRouterResult(&e.Result, len(rows))
		for i, rw := range rows {
			s.setPairCells(&e.Result, i, uint64(rw.EntityID), uint64(rw.SortTS), !rw.SortNull)
		}
		sc.lastExplain = ComplexExplain{
			Kind: b.Kind, Engine: ExplainEngineLateMat, Driving: "or_union",
			Candidates: stats.EntitiesScored, RowsOut: uint64(len(rows)), Limit: b.OrUnionReq.Limit,
		}
		return len(rows), true, nil

	case ComplexFastPathDisjunctiveORTopK:
		if b.DisjunctiveIndex == nil {
			return routerFallback(sc, "missing_disjunctive_index")
		}
		rows := b.DisjunctiveIndex.SearchTopKInto(b.DisjunctiveQuery, sc.disjOut[:0], &sc.disjSc)
		sc.disjOut = rows
		s.prepareRouterResult(&e.Result, len(rows))
		for i, rw := range rows {
			s.setPairCells(&e.Result, i, uint64(rw.EntityID), uint64(rw.SortKey), rw.SortValid)
		}
		sc.lastExplain = ComplexExplain{
			Kind: b.Kind, Engine: ExplainEngineLateMat, Driving: "disjunctive_index",
			Candidates: uint64(b.DisjunctiveIndex.NumEntities()), RowsOut: uint64(len(rows)),
			Limit: b.DisjunctiveQuery.Limit, Offset: b.DisjunctiveQuery.Offset,
		}
		return len(rows), true, nil

	case ComplexFastPathGroupTopN:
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
		cols := e.Result.Columns
		for i, rw := range out {
			if len(cols) >= 1 {
				cols[0].Cells[i] = routerOptIntCell(rw.GroupKey, !rw.GroupNull)
			}
			if len(cols) >= 2 {
				cols[1].Cells[i] = routerIntCell(rw.Entry.RowID)
			}
		}
		sc.lastExplain = ComplexExplain{
			Kind: b.Kind, Engine: ExplainEngineSwissHashJoin, Driving: "group_topn",
			Candidates: uint64(len(b.GroupTopNRows)), RowsOut: uint64(len(out)),
		}
		return len(out), true, nil

	default:
		return routerFallback(sc, "unknown_kind")
	}
}

func (s *Statement) setPairCells(res *Result, i int, c0, c1 uint64, c1Valid bool) {
	if len(res.Columns) >= 1 {
		res.Columns[0].Cells[i] = routerIntCell(c0)
	}
	if len(res.Columns) >= 2 {
		res.Columns[1].Cells[i] = routerOptIntCell(c1, c1Valid)
	}
}

func (s *Statement) dispatchLateralPK(e *Exec, b *ComplexFastPathBinding, sc *complexRouterScratch) (int, bool, error) {
	if b.LateralTable == nil {
		return routerFallback(sc, "missing_lateral_table")
	}
	lim := int(b.LateralPlan.OuterCTELimit)
	if !b.LateralLeft {
		out := b.LateralTable.ExecuteInner(b.LateralTenant, b.LateralOuter, b.LateralPlan.FilterSoftDelete, lim, &sc.lateralSc)
		s.prepareRouterResult(&e.Result, len(out))
		cols := e.Result.Columns
		for i, rw := range out {
			if len(cols) >= 1 {
				cols[0].Cells[i] = routerIntCell(uint64(rw.EntityID))
			}
			if len(cols) >= 2 {
				cols[1].Cells[i] = routerIntCell(uint64(rw.Score))
			}
			if len(cols) >= 3 {
				cols[2].Cells[i] = routerIntCell(uint64(rw.OuterTag))
			}
		}
		sc.lastExplain = ComplexExplain{
			Kind: ComplexFastPathLateralPKInner, Engine: ExplainEngineDirectPoint, Driving: "outer_cte",
			Candidates: uint64(len(b.LateralOuter)), RowsOut: uint64(len(out)),
			Hits: sc.lateralSc.Hits, Misses: sc.lateralSc.Misses,
			NullSkipped: sc.lateralSc.NullSkipped, DeletedSkipped: sc.lateralSc.DeletedSkipped,
			ElideRowNumber: b.LateralPlan.ElideRowNumber, ElideOrderBy: b.LateralPlan.ElideOrderBy,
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
		row := LateralPKLeftRow{OuterIdx: uint32(i), OuterTag: orow.OuterTag}
		switch {
		case orow.IsNull:
			nullSkip++
		default:
			idx, ok := b.LateralTable.Lookup(b.LateralTenant, orow.EntityID)
			if !ok {
				misses++
			} else if b.LateralPlan.FilterSoftDelete && b.LateralTable.hasDelete[idx] != 0 {
				delSkip++
			} else {
				hits++
				row.EntityIdx, row.Matched, row.EntityID, row.Score = idx, true, orow.EntityID, b.LateralTable.scores[idx]
			}
		}
		out = append(out, row)
	}
	sc.lateralLeft = out
	s.prepareRouterResult(&e.Result, len(out))
	cols := e.Result.Columns
	for i, rw := range out {
		if len(cols) >= 1 {
			cols[0].Cells[i] = routerIntCell(uint64(rw.OuterTag))
		}
		if len(cols) >= 2 {
			cols[1].Cells[i] = routerOptIntCell(uint64(rw.EntityID), rw.Matched)
		}
		if len(cols) >= 3 {
			cols[2].Cells[i] = routerOptIntCell(uint64(rw.Score), rw.Matched)
		}
	}
	sc.lastExplain = ComplexExplain{
		Kind: ComplexFastPathLateralPKLeft, Engine: ExplainEngineDirectPoint, Driving: "outer_cte",
		Candidates: uint64(n), RowsOut: uint64(len(out)),
		Hits: hits, Misses: misses, NullSkipped: nullSkip, DeletedSkipped: delSkip,
		ElideRowNumber: b.LateralPlan.ElideRowNumber, ElideOrderBy: b.LateralPlan.ElideOrderBy,
	}
	return len(out), true, nil
}
