package query

import (
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// ComplexRewriteOptions configures RewriteComplexQueryAST. Zero values enable
// all sound SQL 3VL-safe algebraic rewrites and anti-join normalization.
type ComplexRewriteOptions struct {
	// DisableOrExistsUnion skips rewriting cross-table OR+EXISTS predicates
	// into a deduplicated UNION Top-K SetExpression.
	DisableOrExistsUnion bool
}

// ComplexRewriteStats counts each rewrite applied during RewriteComplexQueryAST.
type ComplexRewriteStats struct {
	CommonFactorExtractions int
	BoolFolds               int
	RedundantScalarFolds    int
	OrExistsUnionRewrites   int
	AntiJoinNormalizations  int
}

// AntiJoinOrigin records which SQL spelling produced a canonical AntiJoinSpec.
type AntiJoinOrigin uint8

const (
	AntiJoinFromNotExists AntiJoinOrigin = iota + 1
	AntiJoinFromLeftJoinIsNull
)

// AntiJoinSpec is the canonical planner-facing anti-join representation
// produced from either WHERE NOT EXISTS (...) or LEFT JOIN ... WHERE r.k IS NULL.
type AntiJoinSpec struct {
	Origin      AntiJoinOrigin
	LeftSource  int
	RightSource int
	RightTable  string
	RightQuery  *sqlast.SelectStmt
	JoinKeys    []sqlast.JoinKeyCond
	ExtraPred   *sqlast.Expr
}

// ComplexRewriteResult summarizes one RewriteComplexQueryAST invocation.
// All slices are owned by the caller's ComplexRewriteScratch.
type ComplexRewriteResult struct {
	Stmt      *sqlast.SelectStmt
	Stats     ComplexRewriteStats
	AntiJoins []AntiJoinSpec
}

// ComplexRewriteScratch owns reusable arenas so warm RewriteComplexQueryAST
// calls allocate 0 B/op and 0 allocs/op. Not safe for concurrent use.
type ComplexRewriteScratch struct {
	exprs     []sqlast.Expr
	exprPtrs  []*sqlast.Expr
	stmts     []sqlast.SelectStmt
	setExprs  []sqlast.SetExpr
	setTops   []sqlast.SetExpression
	setTails  []sqlast.SetTail
	setOrders []sqlast.SetOrderTerm
	scalars   []sqlast.ScalarExpr
	antiJoins []AntiJoinSpec
	joinKeys  []sqlast.JoinKeyCond
	operands  []sqlast.Operand

	// Reusable per-call scratch buffers for factoring/flattening.
	disjuncts []*sqlast.Expr
	factors   []*sqlast.Expr
	termFlat  []*sqlast.Expr
	termOff   []int
	termLen   []int
	common    []*sqlast.Expr
	branchRem []*sqlast.Expr
	leftList  []*sqlast.Expr
	rightList []*sqlast.Expr
	usedIdx   []bool
	skipFrom  []bool
}

// Reset clears pointer references while retaining all arena capacities.
func (s *ComplexRewriteScratch) Reset() {
	if s == nil {
		return
	}
	clear(s.exprs)
	s.exprs = s.exprs[:0]
	clear(s.exprPtrs)
	s.exprPtrs = s.exprPtrs[:0]
	clear(s.stmts)
	s.stmts = s.stmts[:0]
	clear(s.setExprs)
	s.setExprs = s.setExprs[:0]
	clear(s.setTops)
	s.setTops = s.setTops[:0]
	clear(s.setTails)
	s.setTails = s.setTails[:0]
	clear(s.setOrders)
	s.setOrders = s.setOrders[:0]
	clear(s.scalars)
	s.scalars = s.scalars[:0]
	clear(s.antiJoins)
	s.antiJoins = s.antiJoins[:0]
	clear(s.joinKeys)
	s.joinKeys = s.joinKeys[:0]
	s.operands = s.operands[:0]
	clear(s.disjuncts)
	s.disjuncts = s.disjuncts[:0]
	clear(s.factors)
	s.factors = s.factors[:0]
	clear(s.termFlat)
	s.termFlat = s.termFlat[:0]
	s.termOff = s.termOff[:0]
	s.termLen = s.termLen[:0]
	clear(s.common)
	s.common = s.common[:0]
	clear(s.branchRem)
	s.branchRem = s.branchRem[:0]
	clear(s.leftList)
	s.leftList = s.leftList[:0]
	clear(s.rightList)
	s.rightList = s.rightList[:0]
	s.usedIdx = s.usedIdx[:0]
	s.skipFrom = s.skipFrom[:0]
}

func (s *ComplexRewriteScratch) allocExpr(v sqlast.Expr) *sqlast.Expr {
	if len(s.exprs) < cap(s.exprs) {
		idx := len(s.exprs)
		s.exprs = append(s.exprs, v)
		return &s.exprs[idx]
	}
	cp := v
	return &cp
}

func (s *ComplexRewriteScratch) allocExprPtrSlice(items []*sqlast.Expr) []*sqlast.Expr {
	if len(s.exprPtrs)+len(items) <= cap(s.exprPtrs) {
		start := len(s.exprPtrs)
		s.exprPtrs = append(s.exprPtrs, items...)
		return s.exprPtrs[start : start+len(items)]
	}
	out := make([]*sqlast.Expr, len(items))
	copy(out, items)
	return out
}

func (s *ComplexRewriteScratch) allocStmt(v sqlast.SelectStmt) *sqlast.SelectStmt {
	if len(s.stmts) < cap(s.stmts) {
		idx := len(s.stmts)
		s.stmts = append(s.stmts, v)
		return &s.stmts[idx]
	}
	cp := v
	return &cp
}

func (s *ComplexRewriteScratch) allocSetExpr(v sqlast.SetExpr) *sqlast.SetExpr {
	if len(s.setExprs) < cap(s.setExprs) {
		idx := len(s.setExprs)
		s.setExprs = append(s.setExprs, v)
		return &s.setExprs[idx]
	}
	cp := v
	return &cp
}

func (s *ComplexRewriteScratch) allocSetTop(v sqlast.SetExpression) *sqlast.SetExpression {
	if len(s.setTops) < cap(s.setTops) {
		idx := len(s.setTops)
		s.setTops = append(s.setTops, v)
		return &s.setTops[idx]
	}
	cp := v
	return &cp
}

func (s *ComplexRewriteScratch) allocSetTail(v sqlast.SetTail) *sqlast.SetTail {
	if len(s.setTails) < cap(s.setTails) {
		idx := len(s.setTails)
		s.setTails = append(s.setTails, v)
		return &s.setTails[idx]
	}
	cp := v
	return &cp
}

func (s *ComplexRewriteScratch) allocSetOrders(n int) []sqlast.SetOrderTerm {
	if len(s.setOrders)+n <= cap(s.setOrders) {
		start := len(s.setOrders)
		s.setOrders = s.setOrders[:start+n]
		clear(s.setOrders[start : start+n])
		return s.setOrders[start : start+n]
	}
	return make([]sqlast.SetOrderTerm, n)
}

func (s *ComplexRewriteScratch) allocScalar(v sqlast.ScalarExpr) *sqlast.ScalarExpr {
	if len(s.scalars) < cap(s.scalars) {
		idx := len(s.scalars)
		s.scalars = append(s.scalars, v)
		return &s.scalars[idx]
	}
	cp := v
	return &cp
}

// WarmPrealloc pre-sizes scratch arenas so subsequent RewriteComplexQueryAST
// calls perform zero heap allocations.
func (s *ComplexRewriteScratch) WarmPrealloc() {
	if cap(s.exprs) < 256 {
		s.exprs = make([]sqlast.Expr, 0, 256)
	}
	if cap(s.exprPtrs) < 256 {
		s.exprPtrs = make([]*sqlast.Expr, 0, 256)
	}
	if cap(s.stmts) < 16 {
		s.stmts = make([]sqlast.SelectStmt, 0, 16)
	}
	if cap(s.setExprs) < 16 {
		s.setExprs = make([]sqlast.SetExpr, 0, 16)
	}
	if cap(s.setTops) < 8 {
		s.setTops = make([]sqlast.SetExpression, 0, 8)
	}
	if cap(s.setTails) < 8 {
		s.setTails = make([]sqlast.SetTail, 0, 8)
	}
	if cap(s.setOrders) < 16 {
		s.setOrders = make([]sqlast.SetOrderTerm, 0, 16)
	}
	if cap(s.scalars) < 64 {
		s.scalars = make([]sqlast.ScalarExpr, 0, 64)
	}
	if cap(s.antiJoins) < 16 {
		s.antiJoins = make([]AntiJoinSpec, 0, 16)
	}
	if cap(s.joinKeys) < 32 {
		s.joinKeys = make([]sqlast.JoinKeyCond, 0, 32)
	}
	if cap(s.operands) < 32 {
		s.operands = make([]sqlast.Operand, 0, 32)
	}
	if cap(s.disjuncts) < 32 {
		s.disjuncts = make([]*sqlast.Expr, 0, 32)
	}
	if cap(s.factors) < 32 {
		s.factors = make([]*sqlast.Expr, 0, 32)
	}
	if cap(s.termFlat) < 64 {
		s.termFlat = make([]*sqlast.Expr, 0, 64)
	}
	if cap(s.termOff) < 32 {
		s.termOff = make([]int, 0, 32)
	}
	if cap(s.termLen) < 32 {
		s.termLen = make([]int, 0, 32)
	}
	if cap(s.common) < 32 {
		s.common = make([]*sqlast.Expr, 0, 32)
	}
	if cap(s.branchRem) < 32 {
		s.branchRem = make([]*sqlast.Expr, 0, 32)
	}
	if cap(s.leftList) < 32 {
		s.leftList = make([]*sqlast.Expr, 0, 32)
	}
	if cap(s.rightList) < 32 {
		s.rightList = make([]*sqlast.Expr, 0, 32)
	}
	if cap(s.usedIdx) < 32 {
		s.usedIdx = make([]bool, 0, 32)
	}
	if cap(s.skipFrom) < 32 {
		s.skipFrom = make([]bool, 0, 32)
	}
}

// RewriteComplexQueryAST applies sound SQL 3VL-safe algebraic rewrites,
// redundant scalar collapsing, cross-table OR+EXISTS -> UNION Top-K rewriting,
// and canonical anti-join normalization without mutating stmt in place.
// Warm calls allocate 0 B/op and 0 allocs/op when sc has been warmed.
func RewriteComplexQueryAST(
	stmt *sqlast.SelectStmt,
	opts ComplexRewriteOptions,
	sc *ComplexRewriteScratch,
) ComplexRewriteResult {
	var res ComplexRewriteResult
	if stmt == nil {
		return res
	}
	if sc == nil {
		sc = new(ComplexRewriteScratch)
	}
	sc.Reset()
	sc.WarmPrealloc()

	out := *stmt
	// 1. Fold redundant scalar expressions across SELECT, HAVING, ORDER BY.
	for i := range out.Columns {
		if out.Columns[i].Scalar != nil {
			out.Columns[i].Scalar = rewriteScalarExpr(out.Columns[i].Scalar, sc, &res.Stats)
		}
		if out.Columns[i].AggFilter != nil {
			out.Columns[i].AggFilter = rewritePredExpr(out.Columns[i].AggFilter, true, sc, &res.Stats)
		}
	}
	for i := range out.OrderBy {
		if out.OrderBy[i].Scalar != nil {
			out.OrderBy[i].Scalar = rewriteScalarExpr(out.OrderBy[i].Scalar, sc, &res.Stats)
		}
	}

	// 2. Rewrite WHERE & HAVING with strict SQL 3VL NULL-safe folding and
	//    common-factor OR extraction.
	if out.Where != nil {
		out.Where = rewritePredExpr(out.Where, true, sc, &res.Stats)
	}
	if out.Having != nil {
		out.Having = rewritePredExpr(out.Having, true, sc, &res.Stats)
	}

	// 3. Canonical anti-join normalization (NOT EXISTS & LEFT JOIN ... IS NULL).
	normalizeAntiJoins(&out, sc, &res.Stats)

	// 4. Cross-table OR + EXISTS -> deduplicated UNION Top-K rewrite.
	if !opts.DisableOrExistsUnion && out.Set == nil {
		tryRewriteOrExistsUnion(&out, sc, &res.Stats)
	}

	res.Stmt = sc.allocStmt(out)
	res.AntiJoins = sc.antiJoins
	return res
}

// isTwoValuedExpr reports whether e is guaranteed to evaluate strictly to TRUE
// or FALSE (never SQL UNKNOWN/NULL).
func isTwoValuedExpr(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case sqlast.ExprConstant, sqlast.ExprIsNull, sqlast.ExprIsMissing, sqlast.ExprExists, sqlast.ExprScalarIsNull:
		return true
	case sqlast.ExprNot:
		return len(e.Kids) == 1 && isTwoValuedExpr(e.Kids[0])
	case sqlast.ExprAnd, sqlast.ExprOr:
		for _, k := range e.Kids {
			if !isTwoValuedExpr(k) {
				return false
			}
		}
		return len(e.Kids) > 0
	case sqlast.ExprScalarCompare:
		return e.Op == sqlast.OpEq && e.ScalarLeft != nil && e.ScalarRight != nil &&
			e.ScalarLeft.Kind == sqlast.ScalarBinary && e.ScalarLeft.Op.NullSafeComparison()
	default:
		return false
	}
}

func makeBoolConst(v bool, pos int, sc *ComplexRewriteScratch) *sqlast.Expr {
	return sc.allocExpr(sqlast.Expr{
		Kind:  sqlast.ExprConstant,
		Value: sqlast.Operand{Kind: sqlast.OperandBool, Bool: v, Pos: pos},
		Pos:   pos,
	})
}

func isBoolConst(e *sqlast.Expr) (val bool, ok bool) {
	if e != nil && e.Kind == sqlast.ExprConstant && e.Value.Kind == sqlast.OperandBool {
		return e.Value.Bool, true
	}
	return false, false
}

// rewritePredExpr simplifies e preserving exact SQL 3VL semantics.
// strictFilter is true only in top-level WHERE / ON / HAVING conjunction
// positions where UNKNOWN is filtered out identically to FALSE.
func rewritePredExpr(e *sqlast.Expr, strictFilter bool, sc *ComplexRewriteScratch, st *ComplexRewriteStats) *sqlast.Expr {
	if e == nil {
		return nil
	}
	switch e.Kind {
	case sqlast.ExprScalarCompare:
		l := rewriteScalarExpr(e.ScalarLeft, sc, st)
		r := rewriteScalarExpr(e.ScalarRight, sc, st)
		if l != e.ScalarLeft || r != e.ScalarRight {
			cp := *e
			cp.ScalarLeft = l
			cp.ScalarRight = r
			return sc.allocExpr(cp)
		}
		return e

	case sqlast.ExprScalarIsNull:
		l := rewriteScalarExpr(e.ScalarLeft, sc, st)
		if l != e.ScalarLeft {
			cp := *e
			cp.ScalarLeft = l
			return sc.allocExpr(cp)
		}
		return e

	case sqlast.ExprScalarTruth:
		l := rewriteScalarExpr(e.ScalarLeft, sc, st)
		if l != e.ScalarLeft {
			cp := *e
			cp.ScalarLeft = l
			return sc.allocExpr(cp)
		}
		return e

	case sqlast.ExprNot:
		if len(e.Kids) != 1 || e.Kids[0] == nil {
			return e
		}
		// Inside NOT, UNKNOWN flips to UNKNOWN (never equivalent to FALSE), so
		// strictFilter becomes false.
		child := rewritePredExpr(e.Kids[0], false, sc, st)
		if cv, ok := isBoolConst(child); ok {
			st.BoolFolds++
			return makeBoolConst(!cv, e.Pos, sc)
		}
		// NOT NOT x == x in SQL 3VL (NOT NOT NULL = NULL).
		if child.Kind == sqlast.ExprNot && len(child.Kids) == 1 && child.Kids[0] != nil {
			st.BoolFolds++
			return child.Kids[0]
		}
		if child != e.Kids[0] {
			var kidBuf [1]*sqlast.Expr
			kidBuf[0] = child
			kids := sc.allocExprPtrSlice(kidBuf[:])
			cp := *e
			cp.Kids = kids
			return sc.allocExpr(cp)
		}
		return e

	case sqlast.ExprAnd:
		return rewriteAndExpr(e, strictFilter, sc, st)

	case sqlast.ExprOr:
		return rewriteOrExpr(e, strictFilter, sc, st)

	default:
		return e
	}
}

func rewriteAndExpr(e *sqlast.Expr, strictFilter bool, sc *ComplexRewriteScratch, st *ComplexRewriteStats) *sqlast.Expr {
	start := len(sc.factors)
	defer func() { sc.factors = sc.factors[:start] }()

	changed := false
	for _, raw := range e.Kids {
		k := rewritePredExpr(raw, strictFilter, sc, st)
		if k != raw {
			changed = true
		}
		if k == nil {
			continue
		}
		if k.Kind == sqlast.ExprAnd {
			changed = true
			for _, sub := range k.Kids {
				sc.factors = append(sc.factors, sub)
			}
			continue
		}
		sc.factors = append(sc.factors, k)
	}

	items := sc.factors[start:]
	outStart := len(sc.factors)
	defer func() { sc.factors = sc.factors[:outStart] }()

	for _, k := range items {
		if cv, ok := isBoolConst(k); ok {
			st.BoolFolds++
			changed = true
			if !cv {
				// FALSE AND x == FALSE unconditionally in SQL 3VL (FALSE AND NULL = FALSE).
				return makeBoolConst(false, e.Pos, sc)
			}
			// TRUE AND x == x unconditionally in SQL 3VL (TRUE AND NULL = NULL).
			continue
		}
		// Deduplicate x AND x -> x (exact in SQL 3VL).
		dup := false
		for _, prev := range sc.factors[outStart:] {
			if exprStructEqual(prev, k) {
				st.BoolFolds++
				changed = true
				dup = true
				break
			}
			// x AND NOT x -> FALSE only if 2-valued OR in strict filter context.
			if isComplementExpr(prev, k) && (strictFilter || isTwoValuedExpr(prev) || isTwoValuedExpr(k)) {
				st.BoolFolds++
				return makeBoolConst(false, e.Pos, sc)
			}
		}
		if !dup {
			sc.factors = append(sc.factors, k)
		}
	}

	out := sc.factors[outStart:]
	if len(out) == 0 {
		st.BoolFolds++
		return makeBoolConst(true, e.Pos, sc)
	}
	if len(out) == 1 {
		return out[0]
	}
	if !changed && len(out) == len(e.Kids) {
		return e
	}
	kids := sc.allocExprPtrSlice(out)
	return sc.allocExpr(sqlast.Expr{Kind: sqlast.ExprAnd, Kids: kids, Pos: e.Pos})
}

func rewriteOrExpr(e *sqlast.Expr, strictFilter bool, sc *ComplexRewriteScratch, st *ComplexRewriteStats) *sqlast.Expr {
	start := len(sc.disjuncts)
	defer func() { sc.disjuncts = sc.disjuncts[:start] }()

	changed := false
	for _, raw := range e.Kids {
		// Inside OR, strictFilter is FALSE because NULL OR FALSE = NULL (must not
		// drop UNKNOWN prematurely inside nested expressions).
		k := rewritePredExpr(raw, false, sc, st)
		if k != raw {
			changed = true
		}
		if k == nil {
			continue
		}
		if k.Kind == sqlast.ExprOr {
			changed = true
			for _, sub := range k.Kids {
				sc.disjuncts = append(sc.disjuncts, sub)
			}
			continue
		}
		sc.disjuncts = append(sc.disjuncts, k)
	}

	items := sc.disjuncts[start:]
	outStart := len(sc.disjuncts)
	defer func() { sc.disjuncts = sc.disjuncts[:outStart] }()

	for _, k := range items {
		if cv, ok := isBoolConst(k); ok {
			st.BoolFolds++
			changed = true
			if cv {
				// TRUE OR x == TRUE unconditionally in SQL 3VL (TRUE OR NULL = TRUE).
				return makeBoolConst(true, e.Pos, sc)
			}
			// FALSE OR x == x unconditionally in SQL 3VL (FALSE OR NULL = NULL).
			continue
		}
		dup := false
		for _, prev := range sc.disjuncts[outStart:] {
			if exprStructEqual(prev, k) {
				st.BoolFolds++
				changed = true
				dup = true
				break
			}
			// x OR NOT x -> TRUE ONLY when proven 2-valued (NULL OR NOT NULL = NULL!).
			if isComplementExpr(prev, k) && isTwoValuedExpr(prev) && isTwoValuedExpr(k) {
				st.BoolFolds++
				return makeBoolConst(true, e.Pos, sc)
			}
		}
		if !dup {
			sc.disjuncts = append(sc.disjuncts, k)
		}
	}

	out := sc.disjuncts[outStart:]
	if len(out) == 0 {
		st.BoolFolds++
		return makeBoolConst(false, e.Pos, sc)
	}
	if len(out) == 1 {
		return out[0]
	}

	// Common-factor OR extraction: (A AND B) OR (A AND C) -> A AND (B OR C).
	// Exact across all 27 SQL 3VL truth-table combinations.
	if factored := extractCommonOrFactors(out, e.Pos, strictFilter, sc, st); factored != nil {
		return factored
	}

	if !changed && len(out) == len(e.Kids) {
		return e
	}
	kids := sc.allocExprPtrSlice(out)
	return sc.allocExpr(sqlast.Expr{Kind: sqlast.ExprOr, Kids: kids, Pos: e.Pos})
}

func extractCommonOrFactors(disjuncts []*sqlast.Expr, pos int, strictFilter bool, sc *ComplexRewriteScratch, st *ComplexRewriteStats) *sqlast.Expr {
	if len(disjuncts) < 2 {
		return nil
	}
	flatStart := len(sc.termFlat)
	offStart := len(sc.termOff)
	lenStart := len(sc.termLen)
	comStart := len(sc.common)
	remStart := len(sc.branchRem)
	defer func() {
		sc.termFlat = sc.termFlat[:flatStart]
		sc.termOff = sc.termOff[:offStart]
		sc.termLen = sc.termLen[:lenStart]
		sc.common = sc.common[:comStart]
		sc.branchRem = sc.branchRem[:remStart]
	}()

	for _, d := range disjuncts {
		sc.termOff = append(sc.termOff, len(sc.termFlat))
		if d.Kind == sqlast.ExprAnd && len(d.Kids) > 0 {
			sc.termFlat = append(sc.termFlat, d.Kids...)
			sc.termLen = append(sc.termLen, len(d.Kids))
		} else {
			sc.termFlat = append(sc.termFlat, d)
			sc.termLen = append(sc.termLen, 1)
		}
	}

	nTerms := len(disjuncts)
	t0Off := sc.termOff[offStart]
	t0Len := sc.termLen[lenStart]
	for i := range t0Len {
		cand := sc.termFlat[t0Off+i]
		// Skip duplicates already added to common.
		seen := false
		for _, c := range sc.common[comStart:] {
			if exprStructEqual(c, cand) {
				seen = true
				break
			}
		}
		if seen {
			continue
		}
		inAll := true
		for t := 1; t < nTerms; t++ {
			off := sc.termOff[offStart+t]
			ln := sc.termLen[lenStart+t]
			found := false
			for j := range ln {
				if exprStructEqual(sc.termFlat[off+j], cand) {
					found = true
					break
				}
			}
			if !found {
				inAll = false
				break
			}
		}
		if inAll {
			sc.common = append(sc.common, cand)
		}
	}

	commons := sc.common[comStart:]
	if len(commons) == 0 {
		return nil
	}
	st.CommonFactorExtractions++

	// Build remaining disjuncts with extracted common factors removed.
	for t := range nTerms {
		off := sc.termOff[offStart+t]
		ln := sc.termLen[lenStart+t]
		keepStart := len(sc.factors)
		for j := range ln {
			item := sc.termFlat[off+j]
			isCom := false
			for _, c := range commons {
				if exprStructEqual(item, c) {
					isCom = true
					break
				}
			}
			if !isCom {
				sc.factors = append(sc.factors, item)
			}
		}
		kept := sc.factors[keepStart:]
		var rem *sqlast.Expr
		switch len(kept) {
		case 0:
			rem = makeBoolConst(true, pos, sc)
		case 1:
			rem = kept[0]
		default:
			rem = sc.allocExpr(sqlast.Expr{Kind: sqlast.ExprAnd, Kids: sc.allocExprPtrSlice(kept), Pos: pos})
		}
		sc.factors = sc.factors[:keepStart]
		sc.branchRem = append(sc.branchRem, rem)
	}

	// Fold residual OR (e.g. A OR (A AND B) -> A AND (TRUE OR B) -> A!).
	orNode := rewriteOrExpr(sc.allocExpr(sqlast.Expr{
		Kind: sqlast.ExprOr,
		Kids: sc.allocExprPtrSlice(sc.branchRem[remStart:]),
		Pos:  pos,
	}), false, sc, st)

	andStart := len(sc.factors)
	defer func() { sc.factors = sc.factors[:andStart] }()
	sc.factors = append(sc.factors, commons...)
	if cv, ok := isBoolConst(orNode); ok {
		st.BoolFolds++
		if cv {
			if len(commons) == 1 {
				return commons[0]
			}
			return sc.allocExpr(sqlast.Expr{Kind: sqlast.ExprAnd, Kids: sc.allocExprPtrSlice(commons), Pos: pos})
		}
		if strictFilter {
			return makeBoolConst(false, pos, sc)
		}
	}
	sc.factors = append(sc.factors, orNode)
	return sc.allocExpr(sqlast.Expr{
		Kind: sqlast.ExprAnd,
		Kids: sc.allocExprPtrSlice(sc.factors[andStart:]),
		Pos:  pos,
	})
}

func isComplementExpr(a, b *sqlast.Expr) bool {
	if a == nil || b == nil {
		return false
	}
	if a.Kind == sqlast.ExprNot && len(a.Kids) == 1 && exprStructEqual(a.Kids[0], b) {
		return true
	}
	if b.Kind == sqlast.ExprNot && len(b.Kids) == 1 && exprStructEqual(b.Kids[0], a) {
		return true
	}
	if a.Kind == sqlast.ExprIsNull && b.Kind == sqlast.ExprIsNull && a.Negated != b.Negated && pathEqual(a.Path, b.Path) {
		return true
	}
	if a.Kind == sqlast.ExprIsMissing && b.Kind == sqlast.ExprIsMissing && a.Negated != b.Negated && pathEqual(a.Path, b.Path) {
		return true
	}
	return false
}

func rewriteScalarExpr(e *sqlast.ScalarExpr, sc *ComplexRewriteScratch, st *ComplexRewriteStats) *sqlast.ScalarExpr {
	if e == nil {
		return nil
	}
	switch e.Kind {
	case sqlast.ScalarBinary:
		l := rewriteScalarExpr(e.Left, sc, st)
		r := rewriteScalarExpr(e.Right, sc, st)
		switch e.Op {
		case sqlast.ScalarGreatest, sqlast.ScalarLeast:
			// GREATEST(a, a) -> a; LEAST(a, a) -> a (NULL-safe).
			if scalarStructEqual(l, r) {
				st.RedundantScalarFolds++
				return l
			}
			// PG16 GREATEST/LEAST ignore NULL unless all arguments are NULL.
			if l != nil && l.Kind == sqlast.ScalarNull {
				st.RedundantScalarFolds++
				return r
			}
			if r != nil && r.Kind == sqlast.ScalarNull {
				st.RedundantScalarFolds++
				return l
			}
			// Constant collapse for two exact literals.
			if folded := foldMinMaxLiterals(e.Op, l, r, e.Pos, sc); folded != nil {
				st.RedundantScalarFolds++
				return folded
			}
			// Nested redundant GREATEST(GREATEST(a, b), a) -> GREATEST(a, b).
			if l != nil && l.Kind == sqlast.ScalarBinary && l.Op == e.Op &&
				(scalarStructEqual(l.Left, r) || scalarStructEqual(l.Right, r)) {
				st.RedundantScalarFolds++
				return l
			}
			if r != nil && r.Kind == sqlast.ScalarBinary && r.Op == e.Op &&
				(scalarStructEqual(r.Left, l) || scalarStructEqual(r.Right, l)) {
				st.RedundantScalarFolds++
				return r
			}
		case sqlast.ScalarCoalesce:
			if scalarStructEqual(l, r) {
				st.RedundantScalarFolds++
				return l
			}
			if l != nil && l.Kind == sqlast.ScalarNull {
				st.RedundantScalarFolds++
				return r
			}
			if l != nil && l.Kind == sqlast.ScalarLiteral && l.Value.Kind != sqlast.OperandNull {
				st.RedundantScalarFolds++
				return l
			}
		}
		if l != e.Left || r != e.Right {
			cp := *e
			cp.Left = l
			cp.Right = r
			return sc.allocScalar(cp)
		}
		return e

	case sqlast.ScalarUnary, sqlast.ScalarCast:
		l := rewriteScalarExpr(e.Left, sc, st)
		if l != e.Left {
			cp := *e
			cp.Left = l
			return sc.allocScalar(cp)
		}
		return e

	default:
		return e
	}
}

func foldMinMaxLiterals(op sqlast.ScalarOp, l, r *sqlast.ScalarExpr, pos int, sc *ComplexRewriteScratch) *sqlast.ScalarExpr {
	if l == nil || r == nil || l.Kind != sqlast.ScalarLiteral || r.Kind != sqlast.ScalarLiteral {
		return nil
	}
	if l.Value.Kind == sqlast.OperandNumber && r.Value.Kind == sqlast.OperandNumber {
		li, lok := strconv.ParseInt(l.Value.Text, 10, 64)
		ri, rok := strconv.ParseInt(r.Value.Text, 10, 64)
		if lok == nil && rok == nil {
			pickLeft := li >= ri
			if op == sqlast.ScalarLeast {
				pickLeft = li <= ri
			}
			if pickLeft {
				return l
			}
			return r
		}
		lf, lerr := strconv.ParseFloat(l.Value.Text, 64)
		rf, rerr := strconv.ParseFloat(r.Value.Text, 64)
		if lerr == nil && rerr == nil && lf == lf && rf == rf {
			pickLeft := lf >= rf
			if op == sqlast.ScalarLeast {
				pickLeft = lf <= rf
			}
			if pickLeft {
				return l
			}
			return r
		}
		return nil
	}
	if l.Value.Kind == sqlast.OperandString && r.Value.Kind == sqlast.OperandString {
		pickLeft := l.Value.Text >= r.Value.Text
		if op == sqlast.ScalarLeast {
			pickLeft = l.Value.Text <= r.Value.Text
		}
		if pickLeft {
			return l
		}
		return r
	}
	_ = pos
	_ = sc
	return nil
}

func normalizeAntiJoins(stmt *sqlast.SelectStmt, sc *ComplexRewriteScratch, st *ComplexRewriteStats) {
	if stmt.Where == nil {
		return
	}
	start := len(sc.factors)
	defer func() { sc.factors = sc.factors[:start] }()
	collectTopAnd(stmt.Where, &sc.factors)

	// 1. WHERE NOT EXISTS (SELECT ... FROM r WHERE ...) -> canonical AntiJoinSpec.
	for _, pred := range sc.factors[start:] {
		if pred.Kind == sqlast.ExprNot && len(pred.Kids) == 1 && pred.Kids[0] != nil &&
			pred.Kids[0].Kind == sqlast.ExprExists && pred.Kids[0].Subquery != nil {
			sub := pred.Kids[0].Subquery
			if len(sub.From) == 0 {
				continue
			}
			ks := len(sc.joinKeys)
			var extra *sqlast.Expr
			if sub.Where != nil {
				estart := len(sc.leftList)
				collectTopAnd(sub.Where, &sc.leftList)
				for _, sp := range sc.leftList[estart:] {
					if sp.Kind == sqlast.ExprCompare && sp.Op == sqlast.OpEq && sp.Path != nil && sp.RightPath != nil &&
						sp.Path.Source != sp.RightPath.Source {
						sc.joinKeys = append(sc.joinKeys, sqlast.JoinKeyCond{Left: sp.Path, Right: sp.RightPath, Pos: sp.Pos})
					} else if extra == nil {
						extra = sp
					}
				}
				sc.leftList = sc.leftList[:estart]
			}
			sc.antiJoins = append(sc.antiJoins, AntiJoinSpec{
				Origin:      AntiJoinFromNotExists,
				LeftSource:  0,
				RightSource: -1,
				RightTable:  sub.From[0].Name,
				RightQuery:  sub,
				JoinKeys:    sc.joinKeys[ks:],
				ExtraPred:   extra,
			})
			st.AntiJoinNormalizations++
		}
	}

	// 2. FROM l LEFT JOIN r ON ... WHERE r.join_key IS NULL -> canonical AntiJoinSpec.
	for i := 1; i < len(stmt.From); i++ {
		tr := &stmt.From[i]
		if tr.Join != sqlast.JoinLeft || tr.On == nil || len(tr.On.Keys) == 0 {
			continue
		}
		key := tr.On.Keys[0]
		if key.Right == nil {
			continue
		}
		for _, pred := range sc.factors[start:] {
			if pred.Kind == sqlast.ExprIsNull && !pred.Negated && pred.Path != nil &&
				pred.Path.Source == i && segmentsEqual(pred.Path.Segments, key.Right.Segments) {
				sc.antiJoins = append(sc.antiJoins, AntiJoinSpec{
					Origin:      AntiJoinFromLeftJoinIsNull,
					LeftSource:  key.Left.Source,
					RightSource: i,
					RightTable:  tr.Name,
					JoinKeys:    tr.On.Keys,
				})
				st.AntiJoinNormalizations++
				break
			}
		}
	}
}

func collectTopAnd(e *sqlast.Expr, dst *[]*sqlast.Expr) {
	if e == nil {
		return
	}
	if e.Kind == sqlast.ExprAnd {
		for _, k := range e.Kids {
			collectTopAnd(k, dst)
		}
		return
	}
	*dst = append(*dst, e)
}

func exprHasExists(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.Kind == sqlast.ExprExists {
		return true
	}
	for _, k := range e.Kids {
		if exprHasExists(k) {
			return true
		}
	}
	return false
}

func exprSourceMask(e *sqlast.Expr) uint64 {
	if e == nil {
		return 0
	}
	var m uint64
	if e.Path != nil && e.Path.Source >= 0 && e.Path.Source < 64 {
		m |= 1 << uint(e.Path.Source)
	}
	if e.RightPath != nil && e.RightPath.Source >= 0 && e.RightPath.Source < 64 {
		m |= 1 << uint(e.RightPath.Source)
	}
	for _, k := range e.Kids {
		m |= exprSourceMask(k)
	}
	return m
}

// tryRewriteOrExistsUnion rewrites a Top-K SELECT with a top-level OR containing
// an EXISTS subquery (or distinct cross-table predicates) into a deduplicated
// UNION SetExpression preserving common AND filters in both branches plus the
// outer ORDER BY / LIMIT / OFFSET tail.
func tryRewriteOrExistsUnion(stmt *sqlast.SelectStmt, sc *ComplexRewriteScratch, st *ComplexRewriteStats) {
	if stmt.Where == nil || stmt.Limit == nil || len(stmt.OrderBy) == 0 || stmt.GroupBy != nil || stmt.Having != nil {
		return
	}
	for _, c := range stmt.Columns {
		if c.Agg != sqlast.AggNone || c.Window != nil {
			return
		}
	}

	fStart := len(sc.factors)
	defer func() { sc.factors = sc.factors[:fStart] }()
	collectTopAnd(stmt.Where, &sc.factors)
	top := sc.factors[fStart:]

	orIdx := -1
	for i, p := range top {
		if p.Kind != sqlast.ExprOr || len(p.Kids) != 2 {
			continue
		}
		l, r := p.Kids[0], p.Kids[1]
		hasExists := exprHasExists(l) || exprHasExists(r)
		lm, rm := exprSourceMask(l), exprSourceMask(r)
		crossTable := lm != 0 && rm != 0 && (lm&rm) == 0
		if hasExists || crossTable {
			orIdx = i
			break
		}
	}
	if orIdx < 0 {
		return
	}
	orNode := top[orIdx]

	buildBranch := func(branchPred *sqlast.Expr) *sqlast.SelectStmt {
		bStart := len(sc.branchRem)
		defer func() { sc.branchRem = sc.branchRem[:bStart] }()
		for i, p := range top {
			if i != orIdx {
				sc.branchRem = append(sc.branchRem, p)
			}
		}
		sc.branchRem = append(sc.branchRem, branchPred)
		var where *sqlast.Expr
		if len(sc.branchRem[bStart:]) == 1 {
			where = sc.branchRem[bStart]
		} else {
			where = sc.allocExpr(sqlast.Expr{
				Kind: sqlast.ExprAnd,
				Kids: sc.allocExprPtrSlice(sc.branchRem[bStart:]),
				Pos:  orNode.Pos,
			})
		}
		b := *stmt
		b.Where = rewritePredExpr(where, true, sc, st)
		b.OrderBy = nil
		b.Limit = nil
		b.Offset = nil
		b.Set = nil
		return sc.allocStmt(b)
	}

	leftBranch := buildBranch(orNode.Kids[0])
	rightBranch := buildBranch(orNode.Kids[1])

	orders := sc.allocSetOrders(len(stmt.OrderBy))
	for i, o := range stmt.OrderBy {
		outOrd := o.Output
		if outOrd == 0 && o.Path != nil {
			for ci, c := range stmt.Columns {
				if c.Path != nil && pathEqual(c.Path, o.Path) {
					outOrd = ci + 1
					break
				}
			}
		}
		orders[i] = sqlast.SetOrderTerm{
			Output: outOrd,
			Desc:   o.Desc,
			Nulls:  o.Nulls,
			Pos:    o.Pos,
		}
	}
	tail := sc.allocSetTail(sqlast.SetTail{
		OrderBy: orders,
		Limit:   stmt.Limit,
		Offset:  stmt.Offset,
	})
	leftSet := sc.allocSetExpr(sqlast.SetExpr{
		Kind:    sqlast.SetSelectExpr,
		Select:  leftBranch,
		Columns: len(stmt.Columns),
	})
	rightSet := sc.allocSetExpr(sqlast.SetExpr{
		Kind:    sqlast.SetSelectExpr,
		Select:  rightBranch,
		Columns: len(stmt.Columns),
	})
	root := sc.allocSetExpr(sqlast.SetExpr{
		Kind:      sqlast.SetBinaryExpr,
		Operation: sqlast.SetUnionDistinct,
		Left:      leftSet,
		Right:     rightSet,
		Columns:   len(stmt.Columns),
		Pos:       orNode.Pos,
		End:       -1,
	})
	stmt.Set = sc.allocSetTop(sqlast.SetExpression{
		Root:  root,
		First: leftBranch,
		Tail:  tail,
	})
	st.OrExistsUnionRewrites++
}

func exprStructEqual(a, b *sqlast.Expr) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil || a.Kind != b.Kind || a.Op != b.Op || a.Negated != b.Negated || a.Insensitive != b.Insensitive {
		return false
	}
	if !pathEqual(a.Path, b.Path) || !pathEqual(a.RightPath, b.RightPath) {
		return false
	}
	if !operandEqual(a.Value, b.Value) {
		return false
	}
	if !scalarStructEqual(a.ScalarLeft, b.ScalarLeft) || !scalarStructEqual(a.ScalarRight, b.ScalarRight) {
		return false
	}
	if len(a.List) != len(b.List) || len(a.Kids) != len(b.Kids) {
		return false
	}
	for i := range a.List {
		if !operandEqual(a.List[i], b.List[i]) {
			return false
		}
	}
	for i := range a.Kids {
		if !exprStructEqual(a.Kids[i], b.Kids[i]) {
			return false
		}
	}
	return a.Subquery == b.Subquery
}

func scalarStructEqual(a, b *sqlast.ScalarExpr) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil || a.Kind != b.Kind || a.Op != b.Op || a.Agg != b.Agg || a.Cast != b.Cast {
		return false
	}
	if !pathEqual(a.Path, b.Path) || !operandEqual(a.Value, b.Value) {
		return false
	}
	return scalarStructEqual(a.Left, b.Left) && scalarStructEqual(a.Right, b.Right) && scalarStructEqual(a.Else, b.Else)
}

func pathEqual(a, b *sqlast.PathExpr) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil || a.Source != b.Source || a.JSONStep != b.JSONStep {
		return false
	}
	return segmentsEqual(a.Segments, b.Segments)
}

func segmentsEqual(a, b []sqlast.Segment) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func operandEqual(a, b sqlast.Operand) bool {
	return a.Kind == b.Kind && a.Text == b.Text && a.Bool == b.Bool && a.Type == b.Type && a.Ordinal == b.Ordinal
}
