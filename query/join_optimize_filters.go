package query

import (
	"github.com/thesyncim/vibedb-ext/planner"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func (j *statementRelationJoin) prepareOperandFilters(owner *Statement) {
	if j == nil || owner == nil || owner.tree == nil {
		return
	}
	st := j.ensureINLJ()
	n := len(j.operands)
	if len(st.operandFilters) != n {
		st.operandFilters = make([]inljOperandFilter, n)
	}
	clear(st.operandFilters)
	for i := 1; i < len(owner.tree.From); i++ {
		switch owner.tree.From[i].Join {
		case sqlast.JoinLeft:
			st.operandFilters[i].nullable = true
		case sqlast.JoinRight:
			for m := 0; m < i; m++ {
				st.operandFilters[m].nullable = true
			}
		case sqlast.JoinFull:
			for m := 0; m <= i; m++ {
				st.operandFilters[m].nullable = true
			}
		}
	}
	st.whereConjuncts = st.whereConjuncts[:0]
	if owner.tree.Where == nil {
		st.extraPrepared = true
		return
	}
	collectWhereConjuncts(owner.tree.Where, &st.whereConjuncts)
	for _, c := range st.whereConjuncts {
		if c == nil || !exprSupportedByJoinEval(c) {
			continue
		}
		src, mixed := exprSource(c)
		if mixed || src < 0 || src >= n || st.operandFilters[src].nullable || !j.operands[src].physical {
			continue
		}
		if c.Path != nil && c.Path.MergedUsing != 0 {
			continue
		}
		st.operandFilters[src].exprs = append(st.operandFilters[src].exprs, c)
		if _, eq, ok := appendLocalEqIfMatch(c); ok {
			st.operandFilters[src].eqs = append(st.operandFilters[src].eqs, eq)
		}
	}
	if j.provenDomains {
		j.propagateTransitiveOperandEqualities()
	}
}

func (j *statementRelationJoin) propagateTransitiveOperandEqualities() {
	st := j.inlj
	if st == nil || len(j.stages) == 0 {
		return
	}
	type colRef struct {
		ptr string
		src int
	}
	var cols []colRef
	var parent []int
	findCol := func(src int, ptr string) int {
		for i := range cols {
			if cols[i].src == src && cols[i].ptr == ptr {
				return i
			}
		}
		idx := len(cols)
		cols = append(cols, colRef{ptr: ptr, src: src})
		parent = append(parent, idx)
		return idx
	}
	find := func(x int) int {
		for parent[x] != x {
			parent[x] = parent[parent[x]]
			x = parent[x]
		}
		return x
	}
	union := func(a, b int) {
		if ra, rb := find(a), find(b); ra != rb {
			parent[rb] = ra
		}
	}
	n := len(j.operands)
	nonNullPhys := func(s int) bool {
		return s >= 0 && s < n && !st.operandFilters[s].nullable && j.operands[s].physical
	}
	for i := range j.stages {
		stage := &j.stages[i]
		if stage.ref.Join != sqlast.JoinInner || (stage.ref.On != nil && stage.ref.On.Residual) {
			continue
		}
		for k := range stage.keys {
			kl, kr := stage.keys[k].left, stage.keys[k].right
			if kl.root || kr.root || kl.spec == "" || kr.spec == "" || kl.source == kr.source ||
				!nonNullPhys(kl.source) || !nonNullPhys(kr.source) {
				continue
			}
			union(findCol(kl.source, kl.spec), findCol(kr.source, kr.spec))
		}
	}
	var bufL, bufR [128]byte
	for _, c := range st.whereConjuncts {
		if !isSimpleCrossPathEq(c) {
			continue
		}
		ls, rs := c.Path.Source, c.RightPath.Source
		if ls == rs || !nonNullPhys(ls) || !nonNullPhys(rs) {
			continue
		}
		lp := string(c.Path.AppendPointer(bufL[:0]))
		rp := string(c.RightPath.AppendPointer(bufR[:0]))
		if lp != "" && rp != "" {
			union(findCol(ls, lp), findCol(rs, rp))
		}
	}
	if len(cols) == 0 {
		return
	}
	rootEq := make([]inljLocalEq, len(cols))
	hasRootEq := make([]bool, len(cols))
	for src := 0; src < n; src++ {
		if st.operandFilters[src].nullable || !j.operands[src].physical {
			continue
		}
		for _, eq := range st.operandFilters[src].eqs {
			for ci := range cols {
				if cols[ci].src == src && cols[ci].ptr == eq.path {
					if r := find(ci); !hasRootEq[r] {
						rootEq[r], hasRootEq[r] = eq, true
					}
					break
				}
			}
		}
	}
	for ci, col := range cols {
		r := find(ci)
		if !hasRootEq[r] {
			continue
		}
		eqs := st.operandFilters[col.src].eqs
		exists := false
		for _, existing := range eqs {
			if existing.path == col.ptr {
				exists = true
				break
			}
		}
		if !exists {
			prop := rootEq[r]
			prop.path = col.ptr
			st.operandFilters[col.src].eqs = append(eqs, prop)
		}
	}
}

func isSimpleCrossPathEq(c *sqlast.Expr) bool {
	return c != nil && c.Kind == sqlast.ExprCompare && c.Op == sqlast.OpEq && !c.Negated &&
		c.Path != nil && c.RightPath != nil && c.Subquery == nil &&
		c.ScalarLeft == nil && c.ScalarRight == nil && c.Agg == sqlast.AggNone &&
		c.Path.MergedUsing == 0 && c.RightPath.MergedUsing == 0
}

func (j *statementRelationJoin) attachStageExtraWhere(owner *Statement) {
	if j == nil || owner == nil || owner.tree == nil || owner.tree.Where == nil {
		return
	}
	st := j.ensureINLJ()
	reordered := j.execPlan != nil && len(j.execPlan.stages) > 0
	for i := range st.stagePlans {
		st.stagePlans[i].extraWhere = st.stagePlans[i].extraWhere[:0]
	}
	conjuncts := st.whereConjuncts
	for i := range j.stages {
		stage, opIdx := j.stageAndOperand(i)
		if stage.ref.Join == sqlast.JoinLeft && stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual &&
			len(st.stagePlans[i].leftOnEqs) == 0 {
			st.stagePlans[i].leftOnEqs = appendSourceEqualities(st.stagePlans[i].leftOnEqs[:0], stage.ref.On.Expr, stage.index)
		}
		if stage.ref.Join != sqlast.JoinInner || st.operandFilters[opIdx].nullable {
			continue
		}
		for _, expr := range st.operandFilters[opIdx].exprs {
			if err := j.prepareExpr(expr, stage); err == nil {
				st.stagePlans[i].extraWhere = append(st.stagePlans[i].extraWhere, expr)
			}
		}
		if !reordered {
			for _, c := range conjuncts {
				if c == nil || !exprSupportedByJoinEval(c) {
					continue
				}
				minSrc, maxSrc, ok := exprSourceRange(c)
				if !ok || minSrc == maxSrc || maxSrc != opIdx || minSrc < 0 {
					continue
				}
				anyNullable := false
				for s := minSrc; s <= maxSrc; s++ {
					if s >= len(st.operandFilters) || st.operandFilters[s].nullable {
						anyNullable = true
						break
					}
				}
				if !anyNullable {
					if err := j.prepareExpr(c, stage); err == nil {
						st.stagePlans[i].extraWhere = append(st.stagePlans[i].extraWhere, c)
					}
				}
			}
		}
	}
	if len(j.stages) > 0 {
		for opIdx := range st.operandFilters {
			for _, expr := range st.operandFilters[opIdx].exprs {
				_ = j.prepareExpr(expr, &j.stages[0])
			}
		}
	}
	st.extraPrepared = true
}

func collectWhereConjuncts(e *sqlast.Expr, dst *[]*sqlast.Expr) {
	if e == nil {
		return
	}
	if e.Kind == sqlast.ExprAnd && !e.Negated {
		for _, kid := range e.Kids {
			collectWhereConjuncts(kid, dst)
		}
		return
	}
	*dst = append(*dst, e)
}

func relationJoinPathsEqual(a, b relationJoinPath) bool {
	return a.source == b.source && a.column == b.column && a.root == b.root && a.spec == b.spec
}

// extractLocalWhereFilters pulls single-table top-level AND conjuncts from
// where into per-source planner.JoinFilterHint slices.
func extractLocalWhereFilters(where *sqlast.Expr, numSources int) [][]planner.JoinFilterHint {
	if where == nil || numSources <= 0 {
		return make([][]planner.JoinFilterHint, numSources)
	}
	out := make([][]planner.JoinFilterHint, numSources)
	var conjuncts []*sqlast.Expr
	collectWhereConjuncts(where, &conjuncts)
	for _, c := range conjuncts {
		if c == nil {
			continue
		}
		src, mixed := exprSource(c)
		if mixed || src < 0 || src >= numSources {
			continue
		}
		if hint, ok := exprToJoinFilterHint(c); ok {
			out[src] = append(out[src], hint)
		}
	}
	return out
}

func negateCompareOp(op sqlast.CmpOp) sqlast.CmpOp {
	switch op {
	case sqlast.OpEq:
		return sqlast.OpNe
	case sqlast.OpNe:
		return sqlast.OpEq
	case sqlast.OpLt:
		return sqlast.OpGe
	case sqlast.OpLe:
		return sqlast.OpGt
	case sqlast.OpGt:
		return sqlast.OpLe
	case sqlast.OpGe:
		return sqlast.OpLt
	default:
		return op
	}
}

func exprToJoinFilterHint(e *sqlast.Expr) (planner.JoinFilterHint, bool) {
	if e == nil {
		return planner.JoinFilterHint{}, false
	}
	col := pathTopLevelColumn(e.Path)
	hint := planner.JoinFilterHint{Column: col, Op: planner.JoinFilterOther}
	switch e.Kind {
	case sqlast.ExprCompare:
		if e.RightPath != nil || e.Subquery != nil || col == "" {
			return hint, true
		}
		litJSON := operandToJSONBound(e.Value)
		op := e.Op
		if e.Negated {
			op = negateCompareOp(op)
		}
		switch op {
		case sqlast.OpEq:
			hint.Op, hint.LowerJSON, hint.UpperJSON = planner.JoinFilterEq, litJSON, litJSON
		case sqlast.OpNe:
			hint.Op = planner.JoinFilterNeq
		case sqlast.OpLt:
			hint.Op, hint.UpperJSON = planner.JoinFilterLt, litJSON
		case sqlast.OpLe:
			hint.Op, hint.UpperJSON = planner.JoinFilterLte, litJSON
		case sqlast.OpGt:
			hint.Op, hint.LowerJSON = planner.JoinFilterGt, litJSON
		case sqlast.OpGe:
			hint.Op, hint.LowerJSON = planner.JoinFilterGte, litJSON
		default:
			return planner.JoinFilterHint{}, false
		}
		return hint, true
	case sqlast.ExprIn:
		if e.Subquery == nil && col != "" {
			if e.Negated {
				hint.Op = planner.JoinFilterNeq
			} else {
				hint.Op, hint.InCount = planner.JoinFilterIn, len(e.List)
			}
		}
		return hint, true
	case sqlast.ExprBetween:
		if col != "" && len(e.List) == 2 && !e.Negated {
			hint.Op = planner.JoinFilterBetween
			hint.LowerJSON = operandToJSONBound(e.List[0])
			hint.UpperJSON = operandToJSONBound(e.List[1])
		}
		return hint, true
	case sqlast.ExprIsNull:
		if col == "" {
			return planner.JoinFilterHint{}, false
		}
		hint.Op = planner.JoinFilterIsNull
		if e.Negated {
			hint.Op = planner.JoinFilterIsNotNull
		}
		return hint, true
	default:
		return hint, true
	}
}

func operandToJSONBound(op sqlast.Operand) string {
	switch op.Kind {
	case sqlast.OperandNumber:
		return op.Text
	case sqlast.OperandString:
		return `"` + op.Text + `"`
	default:
		return ""
	}
}

func pathTopLevelColumn(p *sqlast.PathExpr) string {
	if p == nil || len(p.Segments) == 0 || p.Segments[0].IsIndex {
		return ""
	}
	return p.Segments[0].Key
}

func isJoinKeyPath(p *sqlast.PathExpr) bool {
	return p != nil && len(p.Segments) == 1 && !p.Segments[0].IsIndex && p.Segments[0].Key == JoinKey
}
