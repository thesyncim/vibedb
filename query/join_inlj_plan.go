package query

import (
	"math"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ConfigureJoinIndexes supplies immutable per-table index metadata (Primary
// Keys and Ready Exact Secondary Indexes) to a prepared Statement so the
// planner can select Index Nested-Loop Join (INLJ) on both generalized N-way
// joins and eligible 2-way physical INNER/LEFT joins, and report
// "index-nested-loop" accurately in EXPLAIN.
func (s *Statement) ConfigureJoinIndexes(
	resolve func(table string) (JoinTableIndexMeta, bool),
) error {
	if s == nil || resolve == nil {
		return nil
	}
	if s.nested != nil {
		if s.nested.window != nil && s.nested.window.input != nil {
			if err := s.nested.window.input.ConfigureJoinIndexes(resolve); err != nil {
				return err
			}
		}
		if s.nested.set != nil {
			for i := range s.nested.set.leaves {
				if s.nested.set.leaves[i].stmt != nil {
					if err := s.nested.set.leaves[i].stmt.ConfigureJoinIndexes(resolve); err != nil {
						return err
					}
				}
			}
		}
		if s.nested.derived != nil && s.nested.derived.stmt != nil {
			if err := s.nested.derived.stmt.ConfigureJoinIndexes(resolve); err != nil {
				return err
			}
		}
		if s.nested.ctes != nil && s.nested.ownsCTEs {
			for i := range s.nested.ctes.defs {
				if s.nested.ctes.defs[i].stmt != nil {
					if err := s.nested.ctes.defs[i].stmt.ConfigureJoinIndexes(resolve); err != nil {
						return err
					}
				}
			}
		}
		for i := range s.nested.subqueries {
			if s.nested.subqueries[i].stmt != nil {
				if err := s.nested.subqueries[i].stmt.ConfigureJoinIndexes(resolve); err != nil {
					return err
				}
			}
		}
		if j := s.nested.relationJoin; j != nil {
			for i := range j.operands {
				if j.operands[i].stmt != nil {
					if err := j.operands[i].stmt.ConfigureJoinIndexes(resolve); err != nil {
						return err
					}
				}
			}
			j.configureINLJ(s, resolve)
			return nil
		}
	}
	return s.tryPromoteTwoWayINLJ(resolve)
}

// proveJoinDomains checks whether every path-to-path comparison in s's JOIN ON
// clauses and WHERE/HAVING predicates compares statically proven matching SQL
// column domains. When true, local predicate pushdown and streaming INLJ can
// prune rows safely without risking missed PostgreSQL 42883 diagnostics.
func (s *Statement) proveJoinDomains(
	resolve func(collection, pointer string) SQLPathDomain,
) {
	if s == nil || s.tree == nil || resolve == nil {
		return
	}
	if s.nested != nil {
		if s.nested.window != nil && s.nested.window.input != nil {
			s.nested.window.input.proveJoinDomains(resolve)
		}
		if s.nested.derived != nil && s.nested.derived.stmt != nil {
			s.nested.derived.stmt.proveJoinDomains(resolve)
		}
		if s.nested.set != nil {
			for i := range s.nested.set.leaves {
				if s.nested.set.leaves[i].stmt != nil {
					s.nested.set.leaves[i].stmt.proveJoinDomains(resolve)
				}
			}
		}
		if s.nested.ctes != nil && s.nested.ownsCTEs {
			for i := range s.nested.ctes.defs {
				if s.nested.ctes.defs[i].stmt != nil {
					s.nested.ctes.defs[i].stmt.proveJoinDomains(resolve)
				}
			}
		}
		for i := range s.nested.subqueries {
			if s.nested.subqueries[i].stmt != nil {
				s.nested.subqueries[i].stmt.proveJoinDomains(resolve)
			}
		}
		if j := s.nested.relationJoin; j != nil {
			for i := range j.operands {
				if j.operands[i].stmt != nil {
					j.operands[i].stmt.proveJoinDomains(resolve)
				}
			}
		}
	}
	if len(s.tree.From) <= 1 {
		return
	}
	proven := allJoinPathComparisonsProven(s.tree, resolve)
	s.provenJoinDomains = proven
	if j := s.relationJoin(); j != nil {
		j.provenDomains = proven
	}
}

func allJoinPathComparisonsProven(
	tree *sqlast.SelectStmt,
	resolve func(collection, pointer string) SQLPathDomain,
) bool {
	if tree == nil {
		return false
	}
	checkPathPair := func(left, right *sqlast.PathExpr) bool {
		if left == nil || right == nil || left.MergedUsing != 0 || right.MergedUsing != 0 {
			return false
		}
		if left.Source < 0 || left.Source >= len(tree.From) ||
			right.Source < 0 || right.Source >= len(tree.From) {
			return false
		}
		lRef := &tree.From[left.Source]
		rRef := &tree.From[right.Source]
		if lRef.Kind != sqlast.RelationTable || rRef.Kind != sqlast.RelationTable {
			return false
		}
		var lBuf, rBuf [128]byte
		lDom := resolve(lRef.Name, byteview.String(left.AppendPointer(lBuf[:0])))
		rDom := resolve(rRef.Name, byteview.String(right.AppendPointer(rBuf[:0])))
		return lDom != SQLPathDomainUnknown && lDom == rDom
	}
	var walkExpr func(e *sqlast.Expr) bool
	walkExpr = func(e *sqlast.Expr) bool {
		if e == nil {
			return true
		}
		if e.Kind == sqlast.ExprCompare && e.RightPath != nil {
			if !checkPathPair(e.Path, e.RightPath) {
				return false
			}
		}
		if e.ScalarLeft != nil || e.ScalarRight != nil {
			if cmp := sqlast.NullSafePathComparison(e.ScalarLeft); cmp != nil && !walkExpr(cmp) {
				return false
			}
			if cmp := sqlast.NullSafePathComparison(e.ScalarRight); cmp != nil && !walkExpr(cmp) {
				return false
			}
		}
		for _, kid := range e.Kids {
			if !walkExpr(kid) {
				return false
			}
		}
		return true
	}
	for i := 1; i < len(tree.From); i++ {
		ref := &tree.From[i]
		if ref.On == nil {
			continue
		}
		for k := range ref.On.Keys {
			if !checkPathPair(ref.On.Keys[k].Left, ref.On.Keys[k].Right) {
				return false
			}
		}
		if !walkExpr(ref.On.Expr) {
			return false
		}
	}
	if !walkExpr(tree.Where) || !walkExpr(tree.Having) {
		return false
	}
	return true
}

// tryPromoteTwoWayINLJ promotes a 2-way physical projected INNER or LEFT JOIN
// onto the generalized relationJoin pipeline when a Primary Key or Exact
// Secondary Index enables streaming Index Nested-Loop Join without 64 MiB heap
// materialization. Semi-joins (where the joined side is never read) and
// unindexed joins stay on their existing legacy path unchanged.
func (s *Statement) tryPromoteTwoWayINLJ(
	resolve func(table string) (JoinTableIndexMeta, bool),
) error {
	if s.tree == nil || len(s.tree.From) != 2 || s.relationJoin() != nil ||
		s.hasDecorrelatedExists() || s.window() != nil || s.setSQL() != nil ||
		s.distinctOn != nil || s.extAgg != nil {
		return nil
	}
	if selectExprHasMatch(s.tree.Where) {
		// Preserve dedicated TIN-driven 2-table join (runFileTinJoined) so
		// ==> and SCORE() bind cleanly to the driving table's TinBuild.
		return nil
	}
	if !s.provenJoinDomains {
		return nil
	}
	leftRef := &s.tree.From[0]
	rightRef := &s.tree.From[1]
	if leftRef.Kind != sqlast.RelationTable || rightRef.Kind != sqlast.RelationTable ||
		(rightRef.Join != sqlast.JoinInner && rightRef.Join != sqlast.JoinLeft) ||
		rightRef.On == nil || rightRef.On.Residual || rightRef.On.Using || len(rightRef.On.Keys) != 1 {
		return nil
	}
	key := &rightRef.On.Keys[0]
	if key.Left == nil || key.Right == nil || key.Left.Source != 0 || key.Right.Source != 1 {
		return nil
	}
	if isJoinKeyPath(key.Left) || isJoinKeyPath(key.Right) {
		return nil
	}
	// Preserve legacy semi-join fast path when the joined table (From[1]) is
	// not read anywhere outside the ON equality (unless it is a LEFT JOIN).
	// Check the AST directly rather than compiled planJoin.fanOut, because
	// optimizeLegacyTwoWayJoin may have swapped From[0] and From[1].
	if rightRef.Join != sqlast.JoinLeft && !selectUsesSourceOutsideOn(s.tree, 1) {
		return nil
	}

	leftMeta, hasLeft := resolve(leftRef.Name)
	rightMeta, hasRight := resolve(rightRef.Name)
	if !hasLeft && !hasRight {
		return nil
	}

	leftNullable := false
	rightNullable := rightRef.Join == sqlast.JoinLeft
	var localEqs [2][]inljLocalEq
	extractSelectLocalEqualities(s.tree.Where, 2, []bool{leftNullable, rightNullable}, localEqs[:])

	var lKeyBuf, rKeyBuf [128]byte
	leftKeyPtr := byteview.String(key.Left.AppendPointer(lKeyBuf[:0]))
	rightKeyPtr := byteview.String(key.Right.AppendPointer(rKeyBuf[:0]))

	hasLimit := s.tree.Limit != nil && len(s.tree.OrderBy) == 0 && len(s.tree.GroupBy) == 0 && !s.tree.Distinct && !selectHasAggregate(s.tree)

	type dirEval struct {
		valid    bool
		flipped  bool
		cost     float64
		match    inljIndexMatch
		outerEst float64
	}
	evalDir := func(flipped bool, outerMeta, innerMeta JoinTableIndexMeta, outerEqs, innerEqs []inljLocalEq, innerKeyPtr string) dirEval {
		if len(innerMeta.Indexes) == 0 {
			return dirEval{}
		}
		match, ok := matchSingleKeyIndex(innerMeta.Indexes, innerKeyPtr, innerEqs)
		if !ok {
			return dirEval{}
		}
		outerEst := estimateOperandRowsWithIndexes(outerMeta, outerEqs)
		if !shouldPlanINLJ(outerEst, innerMeta.RowCount, innerMeta.EstimatedBytes, match, hasLimit) {
			return dirEval{}
		}
		// Prefer indexed outer + indexed inner; penalize unindexed outer scan.
		outerCost := outerEst
		if !hasLocalIndexMatch(outerMeta.Indexes, outerEqs) {
			outerCost = float64(max(outerMeta.RowCount, 1))
		}
		probeFactor := 2.0
		if !match.index.Primary {
			probeFactor = 4.0
			if !match.fullMatch {
				probeFactor = 8.0
			}
		}
		return dirEval{
			valid:    true,
			flipped:  flipped,
			cost:     outerCost + outerEst*probeFactor,
			match:    match,
			outerEst: outerEst,
		}
	}

	d0 := evalDir(false, leftMeta, rightMeta, localEqs[0], localEqs[1], rightKeyPtr)
	var d1 dirEval
	if rightRef.Join == sqlast.JoinInner {
		d1 = evalDir(true, rightMeta, leftMeta, localEqs[1], localEqs[0], leftKeyPtr)
	}
	chosen := d0
	if d1.valid && (!chosen.valid || d1.cost < chosen.cost) {
		chosen = d1
	}
	if !chosen.valid {
		return nil
	}

	// Promote Statement in place to statementRelationJoin with INLJ!
	prevSwap := s.swapLegacyJoin
	s.swapLegacyJoin = false
	if err := s.prepareRelationJoin(s.paramBase, nil, nil); err != nil {
		s.swapLegacyJoin = prevSwap
		return nil
	}
	j := s.relationJoin()
	j.provenDomains = s.provenJoinDomains

	if chosen.flipped {
		// Build a 1-stage flipped execPlan: From[1] drives, From[0] is probed
		// via INLJ, and output columns scatter directly to authored offsets [0, 1].
		origStage := &j.stages[0]
		origKey := origStage.keys[0]
		refCopy := *j.operands[0].ref
		refCopy.Join = sqlast.JoinInner
		refCopy.On = &sqlast.JoinCond{
			Keys: []sqlast.JoinKeyCond{{
				Left:  s.tree.From[1].On.Keys[0].Right,
				Right: s.tree.From[1].On.Keys[0].Left,
			}},
		}
		lPath := origKey.right
		lPath.column = 0
		rPath := origKey.left
		rPath.column = 0
		j.execPlan = &relationJoinExecPlan{
			prefixLen:    2,
			firstOperand: 1,
			rightOperand: []int{0},
			buildRight:   []bool{false},
			stages: []relationJoinStage{{
				ref:             &refCopy,
				index:           0,
				leftColumns:     j.operands[1].columns,
				rightOffset:     j.operands[1].columns,
				outputColumns:   j.operands[0].columns + j.operands[1].columns,
				keys:            []relationJoinKey{{left: lPath, right: rPath}},
				keyPositions:    []int{origStage.keyPositions[0]},
				keyReversed:     []bool{!origStage.keyReversed[0]},
				algorithm:       joinAlgoIndexNestedLoop,
				leftOutOffsets:  []int{j.sources[1].offset},
				rightOutOffsets: []int{j.sources[0].offset},
			}},
		}
	}

	s.refreshLegacyJoinSpecs()
	if err := s.describe(); err != nil {
		// Roll back cleanly on any unexpected schema issue.
		s.nested.relationJoin.release()
		s.nested.relationJoin = nil
		s.swapLegacyJoin = prevSwap
		s.refreshLegacyJoinSpecs()
		_ = s.describe()
		s.prepareMode = true
		_ = s.lower(s.args)
		s.prepareMode = false
		return err
	}
	s.prepareMode = true
	lowerErr := s.lower(s.args)
	s.prepareMode = false
	if lowerErr != nil {
		s.nested.relationJoin.release()
		s.nested.relationJoin = nil
		s.swapLegacyJoin = prevSwap
		s.refreshLegacyJoinSpecs()
		_ = s.describe()
		s.prepareMode = true
		_ = s.lower(s.args)
		s.prepareMode = false
		return lowerErr
	}
	j.configureINLJ(s, resolve)
	return nil
}

func (j *statementRelationJoin) configureINLJ(
	owner *Statement,
	resolve func(table string) (JoinTableIndexMeta, bool),
) {
	if j == nil || owner == nil || owner.tree == nil {
		return
	}
	st := j.ensureINLJ()
	st.configured = true
	j.prepareOperandFilters(owner)

	// If operand 0 has a Primary Key or Unique index equality filter in WHERE
	// AND every stage in a reordered leading INNER JOIN prefix can be answered
	// by INLJ in authored order, preserve operand 0 as the driving side so a
	// 1-row PK lookup never gets reordered behind a larger unfiltered table.
	if j.execPlan != nil && len(j.execPlan.stages) > 0 && j.execPlan.firstOperand != 0 &&
		j.operands[0].physical && !st.operandFilters[0].nullable {
		if m0, ok := resolve(j.operands[0].ref.Name); ok &&
			hasUniqueLocalIndexMatch(m0.Indexes, st.operandFilters[0].eqs) {
			allInnerIndexed := true
			for i := 0; i < j.execPlan.prefixLen-1; i++ {
				op := &j.operands[i+1]
				if !op.physical {
					allInnerIndexed = false
					break
				}
				mi, hasMi := resolve(op.ref.Name)
				if !hasMi {
					allInnerIndexed = false
					break
				}
				var innerEqs []inljLocalEq
				if j.stages[i].ref.Join == sqlast.JoinInner && !st.operandFilters[i+1].nullable {
					innerEqs = st.operandFilters[i+1].eqs
				}
				if _, matched := matchStageJoinIndex(&j.stages[i], mi.Indexes, innerEqs); !matched {
					allInnerIndexed = false
					break
				}
			}
			if allInnerIndexed {
				j.execPlan = nil
			}
		}
	}

	j.tryReorderPrefixForINLJ(owner, resolve)

	firstIdx := 0
	if j.execPlan != nil && len(j.execPlan.stages) > 0 {
		firstIdx = j.execPlan.firstOperand
	}
	var outerEst float64 = 100
	if j.provenDomains {
		if m, ok := resolve(j.operands[firstIdx].ref.Name); ok {
			outerEst = estimateOperandRowsWithIndexes(m, st.operandFilters[firstIdx].eqs)
			if hasLocalIndexMatch(m.Indexes, st.operandFilters[firstIdx].eqs) {
				if pks, ok := appendOperandProjectedKeys(st.operandFilters[firstIdx].projKeys[:0], owner, j, -1, firstIdx); ok && len(pks) <= MaxProjectedJoinFields {
					st.operandFilters[firstIdx].projKeys = pks
				}
			}
		}
	}
	hasLimit := owner.tree.Limit != nil && len(owner.tree.OrderBy) == 0 &&
		len(owner.tree.GroupBy) == 0 && !owner.tree.Distinct && !selectHasAggregate(owner.tree)

	reordered := j.execPlan != nil && len(j.execPlan.stages) > 0
	for i := range j.stages {
		st.stagePlans[i] = inljStagePlan{}
		stage := &j.stages[i]
		opIdx := i + 1
		if reordered && i < len(j.execPlan.stages) {
			stage = &j.execPlan.stages[i]
			opIdx = j.execPlan.rightOperand[i]
		}
		op := &j.operands[opIdx]
		if op.lateral != nil || op.fn != nil {
			continue
		}

		// Special case: stage 0 RIGHT JOIN with indexed physical left operand.
		if i == 0 && !reordered && stage.ref.Join == sqlast.JoinRight && j.operands[0].physical && op.physical {
			if leftMeta, ok := resolve(j.operands[0].ref.Name); ok && len(leftMeta.Indexes) > 0 {
				var rightEst float64 = 100
				if rightMeta, okR := resolve(op.ref.Name); okR {
					rightEst = estimateOperandRowsWithIndexes(rightMeta, st.operandFilters[1].eqs)
				}
				if match, matched := matchRightStageLeftIndex(stage, leftMeta.Indexes); matched &&
					shouldPlanINLJ(rightEst, leftMeta.RowCount, leftMeta.EstimatedBytes, match, hasLimit) {
					st.stagePlans[i] = inljStagePlan{
						planned:      true,
						rightFlipped: true,
						match:        match,
					}
					stage.algorithm = joinAlgoIndexNestedLoop
					outerEst = max(1, rightEst)
					continue
				}
			}
		}

		if !op.physical || (stage.ref.Join != sqlast.JoinInner && stage.ref.Join != sqlast.JoinLeft) {
			continue
		}
		innerMeta, hasInner := resolve(op.ref.Name)
		if !hasInner || len(innerMeta.Indexes) == 0 {
			continue
		}
		var innerEqs []inljLocalEq
		if stage.ref.Join == sqlast.JoinInner && !st.operandFilters[opIdx].nullable {
			innerEqs = st.operandFilters[opIdx].eqs
		} else if stage.ref.Join == sqlast.JoinLeft && stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual {
			innerEqs = appendSourceEqualities(st.stagePlans[i].leftOnEqs[:0], stage.ref.On.Expr, stage.index)
			st.stagePlans[i].leftOnEqs = innerEqs
		}
		match, matched := matchStageJoinIndex(stage, innerMeta.Indexes, innerEqs)
		if !matched {
			continue
		}
		if shouldPlanINLJ(outerEst, innerMeta.RowCount, innerMeta.EstimatedBytes, match, hasLimit) {
			st.stagePlans[i].planned = true
			st.stagePlans[i].match = match
			stage.algorithm = joinAlgoIndexNestedLoop
			if match.index.Primary && match.fullMatch && j.provenDomains {
				if pks, ok := appendOperandProjectedKeys(st.stagePlans[i].projKeys[:0], owner, j, i, opIdx); ok && len(pks) <= MaxProjectedJoinFields {
					st.stagePlans[i].projKeys = pks
				}
			}
		} else if match.index.Primary && match.fullMatch && j.provenDomains && outerEst <= float64(innerMeta.RowCount) {
			if pks, ok := appendOperandProjectedKeys(st.stagePlans[i].projKeys[:0], owner, j, i, opIdx); ok && len(pks) > 0 && len(pks) <= 4 {
				st.stagePlans[i].projKeys = pks
			}
		}
		if match.index.Primary || match.index.Unique {
			// 1:0..1 lookup preserves or reduces cardinality.
		} else {
			outerEst = max(1, outerEst*2)
		}
	}

	j.attachStageExtraWhere(owner)
}

func (j *statementRelationJoin) prepareOperandFilters(owner *Statement) {
	if j == nil || owner == nil || owner.tree == nil {
		return
	}
	st := j.ensureINLJ()
	n := len(j.operands)
	if len(st.operandFilters) != n {
		st.operandFilters = make([]inljOperandFilter, n)
	}
	for i := range st.operandFilters {
		st.operandFilters[i] = inljOperandFilter{}
	}
	// Compute nullability across the authored FROM sequence.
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
		if mixed || src < 0 || src >= n {
			continue
		}
		if st.operandFilters[src].nullable || !j.operands[src].physical {
			continue
		}
		if c.Path != nil && c.Path.MergedUsing != 0 {
			continue
		}
		st.operandFilters[src].exprs = append(st.operandFilters[src].exprs, c)
		if c.Kind == sqlast.ExprCompare && c.Op == sqlast.OpEq && !c.Negated &&
			c.Path != nil && c.RightPath == nil && c.Subquery == nil &&
			c.ScalarLeft == nil && c.ScalarRight == nil && c.Agg == sqlast.AggNone {
			var buf [128]byte
			ptr := string(c.Path.AppendPointer(buf[:0]))
			if ptr != "" {
				st.operandFilters[src].eqs = append(st.operandFilters[src].eqs, inljLocalEq{
					path:    ptr,
					operand: c.Value,
					expr:    c,
				})
			}
		}
	}
	if j.provenDomains {
		j.propagateTransitiveOperandEqualities()
	}
}

// propagateTransitiveOperandEqualities propagates constant/parameter WHERE
// equality filters across non-nullable INNER JOIN equijoin equivalence classes
// (e.g. e.tenant_id = 1 AND m.tenant_id = e.tenant_id => m.tenant_id = 1) so
// composite secondary indexes on reordered driving operands can prefix-seek.
// Derived equalities are added only to operandFilters[src].eqs (never exprs)
// so authored WHERE coverage tracking remains exact.
func (j *statementRelationJoin) propagateTransitiveOperandEqualities() {
	st := j.inlj
	if st == nil || len(j.stages) == 0 {
		return
	}
	type colRef struct {
		src int
		ptr string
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
		cols = append(cols, colRef{src: src, ptr: ptr})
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
		ra, rb := find(a), find(b)
		if ra != rb {
			parent[rb] = ra
		}
	}
	n := len(j.operands)
	// Seed equivalence classes from non-nullable INNER JOIN equijoin keys.
	for i := range j.stages {
		stage := &j.stages[i]
		if stage.ref.Join != sqlast.JoinInner {
			continue
		}
		if stage.ref.On != nil && stage.ref.On.Residual {
			continue
		}
		for k := range stage.keys {
			kl, kr := stage.keys[k].left, stage.keys[k].right
			if kl.root || kr.root || kl.spec == "" || kr.spec == "" {
				continue
			}
			ls, rs := kl.source, kr.source
			if ls < 0 || ls >= n || rs < 0 || rs >= n || ls == rs {
				continue
			}
			if st.operandFilters[ls].nullable || st.operandFilters[rs].nullable ||
				!j.operands[ls].physical || !j.operands[rs].physical {
				continue
			}
			union(findCol(ls, kl.spec), findCol(rs, kr.spec))
		}
	}
	// Include top-level non-negated WHERE col = col equalities between
	// non-nullable physical operands.
	var bufL, bufR [128]byte
	for _, c := range st.whereConjuncts {
		if c == nil || c.Kind != sqlast.ExprCompare || c.Op != sqlast.OpEq || c.Negated ||
			c.Path == nil || c.RightPath == nil || c.Subquery != nil ||
			c.ScalarLeft != nil || c.ScalarRight != nil || c.Agg != sqlast.AggNone ||
			c.Path.MergedUsing != 0 || c.RightPath.MergedUsing != 0 {
			continue
		}
		ls, rs := c.Path.Source, c.RightPath.Source
		if ls < 0 || ls >= n || rs < 0 || rs >= n || ls == rs {
			continue
		}
		if st.operandFilters[ls].nullable || st.operandFilters[rs].nullable ||
			!j.operands[ls].physical || !j.operands[rs].physical {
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
	// Record one constant equality per equivalence class root.
	rootEq := make([]inljLocalEq, len(cols))
	hasRootEq := make([]bool, len(cols))
	for src := 0; src < n; src++ {
		if st.operandFilters[src].nullable || !j.operands[src].physical {
			continue
		}
		for _, eq := range st.operandFilters[src].eqs {
			for ci := range cols {
				if cols[ci].src == src && cols[ci].ptr == eq.path {
					r := find(ci)
					if !hasRootEq[r] {
						rootEq[r] = eq
						hasRootEq[r] = true
					}
					break
				}
			}
		}
	}
	// Propagate into every non-nullable physical member lacking that path eq.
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
		if exists {
			continue
		}
		prop := rootEq[r]
		prop.path = col.ptr
		st.operandFilters[col.src].eqs = append(eqs, prop)
	}
}

// tryReorderPrefixForINLJ evaluates each physical non-nullable operand in a
// leading contiguous INNER JOIN prefix as a potential INLJ driving table.
// Hash-join ordering places the larger table on the left and the smaller on the
// build side; INLJ flips that: driving from a smaller locally-indexed operand
// and probing larger PK/unique-indexed inner operands eliminates full scans
// and reduces total index probes.
func (j *statementRelationJoin) tryReorderPrefixForINLJ(
	owner *Statement,
	resolve func(table string) (JoinTableIndexMeta, bool),
) {
	if j == nil || owner == nil || owner.tree == nil || !j.provenDomains || len(j.operands) < 2 {
		return
	}
	st := j.inlj
	if st == nil {
		return
	}
	// Determine maximal leading contiguous pure inner equijoin prefix.
	prefixLen := 1
prefixLoop:
	for i := 1; i < len(j.operands); i++ {
		ref := j.operands[i].ref
		if ref == nil || ref.Lateral != nil || j.operands[i].lateral != nil || j.operands[i].fn != nil {
			break
		}
		if ref.Join != sqlast.JoinInner || ref.On == nil || ref.On.Using || ref.On.Residual || len(ref.On.Keys) == 0 {
			break
		}
		for k := range ref.On.Keys {
			key := &ref.On.Keys[k]
			if key.Left == nil || key.Right == nil ||
				key.Left.Source < 0 || key.Left.Source > i ||
				key.Right.Source < 0 || key.Right.Source > i ||
				key.Left.Source == key.Right.Source {
				break prefixLoop
			}
		}
		prefixLen = i + 1
	}
	if prefixLen < 2 {
		return
	}

	// Verify all operands in the prefix are physical, non-nullable, and have index metadata.
	metas := make([]JoinTableIndexMeta, prefixLen)
	for i := 0; i < prefixLen; i++ {
		if !j.operands[i].physical || st.operandFilters[i].nullable {
			return
		}
		m, ok := resolve(j.operands[i].ref.Name)
		if !ok {
			return
		}
		metas[i] = m
	}

	// Collect all authored equijoin keys inside [0..prefixLen-1] in local column coordinates.
	type keyInfo struct {
		leftSrc  int
		rightSrc int
		left     relationJoinPath
		right    relationJoinPath
		leftAST  *sqlast.PathExpr
		rightAST *sqlast.PathExpr
		pos      int
		reversed bool
	}
	var allKeys []keyInfo
	for sIdx := 0; sIdx < prefixLen-1; sIdx++ {
		origStage := &j.stages[sIdx]
		cond := origStage.ref.On
		for k := range origStage.keys {
			key := origStage.keys[k]
			lSrc, rSrc := key.left.source, key.right.source
			if lSrc < 0 || lSrc >= prefixLen || rSrc < 0 || rSrc >= prefixLen || lSrc == rSrc {
				return
			}
			lLocal := key.left
			lLocal.column -= j.sources[lSrc].offset
			rLocal := key.right
			if lLocal.column < 0 || rLocal.column < 0 {
				return
			}
			allKeys = append(allKeys, keyInfo{
				leftSrc:  lSrc,
				rightSrc: rSrc,
				left:     lLocal,
				right:    rLocal,
				leftAST:  cond.Keys[k].Left,
				rightAST: cond.Keys[k].Right,
				pos:      origStage.keyPositions[k],
				reversed: origStage.keyReversed[k],
			})
		}
	}
	if len(allKeys) == 0 {
		return
	}

	probeUnitCost := func(m inljIndexMatch) float64 {
		switch {
		case m.index.Primary && m.fullMatch:
			return 1.0
		case m.index.Unique && m.fullMatch:
			return 1.5
		case m.fullMatch:
			return 3.0
		default:
			return 5.0
		}
	}

	// Evaluate a fixed operand order [0..prefixLen-1].
	evalOrder := func(order []int) (cost float64, allINLJ bool) {
		first := order[0]
		outerEst := estimateOperandRowsWithIndexes(metas[first], st.operandFilters[first].eqs)
		if hasLocalIndexMatch(metas[first].Indexes, st.operandFilters[first].eqs) {
			cost = outerEst
		} else {
			cost = float64(max(metas[first].RowCount, 1))
		}
		curRows := outerEst
		allINLJ = true
		inJoined := make([]bool, prefixLen)
		inJoined[first] = true
		for step := 1; step < prefixLen; step++ {
			next := order[step]
			var synth relationJoinStage
			for _, ki := range allKeys {
				if inJoined[ki.leftSrc] && ki.rightSrc == next {
					synth.keys = append(synth.keys, relationJoinKey{left: ki.left, right: ki.right})
				} else if inJoined[ki.rightSrc] && ki.leftSrc == next {
					synth.keys = append(synth.keys, relationJoinKey{left: ki.right, right: ki.left})
				}
			}
			if len(synth.keys) == 0 {
				return math.Inf(1), false
			}
			match, matched := matchStageJoinIndex(&synth, metas[next].Indexes, st.operandFilters[next].eqs)
			if !matched {
				allINLJ = false
				cost += float64(max(metas[next].RowCount, 1))*1.5 + curRows
				curRows = max(1, curRows*2)
			} else {
				cost += curRows * probeUnitCost(match)
				if !match.index.Primary && !match.index.Unique {
					curRows = max(1, curRows*2)
				}
			}
			inJoined[next] = true
		}
		return cost, allINLJ
	}

	// Baseline order (current j.execPlan if already covering prefixLen, else authored).
	curOrder := make([]int, prefixLen)
	for i := 0; i < prefixLen; i++ {
		curOrder[i] = i
	}
	if j.execPlan != nil && len(j.execPlan.stages) == prefixLen-1 && j.execPlan.prefixLen == prefixLen {
		curOrder[0] = j.execPlan.firstOperand
		copy(curOrder[1:], j.execPlan.rightOperand)
	}
	curCost, _ := evalOrder(curOrder)

	// Find the cheapest connected all-INLJ order across candidate driving operands.
	bestCost := curCost
	var bestOrder []int
	candOrder := make([]int, prefixLen)
	used := make([]bool, prefixLen)
	for d := 0; d < prefixLen; d++ {
		if !hasLocalIndexMatch(metas[d].Indexes, st.operandFilters[d].eqs) {
			continue
		}
		clear(used)
		candOrder[0] = d
		used[d] = true
		okOrder := true
		for step := 1; step < prefixLen; step++ {
			pick := -1
			pickScore := math.Inf(1)
			for cand := 0; cand < prefixLen; cand++ {
				if used[cand] {
					continue
				}
				var synth relationJoinStage
				for _, ki := range allKeys {
					if used[ki.leftSrc] && ki.rightSrc == cand {
						synth.keys = append(synth.keys, relationJoinKey{left: ki.left, right: ki.right})
					} else if used[ki.rightSrc] && ki.leftSrc == cand {
						synth.keys = append(synth.keys, relationJoinKey{left: ki.right, right: ki.left})
					}
				}
				if len(synth.keys) == 0 {
					continue
				}
				match, matched := matchStageJoinIndex(&synth, metas[cand].Indexes, st.operandFilters[cand].eqs)
				if !matched {
					continue
				}
				sc := probeUnitCost(match)
				if sc < pickScore {
					pickScore = sc
					pick = cand
				}
			}
			if pick < 0 {
				okOrder = false
				break
			}
			candOrder[step] = pick
			used[pick] = true
		}
		if !okOrder {
			continue
		}
		cost, allINLJ := evalOrder(candOrder)
		if allINLJ && cost < bestCost*0.85 {
			bestCost = cost
			bestOrder = append(bestOrder[:0], candOrder...)
		}
	}
	if len(bestOrder) != prefixLen {
		return
	}

	// If the chosen order is the authored order, clear any reordered execPlan.
	isAuthored := true
	for i := 0; i < prefixLen; i++ {
		if bestOrder[i] != i {
			isAuthored = false
			break
		}
	}
	if isAuthored {
		j.execPlan = nil
		return
	}

	// Build reordered execution plan for [0..prefixLen-1], scattering columns
	// back to authored j.sources[src].offset on step prefixLen-2.
	execPlan := &relationJoinExecPlan{
		prefixLen:    prefixLen,
		firstOperand: bestOrder[0],
		stages:       make([]relationJoinStage, prefixLen-1),
		rightOperand: make([]int, prefixLen-1),
		buildRight:   make([]bool, prefixLen-1),
	}
	inJoined := make([]bool, prefixLen)
	curOffset := make([]int, prefixLen)
	inJoined[bestOrder[0]] = true
	curOffset[bestOrder[0]] = 0
	leftCols := j.operands[bestOrder[0]].columns

	totalOutCols := j.stages[prefixLen-2].outputColumns
	leftOwnerSrc := make([]int, 0, totalOutCols)
	leftOwnerLocal := make([]int, 0, totalOutCols)
	for c := 0; c < j.operands[bestOrder[0]].columns; c++ {
		leftOwnerSrc = append(leftOwnerSrc, bestOrder[0])
		leftOwnerLocal = append(leftOwnerLocal, c)
	}
	for step := 0; step < prefixLen-1; step++ {
		rightSrc := bestOrder[step+1]
		rightCols := j.operands[rightSrc].columns
		execPlan.rightOperand[step] = rightSrc

		refCopy := *j.operands[rightSrc].ref
		refCopy.Join = sqlast.JoinInner
		refCopy.On = &sqlast.JoinCond{}

		var stageKeys []relationJoinKey
		var stagePositions []int
		var stageReversed []bool
		for _, ki := range allKeys {
			if inJoined[ki.leftSrc] && ki.rightSrc == rightSrc {
				lp := ki.left
				lp.column += curOffset[ki.leftSrc]
				stageKeys = append(stageKeys, relationJoinKey{left: lp, right: ki.right})
				stagePositions = append(stagePositions, ki.pos)
				stageReversed = append(stageReversed, ki.reversed)
				refCopy.On.Keys = append(refCopy.On.Keys, sqlast.JoinKeyCond{
					Left:  ki.leftAST,
					Right: ki.rightAST,
				})
			} else if inJoined[ki.rightSrc] && ki.leftSrc == rightSrc {
				lp := ki.right
				lp.column += curOffset[ki.rightSrc]
				stageKeys = append(stageKeys, relationJoinKey{left: lp, right: ki.left})
				stagePositions = append(stagePositions, ki.pos)
				stageReversed = append(stageReversed, !ki.reversed)
				refCopy.On.Keys = append(refCopy.On.Keys, sqlast.JoinKeyCond{
					Left:  ki.rightAST,
					Right: ki.leftAST,
				})
			}
		}
		outCols := leftCols + rightCols
		stage := relationJoinStage{
			ref:           &refCopy,
			index:         rightSrc,
			leftColumns:   leftCols,
			rightOffset:   leftCols,
			outputColumns: outCols,
			keys:          stageKeys,
			keyPositions:  stagePositions,
			keyReversed:   stageReversed,
			algorithm:     joinAlgoIndexNestedLoop,
		}
		if step == prefixLen-2 {
			stage.leftOutOffsets = make([]int, leftCols)
			for c := 0; c < leftCols; c++ {
				src := leftOwnerSrc[c]
				stage.leftOutOffsets[c] = j.sources[src].offset + leftOwnerLocal[c]
			}
			stage.rightOutOffsets = make([]int, rightCols)
			for c := 0; c < rightCols; c++ {
				stage.rightOutOffsets[c] = j.sources[rightSrc].offset + c
			}
		}
		execPlan.stages[step] = stage
		inJoined[rightSrc] = true
		curOffset[rightSrc] = leftCols
		for c := 0; c < rightCols; c++ {
			leftOwnerSrc = append(leftOwnerSrc, rightSrc)
			leftOwnerLocal = append(leftOwnerLocal, c)
		}
		leftCols = outCols
	}
	j.execPlan = execPlan
}

// attachStageExtraWhere prepares safe top-level WHERE conjuncts so streaming
// INLJ can reject non-matching probed rows BEFORE copying large document bodies
// into op.spool.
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
		stage := &j.stages[i]
		opIdx := i + 1
		if reordered && i < len(j.execPlan.stages) {
			stage = &j.execPlan.stages[i]
			opIdx = j.execPlan.rightOperand[i]
		}
		if stage.ref.Join == sqlast.JoinLeft && stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual &&
			len(st.stagePlans[i].leftOnEqs) == 0 {
			st.stagePlans[i].leftOnEqs = appendSourceEqualities(st.stagePlans[i].leftOnEqs[:0], stage.ref.On.Expr, stage.index)
		}
		if stage.ref.Join != sqlast.JoinInner || st.operandFilters[opIdx].nullable {
			continue
		}
		// Attach single-table local conjuncts for opIdx.
		for _, expr := range st.operandFilters[opIdx].exprs {
			if err := j.prepareExpr(expr, stage); err == nil {
				st.stagePlans[i].extraWhere = append(st.stagePlans[i].extraWhere, expr)
			}
		}
		// When authored order is preserved, also attach cross-table WHERE
		// conjuncts whose highest referenced source is exactly opIdx and where
		// no referenced source is nullable.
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
				if anyNullable {
					continue
				}
				if err := j.prepareExpr(c, stage); err == nil {
					st.stagePlans[i].extraWhere = append(st.stagePlans[i].extraWhere, c)
				}
			}
		}
	}
	// Single-source filters on scans and probes share the stage 0 evaluator.
	if len(j.stages) > 0 {
		for opIdx := range st.operandFilters {
			for _, expr := range st.operandFilters[opIdx].exprs {
				_ = j.prepareExpr(expr, &j.stages[0])
			}
		}
	}
	st.extraPrepared = true
}
