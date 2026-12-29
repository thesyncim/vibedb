package query

import (
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (s *Statement) forEachNestedStatement(visit func(*Statement) error) error {
	if s.nested == nil {
		return nil
	}
	if s.nested.window != nil && s.nested.window.input != nil {
		if err := visit(s.nested.window.input); err != nil {
			return err
		}
	}
	if s.nested.set != nil {
		for i := range s.nested.set.leaves {
			if st := s.nested.set.leaves[i].stmt; st != nil {
				if err := visit(st); err != nil {
					return err
				}
			}
		}
	}
	if s.nested.derived != nil && s.nested.derived.stmt != nil {
		if err := visit(s.nested.derived.stmt); err != nil {
			return err
		}
	}
	if s.nested.ctes != nil && s.nested.ownsCTEs {
		for i := range s.nested.ctes.defs {
			if st := s.nested.ctes.defs[i].stmt; st != nil {
				if err := visit(st); err != nil {
					return err
				}
			}
		}
	}
	for i := range s.nested.subqueries {
		if st := s.nested.subqueries[i].stmt; st != nil {
			if err := visit(st); err != nil {
				return err
			}
		}
	}
	if j := s.nested.relationJoin; j != nil {
		for i := range j.operands {
			if st := j.operands[i].stmt; st != nil {
				if err := visit(st); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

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
	if err := s.forEachNestedStatement(func(st *Statement) error {
		return st.ConfigureJoinIndexes(resolve)
	}); err != nil {
		return err
	}
	if s.nested != nil && s.nested.relationJoin != nil {
		s.nested.relationJoin.configureINLJ(s, resolve)
		return nil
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
	if err := s.prepareRelationJoin(s.paramBase, nil); err != nil {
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
				if _, matched := j.stages[i].matchJoinIndex(mi.Indexes, innerEqs); !matched {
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
				if match, matched := stage.matchLeftIndex(leftMeta.Indexes); matched &&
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
		match, matched := stage.matchJoinIndex(innerMeta.Indexes, innerEqs)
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
