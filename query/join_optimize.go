package query

import (
	"github.com/thesyncim/vibedb-ext/planner"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// OptimizeJoins applies cost-based join ordering and build-side selection to s
// and all nested statements (derived tables, CTEs, subqueries, set branches,
// window inputs) using table/column statistics from resolve.
//
// When resolve is nil or returns no stats for a table, the planner falls back
// gracefully and preserves the authored join order.
func (s *Statement) OptimizeJoins(
	resolve func(table string) (planner.JoinTableStats, bool),
) error {
	if s == nil || resolve == nil {
		return nil
	}
	return s.OptimizeJoinsWithFilterStatus(func(table string) (planner.JoinTableStats, bool, bool) {
		st, ok := resolve(table)
		return st, false, ok
	})
}

// OptimizeJoinsWithFilterStatus works like OptimizeJoins, except resolve also
// reports preFiltered=true when a physical table's local WHERE predicates have
// already been applied (for example by shard-side filter pushdown in a
// distributed coordinator), so local WHERE selectivity is not applied a second
// time to post-filter row counts.
func (s *Statement) OptimizeJoinsWithFilterStatus(
	resolve func(table string) (stats planner.JoinTableStats, preFiltered bool, ok bool),
) error {
	if s == nil || resolve == nil {
		return nil
	}
	if err := s.forEachNestedStatement(func(st *Statement) error {
		return st.OptimizeJoinsWithFilterStatus(resolve)
	}); err != nil {
		return err
	}
	if s.nested != nil && s.nested.relationJoin != nil {
		s.nested.relationJoin.optimizeInnerJoinPrefix(s.tree, s.correlation, resolve)
		return nil
	}
	return s.optimizeLegacyTwoWayJoin(resolve)
}

func visitNested(st *Statement, visit func(*Statement) error) error {
	if st == nil {
		return nil
	}
	return visit(st)
}

func (s *Statement) forEachNestedStatement(visit func(*Statement) error) error {
	if s.nested == nil {
		return nil
	}
	if s.nested.window != nil {
		if err := visitNested(s.nested.window.input, visit); err != nil {
			return err
		}
	}
	if s.nested.set != nil {
		for i := range s.nested.set.leaves {
			if err := visitNested(s.nested.set.leaves[i].stmt, visit); err != nil {
				return err
			}
		}
	}
	if s.nested.derived != nil {
		if err := visitNested(s.nested.derived.stmt, visit); err != nil {
			return err
		}
	}
	if s.nested.ctes != nil && s.nested.ownsCTEs {
		for i := range s.nested.ctes.defs {
			if err := visitNested(s.nested.ctes.defs[i].stmt, visit); err != nil {
				return err
			}
		}
	}
	for i := range s.nested.subqueries {
		if err := visitNested(s.nested.subqueries[i].stmt, visit); err != nil {
			return err
		}
	}
	if j := s.nested.relationJoin; j != nil {
		for i := range j.operands {
			if err := visitNested(j.operands[i].stmt, visit); err != nil {
				return err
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
	_ = s.forEachNestedStatement(func(st *Statement) error {
		st.proveJoinDomains(resolve)
		return nil
	})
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
		if left == nil || right == nil || left.MergedUsing != 0 || right.MergedUsing != 0 ||
			left.Source < 0 || left.Source >= len(tree.From) ||
			right.Source < 0 || right.Source >= len(tree.From) {
			return false
		}
		lRef, rRef := &tree.From[left.Source], &tree.From[right.Source]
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
		if e.Kind == sqlast.ExprCompare && e.RightPath != nil && !checkPathPair(e.Path, e.RightPath) {
			return false
		}
		for _, sc := range [2]*sqlast.ScalarExpr{e.ScalarLeft, e.ScalarRight} {
			if cmp := sqlast.NullSafePathComparison(sc); cmp != nil && !walkExpr(cmp) {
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
	return walkExpr(tree.Where) && walkExpr(tree.Having)
}

func (s *Statement) twoWayJoinCandidate(allowLeft bool) (leftRef, rightRef *sqlast.TableRef, key *sqlast.JoinKeyCond, ok bool) {
	if s.tree == nil || len(s.tree.From) != 2 || s.relationJoin() != nil ||
		s.hasDecorrelatedExists() || s.window() != nil || s.setSQL() != nil ||
		s.distinctOn != nil || s.extAgg != nil || selectExprHasMatch(s.tree.Where) {
		return nil, nil, nil, false
	}
	leftRef, rightRef = &s.tree.From[0], &s.tree.From[1]
	joinOK := rightRef.Join == sqlast.JoinInner || (allowLeft && rightRef.Join == sqlast.JoinLeft)
	if leftRef.Kind != sqlast.RelationTable || rightRef.Kind != sqlast.RelationTable ||
		!joinOK || rightRef.On == nil || rightRef.On.Residual || rightRef.On.Using || len(rightRef.On.Keys) != 1 {
		return nil, nil, nil, false
	}
	key = &rightRef.On.Keys[0]
	if key.Left == nil || key.Right == nil || key.Left.Source != 0 || key.Right.Source != 1 ||
		isJoinKeyPath(key.Left) || isJoinKeyPath(key.Right) {
		return nil, nil, nil, false
	}
	return leftRef, rightRef, key, true
}

func selectHasEarlyLimit(tree *sqlast.SelectStmt) bool {
	return tree.Limit != nil && len(tree.OrderBy) == 0 && len(tree.GroupBy) == 0 &&
		!tree.Distinct && !selectHasAggregate(tree)
}

func (s *Statement) relowerPrepared() error {
	s.prepareMode = true
	err := s.lower(s.args)
	s.prepareMode = false
	return err
}

// optimizeLegacyTwoWayJoin checks whether a 2-way physical INNER JOIN should
// swap its driving (probe) and inner (build) sides so the smaller/more
// selective relation is always the hash-join build side.
func (s *Statement) optimizeLegacyTwoWayJoin(
	resolve func(table string) (planner.JoinTableStats, bool, bool),
) error {
	leftRef, rightRef, key, ok := s.twoWayJoinCandidate(false)
	if !ok || leftRef.Alias == "" || leftRef.Alias == rightRef.Alias {
		return nil
	}
	leftStats, leftPreFiltered, hasLeft := resolve(leftRef.Name)
	rightStats, rightPreFiltered, hasRight := resolve(rightRef.Name)
	if !hasLeft && !hasRight {
		return nil
	}

	filters := extractLocalWhereFilters(s.tree.Where, 2)
	leftFilters, rightFilters := filters[0], filters[1]
	if leftPreFiltered {
		leftFilters = nil
	}
	if rightPreFiltered {
		rightFilters = nil
	}
	plan := planner.PlanInnerJoinOrder(planner.JoinOrderInput{
		Relations: []planner.JoinRelationInput{
			{Name: leftRef.Name, Stats: leftStats, HasStats: hasLeft, Filters: leftFilters},
			{Name: rightRef.Name, Stats: rightStats, HasStats: hasRight, Filters: rightFilters},
		},
		Edges: []planner.JoinEdgeInput{{
			Left: 0, Right: 1,
			LeftCol:  pathTopLevelColumn(key.Left),
			RightCol: pathTopLevelColumn(key.Right),
		}},
	})
	wantSwap := len(plan.BuildRight) > 0 && !plan.BuildRight[0]
	if wantSwap == s.swapLegacyJoin {
		return nil
	}

	prevSwap := s.swapLegacyJoin
	s.swapLegacyJoin = wantSwap
	s.refreshLegacyJoinSpecs()
	if err := s.relowerPrepared(); err != nil {
		rollbackTwoWayJoin(s, prevSwap, false)
		return err
	}
	return nil
}

func rollbackTwoWayJoin(s *Statement, prevSwap bool, releaseJoin bool) {
	if releaseJoin && s.nested != nil && s.nested.relationJoin != nil {
		s.nested.relationJoin.release()
		s.nested.relationJoin = nil
	}
	s.swapLegacyJoin = prevSwap
	s.refreshLegacyJoinSpecs()
	if releaseJoin {
		_ = s.describe()
	}
	_ = s.relowerPrepared()
}

func (s *Statement) refreshLegacyJoinSpecs() {
	// Never truncate s.specBuf: s.names holds byteview.String views into
	// s.specBuf's backing array, so specBuf must remain strictly append-only.
	s.specs = s.specs[:0]
	s.cached = false
	s.lowerErr = nil
	if s.nested != nil {
		s.nested.driving = s.resolveDrivingTable()
	}
	if scalar := s.scalarStatement(); scalar != nil {
		for _, deps := range [2][]statementScalarDependencySpec{scalar.deps, scalar.semanticDeps} {
			for i := range deps {
				if deps[i].path != nil {
					deps[i].spec = s.spec(deps[i].path)
				}
			}
		}
	}
}

// tryPromoteTwoWayINLJ promotes a 2-way physical projected INNER or LEFT JOIN
// onto the generalized relationJoin pipeline when a Primary Key or Exact
// Secondary Index enables streaming Index Nested-Loop Join without 64 MiB heap
// materialization.
func (s *Statement) tryPromoteTwoWayINLJ(
	resolve func(table string) (JoinTableIndexMeta, bool),
) error {
	if !s.provenJoinDomains {
		return nil
	}
	leftRef, rightRef, key, ok := s.twoWayJoinCandidate(true)
	if !ok || (rightRef.Join != sqlast.JoinLeft && !selectUsesSourceOutsideOn(s.tree, 1)) {
		return nil
	}

	leftMeta, hasLeft := resolve(leftRef.Name)
	rightMeta, hasRight := resolve(rightRef.Name)
	if !hasLeft && !hasRight {
		return nil
	}

	var localEqs [2][]inljLocalEq
	extractSelectLocalEqualities(s.tree.Where, 2, []bool{false, rightRef.Join == sqlast.JoinLeft}, localEqs[:])

	var lKeyBuf, rKeyBuf [128]byte
	leftKeyPtr := byteview.String(key.Left.AppendPointer(lKeyBuf[:0]))
	rightKeyPtr := byteview.String(key.Right.AppendPointer(rKeyBuf[:0]))
	hasLimit := selectHasEarlyLimit(s.tree)

	type dirEval struct {
		cost    float64
		valid   bool
		flipped bool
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
		return dirEval{cost: outerCost + outerEst*probeFactor, valid: true, flipped: flipped}
	}

	chosen := evalDir(false, leftMeta, rightMeta, localEqs[0], localEqs[1], rightKeyPtr)
	if rightRef.Join == sqlast.JoinInner {
		if d1 := evalDir(true, rightMeta, leftMeta, localEqs[1], localEqs[0], leftKeyPtr); d1.valid && (!chosen.valid || d1.cost < chosen.cost) {
			chosen = d1
		}
	}
	if !chosen.valid {
		return nil
	}

	prevSwap := s.swapLegacyJoin
	s.swapLegacyJoin = false
	if err := s.prepareRelationJoin(s.paramBase, nil); err != nil {
		s.swapLegacyJoin = prevSwap
		return nil
	}
	j := s.relationJoin()
	j.provenDomains = s.provenJoinDomains

	if chosen.flipped {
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
		lPath, rPath := origKey.right, origKey.left
		lPath.column, rPath.column = 0, 0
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
		rollbackTwoWayJoin(s, prevSwap, true)
		return err
	}
	if err := s.relowerPrepared(); err != nil {
		rollbackTwoWayJoin(s, prevSwap, true)
		return err
	}
	j.configureINLJ(s, resolve)
	return nil
}

func fillProjectedKeys(dst []string, owner *Statement, j *statementRelationJoin, stageIdx, opIdx, limit int) []string {
	if pks, ok := appendOperandProjectedKeys(dst[:0], owner, j, stageIdx, opIdx); ok && len(pks) <= limit {
		return pks
	}
	return dst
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

	// Preserve operand 0 as driving side when it has a PK/Unique WHERE filter
	// and every stage in the leading INNER JOIN prefix can use INLJ in order.
	if j.canResetAuthoredINLJOrder(st, resolve) {
		j.execPlan = nil
	}

	j.tryReorderPrefixForINLJ(owner, resolve)

	firstIdx := 0
	if j.execPlan != nil && len(j.execPlan.stages) > 0 {
		firstIdx = j.execPlan.firstOperand
	}
	outerEst := float64(100)
	if j.provenDomains {
		if m, ok := resolve(j.operands[firstIdx].ref.Name); ok {
			outerEst = estimateOperandRowsWithIndexes(m, st.operandFilters[firstIdx].eqs)
			if hasLocalIndexMatch(m.Indexes, st.operandFilters[firstIdx].eqs) {
				st.operandFilters[firstIdx].projKeys = fillProjectedKeys(
					st.operandFilters[firstIdx].projKeys, owner, j, -1, firstIdx, MaxProjectedJoinFields,
				)
			}
		}
	}
	hasLimit := selectHasEarlyLimit(owner.tree)

	reordered := j.execPlan != nil && len(j.execPlan.stages) > 0
	for i := range j.stages {
		st.stagePlans[i] = inljStagePlan{}
		stage, opIdx := j.stageAndOperand(i)
		op := &j.operands[opIdx]
		if op.lateral != nil || op.fn != nil {
			continue
		}

		if i == 0 && !reordered && stage.ref.Join == sqlast.JoinRight && j.operands[0].physical && op.physical {
			if leftMeta, ok := resolve(j.operands[0].ref.Name); ok && len(leftMeta.Indexes) > 0 {
				rightEst := float64(100)
				if rightMeta, okR := resolve(op.ref.Name); okR {
					rightEst = estimateOperandRowsWithIndexes(rightMeta, st.operandFilters[1].eqs)
				}
				if match, matched := stage.matchLeftIndex(leftMeta.Indexes); matched &&
					shouldPlanINLJ(rightEst, leftMeta.RowCount, leftMeta.EstimatedBytes, match, hasLimit) {
					st.stagePlans[i] = inljStagePlan{planned: true, rightFlipped: true, match: match}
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
				st.stagePlans[i].projKeys = fillProjectedKeys(
					st.stagePlans[i].projKeys, owner, j, i, opIdx, MaxProjectedJoinFields,
				)
			}
		} else if match.index.Primary && match.fullMatch && j.provenDomains && outerEst <= float64(innerMeta.RowCount) {
			st.stagePlans[i].projKeys = fillProjectedKeys(
				st.stagePlans[i].projKeys, owner, j, i, opIdx, 4,
			)
		}
		if !match.index.Primary && !match.index.Unique {
			outerEst = max(1, outerEst*2)
		}
	}

	j.attachStageExtraWhere(owner)
}
