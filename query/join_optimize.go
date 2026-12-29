package query

import (
	"math"
	"slices"

	"github.com/thesyncim/vibedb-ext/planner"
	sqlast "github.com/thesyncim/vibedb/sql"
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
		if e.Kind == sqlast.ExprCompare && e.RightPath != nil && !checkPathPair(e.Path, e.RightPath) {
			return false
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
	return walkExpr(tree.Where) && walkExpr(tree.Having)
}

// optimizeLegacyTwoWayJoin checks whether a 2-way physical INNER JOIN should
// swap its driving (probe) and inner (build) sides so the smaller/more
// selective relation is always the hash-join build side.
func (s *Statement) optimizeLegacyTwoWayJoin(
	resolve func(table string) (planner.JoinTableStats, bool, bool),
) error {
	if s.tree == nil || len(s.tree.From) != 2 || s.relationJoin() != nil ||
		s.hasDecorrelatedExists() || s.window() != nil || s.setSQL() != nil ||
		s.distinctOn != nil || s.extAgg != nil {
		return nil
	}
	leftRef := &s.tree.From[0]
	rightRef := &s.tree.From[1]
	if leftRef.Kind != sqlast.RelationTable || rightRef.Kind != sqlast.RelationTable ||
		rightRef.Join != sqlast.JoinInner || rightRef.On == nil ||
		rightRef.On.Residual || rightRef.On.Using || len(rightRef.On.Keys) != 1 ||
		leftRef.Alias == "" || leftRef.Alias == rightRef.Alias {
		return nil
	}
	key := &rightRef.On.Keys[0]
	if key.Left == nil || key.Right == nil || key.Left.Source != 0 || key.Right.Source != 1 {
		return nil
	}
	if isJoinKeyPath(key.Left) || isJoinKeyPath(key.Right) || selectExprHasMatch(s.tree.Where) {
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
	s.prepareMode = true
	err := s.lower(s.args)
	s.prepareMode = false
	if err != nil {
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
	s.prepareMode = true
	_ = s.lower(s.args)
	s.prepareMode = false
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
		for i := range scalar.deps {
			if scalar.deps[i].path != nil {
				scalar.deps[i].spec = s.spec(scalar.deps[i].path)
			}
		}
		for i := range scalar.semanticDeps {
			if scalar.semanticDeps[i].path != nil {
				scalar.semanticDeps[i].spec = s.spec(scalar.semanticDeps[i].path)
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
	if s.tree == nil || len(s.tree.From) != 2 || s.relationJoin() != nil ||
		s.hasDecorrelatedExists() || s.window() != nil || s.setSQL() != nil ||
		s.distinctOn != nil || s.extAgg != nil || selectExprHasMatch(s.tree.Where) ||
		!s.provenJoinDomains {
		return nil
	}
	leftRef, rightRef := &s.tree.From[0], &s.tree.From[1]
	if leftRef.Kind != sqlast.RelationTable || rightRef.Kind != sqlast.RelationTable ||
		(rightRef.Join != sqlast.JoinInner && rightRef.Join != sqlast.JoinLeft) ||
		rightRef.On == nil || rightRef.On.Residual || rightRef.On.Using || len(rightRef.On.Keys) != 1 {
		return nil
	}
	key := &rightRef.On.Keys[0]
	if key.Left == nil || key.Right == nil || key.Left.Source != 0 || key.Right.Source != 1 ||
		isJoinKeyPath(key.Left) || isJoinKeyPath(key.Right) {
		return nil
	}
	if rightRef.Join != sqlast.JoinLeft && !selectUsesSourceOutsideOn(s.tree, 1) {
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
	hasLimit := s.tree.Limit != nil && len(s.tree.OrderBy) == 0 && len(s.tree.GroupBy) == 0 && !s.tree.Distinct && !selectHasAggregate(s.tree)

	type dirEval struct {
		valid   bool
		flipped bool
		cost    float64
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
		return dirEval{valid: true, flipped: flipped, cost: outerCost + outerEst*probeFactor}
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
	s.prepareMode = true
	lowerErr := s.lower(s.args)
	s.prepareMode = false
	if lowerErr != nil {
		rollbackTwoWayJoin(s, prevSwap, true)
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

	// Preserve operand 0 as driving side when it has a PK/Unique WHERE filter
	// and every stage in the leading INNER JOIN prefix can use INLJ in order.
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
	outerEst := float64(100)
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
				if pks, ok := appendOperandProjectedKeys(st.stagePlans[i].projKeys[:0], owner, j, i, opIdx); ok && len(pks) <= MaxProjectedJoinFields {
					st.stagePlans[i].projKeys = pks
				}
			}
		} else if match.index.Primary && match.fullMatch && j.provenDomains && outerEst <= float64(innerMeta.RowCount) {
			if pks, ok := appendOperandProjectedKeys(st.stagePlans[i].projKeys[:0], owner, j, i, opIdx); ok && len(pks) > 0 && len(pks) <= 4 {
				st.stagePlans[i].projKeys = pks
			}
		}
		if !match.index.Primary && !match.index.Unique {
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

func (j *statementRelationJoin) leadingInnerPrefix(allowCross bool) (prefixLen int, hasCross bool) {
	prefixLen = 1
prefixLoop:
	for i := 1; i < len(j.operands); i++ {
		ref := j.operands[i].ref
		if ref == nil || ref.Lateral != nil || j.operands[i].lateral != nil || j.operands[i].fn != nil {
			break
		}
		switch ref.Join {
		case sqlast.JoinInner:
			if ref.On == nil || ref.On.Using || ref.On.Residual || len(ref.On.Keys) == 0 {
				break prefixLoop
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
		case sqlast.JoinCross:
			if !allowCross {
				break prefixLoop
			}
			hasCross = true
			prefixLen = i + 1
		default:
			break prefixLoop
		}
	}
	return prefixLen, hasCross
}

func (j *statementRelationJoin) collectInnerPrefixKeys(prefixLen int, wantEdges bool) ([]prefixJoinKeyInfo, []planner.JoinEdgeInput, bool) {
	var allKeys []prefixJoinKeyInfo
	var edges []planner.JoinEdgeInput
	for stageIdx := 0; stageIdx < prefixLen-1; stageIdx++ {
		origStage := &j.stages[stageIdx]
		if origStage.ref.Join == sqlast.JoinCross {
			continue
		}
		cond := origStage.ref.On
		for k := range origStage.keys {
			key := origStage.keys[k]
			lSrc, rSrc := key.left.source, key.right.source
			if lSrc < 0 || lSrc >= prefixLen || rSrc < 0 || rSrc >= prefixLen || lSrc == rSrc {
				return nil, nil, false
			}
			lLocal, rLocal := key.left, key.right
			lLocal.column -= j.sources[lSrc].offset
			if lLocal.column < 0 || rLocal.column < 0 {
				return nil, nil, false
			}
			allKeys = append(allKeys, prefixJoinKeyInfo{
				leftSrc: lSrc, rightSrc: rSrc, left: lLocal, right: rLocal,
				leftAST: cond.Keys[k].Left, rightAST: cond.Keys[k].Right,
				pos: origStage.keyPositions[k], reversed: origStage.keyReversed[k],
			})
			if wantEdges {
				edges = append(edges, planner.JoinEdgeInput{
					Left: lSrc, Right: rSrc,
					LeftCol:  pathTopLevelColumn(cond.Keys[k].Left),
					RightCol: pathTopLevelColumn(cond.Keys[k].Right),
				})
			}
		}
	}
	return allKeys, edges, true
}

func (j *statementRelationJoin) tryReorderPrefixForINLJ(
	owner *Statement,
	resolve func(table string) (JoinTableIndexMeta, bool),
) {
	if j == nil || owner == nil || owner.tree == nil || !j.provenDomains || len(j.operands) < 2 || j.inlj == nil {
		return
	}
	st := j.inlj
	prefixLen, _ := j.leadingInnerPrefix(false)
	if prefixLen < 2 {
		return
	}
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
	allKeys, _, ok := j.collectInnerPrefixKeys(prefixLen, false)
	if !ok || len(allKeys) == 0 {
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
	synthStageFor := func(joined []bool, cand int) relationJoinStage {
		var synth relationJoinStage
		for _, ki := range allKeys {
			if joined[ki.leftSrc] && ki.rightSrc == cand {
				synth.keys = append(synth.keys, relationJoinKey{left: ki.left, right: ki.right})
			} else if joined[ki.rightSrc] && ki.leftSrc == cand {
				synth.keys = append(synth.keys, relationJoinKey{left: ki.right, right: ki.left})
			}
		}
		return synth
	}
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
			synth := synthStageFor(inJoined, next)
			if len(synth.keys) == 0 {
				return math.Inf(1), false
			}
			match, matched := synth.matchJoinIndex(metas[next].Indexes, st.operandFilters[next].eqs)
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

	curOrder := make([]int, prefixLen)
	for i := range curOrder {
		curOrder[i] = i
	}
	if j.execPlan != nil && len(j.execPlan.stages) == prefixLen-1 && j.execPlan.prefixLen == prefixLen {
		curOrder[0] = j.execPlan.firstOperand
		copy(curOrder[1:], j.execPlan.rightOperand)
	}
	bestCost, _ := evalOrder(curOrder)
	var bestOrder []int
	candOrder := make([]int, prefixLen)
	used := make([]bool, prefixLen)
	for d := 0; d < prefixLen; d++ {
		if !hasLocalIndexMatch(metas[d].Indexes, st.operandFilters[d].eqs) {
			continue
		}
		clear(used)
		candOrder[0], used[d] = d, true
		okOrder := true
		for step := 1; step < prefixLen; step++ {
			pick, pickScore := -1, math.Inf(1)
			for cand := 0; cand < prefixLen; cand++ {
				if used[cand] {
					continue
				}
				synth := synthStageFor(used, cand)
				if len(synth.keys) == 0 {
					continue
				}
				if match, matched := synth.matchJoinIndex(metas[cand].Indexes, st.operandFilters[cand].eqs); matched {
					if sc := probeUnitCost(match); sc < pickScore {
						pick, pickScore = cand, sc
					}
				}
			}
			if pick < 0 {
				okOrder = false
				break
			}
			candOrder[step], used[pick] = pick, true
		}
		if !okOrder {
			continue
		}
		if cost, allINLJ := evalOrder(candOrder); allINLJ && cost < bestCost*0.85 {
			bestCost = cost
			bestOrder = append(bestOrder[:0], candOrder...)
		}
	}
	if len(bestOrder) != prefixLen {
		return
	}
	isAuthored := true
	for i := range bestOrder {
		if bestOrder[i] != i {
			isAuthored = false
			break
		}
	}
	if isAuthored {
		j.execPlan = nil
		return
	}
	j.execPlan = j.buildPrefixExecPlan(prefixLen, bestOrder, nil, allKeys, true, true)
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

func (j *statementRelationJoin) optimizeInnerJoinPrefix(
	tree *sqlast.SelectStmt,
	corr *statementCorrelationPlan,
	resolve func(table string) (planner.JoinTableStats, bool, bool),
) {
	if j == nil || tree == nil || len(j.operands) < 2 {
		return
	}
	prefixLen, hasCross := j.leadingInnerPrefix(true)
	if prefixLen < 2 {
		return
	}

	filters := extractLocalWhereFilters(tree.Where, prefixLen)
	rels := make([]planner.JoinRelationInput, prefixLen)
	anyStats := false
	for i := 0; i < prefixLen; i++ {
		ref := j.operands[i].ref
		rels[i].Name = ref.Name
		rels[i].Filters = filters[i]
		if j.operands[i].physical && ref.Name != "" {
			if st, preFiltered, ok := resolve(ref.Name); ok {
				rels[i].Stats, rels[i].HasStats = st, true
				if preFiltered {
					rels[i].Filters = nil
				}
				anyStats = true
			}
		}
	}

	allKeys, edges, ok := j.collectInnerPrefixKeys(prefixLen, true)
	if !ok {
		return
	}

	addedWhereKeys := false
	if tree.Where != nil {
		var whereConjuncts []*sqlast.Expr
		collectWhereConjuncts(tree.Where, &whereConjuncts)
		for _, c := range whereConjuncts {
			if !isSimpleCrossPathEq(c) {
				continue
			}
			if corr != nil {
				if _, isCorr := corr.reference(c); isCorr {
					continue
				}
			}
			if tree.Correlation != nil &&
				(correlationReference(tree.Correlation, c.Path) || correlationReference(tree.Correlation, c.RightPath)) {
				continue
			}
			lSrc, rSrc := c.Path.Source, c.RightPath.Source
			if lSrc < 0 || lSrc >= prefixLen || rSrc < 0 || rSrc >= prefixLen || lSrc == rSrc {
				continue
			}
			lPrepared, err := j.preparePath(c.Path)
			if err != nil {
				continue
			}
			rPrepared, err := j.preparePath(c.RightPath)
			if err != nil {
				continue
			}
			lLocal, rLocal := lPrepared, rPrepared
			lLocal.column -= j.sources[lSrc].offset
			rLocal.column -= j.sources[rSrc].offset
			if lLocal.column < 0 || rLocal.column < 0 {
				continue
			}
			duplicate := false
			for _, existing := range allKeys {
				if (existing.leftSrc == lSrc && existing.rightSrc == rSrc &&
					relationJoinPathsEqual(existing.left, lLocal) && relationJoinPathsEqual(existing.right, rLocal)) ||
					(existing.leftSrc == rSrc && existing.rightSrc == lSrc &&
						relationJoinPathsEqual(existing.left, rLocal) && relationJoinPathsEqual(existing.right, lLocal)) {
					duplicate = true
					break
				}
			}
			if duplicate {
				continue
			}
			allKeys = append(allKeys, prefixJoinKeyInfo{
				leftSrc: lSrc, rightSrc: rSrc, left: lLocal, right: rLocal,
				leftAST: c.Path, rightAST: c.RightPath, pos: c.Value.Pos,
			})
			edges = append(edges, planner.JoinEdgeInput{
				Left: lSrc, Right: rSrc,
				LeftCol:  pathTopLevelColumn(c.Path),
				RightCol: pathTopLevelColumn(c.RightPath),
			})
			addedWhereKeys = true
		}
	}

	if len(edges) == 0 || (!anyStats && !(hasCross && addedWhereKeys)) {
		return
	}
	plan := planner.PlanInnerJoinOrder(planner.JoinOrderInput{Relations: rels, Edges: edges})
	if len(plan.Order) != prefixLen {
		return
	}
	if !plan.Reordered && !addedWhereKeys {
		if j.execPlan != nil && len(j.execPlan.stages) == 0 && j.execPlan.prefixLen == prefixLen &&
			j.execPlan.firstOperand == 0 && slices.Equal(j.execPlan.buildRight, plan.BuildRight) {
			if j.execPlan.predicateTransfer == nil {
				j.execPlan.predicateTransfer = buildPredicateTransferPlan(prefixLen, allKeys)
			}
			return
		}
		j.execPlan = &relationJoinExecPlan{
			prefixLen:         prefixLen,
			firstOperand:      0,
			buildRight:        append([]bool(nil), plan.BuildRight...),
			predicateTransfer: buildPredicateTransferPlan(prefixLen, allKeys),
		}
		return
	}
	if j.execPlan != nil && len(j.execPlan.stages) == prefixLen-1 && j.execPlan.prefixLen == prefixLen &&
		j.execPlan.firstOperand == plan.Order[0] && slices.Equal(j.execPlan.rightOperand, plan.Order[1:]) &&
		slices.Equal(j.execPlan.buildRight, plan.BuildRight) {
		if j.execPlan.predicateTransfer == nil {
			j.execPlan.predicateTransfer = buildPredicateTransferPlan(prefixLen, allKeys)
		}
		return
	}
	j.execPlan = j.buildPrefixExecPlan(prefixLen, plan.Order, plan.BuildRight, allKeys, plan.Reordered, false)
	j.execPlan.predicateTransfer = buildPredicateTransferPlan(prefixLen, allKeys)
}

type prefixJoinKeyInfo struct {
	leftSrc  int
	rightSrc int
	left     relationJoinPath
	right    relationJoinPath
	leftAST  *sqlast.PathExpr
	rightAST *sqlast.PathExpr
	pos      int
	reversed bool
}

func (j *statementRelationJoin) buildPrefixExecPlan(
	prefixLen int,
	order []int,
	buildRight []bool,
	allKeys []prefixJoinKeyInfo,
	scatter bool,
	inlj bool,
) *relationJoinExecPlan {
	execPlan := &relationJoinExecPlan{
		prefixLen:    prefixLen,
		firstOperand: order[0],
		stages:       make([]relationJoinStage, prefixLen-1),
		rightOperand: make([]int, prefixLen-1),
		buildRight:   make([]bool, prefixLen-1),
	}
	if len(buildRight) == prefixLen-1 {
		copy(execPlan.buildRight, buildRight)
	}
	inJoined := make([]bool, prefixLen)
	curOffset := make([]int, prefixLen)
	inJoined[order[0]] = true
	leftCols := j.operands[order[0]].columns

	totalOutCols := j.stages[prefixLen-2].outputColumns
	leftOwnerSrc := make([]int, 0, totalOutCols)
	leftOwnerLocal := make([]int, 0, totalOutCols)
	for c := 0; c < leftCols; c++ {
		leftOwnerSrc = append(leftOwnerSrc, order[0])
		leftOwnerLocal = append(leftOwnerLocal, c)
	}
	for step := 0; step < prefixLen-1; step++ {
		rightSrc := order[step+1]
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
				refCopy.On.Keys = append(refCopy.On.Keys, sqlast.JoinKeyCond{Left: ki.leftAST, Right: ki.rightAST})
			} else if inJoined[ki.rightSrc] && ki.leftSrc == rightSrc {
				lp := ki.right
				lp.column += curOffset[ki.rightSrc]
				stageKeys = append(stageKeys, relationJoinKey{left: lp, right: ki.left})
				stagePositions = append(stagePositions, ki.pos)
				stageReversed = append(stageReversed, !ki.reversed)
				refCopy.On.Keys = append(refCopy.On.Keys, sqlast.JoinKeyCond{Left: ki.rightAST, Right: ki.leftAST})
			}
		}
		algo := joinAlgoIndexNestedLoop
		if !inlj {
			if len(stageKeys) != 0 {
				algo = "composite-hash"
			} else {
				algo = "nested-loop-cross"
				refCopy.Join = sqlast.JoinCross
				refCopy.On = nil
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
			algorithm:     algo,
		}
		if scatter && step == prefixLen-2 {
			stage.leftOutOffsets = make([]int, leftCols)
			for c := 0; c < leftCols; c++ {
				stage.leftOutOffsets[c] = j.sources[leftOwnerSrc[c]].offset + leftOwnerLocal[c]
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
	return execPlan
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

func exprToJoinFilterHint(e *sqlast.Expr) (planner.JoinFilterHint, bool) {
	if e == nil {
		return planner.JoinFilterHint{}, false
	}
	col := pathTopLevelColumn(e.Path)
	switch e.Kind {
	case sqlast.ExprCompare:
		if e.RightPath != nil || e.Subquery != nil || col == "" {
			return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterOther}, true
		}
		litJSON := operandToJSONBound(e.Value)
		op := e.Op
		if e.Negated {
			switch op {
			case sqlast.OpEq:
				op = sqlast.OpNe
			case sqlast.OpNe:
				op = sqlast.OpEq
			case sqlast.OpLt:
				op = sqlast.OpGe
			case sqlast.OpLe:
				op = sqlast.OpGt
			case sqlast.OpGt:
				op = sqlast.OpLe
			case sqlast.OpGe:
				op = sqlast.OpLt
			}
		}
		switch op {
		case sqlast.OpEq:
			return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterEq, LowerJSON: litJSON, UpperJSON: litJSON}, true
		case sqlast.OpNe:
			return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterNeq}, true
		case sqlast.OpLt:
			return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterLt, UpperJSON: litJSON}, true
		case sqlast.OpLe:
			return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterLte, UpperJSON: litJSON}, true
		case sqlast.OpGt:
			return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterGt, LowerJSON: litJSON}, true
		case sqlast.OpGe:
			return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterGte, LowerJSON: litJSON}, true
		}
	case sqlast.ExprIn:
		if e.Subquery != nil || col == "" {
			return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterOther}, true
		}
		if e.Negated {
			return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterNeq}, true
		}
		return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterIn, InCount: len(e.List)}, true
	case sqlast.ExprBetween:
		if col == "" || len(e.List) != 2 || e.Negated {
			return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterOther}, true
		}
		return planner.JoinFilterHint{
			Column:    col,
			Op:        planner.JoinFilterBetween,
			LowerJSON: operandToJSONBound(e.List[0]),
			UpperJSON: operandToJSONBound(e.List[1]),
		}, true
	case sqlast.ExprIsNull:
		if col == "" {
			return planner.JoinFilterHint{}, false
		}
		if e.Negated {
			return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterIsNotNull}, true
		}
		return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterIsNull}, true
	default:
		return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterOther}, true
	}
	return planner.JoinFilterHint{}, false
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
