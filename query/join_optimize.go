package query

import (
	"slices"

	"github.com/thesyncim/vibedb/planner"
	sqlast "github.com/thesyncim/vibedb/sql"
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
	if s.nested != nil {
		if s.nested.window != nil && s.nested.window.input != nil {
			if err := s.nested.window.input.OptimizeJoinsWithFilterStatus(resolve); err != nil {
				return err
			}
		}
		if s.nested.set != nil {
			for i := range s.nested.set.leaves {
				if s.nested.set.leaves[i].stmt != nil {
					if err := s.nested.set.leaves[i].stmt.OptimizeJoinsWithFilterStatus(resolve); err != nil {
						return err
					}
				}
			}
		}
		if s.nested.derived != nil && s.nested.derived.stmt != nil {
			if err := s.nested.derived.stmt.OptimizeJoinsWithFilterStatus(resolve); err != nil {
				return err
			}
		}
		if s.nested.ctes != nil && s.nested.ownsCTEs {
			for i := range s.nested.ctes.defs {
				if s.nested.ctes.defs[i].stmt != nil {
					if err := s.nested.ctes.defs[i].stmt.OptimizeJoinsWithFilterStatus(resolve); err != nil {
						return err
					}
				}
			}
		}
		for i := range s.nested.subqueries {
			if s.nested.subqueries[i].stmt != nil {
				if err := s.nested.subqueries[i].stmt.OptimizeJoinsWithFilterStatus(resolve); err != nil {
					return err
				}
			}
		}
		if j := s.nested.relationJoin; j != nil {
			for i := range j.operands {
				if j.operands[i].stmt != nil {
					if err := j.operands[i].stmt.OptimizeJoinsWithFilterStatus(resolve); err != nil {
						return err
					}
				}
			}
			j.optimizeInnerJoinPrefix(s.tree, s.correlation, resolve)
			return nil
		}
	}
	return s.optimizeLegacyTwoWayJoin(resolve)
}

// optimizeLegacyTwoWayJoin checks whether a 2-way physical INNER JOIN should
// swap its driving (probe) and inner (build) sides so the smaller/more
// selective relation is always the hash-join build side.
func (s *Statement) optimizeLegacyTwoWayJoin(
	resolve func(table string) (planner.JoinTableStats, bool, bool),
) error {
	if s.tree == nil || len(s.tree.From) != 2 || s.relationJoin() != nil || s.hasDecorrelatedExists() {
		return nil
	}
	leftRef := &s.tree.From[0]
	rightRef := &s.tree.From[1]
	if leftRef.Kind != sqlast.RelationCollection || rightRef.Kind != sqlast.RelationCollection ||
		rightRef.Join != sqlast.JoinInner || rightRef.On == nil ||
		rightRef.On.Residual || rightRef.On.Using || len(rightRef.On.Keys) != 1 {
		return nil
	}
	if leftRef.Alias == "" || leftRef.Alias == rightRef.Alias {
		return nil
	}
	key := &rightRef.On.Keys[0]
	if key.Left == nil || key.Right == nil || key.Left.Source != 0 || key.Right.Source != 1 {
		return nil
	}
	// Do not swap when joining on the programmatic JoinKey pseudo-column
	// or when a ==> full-text predicate pins the driving side for SCORE().
	if isJoinKeyPath(key.Left) || isJoinKeyPath(key.Right) || selectExprHasMatch(s.tree.Where) {
		return nil
	}

	leftStats, leftPreFiltered, hasLeft := resolve(leftRef.Name)
	rightStats, rightPreFiltered, hasRight := resolve(rightRef.Name)
	if !hasLeft && !hasRight {
		return nil
	}

	filters := extractLocalWhereFilters(s.tree.Where, 2)
	leftFilters := filters[0]
	if leftPreFiltered {
		leftFilters = nil
	}
	rightFilters := filters[1]
	if rightPreFiltered {
		rightFilters = nil
	}
	input := planner.JoinOrderInput{
		Relations: []planner.JoinRelationInput{
			{Name: leftRef.Name, Stats: leftStats, HasStats: hasLeft, Filters: leftFilters},
			{Name: rightRef.Name, Stats: rightStats, HasStats: hasRight, Filters: rightFilters},
		},
		Edges: []planner.JoinEdgeInput{
			{
				Left:     0,
				Right:    1,
				LeftCol:  pathTopLevelColumn(key.Left),
				RightCol: pathTopLevelColumn(key.Right),
			},
		},
	}
	plan := planner.PlanInnerJoinOrder(input)
	wantSwap := len(plan.BuildRight) > 0 && !plan.BuildRight[0]
	if wantSwap == s.swapLegacyJoin {
		return nil
	}

	// Apply or revert swap so the smaller/more selective relation is always
	// the inner hash-join build side and the larger is the driving probe side.
	prevSwap := s.swapLegacyJoin
	s.swapLegacyJoin = wantSwap
	s.refreshLegacyJoinSpecs()
	s.prepareMode = true
	err := s.lower(s.args)
	s.prepareMode = false
	if err != nil {
		// Roll back cleanly if re-lowering failed for any reason.
		s.swapLegacyJoin = prevSwap
		s.refreshLegacyJoinSpecs()
		s.prepareMode = true
		_ = s.lower(s.args)
		s.prepareMode = false
		return err
	}
	return nil
}

func (s *Statement) refreshLegacyJoinSpecs() {
	// Never truncate s.specBuf: s.names holds byteview.String views into
	// s.specBuf's backing array, so specBuf must remain strictly append-only.
	s.specs = s.specs[:0]
	s.cached = false
	s.lowerErr = nil
	if s.nested != nil {
		s.nested.driving = s.resolveDrivingCollection()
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

// optimizeInnerJoinPrefix optimizes the maximal leading contiguous prefix of
// pure inner equijoins and comma-style / CROSS joins (with conjunctive WHERE
// equijoin predicates) in j using planner.PlanInnerJoinOrder.
//
// It handles 2-way composite-key equijoins, 2+ way comma-style joins
// (`FROM huge, tiny WHERE huge.id = tiny.id`), N-way inner-join reordering
// before any outer-join barrier, and accurate EXPLAIN build-side selection
// (`execPlan.buildRight`) even when the authored operand order is already
// optimal (`!plan.Reordered`).
func (j *statementRelationJoin) optimizeInnerJoinPrefix(
	tree *sqlast.SelectStmt,
	corr *statementCorrelationPlan,
	resolve func(table string) (planner.JoinTableStats, bool, bool),
) {
	if j == nil || tree == nil || len(j.operands) < 2 {
		return
	}
	// Find maximal leading contiguous prefix [0..prefixLen-1] of pure inner
	// equijoins and comma/CROSS joins (no outer joins, no USING, no residual
	// ON predicates, no LATERAL).
	prefixLen := 1
	hasCross := false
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
			// Ensure all join keys stay within [0..i].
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
			// Comma-style joins (FROM a, b WHERE a.id = b.id) and explicit CROSS
			// JOINs have no outer-join barrier and can participate in inner-join
			// optimization when top-level conjunctive WHERE equalities connect them.
			hasCross = true
			prefixLen = i + 1
		default:
			break prefixLoop
		}
	}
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
				rels[i].Stats = st
				rels[i].HasStats = true
				if preFiltered {
					rels[i].Filters = nil
				}
				anyStats = true
			}
		}
	}

	type origKeyInfo struct {
		leftSrc  int
		rightSrc int
		left     relationJoinPath
		right    relationJoinPath
		leftAST  *sqlast.PathExpr
		rightAST *sqlast.PathExpr
		pos      int
		reversed bool
	}
	var allKeys []origKeyInfo
	var edges []planner.JoinEdgeInput
	for stageIdx := 0; stageIdx < prefixLen-1; stageIdx++ {
		origStage := &j.stages[stageIdx]
		if origStage.ref.Join == sqlast.JoinCross {
			continue
		}
		cond := origStage.ref.On
		for k := range origStage.keys {
			key := origStage.keys[k]
			lSrc := key.left.source
			rSrc := key.right.source
			if lSrc < 0 || lSrc >= prefixLen || rSrc < 0 || rSrc >= prefixLen || lSrc == rSrc {
				return
			}
			// Convert key paths to local (0-based within each operand's own spool).
			lLocal := key.left
			lLocal.column -= j.sources[lSrc].offset
			rLocal := key.right
			// origStage.keys[k].right.column is already local (0-based in right operand).
			if lLocal.column < 0 || rLocal.column < 0 {
				return
			}
			allKeys = append(allKeys, origKeyInfo{
				leftSrc:  lSrc,
				rightSrc: rSrc,
				left:     lLocal,
				right:    rLocal,
				leftAST:  cond.Keys[k].Left,
				rightAST: cond.Keys[k].Right,
				pos:      origStage.keyPositions[k],
				reversed: origStage.keyReversed[k],
			})
			edges = append(edges, planner.JoinEdgeInput{
				Left:     lSrc,
				Right:    rSrc,
				LeftCol:  pathTopLevelColumn(cond.Keys[k].Left),
				RightCol: pathTopLevelColumn(cond.Keys[k].Right),
			})
		}
	}

	// Extract top-level non-negated conjunctive WHERE equijoin predicates whose
	// operands both lie within the leading inner-join prefix [0..prefixLen-1].
	addedWhereKeys := false
	if tree.Where != nil {
		var whereConjuncts []*sqlast.Expr
		collectWhereConjuncts(tree.Where, &whereConjuncts)
		for _, c := range whereConjuncts {
			if c == nil || c.Kind != sqlast.ExprCompare || c.Op != sqlast.OpEq || c.Negated ||
				c.Path == nil || c.RightPath == nil ||
				c.Subquery != nil || c.ScalarLeft != nil || c.ScalarRight != nil ||
				c.Agg != sqlast.AggNone {
				continue
			}
			if c.Path.MergedUsing != 0 || c.RightPath.MergedUsing != 0 {
				continue
			}
			if corr != nil {
				if _, isCorr := corr.reference(c); isCorr {
					continue
				}
			}
			if tree.Correlation != nil &&
				(correlationReference(tree.Correlation, c.Path) ||
					correlationReference(tree.Correlation, c.RightPath)) {
				continue
			}
			lSrc := c.Path.Source
			rSrc := c.RightPath.Source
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
			lLocal := lPrepared
			lLocal.column -= j.sources[lSrc].offset
			rLocal := rPrepared
			rLocal.column -= j.sources[rSrc].offset
			if lLocal.column < 0 || rLocal.column < 0 {
				continue
			}
			duplicate := false
			for _, existing := range allKeys {
				if (existing.leftSrc == lSrc && existing.rightSrc == rSrc &&
					relationJoinPathsEqual(existing.left, lLocal) &&
					relationJoinPathsEqual(existing.right, rLocal)) ||
					(existing.leftSrc == rSrc && existing.rightSrc == lSrc &&
						relationJoinPathsEqual(existing.left, rLocal) &&
						relationJoinPathsEqual(existing.right, lLocal)) {
					duplicate = true
					break
				}
			}
			if duplicate {
				continue
			}
			allKeys = append(allKeys, origKeyInfo{
				leftSrc:  lSrc,
				rightSrc: rSrc,
				left:     lLocal,
				right:    rLocal,
				leftAST:  c.Path,
				rightAST: c.RightPath,
				pos:      c.Value.Pos,
				reversed: false,
			})
			edges = append(edges, planner.JoinEdgeInput{
				Left:     lSrc,
				Right:    rSrc,
				LeftCol:  pathTopLevelColumn(c.Path),
				RightCol: pathTopLevelColumn(c.RightPath),
			})
			addedWhereKeys = true
		}
	}

	if len(edges) == 0 {
		return
	}
	if !anyStats && !(hasCross && addedWhereKeys) {
		return
	}

	plan := planner.PlanInnerJoinOrder(planner.JoinOrderInput{
		Relations: rels,
		Edges:     edges,
	})
	if len(plan.Order) != prefixLen {
		return
	}

	// When the authored order is already optimal and no WHERE equijoin predicates
	// were promoted onto the join stages, keep the existing stages untouched and
	// still record buildRight so EXPLAIN accurately reports build-side selection.
	if !plan.Reordered && !addedWhereKeys {
		if j.execPlan != nil &&
			len(j.execPlan.stages) == 0 &&
			j.execPlan.prefixLen == prefixLen &&
			j.execPlan.firstOperand == 0 &&
			slices.Equal(j.execPlan.buildRight, plan.BuildRight) {
			return
		}
		j.execPlan = &relationJoinExecPlan{
			prefixLen:    prefixLen,
			firstOperand: 0,
			buildRight:   append([]bool(nil), plan.BuildRight...),
		}
		return
	}

	if j.execPlan != nil &&
		len(j.execPlan.stages) == prefixLen-1 &&
		j.execPlan.prefixLen == prefixLen &&
		j.execPlan.firstOperand == plan.Order[0] &&
		slices.Equal(j.execPlan.rightOperand, plan.Order[1:]) &&
		slices.Equal(j.execPlan.buildRight, plan.BuildRight) {
		return
	}

	// Build optimized execution stages for [0..prefixLen-2].
	execPlan := &relationJoinExecPlan{
		prefixLen:    prefixLen,
		firstOperand: plan.Order[0],
		stages:       make([]relationJoinStage, prefixLen-1),
		rightOperand: make([]int, prefixLen-1),
		buildRight:   append([]bool(nil), plan.BuildRight...),
	}

	inJoined := make([]bool, prefixLen)
	curOffset := make([]int, prefixLen)
	inJoined[plan.Order[0]] = true
	curOffset[plan.Order[0]] = 0
	leftCols := j.operands[plan.Order[0]].columns

	// Track which original source owns each column in the current left spool.
	leftOwnerSrc := make([]int, 0, j.stages[prefixLen-2].outputColumns)
	leftOwnerLocal := make([]int, 0, j.stages[prefixLen-2].outputColumns)
	for c := 0; c < j.operands[plan.Order[0]].columns; c++ {
		leftOwnerSrc = append(leftOwnerSrc, plan.Order[0])
		leftOwnerLocal = append(leftOwnerLocal, c)
	}

	for step := 0; step < prefixLen-1; step++ {
		rightSrc := plan.Order[step+1]
		rightCols := j.operands[rightSrc].columns
		execPlan.rightOperand[step] = rightSrc

		// Synthesize a TableRef with JoinInner and non-residual On when equijoin
		// keys connect rightSrc to the joined prefix, or JoinCross when no key
		// connects it (genuine cross product).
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

		algo := "nested-loop-cross"
		if len(stageKeys) != 0 {
			algo = "composite-hash"
		} else {
			refCopy.Join = sqlast.JoinCross
			refCopy.On = nil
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

		if plan.Reordered && step == prefixLen-2 {
			// Final stage of a reordered prefix: scatter columns directly into
			// their exact authored j.sources[src].offset positions so downstream
			// SELECT/WHERE/GROUP BY/ORDER BY and any subsequent outer joins see
			// the exact expected tuple layout with zero extra copy.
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
		hint, ok := exprToJoinFilterHint(c)
		if ok {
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
		if col == "" || len(e.List) != 2 {
			return planner.JoinFilterHint{Column: col, Op: planner.JoinFilterOther}, true
		}
		if e.Negated {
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
