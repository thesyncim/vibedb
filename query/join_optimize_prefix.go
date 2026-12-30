package query

import (
	"math"
	"slices"

	"github.com/thesyncim/vibedb-ext/planner"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

type prefixJoinKeyInfo struct {
	left     relationJoinPath
	right    relationJoinPath
	leftAST  *sqlast.PathExpr
	rightAST *sqlast.PathExpr
	leftSrc  int32
	rightSrc int32
	pos      int32
	reversed bool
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
				left: lLocal, right: rLocal,
				leftAST: cond.Keys[k].Left, rightAST: cond.Keys[k].Right,
				leftSrc: int32(lSrc), rightSrc: int32(rSrc),
				pos: int32(origStage.keyPositions[k]), reversed: origStage.keyReversed[k],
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

func inljProbeUnitCost(m inljIndexMatch) float64 {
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

func (j *statementRelationJoin) canResetAuthoredINLJOrder(
	st *relationJoinINLJState,
	resolve func(table string) (JoinTableIndexMeta, bool),
) bool {
	if j.execPlan == nil || len(j.execPlan.stages) == 0 || j.execPlan.firstOperand == 0 ||
		!j.operands[0].physical || st.operandFilters[0].nullable {
		return false
	}
	m0, ok := resolve(j.operands[0].ref.Name)
	if !ok || !hasUniqueLocalIndexMatch(m0.Indexes, st.operandFilters[0].eqs) {
		return false
	}
	for i := 0; i < j.execPlan.prefixLen-1; i++ {
		op := &j.operands[i+1]
		if !op.physical {
			return false
		}
		mi, hasMi := resolve(op.ref.Name)
		if !hasMi {
			return false
		}
		var innerEqs []inljLocalEq
		if j.stages[i].ref.Join == sqlast.JoinInner && !st.operandFilters[i+1].nullable {
			innerEqs = st.operandFilters[i+1].eqs
		}
		if _, matched := j.stages[i].matchJoinIndex(mi.Indexes, innerEqs); !matched {
			return false
		}
	}
	return true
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

	synthStageFor := func(joined []bool, cand int) relationJoinStage {
		var synth relationJoinStage
		for _, ki := range allKeys {
			lSrc, rSrc := int(ki.leftSrc), int(ki.rightSrc)
			if joined[lSrc] && rSrc == cand {
				synth.keys = append(synth.keys, relationJoinKey{left: ki.left, right: ki.right})
			} else if joined[rSrc] && lSrc == cand {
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
				cost += curRows * inljProbeUnitCost(match)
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
					if sc := inljProbeUnitCost(match); sc < pickScore {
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
	if slices.IsSorted(bestOrder) {
		j.execPlan = nil
		return
	}
	j.execPlan = j.buildPrefixExecPlan(prefixLen, bestOrder, nil, allKeys, true, true)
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
				el, er := int(existing.leftSrc), int(existing.rightSrc)
				if (el == lSrc && er == rSrc &&
					relationJoinPathsEqual(existing.left, lLocal) && relationJoinPathsEqual(existing.right, rLocal)) ||
					(el == rSrc && er == lSrc &&
						relationJoinPathsEqual(existing.left, rLocal) && relationJoinPathsEqual(existing.right, lLocal)) {
					duplicate = true
					break
				}
			}
			if duplicate {
				continue
			}
			allKeys = append(allKeys, prefixJoinKeyInfo{
				left: lLocal, right: rLocal,
				leftAST: c.Path, rightAST: c.RightPath,
				leftSrc: int32(lSrc), rightSrc: int32(rSrc), pos: int32(c.Value.Pos),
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
			return
		}
		j.execPlan = &relationJoinExecPlan{
			prefixLen:    prefixLen,
			firstOperand: 0,
			buildRight:   append([]bool(nil), plan.BuildRight...),
		}
		return
	}
	if j.execPlan != nil && len(j.execPlan.stages) == prefixLen-1 && j.execPlan.prefixLen == prefixLen &&
		j.execPlan.firstOperand == plan.Order[0] && slices.Equal(j.execPlan.rightOperand, plan.Order[1:]) &&
		slices.Equal(j.execPlan.buildRight, plan.BuildRight) {
		return
	}
	j.execPlan = j.buildPrefixExecPlan(prefixLen, plan.Order, plan.BuildRight, allKeys, plan.Reordered, false)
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
			lSrc, rSrc := int(ki.leftSrc), int(ki.rightSrc)
			var lp, rp relationJoinPath
			var lAST, rAST *sqlast.PathExpr
			rev := ki.reversed
			if inJoined[lSrc] && rSrc == rightSrc {
				lp, rp = ki.left, ki.right
				lp.column += curOffset[lSrc]
				lAST, rAST = ki.leftAST, ki.rightAST
			} else if inJoined[rSrc] && lSrc == rightSrc {
				lp, rp = ki.right, ki.left
				lp.column += curOffset[rSrc]
				lAST, rAST = ki.rightAST, ki.leftAST
				rev = !rev
			} else {
				continue
			}
			stageKeys = append(stageKeys, relationJoinKey{left: lp, right: rp})
			stagePositions = append(stagePositions, int(ki.pos))
			stageReversed = append(stageReversed, rev)
			refCopy.On.Keys = append(refCopy.On.Keys, sqlast.JoinKeyCond{Left: lAST, Right: rAST})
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
