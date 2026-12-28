package query

import (
	"math"

	sqlast "github.com/thesyncim/vibedb/sql"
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
				match, matched := synth.matchJoinIndex(metas[cand].Indexes, st.operandFilters[cand].eqs)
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
