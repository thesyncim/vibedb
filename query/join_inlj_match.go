package query

import (
	"math"
	"slices"
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// collectOperandProjectedKeys gathers the sorted, deduplicated top-level field
// names of operand opIdx referenced anywhere outside stageIdx's exact primary
// key equality match (SELECT, WHERE, HAVING, GROUP BY, ORDER BY, and all other
// join stages). It returns ok=false when a whole-row reference, nested path,
// USING merge, window, or subquery requires full JSON materialization.
func appendOperandProjectedKeys(
	dst []string,
	owner *Statement,
	j *statementRelationJoin,
	stageIdx int,
	opIdx int,
) ([]string, bool) {
	if owner == nil || owner.tree == nil || j == nil {
		return dst, false
	}
	tree := owner.tree
	if tree.Set != nil || owner.window() != nil || owner.distinctOn != nil || owner.extAgg != nil {
		return dst, false
	}
	keys := dst[:0]
	addKey := func(p *sqlast.PathExpr) bool {
		if p == nil {
			return true
		}
		if p.MergedUsing != 0 {
			return false
		}
		if p.Source != opIdx {
			return true
		}
		if len(p.Segments) != 1 || p.Segments[0].IsIndex || p.Segments[0].Key == "" {
			return false
		}
		name := p.Segments[0].Key
		for _, k := range keys {
			if k == name {
				return true
			}
		}
		keys = append(keys, name)
		return len(keys) <= MaxProjectedJoinFields
	}
	var walkScalar func(sc *sqlast.ScalarExpr) bool
	var walkExpr func(e *sqlast.Expr) bool
	walkScalar = func(sc *sqlast.ScalarExpr) bool {
		if sc == nil {
			return true
		}
		if sc.Subquery() != nil {
			return false
		}
		if !addKey(sc.Path) || !walkScalar(sc.Left) || !walkScalar(sc.Right) || !walkScalar(sc.Else) {
			return false
		}
		for i := range sc.Whens {
			if !walkScalar(sc.Whens[i].Match) || !walkScalar(sc.Whens[i].Result) || !walkExpr(sc.Whens[i].Predicate) {
				return false
			}
		}
		return true
	}
	walkExpr = func(e *sqlast.Expr) bool {
		if e == nil {
			return true
		}
		if e.Subquery != nil {
			return false
		}
		if !addKey(e.Path) || !addKey(e.RightPath) || !walkScalar(e.ScalarLeft) || !walkScalar(e.ScalarRight) {
			return false
		}
		for _, k := range e.Kids {
			if !walkExpr(k) {
				return false
			}
		}
		return true
	}
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if col.Window != nil || col.AggFilter != nil || len(col.AggOrder) > 0 {
			return nil, false
		}
		if !addKey(col.Path) || !walkScalar(col.Scalar) {
			return nil, false
		}
	}
	if !walkExpr(tree.Where) || !walkExpr(tree.Having) {
		return nil, false
	}
	for _, g := range tree.GroupBy {
		if !addKey(g) {
			return nil, false
		}
	}
	for i := range tree.OrderBy {
		if !addKey(tree.OrderBy[i].Path) || !walkScalar(tree.OrderBy[i].Scalar) {
			return nil, false
		}
	}
	reordered := j.execPlan != nil && len(j.execPlan.stages) > 0
	for s := range j.stages {
		st := &j.stages[s]
		if reordered && s < len(j.execPlan.stages) {
			st = &j.execPlan.stages[s]
		}
		if len(st.using) > 0 {
			return nil, false
		}
		if s == stageIdx {
			// Skip only stageIdx's exact PK equality keys; residual ON expressions still need their fields.
			if st.ref.On != nil && st.ref.On.Residual && !walkExpr(st.ref.On.Expr) {
				return nil, false
			}
			continue
		}
		if st.ref.On != nil {
			for k := range st.ref.On.Keys {
				if !addKey(st.ref.On.Keys[k].Left) || !addKey(st.ref.On.Keys[k].Right) {
					return nil, false
				}
			}
			if !walkExpr(st.ref.On.Expr) {
				return nil, false
			}
		}
	}
	slices.Sort(keys)
	return keys, true
}

// appendProjectedJSON encodes decoded top-level scalar fields into a compact
// canonical JSON object in dst without heap allocations. Missing fields are
// omitted so IS MISSING, IS NULL, and COALESCE semantics stay exact.
func appendProjectedJSON(dst []byte, keys []string, vals []JoinProjectedValue) []byte {
	dst = append(dst, '{')
	wrote := false
	for i, key := range keys {
		v := vals[i]
		if v.Missing {
			continue
		}
		if wrote {
			dst = append(dst, ',')
		}
		wrote = true
		dst = append(dst, '"')
		dst = append(dst, key...)
		dst = append(dst, '"', ':')
		switch v.Kind {
		case TypeNull:
			dst = append(dst, "null"...)
		case TypeBool:
			if v.Bool {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case TypeNumber:
			dst = strconv.AppendInt(dst, v.Int64, 10)
		case TypeString:
			dst = append(dst, '"')
			dst = append(dst, v.Text...)
			dst = append(dst, '"')
		default:
			dst = append(dst, "null"...)
		}
	}
	return append(dst, '}')
}

func selectUsesSourceOutsideOn(tree *sqlast.SelectStmt, src int) bool {
	if tree == nil {
		return false
	}
	pathUses := func(p *sqlast.PathExpr) bool {
		return p != nil && p.Source == src
	}
	var scalarUses func(sc *sqlast.ScalarExpr) bool
	var exprUses func(e *sqlast.Expr) bool
	scalarUses = func(sc *sqlast.ScalarExpr) bool {
		if sc == nil {
			return false
		}
		if pathUses(sc.Path) || scalarUses(sc.Left) || scalarUses(sc.Right) || scalarUses(sc.Else) {
			return true
		}
		for i := range sc.Whens {
			if scalarUses(sc.Whens[i].Match) || scalarUses(sc.Whens[i].Result) || exprUses(sc.Whens[i].Predicate) {
				return true
			}
		}
		return false
	}
	exprUses = func(e *sqlast.Expr) bool {
		if e == nil {
			return false
		}
		if pathUses(e.Path) || pathUses(e.RightPath) || scalarUses(e.ScalarLeft) || scalarUses(e.ScalarRight) {
			return true
		}
		for _, k := range e.Kids {
			if exprUses(k) {
				return true
			}
		}
		return false
	}
	for i := range tree.Columns {
		if pathUses(tree.Columns[i].Path) || scalarUses(tree.Columns[i].Scalar) {
			return true
		}
	}
	if exprUses(tree.Where) || exprUses(tree.Having) {
		return true
	}
	for _, g := range tree.GroupBy {
		if pathUses(g) {
			return true
		}
	}
	for i := range tree.OrderBy {
		if pathUses(tree.OrderBy[i].Path) || scalarUses(tree.OrderBy[i].Scalar) {
			return true
		}
	}
	return false
}

func exprSupportedByJoinEval(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil || e.Agg != sqlast.AggNone {
		return false
	}
	if e.Path != nil && e.Path.MergedUsing != 0 {
		return false
	}
	if e.RightPath != nil && e.RightPath.MergedUsing != 0 {
		return false
	}
	switch e.Kind {
	case sqlast.ExprConstant:
		return e.Value.Kind == sqlast.OperandBool
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		if len(e.Kids) == 0 {
			return false
		}
		for _, k := range e.Kids {
			if !exprSupportedByJoinEval(k) {
				return false
			}
		}
		return true
	case sqlast.ExprCompare, sqlast.ExprIsNull, sqlast.ExprIsMissing,
		sqlast.ExprBetween, sqlast.ExprIn, sqlast.ExprLike,
		sqlast.ExprRegex, sqlast.ExprContains, sqlast.ExprJSONExists:
		return e.Path != nil
	default:
		return false
	}
}

func exprSourceRange(e *sqlast.Expr) (minSrc, maxSrc int, ok bool) {
	minSrc = math.MaxInt
	maxSrc = -1
	ok = true
	var walk func(node *sqlast.Expr)
	walk = func(node *sqlast.Expr) {
		if node == nil || !ok {
			return
		}
		if node.Path != nil {
			if node.Path.MergedUsing != 0 {
				ok = false
				return
			}
			if node.Path.Source < minSrc {
				minSrc = node.Path.Source
			}
			if node.Path.Source > maxSrc {
				maxSrc = node.Path.Source
			}
		}
		if node.RightPath != nil {
			if node.RightPath.MergedUsing != 0 {
				ok = false
				return
			}
			if node.RightPath.Source < minSrc {
				minSrc = node.RightPath.Source
			}
			if node.RightPath.Source > maxSrc {
				maxSrc = node.RightPath.Source
			}
		}
		for _, k := range node.Kids {
			walk(k)
		}
	}
	walk(e)
	if !ok || maxSrc < 0 {
		return 0, 0, false
	}
	return minSrc, maxSrc, true
}

func extractSelectLocalEqualities(
	where *sqlast.Expr,
	numSources int,
	nullable []bool,
	out [][]inljLocalEq,
) {
	if where == nil {
		return
	}
	var conjuncts []*sqlast.Expr
	collectWhereConjuncts(where, &conjuncts)
	for _, c := range conjuncts {
		if c == nil || c.Kind != sqlast.ExprCompare || c.Op != sqlast.OpEq || c.Negated ||
			c.Path == nil || c.RightPath != nil || c.Subquery != nil ||
			c.ScalarLeft != nil || c.ScalarRight != nil || c.Agg != sqlast.AggNone ||
			c.Path.MergedUsing != 0 {
			continue
		}
		src := c.Path.Source
		if src < 0 || src >= numSources || (src < len(nullable) && nullable[src]) {
			continue
		}
		var buf [128]byte
		ptr := string(c.Path.AppendPointer(buf[:0]))
		if ptr != "" {
			out[src] = append(out[src], inljLocalEq{
				path:    ptr,
				operand: c.Value,
				expr:    c,
			})
		}
	}
}

func appendSourceEqualities(dst []inljLocalEq, expr *sqlast.Expr, source int) []inljLocalEq {
	if expr == nil {
		return dst[:0]
	}
	var conjuncts []*sqlast.Expr
	collectWhereConjuncts(expr, &conjuncts)
	out := dst[:0]
	for _, c := range conjuncts {
		if c == nil || c.Kind != sqlast.ExprCompare || c.Op != sqlast.OpEq || c.Negated ||
			c.Path == nil || c.RightPath != nil || c.Subquery != nil ||
			c.ScalarLeft != nil || c.ScalarRight != nil || c.Agg != sqlast.AggNone ||
			c.Path.MergedUsing != 0 || c.Path.Source != source {
			continue
		}
		var buf [128]byte
		ptr := string(c.Path.AppendPointer(buf[:0]))
		if ptr != "" {
			out = append(out, inljLocalEq{path: ptr, operand: c.Value, expr: c})
		}
	}
	return out
}

func matchSingleKeyIndex(
	indexes []JoinIndexInfo,
	keyPtr string,
	localEqs []inljLocalEq,
) (inljIndexMatch, bool) {
	var best inljIndexMatch
	bestRank := 999
	for i := range indexes {
		idx := &indexes[i]
		if idx.ColumnCount == 0 {
			continue
		}
		var cand inljIndexMatch
		cand.index = *idx
		bound := 0
		for col := 0; col < int(idx.ColumnCount); col++ {
			colPtr := idx.Columns[col]
			if colPtr == keyPtr {
				cand.sources[col] = inljKeySource{kind: inljKeyFromJoin, joinIdx: 0}
				cand.joinKeyCount++
				bound++
				continue
			}
			foundLocal := false
			for _, eq := range localEqs {
				if eq.path == colPtr {
					cand.sources[col] = inljKeySource{kind: inljKeyFromOperand, operand: eq.operand}
					foundLocal = true
					break
				}
			}
			if foundLocal {
				bound++
				continue
			}
			break
		}
		if bound == 0 || cand.joinKeyCount == 0 {
			continue
		}
		full := bound == int(idx.ColumnCount)
		if !full && (idx.Primary || !idx.Prefixable) {
			continue
		}
		cand.arity = bound
		cand.fullMatch = full
		rank := scoreIndexMatch(cand)
		if rank < bestRank {
			best = cand
			bestRank = rank
		}
	}
	return best, bestRank < 999
}

func matchStageJoinIndex(
	stage *relationJoinStage,
	indexes []JoinIndexInfo,
	localEqs []inljLocalEq,
) (inljIndexMatch, bool) {
	if stage == nil || len(stage.keys) == 0 || len(indexes) == 0 {
		return inljIndexMatch{}, false
	}
	var best inljIndexMatch
	bestRank := 999
	for i := range indexes {
		idx := &indexes[i]
		if idx.ColumnCount == 0 {
			continue
		}
		var cand inljIndexMatch
		cand.index = *idx
		bound := 0
		for col := 0; col < int(idx.ColumnCount); col++ {
			colPtr := idx.Columns[col]
			matchedJoin := -1
			for k := range stage.keys {
				if !stage.keys[k].right.root && stage.keys[k].right.spec == colPtr {
					matchedJoin = k
					break
				}
			}
			if matchedJoin >= 0 {
				cand.sources[col] = inljKeySource{kind: inljKeyFromJoin, joinIdx: matchedJoin}
				cand.joinKeyCount++
				bound++
				continue
			}
			foundLocal := false
			for _, eq := range localEqs {
				if eq.path == colPtr {
					cand.sources[col] = inljKeySource{kind: inljKeyFromOperand, operand: eq.operand}
					foundLocal = true
					break
				}
			}
			if foundLocal {
				bound++
				continue
			}
			break
		}
		if bound == 0 || cand.joinKeyCount == 0 {
			continue
		}
		full := bound == int(idx.ColumnCount)
		if !full && (idx.Primary || !idx.Prefixable) {
			continue
		}
		cand.arity = bound
		cand.fullMatch = full
		rank := scoreIndexMatch(cand)
		if rank < bestRank {
			best = cand
			bestRank = rank
		}
	}
	return best, bestRank < 999
}

func matchRightStageLeftIndex(
	stage *relationJoinStage,
	indexes []JoinIndexInfo,
) (inljIndexMatch, bool) {
	if stage == nil || len(stage.keys) == 0 || len(indexes) == 0 {
		return inljIndexMatch{}, false
	}
	var best inljIndexMatch
	bestRank := 999
	for i := range indexes {
		idx := &indexes[i]
		if idx.ColumnCount == 0 {
			continue
		}
		var cand inljIndexMatch
		cand.index = *idx
		bound := 0
		for col := 0; col < int(idx.ColumnCount); col++ {
			colPtr := idx.Columns[col]
			matchedJoin := -1
			for k := range stage.keys {
				if !stage.keys[k].left.root && stage.keys[k].left.spec == colPtr {
					matchedJoin = k
					break
				}
			}
			if matchedJoin >= 0 {
				cand.sources[col] = inljKeySource{kind: inljKeyFromJoin, joinIdx: matchedJoin}
				cand.joinKeyCount++
				bound++
				continue
			}
			break
		}
		if bound == 0 || cand.joinKeyCount == 0 {
			continue
		}
		full := bound == int(idx.ColumnCount)
		if !full && (idx.Primary || !idx.Prefixable) {
			continue
		}
		cand.arity = bound
		cand.fullMatch = full
		rank := scoreIndexMatch(cand)
		if rank < bestRank {
			best = cand
			bestRank = rank
		}
	}
	return best, bestRank < 999
}

func matchLocalFilterIndex(
	indexes []JoinIndexInfo,
	localEqs []inljLocalEq,
) (inljIndexMatch, bool) {
	if len(indexes) == 0 || len(localEqs) == 0 {
		return inljIndexMatch{}, false
	}
	var best inljIndexMatch
	bestRank := 999
	for i := range indexes {
		idx := &indexes[i]
		if idx.ColumnCount == 0 {
			continue
		}
		var cand inljIndexMatch
		cand.index = *idx
		bound := 0
		for col := 0; col < int(idx.ColumnCount); col++ {
			colPtr := idx.Columns[col]
			found := false
			for _, eq := range localEqs {
				if eq.path == colPtr {
					cand.sources[col] = inljKeySource{kind: inljKeyFromOperand, operand: eq.operand}
					found = true
					break
				}
			}
			if !found {
				break
			}
			bound++
		}
		if bound == 0 {
			continue
		}
		full := bound == int(idx.ColumnCount)
		if !full && (idx.Primary || !idx.Prefixable) {
			continue
		}
		cand.arity = bound
		cand.fullMatch = full
		rank := scoreIndexMatch(cand)
		if rank < bestRank {
			best = cand
			bestRank = rank
		}
	}
	return best, bestRank < 999
}

func scoreIndexMatch(m inljIndexMatch) int {
	switch {
	case m.index.Primary && m.fullMatch:
		return 10 - m.arity
	case m.index.Unique && m.fullMatch:
		return 20 - m.arity
	case m.fullMatch:
		return 40 - m.arity*4 - m.joinKeyCount
	default:
		return 80 - m.arity*4 - m.joinKeyCount
	}
}

func hasLocalIndexMatch(indexes []JoinIndexInfo, localEqs []inljLocalEq) bool {
	_, ok := matchLocalFilterIndex(indexes, localEqs)
	return ok
}

func hasUniqueLocalIndexMatch(indexes []JoinIndexInfo, localEqs []inljLocalEq) bool {
	m, ok := matchLocalFilterIndex(indexes, localEqs)
	return ok && m.fullMatch && (m.index.Primary || m.index.Unique)
}

func estimateOperandRowsWithIndexes(meta JoinTableIndexMeta, localEqs []inljLocalEq) float64 {
	rows := float64(meta.RowCount)
	if rows <= 0 {
		rows = 1
	}
	if m, ok := matchLocalFilterIndex(meta.Indexes, localEqs); ok {
		if m.fullMatch && (m.index.Primary || m.index.Unique) {
			return 1
		}
		if m.fullMatch {
			return max(1, min(rows, max(2, rows*0.02)))
		}
		// Partial prefix selectivity improves sharply with each bound column:
		// a single leading column (often a tenant key) is far broader than a
		// multi-column prefix such as (tenant_id, account_id).
		switch {
		case m.arity <= 1:
			return max(1, min(rows, max(4, rows*0.50)))
		case m.arity == 2:
			return max(1, min(rows, max(4, rows*0.02)))
		default:
			return max(1, min(rows, max(4, rows*0.005)))
		}
	}
	if len(localEqs) > 0 {
		return max(1, rows*0.1)
	}
	return rows
}

func shouldPlanINLJ(
	outerEst float64,
	innerRows uint64,
	innerEstBytes int64,
	match inljIndexMatch,
	hasLimit bool,
) bool {
	if innerEstBytes >= inljMaterializationAvoidThresholdBytes {
		return true
	}
	if innerRows == 0 {
		return false
	}
	innerF := float64(innerRows)
	if match.index.Primary && match.fullMatch {
		if outerEst <= 64 && innerF >= outerEst {
			return true
		}
		if outerEst*8 < innerF {
			return true
		}
		return hasLimit && innerF >= outerEst
	}
	if match.fullMatch {
		if match.index.Unique && outerEst <= 64 && innerF >= outerEst {
			return true
		}
		if outerEst <= 64 && innerF > outerEst*2 {
			return true
		}
		if outerEst*16 < innerF {
			return true
		}
		return hasLimit && innerF > outerEst*4
	}
	// Prefix match on ordered exact index.
	if outerEst <= 32 && innerF > outerEst*8 {
		return true
	}
	if outerEst*32 < innerF {
		return true
	}
	return hasLimit && innerF > outerEst*16
}

func shouldExecuteINLJ(
	outerRows int,
	innerRows uint64,
	innerEstBytes int64,
	match inljIndexMatch,
	earlyStopLimit int,
	intermediateLimit int64,
) bool {
	if outerRows == 0 {
		return true
	}
	if innerRows == 0 {
		return true
	}
	// Always choose INLJ when materializing the inner table would threaten the
	// intermediate/join memory bound.
	memBound := intermediateLimit
	if memBound <= 0 || memBound > inljMaterializationAvoidThresholdBytes*2 {
		memBound = inljMaterializationAvoidThresholdBytes * 2
	}
	if innerEstBytes >= memBound/2 {
		return true
	}
	if earlyStopLimit >= 0 && uint64(earlyStopLimit)*4 < innerRows {
		return true
	}
	outerU := uint64(outerRows)
	if match.index.Primary && match.fullMatch {
		if outerRows <= 64 && innerRows >= outerU {
			return true
		}
		return outerU*4 < innerRows
	}
	if match.fullMatch {
		if match.index.Unique && outerRows <= 64 && innerRows >= outerU {
			return true
		}
		if outerRows <= 64 && innerRows > outerU*2 {
			return true
		}
		return outerU*16 < innerRows
	}
	// Prefix match on ordered exact index.
	if outerRows <= 32 && innerRows > outerU*8 {
		return true
	}
	return outerU*32 < innerRows
}
