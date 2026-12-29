package query

import (
	"math"
	"slices"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func walkASTExprPaths(
	e *sqlast.Expr,
	visitPath func(*sqlast.PathExpr) bool,
	checkSubquery bool,
) bool {
	if e == nil {
		return true
	}
	if checkSubquery && e.Subquery != nil {
		return false
	}
	if !visitPath(e.Path) || !visitPath(e.RightPath) ||
		!walkASTScalarPaths(e.ScalarLeft, visitPath, checkSubquery) ||
		!walkASTScalarPaths(e.ScalarRight, visitPath, checkSubquery) {
		return false
	}
	for _, k := range e.Kids {
		if !walkASTExprPaths(k, visitPath, checkSubquery) {
			return false
		}
	}
	return true
}

func walkASTScalarPaths(
	sc *sqlast.ScalarExpr,
	visitPath func(*sqlast.PathExpr) bool,
	checkSubquery bool,
) bool {
	if sc == nil {
		return true
	}
	if checkSubquery && sc.Subquery() != nil {
		return false
	}
	if !visitPath(sc.Path) ||
		!walkASTScalarPaths(sc.Left, visitPath, checkSubquery) ||
		!walkASTScalarPaths(sc.Right, visitPath, checkSubquery) ||
		!walkASTScalarPaths(sc.Else, visitPath, checkSubquery) {
		return false
	}
	for i := range sc.Whens {
		if !walkASTScalarPaths(sc.Whens[i].Match, visitPath, checkSubquery) ||
			!walkASTScalarPaths(sc.Whens[i].Result, visitPath, checkSubquery) ||
			!walkASTExprPaths(sc.Whens[i].Predicate, visitPath, checkSubquery) {
			return false
		}
	}
	return true
}

// walkSelectASTPaths visits every PathExpr referenced in tree's SELECT, WHERE,
// HAVING, GROUP BY, and ORDER BY clauses.
func walkSelectASTPaths(
	tree *sqlast.SelectStmt,
	visitPath func(*sqlast.PathExpr) bool,
	checkCol func(*sqlast.ResultColumn) bool,
	checkSubquery bool,
) bool {
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if checkCol != nil && !checkCol(col) {
			return false
		}
		if !visitPath(col.Path) || !walkASTScalarPaths(col.Scalar, visitPath, checkSubquery) {
			return false
		}
	}
	if !walkASTExprPaths(tree.Where, visitPath, checkSubquery) || !walkASTExprPaths(tree.Having, visitPath, checkSubquery) {
		return false
	}
	for _, g := range tree.GroupBy {
		if !visitPath(g) {
			return false
		}
	}
	for i := range tree.OrderBy {
		if !visitPath(tree.OrderBy[i].Path) || !walkASTScalarPaths(tree.OrderBy[i].Scalar, visitPath, checkSubquery) {
			return false
		}
	}
	return true
}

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
	checkCol := func(col *sqlast.ResultColumn) bool {
		return col.Window == nil && col.AggFilter == nil && len(col.AggOrder) == 0
	}
	if !walkSelectASTPaths(tree, addKey, checkCol, true) {
		return nil, false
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
			if st.ref.On != nil && st.ref.On.Residual && !walkASTExprPaths(st.ref.On.Expr, addKey, true) {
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
			if !walkASTExprPaths(st.ref.On.Expr, addKey, true) {
				return nil, false
			}
		}
	}
	slices.Sort(keys)
	return keys, true
}

func appendProjectedCompactScalar(dst []byte, kind ValueType, bval bool, ival int64, text []byte) []byte {
	switch kind {
	case TypeBool:
		if bval {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case TypeNumber:
		return strconv.AppendInt(dst, ival, 10)
	case TypeString:
		dst = append(dst, '"')
		dst = append(dst, text...)
		return append(dst, '"')
	default:
		return append(dst, "null"...)
	}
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
		dst = appendProjectedCompactScalar(dst, v.Kind, v.Bool, v.Int64, v.Text)
	}
	return append(dst, '}')
}

func selectUsesSourceOutsideOn(tree *sqlast.SelectStmt, src int) bool {
	if tree == nil {
		return false
	}
	return !walkSelectASTPaths(tree, func(p *sqlast.PathExpr) bool {
		return p == nil || p.Source != src
	}, nil, false)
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

func appendLocalEqIfMatch(c *sqlast.Expr) (src int, eq inljLocalEq, ok bool) {
	if c == nil || c.Kind != sqlast.ExprCompare || c.Op != sqlast.OpEq || c.Negated ||
		c.Path == nil || c.RightPath != nil || c.Subquery != nil ||
		c.ScalarLeft != nil || c.ScalarRight != nil || c.Agg != sqlast.AggNone ||
		c.Path.MergedUsing != 0 {
		return 0, inljLocalEq{}, false
	}
	var buf [128]byte
	ptr := string(c.Path.AppendPointer(buf[:0]))
	if ptr == "" {
		return 0, inljLocalEq{}, false
	}
	return c.Path.Source, inljLocalEq{path: ptr, operand: c.Value, expr: c}, true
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
		src, eq, ok := appendLocalEqIfMatch(c)
		if !ok || src < 0 || src >= numSources || (src < len(nullable) && nullable[src]) {
			continue
		}
		out[src] = append(out[src], eq)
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
		src, eq, ok := appendLocalEqIfMatch(c)
		if !ok || src != source {
			continue
		}
		out = append(out, eq)
	}
	return out
}

func matchBestIndex(
	indexes []JoinIndexInfo,
	requireJoinKey bool,
	bind func(colPtr string) (inljKeySource, bool),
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
			src, ok := bind(idx.Columns[col])
			if !ok {
				break
			}
			cand.sources[col] = src
			if src.kind == inljKeyFromJoin {
				cand.joinKeyCount++
			}
			bound++
		}
		if bound == 0 || (requireJoinKey && cand.joinKeyCount == 0) {
			continue
		}
		full := bound == int(idx.ColumnCount)
		if !full && (idx.Primary || !idx.Prefixable) {
			continue
		}
		cand.arity = bound
		cand.fullMatch = full
		if rank := scoreIndexMatch(cand); rank < bestRank {
			best = cand
			bestRank = rank
		}
	}
	return best, bestRank < 999
}

func bindLocalEq(colPtr string, localEqs []inljLocalEq) (inljKeySource, bool) {
	for _, eq := range localEqs {
		if eq.path == colPtr {
			return inljKeySource{kind: inljKeyFromOperand, operand: eq.operand}, true
		}
	}
	return inljKeySource{}, false
}

func matchSingleKeyIndex(
	indexes []JoinIndexInfo,
	keyPtr string,
	localEqs []inljLocalEq,
) (inljIndexMatch, bool) {
	return matchBestIndex(indexes, true, func(colPtr string) (inljKeySource, bool) {
		if colPtr == keyPtr {
			return inljKeySource{kind: inljKeyFromJoin, joinIdx: 0}, true
		}
		return bindLocalEq(colPtr, localEqs)
	})
}

func (stage *relationJoinStage) matchJoinIndex(
	indexes []JoinIndexInfo,
	localEqs []inljLocalEq,
) (inljIndexMatch, bool) {
	if stage == nil || len(stage.keys) == 0 || len(indexes) == 0 {
		return inljIndexMatch{}, false
	}
	return matchBestIndex(indexes, true, func(colPtr string) (inljKeySource, bool) {
		for k := range stage.keys {
			if !stage.keys[k].right.root && stage.keys[k].right.spec == colPtr {
				return inljKeySource{kind: inljKeyFromJoin, joinIdx: k}, true
			}
		}
		return bindLocalEq(colPtr, localEqs)
	})
}

func (stage *relationJoinStage) matchLeftIndex(
	indexes []JoinIndexInfo,
) (inljIndexMatch, bool) {
	if stage == nil || len(stage.keys) == 0 || len(indexes) == 0 {
		return inljIndexMatch{}, false
	}
	return matchBestIndex(indexes, true, func(colPtr string) (inljKeySource, bool) {
		for k := range stage.keys {
			if !stage.keys[k].left.root && stage.keys[k].left.spec == colPtr {
				return inljKeySource{kind: inljKeyFromJoin, joinIdx: k}, true
			}
		}
		return inljKeySource{}, false
	})
}

func matchLocalFilterIndex(
	indexes []JoinIndexInfo,
	localEqs []inljLocalEq,
) (inljIndexMatch, bool) {
	if len(indexes) == 0 || len(localEqs) == 0 {
		return inljIndexMatch{}, false
	}
	return matchBestIndex(indexes, false, func(colPtr string) (inljKeySource, bool) {
		return bindLocalEq(colPtr, localEqs)
	})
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
	m, hasMatch := matchLocalFilterIndex(meta.Indexes, localEqs)
	if hasMatch && m.fullMatch && (m.index.Primary || m.index.Unique) {
		return 1
	}
	if meta.Stats.Analyzed && len(meta.Stats.Columns) > 0 && len(localEqs) > 0 {
		est := rows
		matchedStats := false
		for i, eq := range localEqs {
			dup := false
			for j := 0; j < i; j++ {
				if localEqs[j].path == eq.path {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			col := strings.TrimPrefix(eq.path, "/")
			for k := range meta.Stats.Columns {
				cs := &meta.Stats.Columns[k]
				if cs.Name == col && cs.DistinctEstimate > 0 {
					est /= float64(cs.DistinctEstimate)
					matchedStats = true
					break
				}
			}
		}
		if matchedStats {
			return max(1, min(rows, est))
		}
	}
	if hasMatch {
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

func inljRatioMatches(outer, inner float64, match inljIndexMatch, primaryMult float64, hasLimit bool) bool {
	if match.index.Primary && match.fullMatch {
		if outer <= 64 && inner >= outer {
			return true
		}
		if outer*primaryMult < inner {
			return true
		}
		return hasLimit && inner >= outer
	}
	if match.fullMatch {
		if match.index.Unique && outer <= 64 && inner >= outer {
			return true
		}
		if outer <= 64 && inner > outer*2 {
			return true
		}
		if outer*16 < inner {
			return true
		}
		return hasLimit && inner > outer*4
	}
	// Prefix match on ordered exact index.
	if outer <= 32 && inner > outer*8 {
		return true
	}
	if outer*32 < inner {
		return true
	}
	return hasLimit && inner > outer*16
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
	return inljRatioMatches(outerEst, float64(innerRows), match, 8, hasLimit)
}

func shouldExecuteINLJ(
	outerRows int,
	innerRows uint64,
	innerEstBytes int64,
	match inljIndexMatch,
	earlyStopLimit int,
	intermediateLimit int64,
) bool {
	if outerRows == 0 || innerRows == 0 {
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
	return inljRatioMatches(float64(outerRows), float64(innerRows), match, 4, false)
}
