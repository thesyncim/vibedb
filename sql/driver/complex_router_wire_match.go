package driver

import (
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ============================================================================
// Purely Structural AST Matcher (ZERO hardcoded table or column names)
// ============================================================================

func matchComplexRouterPlan(sel *sqlast.SelectStmt) (complexRouterPlan, bool) {
	p := newComplexRouterPlan()
	if sel == nil || sel.Set != nil || sel.Distinct || sel.GroupBy != nil || sel.Having != nil || sel.LockMode != 0 {
		return p, false
	}

	// Shape p3: WITH cte AS MATERIALIZED (...) SELECT f.pk, lat.mk FROM cte f JOIN LATERAL (...) lat ON true ORDER BY f.ord
	if sel.With != nil {
		return matchMaterializedCTELateralPlan(sel)
	}

	if len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.Where == nil || sel.Limit == nil {
		return p, false
	}
	if len(sel.Columns) != 1 || sel.Columns[0].Path == nil || sel.Columns[0].Agg != sqlast.AggNone {
		return matchSemiJoinFTSTopKPlan(sel)
	}
	pkCol, ok := simplePathKey(sel.Columns[0].Path)
	if !ok {
		return p, false
	}
	p.parentTable = sel.From[0].Name
	p.pkCol = pkCol

	base := sel.ParamBase
	if !matchGreatestOrderLimit(sel, &p, base) {
		return matchSemiJoinFTSTopKPlan(sel)
	}

	var termBuf [16]*sqlast.Expr
	terms := flattenAndExprs(sel.Where, termBuf[:0])
	var existsCount int
	var hasOr bool
	for _, term := range terms {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.RightPath != nil || term.Subquery != nil {
				return p, false
			}
			col, ok := simplePathKey(term.Path)
			if !ok || p.scopeCol != "" {
				return p, false
			}
			switch term.Value.Kind {
			case sqlast.OperandNumber, sqlast.OperandString:
				p.scopeCol = col
				p.scopeVal = term.Value.Text
			case sqlast.OperandParam:
				p.scopeCol = col
				p.scopeParamIdx = base + term.Value.Ordinal
				p.hasParams = true
			default:
				return p, false
			}

		case sqlast.ExprIsNull:
			if term.Negated {
				return p, false
			}
			col, ok := simplePathKey(term.Path)
			if !ok || p.delCol != "" {
				return p, false
			}
			p.delCol = col

		case sqlast.ExprScalarTruth:
			if col, ok := matchDriverIsNotTrue(term); ok {
				p.notTrueBoolCols = append(p.notTrueBoolCols, col)
				continue
			}
			return p, false

		case sqlast.ExprContains:
			if term.Negated || term.Value.Kind != sqlast.OperandJSON {
				return p, false
			}
			col, ok := simplePathKey(term.Path)
			if !ok || (p.jsonCol != "" && p.jsonCol != col) {
				return p, false
			}
			kvs, ok := parseFlatJSONObject(term.Value.Text)
			if !ok {
				return p, false
			}
			p.jsonCol = col
			p.containsJSON = append(p.containsJSON, kvs...)

		case sqlast.ExprNot:
			if len(term.Kids) != 1 || term.Kids[0].Kind != sqlast.ExprJSONExists || term.Kids[0].Negated {
				return p, false
			}
			ex := term.Kids[0]
			col, ok := simplePathKey(ex.Path)
			if !ok || ex.Value.Kind != sqlast.OperandString || (p.jsonCol != "" && p.jsonCol != col) {
				return p, false
			}
			p.jsonCol = col
			p.notHasJSONKeys = append(p.notHasJSONKeys, ex.Value.Text)

		case sqlast.ExprExists:
			if term.Negated || term.Subquery == nil {
				return p, false
			}
			if !matchChildExistsSubquery(term.Subquery, &p, base) {
				return p, false
			}
			existsCount++

		case sqlast.ExprOr:
			if hasOr || len(term.Kids) != 2 {
				return p, false
			}
			if matchDisjunctivePublicOr(term, &p, base) {
				p.kind = complexKindDisjunctivePublic
				hasOr = true
				continue
			}
			if matchCrossTableOR(term, &p, base) {
				p.kind = complexKindCrossTableOR
				hasOr = true
				continue
			}
			return p, false

		default:
			return p, false
		}
	}

	if p.scopeCol == "" {
		return p, false
	}
	if !hasOr {
		switch {
		case existsCount == 1:
			p.kind = complexKindSemiJoin
		case existsCount >= 2:
			p.kind = complexKindMultiMember
		default:
			return p, false
		}
	}
	header := pkCol
	if sel.Columns[0].Alias != "" {
		header = sel.Columns[0].Alias
	}
	p.outHeaders = []string{header}
	if !p.hasParams {
		p.populateMemberKeys()
		if p.parentTerm != "" {
			p.parentTSVKey = appendComplexPairKey(nil, p.scopeVal, p.parentTerm)
		}
		if p.acctTerm != "" {
			p.acctTSVKey = appendComplexPairKey(nil, p.scopeVal, p.acctTerm)
		}
	}
	p.eligible = true
	return p, true
}

func matchGreatestOrderLimit(sel *sqlast.SelectStmt, p *complexRouterPlan, paramBase int) bool {
	if sel.Limit == nil || sel.FetchWithTies() {
		return false
	}
	switch sel.Limit.Kind {
	case sqlast.OperandNumber:
		lim, err := strconv.Atoi(sel.Limit.Text)
		if err != nil || lim < 0 {
			return false
		}
		p.limit = lim
	case sqlast.OperandParam:
		p.limitParamIdx = paramBase + sel.Limit.Ordinal
		p.hasParams = true
	default:
		return false
	}
	if sel.Offset != nil {
		switch sel.Offset.Kind {
		case sqlast.OperandNumber:
			off, err := strconv.Atoi(sel.Offset.Text)
			if err != nil || off < 0 {
				return false
			}
			p.offset = off
		case sqlast.OperandParam:
			p.offsetParamIdx = paramBase + sel.Offset.Ordinal
			p.hasParams = true
		default:
			return false
		}
	}
	if len(sel.OrderBy) < 1 || len(sel.OrderBy) > 2 {
		return false
	}
	ord0 := sel.OrderBy[0]
	if !ord0.Desc || ord0.Nulls != sqlast.WindowNullsLast || ord0.Scalar == nil {
		return false
	}
	sc := ord0.Scalar
	var a, b *sqlast.ScalarExpr
	if sc.Kind == sqlast.ScalarBinary && sc.Op == sqlast.ScalarGreatest {
		if len(sc.Whens) == 2 {
			a, b = sc.Whens[0].Result, sc.Whens[1].Result
		} else {
			a, b = sc.Left, sc.Right
		}
	} else {
		return false
	}
	if a == nil || b == nil || a.Kind != sqlast.ScalarPath || b.Kind != sqlast.ScalarPath {
		return false
	}
	n1, ok1 := simplePathKey(a.Path)
	n2, ok2 := simplePathKey(b.Path)
	if !ok1 || !ok2 {
		return false
	}
	p.ts1Col = n1
	p.ts2Col = n2
	if len(sel.OrderBy) == 2 {
		ord1 := sel.OrderBy[1]
		if ord1.Desc || ord1.Scalar != nil {
			return false
		}
		name, ok := simplePathKey(ord1.Path)
		if !ok || name != p.pkCol {
			return false
		}
		p.hasTieBreak = true
	}
	return true
}

func matchChildExistsSubquery(sub *sqlast.SelectStmt, p *complexRouterPlan, parentBase int) bool {
	if sub == nil || sub.Set != nil || sub.With != nil || sub.GroupBy != nil || sub.Having != nil || len(sub.OrderBy) > 0 {
		return false
	}
	if len(sub.From) != 1 || sub.From[0].Kind != sqlast.RelationTable || sub.Where == nil {
		return false
	}
	subBase := parentBase + sub.ParamBase
	if p.memberTable != "" && p.memberTable != sub.From[0].Name {
		return false
	}
	p.memberTable = sub.From[0].Name
	var hasScope, hasPK, hasVal bool
	var val string
	paramIdx := -1
	var subTermBuf [16]*sqlast.Expr
	for _, term := range flattenAndExprs(sub.Where, subTermBuf[:0]) {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.Subquery != nil {
				return false
			}
			col, ok := simplePathKey(term.Path)
			if !ok {
				return false
			}
			if term.RightPath != nil {
				outerCol, bound := lookupCorrKey(sub.Correlation, term.RightPath)
				if !bound {
					return false
				}
				switch {
				case col == p.scopeCol && outerCol == p.scopeCol:
					hasScope = true
				case col == p.pkCol && outerCol == p.pkCol:
					hasPK = true
				default:
					return false
				}
				continue
			}
			if p.memberKeyCol != "" && p.memberKeyCol != col {
				return false
			}
			switch term.Value.Kind {
			case sqlast.OperandString, sqlast.OperandNumber:
				p.memberKeyCol = col
				val = term.Value.Text
				paramIdx = -1
				hasVal = true
			case sqlast.OperandParam:
				p.memberKeyCol = col
				val = ""
				paramIdx = subBase + term.Value.Ordinal
				p.hasParams = true
				hasVal = true
			default:
				return false
			}

		case sqlast.ExprIsNull:
			if term.Negated {
				return false
			}
			col, ok := simplePathKey(term.Path)
			if !ok || (p.memberDelCol != "" && p.memberDelCol != col) {
				return false
			}
			p.memberDelCol = col

		default:
			return false
		}
	}
	if !hasScope || !hasPK || !hasVal {
		return false
	}
	p.memberVals = append(p.memberVals, val)
	p.memberParamIdxs = append(p.memberParamIdxs, paramIdx)
	return true
}

func matchDisjunctivePublicOr(orExpr *sqlast.Expr, p *complexRouterPlan, parentBase int) bool {
	var boolSide, exSide *sqlast.Expr
	if orExpr.Kids[0].Kind == sqlast.ExprCompare && orExpr.Kids[1].Kind == sqlast.ExprExists {
		boolSide, exSide = orExpr.Kids[0], orExpr.Kids[1]
	} else if orExpr.Kids[1].Kind == sqlast.ExprCompare && orExpr.Kids[0].Kind == sqlast.ExprExists {
		boolSide, exSide = orExpr.Kids[1], orExpr.Kids[0]
	} else {
		return false
	}
	if boolSide.Op != sqlast.OpEq || boolSide.Negated || boolSide.Value.Kind != sqlast.OperandBool || !boolSide.Value.Bool {
		return false
	}
	col, ok := simplePathKey(boolSide.Path)
	if !ok {
		return false
	}
	p.publicBoolCol = col
	return !exSide.Negated && matchChildExistsSubquery(exSide.Subquery, p, parentBase)
}

func matchCrossTableOR(orExpr *sqlast.Expr, p *complexRouterPlan, parentBase int) bool {
	var tsvSide, exSide *sqlast.Expr
	if orExpr.Kids[0].Kind == sqlast.ExprScalarTruth && orExpr.Kids[1].Kind == sqlast.ExprExists {
		tsvSide, exSide = orExpr.Kids[0], orExpr.Kids[1]
	} else if orExpr.Kids[1].Kind == sqlast.ExprScalarTruth && orExpr.Kids[0].Kind == sqlast.ExprExists {
		tsvSide, exSide = orExpr.Kids[1], orExpr.Kids[0]
	} else {
		return false
	}
	pCol, pTerm, pCfgOrd, pTermOrd, ok := matchSimpleTSQuery(tsvSide, parentBase)
	if !ok || exSide.Negated || exSide.Subquery == nil {
		return false
	}
	sub := exSide.Subquery
	subBase := parentBase + sub.ParamBase
	if len(sub.From) != 2 || sub.From[0].Kind != sqlast.RelationTable || sub.From[1].Kind != sqlast.RelationTable ||
		sub.From[1].Join != sqlast.JoinInner || sub.Where == nil {
		return false
	}
	p.parentTSVCol = pCol
	p.parentTerm = pTerm
	p.parentCfgParamIdx = pCfgOrd
	p.parentTermParamIdx = pTermOrd
	if pCfgOrd >= 0 || pTermOrd >= 0 {
		p.hasParams = true
	}
	p.memberTable = sub.From[0].Name
	p.acctTable = sub.From[1].Name

	var hasScope, hasPK, hasAcctTSV bool
	var subTermBuf [16]*sqlast.Expr
	for _, term := range flattenAndExprs(sub.Where, subTermBuf[:0]) {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.RightPath == nil {
				return false
			}
			col, ok := simplePathKey(term.Path)
			if !ok {
				return false
			}
			outerCol, bound := lookupCorrKey(sub.Correlation, term.RightPath)
			if !bound {
				return false
			}
			if col == p.scopeCol && outerCol == p.scopeCol {
				hasScope = true
			} else if col == p.pkCol && outerCol == p.pkCol {
				hasPK = true
			} else {
				return false
			}

		case sqlast.ExprIsNull:
			if term.Negated {
				return false
			}
			col, ok := simplePathKey(term.Path)
			if !ok {
				return false
			}
			p.memberDelCol = col

		case sqlast.ExprScalarTruth:
			aCol, aTerm, aCfgOrd, aTermOrd, ok := matchSimpleTSQuery(term, subBase)
			if !ok {
				return false
			}
			p.acctTSVCol = aCol
			p.acctTerm = aTerm
			p.acctCfgParamIdx = aCfgOrd
			p.acctTermParamIdx = aTermOrd
			if aCfgOrd >= 0 || aTermOrd >= 0 {
				p.hasParams = true
			}
			hasAcctTSV = true

		default:
			return false
		}
	}
	// Derive join key column between memberTable (From[0]) and acctTable (From[1]) from ON clause.
	if sub.From[1].On != nil && sub.From[1].On.Expr != nil {
		var onTermBuf [8]*sqlast.Expr
		for _, ot := range flattenAndExprs(sub.From[1].On.Expr, onTermBuf[:0]) {
			if ot.Kind != sqlast.ExprCompare || ot.Op != sqlast.OpEq || ot.RightPath == nil {
				return false
			}
			c0, ok0 := simplePathKey(ot.Path)
			c1, ok1 := simplePathKey(ot.RightPath)
			if !ok0 || !ok1 || c0 != c1 {
				return false
			}
			if c0 != p.scopeCol {
				p.memberKeyCol = c0
				p.acctKeyCol = c1
			}
		}
	}
	return hasScope && hasPK && hasAcctTSV && p.memberKeyCol != ""
}

func matchMaterializedCTELateralPlan(sel *sqlast.SelectStmt) (complexRouterPlan, bool) {
	p := newComplexRouterPlan()
	if sel.With.Recursive || len(sel.With.CTEs) != 1 || len(sel.From) != 2 || len(sel.Columns) != 2 {
		return p, false
	}
	cte := &sel.With.CTEs[0]
	if cte.Materialization != sqlast.CTEMaterialized || cte.Query == nil || sel.From[0].Name != cte.Name {
		return p, false
	}
	lat := &sel.From[1]
	if lat.Join != sqlast.JoinInner || lat.Kind != sqlast.RelationDerived || lat.Lateral == nil || lat.Query == nil {
		return p, false
	}
	if lat.On == nil || lat.On.Expr == nil || lat.On.Expr.Kind != sqlast.ExprConstant || !lat.On.Expr.Value.Bool {
		return p, false
	}
	innerCTE := cte.Query
	if len(innerCTE.From) != 1 || innerCTE.From[0].Kind != sqlast.RelationTable || innerCTE.Where == nil {
		return p, false
	}
	p.parentTable = innerCTE.From[0].Name
	if sel.Columns[0].Path == nil || sel.Columns[1].Path == nil {
		return p, false
	}
	pkCol, ok0 := simplePathKey(sel.Columns[0].Path)
	mkCol, ok1 := simplePathKey(sel.Columns[1].Path)
	if !ok0 || !ok1 {
		return p, false
	}
	p.pkCol = pkCol
	p.memberKeyCol = mkCol
	cteBase := sel.ParamBase + innerCTE.ParamBase
	if !matchGreatestOrderLimit(innerCTE, &p, cteBase) {
		return p, false
	}
	var hasExists bool
	var cteTermBuf [16]*sqlast.Expr
	for _, term := range flattenAndExprs(innerCTE.Where, cteTermBuf[:0]) {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.RightPath != nil {
				return p, false
			}
			col, ok := simplePathKey(term.Path)
			if !ok || p.scopeCol != "" {
				return p, false
			}
			switch term.Value.Kind {
			case sqlast.OperandNumber, sqlast.OperandString:
				p.scopeCol = col
				p.scopeVal = term.Value.Text
			case sqlast.OperandParam:
				p.scopeCol = col
				p.scopeParamIdx = cteBase + term.Value.Ordinal
				p.hasParams = true
			default:
				return p, false
			}
		case sqlast.ExprIsNull:
			if term.Negated {
				return p, false
			}
			col, ok := simplePathKey(term.Path)
			if !ok {
				return p, false
			}
			p.delCol = col
		case sqlast.ExprExists:
			if term.Negated || hasExists || !matchChildExistsSubquery(term.Subquery, &p, cteBase) {
				return p, false
			}
			hasExists = true
		default:
			return p, false
		}
	}
	// Verify lateral subquery selects ORDER BY memberKeyCol ASC LIMIT 1 from memberTable.
	lq := lat.Query
	latBase := sel.ParamBase + lq.ParamBase
	if len(lq.From) != 1 || lq.From[0].Name != p.memberTable || len(lq.OrderBy) != 1 || lq.OrderBy[0].Desc || lq.Limit == nil {
		return p, false
	}
	switch lq.Limit.Kind {
	case sqlast.OperandNumber:
		if lq.Limit.Text != "1" {
			return p, false
		}
	case sqlast.OperandParam:
		p.latLimitParamIdx = latBase + lq.Limit.Ordinal
		p.hasParams = true
	default:
		return p, false
	}
	okOrd, ok := simplePathKey(lq.OrderBy[0].Path)
	if !ok || okOrd != p.memberKeyCol || p.scopeCol == "" || !hasExists {
		return p, false
	}
	p.kind = complexKindMaterializedCTELateral
	p.outHeaders = []string{pkCol, mkCol}
	if !p.hasParams {
		p.populateMemberKeys()
	}
	p.eligible = true
	return p, true
}

func matchSimpleTSQuery(term *sqlast.Expr, paramBase int) (col, lexeme string, cfgParam, termParam int, ok bool) {
	cfgParam, termParam = -1, -1
	if term == nil || term.Kind != sqlast.ExprScalarTruth || term.Negated || term.ScalarLeft == nil {
		return "", "", -1, -1, false
	}
	bin := unwrapScalarCast(term.ScalarLeft)
	if bin == nil || bin.Kind != sqlast.ScalarBinary || bin.Op != sqlast.ScalarTSMatch || bin.Left == nil || bin.Right == nil {
		return "", "", -1, -1, false
	}
	left := unwrapScalarCast(bin.Left)
	if left == nil || left.Kind != sqlast.ScalarPath {
		return "", "", -1, -1, false
	}
	c, ok := simplePathKey(left.Path)
	if !ok {
		return "", "", -1, -1, false
	}
	fn := unwrapScalarCast(bin.Right)
	if fn == nil || fn.Kind != sqlast.ScalarFunc || !strings.EqualFold(fn.Value.Text, "to_tsquery") || len(fn.Whens) != 2 {
		return "", "", -1, -1, false
	}
	cfg := unwrapScalarCast(fn.Whens[0].Result)
	arg := unwrapScalarCast(fn.Whens[1].Result)
	if cfg == nil || arg == nil || cfg.Kind != sqlast.ScalarLiteral || arg.Kind != sqlast.ScalarLiteral {
		return "", "", -1, -1, false
	}
	switch cfg.Value.Kind {
	case sqlast.OperandString:
		if !strings.EqualFold(cfg.Value.Text, "simple") {
			return "", "", -1, -1, false
		}
	case sqlast.OperandParam:
		cfgParam = paramBase + cfg.Value.Ordinal
	default:
		return "", "", -1, -1, false
	}
	switch arg.Value.Kind {
	case sqlast.OperandString:
		tok := lowerASCIIOwned(strings.TrimSpace(arg.Value.Text))
		if tok == "" || strings.ContainsAny(tok, "&|!<>()*:' ") {
			return "", "", -1, -1, false
		}
		lexeme = tok
	case sqlast.OperandParam:
		termParam = paramBase + arg.Value.Ordinal
	default:
		return "", "", -1, -1, false
	}
	return c, lexeme, cfgParam, termParam, true
}

func matchDriverIsNotTrue(term *sqlast.Expr) (string, bool) {
	if term == nil || term.Kind != sqlast.ExprScalarTruth || !term.Negated || term.ScalarLeft == nil {
		return "", false
	}
	sc := term.ScalarLeft
	if sc.Kind != sqlast.ScalarCase || len(sc.Whens) != 1 || sc.Else == nil {
		return "", false
	}
	arm := sc.Whens[0]
	if arm.Predicate == nil || arm.Predicate.Kind != sqlast.ExprScalarTruth || arm.Predicate.Negated || arm.Predicate.ScalarLeft == nil {
		return "", false
	}
	if arm.Predicate.ScalarLeft.Kind != sqlast.ScalarPath {
		return "", false
	}
	if arm.Result == nil || arm.Result.Kind != sqlast.ScalarLiteral || !arm.Result.Value.Bool {
		return "", false
	}
	if sc.Else.Kind != sqlast.ScalarLiteral || sc.Else.Value.Bool {
		return "", false
	}
	return simplePathKey(arm.Predicate.ScalarLeft.Path)
}

func parseFlatJSONObject(raw string) ([]complexKV, bool) {
	var dec complexSpanKVDecoder
	if err := vibejson.Unmarshal(byteview.Bytes(raw), &dec); err != nil {
		return nil, false
	}
	if len(dec.spans) == 0 {
		return nil, true
	}
	arena := string(dec.arena)
	out := make([]complexKV, len(dec.spans))
	for i, sp := range dec.spans {
		out[i] = complexKV{
			key: arena[sp.kOff : sp.kOff+sp.kLen],
			val: arena[sp.vOff : sp.vOff+sp.vLen],
		}
	}
	return out, true
}

func flattenAndExprs(e *sqlast.Expr, dst []*sqlast.Expr) []*sqlast.Expr {
	if e == nil {
		return dst
	}
	if e.Kind == sqlast.ExprAnd {
		for _, k := range e.Kids {
			dst = flattenAndExprs(k, dst)
		}
		return dst
	}
	return append(dst, e)
}

func simplePathKey(p *sqlast.PathExpr) (string, bool) {
	if p == nil || len(p.Segments) != 1 || p.Segments[0].IsIndex || p.Segments[0].Key == "" {
		return "", false
	}
	return p.Segments[0].Key, true
}

func lookupCorrKey(spec *sqlast.CorrelationSpec, rp *sqlast.PathExpr) (string, bool) {
	if spec == nil || rp == nil {
		return "", false
	}
	for _, ref := range spec.References {
		if ref.Path == rp && ref.Binding >= 0 && ref.Binding < len(spec.Bindings) {
			b := spec.Bindings[ref.Binding]
			if b.Depth == 1 && b.Source == 0 && len(b.Segments) == 1 && !b.Segments[0].IsIndex && b.Segments[0].Key != "" {
				return b.Segments[0].Key, true
			}
			return "", false
		}
	}
	return "", false
}
