package sql

// Check the execution rules while the parser can still report positions
// in the original SQL text.
func (p *Parser) validate() error {
	if err := p.validateJoins(); err != nil {
		return err
	}
	if err := p.validateDistinctOnOrder(); err != nil {
		return err
	}
	if err := p.validateDistinctOrder(); err != nil {
		return err
	}
	grouped := len(p.out.GroupBy) > 0 || len(p.out.GroupByScalarExprs()) > 0
	_, hasAggregate := p.out.Having.dependencyKinds()
	for i := range p.out.OrderBy {
		if hasAggregate {
			break
		}
		_, hasAggregate = p.out.OrderBy[i].Scalar.dependencyKinds()
	}
	firstProjection := -1
	for i := range p.out.Columns {
		column := &p.out.Columns[i]
		if column.Window != nil {
			continue
		}
		hasPath, aggregate := column.Agg == AggNone, column.Agg != AggNone
		if column.Scalar != nil {
			hasPath, aggregate = column.Scalar.dependencyKinds()
		}
		if hasPath && firstProjection < 0 {
			firstProjection = i
		}
		hasAggregate = hasAggregate || aggregate
	}
	if grouped {
		for i := range p.out.Columns {
			column := &p.out.Columns[i]
			if column.Scalar != nil {
				if path := p.firstUngroupedScalarPath(column.Scalar); path != nil {
					return p.errfAt(path.Pos,
						"scalar expression reads path %q, which is not a GROUP BY key",
						path.Spec())
				}
				continue
			}
			if column.Window != nil || column.Agg != AggNone {
				continue
			}
			if !p.isGroupKey(column.Path) {
				return p.errfAt(column.Path.Pos,
					"projected path %q is not a GROUP BY key: with GROUP BY, one row stands for many, so every projection must be a key or an aggregate",
					column.Path.Spec())
			}
		}
	} else if hasAggregate && firstProjection >= 0 {
		col := &p.out.Columns[firstProjection]
		path, pos := col.Path, col.Pos
		if path == nil && col.Scalar != nil {
			if scalarPath := p.firstUngroupedScalarPath(col.Scalar); scalarPath != nil {
				path, pos = scalarPath, scalarPath.Pos
			}
		}
		return p.errfAt(pos,
			"column %q must appear in the GROUP BY clause or be used in an aggregate function",
			p.ungroupedColumnName(path))
	}
	if err := p.validateWindows(grouped, hasAggregate); err != nil {
		return err
	}
	if err := p.validateOrder(grouped, hasAggregate); err != nil {
		return err
	}
	if err := p.validateHaving(grouped, hasAggregate); err != nil {
		return err
	}
	return p.validateLocking(grouped, hasAggregate)
}

func (p *Parser) validateLocking(grouped, hasAggregate bool) error {
	if p.out.LockMode == RowLockNone {
		return nil
	}
	var reason string
	switch {
	case p.out.Distinct || len(p.out.DistinctOnExprs()) > 0:
		reason = "FOR UPDATE/SHARE is not allowed with DISTINCT clause"
	case grouped:
		reason = "FOR UPDATE/SHARE is not allowed with GROUP BY clause"
	case hasAggregate:
		reason = "FOR UPDATE/SHARE is not allowed with aggregate functions"
	case p.out.Having != nil:
		reason = "FOR UPDATE/SHARE is not allowed with HAVING clause"
	case p.hasWindowColumns():
		reason = "FOR UPDATE/SHARE is not allowed with window functions"
	case len(p.out.From) == 0:
		reason = "FOR UPDATE/SHARE requires a FROM clause"
	}
	if reason != "" {
		return newFeatureNotSupportedError(p.lx.src, p.lockPos, reason)
	}
	for _, target := range p.out.LockTables() {
		matched := false
		for i := range p.out.From {
			if p.out.From[i].Alias == target || p.out.From[i].Name == target {
				matched = true
				break
			}
		}
		if !matched {
			return p.errfAt(p.lockPos, "relation %q in FOR UPDATE/SHARE OF clause not found in FROM clause", target)
		}
	}
	return nil
}

func (e *ScalarExpr) dependencyKinds() (path, aggregate bool) {
	if e == nil {
		return false, false
	}
	switch e.Kind {
	case ScalarPath:
		path = true
	case ScalarAggregate:
		// Aggregate arguments and ORDER BY keys inside Whens operate on
		// pre-grouped input rows, not post-GROUP BY output columns.
		return false, true
	case ScalarFunc:
		if e.Value.Text == groupingFuncSentinel {
			return false, true
		}
	}
	lp, la := e.Left.dependencyKinds()
	rp, ra := e.Right.dependencyKinds()
	ep, ea := e.Else.dependencyKinds()
	path, aggregate = path || lp || rp || ep, aggregate || la || ra || ea
	for i := range e.Whens {
		arm := &e.Whens[i]
		mp, ma := arm.Match.dependencyKinds()
		vp, va := arm.Result.dependencyKinds()
		pp, pa := arm.Predicate.dependencyKinds()
		path = path || mp || vp || pp
		aggregate = aggregate || ma || va || pa
	}
	return path, aggregate
}

func (e *Expr) dependencyKinds() (path, aggregate bool) {
	if e == nil {
		return false, false
	}
	lp, la := e.ScalarLeft.dependencyKinds()
	rp, ra := e.ScalarRight.dependencyKinds()
	path = lp || rp || e.RightPath != nil || (e.Path != nil && e.Agg == AggNone)
	aggregate = la || ra || e.Agg != AggNone
	for _, kid := range e.Kids {
		p, a := kid.dependencyKinds()
		path, aggregate = path || p, aggregate || a
	}
	return path, aggregate
}

type exprWalkMode uint8

const (
	exprWalkUngrouped exprWalkMode = iota
	exprWalkJoin
	exprWalkGrouping
	exprWalkMutation
)

type exprChecker struct {
	p            *Parser
	mode         exprWalkMode
	limit        int
	insertValues bool
	union        []groupingKey
	badPath      *PathExpr
}

func (c *exprChecker) scalar(expr *ScalarExpr) error {
	if expr == nil {
		return nil
	}
	switch c.mode {
	case exprWalkUngrouped:
		if c.badPath != nil || c.p.isGroupScalar(expr) {
			return nil
		}
		if expr.Kind == ScalarSubquery {
			sub := expr.Subquery()
			if sub != nil && sub.Correlation != nil {
				for i := range sub.Correlation.Bindings {
					b := &sub.Correlation.Bindings[i]
					if b.Depth != 1 {
						continue
					}
					candidate := PathExpr{Source: b.Source, Segments: b.Segments, Pos: b.Pos}
					if !c.p.isGroupKey(&candidate) {
						c.badPath = &candidate
						return nil
					}
				}
			}
			return nil
		}
		if expr.Kind == ScalarAggregate || isGroupingFunc(expr) {
			return nil
		}
		if expr.Kind == ScalarPath && !c.p.isGroupKey(expr.Path) {
			c.badPath = expr.Path
			return nil
		}
	case exprWalkJoin:
		if expr.Path != nil && !c.p.isCorrelationReference(expr.Path) && expr.Path.Source > c.limit {
			return c.p.errfAt(expr.Path.Pos, "ON references %q, which this statement joins later", c.p.out.From[expr.Path.Source].Alias)
		}
	case exprWalkGrouping:
		if isGroupingFunc(expr) {
			for i := range expr.Whens {
				if !c.p.isGroupingArgValid(expr.Whens[i].Result, c.union) {
					return c.p.errAt(expr.Whens[i].Pos, "arguments to GROUPING must be grouping expressions of the associated query level")
				}
			}
			return nil
		}
		if expr.Kind == ScalarAggregate {
			return nil
		}
	case exprWalkMutation:
		if c.insertValues {
			switch expr.Kind {
			case ScalarPath:
				return c.p.errAt(expr.Pos, "column references are not allowed in INSERT VALUES")
			case ScalarAggregate:
				return c.p.errAt(expr.Pos, "aggregate functions are not allowed in INSERT VALUES")
			case ScalarScore:
				return c.p.errAt(expr.Pos, "SCORE() is not allowed in INSERT VALUES")
			}
		} else if expr.Kind == ScalarAggregate {
			return newFeatureNotSupportedError(c.p.lx.src, expr.Pos, "an aggregate is not allowed in UPDATE SET because the expression is evaluated once per input row")
		}
	}
	if err := c.scalar(expr.Left); err != nil {
		return err
	}
	if err := c.scalar(expr.Right); err != nil {
		return err
	}
	if err := c.scalar(expr.Else); err != nil {
		return err
	}
	for i := range expr.Whens {
		arm := &expr.Whens[i]
		if err := c.expr(arm.Predicate); err != nil {
			return err
		}
		if err := c.scalar(arm.Match); err != nil {
			return err
		}
		if err := c.scalar(arm.Result); err != nil {
			return err
		}
	}
	return nil
}

func (c *exprChecker) expr(e *Expr) error {
	if e == nil {
		return nil
	}
	switch c.mode {
	case exprWalkUngrouped:
		if c.badPath != nil {
			return nil
		}
		if e.Agg == AggNone && e.Path != nil && !c.p.isGroupKey(e.Path) {
			c.badPath = e.Path
			return nil
		}
		if e.RightPath != nil && !c.p.isGroupKey(e.RightPath) {
			c.badPath = e.RightPath
			return nil
		}
	case exprWalkJoin:
		if e.Subquery != nil || e.Kind == ExprExists {
			return newFeatureNotSupportedError(c.p.lx.src, e.Pos, joinOnPredicateSubqueryUnsupported)
		}
		if e.Path != nil && !c.p.isCorrelationReference(e.Path) && e.Path.Source > c.limit {
			return c.p.errfAt(e.Path.Pos, "ON references %q, which this statement joins later", c.p.out.From[e.Path.Source].Alias)
		}
		if e.RightPath != nil && !c.p.isCorrelationReference(e.RightPath) && e.RightPath.Source > c.limit {
			return c.p.errfAt(e.RightPath.Pos, "ON references %q, which this statement joins later", c.p.out.From[e.RightPath.Source].Alias)
		}
	case exprWalkMutation:
		if e.Subquery != nil {
			msg := "subqueries are not supported in UPDATE SET expressions; compute the value before the mutation"
			if c.insertValues {
				msg = "subqueries are not supported in INSERT VALUES; compute the value before the mutation"
			}
			return newFeatureNotSupportedError(c.p.lx.src, e.Pos, msg)
		}
		if e.Agg != AggNone {
			if c.insertValues {
				return c.p.errAt(e.Pos, "aggregate functions are not allowed in INSERT VALUES")
			}
			return newFeatureNotSupportedError(c.p.lx.src, e.Pos, "an aggregate is not allowed in UPDATE SET because the expression is evaluated once per input row")
		}
		if c.insertValues && (e.Path != nil || e.RightPath != nil) {
			return c.p.errAt(e.Pos, "column references are not allowed in INSERT VALUES")
		}
	}
	if err := c.scalar(e.ScalarLeft); err != nil {
		return err
	}
	if err := c.scalar(e.ScalarRight); err != nil {
		return err
	}
	for _, kid := range e.Kids {
		if err := c.expr(kid); err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) firstUngroupedScalarPath(expr *ScalarExpr) *PathExpr {
	c := exprChecker{p: p, mode: exprWalkUngrouped}
	_ = c.scalar(expr)
	return c.badPath
}

func (p *Parser) firstUngroupedPredicatePath(expr *Expr) *PathExpr {
	c := exprChecker{p: p, mode: exprWalkUngrouped}
	_ = c.expr(expr)
	return c.badPath
}

func (p *Parser) validateWindows(grouped, hasAggregate bool) error {
	for i := range p.out.Windows {
		if err := p.validateWindowSpecPaths(
			&p.out.Windows[i].Spec, grouped, hasAggregate,
		); err != nil {
			return err
		}
	}
	for i := range p.out.Columns {
		window := p.out.Columns[i].Window
		if window == nil {
			continue
		}
		if err := p.validateWindowPath(
			window.Argument, "window function argument", grouped, hasAggregate,
		); err != nil {
			return err
		}
		if err := p.validateWindowScalar(
			window.ArgumentScalar, "window function argument", grouped, hasAggregate,
		); err != nil {
			return err
		}
		if err := p.validateWindowSpecPaths(&window.Spec, grouped, hasAggregate); err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) validateWindowSpecPaths(
	spec *WindowSpec,
	grouped, hasAggregate bool,
) error {
	for i, path := range spec.PartitionBy {
		if i < len(spec.PartitionScalars) && spec.PartitionScalars[i] != nil {
			if err := p.validateWindowScalar(spec.PartitionScalars[i], "PARTITION BY", grouped, hasAggregate); err != nil {
				return err
			}
			continue
		}
		if err := p.validateWindowPath(path, "PARTITION BY", grouped, hasAggregate); err != nil {
			return err
		}
	}
	for i := range spec.OrderBy {
		if spec.OrderBy[i].Scalar != nil {
			if err := p.validateWindowScalar(
				spec.OrderBy[i].Scalar, "window ORDER BY", grouped, hasAggregate,
			); err != nil {
				return err
			}
			continue
		}
		if err := p.validateWindowPath(
			spec.OrderBy[i].Path, "window ORDER BY", grouped, hasAggregate,
		); err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) validateWindowScalar(
	sc *ScalarExpr,
	clause string,
	grouped, hasAggregate bool,
) error {
	if sc == nil || (!grouped && !hasAggregate) {
		return nil
	}
	if path := p.firstUngroupedScalarPath(sc); path != nil {
		return p.validateWindowPath(path, clause, grouped, hasAggregate)
	}
	return nil
}

func (p *Parser) validateWindowPath(
	path *PathExpr,
	clause string,
	grouped, hasAggregate bool,
) error {
	if path == nil || !grouped && !hasAggregate {
		return nil
	}
	if grouped && p.isGroupKey(path) {
		return nil
	}
	if hasAggregate && !grouped {
		return p.errfAt(path.Pos,
			"%s path %q is unavailable after an aggregate without GROUP BY",
			clause, path.Spec())
	}
	return p.errfAt(path.Pos,
		"%s path %q is not a GROUP BY key and is unavailable to the window stage",
		clause, path.Spec())
}

func (p *Parser) validateJoinExpr(expr *Expr, limit int) error {
	c := exprChecker{p: p, mode: exprWalkJoin, limit: limit}
	return c.expr(expr)
}

func (p *Parser) validateJoins() error {
	for i := 1; i < len(p.out.From); i++ {
		ref := &p.out.From[i]
		condition := ref.On
		if ref.Join == JoinCross {
			if condition != nil {
				return p.errAt(ref.Pos, "CROSS JOIN must not carry a condition")
			}
			continue
		}
		if condition == nil {
			return p.errAt(ref.Pos, "JOIN requires ON or USING")
		}
		if condition.Using {
			for _, key := range condition.Keys {
				if len(key.Left.Segments) == 0 || len(key.Right.Segments) == 0 {
					return p.errAt(key.Pos, "a join key must be a field path")
				}
			}
			continue
		}
		if condition.Expr == nil {
			return p.errAt(condition.Pos, "ON requires a predicate")
		}
		if err := p.validateJoinExpr(condition.Expr, i); err != nil {
			return err
		}
		base := len(p.joinKeyScratch)
		var singleTerm [1]*Expr
		var terms []*Expr
		if condition.Expr.Kind == ExprAnd {
			terms = condition.Expr.Kids
		} else {
			singleTerm[0] = condition.Expr
			terms = singleTerm[:]
		}
		keyTerms := 0
		for _, term := range terms {
			if term.Kind != ExprCompare || term.Op != OpEq ||
				term.Path == nil || term.RightPath == nil ||
				p.isCorrelationReference(term.Path) || p.isCorrelationReference(term.RightPath) {
				continue
			}
			left, right := term.Path, term.RightPath
			if left.Source == i && right.Source < i {
				left, right = right, left
			}
			if left.Source >= i || right.Source != i {
				continue
			}
			if len(left.Segments) == 0 || len(right.Segments) == 0 {
				return p.errAt(term.Pos, "a join key must be a field path, not a whole document")
			}
			p.joinKeyScratch = append(p.joinKeyScratch, JoinKeyCond{
				Left: left, Right: right, Pos: term.Pos,
			})
			keyTerms++
		}
		keys := p.joinKeyScratch[base:]
		if len(keys) != 0 {
			run := p.keys.allocDirty(len(keys))
			copy(run, keys)
			condition.Keys = run
			condition.Left, condition.Right = run[0].Left, run[0].Right
		}
		p.joinKeyScratch = p.joinKeyScratch[:base]
		condition.Residual = keyTerms != len(terms)
	}
	return nil
}

func (p *Parser) validateOrder(grouped, hasAggregate bool) error {
	if len(p.out.OrderBy) == 0 {
		return nil
	}
	if grouped {
		for i := range p.out.OrderBy {
			term := &p.out.OrderBy[i]
			if term.Output != 0 {
				continue
			}
			if term.Scalar != nil {
				if path := p.firstUngroupedScalarPath(term.Scalar); path != nil {
					return p.errfAt(path.Pos,
						"ORDER BY expression reads path %q, which is not a GROUP BY key", path.Spec())
				}
				continue
			}
			if !p.isGroupKey(term.Path) {
				return p.errfAt(term.Pos,
					"column %q must appear in the GROUP BY clause or be used in an aggregate function",
					p.ungroupedColumnName(term.Path))
			}
		}
		return nil
	}
	if hasAggregate {
		for i := range p.out.OrderBy {
			if scalar := p.out.OrderBy[i].Scalar; scalar != nil {
				if hasPath, _ := scalar.dependencyKinds(); !hasPath {
					continue
				}
			}
			if p.out.OrderBy[i].Output == 0 {
				// query's compiler silently drops ORDER BY for a single-row
				// aggregate result. A window output may legitimately supply
				// multiple post-aggregate rows only when it is named by Output;
				// every ordinary path remains unavailable here.
				return p.errAt(p.out.OrderBy[i].Pos,
					"ORDER BY has no effect on an aggregate without GROUP BY, which returns exactly one row")
			}
		}
		return nil
	}
	return nil
}

func (p *Parser) ungroupedColumnName(path *PathExpr) string {
	if path == nil {
		return ""
	}
	spec := path.Spec()
	if path.Source >= 0 && path.Source < len(p.out.From) {
		rel := p.out.From[path.Source].Alias
		if rel == "" {
			rel = p.out.From[path.Source].Name
		}
		if rel != "" {
			return rel + "." + spec
		}
	}
	return spec
}

func (p *Parser) validateHaving(grouped, hasAggregate bool) error {
	if p.out.Having == nil {
		return nil
	}
	return p.bindHavingMode(p.out.Having, grouped || hasAggregate)
}

func (p *Parser) bindHavingMode(e *Expr, hasGroup bool) error {
	if e.Subquery != nil || e.Kind == ExprExists {
		return p.errAt(e.Pos, "subqueries are not supported in HAVING; put the uncorrelated condition in WHERE")
	}
	switch e.Kind {
	case ExprAnd, ExprOr, ExprNot:
		for _, kid := range e.Kids {
			if err := p.bindHavingMode(kid, hasGroup); err != nil {
				return err
			}
		}
		return nil
	case ExprScalarCompare, ExprScalarIsNull, ExprScalarTruth:
		return p.checkHavingScalarsMode(e, hasGroup)
	case ExprLike:
		if e.ScalarLeft != nil || e.ScalarRight != nil {
			return p.checkHavingScalarsMode(e, hasGroup)
		}
	case ExprArrayQuant:
		if hasGroup && e.ScalarLeft != nil {
			if err := p.checkHavingScalarsMode(e, true); err != nil {
				return err
			}
			if e.Path != nil && !p.isGroupKey(e.Path) {
				return p.errfAt(e.Pos,
					"HAVING tests %q, which is neither an aggregate nor a GROUP BY key: a condition on a single row's value belongs in WHERE",
					e.Path.Spec())
			}
			return nil
		}
	}
	if !hasGroup {
		if e.Path != nil {
			return p.errfAt(e.Pos,
				"column %q must appear in the GROUP BY clause or be used in an aggregate function",
				p.ungroupedColumnName(e.Path))
		}
		return nil
	}
	if e.Agg != AggNone {
		e.Column = p.aggregateColumn(e.Agg, e.Path)
		return nil
	}
	if !p.isGroupKey(e.Path) {
		return p.errfAt(e.Pos,
			"HAVING tests %q, which is neither an aggregate nor a GROUP BY key: a condition on a single row's value belongs in WHERE",
			e.Path.Spec())
	}
	e.Column = p.projectionColumn(e.Path)
	return nil
}

func (p *Parser) checkHavingScalarsMode(e *Expr, hasGroup bool) error {
	for _, sc := range [2]*ScalarExpr{e.ScalarLeft, e.ScalarRight} {
		if path := p.firstUngroupedScalarPath(sc); path != nil {
			if !hasGroup {
				return p.errfAt(path.Pos,
					"column %q must appear in the GROUP BY clause or be used in an aggregate function",
					p.ungroupedColumnName(path))
			}
			return p.errfAt(path.Pos,
				"HAVING scalar expression reads path %q, which is not a GROUP BY key",
				path.Spec())
		}
	}
	return nil
}

// isGroupKey reports whether path is one of the GROUP BY keys.
func (p *Parser) isGroupKey(path *PathExpr) bool {
	for _, key := range p.out.GroupBy {
		if p.sameResolvedPath(key, path) {
			return true
		}
	}
	return false
}

// isGroupScalar reports whether expr structurally matches one of the
// GROUP BY scalar expressions.
func (p *Parser) isGroupScalar(expr *ScalarExpr) bool {
	for _, key := range p.out.GroupByScalarExprs() {
		if SameScalarExpr(key, expr) {
			return true
		}
	}
	return false
}

// aggregateColumn answers the output column computing agg over path, or -1.
func (p *Parser) aggregateColumn(agg AggKind, path *PathExpr) int {
	for i := range p.out.Columns {
		column := &p.out.Columns[i]
		if column.Agg != agg {
			continue
		}
		if column.Path == nil || path == nil {
			if column.Path == path {
				return i // COUNT(*) on both sides
			}
			continue
		}
		if p.sameResolvedPath(column.Path, path) {
			return i
		}
	}
	return -1
}

// projectionColumn answers the output column projecting path, or -1 when the
// statement groups by a key it does not project.
func (p *Parser) projectionColumn(path *PathExpr) int {
	for i := range p.out.Columns {
		if p.out.Columns[i].Agg == AggNone && p.sameResolvedPath(p.out.Columns[i].Path, path) {
			return i
		}
	}
	return -1
}

// validateDistinctOnOrder applies PostgreSQL's rule that the DISTINCT ON keys
// must match the leftmost ORDER BY terms, in any order among themselves: no
// key may follow an ORDER BY term that is not a key, and a key absent from
// ORDER BY is allowed only when every ORDER BY term is a key (the missing keys
// then extend the sort).
func (p *Parser) validateDistinctOnOrder() error {
	keys := p.out.DistinctOnExprs()
	if len(keys) == 0 || len(p.out.OrderBy) == 0 {
		return nil
	}
	skipped := false
	matched := 0
	var seen [maxClauseItems]bool
	for i := range p.out.OrderBy {
		term := &p.out.OrderBy[i]
		k := p.out.distinctOnKeyOf(term, keys)
		if k < 0 {
			skipped = true
			continue
		}
		if skipped {
			return p.errfAt(keys[k].Pos, "SELECT DISTINCT ON expressions must match initial ORDER BY expressions")
		}
		if k < len(seen) && !seen[k] {
			seen[k] = true
			matched++
		}
	}
	if skipped && matched < len(keys) {
		return p.errfAt(keys[0].Pos, "SELECT DISTINCT ON expressions must match initial ORDER BY expressions")
	}
	// Keys absent from ORDER BY extend the sort, as in PostgreSQL, so each
	// DISTINCT ON group is contiguous and the output follows the keys.
	for k, key := range keys {
		if k < len(seen) && seen[k] {
			continue
		}
		term := OrderTerm{Pos: key.Pos}
		if key.Kind == ScalarPath && key.Path != nil {
			term.Path = key.Path
		} else {
			term.Scalar = key
		}
		p.out.OrderBy = append(p.out.OrderBy, term)
	}
	return nil
}

// distinctOnKeyOf answers the index of the DISTINCT ON key an ORDER BY term
// sorts by, or -1.
func (s *SelectStmt) distinctOnKeyOf(term *OrderTerm, keys []*ScalarExpr) int {
	var path *PathExpr
	var scalar *ScalarExpr
	switch {
	case term.Output > 0 && term.Output <= len(s.Columns):
		column := &s.Columns[term.Output-1]
		path, scalar = column.Path, column.Scalar
	case term.Scalar != nil:
		scalar = term.Scalar
	default:
		path = term.Path
	}
	for k, key := range keys {
		if scalar != nil && SameScalarExpr(scalar, key) {
			return k
		}
		if key.Kind == ScalarPath && key.Path != nil {
			if (path != nil && path.sameSpec(key.Path)) ||
				(scalar != nil && scalar.Kind == ScalarPath && scalar.Path.sameSpec(key.Path)) {
				return k
			}
		}
	}
	// A key naming an output column by its alias resolves like ORDER BY does.
	if term.Output > 0 {
		for k, key := range keys {
			if key.Kind == ScalarPath && key.Path != nil && len(key.Path.Segments) == 1 &&
				s.Columns[term.Output-1].Alias == key.Path.Segments[0].Key {
				return k
			}
		}
	}
	return -1
}

// validateDistinctOrder applies PostgreSQL's rule that with SELECT DISTINCT
// every ORDER BY expression must appear in the select list; otherwise the
// sort would read a value the deduplication discarded.
func (p *Parser) validateDistinctOrder() error {
	if !p.out.Distinct || p.out.Set != nil {
		return nil
	}
	for i := range p.out.OrderBy {
		term := &p.out.OrderBy[i]
		if term.Output > 0 || p.orderTermInSelectList(term) {
			continue
		}
		return p.errfAt(term.Pos, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
	}
	return nil
}

func (p *Parser) orderTermInSelectList(term *OrderTerm) bool {
	if term.Scalar != nil && term.Scalar.Kind == ScalarAggregate &&
		len(term.Scalar.Whens) == 0 && term.Scalar.Value.Text == "" {
		// A plain aggregate sort key matches the same aggregate output.
		for i := range p.out.Columns {
			column := &p.out.Columns[i]
			if column.Agg != term.Scalar.Agg || column.Window != nil || column.Scalar != nil ||
				column.AggDistinct != term.Scalar.TypedConstant ||
				column.AggFilter != nil || column.AggSeparator != "" || len(column.AggOrder) != 0 {
				continue
			}
			if column.Path.sameSpec(term.Scalar.Path) {
				return true
			}
		}
		return false
	}
	for i := range p.out.Columns {
		column := &p.out.Columns[i]
		if column.Agg != AggNone || column.Window != nil {
			continue
		}
		switch {
		case term.Scalar != nil && column.Scalar != nil:
			if SameScalarExpr(term.Scalar, column.Scalar) {
				return true
			}
		case term.Scalar != nil && term.Scalar.Kind == ScalarPath && column.Path != nil:
			if term.Scalar.Path.sameSpec(column.Path) {
				return true
			}
		case term.Path != nil && column.Path != nil:
			if term.Path.sameSpec(column.Path) ||
				len(column.Path.Segments) == 0 && column.Path.Source == term.Path.Source {
				return true
			}
		case term.Path != nil && column.Path == nil && column.Scalar == nil:
			return true // a whole-document or star projection carries every field
		}
	}
	return false
}
