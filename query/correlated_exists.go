package query

import (
	"fmt"
	"math"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// statementCorrelatedKey is one top-level child equality proved to consume one
// exact correlation occurrence. Execution uses markKeys and never revisits the
// parser tree.
type statementCorrelatedKey struct {
	outer       *sqlast.PathExpr
	inner       *sqlast.PathExpr
	binding     int
	operatorPos int
	pos         int
	outerFirst  bool
	domain      SQLPathDomain
}

// SQLPathDomain is a trusted catalog proof for one declared SQL column's live
// scalar domain. Missing and null remain neutral; Unknown retains a full scan.
type SQLPathDomain uint8

const (
	SQLPathDomainUnknown SQLPathDomain = iota
	SQLPathDomainBoolean
	SQLPathDomainNumeric
	SQLPathDomainText
)

// ProveSQLPathComparisonDomains installs catalog-authenticated domain proofs
// for single-key decorrelated EXISTS/NOT EXISTS comparisons. resolve is used
// only during this call; neither it nor any source/schema object is retained.
func (s *Statement) ProveSQLPathComparisonDomains(
	resolve func(collection, pointer string) SQLPathDomain,
) {
	if s == nil || resolve == nil {
		return
	}
	s.proveJoinDomains(resolve)
	if s.nested == nil {
		return
	}
	joinSlot := 0
	for i := range s.nested.decorrelated {
		proof := &s.nested.decorrelated[i]
		if proof.mark {
			continue
		}
		if len(proof.keys) == 1 && proof.subquery != nil && s.tree != nil &&
			len(s.tree.From) != 0 && len(proof.subquery.From) != 0 {
			key := &proof.keys[0]
			if key.outer.Source >= 0 && key.outer.Source < len(s.tree.From) &&
				key.inner.Source >= 0 && key.inner.Source < len(proof.subquery.From) {
				od := resolve(s.tree.From[key.outer.Source].Name, string(key.outer.AppendPointer(nil)))
				id := resolve(proof.subquery.From[key.inner.Source].Name, string(key.inner.AppendPointer(nil)))
				if od != SQLPathDomainUnknown && od == id {
					key.domain = od
				}
			}
			if joinSlot < len(s.q.joins) {
				s.q.joins[joinSlot].origin = withJoinSQLDomain(s.q.joins[joinSlot].origin, key.domain)
			}
			if s.q.built != nil && s.q.built.plan != nil && joinSlot < len(s.q.built.plan.joins) {
				s.q.built.plan.joins[joinSlot].origin = withJoinSQLDomain(s.q.built.plan.joins[joinSlot].origin, key.domain)
			}
		}
		joinSlot++
	}
}

// statementDecorrelatedExists is the cold proof retained by one prepared SQL
// statement. mark distinguishes grouped operators added for composite EXISTS
// and value subqueries. local is a private clone with rebased placeholders.
type statementDecorrelatedExists struct {
	expression *sqlast.Expr
	predicate  *sqlast.Expr
	exists     *sqlast.Expr
	subquery   *sqlast.SelectStmt
	keys       []statementCorrelatedKey
	markKeys   []correlatedMarkKey
	outer      *sqlast.PathExpr
	inner      *sqlast.PathExpr
	probe      *sqlast.PathExpr
	project    *sqlast.PathExpr
	local      *sqlast.Expr
	collection string
	kind       correlatedMarkKind
	op         Op
	mark       bool
	anti       bool
}

func (s *Statement) numDecorrelatedExists() int {
	if s == nil || s.nested == nil {
		return 0
	}
	n := 0
	for i := range s.nested.decorrelated {
		if !s.nested.decorrelated[i].mark {
			n++
		}
	}
	return n
}

func (s *Statement) hasDecorrelatedExists() bool {
	return s != nil && s.nested != nil && len(s.nested.decorrelated) != 0
}

func (n *nestedStatements) onlyDecorrelatedExists() bool {
	return n != nil && len(n.decorrelated) != 0 && len(n.subqueries) == 0 &&
		n.derived == nil && n.relationJoin == nil && n.window == nil &&
		n.set == nil && n.scalar == nil && n.ctes == nil && n.cte == nil &&
		!n.ownsCTEs
}

func (s *Statement) decorrelatedExistsFor(expression *sqlast.Expr) *statementDecorrelatedExists {
	if s == nil || s.nested == nil || expression == nil {
		return nil
	}
	for i := range s.nested.decorrelated {
		d := &s.nested.decorrelated[i]
		if d.expression == expression || d.predicate == expression || d.exists == expression {
			return d
		}
	}
	return nil
}

// prepareDecorrelatedExists proves supported correlated predicate subqueries
// in top-level WHERE conjuncts (optionally beneath one direct NOT) before
// ordinary execute-once subquery preparation runs.
func (s *Statement) prepareDecorrelatedExists() error {
	if s == nil || s.tree == nil || s.tree.Where == nil {
		return nil
	}
	for _, conjunct := range andTerms(s.tree.Where, false) {
		predicate, directNot := directCorrelatedPredicate(conjunct)
		if predicate == nil || predicate.Subquery == nil || predicate.Subquery.Correlation == nil {
			continue
		}
		proved, err := s.proveCorrelatedPredicate(conjunct, predicate, directNot)
		if err != nil {
			if predicate.Kind == sqlast.ExprExists || s.canLowerCorrelatedScalarCompare(predicate) {
				continue
			}
			return err
		}
		s.ensureNested().decorrelated = append(s.ensureNested().decorrelated, proved)
	}
	return nil
}

func directCorrelatedPredicate(expression *sqlast.Expr) (*sqlast.Expr, bool) {
	if expression != nil && expression.Kind == sqlast.ExprNot && len(expression.Kids) == 1 && expression.Kids[0] != nil {
		return expression.Kids[0], true
	}
	return expression, false
}

func (s *Statement) proveCorrelatedPredicate(
	authored, predicate *sqlast.Expr,
	directNot bool,
) (statementDecorrelatedExists, error) {
	fail := func(pos int, reason string) (statementDecorrelatedExists, error) {
		return statementDecorrelatedExists{}, sqlast.NewFeatureNotSupportedError(s.text, pos, reason)
	}
	child := predicate.Subquery
	spec := child.Correlation
	if spec == nil || len(spec.Bindings) == 0 {
		return fail(predicate.Pos, "correlated predicate subquery has no validated outer-reference metadata")
	}
	if len(s.tree.From) != 1 || s.tree.From[0].Kind != sqlast.RelationTable {
		return fail(authored.Pos, "correlated predicate decorrelation requires exactly one outer physical relation")
	}
	if child.Set != nil || child.With != nil || len(child.From) != 1 ||
		child.From[0].Kind != sqlast.RelationTable || child.From[0].Name == "" {
		return fail(correlatedChildRelationPosition(child, spec.Pos),
			"correlated predicate decorrelation requires exactly one inner physical relation")
	}
	if child.Distinct || len(child.GroupBy) != 0 || child.Having != nil ||
		selectHasWindows(child) || len(child.OrderBy) != 0 ||
		child.Limit != nil || child.Offset != nil {
		return fail(correlatedChildTailPosition(child, spec.Pos),
			"correlated predicate grouping, windows, distinctness, ordering, and row-count tails need an APPLY plan")
	}
	if pos, ok := firstNestedPredicateSubqueryPos(child.Where); ok {
		return fail(pos, "nested correlated predicate subqueries need a separately proved APPLY plan")
	}
	if pos, ok := firstProjectionAggregatePos(child); ok {
		return fail(pos, "a correlated aggregate projection changes empty-input cardinality and needs an APPLY plan")
	}
	if err := validateCorrelationSpec(spec); err != nil {
		return fail(spec.Pos, err.Error())
	}

	kind, op, probe, project, err := correlatedPredicateShape(predicate, directNot)
	if err != nil {
		return fail(predicate.Pos, err.Error())
	}
	if kind == correlatedMarkIn || kind == correlatedMarkNotIn || kind == correlatedMarkScalar {
		project, err = correlatedValueProjection(child)
		if err != nil {
			return fail(correlatedProjectionPosition(child, spec.Pos), err.Error())
		}
	}

	keys, rawLocals, errPos, errMsg := extractCorrelatedEquiKeys(spec, child.Where, false)
	if errMsg != "" {
		return fail(errPos, errMsg)
	}
	locals := make([]*sqlast.Expr, 0, len(rawLocals))
	for _, term := range rawLocals {
		clone, err := cloneDecorrelatedPredicate(term, child.ParamBase)
		if err != nil {
			return fail(termPosition(term, spec.Pos), err.Error())
		}
		locals = append(locals, clone)
	}
	var local *sqlast.Expr
	if child.Where != nil {
		local = conjoinExprs(locals, child.Where.Pos)
	}
	mark := kind == correlatedMarkIn || kind == correlatedMarkNotIn ||
		kind == correlatedMarkScalar || len(keys) > 1
	markKeys := make([]correlatedMarkKey, len(keys))
	for i := range keys {
		markKeys[i] = correlatedMarkKey{
			outer:       s.spec(keys[i].outer),
			inner:       s.localSpec(keys[i].inner),
			operatorPos: keys[i].operatorPos,
			outerFirst:  keys[i].outerFirst,
		}
	}
	var exists *sqlast.Expr
	if predicate.Kind == sqlast.ExprExists {
		exists = predicate
	}
	return statementDecorrelatedExists{
		expression: authored, predicate: predicate, exists: exists, subquery: child,
		keys: keys, markKeys: markKeys, outer: keys[0].outer, inner: keys[0].inner,
		probe: probe, project: project, local: local, collection: child.From[0].Name,
		kind: kind, op: op, mark: mark, anti: kind == correlatedMarkNotExists,
	}, nil
}

func correlatedPredicateShape(
	predicate *sqlast.Expr,
	directNot bool,
) (correlatedMarkKind, Op, *sqlast.PathExpr, *sqlast.PathExpr, error) {
	if predicate == nil || predicate.Subquery == nil {
		return 0, Eq, nil, nil, fmt.Errorf("correlated predicate subquery metadata is incomplete")
	}
	validOuterPath := func(p *sqlast.PathExpr) bool {
		return p != nil && p.Source == 0 && p.MergedUsing == 0 && len(p.Segments) != 0
	}
	switch predicate.Kind {
	case sqlast.ExprExists:
		if directNot {
			return correlatedMarkNotExists, Eq, nil, nil, nil
		}
		return correlatedMarkExists, Eq, nil, nil, nil
	case sqlast.ExprIn:
		if predicate.Agg != sqlast.AggNone || !validOuterPath(predicate.Path) {
			return 0, Eq, nil, nil, fmt.Errorf("correlated IN requires one outer-relation probe path")
		}
		if predicate.Negated != directNot {
			return correlatedMarkNotIn, Eq, predicate.Path, nil, nil
		}
		return correlatedMarkIn, Eq, predicate.Path, nil, nil
	case sqlast.ExprCompare:
		if predicate.Agg != sqlast.AggNone || !validOuterPath(predicate.Path) || predicate.RightPath != nil {
			return 0, Eq, nil, nil, fmt.Errorf("correlated scalar comparison requires one outer-relation probe path")
		}
		op := Op(predicate.Op)
		if directNot {
			op = invertComparisonOp(op)
		}
		return correlatedMarkScalar, op, predicate.Path, nil, nil
	default:
		return 0, Eq, nil, nil, fmt.Errorf("only EXISTS, IN, NOT IN, and path-to-scalar comparisons can be decorrelated")
	}
}

func invertComparisonOp(op Op) Op {
	switch op {
	case Eq:
		return Ne
	case Ne:
		return Eq
	case Lt:
		return Ge
	case Le:
		return Gt
	case Gt:
		return Le
	case Ge:
		return Lt
	default:
		return op
	}
}

func correlatedValueProjection(child *sqlast.SelectStmt) (*sqlast.PathExpr, error) {
	if child == nil || len(child.Columns) != 1 {
		return nil, fmt.Errorf("a correlated IN or scalar subquery must project exactly one path")
	}
	col := &child.Columns[0]
	if col.Agg != sqlast.AggNone || col.Path == nil || col.Scalar != nil || col.Window != nil ||
		col.Path.Source != 0 || col.Path.MergedUsing != 0 || len(col.Path.Segments) == 0 {
		return nil, fmt.Errorf("a correlated IN or scalar subquery must project exactly one non-aggregate inner path")
	}
	return col.Path, nil
}

func firstUnconsumedCorrelationPosition(
	spec *sqlast.CorrelationSpec,
	keys []statementCorrelatedKey,
	fallback int,
) int {
	if spec == nil {
		return fallback
	}
	for i := range spec.References {
		ref := &spec.References[i]
		if ref.Path != nil && !slices.ContainsFunc(keys, func(k statementCorrelatedKey) bool { return k.outer == ref.Path }) {
			return ref.Path.Pos
		}
	}
	for b := range spec.Bindings {
		if !slices.ContainsFunc(keys, func(k statementCorrelatedKey) bool { return k.binding == b }) {
			return spec.Bindings[b].Pos
		}
	}
	return fallback
}

// --- Shared AST / Correlation Helpers ---------------------------------------

func andTerms(where *sqlast.Expr, requireNoNegated bool) []*sqlast.Expr {
	if where == nil {
		return nil
	}
	if where.Kind == sqlast.ExprAnd && (!requireNoNegated || !where.Negated) {
		return where.Kids
	}
	return []*sqlast.Expr{where}
}

func conjoinExprs(exprs []*sqlast.Expr, pos int) *sqlast.Expr {
	switch len(exprs) {
	case 0:
		return nil
	case 1:
		return exprs[0]
	default:
		return &sqlast.Expr{Kind: sqlast.ExprAnd, Kids: exprs, Column: -1, Pos: pos}
	}
}

func operandToScalar(op sqlast.Operand) *sqlast.ScalarExpr {
	kind := sqlast.ScalarLiteral
	if op.Kind == sqlast.OperandNull {
		kind = sqlast.ScalarNull
	}
	return &sqlast.ScalarExpr{Kind: kind, Value: op, Pos: op.Pos}
}

func walkScalarExpr(
	sc *sqlast.ScalarExpr,
	visitScalar func(*sqlast.ScalarExpr) bool,
	visitExpr func(*sqlast.Expr) bool,
) bool {
	if sc == nil {
		return false
	}
	if visitScalar != nil && visitScalar(sc) {
		return true
	}
	if walkScalarExpr(sc.Left, visitScalar, visitExpr) ||
		walkScalarExpr(sc.Right, visitScalar, visitExpr) ||
		walkScalarExpr(sc.Else, visitScalar, visitExpr) {
		return true
	}
	for i := range sc.Whens {
		w := &sc.Whens[i]
		if visitExpr != nil && walkExprTree(w.Predicate, visitScalar, visitExpr) {
			return true
		}
		if walkScalarExpr(w.Match, visitScalar, visitExpr) ||
			walkScalarExpr(w.Result, visitScalar, visitExpr) {
			return true
		}
	}
	return false
}

func walkExprTree(
	expr *sqlast.Expr,
	visitScalar func(*sqlast.ScalarExpr) bool,
	visitExpr func(*sqlast.Expr) bool,
) bool {
	if expr == nil {
		return false
	}
	if visitExpr != nil && visitExpr(expr) {
		return true
	}
	if visitScalar != nil {
		if walkScalarExpr(expr.ScalarLeft, visitScalar, visitExpr) ||
			walkScalarExpr(expr.ScalarRight, visitScalar, visitExpr) {
			return true
		}
	}
	for _, kid := range expr.Kids {
		if walkExprTree(kid, visitScalar, visitExpr) {
			return true
		}
	}
	return false
}

func mapScalarChildren(
	sc *sqlast.ScalarExpr,
	onScalar func(*sqlast.ScalarExpr) (*sqlast.ScalarExpr, bool, error),
	onExpr func(*sqlast.Expr) (*sqlast.Expr, bool, error),
) (*sqlast.ScalarExpr, bool, error) {
	if sc == nil {
		return nil, false, nil
	}
	l, r, e, whens := sc.Left, sc.Right, sc.Else, sc.Whens
	changed, copiedWhens := false, false
	step := func(in *sqlast.ScalarExpr, dst **sqlast.ScalarExpr, mark *bool) error {
		if in == nil {
			return nil
		}
		out, ok, err := onScalar(in)
		if err != nil {
			return err
		}
		if ok {
			*dst, *mark = out, true
		}
		return nil
	}
	if err := step(sc.Left, &l, &changed); err != nil {
		return nil, false, err
	}
	if err := step(sc.Right, &r, &changed); err != nil {
		return nil, false, err
	}
	if err := step(sc.Else, &e, &changed); err != nil {
		return nil, false, err
	}
	for i := range sc.Whens {
		arm, armChanged := sc.Whens[i], false
		if onExpr != nil && arm.Predicate != nil {
			np, ok, err := onExpr(arm.Predicate)
			if err != nil {
				return nil, false, err
			}
			if ok {
				arm.Predicate, armChanged = np, true
			}
		}
		if err := step(arm.Match, &arm.Match, &armChanged); err != nil {
			return nil, false, err
		}
		if err := step(arm.Result, &arm.Result, &armChanged); err != nil {
			return nil, false, err
		}
		if armChanged {
			if !copiedWhens {
				whens = make([]sqlast.ScalarWhen, len(sc.Whens))
				copy(whens, sc.Whens)
				copiedWhens = true
			}
			whens[i] = arm
			changed = true
		}
	}
	if !changed {
		return sc, false, nil
	}
	cp := *sc
	cp.Left, cp.Right, cp.Else, cp.Whens = l, r, e, whens
	return &cp, true, nil
}

func extractCorrelatedEquiKeys(
	spec *sqlast.CorrelationSpec,
	where *sqlast.Expr,
	strict bool,
) (keys []statementCorrelatedKey, locals []*sqlast.Expr, errPos int, errMsg string) {
	terms := andTerms(where, strict)
	keys = make([]statementCorrelatedKey, 0, len(spec.References))
	locals = make([]*sqlast.Expr, 0, len(terms))
	consumedBindings := make([]bool, len(spec.Bindings))
	for _, term := range terms {
		if strict && term == nil {
			continue
		}
		if exprUsesCorrelation(term, spec) {
			if term == nil || term.Kind != sqlast.ExprCompare || term.Op != sqlast.OpEq ||
				term.Path == nil || term.RightPath == nil ||
				(strict && (term.Negated || term.Subquery != nil ||
					term.ScalarLeft != nil || term.ScalarRight != nil || term.Agg != sqlast.AggNone)) {
				return nil, nil, termPosition(term, spec.Pos),
					"correlation must be one or more top-level inner = outer path equalities"
			}
			lBind := correlationReferenceBinding(spec, term.Path)
			rBind := correlationReferenceBinding(spec, term.RightPath)
			if (lBind >= 0) == (rBind >= 0) {
				return nil, nil, term.Pos,
					"a correlation equality must compare one inner path with one outer path"
			}
			outer, inner, binding := term.RightPath, term.Path, rBind
			if lBind >= 0 {
				outer, inner, binding = term.Path, term.RightPath, lBind
			}
			if inner.Source != 0 || inner.MergedUsing != 0 ||
				len(inner.Segments) == 0 || len(outer.Segments) == 0 {
				return nil, nil, term.Pos,
					"correlation equalities require non-root paths in the single inner and outer relations"
			}
			consumedBindings[binding] = true
			keys = append(keys, statementCorrelatedKey{
				outer: outer, inner: inner, binding: binding,
				operatorPos: term.Value.Pos, pos: term.Pos, outerFirst: lBind >= 0,
			})
			continue
		}
		if err := validateInnerOnlyPredicate(term, spec); err != nil {
			return nil, nil, termPosition(term, spec.Pos), err.Error()
		}
		if strict && term.Subquery != nil {
			return nil, nil, term.Pos, "correlated predicate residual subqueries need an APPLY plan"
		}
		locals = append(locals, term)
	}
	if len(keys) == 0 {
		return nil, nil, firstUnconsumedCorrelationPosition(spec, keys, spec.Pos),
			"correlated predicate requires at least one top-level inner = outer path equality"
	}
	if len(keys) != len(spec.References) || slices.Contains(consumedBindings, false) {
		return nil, nil, firstUnconsumedCorrelationPosition(spec, keys, spec.Pos),
			"every captured outer reference must be consumed by a correlation equality"
	}
	return keys, locals, 0, ""
}

func validateCorrelationSpecWith(
	spec *sqlast.CorrelationSpec,
	checkBinding func(b *sqlast.CorrelationBinding) (int, string),
	checkRef func(b *sqlast.CorrelationBinding, ref *sqlast.CorrelationReference) (int, string),
) (int, string) {
	if spec == nil {
		return 0, "correlation metadata is absent"
	}
	if checkBinding != nil {
		for i := range spec.Bindings {
			if pos, msg := checkBinding(&spec.Bindings[i]); msg != "" {
				return pos, msg
			}
		}
	}
	for i := range spec.References {
		ref := &spec.References[i]
		if ref.Path == nil || ref.Binding < 0 || ref.Binding >= len(spec.Bindings) {
			return spec.Pos, "correlation reference metadata is invalid"
		}
		for prior := 0; prior < i; prior++ {
			if spec.References[prior].Path == ref.Path {
				return ref.Path.Pos, "one correlated path occurrence maps to multiple references"
			}
		}
		if pos, msg := checkRef(&spec.Bindings[ref.Binding], ref); msg != "" {
			return pos, msg
		}
	}
	return 0, ""
}

// firstProjectionAggregatePos finds the minimum source position of any
// aggregate in tree's projections (an ungrouped aggregate changes empty-input
// cardinality even when its value is unobserved).
func firstProjectionAggregatePos(tree *sqlast.SelectStmt) (int, bool) {
	if tree == nil {
		return 0, false
	}
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if col.Agg != sqlast.AggNone {
			return col.Pos, true
		}
		if pos, ok := firstScalarAggregatePos(col.Scalar); ok {
			return pos, true
		}
	}
	return 0, false
}

func firstScalarAggregatePos(expr *sqlast.ScalarExpr) (int, bool) {
	best, found := 0, false
	record := func(pos int) {
		if !found || pos < best {
			best, found = pos, true
		}
	}
	walkScalarExpr(expr,
		func(sc *sqlast.ScalarExpr) bool {
			if sc.Kind == sqlast.ScalarAggregate {
				record(sc.Pos)
			}
			return false
		},
		func(e *sqlast.Expr) bool {
			if e.Agg != sqlast.AggNone {
				record(e.Pos)
			}
			return false
		},
	)
	return best, found
}

func firstNestedPredicateSubqueryPos(expr *sqlast.Expr) (int, bool) {
	foundPos, found := 0, false
	walkExprTree(expr,
		func(sc *sqlast.ScalarExpr) bool {
			if sc.Kind == sqlast.ScalarSubquery {
				foundPos, found = sc.Pos, true
				return true
			}
			return false
		},
		func(e *sqlast.Expr) bool {
			if e.Subquery != nil {
				foundPos, found = e.Pos, true
				return true
			}
			return false
		},
	)
	return foundPos, found
}

func correlatedChildRelationPosition(child *sqlast.SelectStmt, fallback int) int {
	switch {
	case child == nil:
		return fallback
	case child.Set != nil:
		return child.Set.Pos
	case child.With != nil:
		return child.With.Pos
	case len(child.From) > 1:
		return child.From[1].Pos
	case len(child.From) == 1:
		return child.From[0].Pos
	default:
		return fallback
	}
}

func correlatedChildTailPosition(child *sqlast.SelectStmt, fallback int) int {
	if child == nil {
		return fallback
	}
	best := -1
	record := func(pos int) {
		if pos >= 0 && (best < 0 || pos < best) {
			best = pos
		}
	}
	if child.Distinct {
		if len(child.Columns) != 0 {
			record(child.Columns[0].Pos)
		} else {
			record(fallback)
		}
	}
	if len(child.GroupBy) != 0 && child.GroupBy[0] != nil {
		record(child.GroupBy[0].Pos)
	}
	if child.Having != nil {
		record(child.Having.Pos)
	}
	for i := range child.Columns {
		if child.Columns[i].Window != nil {
			record(child.Columns[i].Window.Pos)
		}
	}
	if len(child.Windows) != 0 {
		record(child.Windows[0].Pos)
	}
	if len(child.OrderBy) != 0 {
		record(child.OrderBy[0].Pos)
	}
	if child.Limit != nil {
		record(child.Limit.Pos)
	}
	if child.Offset != nil {
		record(child.Offset.Pos)
	}
	if best >= 0 {
		return best
	}
	return fallback
}

func correlatedProjectionPosition(child *sqlast.SelectStmt, fallback int) int {
	if child != nil {
		if len(child.Columns) > 1 {
			return child.Columns[1].Pos
		}
		if len(child.Columns) != 0 {
			return child.Columns[0].Pos
		}
	}
	return fallback
}

func validateCorrelationSpec(spec *sqlast.CorrelationSpec) error {
	_, msg := validateCorrelationSpecWith(spec,
		func(b *sqlast.CorrelationBinding) (int, string) {
			if b.Depth != 1 || b.Source != 0 || len(b.Segments) == 0 {
				return b.Pos, "correlation metadata does not identify a non-root path in the single outer relation"
			}
			return 0, ""
		},
		func(b *sqlast.CorrelationBinding, ref *sqlast.CorrelationReference) (int, string) {
			if b.Depth != 1 || b.Source != 0 || b.Source != ref.Path.Source ||
				!slices.Equal(b.Segments, ref.Path.Segments) {
				return ref.Path.Pos, "correlated path metadata does not identify the single outer relation"
			}
			return 0, ""
		},
	)
	if msg != "" {
		return fmt.Errorf("%s", msg)
	}
	return nil
}

func correlationReferenceBinding(spec *sqlast.CorrelationSpec, path *sqlast.PathExpr) int {
	if spec == nil || path == nil {
		return -1
	}
	for i := range spec.References {
		if spec.References[i].Path == path {
			return spec.References[i].Binding
		}
	}
	return -1
}

func correlationReference(spec *sqlast.CorrelationSpec, path *sqlast.PathExpr) bool {
	return correlationReferenceBinding(spec, path) >= 0
}

func exprUsesCorrelation(expr *sqlast.Expr, spec *sqlast.CorrelationSpec) bool {
	return walkExprTree(expr,
		func(sc *sqlast.ScalarExpr) bool { return correlationReference(spec, sc.Path) },
		func(e *sqlast.Expr) bool {
			return correlationReference(spec, e.Path) || correlationReference(spec, e.RightPath)
		},
	)
}

func validateInnerOnlyPredicate(expr *sqlast.Expr, spec *sqlast.CorrelationSpec) error {
	if expr == nil {
		return fmt.Errorf("correlated predicate contains an empty residual predicate")
	}
	if expr.Subquery != nil || expr.Kind == sqlast.ExprExists {
		return fmt.Errorf("correlated predicate residual subqueries need an APPLY plan")
	}
	if expr.ScalarLeft != nil || expr.ScalarRight != nil || expr.Agg != sqlast.AggNone {
		return fmt.Errorf("correlated predicate residual scalar/aggregate expressions need an APPLY plan")
	}
	for _, path := range []*sqlast.PathExpr{expr.Path, expr.RightPath} {
		if path != nil && (correlationReference(spec, path) || path.Source != 0 || path.MergedUsing != 0) {
			return fmt.Errorf("correlated predicate residual predicates must be inner-only")
		}
	}
	if expr.RightPath != nil {
		return fmt.Errorf("correlated predicate residual path-to-path comparisons need an APPLY plan")
	}
	for _, kid := range expr.Kids {
		if err := validateInnerOnlyPredicate(kid, spec); err != nil {
			return err
		}
	}
	return nil
}

func cloneDecorrelatedPredicate(expr *sqlast.Expr, base int) (*sqlast.Expr, error) {
	if expr == nil {
		return nil, nil
	}
	clone := *expr
	var err error
	if clone.Value, err = rebaseDecorrelatedOperand(clone.Value, base); err != nil {
		return nil, err
	}
	if len(expr.List) != 0 {
		clone.List = make([]sqlast.Operand, len(expr.List))
		for i := range expr.List {
			if clone.List[i], err = rebaseDecorrelatedOperand(expr.List[i], base); err != nil {
				return nil, err
			}
		}
	}
	if len(expr.Kids) != 0 {
		clone.Kids = make([]*sqlast.Expr, len(expr.Kids))
		for i := range expr.Kids {
			if clone.Kids[i], err = cloneDecorrelatedPredicate(expr.Kids[i], base); err != nil {
				return nil, err
			}
		}
	}
	return &clone, nil
}

func rebaseDecorrelatedOperand(operand sqlast.Operand, base int) (sqlast.Operand, error) {
	if operand.Kind != sqlast.OperandParam {
		return operand, nil
	}
	if base < 0 || operand.Ordinal < 0 || base > math.MaxInt-operand.Ordinal {
		return sqlast.Operand{}, fmt.Errorf("correlated predicate placeholder range overflows")
	}
	operand.Ordinal += base
	return operand, nil
}

func termPosition(expr *sqlast.Expr, fallback int) int {
	if expr != nil {
		return expr.Pos
	}
	return fallback
}

func (s *Statement) buildDecorrelatedExists(args []any) error {
	if s == nil || s.nested == nil {
		return nil
	}
	for i := range s.nested.decorrelated {
		proved := &s.nested.decorrelated[i]
		lowerLocal := func() (Predicate, bool, error) {
			if proved.local == nil {
				return Predicate{}, false, nil
			}
			s.joinFilter = true
			local, err := s.lowerNode(proved.local, true, args)
			s.joinFilter = false
			return local, err == nil, err
		}
		if proved.mark {
			mark := correlatedMark{
				collection: proved.collection, keys: proved.markKeys, kind: proved.kind,
				op: proved.op, authoredOp: Op(proved.predicate.Op), valuePos: proved.predicate.Value.Pos,
			}
			if proved.probe != nil {
				mark.probe = s.spec(proved.probe)
			}
			if proved.project != nil {
				mark.project = s.localSpec(proved.project)
			}
			local, hasWhere, err := lowerLocal()
			if err != nil {
				return err
			}
			mark.where, mark.hasWhere = local, hasWhere
			s.q.marks = append(s.q.marks, mark)
			continue
		}
		join := JoinOn(proved.collection, s.spec(proved.outer), s.localSpec(proved.inner))
		join.anti = proved.anti
		join.sem = mergeSemanticOrder(semanticOrderOf(proved.outer.Type), semanticOrderOf(proved.inner.Type))
		join.origin = withJoinSQLDomain(joinOriginDecorrelatedExists, proved.keys[0].domain)
		local, hasWhere, err := lowerLocal()
		if err != nil {
			return err
		}
		join.where, join.hasWhere = local, hasWhere
		s.q.joins = append(s.q.joins, join)
	}
	return nil
}

// lowerCorrelatedExists replaces each correlated EXISTS/scalar comparison in
// WHERE not proved as a semi-join with a per-row scalar subquery truth test.
func (s *Statement) lowerCorrelatedExists() {
	if s == nil || s.tree == nil || s.tree.Where == nil {
		return
	}
	where, changed := s.lowerCorrelatedExistsExpr(s.tree.Where)
	if !changed {
		return
	}
	tree := *s.tree
	tree.Where = where
	s.tree = &tree
}

func (s *Statement) lowerCorrelatedExistsExpr(expr *sqlast.Expr) (*sqlast.Expr, bool) {
	if expr == nil || s.decorrelatedExistsFor(expr) != nil {
		return expr, false
	}
	if expr.Kind == sqlast.ExprExists && expr.Subquery != nil && expr.Subquery.Correlation != nil {
		return existsTruth(expr), true
	}
	if s.canLowerCorrelatedScalarCompare(expr) {
		return compareSubqueryTruth(expr), true
	}
	var kids []*sqlast.Expr
	for i, kid := range expr.Kids {
		if lowered, changed := s.lowerCorrelatedExistsExpr(kid); changed {
			if kids == nil {
				kids = append([]*sqlast.Expr(nil), expr.Kids...)
			}
			kids[i] = lowered
		}
	}
	if kids == nil {
		return expr, false
	}
	out := *expr
	out.Kids = kids
	return &out, true
}

func (s *Statement) canLowerCorrelatedScalarCompare(expr *sqlast.Expr) bool {
	if expr == nil || expr.Kind != sqlast.ExprCompare || expr.Subquery == nil ||
		expr.Subquery.Correlation == nil || expr.Path == nil || expr.RightPath != nil {
		return false
	}
	child := expr.Subquery
	if child.Set != nil || child.With != nil || child.Distinct ||
		len(child.GroupBy) != 0 || child.Having != nil || selectHasWindows(child) ||
		len(child.OrderBy) != 0 || child.Limit != nil || child.Offset != nil ||
		len(child.Columns) != 1 {
		return false
	}
	if _, nested := firstNestedPredicateSubqueryPos(child.Where); nested {
		return false
	}
	if _, hasAgg := firstProjectionAggregatePos(child); hasAgg && validateCorrelationSpec(child.Correlation) == nil {
		return true
	}
	hasOuterDepth := slices.ContainsFunc(child.Correlation.Bindings, func(b sqlast.CorrelationBinding) bool {
		return b.Depth > 1
	})
	return hasOuterDepth && s.validateScalarCorrelationSpec(child.Correlation) == nil
}

func (s *Statement) validateScalarCorrelationSpec(spec *sqlast.CorrelationSpec) error {
	_, msg := validateCorrelationSpecWith(spec,
		func(b *sqlast.CorrelationBinding) (int, string) {
			if len(b.Segments) == 0 {
				return b.Pos, "correlation metadata does not identify a non-root path"
			}
			if b.Depth == 1 {
				if b.Source != 0 {
					return b.Pos, "correlation metadata does not identify a non-root path in the single outer relation"
				}
				return 0, ""
			}
			if _, ok := lookupOuterParamBinding(s, b); !ok {
				return b.Pos, "correlation metadata does not identify an inherited outer binding"
			}
			return 0, ""
		},
		func(b *sqlast.CorrelationBinding, ref *sqlast.CorrelationReference) (int, string) {
			if b.Source != ref.Path.Source || !slices.Equal(b.Segments, ref.Path.Segments) {
				return ref.Path.Pos, "correlated path metadata does not match its binding"
			}
			return 0, ""
		},
	)
	if msg != "" {
		return fmt.Errorf("%s", msg)
	}
	return nil
}

func compareSubqueryTruth(expr *sqlast.Expr) *sqlast.Expr {
	left := &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: expr.Path, Pos: expr.Pos}
	if expr.Agg != sqlast.AggNone {
		left = &sqlast.ScalarExpr{
			Kind: sqlast.ScalarAggregate, Agg: expr.Agg,
			TypedConstant: expr.AggDistinct, Path: expr.Path, Pos: expr.Pos,
		}
	}
	holder := *expr
	holder.Kind, holder.Negated, holder.Path, holder.Agg = sqlast.ExprConstant, false, nil, sqlast.AggNone
	right := &sqlast.ScalarExpr{
		Kind:  sqlast.ScalarSubquery,
		Whens: []sqlast.ScalarWhen{{Predicate: &holder, Pos: expr.Pos}},
		Pos:   expr.Pos,
	}
	cmp := &sqlast.Expr{
		Kind: sqlast.ExprScalarCompare, Op: expr.Op, Column: -1,
		ScalarLeft: left, ScalarRight: right, Pos: expr.Pos,
	}
	if expr.Negated {
		return &sqlast.Expr{Kind: sqlast.ExprNot, Column: -1, Kids: []*sqlast.Expr{cmp}, Pos: expr.Pos}
	}
	return cmp
}
