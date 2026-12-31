package query

import (
	"fmt"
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
			sem:         mergeSemanticOrder(semanticOrderOf(keys[i].outer.Type), semanticOrderOf(keys[i].inner.Type)),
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
			var valueSem semanticOrder
			if proved.probe != nil {
				valueSem = mergeSemanticOrder(valueSem, semanticOrderOf(proved.probe.Type))
			}
			if proved.project != nil {
				valueSem = mergeSemanticOrder(valueSem, semanticOrderOf(proved.project.Type))
			}
			mark := correlatedMark{
				collection: proved.collection, keys: proved.markKeys, kind: proved.kind,
				op: proved.op, authoredOp: Op(proved.predicate.Op), valuePos: proved.predicate.Value.Pos,
				valueSem: valueSem,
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
	return validateCorrelationSpecError(spec,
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
