package query

import (
	"fmt"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson"
)

// Lowering a parsed SQL statement onto the builder's plan.
//
// # Three-valued logic, and why it is implemented rather than documented away
//
// SQL's comparison against NULL is UNKNOWN: neither true nor false, dropped by
// WHERE, and — the part that bites — not flipped by NOT. This engine is
// two-valued. Its leaves answer false for a null or absent cell, so Not of a
// comparison on a null path answers true, and a row every other SQL database
// drops is kept.
//
// That divergence is not documentable. A driver that silently returns extra
// rows for "WHERE NOT (x = 1)" is worse than one that refuses the query, and it
// is invisible until a null appears in production data. So it is implemented,
// and the implementation needs nothing the engine does not already have.
//
// The insight that makes it cheap is that the engine's leaves are already
// exact for TRUE. "x = 1" answers true on exactly the rows SQL calls TRUE, and
// false on the union of SQL's FALSE and UNKNOWN. What is missing is a way to
// ask for FALSE alone. So lowering carries two functions rather than one:
// lowerTrue(e) builds a predicate true where e is TRUE, and lowerFalse(e) one
// true where e is FALSE. WHERE takes lowerTrue of its root, because WHERE keeps
// the rows a predicate is TRUE on.
//
//	T(x op v)   = x op v                        (already exact)
//	F(x op v)   = NOT (x IS NULL) AND NOT (x op v)
//	T(NOT p)    = F(p)
//	F(NOT p)    = T(p)
//	T(a AND b)  = T(a) AND T(b)     F(a AND b) = F(a) OR  F(b)
//	T(a OR  b)  = T(a) OR  T(b)     F(a OR  b) = F(a) AND F(b)
//
// Those are Kleene's tables written as two boolean functions, and the recursion
// is a proof by structural induction as long as each leaf's pair is right. The
// leaves are enumerated in leafForm below, each with the two facts the pair
// needs: whether the leaf can be UNKNOWN at all, and the predicate that says it
// is not.
//
// The cost lands only where the semantics differ. A positive predicate — the
// overwhelming majority — lowers to exactly what the builder would have built,
// with no added conjunct and no added column: T of a leaf is the leaf. The
// "NOT (x IS NULL)" guard appears only under an odd number of negations and on
// a negated leaf form (NOT IN, NOT BETWEEN), which is precisely where SQL and
// the engine disagreed.

// lowerNode builds the predicate that is true exactly where e is TRUE, when
// wantTrue, and exactly where e is FALSE otherwise. See the file comment for
// why the two directions are one recursion.
func (s *Statement) lowerNode(e *sqlast.Expr, wantTrue bool, args []any) (Predicate, error) {
	switch e.Kind {
	case sqlast.ExprAnd:
		if wantTrue {
			return s.combine(predAnd, e.Kids, true, args)
		}
		return s.combine(predOr, e.Kids, false, args)
	case sqlast.ExprOr:
		if wantTrue {
			return s.combine(predOr, e.Kids, true, args)
		}
		return s.combine(predAnd, e.Kids, false, args)
	case sqlast.ExprNot:
		return s.lowerNode(e.Kids[0], !wantTrue, args)
	case sqlast.ExprBetween:
		return s.lowerBetween(e, wantTrue, args)
	case sqlast.ExprArrayQuant:
		if e.ScalarRight != nil {
			return s.lowerArrayQuantParam(e, wantTrue, args)
		}
		form, err := s.leafForm(e, args)
		if err != nil {
			return Predicate{}, err
		}
		if form.pred.kind == predArrayQuant {
			// predArrayQuant evaluates exact PostgreSQL 3VL directly: slot=0
			// matches TRUE and slot=1 matches FALSE, so NULL arrays and NULL
			// elements stay UNKNOWN under NOT instead of becoming TRUE.
			if !(wantTrue != e.Negated) {
				form.pred.slot = 1
			}
			return form.pred, nil
		}
		return s.resolve(form, wantTrue != e.Negated), nil
	default:
		form, err := s.leafForm(e, args)
		if err != nil {
			return Predicate{}, err
		}
		return s.resolve(form, wantTrue != e.Negated), nil
	}
}

// combine builds an n-ary boolean node over lowered operands, folding away the
// constants the leaf rules produce.
//
// The folding is not cosmetic. A leaf bound to a NULL argument is UNKNOWN for
// every row, which lowers to a constant, and leaving those constants in the
// tree would put a node the executor evaluates per row where the answer was
// already known — and, worse, would leave an empty disjunction inside a
// conjunction, which is a plan that reads as if it filtered on something.
func (s *Statement) combine(kind predKind, kids []*sqlast.Expr, wantTrue bool, args []any) (Predicate, error) {
	base := len(s.stack)
	defer func() { s.stack = s.stack[:base] }()
	// PostgreSQL resolves every operator before boolean simplification. Keep a
	// SQL path comparison reachable in the cold compiled tree even when TRUE OR
	// or FALSE AND would otherwise fold its whole subtree away; execution uses
	// that provenance for its domain-validation pass and still short-circuits
	// the ordinary truth evaluation exactly as before.
	preserveDomainAnalysis := false
	for _, kid := range kids {
		if sqlExprHasPathComparison(kid) {
			preserveDomainAnalysis = true
			break
		}
	}
	for _, kid := range kids {
		p, err := s.lowerNode(kid, wantTrue, args)
		if err != nil {
			return Predicate{}, err
		}
		if preserveDomainAnalysis {
			s.stack = append(s.stack, p)
			continue
		}
		if kind == predAnd {
			if alwaysTrue(p) {
				continue
			}
			if alwaysFalse(p) {
				return neverTrue(), nil
			}
		} else {
			if alwaysFalse(p) {
				continue
			}
			if alwaysTrue(p) {
				return alwaysTruePred(), nil
			}
		}
		s.stack = append(s.stack, p)
	}
	operands := s.stack[base:]
	switch len(operands) {
	case 0:
		if kind == predAnd {
			return alwaysTruePred(), nil
		}
		return neverTrue(), nil
	case 1:
		return operands[0], nil
	default:
		nodes := s.c.operands(len(operands))
		nodes = append(nodes, operands...)
		return Predicate{kind: kind, kids: nodes}, nil
	}
}

func sqlExprHasPathComparison(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	if expr.Kind == sqlast.ExprCompare && expr.RightPath != nil {
		return true
	}
	for _, child := range expr.Kids {
		if sqlExprHasPathComparison(child) {
			return true
		}
	}
	return false
}

// lowerBetween lowers BETWEEN as the conjunction it denotes.
//
// Expanding it here rather than in the parser is what keeps the three-valued
// rules exact: "x BETWEEN ? AND 5" with a NULL first argument is UNKNOWN when
// x <= 5 and FALSE when it is not, which only falls out if each bound is a leaf
// with its own UNKNOWN case. Treating the whole range as one leaf would have
// made the pair UNKNOWN in both cases and quietly dropped a row SQL keeps.
func (s *Statement) lowerBetween(e *sqlast.Expr, wantTrue bool, args []any) (Predicate, error) {
	low, err := s.compareForm(e.Path, sqlast.OpGe, e.List[0], args)
	if err != nil {
		return Predicate{}, err
	}
	high, err := s.compareForm(e.Path, sqlast.OpLe, e.List[1], args)
	if err != nil {
		return Predicate{}, err
	}
	inRange := wantTrue != e.Negated
	a, b := s.resolve(low, inRange), s.resolve(high, inRange)
	kind := predAnd
	if !inRange {
		// FALSE of a conjunction is the disjunction of its operands' FALSEs.
		kind = predOr
	}
	switch {
	case kind == predAnd && (alwaysFalse(a) || alwaysFalse(b)):
		return neverTrue(), nil
	case kind == predAnd && alwaysTrue(a):
		return b, nil
	case kind == predAnd && alwaysTrue(b):
		return a, nil
	case kind == predOr && (alwaysTrue(a) || alwaysTrue(b)):
		return alwaysTruePred(), nil
	case kind == predOr && alwaysFalse(a):
		return b, nil
	case kind == predOr && alwaysFalse(b):
		return a, nil
	}
	return Predicate{kind: kind, kids: s.c.pair(a, b)}, nil
}

// A leafForm is one SQL leaf reduced to the three facts the three-valued rules
// need: the engine predicate that is true exactly where the leaf is TRUE, and
// whether the leaf can be FALSE or TRUE at all.
//
// guard is the predicate that holds where the leaf is determinate, and is
// meaningful only when the leaf can be UNKNOWN. total marks the leaves that
// never can be: the null and existence tests, which are defined over every
// value including the absent one.
type leafForm struct {
	pred  Predicate
	guard Predicate
	total bool
	// noTrue and noFalse mark a leaf that a NULL-bound operand has made
	// constantly UNKNOWN in one or both directions.
	noTrue  bool
	noFalse bool
}

// resolve turns a leaf form into the predicate for the requested direction.
func (s *Statement) resolve(f leafForm, wantTrue bool) Predicate {
	if wantTrue {
		if f.noTrue {
			return neverTrue()
		}
		return f.pred
	}
	if f.noFalse {
		return neverTrue()
	}
	if f.total {
		return s.c.not(f.pred)
	}
	return Predicate{kind: predAnd, kids: s.c.pair(f.guard, s.c.not(f.pred))}
}

// leafForm reduces one non-boolean predicate node to its three-valued form.
func (s *Statement) leafForm(e *sqlast.Expr, args []any) (leafForm, error) {
	spec := s.spec(e.Path)
	switch e.Kind {
	case sqlast.ExprConstant:
		if e.Value.Kind == sqlast.OperandParam {
			value, known, err := s.operand(e.Value, args)
			if err != nil {
				return leafForm{}, err
			}
			if !known {
				return leafForm{noTrue: true, noFalse: true}, nil
			}
			b, ok := value.(bool)
			if !ok {
				if s.prepareMode {
					if n, isInt := value.(int64); isInt && n == 0 {
						return leafForm{pred: alwaysTruePred(), total: true}, nil
					}
				}
				return leafForm{}, fmt.Errorf("query: a constant predicate must be Boolean")
			}
			predicate := neverTrue()
			if b {
				predicate = alwaysTruePred()
			}
			return leafForm{pred: predicate, total: true}, nil
		}
		if e.Value.Kind != sqlast.OperandBool {
			return leafForm{}, fmt.Errorf("query: a constant predicate must be Boolean")
		}
		predicate := neverTrue()
		if e.Value.Bool {
			predicate = alwaysTruePred()
		}
		return leafForm{pred: predicate, total: true}, nil
	case sqlast.ExprCompare:
		if reference, ok := s.correlation.reference(e); ok {
			return s.correlationCompareForm(e, reference)
		}
		if e.Subquery != nil {
			return s.subqueryCompareForm(e)
		}
		if e.RightPath != nil {
			return s.pathCompareForm(e)
		}
		return s.compareForm(e.Path, e.Op, e.Value, args)
	case sqlast.ExprIn:
		if e.Subquery != nil {
			return s.subqueryInForm(e, spec)
		}
		return s.inForm(e, spec, args)
	case sqlast.ExprExists:
		sub := s.subquery(e.Subquery)
		if sub == nil {
			return leafForm{}, fmt.Errorf("query: missing prepared EXISTS subquery")
		}
		if sub.preview || sub.exists {
			return leafForm{pred: alwaysTruePred(), total: true}, nil
		}
		return leafForm{pred: neverTrue(), total: true}, nil
	case sqlast.ExprIsNull:
		// IS NULL is two-valued in both dialects, and it is where this engine
		// and SQL disagree about what null means rather than about logic: an
		// absent path is null here and SQL has no absent column at all. The
		// distinction is available as IS MISSING.
		return leafForm{pred: IsNull(spec), total: true}, nil
	case sqlast.ExprIsMissing:
		return leafForm{pred: s.c.not(Exists(spec)), total: true}, nil
	case sqlast.ExprContains:
		return s.containsForm(e, args)
	case sqlast.ExprLike:
		return s.likeForm(e, args)
	case sqlast.ExprRegex:
		return s.regexForm(e, args)
	case sqlast.ExprJSONExists:
		return s.jsonExistsForm(e, args)
	case sqlast.ExprArrayQuant:
		return s.arrayQuantForm(e, args)
	case sqlast.ExprMatch:
		return s.matchForm(e, args)
	default:
		return leafForm{}, fmt.Errorf("query: unsupported predicate in SQL lowering")
	}
}

func (s *Statement) pathCompareForm(e *sqlast.Expr) (leafForm, error) {
	left, right := s.spec(e.Path), s.spec(e.RightPath)
	operatorPos := e.Value.Pos
	if operatorPos == 0 {
		operatorPos = e.Pos
	}
	guard := Predicate{
		kind: predAnd,
		kids: s.c.pair(
			s.c.not(IsNull(left)),
			s.c.not(IsNull(right)),
		),
	}
	p := comparePaths(left, Op(e.Op), right, operatorPos)
	p.sem = mergeSemanticOrder(semanticOrderOf(e.Path.Type), semanticOrderOf(e.RightPath.Type))
	return leafForm{
		pred:  p,
		guard: guard,
	}, nil
}

func (s *Statement) stringPatternForm(e *sqlast.Expr, args []any, what string, build func(spec, pat string) Predicate) (leafForm, error) {
	spec := s.spec(e.Path)
	if s.prepareMode && e.Value.Kind == sqlast.OperandParam {
		// Prepare lowers parameterized statements once with int64(0) stand-ins
		// so shape errors surface early; validate the real binding at execute time.
		return leafForm{pred: build(spec, ""), guard: isString(spec)}, nil
	}
	value, known, err := s.operand(e.Value, args)
	if err != nil {
		return leafForm{}, err
	}
	if !known {
		return leafForm{noTrue: true, noFalse: true}, nil
	}
	var pattern string
	switch v := value.(type) {
	case *string:
		pattern = *v
	case string:
		pattern = v
	default:
		return leafForm{}, fmt.Errorf("%w: %s must be a string, got %T", ErrParameterType, what, value)
	}
	return leafForm{pred: build(spec, pattern), guard: isString(spec)}, nil
}

func (s *Statement) likeForm(e *sqlast.Expr, args []any) (leafForm, error) {
	return s.stringPatternForm(e, args, "LIKE pattern", func(spec, pat string) Predicate {
		if e.Insensitive {
			return ILike(spec, pat)
		}
		return Like(spec, pat)
	})
}

func (s *Statement) regexForm(e *sqlast.Expr, args []any) (leafForm, error) {
	return s.stringPatternForm(e, args, "regex pattern", func(spec, pat string) Predicate {
		if e.Insensitive {
			return IRegex(spec, pat)
		}
		return Regex(spec, pat)
	})
}

func (s *Statement) containsForm(e *sqlast.Expr, args []any) (leafForm, error) {
	spec := s.spec(e.Path)
	if len(e.List) > 0 {
		var buf [128]byte
		raw, err := buildContainsArrayJSON(buf[:0], s, e.List, args)
		if err != nil {
			return leafForm{}, err
		}
		return s.containsNeedleForm(spec, s.c.intern(raw)), nil
	}
	if e.Value.Kind == sqlast.OperandNull {
		return leafForm{noTrue: true, noFalse: true}, nil
	}
	if e.Value.Kind == sqlast.OperandParam {
		if s.prepareMode {
			return s.containsNeedleForm(spec, "{}"), nil
		}
		v, known, err := s.operand(e.Value, args)
		if err != nil {
			return leafForm{}, err
		}
		if !known {
			return leafForm{noTrue: true, noFalse: true}, nil
		}
		var needle string
		switch x := v.(type) {
		case string:
			needle = x
		case *string:
			needle = *x
		case []byte:
			needle = string(x)
		default:
			return leafForm{}, fmt.Errorf(
				"%w: '@>' operand must be a JSON string or bytes, got %T",
				ErrParameterType, v,
			)
		}
		return s.containsNeedleForm(spec, needle), nil
	}
	return s.containsNeedleForm(spec, e.Value.Text), nil
}

// containsNeedleForm is spec @> needle, which is NULL when spec is. The needle
// 'null' is the one that matches a stored null, so there the guard applies in
// both directions.
func (s *Statement) containsNeedleForm(spec, needle string) leafForm {
	form := leafForm{pred: Contains(spec, needle), guard: s.c.not(IsNull(spec))}
	if strings.TrimSpace(needle) == "null" {
		form.pred = Predicate{kind: predAnd, kids: s.c.pair(form.guard, form.pred)}
	}
	return form
}

func (s *Statement) jsonExistsForm(e *sqlast.Expr, args []any) (leafForm, error) {
	spec := s.spec(e.Path)
	guard := s.c.not(IsNull(spec))
	if len(e.List) > 0 {
		keys := make([]any, 0, len(e.List))
		for _, op := range e.List {
			if s.prepareMode && op.Kind == sqlast.OperandParam {
				keys = append(keys, "")
				continue
			}
			v, known, err := s.operand(op, args)
			if err != nil {
				return leafForm{}, err
			}
			if !known {
				return leafForm{noTrue: true, noFalse: true}, nil
			}
			keys = append(keys, v)
		}
		return leafForm{pred: JSONExists(spec, e.Insensitive, keys...), guard: guard}, nil
	}
	if s.prepareMode && e.Value.Kind == sqlast.OperandParam {
		return leafForm{pred: JSONExists(spec, false, ""), guard: guard}, nil
	}
	v, known, err := s.operand(e.Value, args)
	if err != nil {
		return leafForm{}, err
	}
	if !known {
		return leafForm{noTrue: true, noFalse: true}, nil
	}
	return leafForm{pred: JSONExists(spec, false, v), guard: guard}, nil
}

func (s *Statement) lowerArrayQuantParam(e *sqlast.Expr, wantTrue bool, args []any) (Predicate, error) {
	spec := s.spec(e.Path)
	rhs := e.ScalarRight
	if rhs == nil || rhs.Kind == sqlast.ScalarNull {
		return neverTrue(), nil
	}
	isAll := e.Insensitive
	if s.prepareMode && rhs.Value.Kind == sqlast.OperandParam {
		form := leafForm{pred: In(spec, int64(0)), guard: s.c.not(IsNull(spec))}
		return s.resolve(form, wantTrue != e.Negated), nil
	}
	var rawArg any
	switch rhs.Value.Kind {
	case sqlast.OperandParam:
		rawArg = args[rhs.Value.Ordinal]
	case sqlast.OperandString:
		rawArg = rhs.Value.Text
	case sqlast.OperandNull:
		return neverTrue(), nil
	default:
		return Predicate{}, fmt.Errorf("%w: ANY/ALL right-hand side must be an array parameter or literal", ErrParameterType)
	}
	vals, hasNull, isNull, err := s.c.parseArrayParamValuesForType(rawArg, e.Path.Type)
	if err != nil {
		return Predicate{}, err
	}
	if isNull {
		return neverTrue(), nil
	}
	want := wantTrue != e.Negated
	if len(vals) == 0 {
		if hasNull {
			return neverTrue(), nil
		}
		if isAll == want {
			return alwaysTruePred(), nil
		}
		return neverTrue(), nil
	}
	guard := s.c.not(IsNull(spec))
	sem := semanticOrderOf(e.Path.Type)
	if !isAll && e.Op == sqlast.OpEq {
		p := In(spec, vals...)
		p.sem = sem
		form := leafForm{pred: p, guard: guard, noFalse: hasNull}
		return s.resolve(form, want), nil
	}
	if isAll && e.Op == sqlast.OpNe {
		// PostgreSQL: x <> ALL(arr) is 3-valued equivalent to NOT (x = ANY(arr)).
		p := In(spec, vals...)
		p.sem = sem
		form := leafForm{pred: p, guard: guard, noFalse: hasNull}
		return s.resolve(form, !want), nil
	}
	// General operator (<, <=, >, >=, <> ANY, = ALL): combine per-element Cmp
	// leaves using exact 3-valued SQL logic.
	// For ANY: TRUE iff OR(x op v_i), FALSE iff !hasNull && AND(NOT(x op v_i)).
	// For ALL: TRUE iff !hasNull && AND(x op v_i), FALSE iff OR(NOT(x op v_i)).
	if (isAll && want && hasNull) || (!isAll && !want && hasNull) {
		return neverTrue(), nil
	}
	combineKind := predOr
	if isAll == want {
		combineKind = predAnd
	}
	base := len(s.stack)
	defer func() { s.stack = s.stack[:base] }()
	for _, v := range vals {
		cmpPred := Cmp(spec, Op(e.Op), v)
		cmpPred.sem = sem
		form := leafForm{pred: cmpPred, guard: guard}
		p := s.resolve(form, want)
		if combineKind == predAnd {
			if alwaysTrue(p) {
				continue
			}
			if alwaysFalse(p) {
				return neverTrue(), nil
			}
		} else {
			if alwaysFalse(p) {
				continue
			}
			if alwaysTrue(p) {
				return alwaysTruePred(), nil
			}
		}
		s.stack = append(s.stack, p)
	}
	operands := s.stack[base:]
	switch len(operands) {
	case 0:
		if combineKind == predAnd {
			return alwaysTruePred(), nil
		}
		return neverTrue(), nil
	case 1:
		return operands[0], nil
	default:
		nodes := s.c.operands(len(operands))
		nodes = append(nodes, operands...)
		return Predicate{kind: combineKind, kids: nodes}, nil
	}
}

func (s *Statement) arrayQuantForm(e *sqlast.Expr, args []any) (leafForm, error) {
	if s.prepareMode && e.Value.Kind == sqlast.OperandParam {
		return leafForm{pred: ArrayQuant(s.spec(e.Path), Op(e.Op), e.Insensitive, ""), total: true}, nil
	}
	v, known, err := s.operand(e.Value, args)
	if err != nil {
		return leafForm{}, err
	}
	if !known {
		return leafForm{noTrue: true, noFalse: true}, nil
	}
	return leafForm{pred: ArrayQuant(s.spec(e.Path), Op(e.Op), e.Insensitive, v), total: true}, nil
}

// matchForm lowers Path ==> 'tinql'. It mirrors likeForm: a parameterized
// statement lowers once with an empty-string stand-in so shape errors surface
// early, and the real binding is validated below. The TINQL text itself is
// not parsed here — expansions resolve against the executing snapshot's tin
// index dictionary, so bindMatches parses it once per execution. The
// isString guard keeps non-text rows out exactly like LIKE.
func (s *Statement) matchForm(e *sqlast.Expr, args []any) (leafForm, error) {
	return s.stringPatternForm(e, args, "==> query", Match)
}

func (s *Statement) subqueryCompareForm(e *sqlast.Expr) (leafForm, error) {
	sub := s.subquery(e.Subquery)
	if sub == nil {
		return leafForm{}, fmt.Errorf("query: missing prepared scalar subquery")
	}
	sem := semanticOrderOf(e.Path.Type)
	if sub.preview {
		p := Cmp(s.spec(e.Path), Op(e.Op), int64(0))
		p.sem = sem
		return leafForm{
			pred:  p,
			guard: s.c.not(IsNull(s.spec(e.Path))),
		}, nil
	}
	if !sub.exists || sub.hasNull || len(sub.values) == 0 {
		return leafForm{noTrue: true, noFalse: true}, nil
	}
	spec := s.spec(e.Path)
	p := Cmp(spec, Op(e.Op), sub.values[0])
	p.sem = sem
	return leafForm{
		pred:  p,
		guard: s.c.not(IsNull(spec)),
	}, nil
}

func (s *Statement) subqueryInForm(e *sqlast.Expr, spec string) (leafForm, error) {
	sub := s.subquery(e.Subquery)
	if sub == nil {
		return leafForm{}, fmt.Errorf("query: missing prepared IN subquery")
	}
	sem := semanticOrderOf(e.Path.Type)
	if sub.preview {
		p := In(spec, int64(0))
		p.sem = sem
		return leafForm{
			pred:  p,
			guard: s.c.not(IsNull(spec)),
		}, nil
	}
	if len(sub.values) == 0 && !sub.hasNull {
		// PostgreSQL 3VL: an empty IN subquery is FALSE for every row,
		// including NULL, so NOT IN over an empty subquery is total TRUE.
		return leafForm{pred: neverTrue(), total: true}, nil
	}
	p := In(spec, sub.values...)
	p.sem = sem
	return leafForm{
		pred:    p,
		guard:   s.c.not(IsNull(spec)),
		noFalse: sub.hasNull,
	}, nil
}

// compareForm builds the form of one comparison leaf.
func (s *Statement) compareForm(
	path *sqlast.PathExpr, op sqlast.CmpOp, operand sqlast.Operand, args []any,
) (leafForm, error) {
	spec := s.spec(path)
	value, known, err := s.operand(operand, args)
	if err != nil {
		return leafForm{}, err
	}
	if !known {
		// Comparison against NULL is UNKNOWN for every row, in both
		// directions. SQL spells the same thing "x = NULL", which the parser
		// refuses precisely because its reading depends on which semantics the
		// reader has in mind; a placeholder bound to nil is the one way the
		// shape can still arrive, and it means what SQL means.
		return leafForm{noTrue: true, noFalse: true}, nil
	}
	p := Cmp(spec, Op(op), value)
	p.sem = semanticOrderOf(path.Type)
	return leafForm{
		pred:  p,
		guard: s.c.not(IsNull(spec)),
	}, nil
}

// inForm builds the form of a membership leaf.
//
// A NULL among the alternatives is the shape SQL authors get wrong most often,
// so it is worth stating what it lowers to. "x IN (1, NULL)" is TRUE when x is
// 1 and UNKNOWN otherwise — never FALSE — because the unmatched NULL leaves the
// disjunction undecided. So the membership is built over the alternatives that
// are known, which answers TRUE exactly right, and the leaf is marked as never
// FALSE, which makes "x NOT IN (1, NULL)" the empty result SQL says it is.
func (s *Statement) inForm(e *sqlast.Expr, spec string, args []any) (leafForm, error) {
	values := s.c.boxes.alloc(len(e.List))[:0]
	nullAlternative := false
	for _, operand := range e.List {
		value, known, err := s.operand(operand, args)
		if err != nil {
			return leafForm{}, err
		}
		if !known {
			nullAlternative = true
			continue
		}
		values = append(values, value)
	}
	if len(values) == 0 && !nullAlternative {
		return leafForm{pred: neverTrue(), total: true}, nil
	}
	p := In(spec, values...)
	p.sem = semanticOrderOf(e.Path.Type)
	return leafForm{
		pred:    p,
		guard:   s.c.not(IsNull(spec)),
		noFalse: nullAlternative,
	}, nil
}

// operand resolves a literal or a bound placeholder to the typed value
// the internal literal compiler takes, reporting known=false for SQL NULL.
//
// Literal text is handed over by reference rather than copied: a parsed
// statement owns its own text, and the Statement owns the parse tree, so the
// spelling outlives every plan compiled from it. A bound argument is not
// owned by anything the statement can see, so its bytes are interned into the
// compiler's arena — which costs no allocation after the first bind of that
// shape and removes any question about whether database/sql may reuse the
// caller's buffer once the query returns.
func (s *Statement) operand(o sqlast.Operand, args []any) (any, bool, error) {
	switch o.Kind {
	case sqlast.OperandNull:
		return nil, false, nil
	case sqlast.OperandString:
		box := s.c.strs.one()
		*box = o.Text
		return box, true, nil
	case sqlast.OperandNumber:
		box := s.c.nums.one()
		*box = Number(o.Text)
		return box, true, nil
	case sqlast.OperandBool:
		// A bool needs no arena: Go interns the two boolean values, so boxing
		// one costs nothing.
		return o.Bool, true, nil
	case sqlast.OperandParam:
		return s.argument(args[o.Ordinal])
	default:
		return nil, false, fmt.Errorf("query: a JSON document is only an operand of '@>'")
	}
}

// argument converts one bound driver argument to a typed literal value.
//
// The pass-through cases return the caller's interface value rather than the
// type-switched local, which is the difference between reusing the box
// database/sql already made and allocating a second one on every bind.
func (s *Statement) argument(arg any) (any, bool, error) {
	switch v := arg.(type) {
	case nil:
		return nil, false, nil
	case *bool:
		if v == nil {
			return nil, false, nil
		}
		return arg, true, nil
	case *int64:
		if v == nil {
			return nil, false, nil
		}
		return arg, true, nil
	case *float64:
		if v == nil {
			return nil, false, nil
		}
		return arg, true, nil
	case *string:
		if v == nil {
			return nil, false, nil
		}
		return arg, true, nil
	case *Number:
		if v == nil {
			return nil, false, nil
		}
		return arg, true, nil
	case bool, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, float32, float64:
		return arg, true, nil
	case string:
		box := s.c.strs.one()
		*box = s.c.internString(v)
		return box, true, nil
	case *[]byte:
		if v == nil {
			return nil, false, nil
		}
		// Native bind slots borrow the request frame. Intern the literal
		// before the frame can be reused, just as for []byte arguments.
		box := s.c.strs.one()
		*box = s.c.intern(*v)
		return box, true, nil
	case []byte:
		// A byte slice binds as a string literal, not as a JSON document.
		// database/sql hands text through as []byte from several drivers'
		// conventions, and a document has its own operand ('@>') that takes it
		// verbatim from the statement rather than from an argument.
		box := s.c.strs.one()
		*box = s.c.intern(v)
		return box, true, nil
	case Number:
		box := s.c.nums.one()
		*box = Number(s.c.internString(string(v)))
		return box, true, nil
	case vibejson.RawValue:
		raw, ok := v.NumberBytes()
		if !ok {
			return nil, false, fmt.Errorf("query: raw SQL literal is not a JSON number")
		}
		box := s.c.nums.one()
		*box = Number(s.c.intern(raw))
		return box, true, nil
	default:
		return nil, false, fmt.Errorf(
			"query: cannot bind %T as a SQL literal; bind a bool, an integer, a float, "+
				"a string, a []byte, a query.Number, a vibejson.RawValue number, their pointer-shaped zero-copy "+
				"forms, or nil", arg)
	}
}

// --- boolean constants -----------------------------------------------------
//
// The engine already defines an empty conjunction as true and an empty
// disjunction as false, so the two constants need no new predicate kind and no
// new executor case: they are nodes the evaluator already reaches the right
// answer for, which is what makes folding them optional rather than required
// for correctness.

// neverTrue is the predicate no row satisfies.
func neverTrue() Predicate { return Predicate{kind: predOr} }

// alwaysTruePred is the predicate every row satisfies.
func alwaysTruePred() Predicate { return Predicate{kind: predAnd} }

func alwaysFalse(p Predicate) bool { return p.kind == predOr && len(p.kids) == 0 }
func alwaysTrue(p Predicate) bool  { return p.kind == predAnd && len(p.kids) == 0 }
