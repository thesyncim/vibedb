package sql

func (p *printer) expr(e *Expr) {
	if e == nil {
		p.fail("a missing condition")
		return
	}
	switch e.Kind {
	case ExprAnd, ExprOr:
		p.boolean(e)
	case ExprNot:
		if len(e.Kids) != 1 {
			p.fail("a NOT condition without one operand")
			return
		}
		p.word("NOT (")
		p.expr(e.Kids[0])
		p.raw(")")
	case ExprConstant:
		p.operand(e.Value)
	case ExprExists:
		p.word("EXISTS")
		p.subquery(e.Subquery)
	case ExprCompare:
		p.leaf(e)
		p.comparison(e.Op)
		switch {
		case e.Subquery != nil:
			p.subquery(e.Subquery)
		case e.RightPath != nil:
			p.path(e.RightPath)
		default:
			p.operand(e.Value)
		}
	case ExprIn:
		p.leaf(e)
		p.not(e)
		p.word("IN")
		if e.Subquery != nil {
			p.subquery(e.Subquery)
			return
		}
		p.paren(func() { p.operands(e.List) })
	case ExprBetween:
		if len(e.List) != 2 {
			p.fail("a BETWEEN condition without two bounds")
			return
		}
		p.leaf(e)
		p.not(e)
		p.word("BETWEEN")
		p.operand(e.List[0])
		p.word("AND")
		p.operand(e.List[1])
	case ExprIsNull, ExprScalarIsNull, ExprIsMissing:
		if e.Kind == ExprScalarIsNull {
			p.left(e.ScalarLeft)
		} else {
			p.leaf(e)
		}
		p.word("IS")
		p.not(e)
		if e.Kind == ExprIsMissing {
			p.word("MISSING")
		} else {
			p.word("NULL")
		}
	case ExprContains:
		p.path(e.Path)
		p.word("@>")
		switch {
		case len(e.List) != 0:
			p.array(e.List)
		case e.Value.Kind == OperandJSON:
			p.str(e.Value.Text)
		default:
			p.operand(e.Value)
		}
	case ExprLike:
		if e.ScalarLeft != nil {
			p.left(e.ScalarLeft)
		} else {
			p.path(e.Path)
		}
		p.not(e)
		if e.Insensitive {
			p.word("ILIKE")
		} else {
			p.word("LIKE")
		}
		if e.ScalarRight != nil {
			p.group(e.ScalarRight)
		} else {
			p.operand(e.Value)
		}
	case ExprRegex:
		p.path(e.Path)
		idx := 0
		if e.Insensitive {
			idx |= 1
		}
		if e.Negated {
			idx |= 2
		}
		p.word([...]string{"~", "~*", "!~", "!~*"}[idx])
		p.operand(e.Value)
	case ExprJSONExists:
		p.path(e.Path)
		switch {
		case e.List == nil:
			if e.Value.Type != SQLTypeUnknown {
				p.fail("a typed operand")
			}
			p.word("?")
			p.operand(e.Value)
			return
		case e.Insensitive:
			p.word("?&")
		default:
			p.word("?|")
		}
		p.array(e.List)
	case ExprMatch:
		p.path(e.Path)
		p.not(e)
		p.word("==>")
		p.operand(e.Value)
	case ExprArrayQuant:
		p.quantified(e)
	case ExprScalarCompare:
		p.scalarComparison(e)
	case ExprScalarTruth:
		p.truth(e)
	default:
		p.fail("an unknown condition")
	}
}

func (p *printer) not(e *Expr) {
	if e.Negated {
		p.word("NOT")
	}
}

func (p *printer) comparison(op CmpOp) {
	p.word([...]string{"=", "<>", "<", "<=", ">", ">="}[op])
}

func (p *printer) array(ops []Operand) {
	p.word("ARRAY[")
	p.operands(ops)
	p.raw("]")
}

// leaf prints the stored value or aggregate a simple condition tests.
func (p *printer) leaf(e *Expr) {
	if e.Agg != AggNone {
		p.aggregate(e.Agg, e.AggDistinct, e.Path, nil, "", nil, nil)
		return
	}
	p.path(e.Path)
}

// left prints the computed value a condition tests. A bare path or aggregate
// would read as a simple condition, so it takes parentheses.
func (p *printer) left(e *ScalarExpr) {
	if e != nil && (e.Kind == ScalarPath || e.Kind == ScalarAggregate) {
		p.group(e)
		return
	}
	p.scalar(e, 1)
}

func (p *printer) scalarComparison(e *Expr) {
	lowered := *e
	if !lowered.lowerConstantPathComparison() {
		lowered.lowerTextPathEquality()
	}
	p.left(e.ScalarLeft)
	p.comparison(e.Op)
	if lowered.Kind == ExprScalarCompare {
		p.scalar(e.ScalarRight, 1)
		return
	}
	// The plain spelling would become a stored-path comparison.
	p.word("ANY(ARRAY[")
	p.scalar(e.ScalarRight, 1)
	p.raw("])")
}

func (p *printer) quantified(e *Expr) {
	switch {
	case e.Path != nil && e.ScalarRight != nil:
		p.leaf(e)
	case e.ScalarLeft != nil:
		p.left(e.ScalarLeft)
	default:
		p.operand(e.Value)
	}
	p.comparison(e.Op)
	if e.Insensitive {
		p.word("ALL(")
	} else {
		p.word("ANY(")
	}
	if e.ScalarRight != nil {
		p.scalar(e.ScalarRight, 1)
	} else {
		p.path(e.Path)
	}
	p.raw(")")
}

// truth prints a value used as a condition, and the comparisons and tests
// that the parser lowers to one.
func (p *printer) truth(e *Expr) {
	value := e.ScalarLeft
	if tested, truth, ok := value.booleanTest(); ok {
		p.left(tested)
		p.word("IS")
		p.not(e)
		p.operand(Operand{Kind: OperandBool, Bool: truth})
		return
	}
	if e.Negated {
		p.fail("a negated value")
		return
	}
	if value.Kind == ScalarBinary {
		if operator := binaryTruthOperator(value.Op); operator != "" {
			p.left(value.Left)
			p.word(operator)
			p.scalar(value.Right, 1)
			return
		}
	}
	p.group(value)
}

var binaryTruthOps = [...]struct {
	op   ScalarOp
	text string
}{
	{ScalarDistinct, "IS DISTINCT FROM"},
	{ScalarNotDistinct, "IS NOT DISTINCT FROM"},
	{ScalarOverlaps, "&&"},
	{ScalarTSMatch, "@@"},
}

func binaryTruthOperator(op ScalarOp) string {
	for _, entry := range binaryTruthOps {
		if entry.op == op {
			return entry.text
		}
	}
	return ""
}

// booleanTest recognises the CASE that scalarBooleanTest builds for IS TRUE and
// IS FALSE.
func (e *ScalarExpr) booleanTest() (tested *ScalarExpr, truth, ok bool) {
	if e.Kind != ScalarCase || e.Left != nil || len(e.Whens) != 1 ||
		!e.Whens[0].Result.isBoolLiteral(true) || !e.Else.isBoolLiteral(false) {
		return nil, false, false
	}
	test := e.Whens[0].Predicate
	if test == nil {
		return nil, false, false
	}
	if truth = test.Kind != ExprNot; !truth {
		if len(test.Kids) != 1 || test.Kids[0] == nil {
			return nil, false, false
		}
		test = test.Kids[0]
	}
	return test.ScalarLeft, truth, test.Kind == ExprScalarTruth && !test.Negated
}

func (e *ScalarExpr) isBoolLiteral(value bool) bool {
	return e != nil && e.Kind == ScalarLiteral && e.Value.Kind == OperandBool && e.Value.Bool == value
}

// boolean prints an AND or OR. The parser lowers membership, ranges and row
// comparisons to one with a shared left side; such a run prints in its own
// form again, because repeating the left side would evaluate it, and number
// its placeholders, more than once.
func (p *printer) boolean(e *Expr) {
	joiner := "OR"
	if e.Kind == ExprAnd {
		joiner = "AND"
	}
	for i := 0; i < len(e.Kids); {
		if i > 0 {
			p.word(joiner)
		}
		kids := e.Kids[i:]
		if n := rowComparisonRun(e.Kind, kids); n > 1 {
			p.rowComparison(kids[:n])
			i += n
			continue
		}
		if n := sharedLeftRun(kids); n > 1 {
			i += p.sharedLeft(e.Kind, kids[:n])
			continue
		}
		if kid := e.Kids[i]; kid.Kind == ExprOr && e.Kind == ExprAnd {
			p.word("(")
			p.expr(kid)
			p.raw(")")
		} else if kid.Kind == e.Kind {
			p.fail("a nested condition that the parser flattens")
		} else {
			p.expr(kid)
		}
		i++
	}
}

type sharedKey struct {
	path   *PathExpr
	scalar *ScalarExpr
}

// sharedNode identifies the left side that a lowered comparison shares with
// its neighbours.
func (e *Expr) sharedNode() sharedKey {
	switch {
	case e.Kind == ExprCompare && e.Subquery == nil && e.Path != nil:
		return sharedKey{path: e.Path}
	case e.Kind == ExprScalarCompare && e.ScalarLeft != nil:
		if left := e.ScalarLeft; left.Path != nil {
			return sharedKey{path: left.Path}
		}
		return sharedKey{scalar: e.ScalarLeft}
	}
	return sharedKey{}
}

func sharedLeftRun(kids []*Expr) int {
	node := kids[0].sharedNode()
	if node == (sharedKey{}) {
		return 0
	}
	n := 1
	for n < len(kids) && kids[n].sharedNode() == node {
		n++
	}
	return n
}

// sharedLeft prints the first lowered comparison in a run that shares one left
// side and answers how many conditions it covered.
func (p *printer) sharedLeft(kind ExprKind, kids []*Expr) int {
	first := kids[0]
	computed := true
	n := 0
	for _, kid := range kids {
		if kid.Op != first.Op {
			break
		}
		computed = computed && kid.Kind == ExprScalarCompare
		n++
	}
	if kind == ExprAnd && n == 1 && first.Op == OpGe && kids[1].Op == OpLe &&
		computed && kids[1].Kind == ExprScalarCompare {
		p.left(first.ScalarLeft)
		p.word("BETWEEN")
		p.scalar(first.ScalarRight, 1)
		p.word("AND")
		p.scalar(kids[1].ScalarRight, 1)
		return 2
	}
	if n == 1 {
		p.fail("conditions that share one operand")
		return len(kids)
	}
	membership := kind == ExprOr && first.Op == OpEq && !computed
	switch {
	case computed:
		p.left(first.ScalarLeft)
	case first.Kind == ExprScalarCompare:
		p.scalar(first.ScalarLeft, 5)
	default:
		p.leaf(first)
	}
	if membership {
		// A computed item keeps the list from becoming a stored-path IN; a
		// parenthesis makes the first item one.
		p.word("IN (")
	} else {
		p.comparison(first.Op)
		if kind == ExprAnd {
			p.word("ALL(ARRAY[")
		} else {
			p.word("ANY(ARRAY[")
		}
	}
	p.list(n, func(i int) {
		kid := kids[i]
		parenthesis := membership && i == 0
		if parenthesis {
			p.word("(")
		}
		switch {
		case kid.Kind == ExprScalarCompare:
			p.scalar(kid.ScalarRight, 1)
		case kid.RightPath != nil:
			p.path(kid.RightPath)
		default:
			p.operand(kid.Value)
		}
		if parenthesis {
			p.raw(")")
		}
	})
	if membership {
		p.raw(")")
	} else {
		p.raw("])")
	}
	return n
}

// rowComparisonRun counts the leading branches that lower one ordered row
// comparison: a < 1 OR a = 1 AND b < 2 shares a's path between branches.
func rowComparisonRun(kind ExprKind, kids []*Expr) int {
	if kind != ExprOr || kids[0].Kind != ExprCompare || kids[0].Path == nil {
		return 0
	}
	n := 1
	for n < len(kids) {
		branch := kids[n]
		if branch.Kind != ExprAnd || len(branch.Kids) != n+1 {
			break
		}
		for i, kid := range branch.Kids[:n] {
			if kid.Kind != ExprCompare || kid.Op != OpEq || kid.Path != rowColumn(kids, i).Path {
				return n
			}
		}
		if rowColumn(kids, n).Kind != ExprCompare {
			break
		}
		n++
	}
	return n
}

func rowColumn(branches []*Expr, i int) *Expr {
	if i == 0 {
		return branches[0]
	}
	return branches[i].Kids[i]
}

func (p *printer) rowComparison(branches []*Expr) {
	p.paren(func() { p.list(len(branches), func(i int) { p.path(rowColumn(branches, i).Path) }) })
	p.comparison(rowColumn(branches, len(branches)-1).Op)
	p.paren(func() { p.list(len(branches), func(i int) { p.operand(rowColumn(branches, i).Value) }) })
}
