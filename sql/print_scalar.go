package sql

import "strconv"

// scalar prints e where an operator of at least the given precedence may
// follow or precede it: 1 concatenation, 2 addition, 3 multiplication, 4 a
// sign, 5 a cast or subscript.
func (p *printer) scalar(e *ScalarExpr, precedence int) {
	if e == nil {
		p.fail("a missing expression")
		return
	}
	if e.precedence() < precedence {
		p.group(e)
		return
	}
	switch e.Kind {
	case ScalarPath:
		p.path(e.Path)
	case ScalarLiteral:
		if e.Value.Type != SQLTypeUnknown {
			p.fail("a typed operand")
		}
		p.operand(e.Value)
	case ScalarNull:
		p.word("NULL")
	case ScalarUnary:
		switch e.Op {
		case ScalarNegative:
			p.word("-")
		case ScalarBitNot:
			p.word("~")
		default:
			p.word("+")
		}
		p.scalar(e.Left, 4)
	case ScalarBinary:
		p.binary(e)
	case ScalarAggregate:
		p.scalarAggregate(e)
	case ScalarCast:
		p.cast(e)
	case ScalarCase:
		p.word("CASE")
		if e.Left != nil {
			p.scalar(e.Left, 1)
		}
		for i := range e.Whens {
			p.word("WHEN")
			if when := &e.Whens[i]; when.Predicate != nil {
				p.expr(when.Predicate)
			} else {
				p.scalar(when.Match, 1)
			}
			p.word("THEN")
			p.scalar(e.Whens[i].Result, 1)
		}
		if e.Else != nil {
			p.word("ELSE")
			p.scalar(e.Else, 1)
		}
		p.word("END")
	case ScalarScore:
		p.word("SCORE()")
	case ScalarFunc:
		if e.Value.Text == "jsonb_build_array" && e.Value.Type == SQLTypeArray {
			p.word("ARRAY[")
			p.list(len(e.Whens), func(i int) { p.scalar(e.Whens[i].Result, 1) })
			p.raw("]")
			return
		}
		p.word(e.Value.Text)
		if len(e.Whens) == 0 && isNiladicBuiltinScalarFunc(e.Value.Text) {
			return
		}
		p.raw("(")
		p.list(len(e.Whens), func(i int) { p.scalar(e.Whens[i].Result, 1) })
		p.raw(")")
	case ScalarPredicate:
		if e.Predicate().Kind == ExprConstant {
			p.fail("a constant condition used as a value")
		}
		p.word("(")
		p.expr(e.Predicate())
		p.raw(")")
	case ScalarSubquery:
		if e.IsExists() {
			p.word("EXISTS")
		}
		p.subquery(e.Subquery())
	default:
		p.fail("an unknown expression")
	}
}

// precedence is the binding strength of e's own text.
func (e *ScalarExpr) precedence() int {
	switch e.Kind {
	case ScalarUnary:
		return 4
	case ScalarBinary:
		switch e.Op {
		case ScalarConcat, ScalarShiftLeft, ScalarShiftRight, ScalarBitAnd, ScalarBitOr, ScalarBitXor, ScalarVecCosineDist, ScalarVecL2Dist, ScalarVecInnerProduct:
			return 1
		case ScalarAdd, ScalarSubtract:
			return 2
		case ScalarMultiply, ScalarDivide, ScalarModulo:
			return 3
		}
	}
	return 5
}

func (p *printer) group(e *ScalarExpr) {
	if e.Kind == ScalarPredicate {
		p.scalar(e, 5)
		return
	}
	p.word("(")
	p.scalar(e, 1)
	p.raw(")")
}

func (p *printer) subquery(s *SelectStmt) {
	p.word("(")
	var spec *CorrelationSpec
	if s != nil {
		spec = s.Correlation
	}
	p.query(s, p.scope, spec)
	p.raw(")")
}

func (p *printer) binary(e *ScalarExpr) {
	if e.Op == ScalarSubscript {
		// A path would take the subscript as one more path segment.
		if e.Left.Kind == ScalarPath {
			p.group(e.Left)
		} else {
			p.scalar(e.Left, 5)
		}
		p.raw("[")
		p.scalar(e.Right, 1)
		p.raw("]")
		return
	}
	operator := binaryOpSpelling(e.Op)
	if operator == "" {
		if !e.Op.Conditional() {
			p.fail("a comparison used as a value")
			return
		}
		// The parser halves a longer argument list into the same nested pairs.
		p.word([...]string{"COALESCE(", "GREATEST(", "LEAST(", "NULLIF("}[e.Op-ScalarCoalesce])
		p.scalar(e.Left, 1)
		p.raw(",")
		p.scalar(e.Right, 1)
		p.raw(")")
		return
	}
	precedence := e.precedence()
	p.scalar(e.Left, precedence)
	p.word(operator)
	p.scalar(e.Right, precedence+1)
}

func (p *printer) cast(e *ScalarExpr) {
	if e.TypedConstant {
		p.typedConstant(e.Cast, e.CastHint, e.Left.Value)
		return
	}
	if e.FunctionalCast {
		p.word(numericTypeName(e.CastHint))
		p.raw("(")
		p.scalar(e.Left, 1)
		p.raw(")")
		return
	}
	if e.Cast == ScalarCastText && e.CastHint == ScalarCastHintNone && e.Left.Kind == ScalarPath && e.Left.Path.textStep() {
		p.word("(")
		p.printPath(e.Left.Path, true)
		p.raw(")")
		return
	}
	if e.Left.Kind == ScalarLiteral && e.Left.Value.Kind == OperandBool {
		// A condition reads TRUE as complete before it sees a ::.
		p.word("CAST(")
		p.operand(e.Left.Value)
		p.word("AS ")
		defer p.raw(")")
	} else {
		p.scalar(e.Left, 5)
		p.raw("::")
	}
	switch e.Cast {
	case ScalarCastText:
		p.raw(textTypeName(e.CastHint))
		if e.CastHint == ScalarCastHintBPChar && e.TypeMod > 0 {
			p.raw("(")
			p.raw(strconv.Itoa(int(e.TypeMod)))
			p.raw(")")
		}
	case ScalarCastNumeric:
		p.raw(numericTypeName(e.CastHint))
	case ScalarCastBoolean:
		p.raw("bool")
	case ScalarCastJSON:
		if e.CastHint == ScalarCastHintJSONB {
			p.raw("jsonb")
		} else {
			p.raw("json")
		}
	case ScalarCastArray:
		if e.CastHint == ScalarCastHintName {
			p.raw("name[]")
		} else {
			p.raw("text[]")
		}
	case ScalarCastVector:
		p.raw("vector")
	}
}

var binaryOpSpellings = [...]struct {
	op   ScalarOp
	text string
}{
	{ScalarAdd, "+"}, {ScalarSubtract, "-"}, {ScalarMultiply, "*"},
	{ScalarDivide, "/"}, {ScalarModulo, "%"}, {ScalarConcat, "||"},
	{ScalarShiftLeft, "<<"}, {ScalarShiftRight, ">>"},
	{ScalarBitAnd, "&"}, {ScalarBitOr, "|"}, {ScalarBitXor, "#"},
	{ScalarVecCosineDist, "<=>"}, {ScalarVecL2Dist, "<->"}, {ScalarVecInnerProduct, "<#>"},
}

func binaryOpSpelling(op ScalarOp) string {
	for _, e := range binaryOpSpellings {
		if e.op == op {
			return e.text
		}
	}
	return ""
}

func textTypeName(hint ScalarCastHint) string {
	if hint == ScalarCastHintBPChar {
		return "bpchar"
	}
	if hint == ScalarCastHintQChar {
		return `"char"`
	}
	if hint == ScalarCastHintName {
		return "name"
	}
	if s := [...]string{
		ScalarCastHintInterval: "interval", ScalarCastHintTimestamp: "timestamp",
		ScalarCastHintTimestamptz: "timestamptz", ScalarCastHintOther: "date",
	}[min(hint, ScalarCastHintOther)]; s != "" {
		return s
	}
	return "text"
}

func numericTypeName(hint ScalarCastHint) string {
	if hint == ScalarCastHintOID {
		return "oid"
	}
	if hint >= ScalarCastHintInt2 && hint <= ScalarCastHintFloat8 {
		return [...]string{"int2", "int4", "int8", "float4", "float8"}[hint-ScalarCastHintInt2]
	}
	return "numeric"
}

// typedConstant prints type 'literal', which is not the cast 'literal'::type:
// only the former has a type before the statement is planned.
func (p *printer) typedConstant(target ScalarCastTarget, hint ScalarCastHint, value Operand) {
	text := value.Text
	switch target {
	case ScalarCastText:
		if hint == ScalarCastHintBPChar {
			p.word("char")
		} else {
			p.word(textTypeName(hint))
		}
	case ScalarCastBoolean:
		p.word("bool")
		text = strconv.FormatBool(value.Bool)
	case ScalarCastNumeric:
		p.word(numericTypeName(hint))
	default:
		p.fail("a constant of an unknown type")
	}
	p.str(text)
}

func (p *printer) aggregate(
	agg AggKind, distinct bool, path *PathExpr, argument *ScalarExpr,
	separator string, order []WindowOrderTerm, filter *Expr,
) {
	p.word(agg.OutputName())
	p.raw("(")
	if distinct {
		p.word("DISTINCT")
	}
	p.argument(agg == AggCount, path, argument)
	if agg == AggStringAgg {
		p.raw(",")
		p.str(separator)
	}
	p.windowOrder(order)
	p.raw(")")
	if filter != nil {
		p.word("FILTER (WHERE")
		p.expr(filter)
		p.raw(")")
	}
}

// argument prints one aggregate or window argument; count(*) has none.
func (p *printer) argument(star bool, path *PathExpr, scalar *ScalarExpr) {
	switch {
	case scalar != nil:
		p.scalar(scalar, 1)
	case path == nil && star:
		p.word("*")
	default:
		p.path(path)
	}
}

// scalarAggregate unpacks the aggregate that newAggregateCall packs into the
// general expression fields.
func (p *printer) scalarAggregate(e *ScalarExpr) {
	var orderBuf [4]WindowOrderTerm
	var order []WindowOrderTerm
	if len(e.Whens) <= len(orderBuf) {
		order = orderBuf[:len(e.Whens)]
	} else {
		order = make([]WindowOrderTerm, len(e.Whens))
	}
	for i := range e.Whens {
		order[i].Scalar = e.Whens[i].Match
		if tag := e.Whens[i].Result; tag != nil && len(tag.Value.Text) > 0 {
			order[i].Desc = tag.Value.Text[0] == 'D'
			switch tag.Value.Text[len(tag.Value.Text)-1] {
			case 'F':
				order[i].Nulls = WindowNullsFirst
			case 'L':
				order[i].Nulls = WindowNullsLast
			}
		}
	}
	var filter *Expr
	if e.Right != nil {
		filter = e.Right.Whens[0].Predicate
	}
	p.aggregate(e.Agg, e.TypedConstant, e.Path, e.Left, e.Value.Text, order, filter)
}

// --- windows --------------------------------------------------------------

func (p *printer) window(w *WindowExpr) {
	p.word(w.Kind.OutputName())
	p.raw("(")
	if w.Distinct {
		p.word("DISTINCT")
	}
	switch w.Kind {
	case WindowRowNumber, WindowRank, WindowDenseRank, WindowPercentRank, WindowCumeDist:
	case WindowNTile:
		p.operand(w.Buckets)
	default:
		p.argument(w.Kind == WindowCount, w.Argument, w.ArgumentScalar)
	}
	if w.HasNth {
		p.raw(",")
		p.operand(w.Nth)
	}
	if w.HasOffset {
		p.raw(",")
		p.operand(w.Offset)
	}
	if w.HasDefault {
		p.raw(",")
		if w.DefaultNull {
			p.word("NULL")
		} else {
			p.operand(w.Default)
		}
	}
	p.raw(")")
	if w.FromLast {
		p.word("FROM LAST")
	}
	if w.IgnoreNulls {
		p.word("IGNORE NULLS")
	}
	p.word("OVER")
	if w.DirectName {
		p.ident(w.Spec.Name)
	} else {
		p.windowSpec(&w.Spec)
	}
}

func (p *printer) windowSpec(spec *WindowSpec) {
	p.word("(")
	if spec.Name != "" {
		p.ident(spec.Name)
	}
	if len(spec.PartitionBy) != 0 && !spec.PartitionInherited {
		p.word("PARTITION BY")
		p.list(len(spec.PartitionBy), func(i int) {
			var scalar *ScalarExpr
			if len(spec.PartitionScalars) != 0 {
				scalar = spec.PartitionScalars[i]
			}
			p.key(spec.PartitionBy[i], scalar)
		})
	}
	if !spec.OrderInherited {
		p.windowOrder(spec.OrderBy)
	}
	if frame := &spec.Frame; frame.Explicit && !spec.FrameInherited {
		p.word([...]string{"ROWS", "GROUPS", "RANGE"}[frame.Unit])
		p.word("BETWEEN")
		p.frameBound(&frame.Start)
		p.word("AND")
		p.frameBound(&frame.End)
		if frame.ExclusionExplicit {
			p.word([...]string{
				"EXCLUDE NO OTHERS", "EXCLUDE CURRENT ROW", "EXCLUDE GROUP", "EXCLUDE TIES",
			}[frame.Exclusion])
		}
	}
	p.raw(")")
}

func (p *printer) windowOrder(terms []WindowOrderTerm) {
	if len(terms) == 0 {
		return
	}
	p.word("ORDER BY")
	p.list(len(terms), func(i int) {
		p.key(terms[i].Path, terms[i].Scalar)
		p.direction(terms[i].Desc, terms[i].Nulls)
	})
}

func (p *printer) frameBound(bound *WindowFrameBound) {
	if bound.Kind == WindowPreceding || bound.Kind == WindowFollowing {
		p.operand(bound.Offset)
	}
	p.word([...]string{
		"UNBOUNDED PRECEDING", "PRECEDING", "CURRENT ROW", "FOLLOWING", "UNBOUNDED FOLLOWING",
	}[bound.Kind])
}
