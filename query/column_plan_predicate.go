package query

import (
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func flipCmpOp(op sqlast.CmpOp) sqlast.CmpOp {
	switch op {
	case sqlast.OpLt:
		return sqlast.OpGt
	case sqlast.OpLe:
		return sqlast.OpGe
	case sqlast.OpGt:
		return sqlast.OpLt
	case sqlast.OpGe:
		return sqlast.OpLe
	}
	return op
}

func (c *colCompiler) compare(op sqlast.CmpOp, x, y *colExpr) *colExpr {
	if x == nil || y == nil || !x.unify(y) {
		return nil
	}
	if x.op == colOpConst && y.op != colOpConst {
		x, y = y, x
		op = flipCmpOp(op)
	}
	return &colExpr{op: colOpCompare, cmp: op, typ: colType{kind: colBool}, kids: []*colExpr{x, y}}
}

// subject compiles the left side of a predicate's leaf.
func (c *colCompiler) subject(e *sqlast.Expr) *colExpr {
	if e.Agg != sqlast.AggNone {
		return c.aggregate(e.Agg, e.AggDistinct, e.Path, nil, nil, false)
	}
	if c.post {
		return c.key(func(p *colCompiler) *colExpr { return p.path(e.Path) })
	}
	return c.path(e.Path)
}

// predicate compiles a condition. Subquery memberships are where's to compile.
func (c *colCompiler) predicate(e *sqlast.Expr) *colExpr {
	if e == nil {
		return nil
	}
	boolean := colType{kind: colBool}
	switch e.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr:
		out := &colExpr{op: colOpAnd, typ: boolean}
		if e.Kind == sqlast.ExprOr {
			out.op = colOpOr
		}
		for _, kid := range e.Kids {
			x := c.predicate(kid)
			if x == nil {
				return nil
			}
			out.kids = append(out.kids, x)
		}
		return out
	case sqlast.ExprNot:
		x := c.predicate(e.Kids[0])
		if x == nil {
			return nil
		}
		return &colExpr{op: colOpNot, typ: boolean, kids: []*colExpr{x}}
	case sqlast.ExprConstant:
		if e.Value.Kind != sqlast.OperandBool {
			return nil
		}
		return colConst(boolean, colBit(e.Value.Bool != e.Negated))
	case sqlast.ExprCompare:
		x := c.subject(e)
		if x == nil {
			return nil
		}
		switch {
		case e.RightPath != nil:
			if c.post {
				return nil
			}
			return c.compare(e.Op, x, c.path(e.RightPath))
		case e.Subquery != nil:
			return c.compare(e.Op, x, c.single(e.Subquery))
		}
		return c.compare(e.Op, x, c.operand(&e.Value, x.typ))
	case sqlast.ExprScalarCompare:
		x, y := c.pair(e.ScalarLeft, e.ScalarRight, colType{})
		return c.compare(e.Op, x, y)
	case sqlast.ExprIsNull:
		if x := c.subject(e); x != nil {
			return &colExpr{op: colOpIsNull, typ: boolean, negated: e.Negated, kids: []*colExpr{x}}
		}
	case sqlast.ExprScalarIsNull:
		if x := c.scalar(e.ScalarLeft, colType{}); x != nil {
			return &colExpr{op: colOpIsNull, typ: boolean, negated: e.Negated, kids: []*colExpr{x}}
		}
	case sqlast.ExprScalarTruth:
		if x := c.scalar(e.ScalarLeft, boolean); x != nil && x.typ.kind == colBool {
			if e.Negated {
				return &colExpr{op: colOpNot, typ: boolean, kids: []*colExpr{x}}
			}
			return x
		}
	case sqlast.ExprBetween:
		x := c.subject(e)
		if x == nil || len(e.List) != 2 {
			return nil
		}
		low := c.compare(sqlast.OpGe, x, c.operand(&e.List[0], x.typ))
		high := c.compare(sqlast.OpLe, x, c.operand(&e.List[1], x.typ))
		if low == nil || high == nil {
			return nil
		}
		out := &colExpr{op: colOpAnd, typ: boolean, kids: []*colExpr{low, high}}
		if e.Negated {
			out = &colExpr{op: colOpNot, typ: boolean, kids: []*colExpr{out}}
		}
		return out
	case sqlast.ExprIn:
		x := c.subject(e)
		if x == nil || e.Subquery != nil || len(e.List) == 0 || len(e.List) > 32 ||
			x.typ.kind != colText && !x.typ.integral() {
			return nil
		}
		out := &colExpr{op: colOpIn, typ: boolean, negated: e.Negated, kids: []*colExpr{x}}
		for i := range e.List {
			if e.List[i].Kind == sqlast.OperandParam {
				return nil
			}
			y := c.operand(&e.List[i], x.typ)
			if y == nil || !x.unify(y) {
				return nil
			}
			out.list = append(out.list, *y)
		}
		return out
	case sqlast.ExprLike:
		x := c.subject(e)
		if x == nil || x.typ.kind != colText || e.Insensitive || e.Value.Kind != sqlast.OperandString ||
			strings.Contains(e.Value.Text, `\`) {
			return nil
		}
		out := &colExpr{op: colOpLike, typ: boolean, negated: e.Negated, kids: []*colExpr{x}}
		out.like.compile(e.Value.Text)
		return out
	}
	return nil
}

// where splits e into conditions and places each as early as it may run. on is
// the LEFT JOIN that e belongs to, or -1.
func (c *colCompiler) where(e *sqlast.Expr, on int) bool {
	if e == nil {
		return true
	}
	switch {
	case e.Kind == sqlast.ExprAnd:
		for _, kid := range e.Kids {
			if !c.where(kid, on) {
				return false
			}
		}
		return true
	case e.Kind == sqlast.ExprExists && !e.Negated:
		return c.semi(e.Subquery, nil, false, on)
	case e.Kind == sqlast.ExprNot && e.Kids[0].Kind == sqlast.ExprExists:
		return c.semi(e.Kids[0].Subquery, nil, true, on)
	case e.Kind == sqlast.ExprIn && e.Subquery != nil:
		return !e.Negated && c.semi(e.Subquery, e.Path, false, on)
	}
	return c.condition(c.predicate(e), on)
}
