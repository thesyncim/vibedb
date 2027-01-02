package driver

import (
	"errors"
	"math/bits"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

// computedArgs are the parameters a statement computes from its own, such as
// the key in id = $1 + 1. They follow the caller's arguments.
type computedArgs struct {
	operands []sqlast.ComputedOperand
	query    *query.Statement // one column per operand, over no table
	exec     query.Exec
	integers []int64
}

// bindComputedOperands moves the constant expressions that WHERE compares
// columns with into computed parameters, once the column types are known.
func (s *stmt) bindComputedOperands(src string, tree *sqlast.Statement, declared []query.ParameterType) error {
	c := s.conn
	if c.constantFunction == nil {
		c.constantFunction = func(function string) bool {
			return functionDependence(function)&dependsLocal == 0 && !c.customFunction(function)
		}
	}
	operands := sqlast.BindComputedOperands(nil, tree, s.paramColumnTypes, c.constantFunction)
	if len(operands) == 0 {
		return nil
	}
	columns := make([]sqlast.ResultColumn, len(operands))
	for i, o := range operands {
		columns[i] = sqlast.ResultColumn{Scalar: o.Expr, Pos: o.Expr.Pos}
	}
	compiled, err := query.PrepareParsedStatementWithParameterTypes(src, &sqlast.SelectStmt{Columns: columns, Params: s.params}, declared)
	if err != nil {
		return err
	}
	s.computed = &computedArgs{operands: operands, query: compiled, integers: make([]int64, len(operands))}
	if cap(c.args) < s.params+len(operands) {
		c.args = make([]any, 0, s.params+len(operands))
	}
	return s.applyPreparedParamTypes(compiled, 0)
}

func (c *conn) customFunction(name string) bool {
	return visibleFunctions(c.functionRegistry(), c.exec.Options.Extensions).has(name)
}

// completeArgs coerces the caller's arguments and appends the computed ones.
// They are valid until the next call.
func (s *stmt) completeArgs(args []any) ([]any, error) {
	if s == nil {
		return args, nil
	}
	if len(s.paramColumnTypes) != 0 {
		if err := CoerceParameters(args, s.paramColumnTypes, s.conn.transactionNow()); err != nil {
			return args, err
		}
	}
	if s.computed == nil {
		return args, nil
	}
	return s.computed.append(args, s.conn)
}

func (a *computedArgs) append(args []any, c *conn) ([]any, error) {
	c.exprEnv().bind(&a.exec.Options)
	row, err := a.query.RunInto(&a.exec, query.Source{}, args)
	if err != nil {
		return args, err
	}
	if !row.Next() {
		return args, errors.New("vibedb: internal: constant expressions returned no row")
	}
	given := len(args)
	for i := range a.operands {
		cell := row.Cell(i)
		var value any
		switch cell.Kind() {
		case query.TypeNull:
		case query.TypeNumber:
			if n, ok := cell.Int64(); ok {
				a.integers[i] = n
				value = &a.integers[i]
			} else {
				value = query.Number(cell.JSON())
			}
		case query.TypeBool:
			value, _ = cell.Bool()
		default:
			text, ok := cell.TextBytes()
			if !ok {
				return args[:given], errors.New("vibedb: internal: constant expression has no scalar value")
			}
			operand, err := sqlast.CoerceUnknown(a.operands[i].Type, string(text), c.transactionNow())
			if err != nil {
				return args[:given], err
			}
			if value = operand.Text; operand.Kind == sqlast.OperandNumber {
				value = query.Number(operand.Text)
			}
		}
		args = append(args, value)
	}
	return args, nil
}

// integer returns the i-th computed parameter if it is a sum, a difference or
// a product of integers. ok is false for everything else, a value out of range
// included, which append computes or refuses.
func (a *computedArgs) integer(i int, params [2]int64, paramCount int) (n int64, ok bool) {
	if i >= len(a.operands) {
		return 0, false
	}
	n, _, ok = a.arithmetic(a.operands[i].Expr, params, paramCount)
	return n, ok
}

// arithmetic evaluates e and reports whether it is a bigint. A parameter
// without a declared type passes for an integer, the narrower of the two.
func (a *computedArgs) arithmetic(e *sqlast.ScalarExpr, params [2]int64, paramCount int) (n int64, big, ok bool) {
	switch {
	case e == nil:
		return 0, false, false
	case e.Kind == sqlast.ScalarLiteral:
		t := sqlast.OperandType(e.Value)
		if e.Value.Kind == sqlast.OperandParam {
			t = a.query.ParameterType(e.Value.Ordinal).SQLType()
		}
		if t != sqlast.SQLTypeInt4 && t != sqlast.SQLTypeInt8 && t != sqlast.SQLTypeUnknown {
			return 0, false, false
		}
		big = t == sqlast.SQLTypeInt8
		n, ok = extractInt64OperandRaw(e.Value, params, paramCount)
	case e.Kind == sqlast.ScalarBinary:
		x, xBig, xOK := a.arithmetic(e.Left, params, paramCount)
		y, yBig, yOK := a.arithmetic(e.Right, params, paramCount)
		if !xOK || !yOK {
			return 0, false, false
		}
		big = xBig || yBig
		switch e.Op {
		case sqlast.ScalarAdd:
			n = x + y
			ok = (n > x) == (y > 0)
		case sqlast.ScalarSubtract:
			n = x - y
			ok = (n < x) == (y > 0)
		case sqlast.ScalarMultiply:
			hi, lo := bits.Mul64(uint64(x), uint64(y))
			hi -= uint64(x>>63)&uint64(y) + uint64(y>>63)&uint64(x)
			n = int64(lo)
			ok = int64(hi) == n>>63
		}
	}
	return n, big, ok && (big || n == int64(int32(n)))
}

func (a *computedArgs) close() {
	a.query.Release()
	a.exec.Release()
}
