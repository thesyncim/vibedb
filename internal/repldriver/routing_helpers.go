package repldriver

import (
	"errors"
	"fmt"
	"math"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	vibejson "github.com/thesyncim/vibejson"
)

func containsRuntimeSQLPathComparison(expr *sqlast.Expr) bool {
	return expressionContainsRuntimeSQLPathComparison(expr, nil)
}

func expressionContainsRuntimeSQLPathComparison(
	expr *sqlast.Expr,
	seen []*sqlast.SelectStmt,
) bool {
	if expr == nil {
		return false
	}
	if expr.Kind == sqlast.ExprCompare && expr.RightPath != nil {
		return true
	}
	if sqlast.NullSafePathComparison(expr.ScalarLeft) != nil || sqlast.NullSafePathComparison(expr.ScalarRight) != nil {
		return true
	}
	for _, child := range expr.Kids {
		if expressionContainsRuntimeSQLPathComparison(child, seen) {
			return true
		}
	}
	return selectContainsRuntimeSQLPathComparison(expr.Subquery, seen)
}

func selectContainsRuntimeSQLPathComparison(
	statement *sqlast.SelectStmt,
	seen []*sqlast.SelectStmt,
) bool {
	if statement == nil {
		return false
	}
	for _, prior := range seen {
		if prior == statement {
			return false
		}
	}
	seen = append(seen, statement)
	if expressionContainsRuntimeSQLPathComparison(statement.Where, seen) ||
		expressionContainsRuntimeSQLPathComparison(statement.Having, seen) {
		return true
	}
	for i := range statement.From {
		relation := &statement.From[i]
		if relation.On != nil &&
			expressionContainsRuntimeSQLPathComparison(relation.On.Expr, seen) ||
			selectContainsRuntimeSQLPathComparison(relation.Query, seen) {
			return true
		}
	}
	if statement.With != nil {
		for i := range statement.With.CTEs {
			if selectContainsRuntimeSQLPathComparison(
				statement.With.CTEs[i].Query, seen,
			) {
				return true
			}
		}
	}
	return false
}

func flatInsertRawValueBytes(value vibejson.RawValue) ([]byte, bool) {
	raw := value.TrimSpace().Src
	if len(raw) == 0 {
		return nil, false
	}
	if raw[0] == '{' || raw[0] == '[' {
		if vibejson.Valid(raw) {
			return raw, true
		}
		return nil, false
	}
	return value.NumberBytes()
}

func operandValue(operand sqlast.Operand, args []any) (any, error) {
	switch operand.Kind {
	case sqlast.OperandParam:
		if operand.Ordinal >= len(args) {
			return nil, fmt.Errorf("vibedb: placeholder %d was not bound", operand.Ordinal+1)
		}
		arg := args[operand.Ordinal]
		switch value := arg.(type) {
		case nil, bool,
			int, int8, int16, int32, int64,
			uint, uint8, uint16, uint32, uint64:
			// Return the caller's existing interface box to avoid a second
			// allocation for every warm predicate bind.
			return arg, nil
		case float32:
			if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
				return nil, errors.New(
					"vibedb: numeric parameters must be finite JSON numbers")
			}
			return arg, nil
		case float64:
			if math.IsNaN(value) || math.IsInf(value, 0) {
				return nil, errors.New(
					"vibedb: numeric parameters must be finite JSON numbers")
			}
			return arg, nil
		case string:
			if !utf8.ValidString(value) {
				return nil, errors.New(
					"vibedb: a flat INSERT string must be valid UTF-8")
			}
			return arg, nil
		case query.Number:
			return arg, nil
		case vibejson.RawValue:
			if _, ok := flatInsertRawValueBytes(value); !ok {
				return nil, errors.New(
					"vibedb: raw scalar parameter must be a JSON number, object, or array")
			}
			return arg, nil
		case []byte:
			if !utf8.Valid(value) {
				return nil, errors.New(
					"vibedb: a flat INSERT string must be valid UTF-8")
			}
			return arg, nil
		case *bool:
			if value == nil {
				return nil, nil
			}
			return arg, nil
		case *int64:
			if value == nil {
				return nil, nil
			}
			return arg, nil
		case *float64:
			if value == nil {
				return nil, nil
			}
			if math.IsNaN(*value) || math.IsInf(*value, 0) {
				return nil, errors.New(
					"vibedb: numeric parameters must be finite JSON numbers")
			}
			return arg, nil
		case *string:
			if value == nil {
				return nil, nil
			}
			if !utf8.ValidString(*value) {
				return nil, errors.New(
					"vibedb: a flat INSERT string must be valid UTF-8")
			}
			return arg, nil
		case *query.Number:
			if value == nil {
				return nil, nil
			}
			return arg, nil
		default:
			return nil, fmt.Errorf("vibedb: %T is not a JSON scalar driver value", value)
		}
	case sqlast.OperandString:
		if !utf8.ValidString(operand.Text) {
			return nil, errors.New(
				"vibedb: a flat INSERT string must be valid UTF-8")
		}
		return operand.Text, nil
	case sqlast.OperandBool:
		return operand.Bool, nil
	case sqlast.OperandNumber:
		return query.Number(operand.Text), nil
	case sqlast.OperandNull:
		return nil, nil
	}
	return nil, errors.New("vibedb: flat INSERT values must be JSON scalars or placeholders")
}
