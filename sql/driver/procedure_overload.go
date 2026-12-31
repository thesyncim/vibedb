package driver

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	ast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibeexpr/sqlfunc"
)

func resolveProcedureOverload(name string, overloads []Procedure, ops []ast.Operand, args []any) (*Procedure, bool, error) {
	idx, deferred, err := resolveProcedureOverloadIdx(name, len(overloads), func(i int) []sqlfunc.ParamSpec {
		return overloads[i].spec.Params
	}, ops, args)
	if err != nil || deferred {
		return nil, deferred, err
	}
	return &overloads[idx], false, nil
}

// ResolveProcedureSpecOverload picks the best-matching overload among specs
// sharing name. When bound args are nil and placeholders leave a tie, it
// returns (nil, true, nil) so callers can defer resolution until execution.
func ResolveProcedureSpecOverload(name string, specs []sqlfunc.FuncSpec, ops []ast.Operand, args []any) (*sqlfunc.FuncSpec, bool, error) {
	idx, deferred, err := resolveProcedureOverloadIdx(name, len(specs), func(i int) []sqlfunc.ParamSpec {
		return specs[i].Params
	}, ops, args)
	if err != nil || deferred {
		return nil, deferred, err
	}
	return &specs[idx], false, nil
}

func resolveProcedureOverloadIdx(name string, count int, paramsAt func(int) []sqlfunc.ParamSpec, ops []ast.Operand, args []any) (int, bool, error) {
	bestIdx := -1
	bestScore := -1
	tied := false
	anyDeferred := false
	for i := range count {
		params := paramsAt(i)
		if len(params) != len(ops) {
			continue
		}
		score := 0
		matched := true
		for j, op := range ops {
			if params[j].Mode == "OUT" {
				continue
			}
			sc, def := scoreProcedureArg(op, params[j].Type, args)
			if sc == 0 {
				matched = false
				break
			}
			if def {
				anyDeferred = true
			}
			score += sc
		}
		if !matched {
			continue
		}
		if score > bestScore {
			bestIdx = i
			bestScore = score
			tied = false
		} else if score == bestScore {
			tied = true
		}
	}
	if bestIdx < 0 {
		return -1, false, missingProcedure(name)
	}
	if tied {
		if args == nil && anyDeferred {
			return -1, true, nil
		}
		return -1, false, &wasmFuncError{"42725", "procedure " + name + " is not unique"}
	}
	return bestIdx, false, nil
}

func scoreProcedureFloat(typ string) int {
	switch typ {
	case "DOUBLE":
		return 3
	case "REAL":
		return 2
	}
	return 0
}

func unwrapProcedureArg(v any) any {
	switch x := derefMutationCTEArg(v).(type) {
	case query.Number:
		return string(x)
	case []byte:
		return string(x)
	default:
		return x
	}
}

func scoreProcedureArg(op ast.Operand, typ string, args []any) (int, bool) {
	var v any
	switch op.Kind {
	case ast.OperandNull:
		return 1, false
	case ast.OperandBool:
		if typ == "BOOLEAN" {
			return 3, false
		}
		return 0, false
	case ast.OperandString:
		if typ == "TEXT" || typ == "REFCURSOR" {
			return 3, false
		}
		return 0, false
	case ast.OperandNumber:
		if !strings.ContainsAny(op.Text, ".eE") {
			if n, err := strconv.ParseInt(op.Text, 10, 64); err == nil {
				return scoreProcedureInt(n, typ), false
			}
		}
		return scoreProcedureFloat(typ), false
	case ast.OperandParam:
		if args == nil {
			return 1, true
		}
		if uint(op.Ordinal) >= uint(len(args)) {
			return 0, false
		}
		v = args[op.Ordinal]
	default:
		return 0, false
	}
	if v = unwrapProcedureArg(v); v == nil {
		return 1, false
	}
	switch x := v.(type) {
	case bool:
		if typ == "BOOLEAN" {
			return 3, false
		}
	case string:
		if typ == "TEXT" || typ == "REFCURSOR" {
			return 3, false
		}
	case int:
		return scoreProcedureInt(int64(x), typ), false
	case int64:
		return scoreProcedureInt(x, typ), false
	case float64:
		return scoreProcedureFloat(typ), false
	}
	return 0, false
}

func scoreProcedureInt(n int64, typ string) int {
	inInt32 := n >= math.MinInt32 && n <= math.MaxInt32
	switch typ {
	case "INTEGER":
		if inInt32 {
			return 3
		}
	case "BIGINT":
		if inInt32 {
			return 2
		}
		return 3
	case "DOUBLE", "REAL":
		return 1
	}
	return 0
}

func procedureInput(op ast.Operand, typ string, args []any) (any, error) {
	var v any
	switch op.Kind {
	case ast.OperandParam:
		if uint(op.Ordinal) >= uint(len(args)) {
			return nil, errors.New("invalid CALL argument index")
		}
		v = args[op.Ordinal]
	case ast.OperandNumber, ast.OperandString:
		v = op.Text
	case ast.OperandBool:
		v = op.Bool
	case ast.OperandNull:
		return nil, nil
	default:
		return nil, errors.New("unsupported CALL argument")
	}
	if v = unwrapProcedureArg(v); v == nil {
		return nil, nil
	}
	switch typ {
	case "TEXT", "REFCURSOR":
		if _, ok := v.(string); ok {
			return v, nil
		}
	case "BOOLEAN":
		switch x := v.(type) {
		case bool:
			return x, nil
		case string:
			return strconv.ParseBool(x)
		}
	case "BIGINT", "INTEGER":
		var n int64
		switch x := v.(type) {
		case int:
			n = int64(x)
		case int64:
			if typ != "INTEGER" || x >= math.MinInt32 && x <= math.MaxInt32 {
				return v, nil
			}
			n = x
		case string:
			i, err := strconv.ParseInt(x, 10, 64)
			if err != nil {
				return nil, err
			}
			n = i
		default:
			return nil, missingProcedure("with these arguments")
		}
		if typ == "INTEGER" && (n > math.MaxInt32 || n < math.MinInt32) {
			return nil, &wasmFuncError{"22003", "integer out of range"}
		}
		return n, nil
	case "DOUBLE", "REAL":
		switch x := v.(type) {
		case float64:
			return v, nil
		case int:
			return float64(x), nil
		case int64:
			return float64(x), nil
		case string:
			return strconv.ParseFloat(x, 64)
		}
	}
	return nil, &wasmFuncError{"42883", fmt.Sprintf("invalid %s procedure argument", typ)}
}
