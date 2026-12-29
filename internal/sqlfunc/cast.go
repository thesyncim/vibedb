package sqlfunc

import (
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibeexpr/sqlval"
)

type castTarget = sqlval.CastTarget

const (
	castText   = sqlval.CastText
	castInt    = sqlval.CastInt
	castBigInt = sqlval.CastBigInt
	castFloat8 = sqlval.CastFloat8
	castBool   = sqlval.CastBool
	castBytes  = sqlval.CastBytes
	castArray  = sqlval.CastArray
)

func toSQLVal(v Value) sqlval.Value {
	return sqlval.Value{
		Kind:  sqlval.Kind(v.Kind),
		Bool:  v.Bool,
		Int64: v.Int64,
		Float: v.Float,
		Bytes: v.Bytes,
	}
}

func fromSQLVal(v sqlval.Value) Value {
	return Value{
		Kind:  ValueKind(v.Kind),
		Bool:  v.Bool,
		Int64: v.Int64,
		Float: v.Float,
		Bytes: v.Bytes,
	}
}

func mapSQLValErr(err error) error {
	switch {
	case errors.Is(err, sqlval.ErrOutputLimit):
		return ErrOutputLimit
	case errors.Is(err, sqlval.ErrDivisionByZero):
		return ErrDivisionByZero
	case errors.Is(err, sqlval.ErrTypeMismatch):
		return fmt.Errorf("%w: %v", ErrTypeMismatch, err)
	case errors.Is(err, sqlval.ErrCompile):
		return fmt.Errorf("%w: %v", ErrCompile, err)
	case errors.Is(err, sqlval.ErrNumericRange):
		return fmt.Errorf("%w: %v", ErrRuntime, err)
	case errors.Is(err, sqlval.ErrRuntime):
		return fmt.Errorf("%w: %v", ErrRuntime, err)
	default:
		return err
	}
}

func parseCastTarget(typeName string) (castTarget, error) {
	t, err := sqlval.ParseCastTarget(typeName)
	if err != nil {
		return castText, mapSQLValErr(err)
	}
	return t, nil
}

func requireTextOrArrayBytes(v Value) ([]byte, error) {
	switch v.Kind {
	case KindText, KindArray, KindBytes:
		return v.Bytes, nil
	default:
		return nil, fmt.Errorf("%w: expected text or array, got %s", ErrTypeMismatch, v.Kind)
	}
}

var (
	trueBytes  = []byte("true")
	falseBytes = []byte("false")
)

func requireTextBytes(v Value, s *EvalScratch) ([]byte, error) {
	switch v.Kind {
	case KindText, KindBytes, KindArray:
		return v.Bytes, nil
	case KindBool:
		if v.Bool {
			return trueBytes, nil
		}
		return falseBytes, nil
	default:
		start := len(s.arena)
		var err error
		s.arena, err = sqlval.AppendValueAsTextBounded(s.arena, toSQLVal(v), start)
		if err != nil {
			return nil, mapSQLValErr(err)
		}
		return s.arena[start:], nil
	}
}

func appendValueAsTextBounded(dst []byte, v Value, startLen int) ([]byte, error) {
	out, err := sqlval.AppendValueAsTextBounded(dst, toSQLVal(v), startLen)
	if err != nil {
		return out, mapSQLValErr(err)
	}
	return out, nil
}

func evalCast(v Value, target castTarget, s *EvalScratch) (Value, error) {
	out, arena, err := sqlval.EvalCast(toSQLVal(v), target, s.arena)
	s.arena = arena
	if err != nil {
		if target == castInt && errors.Is(err, sqlval.ErrNumericRange) {
			if n, ierr := sqlval.AsInt64(toSQLVal(v)); ierr == nil && (n < math.MinInt32 || n > math.MaxInt32) {
				return NullValue(), &blockError{"22003", fmt.Errorf("%w: integer out of range: %d", ErrRuntime, n)}
			}
		}
		return NullValue(), mapSQLValErr(err)
	}
	return fromSQLVal(out), nil
}

func valueAsInt64(v Value) (int64, error) {
	n, err := sqlval.AsInt64(toSQLVal(v))
	if err != nil {
		return 0, mapSQLValErr(err)
	}
	return n, nil
}

func valueAsFloat64(v Value) (float64, error) {
	f, err := sqlval.AsFloat64(toSQLVal(v))
	if err != nil {
		return 0, mapSQLValErr(err)
	}
	return f, nil
}

func valueAsBool(v Value) (bool, error) {
	b, err := sqlval.AsBool(toSQLVal(v))
	if err != nil {
		return false, mapSQLValErr(err)
	}
	return b, nil
}

func compareValues(a, b Value) (int, error) {
	cmp, err := sqlval.CompareValues(toSQLVal(a), toSQLVal(b))
	if err != nil {
		return 0, mapSQLValErr(err)
	}
	return cmp, nil
}
