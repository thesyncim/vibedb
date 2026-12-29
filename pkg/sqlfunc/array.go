package sqlfunc

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibeexpr/sqlarray"
)

func mapSQLArrayErr(err error) error {
	switch {
	case errors.Is(err, sqlarray.ErrOutputLimit):
		return ErrOutputLimit
	case errors.Is(err, sqlarray.ErrTypeMismatch):
		return fmt.Errorf("%w: %v", ErrTypeMismatch, err)
	default:
		return err
	}
}

func appendArrayToString(dst, raw, sep, nullStr []byte, hasNullStr bool) ([]byte, error) {
	out, err := sqlarray.AppendArrayToString(dst, raw, sep, nullStr, hasNullStr)
	if err != nil {
		return out, mapSQLArrayErr(err)
	}
	return out, nil
}

func countArrayElements(raw []byte, topLevelOnly bool) (int64, error) {
	n, err := sqlarray.CountArrayElements(raw, topLevelOnly)
	if err != nil {
		return 0, mapSQLArrayErr(err)
	}
	return n, nil
}

func skipJSONString(s []byte, start int) (int, error) {
	next, err := sqlarray.SkipJSONString(s, start)
	if err != nil {
		return 0, mapSQLArrayErr(err)
	}
	return next, nil
}

func appendJSONStringUnescaped(dst, s []byte, start, startLen int) ([]byte, int, error) {
	out, next, err := sqlarray.AppendJSONStringUnescaped(dst, s, start, startLen)
	if err != nil {
		return out, 0, mapSQLArrayErr(err)
	}
	return out, next, nil
}

func appendStringToArray(dst, src, delim, nullStr []byte, delimNull, hasNullStr bool) ([]byte, error) {
	out, err := sqlarray.AppendStringToArray(dst, src, delim, nullStr, delimNull, hasNullStr)
	if err != nil {
		return out, mapSQLArrayErr(err)
	}
	return out, nil
}

// arraySubscriptBuiltinName is the internal call name the parser gives an
// array subscript expression. "[]" cannot be lexed as a function name, so no
// user function can shadow or invoke it directly.
const arraySubscriptBuiltinName = "[]"

func appendArrayElement(dst, raw []byte, index int64) (out []byte, found bool, err error) {
	out, found, err = sqlarray.AppendArrayElement(dst, raw, index)
	if err != nil {
		return out, false, mapSQLArrayErr(err)
	}
	return out, found, nil
}
