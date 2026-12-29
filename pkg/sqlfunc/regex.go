package sqlfunc

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibeexpr/sqlregex"
)

type compiledRegex = sqlregex.Regex
type pikeScratch = sqlregex.PikeScratch

func mapSQLRegexErr(err error) error {
	switch {
	case errors.Is(err, sqlregex.ErrOutputLimit):
		return ErrOutputLimit
	case errors.Is(err, sqlregex.ErrCompile):
		return fmt.Errorf("%w: %v", ErrCompile, err)
	default:
		return err
	}
}

func compilePGRegex(pattern, flags string, forceFoldCase bool) (*compiledRegex, error) {
	re, err := sqlregex.CompilePG(pattern, flags, forceFoldCase)
	if err != nil {
		return nil, mapSQLRegexErr(err)
	}
	return re, nil
}
