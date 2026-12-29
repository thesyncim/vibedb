//go:build !norepl

package schemainstall

import (
	"errors"

	"github.com/thesyncim/vibedb/pgwire"
)

func init() {
	pgwire.RegisterUnknownOutcomeCheck(func(err error) bool {
		return errors.Is(err, ErrOutcomeUnknown)
	})
	pgwire.RegisterErrorMapper(mapPGWireError)
}

func mapPGWireError(err error) (sqlstate, message string, ok bool) {
	switch {
	case errors.Is(err, ErrBound):
		return "54000", err.Error(), true
	case errors.Is(err, ErrConflict):
		return "40001", err.Error(), true
	default:
		return "", "", false
	}
}
