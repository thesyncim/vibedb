package gateway

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/pgwire"
)

func init() {
	pgwire.RegisterUnknownOutcomeCheck(func(err error) bool {
		return errors.Is(err, distributedtxn.ErrCommitOutcomeUnknown)
	})
	pgwire.RegisterErrorMapper(mapDistributedTxnPGWireError)
}

func mapDistributedTxnPGWireError(err error) (sqlstate, message string, ok bool) {
	switch {
	case errors.Is(err, distributedtxn.ErrWriteConflict),
		errors.Is(err, distributedtxn.ErrSerializationFailure),
		errors.Is(err, distributedtxn.ErrTxnRestartRequired):
		return "40001", err.Error(), true
	case errors.Is(err, distributedtxn.ErrTransactionExpired):
		return "25P03", err.Error(), true
	case errors.Is(err, distributedtxn.ErrSavepointNotFound),
		errors.Is(err, distributedtxn.ErrInvalidSavepoint):
		return "3B001", err.Error(), true
	case errors.Is(err, distributedtxn.ErrTxnLimitExceeded):
		return "54000", err.Error(), true
	case errors.Is(err, distributedtxn.ErrTxnClosed):
		return "25P01", err.Error(), true
	default:
		return "", "", false
	}
}
