//go:build !norepl

package pgwire

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

func isDistributedTxnUnknownOutcome(err error) bool {
	return errors.Is(err, distributedtxn.ErrCommitOutcomeUnknown)
}

func mapDistributedTxnError(err error) *pgError {
	switch {
	case errors.Is(err, distributedtxn.ErrWriteConflict),
		errors.Is(err, distributedtxn.ErrSerializationFailure),
		errors.Is(err, distributedtxn.ErrTxnRestartRequired):
		return newError(sqlstateSerializationFailure, err.Error())
	case errors.Is(err, distributedtxn.ErrTransactionExpired):
		return newError(sqlstateIdleInTransactionTimeout, err.Error())
	case errors.Is(err, distributedtxn.ErrSavepointNotFound),
		errors.Is(err, distributedtxn.ErrInvalidSavepoint):
		return newError(sqlstateInvalidSavepointSpecification, err.Error())
	case errors.Is(err, distributedtxn.ErrTxnLimitExceeded):
		return newError(sqlstateProgramLimitExceeded, err.Error())
	case errors.Is(err, distributedtxn.ErrTxnClosed):
		return newError(sqlstateNoActiveTransaction, err.Error())
	default:
		return nil
	}
}
