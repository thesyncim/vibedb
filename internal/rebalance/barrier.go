package rebalance

import (
	"errors"
	"fmt"
)

// ErrMoveWaiting marks a move step that decided to wait on a named barrier
// instead of acting. It is not a fault: the move's record is unchanged and the
// next pass decides again from a fresh observation.
var ErrMoveWaiting = errors.New("rebalance: replica move waits")

// BarrierReason names why a move step waited. The names are shared with the
// split controller's barriers (splitcontroller.BarrierReason) so one condition
// reads the same on both surfaces.
type BarrierReason uint8

const (
	BarrierNone BarrierReason = iota
	// BarrierSourceTransactionsActive: the ownership step is next and the
	// group's leader holds an open distributed transaction, which an
	// ownership transition refuses.
	BarrierSourceTransactionsActive
	// BarrierLeaderTransferNotEffective: the move's leader transfer was
	// dispatched and the retiring member still leads, because the transfer
	// was refused or aborted. The next pass dispatches it again.
	BarrierLeaderTransferNotEffective
	// BarrierReasonCount bounds the reason values.
	BarrierReasonCount
)

var barrierReasonNames = [BarrierReasonCount]string{
	BarrierNone:                       "none",
	BarrierSourceTransactionsActive:   "source_transactions_active",
	BarrierLeaderTransferNotEffective: "leader_transfer_not_effective",
}

func (reason BarrierReason) String() string {
	if reason < BarrierReasonCount {
		return barrierReasonNames[reason]
	}
	return fmt.Sprintf("barrier(%d)", uint8(reason))
}

// BarrierError is a move step's barrier. Cause describes it for operators
// and is never persisted.
type BarrierError struct {
	Reason BarrierReason
	Cause  error
}

func (err *BarrierError) Error() string {
	if err.Cause == nil {
		return "rebalance: replica move waits: " + err.Reason.String()
	}
	return "rebalance: replica move waits: " + err.Reason.String() + ": " + err.Cause.Error()
}

func (err *BarrierError) Unwrap() error { return ErrMoveWaiting }

// MoveBarrier returns the barrier err carries, if any.
func MoveBarrier(err error) (*BarrierError, bool) {
	var barrier *BarrierError
	if errors.As(err, &barrier) && barrier != nil {
		return barrier, true
	}
	return nil, false
}
