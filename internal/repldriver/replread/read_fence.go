package replread

import (
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// PointReadBatchAdmittedInto reads one coherent replicated relation cut at the
// explicit quorum-applied floor under live ownership and activation checks.
func PointReadBatchAdmittedInto(
	host ReadFenceHost,
	packed []byte,
	minimumApplied uint64,
	maxResultBytes int,
	dst []byte,
	admission replicatedstate.PointReadBatchAdmission,
) (replicatedstate.PointReadBatchResult, error) {
	if !host.Valid() {
		return replicatedstate.PointReadBatchResult{}, host.Errors().Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return replicatedstate.PointReadBatchResult{}, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return replicatedstate.PointReadBatchResult{}, err
	}
	return host.PointReadBatchAdmittedInto(packed, minimumApplied, maxResultBytes, dst, admission)
}

// ExecutionPinRead exposes the exact hidden pin at minimumApplied under live
// apply and activation fences.
func ExecutionPinRead(
	host ReadFenceHost,
	pin executionpin.PinID,
	minimumApplied uint64,
) (replicatedstate.ExecutionPinReadResult, error) {
	if !host.Valid() {
		return replicatedstate.ExecutionPinReadResult{}, host.Errors().Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return replicatedstate.ExecutionPinReadResult{}, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return replicatedstate.ExecutionPinReadResult{}, err
	}
	return host.ExecutionPinRead(pin, minimumApplied)
}

// ScanActiveExecutionPins exposes one bounded page of the active pin index
// under the same apply and activation fences as ExecutionPinRead.
func ScanActiveExecutionPins(
	host ReadFenceHost,
	group executionpin.ID,
	after executionpin.PinID,
	limit int,
	minimumApplied uint64,
) (replicatedstate.ExecutionPinScanResult, error) {
	if !host.Valid() {
		return replicatedstate.ExecutionPinScanResult{}, host.Errors().Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return replicatedstate.ExecutionPinScanResult{}, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return replicatedstate.ExecutionPinScanResult{}, err
	}
	return host.ScanActiveExecutionPins(group, after, limit, minimumApplied)
}

// RouteGateRead exposes the committed gate at minimumApplied under the same
// live apply and activation fences as transaction reads.
func RouteGateRead(
	host ReadFenceHost,
	minimumApplied uint64,
) (replicatedstate.RouteGateReadResult, error) {
	if !host.Valid() {
		return replicatedstate.RouteGateReadResult{}, host.Errors().Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return replicatedstate.RouteGateReadResult{}, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return replicatedstate.RouteGateReadResult{}, err
	}
	return host.RouteGateRead(minimumApplied)
}
