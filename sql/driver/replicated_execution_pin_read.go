//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replread"
)

// ExecutionPinRead exposes the exact hidden pin at the caller's ReadIndex
// floor, under the same live apply and activation fences as transaction reads.
func (a *ReplicatedApply) ExecutionPinRead(
	pin replread.ExecutionPinID,
	minimumApplied uint64,
) (replread.ExecutionPinReadResult, error) {
	return replread.ExecutionPinRead(replReadFenceHost{a: a}, pin, minimumApplied)
}

// ScanActiveExecutionPins exposes one bounded page of the active pin index
// under the same apply and activation fences as ExecutionPinRead.
func (a *ReplicatedApply) ScanActiveExecutionPins(
	group replread.ExecutionPinGroupID,
	after replread.ExecutionPinID,
	limit int,
	minimumApplied uint64,
) (replread.ExecutionPinScanResult, error) {
	return replread.ScanActiveExecutionPins(replReadFenceHost{a: a}, group, after, limit, minimumApplied)
}
