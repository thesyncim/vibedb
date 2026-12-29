//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// RouteGateRead exposes the committed gate at the caller's ReadIndex
// floor, under the same live apply and activation fences as transaction reads.
// The fixed-width result owns its bytes; no SQL planning or row scan is needed.
func (a *ReplicatedApply) RouteGateRead(
	minimumApplied uint64,
) (replicatedstate.RouteGateReadResult, error) {
	return replicatedApplyRead(a, false, func() (replicatedstate.RouteGateReadResult, error) {
		return a.machine.RouteGateRead(minimumApplied)
	})
}
