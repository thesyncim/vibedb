//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replread"
)

// RouteGateRead exposes the committed gate at the caller's ReadIndex
// floor, under the same live apply and activation fences as transaction reads.
func (a *ReplicatedApply) RouteGateRead(
	minimumApplied uint64,
) (replread.RouteGateReadResult, error) {
	return replread.RouteGateRead(replReadFenceHost{a: a}, minimumApplied)
}
