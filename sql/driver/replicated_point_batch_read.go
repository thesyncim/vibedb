//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// PointReadBatchInto reads one coherent replicated relation cut at the explicit
// quorum-applied floor, under the same live ownership and activation checks as
// PointReadInto. Packed input and output remain bounded by the machine codec.
func (a *ReplicatedApply) PointReadBatchInto(
	packed []byte, minimumApplied uint64, maxResultBytes int, dst []byte,
) (replicatedstate.PointReadBatchResult, error) {
	return a.PointReadBatchAdmittedInto(packed, minimumApplied, maxResultBytes, dst, nil)
}

// PointReadBatchAdmittedInto is PointReadBatchInto with the machine's exact
// response admission; see replicatedstate.Machine.PointReadBatchAdmittedInto.
func (a *ReplicatedApply) PointReadBatchAdmittedInto(
	packed []byte, minimumApplied uint64, maxResultBytes int, dst []byte,
	admission replicatedstate.PointReadBatchAdmission,
) (replicatedstate.PointReadBatchResult, error) {
	return replread.PointReadBatchAdmittedInto(
		replReadFenceHost{a: a}, packed, minimumApplied, maxResultBytes, dst, admission,
	)
}
