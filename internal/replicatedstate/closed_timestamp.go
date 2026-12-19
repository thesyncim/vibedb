package replicatedstate

import (
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
)

// A group's closed timestamp is a function of its replicated state:
//
//	closed = CommitClock                                  no prepared target
//	closed = min(CommitClock, MinPrepareTimestamp.Prev())  otherwise
//
// Every applied entry raises the commit clock strictly, so a later entry
// publishes above the clock it applies on. A prepared target's writes become
// visible at a commit timestamp at or above its prepare timestamp, so they
// stay above the closure until the target leaves the prepared state. Every
// write the group will ever publish at or below the closure is therefore
// already applied. Each replica computes the same closure at the same applied
// index, and it never regresses: a prepare timestamp is the commit clock after
// its own entry, above every earlier closure.

// ClosedTimestampAt returns the closure for a commit clock and the smallest
// prepare timestamp of a prepared target, empty when there is none.
func ClosedTimestampAt(commitClock, minPrepared hlc.Timestamp) hlc.Timestamp {
	if minPrepared.IsEmpty() {
		return commitClock
	}
	held := minPrepared.Prev()
	if held.Less(commitClock) {
		return held
	}
	return commitClock
}

// targetHoldsClosure reports whether control is a target in the prepared
// state after a yes vote: its writes are durable intents that will publish at
// or above its prepare timestamp.
func targetHoldsClosure(control TransactionControl) bool {
	state := distributedtxn.TargetState(control.State)
	return control.Role != distributedtxn.ReplicatedRoleCoordinator &&
		(state == distributedtxn.TargetPrepared || state == distributedtxn.TargetReleasing) &&
		!control.PrepareTimestamp.IsEmpty()
}

// preparedHolds is the ascending multiset of prepare timestamps of the
// group's prepared targets. It is derived from the replicated transaction
// controls, rebuilt by every open, and changed only where a transaction plan
// is published. A prepare timestamp is the commit clock after its entry, so
// apply appends in ascending order and the minimum is the first element. Its
// length is bounded by the active transaction count, so a removal's shift is
// short, and a warm queue never allocates.
type preparedHolds struct {
	timestamps []hlc.Timestamp
}

func (holds *preparedHolds) min() hlc.Timestamp {
	if len(holds.timestamps) == 0 {
		return hlc.Timestamp{}
	}
	return holds.timestamps[0]
}

func (holds *preparedHolds) reset(timestamps []hlc.Timestamp) {
	slices.SortFunc(timestamps, hlc.Timestamp.Compare)
	holds.timestamps = timestamps
}

// apply removes release and then adds add; an empty timestamp is skipped.
func (holds *preparedHolds) apply(release, add hlc.Timestamp) error {
	if !release.IsEmpty() {
		index, found := slices.BinarySearchFunc(holds.timestamps, release, hlc.Timestamp.Compare)
		if !found {
			return fmt.Errorf("%w: released prepare timestamp %s is not held", ErrTransactionStateCorrupt, release)
		}
		holds.timestamps = slices.Delete(holds.timestamps, index, index+1)
	}
	if !add.IsEmpty() {
		if count := len(holds.timestamps); count != 0 && add.Less(holds.timestamps[count-1]) {
			return fmt.Errorf("%w: prepare timestamp %s below a held one", ErrTransactionStateCorrupt, add)
		}
		holds.timestamps = append(holds.timestamps, add)
	}
	return nil
}

// syncRouteGateHolds gives the route gate the group's count of active
// transaction controls: prepared participants and every coordinator that is
// not yet retired. Each of them still has waves to apply here, sealed with
// the group's current coordinates, so a schema transition or table
// retirement under it would stale-fence those waves forever. A drain is
// active only once that count and the gate's pins are both zero, so the entry
// that retires or releases the last active control activates a pending
// drain. active is State.ActiveTransactionCount of the state being published;
// it is derived from the replicated transaction controls and checked against
// them on every open, so every replica and every reopen agrees on it.
func (m *Machine) syncRouteGateHolds(active uint64) {
	m.routeGate.SetHeldTransactions(active)
}

// publicationFromState is the reader publication of state under the current
// prepared holds.
func (m *Machine) publicationFromState(state State) raftmodel.Publication {
	return raftmodel.Publication{
		Applied: state.Applied, DataChainDigest: state.DataChainDigest,
		ConfState: state.ConfState, ReplicaSetVersion: state.ReplicaSetVersion,
		CommitClock:     state.CommitClock,
		ClosedTimestamp: ClosedTimestampAt(state.CommitClock, m.preparedHolds.min()),
	}
}

// ClosedTimestamp returns the closed timestamp of the published state.
func (m *Machine) ClosedTimestamp() hlc.Timestamp {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.publication.ClosedTimestamp
}
