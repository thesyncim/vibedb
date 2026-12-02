package raftservice

import (
	"github.com/thesyncim/vibedb/internal/raftmember"
)

// Applied-floor follower reads.
//
// A linearizable follower read is two legs: a data-free leader barrier
// (ReadLinearizableBarrier) returns an index I at least as large as the
// commit index when the read was invoked, then any replica of the same group
// serves the read once it has applied I. A committed index names exactly one
// entry in the group's log, so a replica whose applied index is >= I contains
// every write acknowledged before the read began. No clock and no leader
// identity is consulted on the follower.
//
// A follower learns the commit index one message after the leader, so under
// writes it is routinely a few entries behind I. Rather than refusing, the
// owner parks the read here until apply reaches I. Parked reads:
//   - hold no serving-generation pin, so they never delay quiesce;
//   - share the Limits.MaxPendingReadItems bound with ReadIndex reads;
//   - are settled only on the owner lane after a completed Host turn for the
//     group, re-checking member identity, command, generation and term;
//   - fail on term change (NotLeaderError: the caller retries with the same
//     I, which stays valid), on any serving-fence edge (ErrServingFence), and
//     on owner stop (ErrOwnerClosed);
//   - are bounded in time only by the caller's context. An abandoned entry is
//     reclaimed by the next settle, sweep or full-bound admission.

// ParkedFollowerReads reports how many applied-floor follower reads this
// owner currently retains, including context-abandoned entries not yet
// reclaimed. It is a diagnostic gauge and grants nothing.
func (owner *Owner) ParkedFollowerReads() int {
	if owner == nil {
		return 0
	}
	return int(owner.parkedReadItems.Load())
}

// ParkedFollowerReads reports the applied-floor follower reads every lane
// owner currently retains. It is a diagnostic gauge and grants nothing.
func (owners *ExecutionOwners) ParkedFollowerReads() int {
	if owners == nil {
		return 0
	}
	parked := 0
	for _, owner := range owners.owners {
		parked += owner.ParkedFollowerReads()
	}
	return parked
}

// pendingReadOccupancy is every owner-retained read waiting for a quorum
// barrier or for local apply.
func (owner *Owner) pendingReadOccupancy() int {
	return len(owner.pendingReads) + owner.sharedReadWaiterCount + int(owner.parkedReadItems.Load())
}

// pendingReadSlotsFull reports whether no further read may be retained.
// Context-abandoned parked entries must never cause a refusal while live
// capacity exists, so a full bound first reclaims them (bounded by the bound
// itself) and decides on the remainder.
func (owner *Owner) pendingReadSlotsFull() bool {
	if owner.pendingReadOccupancy() < owner.limits.MaxPendingReadItems {
		return false
	}
	if owner.parkedReadItems.Load() == 0 {
		return true
	}
	owner.sweepParkedReads()
	return owner.pendingReadOccupancy() >= owner.limits.MaxPendingReadItems
}

// parkFollowerRead retains delivery until the group's applied index reaches
// minimumApplied. The serving state, source and generation identity captured
// here are exactly what admission authorized; settlement re-checks each
// against the then-current member before granting a generation pin.
func (owner *Owner) parkFollowerRead(
	group raftmember.GroupKey,
	delivery *readDelivery,
	member ownerMember,
	serving ServingState,
	minimumApplied uint64,
) {
	delivery.source = member.read
	delivery.minimumApplied = minimumApplied
	delivery.generation = member.generation
	delivery.serving = serving
	if owner.parkedReads == nil {
		owner.parkedReads = make(map[raftmember.GroupKey][]*readDelivery)
	}
	owner.parkedReads[group] = append(owner.parkedReads[group], delivery)
	owner.parkedReadItems.Add(1)
}

// settleParkedReads settles every parked read of group whose floor is now
// applied or whose admission epoch has ended, and drops abandoned entries.
// Kept entries are compacted in place, so steady-state settlement performs
// no allocation.
func (owner *Owner) settleParkedReads(group raftmember.GroupKey) {
	waiters := owner.parkedReads[group]
	if len(waiters) == 0 {
		return
	}
	member, found := owner.members[group]
	var (
		status    raftmember.RuntimeStatus
		statusErr error
	)
	if found {
		status, statusErr = owner.host.Status(group)
	}
	kept := waiters[:0]
	for _, delivery := range waiters {
		// An abandoned delivery is never recycled into the pool, so its state
		// remains readable; a settled one was already removed from this list.
		if delivery.state.Load() != readDeliveryPending {
			continue
		}
		reply, settle := owner.parkedReadOutcome(delivery, member, found, status, statusErr)
		if !settle {
			kept = append(kept, delivery)
			continue
		}
		// After a successful settle the caller may recycle delivery at once;
		// it is not touched again.
		if !owner.settleReadDelivery(delivery, reply) && reply.read.generation != nil {
			reply.read.generation.release()
		}
	}
	clear(waiters[len(kept):])
	owner.parkedReadItems.Add(-int64(len(waiters) - len(kept)))
	owner.parkedReads[group] = kept
}

func (owner *Owner) parkedReadOutcome(
	delivery *readDelivery,
	member ownerMember,
	found bool,
	status raftmember.RuntimeStatus,
	statusErr error,
) (ownerReply, bool) {
	admitted := delivery.serving
	// The read source is replaced only together with the generation (behind
	// a revoke that already failed this list), so generation identity binds
	// the captured source without comparing interface values.
	if !found || member.state == memberRetiring ||
		member.identity != admitted.Identity || member.command != admitted.Command ||
		member.generation != delivery.generation || !member.generation.active() {
		return ownerReply{err: ErrServingFence}, true
	}
	if statusErr != nil {
		return ownerReply{err: statusErr}, true
	}
	if status.MemberID != member.identity.MemberID {
		return ownerReply{err: ErrServingFence}, true
	}
	// The floor remains valid across terms, but the caller's fence names one
	// term; it re-admits with the same floor under the new one.
	if status.Term != admitted.Status.Term {
		return ownerReply{err: &NotLeaderError{Status: status}}, true
	}
	if status.Applied < delivery.minimumApplied {
		return ownerReply{}, false
	}
	if !delivery.generation.acquire() {
		return ownerReply{err: ErrServingFence}, true
	}
	return ownerReply{read: readAuthorization{
		source: delivery.source, minimumApplied: delivery.minimumApplied,
		generation: delivery.generation,
		state:      ServingState{Identity: member.identity, Command: member.command, Status: status},
	}}, true
}

// sweepParkedReads re-evaluates every group with parked reads.
func (owner *Owner) sweepParkedReads() {
	for group := range owner.parkedReads {
		owner.settleParkedReads(group)
	}
}

// failParkedReads settles every live parked read of group with err and
// forgets the group's list. It is used at serving-fence edges and on stop.
func (owner *Owner) failParkedReads(group raftmember.GroupKey, err error) {
	waiters, found := owner.parkedReads[group]
	if !found {
		return
	}
	reply := ownerReply{err: err}
	for _, delivery := range waiters {
		owner.settleReadDelivery(delivery, reply)
	}
	clear(waiters)
	owner.parkedReadItems.Add(-int64(len(waiters)))
	delete(owner.parkedReads, group)
}
