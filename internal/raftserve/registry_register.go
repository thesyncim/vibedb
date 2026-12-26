package raftserve

import (
	"errors"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// Enqueue validates and reserves one exact command attempt before Host queue
// admission. Exact repeats share an attempt and do not amplify the Raft log.
// A changed acknowledgement or mutable fence creates a distinct attempt and is
// enqueued once while sharing the logical result identity. The selected Host
// must be the sole live owner of the group across every Host sharing this
// Registry; an old owner must be fenced, terminated, and closed before
// replacement admission.
func (registry *Registry) Enqueue(
	host ProposalEnqueuer,
	group raftmember.GroupKey,
	data []byte,
) (Waiter, error) {
	if registry == nil {
		return Waiter{}, ErrRegistryClosed
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			if host == nil {
				return Waiter{}, multiraft.ErrHostClosed
			}
			identity, err := openCommandIdentity(group, data)
			if err != nil {
				return Waiter{}, err
			}
			shardIdx := uint32(hashPosition(registry.shardSeed, identity.position, identity.tenant) & registry.shardMask)
			return registry.shards[shardIdx].registry.enqueueWithIdentity(host, group, data, identity, shardIdx, true)
		}
		return registry.shardForGroup(group).Enqueue(host, group, data)
	}
	if host == nil {
		return Waiter{}, multiraft.ErrHostClosed
	}
	identity, err := openCommandIdentity(group, data)
	if err != nil {
		return Waiter{}, err
	}
	return registry.enqueueWithIdentity(host, group, data, identity, 0, false)
}

func (registry *Registry) enqueueWithIdentity(
	host ProposalEnqueuer,
	group raftmember.GroupKey,
	data []byte,
	identity commandIdentity,
	shardIdx uint32,
	packShard bool,
) (Waiter, error) {
	registry.mu.Lock()
	waiter, token, enqueue, err := registry.registerLocked(identity)
	registry.mu.Unlock()
	if err != nil || !enqueue {
		return waiter, err
	}
	pt := token.proposalToken()
	if packShard {
		pt[0] |= uint64(shardIdx) << 32
	}
	if err := host.EnqueueTrackedProposal(group, data, pt); err != nil {
		registry.mu.Lock()
		registry.rollbackRegistrationLocked(token)
		registry.mu.Unlock()
		return Waiter{}, err
	}
	return waiter, nil
}

type registrationToken struct {
	entry             uint32
	entryGeneration   uint64
	attempt           uint32
	attemptGeneration uint64
	waiter            uint32
	waiterGeneration  uint64
}

func (token registrationToken) proposalToken() multiraft.ProposalToken {
	return multiraft.ProposalToken{
		uint64(token.entry), token.entryGeneration,
		uint64(token.attempt), token.attemptGeneration,
	}
}

func (registry *Registry) registerLocked(
	identity commandIdentity,
) (Waiter, registrationToken, bool, error) {
	if registry == nil || registry.closed {
		return Waiter{}, registrationToken{}, false, ErrRegistryClosed
	}
	if registry.failure != nil {
		return Waiter{}, registrationToken{}, false, registry.failure
	}
	hash := hashPosition(registry.seed, identity.position, identity.tenant) & registry.hashMask
	entryIndex, tableIndex, found, err := registry.findEntryLocked(identity, hash)
	if err != nil {
		if errors.Is(err, ErrRegistryCorrupt) {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(err)
		}
		return Waiter{}, registrationToken{}, false, err
	}
	if found {
		entry := &registry.entries[entryIndex]
		if entry.fingerprint != identity.fingerprint || entry.logical != identity.logical {
			return Waiter{}, registrationToken{}, false, &replicatedstate.RequestConflictError{
				Key: identity.position.sessionDigest,
			}
		}
		groupIndex, groupFound, sourceErr := registry.findGroupLocked(identity.position.group)
		if sourceErr != nil {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(sourceErr)
		}
		if !groupFound {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(ErrRegistryCorrupt)
		}
		groupSlot := &registry.groupTable[groupIndex]
		if groupSlot.identityCount == 0 || groupSlot.entryHead == noIndex {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(ErrRegistryCorrupt)
		}
		ownerEpoch := groupSlot.ownerEpoch
		attemptIndex, ok, findErr := registry.findAttemptLocked(
			entry, identity.attempt, ownerEpoch,
		)
		if findErr != nil {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(findErr)
		}
		if ok {
			waiterIndex, waiterGeneration, allocErr := registry.allocateWaiterLocked(attemptIndex)
			if allocErr != nil {
				return Waiter{}, registrationToken{}, false, allocErr
			}
			return Waiter{
				registry: registry, index: waiterIndex, generation: waiterGeneration,
			}, registrationToken{}, false, nil
		}
		if int(entry.attemptCount) >= registry.limits.MaxAttemptsPerIdentity {
			return Waiter{}, registrationToken{}, false, ErrAttemptsPerIdentity
		}
		attemptIndex, attemptGeneration, allocErr := registry.allocateAttemptAtGroupLocked(
			entryIndex, groupIndex, ownerEpoch,
		)
		if allocErr != nil {
			return Waiter{}, registrationToken{}, false, allocErr
		}
		attempt := &registry.attempts[attemptIndex]
		attempt.digest = identity.attempt
		waiterIndex, waiterGeneration, allocErr := registry.allocateWaiterLocked(attemptIndex)
		if allocErr != nil {
			if !registry.finishAttemptLifecycleAtGroupLocked(attempt, groupIndex) {
				return Waiter{}, registrationToken{}, false, registry.corruptLocked(
					errors.New("failed waiter allocation lost attempt lifecycle"),
				)
			}
			if !registry.removeAttemptLocked(attemptIndex) {
				return Waiter{}, registrationToken{}, false, registry.failure
			}
			return Waiter{}, registrationToken{}, false, allocErr
		}
		token := registrationToken{
			entry: entryIndex, entryGeneration: entry.generation,
			attempt: attemptIndex, attemptGeneration: attemptGeneration,
			waiter: waiterIndex, waiterGeneration: waiterGeneration,
		}
		return Waiter{
			registry: registry, index: waiterIndex, generation: waiterGeneration,
		}, token, true, nil
	}
	if registry.freeEntry == noIndex {
		if registry.stats.OutstandingIdentities != len(registry.entries) {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(
				errors.New("identity free list ended before capacity"),
			)
		}
		return Waiter{}, registrationToken{}, false, ErrIdentityCapacity
	}
	if registry.freeAttempt == noIndex {
		if registry.stats.OutstandingAttempts != len(registry.attempts) {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(
				errors.New("attempt free list ended before capacity"),
			)
		}
		return Waiter{}, registrationToken{}, false, ErrAttemptCapacity
	}
	if registry.freeWaiter == noIndex {
		if registry.stats.Waiters != len(registry.waiters) {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(
				errors.New("waiter free list ended before capacity"),
			)
		}
		return Waiter{}, registrationToken{}, false, ErrWaiterCapacity
	}
	groupIndex, retainErr := registry.retainGroupIdentityLocked(identity.position.group)
	if retainErr != nil {
		if errors.Is(retainErr, ErrRegistryCorrupt) {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(retainErr)
		}
		return Waiter{}, registrationToken{}, false, retainErr
	}
	entryIndex, entryGeneration, allocErr := registry.allocateEntryLocked(
		identity, hash, tableIndex, groupIndex,
	)
	if allocErr != nil {
		if !registry.releaseGroupIdentityLocked(identity.position.group) {
			registry.poisonLocked(errors.New("new identity lost its group capacity record"))
		}
		return Waiter{}, registrationToken{}, false, allocErr
	}
	ownerEpoch := registry.groupTable[groupIndex].ownerEpoch
	attemptIndex, attemptGeneration, allocErr := registry.allocateAttemptAtGroupLocked(
		entryIndex, groupIndex, ownerEpoch,
	)
	if allocErr != nil {
		if !registry.removeEntryLocked(entryIndex) {
			return Waiter{}, registrationToken{}, false, registry.failure
		}
		return Waiter{}, registrationToken{}, false, allocErr
	}
	registry.attempts[attemptIndex].digest = identity.attempt
	waiterIndex, waiterGeneration, allocErr := registry.allocateWaiterLocked(attemptIndex)
	if allocErr != nil {
		if !registry.finishAttemptLifecycleAtGroupLocked(&registry.attempts[attemptIndex], groupIndex) {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(
				errors.New("failed waiter allocation lost new attempt lifecycle"),
			)
		}
		if !registry.removeAttemptLocked(attemptIndex) {
			return Waiter{}, registrationToken{}, false, registry.failure
		}
		return Waiter{}, registrationToken{}, false, allocErr
	}
	token := registrationToken{
		entry: entryIndex, entryGeneration: entryGeneration,
		attempt: attemptIndex, attemptGeneration: attemptGeneration,
		waiter: waiterIndex, waiterGeneration: waiterGeneration,
	}
	return Waiter{
		registry: registry, index: waiterIndex, generation: waiterGeneration,
	}, token, true, nil
}

func (registry *Registry) rollbackRegistrationLocked(token registrationToken) {
	if int(token.attempt) >= len(registry.attempts) ||
		int(token.entry) >= len(registry.entries) {
		return
	}
	attempt := &registry.attempts[token.attempt]
	entry := &registry.entries[token.entry]
	if !attempt.hasFlag(attemptActive) || attempt.generation != token.attemptGeneration ||
		attempt.entry != token.entry || !entry.active ||
		entry.generation != token.entryGeneration ||
		!attempt.hasFlag(attemptLifecyclePending) || attempt.hasFlag(attemptAdmitted) {
		return
	}
	if attempt.state != attemptPending && attempt.state != attemptSettling &&
		attempt.state != attemptComplete {
		registry.poisonLocked(errors.New("rollback found invalid proposal lifecycle state"))
		return
	}
	if !registry.finishAttemptLifecycleLocked(attempt) {
		registry.poisonLocked(errors.New("rollback lost proposal lifecycle count"))
		return
	}
	if int(token.waiter) < len(registry.waiters) {
		waiter := &registry.waiters[token.waiter]
		if waiter.active && waiter.generation == token.waiterGeneration {
			if !registry.releaseWaiterLocked(token.waiter) {
				return
			}
		}
	}
	if attempt.hasFlag(attemptActive) && attempt.generation == token.attemptGeneration {
		switch attempt.state {
		case attemptPending:
			if attempt.waiterCount == 0 {
				registry.removeAttemptLocked(token.attempt)
				return
			}
			attempt.outcome = OutcomeProposalRefused
			attempt.state = attemptComplete
			if !registry.signalAttemptLocked(token.attempt, attempt) {
				return
			}
		case attemptSettling:
			attempt.outcome = OutcomeProposalRefused
		case attemptComplete:
			if attempt.waiterCount == 0 && registry.attemptRemovableLocked(attempt) {
				registry.removeAttemptLocked(token.attempt)
			}
		}
	}
}

func (registry *Registry) settleProposalAdmission(
	admission multiraft.ProposalAdmission,
) {
	if registry == nil {
		return
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			shardIdx := admission.Token[0] >> 32
			if shardIdx >= uint64(len(registry.shards)) {
				return
			}
			admission.Token[0] = uint64(uint32(admission.Token[0]))
			registry.shards[shardIdx].registry.settleProposalAdmission(admission)
			return
		}
		registry.shardForGroup(admission.Group).settleProposalAdmission(admission)
		return
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed || registry.failure != nil {
		return
	}
	groupIndex, ownerEpoch, sourceErr := registry.validateCallbackSourceIndexLocked(
		admission.Group, admission.SourceOwner, admission.SourceToken,
	)
	if sourceErr != nil {
		registry.poisonLocked(errors.Join(errors.New("proposal admission source"), sourceErr))
		return
	}
	entryIndex := uint32(admission.Token[0])
	entryGeneration := admission.Token[1]
	attemptIndex := uint32(admission.Token[2])
	attemptGeneration := admission.Token[3]
	if admission.Token == (multiraft.ProposalToken{}) ||
		uint64(entryIndex) != admission.Token[0] ||
		uint64(attemptIndex) != admission.Token[2] ||
		admission.Admitted == (admission.Cause != nil) {
		registry.poisonLocked(errors.New("malformed proposal lifecycle admission"))
		return
	}
	if int(attemptIndex) >= len(registry.attempts) ||
		int(entryIndex) >= len(registry.entries) {
		registry.poisonLocked(errors.New("unknown proposal lifecycle token"))
		return
	}
	attempt := &registry.attempts[attemptIndex]
	entry := &registry.entries[entryIndex]
	if !attempt.hasFlag(attemptActive) || attempt.generation != attemptGeneration ||
		attempt.entry != entryIndex || !entry.active || entry.generation != entryGeneration ||
		entry.position.group != admission.Group ||
		!attempt.hasFlag(attemptLifecyclePending) {
		registry.poisonLocked(errors.New("stale or duplicate proposal lifecycle token"))
		return
	}
	if groupIndex == noIndex || !registry.finishAttemptLifecycleAtGroupLocked(attempt, groupIndex) {
		registry.poisonLocked(errors.New("proposal admission lost lifecycle count"))
		return
	}
	if admission.Admitted {
		switch attempt.state {
		case attemptPending, attemptSettling:
			if attempt.ownerEpoch != ownerEpoch {
				registry.poisonLocked(errors.New("admitted proposal changed source epoch"))
				return
			}
			if !registry.linkGroupPendingAttemptAtGroupLocked(attemptIndex, groupIndex) {
				registry.poisonLocked(errors.New("admitted proposal has no group capacity record"))
				return
			}
		case attemptComplete:
		default:
			registry.poisonLocked(errors.New("proposal admission found an invalid attempt state"))
			return
		}
		if attempt.waiterCount == 0 && registry.attemptRemovableLocked(attempt) {
			if !registry.removeAttemptLocked(attemptIndex) {
				return
			}
		}
		return
	}
	if attempt.state == attemptComplete {
		if attempt.waiterCount == 0 && registry.attemptRemovableLocked(attempt) {
			if !registry.removeAttemptLocked(attemptIndex) {
				return
			}
		}
		return
	}
	if attempt.hasFlag(attemptAdmitted) ||
		(attempt.state != attemptPending && attempt.state != attemptSettling) {
		registry.poisonLocked(errors.New("proposal refusal after local admission"))
		return
	}
	attempt.outcome = OutcomeProposalRefused
	if errors.Is(admission.Cause, raftmodel.ErrNotLeader) {
		attempt.outcome = OutcomeNotLeader
	} else if errors.Is(admission.Cause, nodemem.ErrRaftMemory) {
		attempt.outcome = OutcomeMemoryPressure
	} else if deterministic, known := outcomeCode(admission.Cause); known {
		attempt.outcome = deterministic
	}
	if attempt.state == attemptSettling {
		return
	}
	attempt.state = attemptComplete
	if !registry.signalAttemptLocked(attemptIndex, attempt) {
		return
	}
	if attempt.waiterCount == 0 {
		registry.removeAttemptLocked(attemptIndex)
	}
}

// TerminateGroup resolves every admitted pending attempt whose local apply path
// ended at one closed infrastructure boundary. The caller must linearize the
// boundary after fencing old Host ingress, then close the old Host before any
// replacement owner admits the GroupKey.
func (registry *Registry) TerminateGroup(
	group raftmember.GroupKey,
	reason multiraft.ProposalGroupTerminationReason,
) error {
	if registry == nil {
		return ErrRegistryClosed
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			var firstErr error
			for i := range registry.shards {
				if err := registry.shards[i].registry.TerminateGroup(group, reason); err != nil && firstErr == nil {
					firstErr = err
				}
			}
			return firstErr
		}
		return registry.shardForGroup(group).TerminateGroup(group, reason)
	}
	registry.settleMu.Lock()
	defer registry.settleMu.Unlock()
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed {
		return ErrRegistryClosed
	}
	if registry.failure != nil {
		return registry.failure
	}
	if groupIndex, found, findErr := registry.findGroupLocked(group); findErr != nil {
		return findErr
	} else if found && registry.groupTable[groupIndex].ownerEpoch != 0 {
		return ErrSourceOwnerMismatch
	}
	err := registry.terminateGroupLocked(group, reason)
	if err != nil && errors.Is(err, ErrRegistryCorrupt) {
		return registry.corruptLocked(err)
	}
	return err
}

func (registry *Registry) settleProposalGroupTermination(
	termination multiraft.ProposalGroupTermination,
) {
	if registry == nil {
		return
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			for i := range registry.shards {
				registry.shards[i].registry.settleProposalGroupTermination(termination)
			}
			return
		}
		registry.shardForGroup(termination.Group).settleProposalGroupTermination(termination)
		return
	}
	registry.settleMu.Lock()
	defer registry.settleMu.Unlock()
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed || registry.failure != nil {
		return
	}
	if _, err := registry.validateCallbackSourceLocked(
		termination.Group, termination.SourceOwner, termination.SourceToken,
	); err != nil {
		registry.poisonLocked(errors.Join(errors.New("proposal group termination source"), err))
		return
	}
	if err := registry.terminateGroupLocked(
		termination.Group, termination.Reason,
	); err != nil {
		registry.poisonLocked(err)
	}
}

func (registry *Registry) terminateGroupLocked(
	group raftmember.GroupKey,
	reason multiraft.ProposalGroupTerminationReason,
) error {
	if group == (raftmember.GroupKey{}) {
		return errors.New("invalid proposal group termination identity")
	}
	outcome := OutcomeProposalAbandoned
	switch reason {
	case multiraft.ProposalGroupLeadershipLost:
		outcome = OutcomeNotLeader
	case multiraft.ProposalGroupRemoved,
		multiraft.ProposalGroupFaulted,
		multiraft.ProposalHostClosed:
	case 0:
		return errors.New("invalid proposal group termination reason")
	default:
		return errors.New("unknown proposal group termination reason")
	}
	groupIndex, found, groupErr := registry.findGroupLocked(group)
	if groupErr != nil {
		return groupErr
	}
	if !found {
		return nil
	}
	groupRecord := &registry.groupTable[groupIndex]
	if int(groupRecord.identityCount) > registry.stats.OutstandingIdentities ||
		int(groupRecord.identityCount) > registry.limits.MaxOutstandingIdentities ||
		(groupRecord.pendingAttempts == 0) != (groupRecord.pendingHead == noIndex) {
		return ErrRegistryCorrupt
	}
	if groupRecord.pendingAttempts == 0 {
		return nil
	}
	if groupRecord.identityCount == 0 || groupRecord.entryHead == noIndex ||
		groupRecord.pendingHead == noIndex ||
		registry.stats.PendingGroups <= 0 || registry.stats.PendingGroups > registry.limits.MaxGroups ||
		registry.stats.PendingAdmittedAttempts < int(groupRecord.pendingAttempts) {
		return ErrRegistryCorrupt
	}
	visited := uint32(0)
	previous := noIndex
	for attemptIndex := groupRecord.pendingHead; attemptIndex != noIndex; {
		if visited >= groupRecord.pendingAttempts || int(attemptIndex) >= len(registry.attempts) {
			return ErrRegistryCorrupt
		}
		attempt := &registry.attempts[attemptIndex]
		if !attempt.hasFlag(attemptActive) || !attempt.hasFlag(attemptAdmitted) ||
			attempt.hasFlag(attemptLifecyclePending) ||
			attempt.hasFlag(attemptSettlementPinned) ||
			attempt.state != attemptPending || attempt.ownerEpoch != groupRecord.ownerEpoch ||
			attempt.pendingPrevious != previous || int(attempt.entry) >= len(registry.entries) ||
			!registry.validateAttemptWaitersLocked(attemptIndex, attempt) {
			return ErrRegistryCorrupt
		}
		entry := &registry.entries[attempt.entry]
		if !entry.active || entry.generation != attempt.entryGeneration ||
			entry.position.group != group {
			return ErrRegistryCorrupt
		}
		if attempt.waiterCount == 0 &&
			(!registry.validateAttemptEntryLinksLocked(attemptIndex, attempt) ||
				registry.stats.OutstandingAttempts <= 0 ||
				registry.stats.OutstandingAttempts > len(registry.attempts) ||
				(registry.freeAttempt != noIndex &&
					(int(registry.freeAttempt) >= len(registry.attempts) ||
						registry.attempts[registry.freeAttempt].hasFlag(attemptActive)))) {
			return ErrRegistryCorrupt
		}
		visited++
		previous = attemptIndex
		attemptIndex = attempt.freeOrPendingNext
	}
	if visited != groupRecord.pendingAttempts {
		return ErrRegistryCorrupt
	}
	reapHead := noIndex
	attemptIndex := groupRecord.pendingHead
	for remaining := visited; remaining != 0; remaining-- {
		attempt := &registry.attempts[attemptIndex]
		next := attempt.freeOrPendingNext
		if !registry.unlinkGroupPendingAttemptAtLocked(groupIndex, attemptIndex) {
			return ErrRegistryCorrupt
		}
		attempt.outcome = outcome
		attempt.state = attemptComplete
		if !registry.signalAttemptLocked(attemptIndex, attempt) {
			return registry.failure
		}
		if attempt.waiterCount == 0 {
			attempt.freeOrPendingNext = reapHead
			reapHead = attemptIndex
		}
		attemptIndex = next
	}
	if attemptIndex != noIndex {
		return ErrRegistryCorrupt
	}
	for reapHead != noIndex {
		attempt := &registry.attempts[reapHead]
		next := attempt.freeOrPendingNext
		attempt.freeOrPendingNext = noIndex
		if !registry.removeAttemptLocked(reapHead) {
			return registry.failure
		}
		reapHead = next
	}
	return nil
}

func (registry *Registry) poisonLocked(cause error) {
	if registry == nil || registry.failure != nil || registry.closed {
		return
	}
	registry.failure = errors.Join(ErrRegistryCorrupt, cause)
	for index := range registry.waiters {
		if registry.waiters[index].active {
			notify(registry.waiters[index].wake)
		}
	}
}

func (registry *Registry) corruptLocked(cause error) error {
	registry.poisonLocked(cause)
	if registry.failure != nil {
		return registry.failure
	}
	return errors.Join(ErrRegistryCorrupt, cause)
}
