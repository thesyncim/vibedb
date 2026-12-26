package raftserve

import (
	"errors"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"math"
)

func (registry *Registry) finishAttemptLifecycleLocked(attempt *attemptRecord) bool {
	if attempt == nil || !attempt.hasFlag(attemptActive) ||
		!attempt.hasFlag(attemptLifecyclePending) ||
		int(attempt.entry) >= len(registry.entries) {
		return false
	}
	entry := &registry.entries[attempt.entry]
	if !entry.active || entry.generation != attempt.entryGeneration {
		return false
	}
	groupIndex, found, err := registry.findGroupLocked(entry.position.group)
	if err != nil || !found {
		return false
	}
	return registry.finishAttemptLifecycleAtGroupLocked(attempt, groupIndex)
}

func (registry *Registry) finishAttemptLifecycleAtGroupLocked(
	attempt *attemptRecord,
	groupIndex uint32,
) bool {
	if attempt == nil || !attempt.hasFlag(attemptActive) ||
		!attempt.hasFlag(attemptLifecyclePending) ||
		int(attempt.entry) >= len(registry.entries) {
		return false
	}
	entry := &registry.entries[attempt.entry]
	if !entry.active || entry.generation != attempt.entryGeneration {
		return false
	}
	if int(groupIndex) >= len(registry.groupTable) {
		return false
	}
	slot := &registry.groupTable[groupIndex]
	if slot.state != tableOccupied || slot.group != entry.position.group ||
		slot.lifecycleAttempts == 0 || slot.identityCount == 0 ||
		slot.ownerEpoch != attempt.ownerEpoch {
		return false
	}
	slot.lifecycleAttempts--
	attempt.clearFlag(attemptLifecyclePending)
	return true
}

func (registry *Registry) retainGroupIdentityLocked(
	group raftmember.GroupKey,
) (uint32, error) {
	if group == (raftmember.GroupKey{}) {
		return noIndex, ErrRegistryCorrupt
	}
	if registry.stats.OutstandingGroups < 0 ||
		registry.stats.OutstandingGroups > registry.limits.MaxGroups ||
		registry.stats.OutstandingIdentities < 0 ||
		registry.stats.OutstandingIdentities > len(registry.entries) {
		return noIndex, ErrRegistryCorrupt
	}
	index, found, err := registry.findGroupLocked(group)
	if err != nil {
		return noIndex, err
	}
	if found {
		slot := &registry.groupTable[index]
		if registry.stats.OutstandingGroups == 0 ||
			int(slot.identityCount) > registry.stats.OutstandingIdentities ||
			slot.identityCount >= uint32(registry.limits.MaxOutstandingIdentities) ||
			(slot.identityCount == 0 && slot.ownerEpoch == 0) ||
			(slot.identityCount == 0) != (slot.entryHead == noIndex) ||
			(slot.pendingAttempts == 0) != (slot.pendingHead == noIndex) ||
			(slot.identityCount == 0 && slot.lifecycleAttempts != 0) ||
			int(slot.lifecycleAttempts) > registry.stats.OutstandingAttempts {
			return noIndex, ErrRegistryCorrupt
		}
		slot.identityCount++
		return index, nil
	}
	if registry.stats.OutstandingGroups >= registry.limits.MaxGroups {
		return noIndex, ErrGroupCapacity
	}
	hash := hashGroup(registry.seed, group) & registry.hashMask
	registry.groupTable[index] = pendingGroupSlot{
		group: group, hash: hash, identityCount: 1,
		entryHead: noIndex, pendingHead: noIndex, state: tableOccupied,
	}
	registry.stats.OutstandingGroups++
	registry.stats.PeakGroups = max(
		registry.stats.PeakGroups,
		registry.stats.OutstandingGroups,
	)
	return index, nil
}

func (registry *Registry) releaseGroupIdentityLocked(
	group raftmember.GroupKey,
) bool {
	if registry.stats.OutstandingGroups <= 0 ||
		registry.stats.OutstandingGroups > registry.limits.MaxGroups {
		return false
	}
	index, found, err := registry.findGroupLocked(group)
	if err != nil || !found {
		return false
	}
	return registry.releaseGroupIdentityAtGroupLocked(index)
}

func (registry *Registry) releaseGroupIdentityAtGroupLocked(index uint32) bool {
	if registry.stats.OutstandingGroups <= 0 ||
		registry.stats.OutstandingGroups > registry.limits.MaxGroups ||
		int(index) >= len(registry.groupTable) {
		return false
	}
	slot := &registry.groupTable[index]
	if slot.state != tableOccupied || slot.identityCount == 0 ||
		slot.identityCount > uint32(registry.limits.MaxOutstandingIdentities) {
		return false
	}
	if slot.identityCount == 1 &&
		(slot.pendingAttempts != 0 || slot.pendingHead != noIndex ||
			slot.lifecycleAttempts != 0 || slot.entryHead != noIndex) {
		return false
	}
	if slot.identityCount > 1 && slot.entryHead == noIndex {
		return false
	}
	slot.identityCount--
	if slot.identityCount != 0 {
		return true
	}
	if slot.ownerEpoch != 0 {
		return true
	}
	if !registry.deleteGroupSlotLocked(index) {
		return false
	}
	registry.stats.OutstandingGroups--
	return true
}

func validAppliedSourceOwner(owner raftmember.AppliedSourceOwner) bool {
	return owner.Group != (raftmember.GroupKey{}) && owner.AllocationGeneration != 0 &&
		owner.MemberID != 0 && owner.StoreID != ([16]byte{}) && owner.NodeIncarnation != 0
}

func groupSlotOwner(slot *pendingGroupSlot) raftmember.AppliedSourceOwner {
	if slot == nil || slot.ownerEpoch == 0 {
		return raftmember.AppliedSourceOwner{}
	}
	return raftmember.AppliedSourceOwner{
		Group: slot.group, AllocationGeneration: slot.allocationGeneration,
		MemberID: slot.memberID, StoreID: slot.storeID,
		NodeIncarnation: slot.nodeIncarnation,
	}
}

func (registry *Registry) validateSourceOwnerLocked(
	owner raftmember.AppliedSourceOwner,
	token raftmember.AppliedSourceToken,
) (uint32, error) {
	if !validAppliedSourceOwner(owner) || token.RegistryID == 0 || token.OwnerEpoch == 0 ||
		token.RegistryID != registry.registryID {
		return noIndex, ErrSourceOwnerMismatch
	}
	index, found, err := registry.findGroupLocked(owner.Group)
	if err != nil {
		return noIndex, err
	}
	if !found {
		return noIndex, ErrSourceOwnerMismatch
	}
	slot := &registry.groupTable[index]
	if slot.ownerEpoch != token.OwnerEpoch || groupSlotOwner(slot) != owner {
		return noIndex, ErrSourceOwnerMismatch
	}
	return index, nil
}

func (registry *Registry) validateCallbackSourceLocked(
	group raftmember.GroupKey,
	owner raftmember.AppliedSourceOwner,
	token raftmember.AppliedSourceToken,
) (uint64, error) {
	_, epoch, err := registry.validateCallbackSourceIndexLocked(group, owner, token)
	return epoch, err
}

func (registry *Registry) validateCallbackSourceIndexLocked(
	group raftmember.GroupKey,
	owner raftmember.AppliedSourceOwner,
	token raftmember.AppliedSourceToken,
) (uint32, uint64, error) {
	if owner == (raftmember.AppliedSourceOwner{}) &&
		token == (raftmember.AppliedSourceToken{}) {
		if group == (raftmember.GroupKey{}) {
			return noIndex, 0, ErrSourceOwnerMismatch
		}
		index, found, err := registry.findGroupLocked(group)
		if err != nil {
			return noIndex, 0, err
		}
		if found && registry.groupTable[index].ownerEpoch != 0 {
			return noIndex, 0, ErrSourceOwnerMismatch
		}
		if !found {
			return noIndex, 0, nil
		}
		return index, 0, nil
	}
	if owner.Group != group {
		return noIndex, 0, ErrSourceOwnerMismatch
	}
	index, err := registry.validateSourceOwnerLocked(owner, token)
	if err != nil {
		return noIndex, 0, err
	}
	return index, token.OwnerEpoch, nil
}

func (registry *Registry) claimAppliedSource(
	owner raftmember.AppliedSourceOwner,
) (raftmember.AppliedSourceToken, error) {
	if registry == nil {
		return raftmember.AppliedSourceToken{}, ErrRegistryClosed
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			return registry.claimAppliedSourcePositionSharded(owner)
		}
		return registry.shardForGroup(owner.Group).claimAppliedSource(owner)
	}
	return registry.claimAppliedSourceWithEpoch(owner, 0)
}

func (registry *Registry) claimAppliedSourcePositionSharded(
	owner raftmember.AppliedSourceOwner,
) (raftmember.AppliedSourceToken, error) {
	if !validAppliedSourceOwner(owner) {
		return raftmember.AppliedSourceToken{}, ErrSourceOwnerMismatch
	}
	registry.mu.Lock()
	if registry.nextOwnerEpoch == math.MaxUint64 {
		registry.mu.Unlock()
		return raftmember.AppliedSourceToken{}, ErrGenerationExhausted
	}
	registry.nextOwnerEpoch++
	epoch := registry.nextOwnerEpoch
	registry.mu.Unlock()
	token := raftmember.AppliedSourceToken{RegistryID: registry.registryID, OwnerEpoch: epoch}
	for i := range registry.shards {
		if _, err := registry.shards[i].registry.claimAppliedSourceWithEpoch(owner, epoch); err != nil {
			for j := i - 1; j >= 0; j-- {
				_ = registry.shards[j].registry.releaseAppliedSource(owner, token)
			}
			return raftmember.AppliedSourceToken{}, err
		}
	}
	return token, nil
}

func (registry *Registry) claimAppliedSourceWithEpoch(
	owner raftmember.AppliedSourceOwner,
	fixedEpoch uint64,
) (raftmember.AppliedSourceToken, error) {
	if !validAppliedSourceOwner(owner) {
		return raftmember.AppliedSourceToken{}, ErrSourceOwnerMismatch
	}
	registry.settleMu.Lock()
	defer registry.settleMu.Unlock()
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed {
		return raftmember.AppliedSourceToken{}, ErrRegistryClosed
	}
	if registry.failure != nil {
		return raftmember.AppliedSourceToken{}, registry.failure
	}
	index, found, err := registry.findGroupLocked(owner.Group)
	if err != nil {
		return raftmember.AppliedSourceToken{}, err
	}
	if found {
		slot := &registry.groupTable[index]
		if slot.ownerEpoch != 0 {
			return raftmember.AppliedSourceToken{}, ErrSourceOwnerClaimed
		}
		if slot.pendingAttempts != 0 || slot.pendingHead != noIndex ||
			slot.lifecycleAttempts != 0 {
			return raftmember.AppliedSourceToken{}, ErrSourceOwnersLive
		}
		if slot.identityCount == 0 || slot.entryHead == noIndex ||
			registry.stats.OutstandingGroups <= 0 {
			return raftmember.AppliedSourceToken{}, registry.corruptLocked(
				errors.New("source claim found an ownerless empty group slot"),
			)
		}
	} else {
		if registry.stats.OutstandingGroups >= registry.limits.MaxGroups {
			return raftmember.AppliedSourceToken{}, ErrGroupCapacity
		}
		registry.groupTable[index] = pendingGroupSlot{
			group: owner.Group, hash: hashGroup(registry.seed, owner.Group) & registry.hashMask,
			entryHead: noIndex, pendingHead: noIndex, state: tableOccupied,
		}
		registry.stats.OutstandingGroups++
		registry.stats.PeakGroups = max(registry.stats.PeakGroups, registry.stats.OutstandingGroups)
	}
	var epoch uint64
	if fixedEpoch != 0 {
		epoch = fixedEpoch
		if registry.nextOwnerEpoch < epoch {
			registry.nextOwnerEpoch = epoch
		}
	} else {
		if registry.nextOwnerEpoch == math.MaxUint64 {
			if !found && !registry.deleteGroupSlotLocked(index) {
				return raftmember.AppliedSourceToken{}, registry.failure
			}
			if !found {
				registry.stats.OutstandingGroups--
			}
			return raftmember.AppliedSourceToken{}, ErrGenerationExhausted
		}
		registry.nextOwnerEpoch++
		epoch = registry.nextOwnerEpoch
	}
	slot := &registry.groupTable[index]
	slot.allocationGeneration = owner.AllocationGeneration
	slot.memberID = owner.MemberID
	slot.storeID = owner.StoreID
	slot.nodeIncarnation = owner.NodeIncarnation
	slot.ownerEpoch = epoch
	registry.stats.LiveSourceOwners++
	return raftmember.AppliedSourceToken{
		RegistryID: registry.registryID, OwnerEpoch: slot.ownerEpoch,
	}, nil
}

func (registry *Registry) releaseAppliedSource(
	owner raftmember.AppliedSourceOwner,
	token raftmember.AppliedSourceToken,
) error {
	if registry == nil {
		return ErrRegistryClosed
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			var firstErr error
			for i := range registry.shards {
				if err := registry.shards[i].registry.releaseAppliedSource(owner, token); err != nil && firstErr == nil {
					firstErr = err
				}
			}
			return firstErr
		}
		return registry.shardForGroup(owner.Group).releaseAppliedSource(owner, token)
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
	index, err := registry.validateSourceOwnerLocked(owner, token)
	if err != nil {
		return err
	}
	slot := &registry.groupTable[index]
	if slot.pendingAttempts != 0 || slot.pendingHead != noIndex || slot.lifecycleAttempts != 0 ||
		registry.stats.LiveSourceOwners <= 0 {
		return ErrSourceOwnersLive
	}
	slot.allocationGeneration = 0
	slot.memberID = 0
	slot.storeID = [16]byte{}
	slot.nodeIncarnation = 0
	slot.ownerEpoch = 0
	registry.stats.LiveSourceOwners--
	if slot.identityCount != 0 {
		return nil
	}
	if slot.entryHead != noIndex || !registry.deleteGroupSlotLocked(index) {
		return registry.corruptLocked(errors.New("released source retained an invalid empty group"))
	}
	registry.stats.OutstandingGroups--
	return nil
}

func (registry *Registry) hasPendingOwnedGroup(
	owner raftmember.AppliedSourceOwner,
	token raftmember.AppliedSourceToken,
) bool {
	if registry == nil {
		return true
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			for i := range registry.shards {
				if registry.shards[i].registry.hasPendingOwnedGroup(owner, token) {
					return true
				}
			}
			return false
		}
		return registry.shardForGroup(owner.Group).hasPendingOwnedGroup(owner, token)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed || registry.failure != nil {
		return true
	}
	index, err := registry.validateSourceOwnerLocked(owner, token)
	if err != nil {
		registry.poisonLocked(err)
		return true
	}
	return registry.groupTable[index].pendingAttempts != 0
}

// GroupHasPendingProposals reports admitted or still-registering proposals for
// one group. A closed or corrupt registry fails closed so a caller does not
// treat an unreadable pipeline as idle.
func (registry *Registry) GroupHasPendingProposals(group raftmember.GroupKey) bool {
	if registry == nil {
		return true
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			for i := range registry.shards {
				if registry.shards[i].registry.GroupHasPendingProposals(group) {
					return true
				}
			}
			return false
		}
		return registry.shardForGroup(group).GroupHasPendingProposals(group)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed || registry.failure != nil {
		return true
	}
	index, found, err := registry.findGroupLocked(group)
	if err != nil {
		registry.poisonLocked(err)
		return true
	}
	if !found {
		return false
	}
	slot := &registry.groupTable[index]
	return slot.pendingAttempts != 0 || slot.lifecycleAttempts != 0
}

func (registry *Registry) hasPendingGroup(group raftmember.GroupKey) bool {
	if registry == nil {
		return true
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			for i := range registry.shards {
				if registry.shards[i].registry.hasPendingGroup(group) {
					return true
				}
			}
			return false
		}
		return registry.shardForGroup(group).hasPendingGroup(group)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed || registry.failure != nil {
		return true
	}
	index, found, err := registry.findGroupLocked(group)
	if err != nil {
		registry.poisonLocked(err)
		return true
	}
	if found && registry.groupTable[index].ownerEpoch != 0 {
		return true
	}
	return found && registry.groupTable[index].pendingAttempts != 0
}
