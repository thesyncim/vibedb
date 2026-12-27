package raftserve

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

func (registry *Registry) linkGroupPendingAttemptAtGroupLocked(
	attemptIndex uint32,
	groupIndex uint32,
) bool {
	if int(attemptIndex) >= len(registry.attempts) || int(groupIndex) >= len(registry.groupTable) {
		return false
	}
	attempt := &registry.attempts[attemptIndex]
	if !attempt.hasFlag(attemptActive) || attempt.hasFlag(attemptAdmitted) ||
		attempt.hasFlag(attemptLifecyclePending) ||
		(attempt.state != attemptPending && attempt.state != attemptSettling) ||
		attempt.freeOrPendingNext != noIndex || attempt.pendingPrevious != noIndex ||
		int(attempt.entry) >= len(registry.entries) {
		return false
	}
	entry := &registry.entries[attempt.entry]
	if !entry.active || entry.generation != attempt.entryGeneration {
		return false
	}
	slot := &registry.groupTable[groupIndex]
	if slot.state != tableOccupied || slot.group != entry.position.group ||
		slot.identityCount == 0 || slot.entryHead == noIndex ||
		slot.ownerEpoch != attempt.ownerEpoch ||
		slot.pendingAttempts >= uint32(registry.limits.MaxOutstandingAttempts) ||
		registry.stats.PendingAdmittedAttempts < 0 ||
		registry.stats.PendingAdmittedAttempts >= registry.limits.MaxOutstandingAttempts ||
		(slot.pendingAttempts == 0) != (slot.pendingHead == noIndex) {
		return false
	}
	if slot.pendingAttempts == 0 {
		if registry.stats.PendingGroups < 0 ||
			registry.stats.PendingGroups >= registry.limits.MaxGroups {
			return false
		}
		registry.stats.PendingGroups++
	} else {
		if registry.stats.PendingGroups <= 0 || int(slot.pendingHead) >= len(registry.attempts) {
			return false
		}
		head := &registry.attempts[slot.pendingHead]
		if !head.hasFlag(attemptActive) || !head.hasFlag(attemptAdmitted) ||
			head.hasFlag(attemptLifecyclePending) ||
			(head.state != attemptPending && head.state != attemptSettling) ||
			head.pendingPrevious != noIndex || head.ownerEpoch != slot.ownerEpoch ||
			int(head.entry) >= len(registry.entries) {
			return false
		}
		headEntry := &registry.entries[head.entry]
		if !headEntry.active || headEntry.generation != head.entryGeneration ||
			headEntry.position.group != entry.position.group {
			return false
		}
	}
	attempt.freeOrPendingNext = slot.pendingHead
	attempt.pendingPrevious = noIndex
	if slot.pendingHead != noIndex {
		registry.attempts[slot.pendingHead].pendingPrevious = attemptIndex
	}
	slot.pendingHead = attemptIndex
	slot.pendingAttempts++
	registry.stats.PendingAdmittedAttempts++
	attempt.setFlag(attemptAdmitted)
	return true
}

func (registry *Registry) unlinkGroupPendingAttemptLocked(attemptIndex uint32) bool {
	if int(attemptIndex) >= len(registry.attempts) {
		return false
	}
	attempt := &registry.attempts[attemptIndex]
	if !attempt.hasFlag(attemptActive) || int(attempt.entry) >= len(registry.entries) {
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
	return registry.unlinkGroupPendingAttemptAtLocked(groupIndex, attemptIndex)
}

func (registry *Registry) unlinkGroupPendingAttemptAtLocked(
	groupIndex uint32,
	attemptIndex uint32,
) bool {
	if int(attemptIndex) >= len(registry.attempts) {
		return false
	}
	attempt := &registry.attempts[attemptIndex]
	if !attempt.hasFlag(attemptActive) || !attempt.hasFlag(attemptAdmitted) ||
		attempt.hasFlag(attemptLifecyclePending) ||
		(attempt.state != attemptPending && attempt.state != attemptSettling) ||
		int(attempt.entry) >= len(registry.entries) ||
		attempt.pendingPrevious == attemptIndex || attempt.freeOrPendingNext == attemptIndex ||
		(attempt.pendingPrevious != noIndex &&
			attempt.pendingPrevious == attempt.freeOrPendingNext) {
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
		slot.identityCount == 0 || slot.pendingAttempts == 0 ||
		slot.pendingHead == noIndex || slot.ownerEpoch != attempt.ownerEpoch ||
		registry.stats.PendingAdmittedAttempts <= 0 ||
		registry.stats.PendingAdmittedAttempts > registry.limits.MaxOutstandingAttempts ||
		registry.stats.PendingGroups <= 0 ||
		registry.stats.PendingGroups > registry.limits.MaxGroups ||
		int(slot.pendingAttempts) > registry.stats.PendingAdmittedAttempts {
		return false
	}
	previous := attempt.pendingPrevious
	next := attempt.freeOrPendingNext
	if (slot.pendingAttempts == 1 && (previous != noIndex || next != noIndex)) ||
		(slot.pendingAttempts > 1 && previous == noIndex && next == noIndex) {
		return false
	}
	if previous == noIndex {
		if slot.pendingHead != attemptIndex {
			return false
		}
	} else {
		if int(previous) >= len(registry.attempts) {
			return false
		}
		previousAttempt := &registry.attempts[previous]
		if !previousAttempt.hasFlag(attemptActive) ||
			!previousAttempt.hasFlag(attemptAdmitted) ||
			previousAttempt.ownerEpoch != attempt.ownerEpoch ||
			previousAttempt.freeOrPendingNext != attemptIndex ||
			int(previousAttempt.entry) >= len(registry.entries) {
			return false
		}
		previousEntry := &registry.entries[previousAttempt.entry]
		if !previousEntry.active || previousEntry.generation != previousAttempt.entryGeneration ||
			previousEntry.position.group != entry.position.group {
			return false
		}
	}
	if next != noIndex {
		if int(next) >= len(registry.attempts) {
			return false
		}
		nextAttempt := &registry.attempts[next]
		if !nextAttempt.hasFlag(attemptActive) || !nextAttempt.hasFlag(attemptAdmitted) ||
			nextAttempt.ownerEpoch != attempt.ownerEpoch ||
			nextAttempt.pendingPrevious != attemptIndex ||
			int(nextAttempt.entry) >= len(registry.entries) {
			return false
		}
		nextEntry := &registry.entries[nextAttempt.entry]
		if !nextEntry.active || nextEntry.generation != nextAttempt.entryGeneration ||
			nextEntry.position.group != entry.position.group {
			return false
		}
	}
	if previous == noIndex {
		slot.pendingHead = next
	} else {
		registry.attempts[previous].freeOrPendingNext = next
	}
	if next != noIndex {
		registry.attempts[next].pendingPrevious = previous
	}
	attempt.freeOrPendingNext = noIndex
	attempt.pendingPrevious = noIndex
	attempt.clearFlag(attemptAdmitted)
	slot.pendingAttempts--
	registry.stats.PendingAdmittedAttempts--
	if slot.pendingAttempts == 0 {
		if slot.pendingHead != noIndex {
			return false
		}
		registry.stats.PendingGroups--
	}
	return true
}

func (registry *Registry) unlinkGroupEntryAtGroupLocked(
	entryIndex uint32,
	entry *entryRecord,
	groupIndex uint32,
) bool {
	if entry == nil || !entry.active || int(entryIndex) >= len(registry.entries) ||
		int(groupIndex) >= len(registry.groupTable) {
		return false
	}
	group := &registry.groupTable[groupIndex]
	if group.state != tableOccupied || group.group != entry.position.group ||
		group.identityCount == 0 ||
		(group.identityCount == 1 &&
			(group.pendingAttempts != 0 || group.pendingHead != noIndex ||
				group.lifecycleAttempts != 0)) {
		return false
	}
	previous := entry.groupPrevious
	next := entry.freeOrGroupNext
	if previous == entryIndex || next == entryIndex ||
		(previous != noIndex && previous == next) {
		return false
	}
	if previous == noIndex {
		if group.entryHead != entryIndex {
			return false
		}
	} else {
		if int(previous) >= len(registry.entries) {
			return false
		}
		previousEntry := &registry.entries[previous]
		if !previousEntry.active ||
			previousEntry.position.group != entry.position.group ||
			previousEntry.freeOrGroupNext != entryIndex {
			return false
		}
	}
	if next != noIndex {
		if int(next) >= len(registry.entries) {
			return false
		}
		nextEntry := &registry.entries[next]
		if !nextEntry.active || nextEntry.position.group != entry.position.group ||
			nextEntry.groupPrevious != entryIndex {
			return false
		}
	}
	if group.identityCount == 1 && (previous != noIndex || next != noIndex) {
		return false
	}
	if previous == noIndex {
		group.entryHead = next
	} else {
		registry.entries[previous].freeOrGroupNext = next
	}
	if next != noIndex {
		registry.entries[next].groupPrevious = previous
	}
	entry.groupPrevious = noIndex
	entry.freeOrGroupNext = noIndex
	return true
}

func (registry *Registry) entryPositionEqual(
	entryIndex uint32,
	entry *entryRecord,
	identity commandIdentity,
) bool {
	if entry == nil || entry.position != identity.position ||
		int(entry.tenantLen) != len(identity.tenant) {
		return false
	}
	stored := registry.tenantSlot(entryIndex)
	return bytes.Equal(stored[:entry.tenantLen], identity.tenant)
}

func (registry *Registry) findAttemptLocked(
	entry *entryRecord,
	digest [32]byte,
	ownerEpoch uint64,
) (uint32, bool, error) {
	if entry == nil || !entry.active ||
		entry.attemptCount > uint16(registry.limits.MaxAttemptsPerIdentity) ||
		int(entry.attemptCount) > registry.stats.OutstandingAttempts ||
		(entry.attemptCount == 0) != (entry.attemptHead == noIndex) {
		return noIndex, false, ErrRegistryCorrupt
	}
	visited := uint16(0)
	previous := noIndex
	for index := entry.attemptHead; index != noIndex; {
		if visited >= entry.attemptCount || int(index) >= len(registry.attempts) {
			return noIndex, false, ErrRegistryCorrupt
		}
		attempt := &registry.attempts[index]
		if !attempt.hasFlag(attemptActive) ||
			attempt.entryGeneration != entry.generation ||
			attempt.entry >= uint32(len(registry.entries)) ||
			&registry.entries[attempt.entry] != entry || attempt.entryPrevious != previous {
			return noIndex, false, ErrRegistryCorrupt
		}
		visited++
		if attempt.digest == digest && attempt.ownerEpoch == ownerEpoch {
			return index, true, nil
		}
		previous = index
		index = attempt.next
	}
	if visited != entry.attemptCount {
		return noIndex, false, ErrRegistryCorrupt
	}
	return noIndex, false, nil
}

func (registry *Registry) attemptRemovableLocked(attempt *attemptRecord) bool {
	if attempt == nil || !attempt.hasFlag(attemptActive) {
		return false
	}
	if attempt.hasFlag(attemptSettlementPinned) || attempt.hasFlag(attemptAdmitted) {
		return false
	}
	switch attempt.state {
	case attemptSettling:
		return false
	case attemptComplete:
		return !attempt.hasFlag(attemptLifecyclePending)
	case attemptPending:
		return !attempt.hasFlag(attemptLifecyclePending) &&
			!attempt.hasFlag(attemptAdmitted)
	default:
		registry.corruptLocked(errors.New("attempt removal predicate found an invalid state"))
		return false
	}
}

func (registry *Registry) validateAttemptEntryLinksLocked(
	index uint32,
	attempt *attemptRecord,
) bool {
	if int(index) >= len(registry.attempts) || attempt == nil ||
		&registry.attempts[index] != attempt || !attempt.hasFlag(attemptActive) ||
		int(attempt.entry) >= len(registry.entries) || attempt.entryPrevious == index ||
		attempt.next == index ||
		(attempt.entryPrevious != noIndex && attempt.entryPrevious == attempt.next) {
		return false
	}
	entry := &registry.entries[attempt.entry]
	if !entry.active || entry.generation != attempt.entryGeneration ||
		entry.attemptCount == 0 ||
		entry.attemptCount > uint16(registry.limits.MaxAttemptsPerIdentity) ||
		int(entry.attemptCount) > registry.stats.OutstandingAttempts ||
		(entry.attemptCount == 1) !=
			(attempt.entryPrevious == noIndex && attempt.next == noIndex) {
		return false
	}
	if attempt.entryPrevious == noIndex {
		if entry.attemptHead != index {
			return false
		}
	} else {
		if entry.attemptHead == index || int(attempt.entryPrevious) >= len(registry.attempts) {
			return false
		}
		previous := &registry.attempts[attempt.entryPrevious]
		if !previous.hasFlag(attemptActive) || previous.entry != attempt.entry ||
			previous.entryGeneration != entry.generation || previous.next != index {
			return false
		}
	}
	if attempt.next != noIndex {
		if int(attempt.next) >= len(registry.attempts) {
			return false
		}
		next := &registry.attempts[attempt.next]
		if !next.hasFlag(attemptActive) || next.entry != attempt.entry ||
			next.entryGeneration != entry.generation || next.entryPrevious != index {
			return false
		}
	}
	return true
}

func (registry *Registry) removeAttemptLocked(index uint32) bool {
	if int(index) >= len(registry.attempts) {
		registry.corruptLocked(errors.New("attempt removal index is out of range"))
		return false
	}
	attempt := &registry.attempts[index]
	if !attempt.hasFlag(attemptActive) || attempt.hasFlag(attemptAdmitted) ||
		attempt.hasFlag(attemptLifecyclePending) ||
		attempt.hasFlag(attemptSettlementPinned) || attempt.waiterCount != 0 ||
		attempt.waiterHead != noIndex || attempt.next == index ||
		attempt.entryPrevious == index ||
		attempt.freeOrPendingNext != noIndex || attempt.pendingPrevious != noIndex ||
		int(attempt.entry) >= len(registry.entries) ||
		(registry.freeAttempt != noIndex && int(registry.freeAttempt) >= len(registry.attempts)) ||
		registry.freeAttempt == index {
		registry.corruptLocked(errors.New("attempt removal found an invalid active record"))
		return false
	}
	if registry.freeAttempt != noIndex &&
		registry.attempts[registry.freeAttempt].hasFlag(attemptActive) {
		registry.corruptLocked(errors.New("attempt removal found an active free-list head"))
		return false
	}
	if !registry.validateAttemptEntryLinksLocked(index, attempt) ||
		registry.stats.OutstandingAttempts <= 0 ||
		registry.stats.OutstandingAttempts > len(registry.attempts) {
		registry.corruptLocked(errors.New("attempt removal found invalid entry links or counts"))
		return false
	}
	entryIndex := attempt.entry
	entry := &registry.entries[entryIndex]
	previous := attempt.entryPrevious
	next := attempt.next
	if previous == noIndex {
		entry.attemptHead = next
	} else {
		registry.attempts[previous].next = next
	}
	if next != noIndex {
		registry.attempts[next].entryPrevious = previous
	}
	entry.attemptCount--
	generation := attempt.generation
	*attempt = attemptRecord{
		generation: generation, freeOrPendingNext: registry.freeAttempt,
		next: noIndex, waiterHead: noIndex, entry: noIndex,
		pendingPrevious: noIndex, entryPrevious: noIndex,
	}
	registry.freeAttempt = index
	registry.stats.OutstandingAttempts--
	if entry.attemptCount == 0 {
		return registry.removeEntryLocked(entryIndex)
	}
	return true
}

func (registry *Registry) removeEntryLocked(index uint32) bool {
	if int(index) >= len(registry.entries) {
		registry.corruptLocked(errors.New("identity removal index is out of range"))
		return false
	}
	entry := &registry.entries[index]
	if !entry.active || entry.attemptCount != 0 || entry.attemptHead != noIndex ||
		int(entry.tableSlot) >= len(registry.table) ||
		registry.stats.OutstandingIdentities <= 0 ||
		registry.stats.OutstandingIdentities > len(registry.entries) ||
		(registry.freeEntry != noIndex && int(registry.freeEntry) >= len(registry.entries)) ||
		registry.freeEntry == index || int(entry.tenantLen) > tenantSlotBytes ||
		int(entry.completionLen) > completionSlotBytes ||
		registry.stats.RetainedCompletionBytes < 0 ||
		registry.stats.RetainedCompletionBytes > len(registry.completionArena) ||
		int(entry.completionLen) > registry.stats.RetainedCompletionBytes {
		registry.corruptLocked(errors.New("identity removal found invalid ownership or counts"))
		return false
	}
	if registry.freeEntry != noIndex && registry.entries[registry.freeEntry].active {
		registry.corruptLocked(errors.New("identity removal found an active free-list head"))
		return false
	}
	slot := &registry.table[entry.tableSlot]
	if slot.state != tableOccupied || slot.entry != index || slot.generation != entry.generation {
		registry.corruptLocked(errors.New("identity removal found a corrupt table slot"))
		return false
	}
	groupIndex, groupFound, groupErr := registry.findGroupLocked(entry.position.group)
	if groupErr != nil || !groupFound ||
		!registry.unlinkGroupEntryAtGroupLocked(index, entry, groupIndex) {
		registry.poisonLocked(errors.New("identity lost its group entry link"))
		return false
	}
	if !registry.releaseGroupIdentityAtGroupLocked(groupIndex) {
		registry.poisonLocked(errors.New("identity lost its group capacity record"))
		return false
	}
	if !registry.deleteTableSlotLocked(entry.tableSlot) {
		return false
	}
	clear(registry.tenantSlot(index)[:entry.tenantLen])
	clear(registry.completionSlot(index)[:entry.completionLen])
	registry.stats.RetainedCompletionBytes -= int(entry.completionLen)
	generation := entry.generation
	registry.clearRefusalLocked(index, generation)
	registry.clearReturnDocsLocked(index, generation)
	*entry = entryRecord{
		generation: generation, freeOrGroupNext: registry.freeEntry,
		groupPrevious: noIndex,
		attemptHead:   noIndex, tableSlot: noIndex,
	}
	registry.freeEntry = index
	registry.stats.OutstandingIdentities--
	return true
}

func (registry *Registry) deleteGroupSlotLocked(hole uint32) bool {
	if int(hole) >= len(registry.groupTable) ||
		registry.groupTable[hole].state != tableOccupied {
		registry.corruptLocked(errors.New("group table deletion hole is invalid"))
		return false
	}
	mask := uint32(len(registry.groupTable) - 1)
	for scanned, scan := 0, (hole+1)&mask; scanned < len(registry.groupTable); scanned, scan = scanned+1, (scan+1)&mask {
		slot := registry.groupTable[scan]
		if slot.state == tableEmpty {
			registry.groupTable[hole] = pendingGroupSlot{}
			return true
		}
		if slot.state != tableOccupied || slot.group == (raftmember.GroupKey{}) ||
			(slot.identityCount == 0) != (slot.entryHead == noIndex) ||
			(slot.pendingAttempts == 0) != (slot.pendingHead == noIndex) ||
			(slot.identityCount == 0 && slot.ownerEpoch == 0) ||
			(slot.identityCount == 0 && slot.lifecycleAttempts != 0) ||
			(slot.identityCount != 0 && int(slot.entryHead) >= len(registry.entries)) ||
			int(slot.pendingAttempts) > registry.stats.PendingAdmittedAttempts ||
			int(slot.lifecycleAttempts) > registry.stats.OutstandingAttempts ||
			(slot.pendingAttempts != 0 && slot.identityCount == 0) ||
			(slot.ownerEpoch == 0 && (slot.allocationGeneration != 0 || slot.memberID != 0 ||
				slot.storeID != ([16]byte{}) || slot.nodeIncarnation != 0)) ||
			(slot.ownerEpoch != 0 && !validAppliedSourceOwner(groupSlotOwner(&slot))) {
			registry.corruptLocked(errors.New("group table deletion found a corrupt slot"))
			return false
		}
		if slot.identityCount != 0 {
			head := &registry.entries[slot.entryHead]
			if !head.active || head.position.group != slot.group ||
				head.groupPrevious != noIndex {
				registry.corruptLocked(errors.New("group table deletion found a corrupt entry head"))
				return false
			}
		}
		if slot.pendingAttempts != 0 {
			if int(slot.pendingHead) >= len(registry.attempts) {
				registry.corruptLocked(errors.New("group table deletion found an invalid pending head"))
				return false
			}
			pending := &registry.attempts[slot.pendingHead]
			if !pending.hasFlag(attemptActive) || !pending.hasFlag(attemptAdmitted) ||
				pending.pendingPrevious != noIndex ||
				pending.ownerEpoch != slot.ownerEpoch || int(pending.entry) >= len(registry.entries) {
				registry.corruptLocked(errors.New("group table deletion found a corrupt pending head"))
				return false
			}
			pendingEntry := &registry.entries[pending.entry]
			if !pendingEntry.active || pendingEntry.generation != pending.entryGeneration ||
				pendingEntry.position.group != slot.group {
				registry.corruptLocked(errors.New("group table deletion found a corrupt pending head"))
				return false
			}
		}
		home := uint32(slot.hash) & mask
		toScan := (scan - home) & mask
		toHole := (hole - home) & mask
		if toHole >= toScan {
			continue
		}
		registry.groupTable[hole] = slot
		hole = scan
	}
	registry.corruptLocked(errors.New("group table deletion found no empty slot"))
	return false
}

func (registry *Registry) deleteTableSlotLocked(hole uint32) bool {
	if int(hole) >= len(registry.table) || registry.table[hole].state != tableOccupied {
		registry.corruptLocked(errors.New("identity table deletion hole is invalid"))
		return false
	}
	mask := uint32(len(registry.table) - 1)
	for scanned, scan := 0, (hole+1)&mask; scanned < len(registry.table); scanned, scan = scanned+1, (scan+1)&mask {
		slot := registry.table[scan]
		if slot.state == tableEmpty {
			registry.table[hole] = positionSlot{}
			return true
		}
		if slot.state != tableOccupied {
			registry.corruptLocked(errors.New("identity table deletion found an invalid state"))
			return false
		}
		home := uint32(slot.hash) & mask
		toScan := (scan - home) & mask
		toHole := (hole - home) & mask
		if toHole >= toScan {
			continue
		}
		if int(slot.entry) >= len(registry.entries) {
			registry.poisonLocked(errors.New("table shift references unknown entry"))
			return false
		}
		entry := &registry.entries[slot.entry]
		if !entry.active || entry.generation != slot.generation || entry.tableSlot != scan {
			registry.corruptLocked(errors.New("table shift references a corrupt entry"))
			return false
		}
		registry.table[hole] = slot
		registry.entries[slot.entry].tableSlot = hole
		hole = scan
	}
	registry.corruptLocked(errors.New("identity table deletion found no empty slot"))
	return false
}

// Validation and notification traverse the same chain. Preflight must have
// no side effects, while notification reports the first broken link.
func (registry *Registry) validWaiterHead(attemptIndex uint32, attempt *attemptRecord) bool {
	return attempt != nil && attempt.hasFlag(attemptActive) &&
		attemptIndex < uint32(len(registry.attempts)) && &registry.attempts[attemptIndex] == attempt &&
		attempt.waiterCount <= uint32(len(registry.waiters)) &&
		(attempt.waiterCount == 0) == (attempt.waiterHead == noIndex)
}

func (waiter *waiterRecord) linkedTo(attemptIndex uint32, generation uint64, previous uint32) bool {
	return waiter.active && waiter.attempt == attemptIndex && waiter.attemptGeneration == generation &&
		waiter.previous == previous && waiter.wake != nil
}

func (registry *Registry) signalAttemptLocked(
	attemptIndex uint32,
	attempt *attemptRecord,
) bool {
	if !registry.validWaiterHead(attemptIndex, attempt) {
		registry.corruptLocked(errors.New("attempt signal found an invalid owner or count"))
		return false
	}
	visited := uint32(0)
	previous := noIndex
	for index := attempt.waiterHead; index != noIndex; {
		if visited >= attempt.waiterCount || int(index) >= len(registry.waiters) {
			registry.corruptLocked(errors.New("attempt signal found a corrupt or cyclic waiter chain"))
			return false
		}
		waiter := &registry.waiters[index]
		if !waiter.linkedTo(attemptIndex, attempt.generation, previous) {
			registry.corruptLocked(errors.New("attempt signal found a foreign waiter record"))
			return false
		}
		notify(waiter.wake)
		visited++
		previous = index
		index = waiter.next
	}
	if visited != attempt.waiterCount {
		registry.corruptLocked(errors.New("attempt signal waiter count mismatch"))
		return false
	}
	return true
}

func (registry *Registry) validateAttemptWaitersLocked(
	attemptIndex uint32,
	attempt *attemptRecord,
) bool {
	if !registry.validWaiterHead(attemptIndex, attempt) {
		return false
	}
	visited := uint32(0)
	previous := noIndex
	for index := attempt.waiterHead; index != noIndex; {
		if visited >= attempt.waiterCount || int(index) >= len(registry.waiters) {
			return false
		}
		waiter := &registry.waiters[index]
		if !waiter.linkedTo(attemptIndex, attempt.generation, previous) {
			return false
		}
		visited++
		previous = index
		index = waiter.next
	}
	return visited == attempt.waiterCount
}

func unexpectedSettlementError(err error) error {
	return fmt.Errorf("%w: %v", ErrSettlementResult, err)
}
