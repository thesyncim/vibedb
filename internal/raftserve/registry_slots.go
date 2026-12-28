package raftserve

import (
	"errors"
	"math"
)

func (registry *Registry) allocateEntryLocked(
	identity commandIdentity,
	hash uint64,
	tableIndex uint32,
	groupIndex uint32,
) (uint32, uint64, error) {
	index := registry.freeEntry
	if index == noIndex {
		if registry.stats.OutstandingIdentities != len(registry.entries) {
			return noIndex, 0, registry.corruptLocked(
				errors.New("identity free list ended before capacity"),
			)
		}
		return noIndex, 0, ErrIdentityCapacity
	}
	if int(index) >= len(registry.entries) || int(tableIndex) >= len(registry.table) ||
		int(groupIndex) >= len(registry.groupTable) {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid identity allocation index"))
	}
	if registry.stats.OutstandingIdentities < 0 ||
		registry.stats.OutstandingIdentities >= len(registry.entries) ||
		registry.table[tableIndex].state != tableEmpty {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid identity allocation count or table slot"))
	}
	groupSlot := &registry.groupTable[groupIndex]
	if groupSlot.state != tableOccupied ||
		groupSlot.group != identity.position.group || groupSlot.identityCount == 0 ||
		int(groupSlot.identityCount) > registry.stats.OutstandingIdentities+1 {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid identity allocation group"))
	}
	if groupSlot.entryHead != noIndex {
		if int(groupSlot.entryHead) >= len(registry.entries) {
			return noIndex, 0, registry.corruptLocked(errors.New("identity allocation group head is out of range"))
		}
		head := &registry.entries[groupSlot.entryHead]
		if !head.active || head.position.group != identity.position.group ||
			head.groupPrevious != noIndex {
			return noIndex, 0, registry.corruptLocked(errors.New("identity allocation group head is corrupt"))
		}
	}
	record := &registry.entries[index]
	if record.active || record.freeOrGroupNext == index ||
		(record.freeOrGroupNext != noIndex && int(record.freeOrGroupNext) >= len(registry.entries)) {
		return noIndex, 0, registry.corruptLocked(errors.New("corrupt identity free-list record"))
	}
	generation, err := nextGeneration(record.generation)
	if err != nil {
		registry.poisonLocked(err)
		return noIndex, 0, registry.failure
	}
	registry.freeEntry = record.freeOrGroupNext
	*record = entryRecord{
		position:        identity.position,
		fingerprint:     identity.fingerprint,
		logical:         identity.logical,
		generation:      generation,
		freeOrGroupNext: groupSlot.entryHead, groupPrevious: noIndex,
		attemptHead: noIndex,
		tableSlot:   tableIndex, tenantLen: uint16(len(identity.tenant)), active: true,
	}
	if groupSlot.entryHead != noIndex {
		registry.entries[groupSlot.entryHead].groupPrevious = index
	}
	groupSlot.entryHead = index
	tenant := registry.tenantSlot(index)
	copy(tenant, identity.tenant)
	registry.table[tableIndex] = positionSlot{
		hash: hash, entry: index, generation: generation, state: tableOccupied,
	}
	registry.stats.OutstandingIdentities++
	registry.stats.PeakIdentities = max(registry.stats.PeakIdentities, registry.stats.OutstandingIdentities)
	return index, generation, nil
}

func (registry *Registry) allocateAttemptAtGroupLocked(
	entryIndex uint32,
	groupIndex uint32,
	ownerEpoch uint64,
) (uint32, uint64, error) {
	if registry.freeAttempt == noIndex {
		if registry.stats.OutstandingAttempts != len(registry.attempts) {
			return noIndex, 0, registry.corruptLocked(
				errors.New("attempt free list ended before capacity"),
			)
		}
		return noIndex, 0, ErrAttemptCapacity
	}
	if int(registry.freeAttempt) >= len(registry.attempts) ||
		int(entryIndex) >= len(registry.entries) {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid attempt free-list head"))
	}
	entry := &registry.entries[entryIndex]
	if !entry.active ||
		(entry.attemptCount == 0) != (entry.attemptHead == noIndex) ||
		entry.attemptCount >= uint16(registry.limits.MaxAttemptsPerIdentity) ||
		int(entry.attemptCount) > registry.stats.OutstandingAttempts ||
		registry.stats.OutstandingAttempts < 0 ||
		registry.stats.OutstandingAttempts >= registry.limits.MaxOutstandingAttempts {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid attempt allocation owner or count"))
	}
	if int(groupIndex) >= len(registry.groupTable) {
		return noIndex, 0, registry.corruptLocked(errors.New("attempt allocation lost its group"))
	}
	group := &registry.groupTable[groupIndex]
	if group.state != tableOccupied || group.group != entry.position.group ||
		group.identityCount == 0 || group.entryHead == noIndex ||
		group.ownerEpoch != ownerEpoch ||
		group.lifecycleAttempts >= uint32(registry.limits.MaxOutstandingAttempts) {
		return noIndex, 0, registry.corruptLocked(errors.New("attempt allocation has invalid lifecycle count"))
	}
	if entry.attemptHead != noIndex {
		if int(entry.attemptHead) >= len(registry.attempts) {
			return noIndex, 0, registry.corruptLocked(errors.New("attempt allocation head is out of range"))
		}
		head := &registry.attempts[entry.attemptHead]
		if !head.hasFlag(attemptActive) || head.entry != entryIndex ||
			head.entryGeneration != entry.generation || head.entryPrevious != noIndex {
			return noIndex, 0, registry.corruptLocked(errors.New("attempt allocation head is corrupt"))
		}
	}
	index := registry.freeAttempt
	record := &registry.attempts[index]
	if record.flags != 0 || record.state != 0 || record.next != noIndex ||
		record.waiterHead != noIndex || record.entry != noIndex ||
		record.pendingPrevious != noIndex || record.entryPrevious != noIndex ||
		record.freeOrPendingNext == index ||
		(record.freeOrPendingNext != noIndex && int(record.freeOrPendingNext) >= len(registry.attempts)) {
		return noIndex, 0, registry.corruptLocked(errors.New("corrupt attempt free-list record"))
	}
	generation, err := nextGeneration(record.generation)
	if err != nil {
		registry.poisonLocked(err)
		return noIndex, 0, registry.failure
	}
	registry.freeAttempt = record.freeOrPendingNext
	*record = attemptRecord{
		generation: generation, ownerEpoch: ownerEpoch, freeOrPendingNext: noIndex,
		next: entry.attemptHead, waiterHead: noIndex,
		entry: entryIndex, entryGeneration: entry.generation,
		state:           attemptPending,
		flags:           attemptLifecyclePending | attemptActive,
		pendingPrevious: noIndex, entryPrevious: noIndex,
	}
	if entry.attemptHead != noIndex {
		registry.attempts[entry.attemptHead].entryPrevious = index
	}
	entry.attemptHead = index
	entry.attemptCount++
	group.lifecycleAttempts++
	registry.stats.OutstandingAttempts++
	registry.stats.PeakAttempts = max(registry.stats.PeakAttempts, registry.stats.OutstandingAttempts)
	return index, generation, nil
}

func (registry *Registry) allocateWaiterLocked(
	attemptIndex uint32,
) (uint32, uint64, error) {
	if registry.freeWaiter == noIndex {
		if registry.stats.Waiters != len(registry.waiters) {
			return noIndex, 0, registry.corruptLocked(
				errors.New("waiter free list ended before capacity"),
			)
		}
		return noIndex, 0, ErrWaiterCapacity
	}
	if int(registry.freeWaiter) >= len(registry.waiters) ||
		int(attemptIndex) >= len(registry.attempts) {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid waiter free-list head"))
	}
	attempt := &registry.attempts[attemptIndex]
	if !attempt.hasFlag(attemptActive) || registry.stats.Waiters < 0 ||
		registry.stats.Waiters >= registry.limits.MaxWaiters ||
		attempt.waiterCount >= uint32(registry.limits.MaxWaiters) ||
		int(attempt.waiterCount) > registry.stats.Waiters ||
		(attempt.waiterCount == 0) != (attempt.waiterHead == noIndex) {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid waiter allocation owner or count"))
	}
	if attempt.waiterHead != noIndex {
		if int(attempt.waiterHead) >= len(registry.waiters) {
			return noIndex, 0, registry.corruptLocked(errors.New("waiter allocation head is out of range"))
		}
		head := &registry.waiters[attempt.waiterHead]
		if !head.active || head.attempt != attemptIndex ||
			head.attemptGeneration != attempt.generation || head.previous != noIndex {
			return noIndex, 0, registry.corruptLocked(errors.New("waiter allocation head is corrupt"))
		}
	}
	index := registry.freeWaiter
	record := &registry.waiters[index]
	if record.active || record.blocking || record.releasePending || record.wake == nil ||
		cap(record.wake) != 1 || record.freeNext == index ||
		(record.freeNext != noIndex && int(record.freeNext) >= len(registry.waiters)) {
		return noIndex, 0, registry.corruptLocked(errors.New("corrupt waiter free-list record"))
	}
	generation, err := nextGeneration(record.generation)
	if err != nil {
		registry.poisonLocked(err)
		return noIndex, 0, registry.failure
	}
	registry.freeWaiter = record.freeNext
	drainSignal(record.wake)
	wake := record.wake
	*record = waiterRecord{
		wake: wake, generation: generation, freeNext: noIndex,
		previous: noIndex, next: attempt.waiterHead,
		attempt: attemptIndex, attemptGeneration: attempt.generation,
		active: true,
	}
	if attempt.waiterHead != noIndex {
		registry.waiters[attempt.waiterHead].previous = index
	}
	attempt.waiterHead = index
	attempt.waiterCount++
	registry.stats.Waiters++
	registry.stats.PeakWaiters = max(registry.stats.PeakWaiters, registry.stats.Waiters)
	return index, generation, nil
}

func nextGeneration(previous uint64) (uint64, error) {
	if previous == math.MaxUint64 {
		return 0, ErrGenerationExhausted
	}
	return previous + 1, nil
}

func drainSignal(signal chan struct{}) {
	select {
	case <-signal:
	default:
	}
}

func notify(signal chan struct{}) {
	select {
	case signal <- struct{}{}:
	default:
	}
}

func (registry *Registry) releaseWaiterLocked(index uint32) bool {
	if int(index) >= len(registry.waiters) {
		registry.corruptLocked(errors.New("waiter release index is out of range"))
		return false
	}
	waiter := &registry.waiters[index]
	if !waiter.active || waiter.blocking || int(waiter.attempt) >= len(registry.attempts) {
		registry.corruptLocked(errors.New("waiter release found an invalid active record"))
		return false
	}
	attemptIndex := waiter.attempt
	attempt := &registry.attempts[attemptIndex]
	if !attempt.hasFlag(attemptActive) || attempt.generation != waiter.attemptGeneration ||
		attempt.waiterCount == 0 ||
		attempt.waiterCount > uint32(registry.limits.MaxWaiters) ||
		registry.stats.Waiters <= 0 || registry.stats.Waiters > len(registry.waiters) ||
		int(attempt.waiterCount) > registry.stats.Waiters ||
		waiter.wake == nil || cap(waiter.wake) != 1 ||
		(registry.freeWaiter != noIndex && int(registry.freeWaiter) >= len(registry.waiters)) ||
		registry.freeWaiter == index ||
		waiter.previous == index || waiter.next == index ||
		(waiter.previous != noIndex && waiter.previous == waiter.next) {
		registry.corruptLocked(errors.New("waiter release found invalid ownership or counts"))
		return false
	}
	if registry.freeWaiter != noIndex && registry.waiters[registry.freeWaiter].active {
		registry.corruptLocked(errors.New("waiter release found an active free-list head"))
		return false
	}
	if waiter.previous == noIndex {
		if attempt.waiterHead != index {
			registry.corruptLocked(errors.New("waiter release lost the attempt head"))
			return false
		}
	} else {
		if int(waiter.previous) >= len(registry.waiters) {
			registry.corruptLocked(errors.New("waiter release previous link is out of range"))
			return false
		}
		previous := &registry.waiters[waiter.previous]
		if !previous.active || previous.attempt != attemptIndex ||
			previous.attemptGeneration != attempt.generation || previous.next != index {
			registry.corruptLocked(errors.New("waiter release previous link is corrupt"))
			return false
		}
	}
	if waiter.next != noIndex {
		if int(waiter.next) >= len(registry.waiters) {
			registry.corruptLocked(errors.New("waiter release next link is out of range"))
			return false
		}
		next := &registry.waiters[waiter.next]
		if !next.active || next.attempt != attemptIndex ||
			next.attemptGeneration != attempt.generation || next.previous != index {
			registry.corruptLocked(errors.New("waiter release next link is corrupt"))
			return false
		}
	}
	if waiter.previous == noIndex {
		attempt.waiterHead = waiter.next
	} else {
		registry.waiters[waiter.previous].next = waiter.next
	}
	if waiter.next != noIndex {
		registry.waiters[waiter.next].previous = waiter.previous
	}
	attempt.waiterCount--
	wake := waiter.wake
	generation := waiter.generation
	*waiter = waiterRecord{
		wake: wake, generation: generation, freeNext: registry.freeWaiter,
		previous: noIndex, next: noIndex, attempt: noIndex,
	}
	registry.freeWaiter = index
	registry.stats.Waiters--
	if attempt.waiterCount == 0 && registry.attemptRemovableLocked(attempt) {
		return registry.removeAttemptLocked(attemptIndex)
	}
	return true
}

func (registry *Registry) requestWaiterReleaseLocked(index uint32) bool {
	if int(index) >= len(registry.waiters) {
		return false
	}
	waiter := &registry.waiters[index]
	if !waiter.active || waiter.releasePending {
		return false
	}
	if waiter.wake == nil || cap(waiter.wake) != 1 {
		registry.corruptLocked(errors.New("waiter release request found an invalid notification channel"))
		return false
	}
	if waiter.blocking {
		waiter.releasePending = true
		notify(waiter.wake)
		return true
	}
	return registry.releaseWaiterLocked(index)
}
