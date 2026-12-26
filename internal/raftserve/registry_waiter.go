package raftserve

import (
	"context"
	"errors"
	"github.com/thesyncim/vibedb/internal/raftmodel"
)

// Waiter owns one bounded notification slot for one exact attempt.
type Waiter struct {
	registry   *Registry
	index      uint32
	generation uint64
}

// Poll returns ready=false while the exact attempt has not been observed in a
// published applied range.
func (waiter Waiter) Poll() (outcome Outcome, ready bool, err error) {
	registry := waiter.registry
	if registry == nil {
		return Outcome{}, false, ErrWaiterClosed
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	return registry.pollWaiterLocked(waiter)
}

// Wait waits without a helper goroutine. If cancellation linearizes before
// completion, it releases this waiter. If completion linearizes first, the
// ready outcome wins and remains owned until TakeCompletionInto or Cancel. At
// most one goroutine may block on a waiter and ctx must be non-nil.
func (waiter Waiter) Wait(ctx context.Context) (Outcome, error) {
	registry := waiter.registry
	if registry == nil {
		return Outcome{}, ErrWaiterClosed
	}
	if ctx == nil {
		return Outcome{}, ErrWaitContext
	}
	registry.mu.Lock()
	outcome, ready, err := registry.pollWaiterLocked(waiter)
	if err != nil || ready {
		registry.mu.Unlock()
		return outcome, err
	}
	record := &registry.waiters[waiter.index]
	if record.blocking {
		registry.mu.Unlock()
		return Outcome{}, ErrWaiterBusy
	}
	record.blocking = true
	signal := record.wake
	registry.mu.Unlock()
	for {
		select {
		case <-signal:
		case <-ctx.Done():
		}
		registry.mu.Lock()
		outcome, ready, err = registry.pollWaiterLocked(waiter)
		if err != nil {
			if int(waiter.index) < len(registry.waiters) {
				record = &registry.waiters[waiter.index]
				if record.active && record.generation == waiter.generation && record.blocking {
					record.blocking = false
					if record.releasePending && !registry.releaseWaiterLocked(waiter.index) {
						err = registry.failure
					}
				}
			}
			registry.mu.Unlock()
			return Outcome{}, err
		}
		record = &registry.waiters[waiter.index]
		if ready {
			record.blocking = false
			registry.mu.Unlock()
			return outcome, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			record.blocking = false
			if !registry.releaseWaiterLocked(waiter.index) {
				registry.mu.Unlock()
				return Outcome{}, registry.failure
			}
			registry.mu.Unlock()
			return Outcome{}, ctxErr
		}
		registry.mu.Unlock()
	}
}

func (registry *Registry) pollWaiterLocked(
	waiter Waiter,
) (Outcome, bool, error) {
	if registry.failure != nil {
		return Outcome{}, false, registry.failure
	}
	if int(waiter.index) >= len(registry.waiters) {
		return Outcome{}, false, ErrWaiterClosed
	}
	record := &registry.waiters[waiter.index]
	if !record.active || record.generation != waiter.generation {
		return Outcome{}, false, ErrWaiterClosed
	}
	if record.releasePending {
		return Outcome{}, false, ErrWaiterClosed
	}
	if int(record.attempt) >= len(registry.attempts) {
		return Outcome{}, false, registry.corruptLocked(
			errors.New("waiter attempt index is out of range"),
		)
	}
	attempt := &registry.attempts[record.attempt]
	if !attempt.hasFlag(attemptActive) || attempt.generation != record.attemptGeneration {
		return Outcome{}, false, registry.corruptLocked(
			errors.New("waiter references an invalid attempt"),
		)
	}
	switch attempt.state {
	case attemptPending, attemptSettling:
		return Outcome{}, false, nil
	case attemptComplete:
	default:
		return Outcome{}, false, registry.corruptLocked(
			errors.New("waiter observed an invalid attempt state"),
		)
	}
	if int(attempt.entry) >= len(registry.entries) {
		return Outcome{}, false, registry.corruptLocked(
			errors.New("waiter attempt entry is out of range"),
		)
	}
	entry := &registry.entries[attempt.entry]
	if !entry.active || entry.generation != attempt.entryGeneration {
		return Outcome{}, false, registry.corruptLocked(
			errors.New("waiter attempt references an invalid identity"),
		)
	}
	completionBytes := 0
	completionApplied := uint64(0)
	if attempt.hasFlag(attemptHasCompletion) {
		if entry.completionLen == 0 || int(entry.completionLen) > completionSlotBytes {
			return Outcome{}, false, registry.corruptLocked(
				errors.New("waiter completion metadata is invalid"),
			)
		}
		completionBytes = int(entry.completionLen)
		completionApplied = entry.completionApplied
	}
	return Outcome{
		Code: attempt.outcome, AppliedIndex: attempt.appliedIndex,
		CompletionAppliedSequence: completionApplied,
		CompletionBytes:           completionBytes,
	}, true, nil
}

// TakeCompletionInto copies a ready canonical completion into dst and releases
// this waiter. It returns ErrCompletionDestinationSmall without changing dst
// or releasing ownership when caller capacity is insufficient. A concurrent
// blocking Wait owns reclamation and makes TakeCompletionInto return
// ErrWaiterBusy.
func (waiter Waiter) TakeCompletionInto(
	dst []byte,
) ([]byte, Outcome, error) {
	dst, _, outcome, err := waiter.TakeCompletionIntoWithRefusal(dst, nil)
	return dst, outcome, err
}

// TakeCompletionIntoWithRefusal is TakeCompletionInto plus optional copy of the
// advisory MutationRefusal bytes recorded for the entry at apply time.
func (waiter Waiter) TakeCompletionIntoWithRefusal(
	dst []byte,
	refusalDst []byte,
) ([]byte, []byte, Outcome, error) {
	dst, refusalDst, _, outcome, err := waiter.TakeCompletionIntoWithSidecars(dst, refusalDst, nil)
	return dst, refusalDst, outcome, err
}

// TakeCompletionIntoWithSidecars is TakeCompletionInto plus optional copies of
// the advisory MutationRefusal and ReturnDocs sidecars recorded at apply time.
func (waiter Waiter) TakeCompletionIntoWithSidecars(
	dst []byte,
	refusalDst []byte,
	returnDocDst []byte,
) ([]byte, []byte, []byte, Outcome, error) {
	registry := waiter.registry
	if registry == nil {
		return dst, refusalDst, returnDocDst, Outcome{}, ErrWaiterClosed
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	outcome, ready, err := registry.pollWaiterLocked(waiter)
	if err != nil {
		return dst, refusalDst, returnDocDst, Outcome{}, err
	}
	record := &registry.waiters[waiter.index]
	if record.blocking {
		return dst, refusalDst, returnDocDst, Outcome{}, ErrWaiterBusy
	}
	if !ready {
		return dst, refusalDst, returnDocDst, Outcome{}, ErrWaiterPending
	}
	if outcome.CompletionBytes > cap(dst)-len(dst) {
		return dst, refusalDst, returnDocDst, outcome, ErrCompletionDestinationSmall
	}
	attempt := &registry.attempts[record.attempt]
	if attempt.hasFlag(attemptHasCompletion) {
		entry := &registry.entries[attempt.entry]
		slot := registry.completionSlot(attempt.entry)
		dst = append(dst, slot[:entry.completionLen]...)
		if refusalDst != nil && registry.refusalCount != 0 {
			refusalDst = registry.loadRefusalLocked(attempt.entry, entry.generation, refusalDst)
		}
		if returnDocDst != nil && registry.returnDocCount != 0 {
			returnDocDst = registry.loadReturnDocsLocked(attempt.entry, entry.generation, returnDocDst)
		}
	}
	if !registry.releaseWaiterLocked(waiter.index) {
		return dst, refusalDst, returnDocDst, Outcome{}, registry.failure
	}
	return dst, refusalDst, returnDocDst, outcome, nil
}

// HasReturnDocs reports whether entry waiter is currently holding a ReturnDocs
// sidecar frame without copying it.
func (waiter Waiter) HasReturnDocs() (int, bool) {
	registry := waiter.registry
	if registry == nil {
		return 0, false
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.returnDocCount == 0 || registry.returnDocSlots == nil {
		return 0, false
	}
	if _, ready, err := registry.pollWaiterLocked(waiter); err != nil || !ready {
		return 0, false
	}
	record := &registry.waiters[waiter.index]
	attempt := &registry.attempts[record.attempt]
	if !attempt.hasFlag(attemptHasCompletion) {
		return 0, false
	}
	entry := &registry.entries[attempt.entry]
	for i := range registry.returnDocSlots {
		slot := &registry.returnDocSlots[i]
		if slot.length != 0 && slot.entry == attempt.entry && slot.generation == entry.generation {
			return int(slot.length), true
		}
	}
	return 0, false
}

func (registry *Registry) storeReturnDocsLocked(entry uint32, generation uint64, data []byte) {
	if len(data) == 0 || len(data) > raftmodel.MaxNormalApplyReturnDocsBytes {
		return
	}
	if registry.returnDocSlots == nil {
		registry.returnDocSlots = new([maxRegistryReturnDocSlots]returnDocSidecarSlot)
	}
	free := -1
	for i := range registry.returnDocSlots {
		slot := &registry.returnDocSlots[i]
		if slot.length == 0 {
			if free < 0 {
				free = i
			}
			continue
		}
		if slot.entry == entry && slot.generation == generation {
			copy(slot.data[:len(data)], data)
			slot.length = uint16(len(data))
			return
		}
	}
	if free < 0 {
		return
	}
	slot := &registry.returnDocSlots[free]
	slot.entry = entry
	slot.generation = generation
	slot.length = uint16(len(data))
	copy(slot.data[:len(data)], data)
	registry.returnDocCount++
}

func (registry *Registry) loadReturnDocsLocked(entry uint32, generation uint64, dst []byte) []byte {
	if registry.returnDocSlots == nil {
		return dst
	}
	for i := range registry.returnDocSlots {
		slot := &registry.returnDocSlots[i]
		if slot.length != 0 && slot.entry == entry && slot.generation == generation {
			if cap(dst)-len(dst) >= int(slot.length) {
				dst = append(dst, slot.data[:slot.length]...)
			}
			return dst
		}
	}
	return dst
}

func (registry *Registry) clearReturnDocsLocked(entry uint32, generation uint64) {
	if registry.returnDocCount == 0 || registry.returnDocSlots == nil {
		return
	}
	for i := range registry.returnDocSlots {
		slot := &registry.returnDocSlots[i]
		if slot.length != 0 && slot.entry == entry && slot.generation == generation {
			slot.length = 0
			slot.entry = 0
			slot.generation = 0
			registry.returnDocCount--
			return
		}
	}
}

func (registry *Registry) storeRefusalLocked(entry uint32, generation uint64, data []byte) {
	if len(data) == 0 || len(data) > raftmodel.MaxNormalApplyRefusalBytes {
		return
	}
	free := -1
	for i := range registry.refusalSlots {
		slot := &registry.refusalSlots[i]
		if slot.length == 0 {
			if free < 0 {
				free = i
			}
			continue
		}
		if slot.entry == entry && slot.generation == generation {
			copy(slot.data[:len(data)], data)
			slot.length = uint8(len(data))
			return
		}
	}
	if free < 0 {
		return
	}
	slot := &registry.refusalSlots[free]
	slot.entry = entry
	slot.generation = generation
	slot.length = uint8(len(data))
	copy(slot.data[:len(data)], data)
	registry.refusalCount++
}

func (registry *Registry) loadRefusalLocked(entry uint32, generation uint64, dst []byte) []byte {
	for i := range registry.refusalSlots {
		slot := &registry.refusalSlots[i]
		if slot.length != 0 && slot.entry == entry && slot.generation == generation {
			if cap(dst)-len(dst) >= int(slot.length) {
				dst = append(dst, slot.data[:slot.length]...)
			}
			return dst
		}
	}
	return dst
}

func (registry *Registry) clearRefusalLocked(entry uint32, generation uint64) {
	if registry.refusalCount == 0 {
		return
	}
	for i := range registry.refusalSlots {
		slot := &registry.refusalSlots[i]
		if slot.length != 0 && slot.entry == entry && slot.generation == generation {
			slot.length = 0
			slot.entry = 0
			slot.generation = 0
			registry.refusalCount--
			return
		}
	}
}

// Cancel releases only this waiter's ownership. It never removes or blocks a
// Raft proposal that has already entered Host. If a Wait is blocking, physical
// slot reuse is deferred until that claimant observes cancellation and
// acknowledges the release.
func (waiter Waiter) Cancel() bool {
	registry := waiter.registry
	if registry == nil {
		return false
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if int(waiter.index) >= len(registry.waiters) {
		return false
	}
	record := &registry.waiters[waiter.index]
	if !record.active || record.generation != waiter.generation {
		return false
	}
	return registry.requestWaiterReleaseLocked(waiter.index)
}
