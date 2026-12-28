package shardservice

import (
	"bytes"
	"context"
	"errors"
	"math"
	"time"
)

func ownerOlder(tsA uint64, idA RowLockOwnerID, tsB uint64, idB RowLockOwnerID) bool {
	if tsA != tsB {
		return tsA < tsB
	}
	return bytes.Compare(idA[:], idB[:]) < 0
}

func (slot *rowLockSlot) collectBlockers(waiter RowLockOwnerID, strength RowLockStrength, buf []RowLockOwnerID) []RowLockOwnerID {
	out := buf[:0]
	if blocks(slot.exclusive, waiter, slot.exclusiveStr, strength) {
		out = append(out, slot.exclusive)
	}
	for i := range slot.shared {
		if h := slot.shared[i]; blocks(h.owner, waiter, h.strength, strength) {
			out = append(out, h.owner)
		}
	}
	return out
}

func (gt *groupLockTable) setWaitingOn(waiter RowLockOwnerID, blockers []RowLockOwnerID) {
	if waiter == (RowLockOwnerID{}) {
		return
	}
	gt.waitMu.Lock()
	if len(blockers) == 0 {
		gt.waitingOn.delete(waiter)
	} else {
		edges := append(gt.waitingOn.getOrZero(waiter)[:0], blockers...)
		gt.waitingOn.put(waiter, edges)
	}
	gt.waitMu.Unlock()
}

func (gt *groupLockTable) clearWaitingOn(waiter RowLockOwnerID) {
	if waiter == (RowLockOwnerID{}) {
		return
	}
	gt.waitMu.Lock()
	gt.waitingOn.delete(waiter)
	gt.waitMu.Unlock()
}

// wouldCycle returns true if any conflicting holder in blockers transitively
// waits on waiter in gt.waitingOn. Uses stack buffers to stay zero-alloc for
// graphs up to 32 nodes.
func (gt *groupLockTable) wouldCycle(waiter RowLockOwnerID, blockers []RowLockOwnerID) bool {
	if waiter == (RowLockOwnerID{}) || len(blockers) == 0 {
		return false
	}
	gt.waitMu.Lock()
	defer gt.waitMu.Unlock()
	if gt.waitingOn.size() == 0 {
		return false
	}
	var stackBuf [32]RowLockOwnerID
	stack := stackBuf[:0]
	var visitedBuf [32]RowLockOwnerID
	visited := visitedBuf[:0]
	var visitedOverflow ownerTable[struct{}]
	overflowActive := false

	push := func(id RowLockOwnerID) {
		if id == (RowLockOwnerID{}) || id == waiter {
			return
		}
		if overflowActive {
			if _, ok := visitedOverflow.get(id); ok {
				return
			}
			visitedOverflow.put(id, struct{}{})
		} else {
			for i := range visited {
				if visited[i] == id {
					return
				}
			}
			if len(visited) < len(visitedBuf) {
				visited = append(visited, id)
			} else {
				overflowActive = true
				visitedOverflow.grow(64)
				for i := range visited {
					visitedOverflow.put(visited[i], struct{}{})
				}
				visitedOverflow.put(id, struct{}{})
			}
		}
		stack = append(stack, id)
	}

	for _, id := range blockers {
		if id == waiter {
			return true
		}
		push(id)
	}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for _, next := range gt.waitingOn.getOrZero(cur) {
			if next == waiter {
				return true
			}
			push(next)
		}
	}
	return false
}

// waitDieMustAbortLocked returns true if any conflicting holder on slot is
// strictly older than (requesterTS, requesterID).
func (slot *rowLockSlot) waitDieMustAbortLocked(
	requesterID RowLockOwnerID,
	requesterTS uint64,
	strength RowLockStrength,
) bool {
	if slot == nil {
		return false
	}
	checkHolder := func(holderID RowLockOwnerID, holderLease *rowLockOwnerLease, held RowLockStrength) bool {
		if !blocks(holderID, requesterID, held, strength) {
			return false
		}
		var holderTS uint64
		if holderLease != nil {
			holderTS = holderLease.ts.Load()
		}
		return ownerOlder(holderTS, holderID, requesterTS, requesterID)
	}
	if checkHolder(slot.exclusive, slot.exclusiveLease, slot.exclusiveStr) {
		return true
	}
	for i := range slot.shared {
		if checkHolder(slot.shared[i].owner, slot.shared[i].lease, slot.shared[i].strength) {
			return true
		}
	}
	return false
}

func (slot *rowLockSlot) earliestConflictExpiryLocked(requester RowLockOwnerID) time.Time {
	var earliestNs int64
	has := false
	observe := func(holder RowLockOwnerID, lease *rowLockOwnerLease) {
		if holder == (RowLockOwnerID{}) || holder == requester || lease == nil {
			return
		}
		exp := lease.expiresAt.Load()
		if exp == math.MinInt64 {
			return
		}
		if !has || exp < earliestNs {
			earliestNs = exp
			has = true
		}
	}
	observe(slot.exclusive, slot.exclusiveLease)
	for i := range slot.shared {
		observe(slot.shared[i].owner, slot.shared[i].lease)
	}
	if !has {
		return time.Time{}
	}
	return unixNanoToTime(earliestNs)
}

// waitLockSignal blocks until ch closes, ctx cancels, waitDeadline elapses, or
// earliestExpiry elapses. Returns (timedOutWait, ctxErr).
func waitLockSignal(
	ctx context.Context,
	ch <-chan struct{},
	now time.Time,
	waitDeadline time.Time,
	earliestExpiry time.Time,
) (timedOut bool, ctxErr error) {
	var wakeDur time.Duration
	hasWake := false
	wakeIsTimeout := false
	if !waitDeadline.IsZero() {
		d := waitDeadline.Sub(now)
		if d <= 0 {
			return true, nil
		}
		wakeDur = d
		hasWake = true
		wakeIsTimeout = true
	}
	if !earliestExpiry.IsZero() {
		d := earliestExpiry.Sub(now)
		if d <= 0 {
			return false, nil
		}
		if !hasWake || d < wakeDur {
			wakeDur = d
			hasWake = true
			wakeIsTimeout = false
		}
	}
	if !hasWake {
		select {
		case <-ch:
			return false, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	timer := time.NewTimer(wakeDur)
	defer timer.Stop()
	select {
	case <-ch:
		return false, nil
	case <-ctx.Done():
		return false, ctx.Err()
	case <-timer.C:
		return wakeIsTimeout, nil
	}
}

// RowLockConflictError is a refused acquire (ErrRowLocked or
// ErrRowLockDeadlock) that names one holder blocking it: the exclusive
// holder, or else the first shared holder other than the requester. The
// refusal wire carries Holder and HolderTag so the waiter can settle that
// transaction directly. Errors.Is matches the wrapped refusal.
type RowLockConflictError struct {
	Holder    RowLockOwnerID
	HolderTag uint64
	Err       error
}

func (e *RowLockConflictError) Error() string { return e.Err.Error() }
func (e *RowLockConflictError) Unwrap() error { return e.Err }

// RowLockConflictHolder returns the holder a refused acquire named.
func RowLockConflictHolder(err error) (RowLockOwnerID, uint64, bool) {
	var conflict *RowLockConflictError
	if errors.As(err, &conflict) && conflict.Holder != (RowLockOwnerID{}) {
		return conflict.Holder, conflict.HolderTag, true
	}
	return RowLockOwnerID{}, 0, false
}

// conflictLocked builds the refusal for a conflict on slot. The slot's shard lock is held.
func (slot *rowLockSlot) conflictLocked(requester RowLockOwnerID, refusal error) error {
	holder := slot.exclusive
	holderLease := slot.exclusiveLease
	if holder == requester {
		holder = RowLockOwnerID{}
		holderLease = nil
	}
	if holder == (RowLockOwnerID{}) {
		for i := range slot.shared {
			if slot.shared[i].owner != requester {
				holder = slot.shared[i].owner
				holderLease = slot.shared[i].lease
				break
			}
		}
	}
	if holder == (RowLockOwnerID{}) {
		return refusal
	}
	var tag uint64
	if holderLease != nil {
		tag = holderLease.tag
	}
	return &RowLockConflictError{Holder: holder, HolderTag: tag, Err: refusal}
}
