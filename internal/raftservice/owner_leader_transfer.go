package raftservice

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
)

// transferDelivery is the owner/request side of one retained leader
// transfer. Pending may be canceled before final admission; Dispatching is a
// one-way handoff immediately before the synchronous Host call and therefore
// never returns to Pending.
type transferDelivery struct {
	state atomic.Uint32
}

type pendingLeaderTransfer struct {
	request  ownerRequest
	guard    raftmember.LeaderTransferGuard
	prepared bool
	// admitted: RawNode accepted the transfer. The request is answered only
	// once the Runtime settles it (raftmember.LeaderTransferAbortTicks bounds
	// that), so a nil reply means this leader left the guard's term.
	admitted bool
	// received and admittedAt time the transfer for LeaderTransferReport.
	received, admittedAt time.Time
}

// beginLeaderTransfer gives every owner transfer source the same bounded
// lifecycle. Authorization and target selection happen before Host preparation;
// a transient settlement/Ready refusal retains the exact request without
// mutating Runtime authority. A zero guard means preparation has not yet
// crossed that Runtime fence and is retried by advancePendingLeaderTransfers.
func (owner *Owner) beginLeaderTransfer(request ownerRequest) error {
	if request.transferDelivery == nil {
		return ErrInvalidOwner
	}
	if request.transferDelivery.state.Load() != transferDeliveryPending {
		// The caller won the pre-admission cancellation CAS while this request
		// was still in ingress. No Runtime mutation is allowed.
		request.reply.send(ownerReply{err: errors.Join(errOwnerTransferCanceled, context.Canceled)})
		return nil
	}
	if owner.pendingTransfers == nil {
		owner.pendingTransfers = make(map[raftmember.GroupKey]*pendingLeaderTransfer)
	}
	if pending, exists := owner.pendingTransfers[request.group]; exists {
		if delivery := pending.request.transferDelivery; delivery == nil ||
			delivery.state.Load() != transferDeliveryCanceled {
			return raftmember.ErrLeaderTransferAlreadyPrepared
		}
		// A canceled caller may retry immediately after its CAS returns, before
		// the Owner's coalesced wake gets a turn. Reap only that canceled entry
		// here, preserving the exact successor guard and never releasing a
		// successor's lifecycle state.
		if pending.prepared {
			cancelErr := owner.host.CancelLeaderTransfer(request.group, pending.guard)
			if cancelErr != nil && !errors.Is(cancelErr, raftmember.ErrLeaderTransferGuard) {
				owner.settlePendingLeaderTransfer(request.group, pending, cancelErr)
				return cancelErr
			}
		}
		owner.settlePendingLeaderTransfer(request.group, pending, context.Canceled)
	}
	if request.transferDelivery.state.Load() != transferDeliveryPending {
		// Cancellation can race the cleanup above. Recheck before the first
		// operation that may revoke Runtime authority for this request.
		request.reply.send(ownerReply{err: errors.Join(errOwnerTransferCanceled, context.Canceled)})
		return nil
	}
	preparedRequest, guard, prepareErr := owner.prepareLeaderTransferRequest(request)
	if prepareErr != nil {
		if !leaderTransferRetryable(prepareErr) {
			return prepareErr
		}
		// Keep any target selected by the initial serialized authorization cut
		// with the retained request. In particular, schema leadership must not
		// silently retarget on every transient readiness/settlement retry.
		owner.retainPendingLeaderTransfer(request.group, &pendingLeaderTransfer{request: preparedRequest})
		return errOwnerTransferDeferred
	}
	owner.retainPendingLeaderTransfer(request.group, &pendingLeaderTransfer{
		request: preparedRequest, guard: guard, prepared: true,
	})
	return errOwnerTransferDeferred
}

func (owner *Owner) retainPendingLeaderTransfer(
	key raftmember.GroupKey, pending *pendingLeaderTransfer,
) {
	pending.received = time.Now()
	owner.pendingTransfers[key] = pending
	owner.pendingTransferOrder = append(owner.pendingTransferOrder, key)
	if owner.pendingTransferSweep > 0 {
		// The active cancellation sweep must also visit a request appended
		// after its snapshot. One additional visit keeps the budget bounded by
		// the live table and preserves a full pass from the current cursor.
		owner.pendingTransferSweep++
	} else {
		// A newly retained request starts a bounded pass from the current cursor
		// even when the prior pass has completed. A one-visit budget could leave
		// an older entry ahead of a newly appended request unvisited after a
		// burst; the full live length preserves round-robin eventual service.
		owner.pendingTransferSweep = len(owner.pendingTransferOrder)
	}
}

func (owner *Owner) untrackPendingLeaderTransfer(key raftmember.GroupKey) {
	for index, candidate := range owner.pendingTransferOrder {
		if candidate != key {
			continue
		}
		copy(owner.pendingTransferOrder[index:], owner.pendingTransferOrder[index+1:])
		owner.pendingTransferOrder = owner.pendingTransferOrder[:len(owner.pendingTransferOrder)-1]
		if index < owner.pendingTransferCursor {
			owner.pendingTransferCursor--
		}
		if owner.pendingTransferCursor >= len(owner.pendingTransferOrder) {
			owner.pendingTransferCursor = 0
		}
		if owner.pendingTransferSweep > len(owner.pendingTransferOrder) {
			// A canceled predecessor can be reaped by beginLeaderTransfer,
			// outside the normal sweep.  Clamp the remaining dirty pass to the
			// live table so removal plus a successor cannot accumulate
			// duplicate work.
			owner.pendingTransferSweep = len(owner.pendingTransferOrder)
		}
		return
	}
}

func (owner *Owner) prepareLeaderTransferRequest(
	request ownerRequest,
) (ownerRequest, raftmember.LeaderTransferGuard, error) {
	var (
		guard raftmember.LeaderTransferGuard
		err   error
	)
	switch request.kind {
	case requestMembership:
		guard, err = owner.prepareMembershipLeaderTransfer(request.membership)
	case requestSplitSourceLeadership:
		guard, err = owner.prepareLeaderTransferAdmission(request.fence, request.targetMember)
	case requestSchemaLeadershipTransfer:
		if request.targetMember == 0 {
			request.targetMember, err = owner.schemaLeadershipTarget(request.fence)
		}
		if err == nil {
			guard, err = owner.prepareLeaderTransferAdmission(request.fence, request.targetMember)
		}
	default:
		err = ErrInvalidOwner
	}
	return request, guard, err
}

func leaderTransferRetryable(err error) bool {
	return errors.Is(err, raftmodel.ErrReadyPending) ||
		errors.Is(err, raftmember.ErrAuthorityElectionBlocked) ||
		errors.Is(err, raftmember.ErrLeaderTransferTargetUnproven) ||
		errors.Is(err, ErrMembershipNotCaughtUp) ||
		errors.Is(err, raftmember.ErrResultSettlementPending)
}

func (owner *Owner) settlePendingLeaderTransfer(
	key raftmember.GroupKey, pending *pendingLeaderTransfer, err error,
) {
	if pending == nil {
		return
	}
	if delivery := pending.request.transferDelivery; delivery != nil &&
		delivery.state.Load() == transferDeliveryCanceled &&
		!errors.Is(err, errOwnerTransferCanceled) {
		err = errors.Join(errOwnerTransferCanceled, err)
	}
	if pending.request.transferDelivery != nil {
		pending.request.transferDelivery.state.Store(transferDeliveryCompleted)
	}
	if current, exists := owner.pendingTransfers[key]; exists && current == pending {
		delete(owner.pendingTransfers, key)
		owner.untrackPendingLeaderTransfer(key)
	}
	pending.request.reply.send(ownerReply{err: err})
	owner.release(pending.request.bytes)
}

// advancePendingLeaderTransfers services the separate bounded transfer
// table. It runs on every owner turn, so a multi-second authority or
// Ready wait never occupies ingressBarrier and never prevents ticks, peer
// traffic, or ReadIndex work. Only the final Pending->Dispatching CAS permits
// the synchronous Host admission.
func (owner *Owner) advancePendingLeaderTransfers() error {
	if owner.transferCancelWake.Swap(0) != 0 {
		// A dirty wake requests a complete pass over the table as it
		// exists now. Reset the remaining budget from the current cursor so a
		// cancellation of an entry visited earlier in an older pass is revisited
		// without accumulating unbounded work during a cancellation burst.
		owner.pendingTransferSweep = len(owner.pendingTransferOrder)
	}
	if len(owner.pendingTransferOrder) == 0 {
		owner.pendingTransferSweep = 0
		return nil
	}
	for visits := 0; visits < pendingTransferVisitQuantum &&
		len(owner.pendingTransferOrder) != 0; visits++ {
		if owner.pendingTransferSweep > 0 {
			owner.pendingTransferSweep--
		}
		if owner.pendingTransferCursor >= len(owner.pendingTransferOrder) {
			owner.pendingTransferCursor = 0
		}
		key := owner.pendingTransferOrder[owner.pendingTransferCursor]
		owner.pendingTransferCursor++
		pending := owner.pendingTransfers[key]
		if pending == nil {
			delete(owner.pendingTransfers, key)
			owner.untrackPendingLeaderTransfer(key)
			continue
		}
		if pending.admitted {
			owner.settleAdmittedLeaderTransfer(key, pending)
			continue
		}
		delivery := pending.request.transferDelivery
		if delivery != nil && delivery.state.Load() == transferDeliveryCanceled {
			if pending.prepared {
				cancelErr := owner.host.CancelLeaderTransfer(key, pending.guard)
				if cancelErr != nil && !errors.Is(cancelErr, raftmember.ErrLeaderTransferGuard) {
					// A consumed guard cannot be canceled, but it should never be
					// present in this branch because Dispatching is one-way. Preserve
					// the exact cleanup error without touching a successor guard.
					owner.settlePendingLeaderTransfer(key, pending, cancelErr)
					continue
				}
			}
			owner.settlePendingLeaderTransfer(key, pending, context.Canceled)
			continue
		}
		if delivery != nil && delivery.state.Load() != transferDeliveryPending {
			continue
		}
		if !pending.prepared {
			preparedRequest, guard, prepareErr := owner.prepareLeaderTransferRequest(pending.request)
			if prepareErr != nil {
				if leaderTransferRetryable(prepareErr) {
					continue
				}
				owner.settlePendingLeaderTransfer(key, pending, prepareErr)
				continue
			}
			pending.request, pending.guard, pending.prepared = preparedRequest, guard, true
		}
		// Readiness is the cheap local gate and usually remains blocked while a
		// Ready boundary or election promise drains. Avoid rereading durable
		// authorization metadata on every blocked retry; once it succeeds, the
		// metadata validation below is the final check immediately before CAS.
		if err := owner.host.CheckLeaderTransferReady(key, pending.guard); err != nil {
			if leaderTransferRetryable(err) {
				continue
			}
			if pending.prepared {
				_ = owner.host.CancelLeaderTransfer(key, pending.guard)
			}
			owner.settlePendingLeaderTransfer(key, pending, err)
			continue
		}
		var validationErr error
		switch pending.request.kind {
		case requestMembership:
			_, validationErr = owner.validateMembershipAdmission(pending.request.membership)
		case requestSplitSourceLeadership:
			validationErr = owner.validateLeaderTransferAdmission(
				pending.request.fence, pending.request.targetMember,
			)
		case requestSchemaLeadershipTransfer:
			validationErr = owner.validateLeaderTransferAdmission(
				pending.request.fence, pending.request.targetMember,
			)
		default:
			validationErr = ErrInvalidOwner
		}
		if validationErr != nil {
			if leaderTransferRetryable(validationErr) {
				continue
			}
			if pending.prepared {
				_ = owner.host.CancelLeaderTransfer(key, pending.guard)
			}
			owner.settlePendingLeaderTransfer(key, pending, validationErr)
			continue
		}
		if delivery != nil && !delivery.state.CompareAndSwap(
			transferDeliveryPending, transferDeliveryDispatching,
		) {
			continue
		}
		err := owner.host.TransferLeader(key, pending.guard)
		if err == nil {
			// Answer once the Runtime settles the admitted transfer. The
			// owner turns that run its ticks and peer messages poll it.
			pending.admitted, pending.admittedAt = true, time.Now()
			owner.settleAdmittedLeaderTransfer(key, pending)
			continue
		}
		_ = owner.host.CancelLeaderTransfer(key, pending.guard)
		if delivery != nil {
			delivery.state.Store(transferDeliveryCompleted)
		}
		owner.settlePendingLeaderTransfer(key, pending, err)
	}
	if owner.pendingTransferSweep > 0 || owner.transferCancelWake.Load() != 0 {
		// Continue the finite admission or cancellation pass without making
		// ordinary promise-blocked retries spin. A newly retained request and a
		// caller that sets the dirty flag both carry only bounded work across
		// Owner turns.
		owner.notifyTransfer()
	}
	return nil
}

// settleAdmittedLeaderTransfer answers an admitted transfer once its Runtime
// settled it: nil when this leader left the guard's term, and
// raftmember.ErrLeaderTransferNotEffective when the transfer was aborted with
// this leader still in place. Dispatching is one-way, so a caller that
// canceled after admission also waits for this bounded outcome.
func (owner *Owner) settleAdmittedLeaderTransfer(key raftmember.GroupKey, pending *pendingLeaderTransfer) {
	outcome, settled, err := owner.host.LeaderTransferOutcome(key, pending.guard)
	if err != nil {
		owner.settlePendingLeaderTransfer(key, pending, err)
		return
	}
	if !settled {
		return
	}
	owner.metrics.observeLeaderTransfer(LeaderTransferReport{
		Group: key, From: pending.guard.Member(), To: pending.guard.Target(), Term: pending.guard.Term(),
		Result: outcome.Result, PendingTicks: outcome.Ticks,
		Admission:  pending.admittedAt.Sub(pending.received),
		Settlement: time.Since(pending.admittedAt),
	})
	if outcome.Result == raftmember.LeaderTransferCompleted {
		owner.settlePendingLeaderTransfer(key, pending, nil)
		return
	}
	owner.settlePendingLeaderTransfer(key, pending, raftmember.ErrLeaderTransferNotEffective)
}

func (owner *Owner) finishPendingLeaderTransfers(cause error) {
	for key, pending := range owner.pendingTransfers {
		if pending == nil {
			delete(owner.pendingTransfers, key)
			owner.untrackPendingLeaderTransfer(key)
			continue
		}
		wasCanceled := false
		if delivery := pending.request.transferDelivery; delivery != nil {
			state := delivery.state.Load()
			wasCanceled = state == transferDeliveryCanceled
			if pending.prepared && (state == transferDeliveryPending || state == transferDeliveryCanceled) && owner.host != nil {
				_ = owner.host.CancelLeaderTransfer(key, pending.guard)
			}
			delivery.state.Store(transferDeliveryCompleted)
		}
		if current, exists := owner.pendingTransfers[key]; exists && current == pending {
			delete(owner.pendingTransfers, key)
			owner.untrackPendingLeaderTransfer(key)
		}
		if pending.request.reply != nil {
			replyErr := cause
			if wasCanceled {
				replyErr = errors.Join(errOwnerTransferCanceled, cause)
			}
			pending.request.reply.send(ownerReply{err: replyErr})
		}
		owner.release(pending.request.bytes)
	}
}
