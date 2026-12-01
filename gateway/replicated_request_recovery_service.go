package gateway

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// RecoveryHead reads the request's head, or its tombstone, at a leader cut.
func (service *DurableRequestService) RecoveryHead(
	ctx context.Context,
	key DurableRequestLedgerKey,
) (DurableRequestRecoveryHead, error) {
	if service == nil || ctx == nil || !validDurableRequestLedgerKey(key) {
		return DurableRequestRecoveryHead{}, ErrDurableRequest
	}
	home, err := service.home(key)
	if err != nil {
		return DurableRequestRecoveryHead{}, err
	}
	head, ack, applied, err := service.openHead(ctx, home, key.RequestKey, 1)
	if err != nil {
		return DurableRequestRecoveryHead{}, err
	}
	return durableRequestRecoveryHeadOf(head, ack, applied), nil
}

func durableRequestRecoveryHeadOf(
	head requestledger.HeadRecord,
	ack requestledger.AckRecord,
	applied uint64,
) DurableRequestRecoveryHead {
	if ack.Revision != 0 {
		return DurableRequestRecoveryHead{
			Found: true, Phase: requestledger.PhaseAcked, Revision: ack.Revision,
			Applied: applied, PinDigest: ack.PinDigest, NotExecuted: ack.NotExecuted(),
		}
	}
	if head.Revision == 0 {
		return DurableRequestRecoveryHead{Applied: applied}
	}
	return DurableRequestRecoveryHead{
		Found: true, Phase: head.Phase, Revision: head.Revision,
		NextStepOrdinal: head.NextStepOrdinal, Applied: applied, PinDigest: head.PinDigest,
	}
}

// durableRequestPlanningCleanupBytes bounds one CleanupPlanning chunk: at
// most 16 full plan pages (8 MiB of plan) are deleted per ledger command.
const durableRequestPlanningCleanupBytes = 16 * (requestledger.MaxPlanPageBytes + 4096)

// SettleUnplanned settles a request that never sealed its plan, acting only
// on the head at expectRevision and on the heads its own commands produce.
// A Planning head whose planning lease has expired by the ledger's
// applied-index rule is expired; an Expired head's appended plan pages are
// deleted in bounded CleanupPlanning chunks; a cleaned Expired head is
// retired as not executed, which in one apply deletes the head and its
// open-request row, installs the collected tombstone and releases its
// reservation. Every step is a revision CAS and leaves the head indexed until
// the retire, so a step that fails is found again by the next pass. A
// Planning head has dispatched nothing: only drive, from PhaseSealed on,
// acquires the execution pin or sends a participant command, and PhaseExpired
// has no edge to PhaseSealed. Any other head is returned untouched for the
// caller to judge.
func (service *DurableRequestService) SettleUnplanned(
	ctx context.Context,
	key DurableRequestLedgerKey,
	expectRevision uint64,
) (DurableRequestRecoveryHead, error) {
	if service == nil || ctx == nil || !validDurableRequestLedgerKey(key) || expectRevision == 0 {
		return DurableRequestRecoveryHead{}, ErrDurableRequest
	}
	home, err := service.home(key)
	if err != nil {
		return DurableRequestRecoveryHead{}, err
	}
	head, ack, applied, err := service.openHead(ctx, home, key.RequestKey, 1)
	if err != nil {
		return DurableRequestRecoveryHead{}, err
	}
	// Expiry, at most one cleanup chunk per plan page, then the retire. Each
	// step strictly advances the head revision.
	steps := uint64(2)
	if head.Revision != 0 {
		steps += head.PlanPageCount + 1
	}
	for step := uint64(0); ; step++ {
		if ack.Revision != 0 || step == steps || head.Revision == 0 || head.Revision != expectRevision {
			return durableRequestRecoveryHeadOf(head, ack, applied), nil
		}
		if head.RequestDigest != requestledger.Digest(key.Digest) {
			return durableRequestRecoveryHeadOf(head, ack, applied), ErrDurableRequestConflict
		}
		if err = ctx.Err(); err != nil {
			return durableRequestRecoveryHeadOf(head, ack, applied), err
		}
		cas := DurableRequestLifecycleCAS{
			ExpectedRevision: head.Revision, Revision: head.Revision + 1, Head: head,
		}
		switch {
		case head.Phase == requestledger.PhasePlanning:
			if applied < head.PlanningLeaseExpiryIndex {
				return durableRequestRecoveryHeadOf(head, ack, applied), nil
			}
			cas.Operation = requestledger.OperationExpirePlanning
			cas.PlanningExpiry, err = requestledger.NewPlanningExpiryRequest(head, applied)
		case head.Phase == requestledger.PhaseExpired && head.AppendedPageCount != 0:
			cas.Operation = requestledger.OperationCleanupPlanning
			cas.PlanningCleanup, err = requestledger.NewPlanningCleanupRequest(
				head, requestledger.MaxAckGCDeleteRows, durableRequestPlanningCleanupBytes,
			)
		case head.Phase == requestledger.PhaseExpired:
			cas.Operation = requestledger.OperationRetireExpiredPlanning
			cas.Revision = head.Revision + 2
		default:
			return durableRequestRecoveryHeadOf(head, ack, applied), nil
		}
		if err != nil {
			return durableRequestRecoveryHeadOf(head, ack, applied), errors.Join(err, ErrDurableRequestConflict)
		}
		result, applyErr := service.ledger.ApplyCAS(ctx, home, key.RequestKey, cas)
		minimum := applied
		if applyErr == nil {
			if result.Ledger.ResultCode == replicatedstate.ResultApplied {
				minimum = max(minimum, result.Applied)
			} else {
				applyErr = fmt.Errorf("%w: settlement code=%d phase=%d revision=%d",
					durableRequestLedgerRefusal(result.Ledger.ResultCode),
					result.Ledger.ResultCode, result.Ledger.Phase, result.Ledger.Revision)
			}
		}
		next, nextAck, nextApplied, readErr := service.openHead(ctx, home, key.RequestKey, minimum)
		if readErr != nil {
			return durableRequestRecoveryHeadOf(head, ack, applied), errors.Join(applyErr, readErr)
		}
		var landed bool
		switch cas.Operation {
		case requestledger.OperationExpirePlanning:
			landed = nextAck.Revision == 0 && next.Revision == head.Revision+1 &&
				next.Phase == requestledger.PhaseExpired
		case requestledger.OperationCleanupPlanning:
			landed = nextAck.Revision == 0 && next.Revision == head.Revision+1 &&
				next.Phase == requestledger.PhaseExpired &&
				(next.AppendedPageCount == 0 || next.ExpiredCleanupNextPage > head.ExpiredCleanupNextPage)
		default:
			landed = requestledger.ValidNotExecutedTombstone(nextAck) && nextAck.TerminalRevision == head.Revision
		}
		if !landed {
			// Someone else moved the head; it is theirs to judge next time.
			return durableRequestRecoveryHeadOf(next, nextAck, nextApplied), applyErr
		}
		head, ack, applied = next, nextAck, nextApplied
		expectRevision = head.Revision
	}
}
