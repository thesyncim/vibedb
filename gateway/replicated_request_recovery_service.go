package gateway

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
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
			if applied >= head.PlanningLeaseExpiryIndex {
				cas.Operation = requestledger.OperationExpirePlanning
				cas.PlanningExpiry, err = requestledger.NewPlanningExpiryRequest(head, applied)
			} else if head.PlanningLeaseExpiryNanos != 0 {
				nowNanos := uint64(0)
				if wall := durableRequestPinWallNow(); wall > 0 {
					nowNanos = uint64(wall)
				}
				if nowNanos < head.PlanningLeaseExpiryNanos {
					return durableRequestRecoveryHeadOf(head, ack, applied), nil
				}
				cas.Operation = requestledger.OperationExpirePlanning
				cas.PlanningExpiry, err = requestledger.NewPlanningExpiryRequestAt(head, applied, nowNanos)
			} else {
				return durableRequestRecoveryHeadOf(head, ack, applied), nil
			}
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

// AbortStuckRequest reclaims a deterministically stalled PhaseSealed request
// when its coordinator has not committed. It verifies coordinator commit
// safety, drives confirmed coordinator abort and target abort-release to
// drop held intents, advances any remaining pre-terminal ledger waves to the
// abort branch, and settles the ledger record as OutcomeAborted (releasing the
// execution pin and removing the open-request index entry).
func (service *DurableRequestService) AbortStuckRequest(
	ctx context.Context,
	key DurableRequestLedgerKey,
	reason DurableRequestStallReason,
) (DurableRequestOutcome, bool, error) {
	if service == nil || ctx == nil || !key.RequestKey.Valid() || key.Digest == (replication.Digest{}) || !reason.DeterministicPreCommit() {
		return DurableRequestOutcome{}, false, ErrDurableRequest
	}
	service.inflight.enter(key.RequestKey)
	defer service.inflight.leave(key.RequestKey)

	home, err := service.home(key)
	if err != nil {
		return DurableRequestOutcome{}, false, err
	}
	head, ack, applied, err := service.openHead(ctx, home, key.RequestKey, 1)
	if err != nil {
		return DurableRequestOutcome{}, false, err
	}
	if ack.Revision != 0 {
		outcome, ackErr := durableRequestAckOutcome(ack)
		return outcome, true, ackErr
	}
	if head.Revision == 0 {
		return DurableRequestOutcome{}, false, nil
	}
	if head.RequestDigest != requestledger.Digest(key.Digest) {
		return DurableRequestOutcome{}, true, ErrDurableRequestConflict
	}
	if head.Phase == requestledger.PhaseTerminal {
		outcome, driveErr := service.drive(ctx, home, key, head, applied)
		return outcome, true, driveErr
	}
	if head.Phase != requestledger.PhaseSealed {
		return DurableRequestOutcome{}, true, ErrDurableRequestConflict
	}
	if head.NextStepOrdinal > head.AbortFinalWaveCount {
		// Already past the abort branch (commit path in progress); never abort.
		return DurableRequestOutcome{}, true, ErrDurableRequestConflict
	}

	runner, ok := service.runner.(*DurableRequestDistributedRunner)
	if !ok || runner == nil {
		return DurableRequestOutcome{}, true, ErrDurableRequestUnavailable
	}

	execution, err := service.openTerminalExecution(ctx, home, key, head, applied)
	if err != nil {
		return DurableRequestOutcome{}, true, err
	}
	route, acquire, lease, err := service.pins.AcquireOrRecover(ctx, execution)
	if err != nil {
		return DurableRequestOutcome{}, true, fmt.Errorf("gateway: abort stuck execution pin acquire/recover: %w", err)
	}
	execution, err = BindDurableRequestExecutionPin(execution, route, acquire, lease)
	if err != nil {
		return DurableRequestOutcome{}, true, fmt.Errorf("gateway: abort stuck execution pin binding: %w", err)
	}

	// Verify coordinator has not committed, and drive confirmed coordinator
	// abort + target abort-release so held intents do not block topology changes.
	if err := service.abortStuckParticipants(ctx, runner, execution); err != nil {
		return DurableRequestOutcome{}, true, err
	}

	// Clean up any lingering dynamic payload build before advancing ledger waves.
	if _, err := runner.payloads.Cleanup(ctx, home, key.RequestKey); err != nil {
		return DurableRequestOutcome{}, true, err
	}

	authority, err := runner.authority.TerminalAuthority(ctx, execution)
	if err != nil {
		return DurableRequestOutcome{}, true, err
	}

	head, applied, err = service.advanceStuckToAbortTerminal(ctx, runner, home, key, execution, authority, reason, applied)
	if err != nil {
		return DurableRequestOutcome{}, true, err
	}

	// Refresh pin & authority and settle the ledger terminal as OutcomeAborted.
	execution, err = runner.refreshExecutionPin(ctx, execution)
	if err != nil {
		return DurableRequestOutcome{}, true, err
	}
	authority, err = runner.authority.TerminalAuthority(ctx, execution)
	if err != nil {
		return DurableRequestOutcome{}, true, err
	}
	resultBytes, err := AppendDurableRequestResult(nil, DurableRequestResult{
		Committed:               false,
		AffectedRows:            0,
		Transaction:             execution.Recipe.Identity.ID,
		CatalogGeneration:       execution.Recipe.CatalogGeneration,
		ShardsFanned:            execution.Recipe.TargetCount,
		TransitionTag:           execution.Recipe.Contract.AbortTransitionTag,
		TerminalStateDigest:     execution.Recipe.Contract.AbortTerminalStateDigest,
		TerminalContractDigest:  execution.Recipe.Contract.TerminalContractDigest,
		RetirementWitnessDigest: execution.Recipe.Contract.RetirementWitnessDigest,
	})
	if err != nil {
		return DurableRequestOutcome{}, true, err
	}
	terminal, err := runner.terminal.Complete(ctx, DurableRequestTerminalPlan{
		Execution:         execution,
		Home:              home,
		Key:               key.RequestKey,
		Outcome:           requestledger.OutcomeAborted,
		AffectedRows:      0,
		AffectedRowsValid: false,
		Result:            resultBytes,
		RetirementWitness: requestledger.Digest(execution.Recipe.Contract.RetirementWitnessDigest),
		AckToken:          authority.AckToken,
		Release:           authority.Release,
		Lease:             execution.ExecutionPinLease,
	})
	if err != nil {
		return DurableRequestOutcome{}, true, err
	}
	if retirer, ok := service.pins.(DurableRequestExecutionPinRetirer); ok {
		if retireErr := retirer.RetireTerminal(ctx, execution); retireErr != nil {
			return DurableRequestOutcome{}, true, errors.Join(retireErr, ErrDurableRequestUnresolved)
		}
	}
	outcome, err := durableRequestTypedOutcome(terminal.Terminal)
	return outcome, true, err
}

func (service *DurableRequestService) abortStuckParticipants(
	ctx context.Context,
	runner *DurableRequestDistributedRunner,
	execution DurableRequestTypedExecutionContext,
) error {
	if err := execution.Targets.Reset(); err != nil {
		return err
	}
	var (
		coordLogical DurableRequestLogicalTarget
		coordFound   bool
	)
	var ordinal uint32
	for execution.Targets.Next() {
		logical := execution.Targets.Current()
		if ordinal == execution.Recipe.Identity.CoordinatorOrdinal {
			coordLogical = logical
			coordFound = true
			break
		}
		ordinal++
	}
	if err := execution.Targets.Err(); err != nil {
		return err
	}

	// An unavailable lookup is ambiguous. Never manufacture an abort decision
	// or release prepared targets on the strength of a failed read.
	if !coordFound || runner.resolver == nil || runner.recovery == nil {
		return ErrDurableRequestUnavailable
	}
	coordRoute, err := abortRecoveryRoute(ctx, runner.resolver, coordLogical, nil)
	if err != nil {
		if errors.Is(err, ErrDurableRequestRouteMismatch) && archivedAbort(ctx, runner.resolver, coordLogical, execution.Recipe, ReplicatedRoute{}, execution.Recipe.Identity.CoordinatorOrdinal) {
			return nil
		}
		return err
	}
	id := execution.Recipe.Identity.ID
	read, err := runner.recovery.ReadTransactionRecovery(ctx, coordRoute, replicatedstate.TransactionRecoveryReadRequest{
		Kind: replicatedstate.TransactionRecoveryLookupCoordinator, ID: id, MinimumApplied: 1, MaxRows: 1,
		MaxBytes: uint32(replicatedstate.TransactionRecoverySummaryBytes + distributedtxn.MaxCoordinatorRecordBytes)})
	if err != nil {
		return err
	}
	if !read.Complete || read.Applied == 0 || len(read.Records) != 1 {
		return ErrDurableRequestUnresolved
	}
	record := read.Records[0]
	if record.ID != id || record.Role != distributedtxn.ReplicatedRoleCoordinator || record.Revision == 0 {
		return ErrDurableRequestConflict
	}
	state := distributedtxn.CoordinatorState(record.State)
	switch state {
	case distributedtxn.CoordinatorRetired:
		if record.CoordinatorDecision != distributedtxn.CoordinatorAborted || record.AffectedRowsValid || record.AffectedRows != 0 || record.PayloadCount != execution.Recipe.TargetCount || len(record.Payload) != 0 {
			return ErrDurableRequestConflict
		}
		// A confirmed abort retirement follows all participant releases.
		return nil
	case distributedtxn.CoordinatorStaging, distributedtxn.CoordinatorAborted:
		// A changed owner may attest to a prior retirement, never authorize
		// an abort or retirement proposal with a different logical fence.
		if !durableRequestRouteMatchesTarget(coordRoute, coordLogical) {
			return ErrDurableRequestRouteMismatch
		}
	default:
		return ErrDurableRequestConflict
	}
	waves, hasProposer := runner.waves.(*DurableRequestLifecycleRunner)
	if !hasProposer || waves == nil || waves.proposer == nil {
		return ErrDurableRequestUnavailable
	}
	proposeControl := func(route ReplicatedRoute, control distributedtxn.ReplicatedCommand) error {
		encoder := replicatedTransactionCommandEncoder{tenant: execution.Recipe.Tenant}
		control.ControllerEpoch = execution.ExecutionPinLease.ControllerEpoch
		control.ExecutionPinDigest = distributedtxn.Digest(execution.Recipe.Contract.PinDigest)
		raw, e := encoder.appendExact(nil, execution.Recipe.Identity.RetryHome, route, control, nil)
		if e != nil {
			return e
		}
		result, e := waves.proposer.Propose(ctx, route, raw)
		if e != nil {
			return e
		}
		code, value, e := durableDistributedCompletion(raw, control, result.Completion)
		if e != nil {
			return errors.Join(e, ErrDurableRequestUnresolved)
		}
		if code != replicatedstate.ResultApplied {
			if control.Operation == distributedtxn.ReplicatedAbortReleaseTarget && code == replicatedstate.ResultTransactionConflict {
				return errAbortTargetConflict
			}
			return durableRequestParticipantRefusal(code)
		}
		if control.Role == distributedtxn.ReplicatedRoleCoordinator && (!value.RevisionValid || value.Revision != control.ExpectedRevision+1 || value.AffectedRowsValid) {
			return ErrDurableRequestConflict
		}
		return nil
	}
	decision := record.Revision
	if state == distributedtxn.CoordinatorStaging {
		if err := proposeControl(coordRoute, distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedAbortCoordinator,
			ID: id, ExpectedRevision: decision, PayloadKind: distributedtxn.ReplicatedPayloadNone,
		}); err != nil {
			return err
		}
		decision++
	}
	if err := execution.Targets.Reset(); err != nil {
		return err
	}
	// The abort decision is durable. Target fences and releases are now
	// independent across groups, but strictly ordered inside each target.
	release := func(work abortWork) error {
		if work.readOnly {
			return verifyAbortRelease(ctx, runner.recovery, id, coordRoute, work)
		}
		if e := proposeControl(work.route, distributedtxn.ReplicatedCommand{
			Role:             distributedtxn.ReplicatedRoleTarget,
			Operation:        distributedtxn.ReplicatedAbortReleaseTarget,
			ID:               execution.Recipe.Identity.ID,
			ExpectedRevision: 0,
			PayloadKind:      distributedtxn.ReplicatedPayloadTargetStage,
			// The coordinator's begin is every participant stage's.
			BeginWall: record.BeginWall,
			Target: distributedtxn.TransactionTargetStage{
				CoordinatorGroup:            distributedtxn.ID(coordRoute.Group.GroupID),
				CoordinatorShardIncarnation: distributedtxn.ID(coordRoute.Group.ShardIncarnation),
				CoordinatorAllocation:       coordRoute.AllocationGeneration,
				MutationDigest:              work.digest,
				TargetOrdinal:               work.ordinal,
			},
		}); e != errAbortTargetConflict {
			// A successful fence is itself a durable release (revision 1).
			return e
		}
		if e := proposeControl(work.route, distributedtxn.ReplicatedCommand{
			Role:             distributedtxn.ReplicatedRoleTarget,
			Operation:        distributedtxn.ReplicatedAbortReleaseTarget,
			ID:               execution.Recipe.Identity.ID,
			ExpectedRevision: 2,
			PayloadKind:      distributedtxn.ReplicatedPayloadNone,
		}); e != errAbortTargetConflict {
			return e
		}
		// A page may already be durable. Only the exact original
		// route can advance a matching target after the abort decision.
		return resolveAbortRelease(ctx, runner.recovery, id, coordRoute, work, proposeControl)
	}
	// Prevent concurrent proposals from sharing a single statement scratch.
	defer enterSharedContext(ctx)()
	var window [4]abortWork
	var replicas [len(window)][ServingReplicaCount]ReplicatedEndpoint
	used := 0
	// After a durable abort, a missing participant must block retirement,
	// but need not leave independent healthy groups holding their intents.
	// Keep just the first error and drain each bounded window in order.
	var incomplete error
	flush := func() {
		if e := releaseAbortWindow(ctx, window[:used], release); e != nil && incomplete == nil {
			incomplete = e
		}
		used = 0
	}
	var seen uint64
	for execution.Targets.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if seen >= execution.Recipe.TargetCount || seen > 1<<32-1 {
			return ErrDurableRequestConflict
		}
		ordinal := uint32(seen)
		seen++
		logical := execution.Targets.Current()
		targetRoute, resolveErr := abortRecoveryRoute(ctx, runner.resolver, logical, replicas[used][:])
		readOnly := !durableRequestRouteMatchesTarget(targetRoute, logical)
		if resolveErr != nil || readOnly {
			// After durable abort, a certified split archive can prove a
			// release. Otherwise require proof prepare was never admitted.
			if ordinal != execution.Recipe.Identity.CoordinatorOrdinal && errors.Is(resolveErr, ErrDurableRequestRouteMismatch) && archivedAbort(ctx, runner.resolver, logical, execution.Recipe, coordRoute, ordinal) {
				continue
			}
			reader, ok := service.ledger.(durableRequestWaveCutReader)
			if ok && ordinal != execution.Recipe.Identity.CoordinatorOrdinal {
				var scratch [requestledger.MaxPendingWaveSteps]requestledger.StepRef
				cut, e := reader.ReadWaveCut(ctx, execution.Home, execution.Key.RequestKey, scratch[:])
				if e != nil && resolveErr != nil {
					resolveErr = errors.Join(resolveErr, e)
				}
				if e == nil && prepareNeverAdmitted(execution.Recipe, cut, ordinal) {
					continue
				}
			}
		}
		if resolveErr != nil {
			flush()
			if incomplete == nil {
				incomplete = errors.Join(resolveErr, ErrDurableRequestRouteMismatch)
			}
			continue
		}
		window[used] = abortWork{route: targetRoute, readOnly: readOnly, ordinal: ordinal, digest: logical.MutationDigest}
		used++
		if used == len(window) {
			flush()
		}
	}

	flush()
	if err := execution.Targets.Err(); err != nil {
		return err
	}
	if !execution.Targets.Complete() || seen != execution.Recipe.TargetCount {
		return ErrDurableRequestUnresolved
	}
	if incomplete != nil {
		return incomplete
	}
	var storage [distributedtxn.ReplicatedRetirementSummaryBytes]byte
	payload, err := distributedtxn.AppendReplicatedRetirementSummary(storage[:0], distributedtxn.ReplicatedRetirementSummary{})
	if err != nil {
		return err
	}
	return proposeControl(coordRoute, distributedtxn.ReplicatedCommand{Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedRetireCoordinator,
		ID: id, ExpectedRevision: decision, PayloadKind: distributedtxn.ReplicatedPayloadRetirement, Payload: payload})
}

// The coordinator prepares with the manifest. Each other participant
// belongs to one ordered prepare wave. A pending wave may already be in flight.
func prepareNeverAdmitted(recipe DurableRequestRecipe, cut durableRequestWaveReadCut, ordinal uint32) bool {
	h := cut.Head
	n := recipe.TargetCount
	coord := recipe.Identity.CoordinatorOrdinal
	commit, abort := participantWaveCounts(0, n, recipe.Contract)
	if cut.Applied == 0 || h.Phase != requestledger.PhaseSealed || h.RequestDigest != requestledger.Digest(recipe.RequestDigest) || h.KeyDigest != requestledger.Digest(recipe.KeyDigest) ||
		n == 0 || n > 1<<32 || uint64(ordinal) >= n || uint64(coord) >= n || ordinal == coord ||
		h.AbortFinalWaveCount != recipe.Contract.AbortFinalWaveCount || h.AbortFinalWaveCount <= abort || h.FinalWaveCount+abort-commit != h.AbortFinalWaveCount {
		return false
	}
	if ordinal > coord {
		ordinal--
	}
	wave := h.AbortFinalWaveCount - abort + uint64(ordinal)/participantWidth(recipe.Contract)
	return h.NextStepOrdinal < wave || h.NextStepOrdinal == wave && cut.Pending.Revision == 0
}

func (service *DurableRequestService) advanceStuckToAbortTerminal(
	ctx context.Context,
	runner *DurableRequestDistributedRunner,
	home DurableRequestLedgerHome,
	key DurableRequestLedgerKey,
	execution DurableRequestTypedExecutionContext,
	authority DurableRequestTerminalAuthority,
	reason DurableRequestStallReason,
	applied uint64,
) (requestledger.HeadRecord, uint64, error) {
	obs := []byte("abort-stuck:" + reason.String())
	readWave := func(minApplied uint64) (requestledger.HeadRecord, requestledger.PendingWaveRecord, uint64, error) {
		var scratch [requestledger.MaxPendingWaveSteps]requestledger.StepRef
		if reader, ok := service.ledger.(durableRequestWaveCutReader); ok {
			cut, err := reader.ReadWaveCut(ctx, home, key.RequestKey, scratch[:])
			if err != nil {
				return requestledger.HeadRecord{}, requestledger.PendingWaveRecord{}, 0, err
			}
			return cut.Head, cut.Pending, max(minApplied, cut.Applied), nil
		}
		head, _, nextApplied, err := service.openHead(ctx, home, key.RequestKey, minApplied)
		if err != nil {
			return requestledger.HeadRecord{}, requestledger.PendingWaveRecord{}, 0, err
		}
		pendingRow, err := service.ledger.ReadRow(ctx, home, DurableRequestLifecycleRead{
			Key: key.RequestKey, Kind: replicatedstate.RequestLedgerReadPending,
			MinimumApplied: max(uint64(1), nextApplied), PendingSteps: scratch[:],
		})
		if err != nil {
			return requestledger.HeadRecord{}, requestledger.PendingWaveRecord{}, 0, err
		}
		var pending requestledger.PendingWaveRecord
		if pendingRow.Found && pendingRow.Kind == replicatedstate.RequestLedgerReadPending {
			pending = pendingRow.Pending
		}
		return head, pending, max(nextApplied, pendingRow.Applied), nil
	}

	head, pending, applied, err := readWave(applied)
	if err != nil {
		return requestledger.HeadRecord{}, applied, err
	}
	if head.Phase != requestledger.PhaseSealed || head.NextStepOrdinal > head.AbortFinalWaveCount {
		return requestledger.HeadRecord{}, applied, ErrDurableRequestConflict
	}

	advancePending := func(h requestledger.HeadRecord, p requestledger.PendingWaveRecord) (requestledger.HeadRecord, uint64, error) {
		finalWave := h.NextStepOrdinal+1 == h.AbortFinalWaveCount
		transitionTag := execution.Recipe.Contract.CommitTransitionTag
		cursor := appendDurableDistributedState(nil, durableDistributedState{
			branch: durableDistributedAborted, conflict: true,
		})
		if finalWave {
			transitionTag = h.AbortTerminalTransitionTag
			cursor = authority.AbortCursor
		}
		cont, contErr := requestledger.NewContinuation(h, p, h.Revision+1, transitionTag, cursor, obs)
		if contErr != nil {
			return requestledger.HeadRecord{}, applied, contErr
		}
		casRes, casErr := service.ledger.ApplyCAS(ctx, home, key.RequestKey, DurableRequestLifecycleCAS{
			Operation:        requestledger.OperationAdvance,
			ExpectedRevision: h.Revision,
			Revision:         cont.Revision,
			Continuation:     cont,
		})
		if casErr != nil {
			return requestledger.HeadRecord{}, applied, casErr
		}
		if casRes.Ledger.ResultCode != replicatedstate.ResultApplied {
			return requestledger.HeadRecord{}, applied, durableRequestLedgerRefusal(casRes.Ledger.ResultCode)
		}
		nextApplied := max(applied, casRes.Applied)
		if _, cleanErr := runner.payloads.Cleanup(ctx, home, key.RequestKey); cleanErr != nil {
			return requestledger.HeadRecord{}, nextApplied, cleanErr
		}
		nextHead, _, readApplied, readErr := service.openHead(ctx, home, key.RequestKey, nextApplied)
		return nextHead, max(nextApplied, readApplied), readErr
	}

	// If a pending wave is already staged on the ledger, advance and clean it up first.
	if pending.Revision != 0 {
		head, applied, err = advancePending(head, pending)
		if err != nil {
			return requestledger.HeadRecord{}, applied, err
		}
	}

	// Advance any remaining waves up to AbortFinalWaveCount using lightweight
	// plan-backed synthetic waves so ValidateTerminalContinuation is satisfied.
	for head.NextStepOrdinal < head.AbortFinalWaveCount {
		if err := ctx.Err(); err != nil {
			return requestledger.HeadRecord{}, applied, err
		}
		step := requestledger.StepRef{
			TargetSource:  requestledger.PayloadSourcePlan,
			CommandSource: requestledger.PayloadSourcePlan,
			TargetOffset:  0,
			TargetLength:  1,
			CommandOffset: 0,
			CommandLength: 1,
			TargetDigest:  head.KeyDigest,
			CommandDigest: head.PlanRoot,
		}
		pw, pwErr := requestledger.NewPendingWave(head, requestledger.PayloadBuildRecord{}, head.Revision+1, []requestledger.StepRef{step})
		if pwErr != nil {
			return requestledger.HeadRecord{}, applied, pwErr
		}
		casRes, casErr := service.ledger.ApplyCAS(ctx, home, key.RequestKey, DurableRequestLifecycleCAS{
			Operation:        requestledger.OperationPutPending,
			ExpectedRevision: head.Revision,
			Revision:         pw.Revision,
			Pending:          pw,
		})
		if casErr != nil {
			return requestledger.HeadRecord{}, applied, casErr
		}
		if casRes.Ledger.ResultCode != replicatedstate.ResultApplied {
			return requestledger.HeadRecord{}, applied, durableRequestLedgerRefusal(casRes.Ledger.ResultCode)
		}
		applied = max(applied, casRes.Applied)
		head.Revision = pw.Revision
		head, applied, err = advancePending(head, pw)
		if err != nil {
			return requestledger.HeadRecord{}, applied, err
		}
	}
	return head, applied, nil
}

var errAbortTargetConflict = errors.New("abort target conflict")

func abortRecoveryRoute(ctx context.Context, resolver DurableRequestRouteResolver, target DurableRequestLogicalTarget, dst []ReplicatedEndpoint) (ReplicatedRoute, error) {
	if catalog, ok := resolver.(*CatalogDurableRequestRouteResolver); ok {
		return catalog.resolveRecoveryGroup(ctx, target, dst)
	}
	route, err := resolver.ResolveDurableRequestTarget(ctx, target)
	if err != nil {
		return ReplicatedRoute{}, err
	}
	if !durableRequestRouteMatchesTarget(route, target) {
		return ReplicatedRoute{}, ErrDurableRequestRouteMismatch
	}
	// Custom resolvers may return views into the current recipe page.
	return cloneDurableRequestRoute(route), nil
}

// Only a matching cancellation fence, refused prepare or completed abort
// proves the participant holds no intents. Absence after a move proves nothing.
func verifyAbortRelease(ctx context.Context, reader durableDistributedRecoveryReader, id distributedtxn.ID, coord ReplicatedRoute, work abortWork) error {
	return resolveAbortRelease(ctx, reader, id, coord, work, nil)
}

func resolveAbortRelease(ctx context.Context, reader durableDistributedRecoveryReader, id distributedtxn.ID, coord ReplicatedRoute, work abortWork, propose func(ReplicatedRoute, distributedtxn.ReplicatedCommand) error) error {
	var r replicatedstate.TransactionRecoveryRecord
	minimum := uint64(1)
	var finalPages, finalRevision uint64
	for {
		read, err := reader.ReadTransactionRecovery(ctx, work.route, replicatedstate.TransactionRecoveryReadRequest{
			Kind: replicatedstate.TransactionRecoveryLookupTarget, ID: id,
			MinimumApplied: minimum, MaxRows: 1, MaxBytes: replicatedstate.TransactionRecoverySummaryBytes,
		})
		if err != nil {
			return err
		}
		if !read.Complete || read.Applied < minimum || len(read.Records) != 1 {
			return ErrDurableRequestUnresolved
		}
		r = read.Records[0]
		if r.ID != id || r.Role != distributedtxn.ReplicatedRoleTarget ||
			r.AffectedRowsValid || r.AffectedRows != 0 || !r.CommitTimestamp.IsEmpty() ||
			r.CoordinatorGroup != coord.Group.GroupID || r.CoordinatorShardIncarnation != coord.Group.ShardIncarnation ||
			r.CoordinatorAllocation != coord.AllocationGeneration || r.MutationDigest != work.digest {
			return ErrDurableRequestConflict
		}
		if finalPages != 0 && (!r.Paged || r.PagesStaged != finalPages || r.Revision != finalRevision) {
			return ErrDurableRequestConflict
		}
		if r.State == uint8(distributedtxn.TargetReleased) {
			break
		}
		if finalPages != 0 {
			return ErrDurableRequestUnresolved
		}
		if work.readOnly || propose == nil || !r.Paged || r.PayloadCount == 0 || r.CancellationWitness || r.TargetOrdinal != 0 ||
			r.PayloadKind != distributedtxn.ReplicatedPayloadTargetStage || r.PagesReleased >= r.PagesStaged ||
			r.Revision < r.PagesStaged || r.Revision-r.PagesStaged < r.PagesReleased {
			return ErrDurableRequestConflict
		}
		// One revision per staged or released page, plus one for a vote.
		vote := r.Revision - r.PagesStaged - r.PagesReleased
		if vote > 1 || !r.PrepareTimestamp.IsEmpty() && (vote != 1 || r.PagesStaged < 2) ||
			^uint64(0)-r.Revision <= r.PagesStaged-r.PagesReleased {
			return ErrDurableRequestConflict
		}
		switch distributedtxn.TargetState(r.State) {
		case distributedtxn.TargetStaged:
			if r.PagesReleased != 0 || !r.PrepareTimestamp.IsEmpty() {
				return ErrDurableRequestConflict
			}
		case distributedtxn.TargetPrepared:
			if r.PagesReleased != 0 || r.PrepareTimestamp.IsEmpty() {
				return ErrDurableRequestConflict
			}
		case distributedtxn.TargetReleasing:
			if r.PagesReleased == 0 {
				return ErrDurableRequestConflict
			}
		default:
			return ErrDurableRequestConflict
		}
		for page := r.PagesReleased; page < r.PagesStaged; page++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			op := distributedtxn.ReplicatedAbortReleaseTargetPage
			if page+1 == r.PagesStaged {
				op = distributedtxn.ReplicatedAbortReleaseTarget
			}
			err := propose(work.route, distributedtxn.ReplicatedCommand{
				Role: distributedtxn.ReplicatedRoleTarget, ID: id, Operation: op, ExpectedRevision: r.Revision,
				PayloadKind: distributedtxn.ReplicatedPayloadNone, Page: distributedtxn.TargetPage{Paged: true, Index: page},
			})
			if err != nil {
				return err
			}
			r.Revision++
		}
		// A fresh terminal read must confirm this exact page count and
		// revision before the coordinator may retire.
		finalPages, finalRevision = r.PagesStaged, r.Revision+1
		minimum = read.Applied
	}
	if r.Paged {
		if !r.PagedAbortReleased() {
			return ErrDurableRequestConflict
		}
	} else if r.CancellationWitness {
		if r.Revision != 1 || r.TargetOrdinal != work.ordinal {
			return ErrDurableRequestConflict
		}
	} else if r.Revision != 3 && r.Revision != 4 {
		return ErrDurableRequestConflict
	}
	return nil
}

type abortWork struct {
	readOnly bool
	route    ReplicatedRoute
	digest   distributedtxn.Digest
	ordinal  uint32
	err      error
}

// All calls finish before a borrowed window is reused or the coordinator
// retires. Report errors in manifest order regardless of completion order.
func releaseAbortWindow(ctx context.Context, window []abortWork, release func(abortWork) error) error {
	if len(window) == 0 {
		return nil
	}
	if len(window) == 1 {
		return release(window[0])
	}
	distributedtxn.VisitParticipants(ctx, len(window), func(i int) {
		window[i].err = release(window[i])
	})
	for i := range window {
		if window[i].err != nil {
			return window[i].err
		}
	}
	return nil
}
