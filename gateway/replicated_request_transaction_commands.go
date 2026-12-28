package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (progress *durableDistributedProgress) measureManifest(
	ctx context.Context,
) (distributedtxn.ManifestDescriptor, DurableRequestLogicalTarget, ReplicatedRoute, error) {
	if err := progress.execution.Targets.Reset(); err != nil {
		return distributedtxn.ManifestDescriptor{}, DurableRequestLogicalTarget{}, ReplicatedRoute{}, err
	}
	scratch := make([]byte, distributedtxn.ManifestSegmentBytes)
	builder, err := distributedtxn.NewManifestBuilder(scratch, func(distributedtxn.ManifestSegment) error { return nil })
	if err != nil {
		return distributedtxn.ManifestDescriptor{}, DurableRequestLogicalTarget{}, ReplicatedRoute{}, err
	}
	var coordinator DurableRequestLogicalTarget
	var coordinatorRoute ReplicatedRoute
	var ordinal uint64
	for progress.execution.Targets.Next() {
		logical := progress.execution.Targets.Current()
		route, ref, resolveErr := progress.resolve(ctx, logical)
		if resolveErr != nil {
			return distributedtxn.ManifestDescriptor{}, DurableRequestLogicalTarget{}, ReplicatedRoute{}, resolveErr
		}
		if ordinal == uint64(progress.execution.Recipe.Identity.CoordinatorOrdinal) {
			coordinator = cloneDurableLogicalTarget(logical)
			coordinatorRoute = cloneDurableRequestRoute(route)
		}
		if err = builder.Append(ref); err != nil {
			return distributedtxn.ManifestDescriptor{}, DurableRequestLogicalTarget{}, ReplicatedRoute{}, err
		}
		ordinal++
	}
	if err = progress.execution.Targets.Err(); err != nil ||
		!progress.execution.Targets.Complete() || ordinal != progress.execution.Recipe.TargetCount ||
		coordinatorRoute.Group == (raftmember.GroupKey{}) {
		return distributedtxn.ManifestDescriptor{}, DurableRequestLogicalTarget{}, ReplicatedRoute{},
			errors.Join(err, ErrDurableRequestConflict)
	}
	descriptor, err := builder.Seal()
	return descriptor, coordinator, coordinatorRoute, err
}

func (progress *durableDistributedProgress) beginManifest(
	ctx context.Context,
	descriptor distributedtxn.ManifestDescriptor,
	coordinator DurableRequestLogicalTarget,
	coordinatorRoute ReplicatedRoute,
) error {
	if err := progress.execution.Targets.Reset(); err != nil {
		return err
	}
	scratch := make([]byte, distributedtxn.ManifestSegmentBytes)
	var initial, pack []byte
	var started bool
	flushStart := func() error {
		if started {
			return nil
		}
		record, err := distributedtxn.AppendManifestCoordinator(nil, distributedtxn.ManifestCoordinatorRecord{
			ID: progress.execution.Recipe.Identity.ID, State: distributedtxn.CoordinatorStaging,
			Revision: 1, CatalogGeneration: progress.execution.Recipe.CatalogGeneration,
			RecoveryLease: progress.execution.Recipe.Identity.RecoveryLease, Manifest: descriptor,
		})
		if err != nil {
			return err
		}
		if progress.beginWall <= 0 {
			// A staged begin wins over this rebuild, and its settlement
			// adopts the staged wall (command's Settle).
			progress.beginWall = time.Now().UnixNano()
		}
		control := distributedtxn.ReplicatedCommand{
			Role:        distributedtxn.ReplicatedRoleCoordinator,
			Operation:   distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
			ID:          progress.execution.Recipe.Identity.ID,
			PayloadKind: distributedtxn.ReplicatedPayloadManifestCoordinator,
			BeginWall:   progress.beginWall,
			Payload:     append(record, initial...),
			Target: progress.targetStage(coordinator, coordinatorRoute,
				progress.execution.Recipe.Identity.CoordinatorOrdinal),
		}
		_, err = progress.command(ctx, coordinator, coordinatorRoute, control, coordinator.Batches,
			func(code uint32, value replicatedstate.TransactionCompletionResult) error {
				if code == replicatedstate.ResultIndexConflict || code == replicatedstate.ResultWrongShard {
					progress.state.conflict = true
					return nil
				}
				if code == replicatedstate.ResultTransactionReclaimed {
					// The floor passed the staged begin: the group created
					// nothing and never will for these bytes. Abort without a
					// coordinator (refusedBegin).
					if progress.beginWall <= 0 {
						return ErrDurableRequestConflict
					}
					progress.state.recordRefusal(code)
					progress.state.refusedBegin = progress.beginWall
					return nil
				}
				if replicatedstate.ResultDataRefusal(code) {
					progress.state.recordRefusal(code)
					return nil
				}
				if code != replicatedstate.ResultApplied {
					return durableRequestParticipantRefusal(code)
				}
				return nil
			}, false)
		started = err == nil
		return err
	}
	flushPack := func() error {
		if len(pack) == 0 {
			return nil
		}
		sequence, err := distributedtxn.OpenManifestSegmentSequence(pack)
		if err != nil {
			return err
		}
		control := distributedtxn.ReplicatedCommand{
			Role:             distributedtxn.ReplicatedRoleCoordinator,
			Operation:        distributedtxn.ReplicatedAppendManifestSegments,
			ID:               progress.execution.Recipe.Identity.ID,
			ExpectedRevision: uint64(sequence.FirstIndex()),
			PayloadKind:      distributedtxn.ReplicatedPayloadManifestSegments, Payload: pack,
			BeginWall: progress.state.refusedBegin,
		}
		_, err = progress.command(ctx, coordinator, coordinatorRoute, control, nil,
			func(code uint32, _ replicatedstate.TransactionCompletionResult) error {
				if code != replicatedstate.ResultApplied {
					return durableRequestParticipantRefusal(code)
				}
				return nil
			}, false)
		pack = pack[:0]
		return err
	}
	builder, err := distributedtxn.NewManifestBuilder(scratch, func(segment distributedtxn.ManifestSegment) error {
		if segment.Index < distributedtxn.MaxManifestSegmentsPerCommand {
			initial = append(initial, segment.Raw...)
			if segment.Index+1 == min(descriptor.SegmentCount, uint32(distributedtxn.MaxManifestSegmentsPerCommand)) {
				return flushStart()
			}
			return nil
		}
		pack = append(pack, segment.Raw...)
		if (segment.Index-uint32(distributedtxn.MaxManifestSegmentsPerCommand)+1)%
			uint32(distributedtxn.MaxManifestSegmentsPerCommand) == 0 {
			return flushPack()
		}
		return nil
	})
	if err != nil {
		return err
	}
	for progress.execution.Targets.Next() {
		_, ref, resolveErr := progress.resolve(ctx, progress.execution.Targets.Current())
		if resolveErr != nil {
			return resolveErr
		}
		if err = builder.Append(ref); err != nil {
			return err
		}
	}
	if err = progress.execution.Targets.Err(); err != nil {
		return err
	}
	got, err := builder.Seal()
	if err != nil || got != descriptor {
		return errors.Join(err, ErrDurableRequestDescriptorMismatch)
	}
	if err = flushStart(); err != nil {
		return err
	}
	return flushPack()
}

func (progress *durableDistributedProgress) command(
	ctx context.Context,
	logical DurableRequestLogicalTarget,
	route ReplicatedRoute,
	control distributedtxn.ReplicatedCommand,
	batches []replication.RelationMutationBatch,
	settle func(uint32, replicatedstate.TransactionCompletionResult) error,
	final bool,
) (_ bool, failure error) {
	ordinal := progress.ordinal
	stage := "admission"
	defer func() {
		if failure != nil {
			failure = fmt.Errorf("gateway: transaction wave %d role %d operation %d (%s): %w", ordinal, control.Role, control.Operation, stage, failure)
		}
	}()
	progress.ordinal++
	if ordinal < progress.next {
		return false, nil
	}
	if ordinal != progress.next {
		return false, ErrDurableRequestConflict
	}
	var err error
	stage = "execution-pin refresh"
	if lease, fresh := progress.pinHold.Fresh(progress.execution.ExecutionPinLease); fresh {
		// The held lease is live and not due: the wave's side-effect fence
		// reads the pin, so a separate refresh read adds nothing.
		progress.execution.ExecutionPinLease = lease
		progress.pinHold.Update(progress.execution)
	} else {
		progress.execution, err = progress.runner.refreshExecutionPin(ctx, progress.execution)
		if err != nil {
			return false, err
		}
		progress.pinHold.Update(progress.execution)
	}
	// Every participant and coordinator transition carries the same aggregate
	// execution authority and the controller epoch proven at wave admission.
	// Replicas persist this pair and reject stale or mismatched controllers
	// locally, avoiding a ledger-home ReadIndex on each shard proposal.
	lease := progress.execution.ExecutionPinLease
	if !lease.Valid() || lease.ControllerEpoch == 0 ||
		progress.execution.Recipe.Contract.PinDigest == (replication.Digest{}) {
		return false, ErrDurableRequestConflict
	}
	commandEpoch := lease.ControllerEpoch
	var observation *DurableRequestPayloadObservation
	if store, ok := progress.runner.payloads.(interface {
		ObserveCommandEpoch(context.Context, DurableRequestLedgerHome, requestledger.RequestKey, uint64, *DurableRequestPayloadObservation) (uint64, *DurableRequestPayloadObservation, error)
	}); ok {
		stage = "existing-command-epoch read"
		retained, observed, readErr := store.ObserveCommandEpoch(ctx, progress.execution.Home, progress.execution.Key.RequestKey, ordinal, progress.nextObservation)
		progress.nextObservation = nil
		if readErr != nil || retained > commandEpoch {
			return false, errors.Join(readErr, ErrDurableRequestConflict)
		}
		if retained != 0 {
			commandEpoch = retained
		}
		observation = observed
	} else if store, ok := progress.runner.payloads.(interface {
		ExistingCommandEpoch(context.Context, DurableRequestLedgerHome, requestledger.RequestKey, uint64) (uint64, error)
	}); ok {
		stage = "existing-command-epoch read"
		retained, readErr := store.ExistingCommandEpoch(ctx, progress.execution.Home, progress.execution.Key.RequestKey, ordinal)
		if readErr != nil || retained > commandEpoch {
			return false, errors.Join(readErr, ErrDurableRequestConflict)
		}
		if retained != 0 {
			commandEpoch = retained
		}
	}
	control.ControllerEpoch = commandEpoch
	control.ExecutionPinDigest = distributedtxn.Digest(progress.execution.Recipe.Contract.PinDigest)
	stage = "command encoding"
	exact, err := progress.encoder.appendExact(
		nil, progress.execution.Recipe.Identity.RetryHome, route, control, batches,
	)
	if err != nil {
		return false, err
	}
	target := bytes.Clone(route.Group.GroupID[:])
	wave := DurableRequestWave{
		Home: progress.execution.Home, Key: progress.execution.Key.RequestKey,
		LogicalTarget: logical, Identity: progress.execution.Recipe.Identity,
		Tenant:            progress.execution.Recipe.Tenant,
		PinID:             progress.execution.Recipe.Contract.PinID,
		ExecutionPinRoute: progress.execution.ExecutionPinRoute,
		ExecutionPinLease: progress.execution.ExecutionPinLease,
		CommandEpoch:      commandEpoch,
		Observation:       observation,
		Ordinal:           ordinal, Target: target, Command: exact,
	}
	if progress.pinHold != nil {
		wave.Renewed = progress.pinHold.Renewed
	}
	if len(progress.held) > 0 {
		prior := make([]DurableRequestWave, len(progress.held))
		for i := range progress.held {
			item := &progress.held[i]
			itemRoute, _, routeErr := progress.resolve(ctx, item.logical)
			if routeErr != nil {
				return false, routeErr
			}
			item.control.ControllerEpoch, item.control.ExecutionPinDigest = commandEpoch, control.ExecutionPinDigest
			raw, encodeErr := progress.encoder.appendExact(nil, progress.execution.Recipe.Identity.RetryHome, itemRoute, item.control, item.logical.Batches)
			if encodeErr != nil {
				return false, encodeErr
			}
			prior[i] = wave
			prior[i].Command, prior[i].Target, prior[i].LogicalTarget = raw, bytes.Clone(itemRoute.Group.GroupID[:]), item.logical
		}
		clear(progress.held)
		progress.held = progress.held[:0]
		wave.prior = prior
	}
	wave.Settle = func(proposal, observation []byte) (uint32, []byte, error) {
		// The group answered proposal, which is the staged wave (perhaps
		// under newer fences); exact is this attempt's rebuild, which can
		// differ from it in route-derived content and lost to it.
		code, value, decodeErr := durableDistributedCompletion(proposal, control, observation)
		if decodeErr != nil {
			return 0, nil, decodeErr
		}
		if control.Operation == distributedtxn.ReplicatedBeginPrepareManifestCoordinator {
			// The staged begin, not this rebuild's, is the transaction's.
			staged, beginErr := durableProposalBeginWall(proposal)
			if beginErr != nil {
				return 0, nil, beginErr
			}
			progress.beginWall = staged
		}
		if code == replicatedstate.ResultStaleFence {
			// A topology step applied between the wave's admission and its
			// apply. The group recorded nothing for the wave; the next
			// attempt proposes it under the group's newer fences.
			return 0, nil, fmt.Errorf("%w: %w: wave %d refused as a stale fence at apply",
				ErrDurableRequestRouteMismatch, raftservice.ErrServingFence, ordinal)
		}
		if settleErr := settle(code, value); settleErr != nil {
			return 0, nil, settleErr
		}
		if final {
			if progress.state.branch == durableDistributedCommitted {
				return progress.execution.Recipe.Contract.CommitTransitionTag,
					progress.authority.CommitCursor, nil
			}
			return progress.execution.Recipe.Contract.AbortTransitionTag,
				progress.authority.AbortCursor, nil
		}
		cursor := appendDurableDistributedState(nil, progress.state)
		return progress.execution.Recipe.Contract.CommitTransitionTag, cursor, nil
	}
	var waveResult DurableRequestWaveResult
	for attempt := 0; ; attempt++ {
		stage = "staged wave"
		waveResult, err = progress.runner.waves.RunStagedWave(ctx, wave)
		var advanced *durableExecutionPinAdvancedError
		if !errors.As(err, &advanced) || attempt == 3 || ctx.Err() != nil {
			if err != nil {
				return false, err
			}
			break
		}
		// A one-successor pin may expire while another catalog command is
		// applying. No wave side effect ran: reacquire the exact execution pin
		// and repeat admission with the unchanged participant command bytes.
		stage = "execution-pin refresh"
		progress.execution, err = progress.runner.refreshExecutionPin(ctx, progress.execution)
		if err != nil {
			return false, err
		}
		progress.pinHold.Update(progress.execution)
		wave.ExecutionPinRoute, wave.ExecutionPinLease = progress.execution.ExecutionPinRoute, progress.execution.ExecutionPinLease
	}
	stage = "payload cleanup"
	if store, ok := progress.runner.payloads.(interface {
		CleanupFrom(context.Context, DurableRequestLedgerHome, requestledger.RequestKey, DurableRequestLifecycleRow) (DurableRequestLifecycleRow, bool, error)
	}); ok {
		final, buildDeleted, cleanupErr := store.CleanupFrom(ctx, progress.execution.Home, progress.execution.Key.RequestKey, waveResult.Head)
		if cleanupErr != nil {
			return false, cleanupErr
		}
		// The next wave starts from the verified head and the build row this
		// cleanup deleted, instead of reading both again.
		if final.Found && buildDeleted && final.Head.NextStepOrdinal == ordinal+1 {
			progress.nextObservation = &DurableRequestPayloadObservation{Ordinal: ordinal + 1, Head: final}
		}
	} else if _, err = progress.runner.payloads.Cleanup(ctx, progress.execution.Home, progress.execution.Key.RequestKey); err != nil {
		return false, err
	}
	progress.next++
	return true, nil
}

func (progress *durableDistributedProgress) resolve(
	ctx context.Context,
	logical DurableRequestLogicalTarget,
) (ReplicatedRoute, distributedtxn.TransactionTargetRef, error) {
	route, err := progress.runner.resolver.ResolveDurableRequestTarget(ctx, logical)
	if err != nil {
		return ReplicatedRoute{}, distributedtxn.TransactionTargetRef{}, err
	}
	if !durableRequestRouteMatchesTarget(route, logical) ||
		!distributedtxn.ValidateIntentScopes(logical.IntentScopes, logical.BucketBits) ||
		logical.MutationDigest == (distributedtxn.Digest{}) {
		return ReplicatedRoute{}, distributedtxn.TransactionTargetRef{}, ErrDurableRequestRouteMismatch
	}
	route.membershipStable = progress.encoder.membershipStable
	return route, distributedtxn.TransactionTargetRef{
		Distribution:         byteview.Bytes(string(route.Distribution)),
		Shard:                byteview.Bytes(string(route.Shard)),
		RoutingVersion:       route.Command.RoutingVersion,
		AllocationGeneration: route.AllocationGeneration,
		OwnershipEpoch:       route.Command.OwnershipEpoch,
		AuthorityWitness:     replicatedTransactionRouteAuthorityWitness(route, progress.encoder.membershipStable),
		MutationDigest:       logical.MutationDigest,
		State:                distributedtxn.TargetStaged,
	}, nil
}

func (progress *durableDistributedProgress) targetStage(
	logical DurableRequestLogicalTarget,
	coordinator ReplicatedRoute,
	ordinal uint32,
) distributedtxn.TransactionTargetStage {
	return distributedtxn.TransactionTargetStage{
		CoordinatorGroup:            distributedtxn.ID(coordinator.Group.GroupID),
		CoordinatorShardIncarnation: distributedtxn.ID(coordinator.Group.ShardIncarnation),
		CoordinatorAllocation:       coordinator.AllocationGeneration,
		BucketBits:                  logical.BucketBits, IntentScopes: logical.IntentScopes,
		MutationDigest: logical.MutationDigest, TargetOrdinal: ordinal,
	}
}
