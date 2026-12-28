package gateway

import (
	"context"
	cryptorand "crypto/rand"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (e *Executor) executeTransaction(
	ctx context.Context,
	snapshot *Snapshot,
	targets []transactionTarget,
	profile Profile,
) (*Result, error) {
	id, err := newTransactionID(cryptorand.Reader)
	if err != nil {
		return nil, err
	}
	coordinator := &targets[0]
	refs := make([]distributedtxn.TransactionTargetRef, len(targets))
	var mutationCount, mutationBytes uint64
	for i := range targets {
		target := &targets[i]
		statements := uint64(len(target.statements))
		if profile.MaxTransactionMutations == 0 ||
			mutationCount > profile.MaxTransactionMutations ||
			statements > profile.MaxTransactionMutations-mutationCount {
			return nil, ErrTransactionMutationLimit
		}
		mutationCount += statements
		target.mutation, err = shardservice.AppendMutationBatch(nil, target.statements)
		if err != nil {
			return nil, err
		}
		encodedBytes := uint64(len(target.mutation))
		if profile.MaxTransactionBytes == 0 || mutationBytes > profile.MaxTransactionBytes ||
			encodedBytes > profile.MaxTransactionBytes-mutationBytes {
			return nil, ErrTransactionByteLimit
		}
		mutationBytes += encodedBytes
		target.digest = distributedtxn.TargetDigest(
			target.bucketBits, target.scopes, target.mutation,
		)
		request := target.call.req
		refs[i] = distributedtxn.TransactionTargetRef{
			// The route strings are retained by participants through both immediate
			// coordinator passes; byteview avoids two identity allocations per shard.
			Distribution:         byteview.Bytes(string(request.Distribution)),
			Shard:                byteview.Bytes(string(request.Shard)),
			RoutingVersion:       uint64(request.RoutingVersion),
			AllocationGeneration: uint64(request.AllocationGeneration),
			OwnershipEpoch:       uint64(request.OwnershipEpoch), MutationDigest: target.digest,
			State: distributedtxn.TargetStaged,
		}
	}
	coordinatorRecord := distributedtxn.CoordinatorRecord{
		ID: id, State: distributedtxn.CoordinatorStaging, Revision: transactionInitialRevision,
		CatalogGeneration: snapshot.Generation(),
		RecoveryLease:     int64(DefaultInteractiveTxnLease),
		Targets:           refs,
	}
	stager := gatewayCoordinatorStager{
		executor: e, ctx: ctx, coordinator: coordinator, profile: profile,
	}
	if _, err := stageTransactionCoordinator(coordinatorRecord, &stager); err != nil {
		// A lost begin response is outcome-unknown until lookup proves whether
		// the coordinator exists. Do not introduce a new abort write merely to
		// discover whether the begin itself crossed durability.
		lookup := transactionRequest(
			coordinator.call.req, profile, shardservice.TransactionLookupCoordinator,
			id, 0, nil,
		)
		response, lookupErr := e.transactionRoundTrip(ctx, coordinator.call.address, lookup, profile)
		if errors.Is(lookupErr, ErrTransactionNotFound) {
			return nil, err
		}
		if lookupErr != nil {
			return nil, &TransactionOutcomeUnknownError{ID: id, Cause: errors.Join(err, lookupErr)}
		}
		state, stateErr := coordinatorReplyState(response, id)
		if stateErr != nil {
			return nil, &TransactionOutcomeUnknownError{ID: id, Cause: errors.Join(err, stateErr)}
		}
		if state == distributedtxn.CoordinatorCommitted {
			return nil, &CommittedTransactionError{ID: id, Cause: err}
		}
		if state != distributedtxn.CoordinatorStaging && state != distributedtxn.CoordinatorAborted {
			return nil, &TransactionOutcomeUnknownError{ID: id, Cause: errors.Join(err, ErrTransactionConflict)}
		}
		abortErr := e.abortCoordinator(ctx, id, coordinator, profile)
		if abortErr != nil {
			return nil, transactionAbortFailure(id, err, abortErr)
		}
		return nil, err
	}
	for i := range targets {
		target := &targets[i]
		target.record, err = distributedtxn.AppendTarget(nil, distributedtxn.TargetRecord{
			ID: id, State: distributedtxn.TargetStaged, Revision: transactionInitialRevision,
			RoutingVersion:            uint64(target.call.req.RoutingVersion),
			AllocationGeneration:      uint64(target.call.req.AllocationGeneration),
			OwnershipEpoch:            uint64(target.call.req.OwnershipEpoch),
			CoordinatorDistribution:   byteview.Bytes(string(coordinator.call.req.Distribution)),
			CoordinatorShard:          byteview.Bytes(string(coordinator.call.req.Shard)),
			CoordinatorAllocation:     uint64(coordinator.call.req.AllocationGeneration),
			CoordinatorRoutingVersion: uint64(coordinator.call.req.RoutingVersion),
			CoordinatorOwnershipEpoch: uint64(coordinator.call.req.OwnershipEpoch),
			BucketBits:                target.bucketBits, IntentScopes: target.scopes,
			MutationDigest: target.digest, Mutation: target.mutation,
		})
		if err != nil {
			abortErr := e.abortTransaction(ctx, id, coordinator, targets, profile)
			if abortErr != nil {
				return nil, transactionAbortFailure(id, err, abortErr)
			}
			return nil, err
		}
	}
	if err := e.targetCompletionPhase(ctx, id, targets, profile, shardservice.TransactionStageTarget, 0); err != nil {
		abortErr := e.abortTransaction(ctx, id, coordinator, targets, profile)
		if abortErr != nil {
			return nil, transactionAbortFailure(id, err, abortErr)
		}
		return nil, err
	}
	if err := e.targetCompletionPhase(
		ctx, id, targets, profile, shardservice.TransactionPrepareTarget,
		transactionInitialRevision,
	); err != nil {
		abortErr := e.abortTransaction(ctx, id, coordinator, targets, profile)
		if abortErr != nil {
			return nil, transactionAbortFailure(id, err, abortErr)
		}
		return nil, err
	}
	if err := e.commitCoordinator(ctx, id, coordinator, profile); err != nil {
		// A failed commit is resolved by lookup. commitCoordinator returns only
		// when it proved no committed decision or could not resolve the outcome.
		if errors.Is(err, ErrCommitOutcomeUnknown) {
			return nil, &TransactionOutcomeUnknownError{ID: id, Cause: err}
		}
		return nil, err
	}
	affected, applyErr := e.targetApplyPhase(
		ctx, id, targets, profile, shardservice.TransactionApplyTarget,
		transactionInitialRevision+1,
	)
	if applyErr != nil {
		return nil, &CommittedTransactionError{ID: id, Cause: applyErr}
	}
	if releaseErr := e.targetCompletionPhase(
		ctx, id, targets, profile, shardservice.TransactionReleaseTarget,
		transactionInitialRevision+2,
	); releaseErr != nil {
		return nil, &CommittedTransactionError{ID: id, Cause: releaseErr}
	}
	retire := transactionRequest(
		coordinator.call.req, profile, shardservice.TransactionRetireCoordinator,
		id, transactionInitialRevision+1, nil,
	)
	if _, err := e.transactionRoundTrip(ctx, coordinator.call.address, retire, profile); err != nil {
		return nil, &CommittedTransactionError{ID: id, Cause: err}
	}
	kind := distribution.RouteSingle
	if len(targets) > 1 {
		kind = distribution.RouteTargeted
	}
	e.metrics.observeRoute(kind, len(targets), ScatterNone)
	return &Result{
		Kind: shardservice.ResponseCompletion, RowsAffected: affected,
		RouteKind: kind, Generation: snapshot.Generation(), ShardsFanned: len(targets),
	}, nil
}

func newTransactionID(reader io.Reader) (distributedtxn.ID, error) {
	for {
		var id distributedtxn.ID
		if _, err := io.ReadFull(reader, id[:]); err != nil {
			return distributedtxn.ID{}, fmt.Errorf("gateway: generate transaction identity: %w", err)
		}
		if !id.IsZero() {
			return id, nil
		}
	}
}

func transactionRequest(
	template *shardservice.ShardRequest,
	profile Profile,
	operation shardservice.TransactionOperation,
	id distributedtxn.ID,
	revision uint64,
	record []byte,
) *shardservice.ShardRequest {
	transaction := shardservice.TransactionRequest{Operation: operation}
	switch operation {
	case shardservice.TransactionStageCoordinator,
		shardservice.TransactionStageTarget,
		shardservice.TransactionStageManifestCoordinator:
		transaction.Record = record
	case shardservice.TransactionStageManifestSegment:
		transaction.ID = id
		transaction.ManifestSegment = record
	default:
		transaction.ID = id
		transaction.Revision = revision
	}
	return &shardservice.ShardRequest{
		Distribution: template.Distribution, Shard: template.Shard,
		AllocationGeneration: template.AllocationGeneration,
		RoutingVersion:       template.RoutingVersion, OwnershipEpoch: template.OwnershipEpoch,
		ReadPolicy: shardservice.ReadStrong, ExecutionMode: shardservice.ExecutionReadWrite,
		Deadline: profile.PerShardDeadline, MaxRows: profile.PerShardRows,
		MaxResultBytes: profile.PerShardBytes,
		Transaction:    transaction,
	}
}

func (e *Executor) transactionRoundTrip(
	ctx context.Context,
	address string,
	request *shardservice.ShardRequest,
	profile Profile,
) (*shardservice.ShardResponse, error) {
	requestContext, cancel := context.WithTimeout(ctx, profile.PerShardDeadline)
	defer cancel()
	return e.client.Do(requestContext, address, request)
}

func (e *Executor) targetPhase(
	ctx context.Context,
	id distributedtxn.ID,
	targets []transactionTarget,
	profile Profile,
	operation shardservice.TransactionOperation,
	revision uint64,
) ([]*shardservice.ShardResponse, error) {
	if operation != shardservice.TransactionApplyTarget {
		return nil, e.targetCompletionPhase(
			ctx, id, targets, profile, operation, revision,
		)
	}
	responses := make([]*shardservice.ShardResponse, len(targets))
	errs := make([]error, len(targets))
	jobs := make(chan int)
	workers := min(max(1, profile.MaxConcurrency), len(targets))
	var wait sync.WaitGroup
	for range workers {
		wait.Go(func() {
			for i := range jobs {
				target := &targets[i]
				var record []byte
				if operation == shardservice.TransactionStageTarget {
					record = target.record
				}
				request := transactionRequest(
					target.call.req, profile, operation, id, revision, record,
				)
				responses[i], errs[i] = e.transactionRoundTrip(
					ctx, target.call.address, request, profile,
				)
			}
		})
	}
	for i := range targets {
		select {
		case jobs <- i:
		case <-ctx.Done():
			errs[i] = ctx.Err()
		}
	}
	close(jobs)
	wait.Wait()
	return responses, errors.Join(errs...)
}

type transactionPhaseResult struct {
	response *shardservice.ShardResponse
	err      error
}

// visitTargetPhase retains only a worker-sized result window. Wide
// transactions therefore do not allocate response and error slices merely to
// learn that a completion phase succeeded or to sum applied rows.
func (e *Executor) visitTargetPhase(
	ctx context.Context,
	id distributedtxn.ID,
	targets []transactionTarget,
	profile Profile,
	operation shardservice.TransactionOperation,
	revision uint64,
	visit func(*shardservice.ShardResponse) error,
) error {
	if len(targets) == 0 {
		return nil
	}
	workers := min(max(1, profile.MaxConcurrency), len(targets))
	results := make(chan transactionPhaseResult, workers)
	var next atomic.Uint64
	var wait sync.WaitGroup
	for range workers {
		wait.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= len(targets) {
					return
				}
				target := &targets[i]
				var record []byte
				if operation == shardservice.TransactionStageTarget {
					record = target.record
				}
				request := transactionRequest(
					target.call.req, profile, operation, id, revision, record,
				)
				response, err := e.transactionRoundTrip(
					ctx, target.call.address, request, profile,
				)
				results <- transactionPhaseResult{response: response, err: err}
			}
		})
	}
	var firstErr error
	for range targets {
		result := <-results
		if result.err != nil {
			if firstErr == nil {
				firstErr = result.err
			}
			continue
		}
		if visit != nil {
			if err := visit(result.response); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	wait.Wait()
	if firstErr != nil && errors.Is(firstErr, ErrTransactionConflict) &&
		(operation == shardservice.TransactionStageTarget || operation == shardservice.TransactionPrepareTarget) {
		// A shard refused this target for an overlapping prepared one,
		// which may belong to a lost gateway: recovery runs here, inline.
		e.noteLegacyConflict(ctx)
	}
	return firstErr
}

func (e *Executor) targetCompletionPhase(
	ctx context.Context,
	id distributedtxn.ID,
	targets []transactionTarget,
	profile Profile,
	operation shardservice.TransactionOperation,
	revision uint64,
) error {
	return e.visitTargetPhase(ctx, id, targets, profile, operation, revision, nil)
}

func (e *Executor) targetApplyPhase(
	ctx context.Context,
	id distributedtxn.ID,
	targets []transactionTarget,
	profile Profile,
	operation shardservice.TransactionOperation,
	revision uint64,
) (int64, error) {
	var affected int64
	err := e.visitTargetPhase(ctx, id, targets, profile, operation, revision,
		func(response *shardservice.ShardResponse) error {
			if response == nil || response.RowsAffected < 0 ||
				response.RowsAffected > math.MaxInt64-affected {
				return ErrTransactionConflict
			}
			affected += response.RowsAffected
			return nil
		})
	return affected, err
}

func (e *Executor) commitCoordinator(
	ctx context.Context,
	id distributedtxn.ID,
	coordinator *transactionTarget,
	profile Profile,
) error {
	commit := transactionRequest(
		coordinator.call.req, profile, shardservice.TransactionCommitCoordinator,
		id, transactionInitialRevision, nil,
	)
	if response, err := e.transactionRoundTrip(ctx, coordinator.call.address, commit, profile); err == nil {
		if response.Transaction.CoordinatorState == distributedtxn.CoordinatorCommitted {
			return nil
		}
		return ErrTransactionConflict
	}
	lookup := transactionRequest(
		coordinator.call.req, profile, shardservice.TransactionLookupCoordinator, id, 0, nil,
	)
	response, lookupErr := e.transactionRoundTrip(ctx, coordinator.call.address, lookup, profile)
	if lookupErr != nil {
		return errors.Join(ErrCommitOutcomeUnknown, lookupErr)
	}
	switch response.Transaction.CoordinatorState {
	case distributedtxn.CoordinatorCommitted:
		return nil
	case distributedtxn.CoordinatorStaging:
		response, err := e.transactionRoundTrip(ctx, coordinator.call.address, commit, profile)
		if err == nil && response.Transaction.CoordinatorState == distributedtxn.CoordinatorCommitted {
			return nil
		}
		return errors.Join(ErrCommitOutcomeUnknown, err)
	default:
		return ErrTransactionConflict
	}
}

func transactionAbortFailure(id distributedtxn.ID, cause, abortErr error) error {
	joined := errors.Join(cause, abortErr)
	if errors.Is(abortErr, ErrTransactionCommitted) {
		return &CommittedTransactionError{ID: id, Cause: joined}
	}
	if errors.Is(abortErr, ErrCommitOutcomeUnknown) ||
		errors.Is(abortErr, ErrTransactionNotFound) {
		return &TransactionOutcomeUnknownError{ID: id, Cause: joined}
	}
	// The abort decision is already durable. Participant tombstone cleanup may
	// still need recovery, but the transaction outcome itself is not unknown.
	return joined
}

// abortCoordinator first wins or resolves the only durable decision. Callers
// must not mutate target state until this returns nil. A lost race to
// commit is reported as a known committed outcome; an unresolvable response is
// outcome-unknown and leaves every target untouched.
func (e *Executor) abortCoordinator(
	ctx context.Context,
	id distributedtxn.ID,
	coordinator *transactionTarget,
	profile Profile,
) error {
	expected := uint64(transactionInitialRevision)
	var priorErr error
	for range 2 {
		abort := transactionRequest(
			coordinator.call.req, profile, shardservice.TransactionAbortCoordinator,
			id, expected, nil,
		)
		response, err := e.transactionRoundTrip(ctx, coordinator.call.address, abort, profile)
		if err == nil {
			state, stateErr := coordinatorReplyState(response, id)
			switch state {
			case distributedtxn.CoordinatorAborted:
				return nil
			case distributedtxn.CoordinatorCommitted:
				return ErrTransactionCommitted
			}
			priorErr = errors.Join(priorErr, stateErr, ErrTransactionConflict)
		} else {
			priorErr = errors.Join(priorErr, err)
		}

		lookup := transactionRequest(
			coordinator.call.req, profile, shardservice.TransactionLookupCoordinator,
			id, 0, nil,
		)
		response, lookupErr := e.transactionRoundTrip(ctx, coordinator.call.address, lookup, profile)
		if lookupErr != nil {
			if errors.Is(lookupErr, ErrTransactionNotFound) {
				return ErrTransactionNotFound
			}
			return errors.Join(ErrCommitOutcomeUnknown, priorErr, lookupErr)
		}
		state, stateErr := coordinatorReplyState(response, id)
		if stateErr != nil {
			return errors.Join(ErrCommitOutcomeUnknown, priorErr, stateErr)
		}
		switch state {
		case distributedtxn.CoordinatorAborted:
			return nil
		case distributedtxn.CoordinatorCommitted:
			return ErrTransactionCommitted
		case distributedtxn.CoordinatorStaging:
			expected = response.Transaction.Revision
			continue
		default:
			// Retired does not retain whether commit or abort won, so it is a
			// resolved terminal state but not a safe license to mutate participants.
			return errors.Join(ErrCommitOutcomeUnknown, priorErr, ErrTransactionConflict)
		}
	}
	return errors.Join(ErrCommitOutcomeUnknown, priorErr)
}

func coordinatorReplyState(
	response *shardservice.ShardResponse,
	id distributedtxn.ID,
) (distributedtxn.CoordinatorState, error) {
	if response == nil || response.Transaction.Role != shardservice.TransactionRoleCoordinator ||
		response.Transaction.ID != id {
		return 0, ErrTransactionConflict
	}
	return response.Transaction.CoordinatorState, nil
}

func (e *Executor) abortTransaction(
	ctx context.Context,
	id distributedtxn.ID,
	coordinator *transactionTarget,
	targets []transactionTarget,
	profile Profile,
) error {
	if err := e.abortCoordinator(ctx, id, coordinator, profile); err != nil {
		return err
	}
	if len(targets) == 0 {
		return nil
	}
	workers := min(max(1, profile.MaxConcurrency), len(targets))
	results := make(chan error, workers)
	var next atomic.Uint64
	var wait sync.WaitGroup
	for range workers {
		wait.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= len(targets) {
					return
				}
				results <- e.abortTransactionTarget(ctx, id, &targets[i], profile)
			}
		})
	}
	var firstErr error
	for range targets {
		if err := <-results; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	wait.Wait()
	return firstErr
}

func (e *Executor) abortTransactionTarget(
	ctx context.Context,
	id distributedtxn.ID,
	target *transactionTarget,
	profile Profile,
) error {
	lookup := transactionRequest(
		target.call.req, profile, shardservice.TransactionLookupTarget,
		id, 0, nil,
	)
	response, err := e.transactionRoundTrip(ctx, target.call.address, lookup, profile)
	if errors.Is(err, ErrTransactionNotFound) {
		abort := transactionRequest(
			target.call.req, profile, shardservice.TransactionAbortTarget,
			id, transactionInitialRevision, nil,
		)
		_, err = e.transactionRoundTrip(
			ctx, target.call.address, abort, profile,
		)
		return err
	}
	if err != nil {
		return err
	}
	state := response.Transaction.TargetState
	if state == distributedtxn.TargetAborted || state == distributedtxn.TargetReleased {
		return nil
	}
	if state != distributedtxn.TargetStaged && state != distributedtxn.TargetPrepared {
		return ErrTransactionConflict
	}
	abort := transactionRequest(
		target.call.req, profile, shardservice.TransactionAbortTarget,
		id, response.Transaction.Revision, nil,
	)
	_, err = e.transactionRoundTrip(ctx, target.call.address, abort, profile)
	return err
}
