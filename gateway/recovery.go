package gateway

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

var (
	ErrRecoveryNotReady           = errors.New("gateway: distributed transaction logical recovery lease has not advanced")
	errRecoveryManifestIncomplete = errors.New("gateway: distributed transaction manifest is incomplete")
)

// RecoveryResult describes one transaction resolved entirely from shard-owned
// durable state.
type RecoveryResult struct {
	ID           distributedtxn.ID
	State        distributedtxn.CoordinatorState
	Targets      int
	RowsAffected int64
}

type recoveryCoordinator struct {
	call     shardCall
	response *shardservice.ShardResponse
}

// RecoverTransaction locates id's coordinator in the pinned catalog and
// redrives its monotone state machine. A missing target may force abort
// only after the coordinator's bounded replicated pulse lease and before a
// commit decision.
func (e *Executor) RecoverTransaction(ctx context.Context, id distributedtxn.ID) (RecoveryResult, error) {
	if id.IsZero() {
		return RecoveryResult{}, ErrTransactionNotFound
	}
	if ctx == nil {
		ctx = context.Background()
	}
	profile := e.profileFor(ClassAdmin)
	opctx, cancel := context.WithTimeout(ctx, profile.GlobalDeadline)
	defer cancel()
	snapshot, lease, err := e.pin(opctx, 0, 0)
	if err != nil {
		return RecoveryResult{}, err
	}
	defer lease.release()
	coordinator, err := e.findRecoveryCoordinator(opctx, snapshot, id, profile)
	if err != nil {
		return RecoveryResult{}, err
	}
	return e.recoverCoordinator(opctx, snapshot, coordinator, profile)
}

func (e *Executor) findRecoveryCoordinator(
	ctx context.Context,
	snapshot *Snapshot,
	id distributedtxn.ID,
	profile Profile,
) (recoveryCoordinator, error) {
	calls, err := snapshot.transactionCatalogCalls(profile)
	if err != nil {
		return recoveryCoordinator{}, err
	}
	found := make([]recoveryCoordinator, len(calls))
	errs := make([]error, len(calls))
	jobs := make(chan int)
	workers := min(max(1, profile.MaxConcurrency), len(calls))
	var wait sync.WaitGroup
	for range workers {
		wait.Go(func() {
			for i := range jobs {
				request := transactionRequest(
					calls[i].req, profile, shardservice.TransactionLookupCoordinator, id, 0, nil,
				)
				response, err := e.transactionRoundTrip(ctx, calls[i].address, request, profile)
				if errors.Is(err, ErrTransactionNotFound) {
					continue
				}
				if err != nil {
					errs[i] = err
					continue
				}
				found[i] = recoveryCoordinator{call: calls[i], response: response}
			}
		})
	}
	for i := range calls {
		select {
		case jobs <- i:
		case <-ctx.Done():
			errs[i] = ctx.Err()
		}
	}
	close(jobs)
	wait.Wait()
	if err := errors.Join(errs...); err != nil {
		return recoveryCoordinator{}, err
	}
	var coordinator recoveryCoordinator
	count := 0
	for i := range found {
		if found[i].response != nil {
			coordinator = found[i]
			count++
		}
	}
	if count == 0 {
		return recoveryCoordinator{}, ErrTransactionNotFound
	}
	if count != 1 {
		return recoveryCoordinator{}, ErrTransactionConflict
	}
	return coordinator, nil
}

func (snapshot *Snapshot) transactionCatalogCalls(profile Profile) ([]shardCall, error) {
	if snapshot == nil {
		return nil, ErrNoCatalog
	}
	count := 0
	for _, manifest := range snapshot.config.Manifests {
		count += manifest.ShardCount()
	}
	calls := make([]shardCall, 0, count)
	for _, manifest := range snapshot.config.Manifests {
		for i := 0; i < manifest.ShardCount(); i++ {
			shard, ok := manifest.ShardMetadataAt(i)
			if !ok || shard.LeaderCount == 0 {
				return nil, ErrTransactionConflict
			}
			leader, ok := manifest.ShardLeaderAt(i, 0)
			if !ok {
				return nil, ErrTransactionConflict
			}
			// This scanner speaks only the legacy shard-local journal protocol.
			// RF3 recovery reads its replicated hidden relations through the native
			// durable-request runner. A catalog may contain both authorities; never
			// send a legacy SQL-service request to a native RF3 endpoint.
			if _, replicated := snapshot.replicatedShardAt(manifest.Distribution(), shard.ID); replicated {
				continue
			}
			address, err := snapshot.Address(leader)
			if err != nil {
				return nil, err
			}
			calls = append(calls, newRecoveryShardCall(address, manifest, shard, profile))
		}
	}
	return calls, nil
}

func (e *Executor) recoverCoordinator(
	ctx context.Context,
	snapshot *Snapshot,
	coordinator recoveryCoordinator,
	profile Profile,
) (RecoveryResult, error) {
	reply := coordinator.response.Transaction
	switch reply.RecordKind {
	case shardservice.TransactionRecordInlineCoordinator:
		return e.recoverInlineCoordinator(ctx, snapshot, coordinator, profile)
	case shardservice.TransactionRecordManifestCoordinator:
		return e.recoverManifestCoordinator(ctx, snapshot, coordinator, profile)
	default:
		return RecoveryResult{}, ErrTransactionConflict
	}
}

// recoverInlineCoordinator is deliberately the original VTC1 recovery path.
// Keeping it separate prevents the paged VTCM lane from changing the fast
// path's fixed arena, request ordering, or durable transition semantics.
func (e *Executor) recoverInlineCoordinator(
	ctx context.Context,
	snapshot *Snapshot,
	coordinator recoveryCoordinator,
	profile Profile,
) (RecoveryResult, error) {
	reply := coordinator.response.Transaction
	var arena [distributedtxn.MaxInlineTargets]distributedtxn.TransactionTargetRef
	record, err := distributedtxn.OpenCoordinatorInto(reply.Record, arena[:])
	if err != nil || record.ID != reply.ID {
		return RecoveryResult{}, errors.Join(ErrTransactionConflict, err)
	}
	targets, err := snapshot.resolveRecoveryTargets(record.Targets, profile)
	if err != nil {
		return RecoveryResult{}, err
	}
	result := RecoveryResult{ID: record.ID, State: reply.CoordinatorState, Targets: len(targets)}
	targetReplies, missing, err := e.readRecoveryTargets(ctx, record, targets, profile)
	if err != nil {
		return RecoveryResult{}, err
	}

	switch reply.CoordinatorState {
	case distributedtxn.CoordinatorStaging:
		if missing != 0 {
			ready, leaseErr := e.recoveryLeaseExpired(
				ctx, coordinator, record.ID, reply.Revision, profile,
			)
			if leaseErr != nil || !ready {
				return result, errors.Join(leaseErr, ErrRecoveryNotReady)
			}
			if err := e.abortTransaction(ctx, record.ID, &targets[0], targets, profile); err != nil {
				return result, transactionAbortFailure(record.ID, nil, err)
			}
			return e.retireRecoveredCoordinator(ctx, coordinator, record.ID, 2, result, profile)
		}
		for i := range targetReplies {
			state := targetReplies[i].Transaction.TargetState
			if state == distributedtxn.TargetAborted {
				if err := e.abortTransaction(ctx, record.ID, &targets[0], targets, profile); err != nil {
					return result, transactionAbortFailure(record.ID, nil, err)
				}
				return e.retireRecoveredCoordinator(ctx, coordinator, record.ID, 2, result, profile)
			}
			if state != distributedtxn.TargetStaged && state != distributedtxn.TargetPrepared {
				return result, ErrTransactionConflict
			}
		}
		if _, err := e.targetPhase(
			ctx, record.ID, targets, profile, shardservice.TransactionPrepareTarget, 1,
		); err != nil {
			abortErr := e.abortTransaction(ctx, record.ID, &targets[0], targets, profile)
			if abortErr != nil {
				return result, transactionAbortFailure(record.ID, err, abortErr)
			}
			return result, err
		}
		if err := e.commitCoordinator(ctx, record.ID, &targets[0], profile); err != nil {
			if errors.Is(err, ErrCommitOutcomeUnknown) {
				return result, &TransactionOutcomeUnknownError{ID: record.ID, Cause: err}
			}
			return result, err
		}
		result.State = distributedtxn.CoordinatorCommitted
	case distributedtxn.CoordinatorCommitted:
		if missing != 0 {
			return result, ErrTransactionConflict
		}
	case distributedtxn.CoordinatorAborted:
		if err := e.abortTransaction(ctx, record.ID, &targets[0], targets, profile); err != nil {
			return result, transactionAbortFailure(record.ID, nil, err)
		}
		return e.retireRecoveredCoordinator(ctx, coordinator, record.ID, reply.Revision, result, profile)
	default:
		return result, ErrTransactionConflict
	}

	responses, err := e.targetPhase(
		ctx, record.ID, targets, profile, shardservice.TransactionApplyTarget, 2,
	)
	if err != nil {
		return result, &CommittedTransactionError{ID: record.ID, Cause: err}
	}
	for i := range responses {
		if responses[i] == nil || responses[i].RowsAffected < 0 {
			return result, ErrTransactionConflict
		}
		result.RowsAffected += responses[i].RowsAffected
	}
	if _, err := e.targetPhase(
		ctx, record.ID, targets, profile, shardservice.TransactionReleaseTarget, 3,
	); err != nil {
		return result, &CommittedTransactionError{ID: record.ID, Cause: err}
	}
	return e.retireRecoveredCoordinator(ctx, coordinator, record.ID, 2, result, profile)
}

func (e *Executor) retireRecoveredCoordinator(
	ctx context.Context,
	coordinator recoveryCoordinator,
	id distributedtxn.ID,
	revision uint64,
	result RecoveryResult,
	profile Profile,
) (RecoveryResult, error) {
	retire := transactionRequest(
		coordinator.call.req, profile, shardservice.TransactionRetireCoordinator,
		id, revision, nil,
	)
	response, err := e.transactionRoundTrip(ctx, coordinator.call.address, retire, profile)
	if err != nil {
		return result, err
	}
	result.State = response.Transaction.CoordinatorState
	return result, nil
}

// RecoverAll scans each legacy shard's bounded coordinator index and redrives
// each active identity once. The first error is joined after independent work
// continues; not-yet-expired incomplete transactions are left for a later pass.
func (e *Executor) RecoverAll(ctx context.Context) ([]RecoveryResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	profile := e.profileFor(ClassAdmin)
	snapshot, lease, err := e.pin(ctx, 0, 0)
	if err != nil {
		return nil, err
	}
	defer lease.release()
	calls, err := snapshot.transactionCatalogCalls(profile)
	if err != nil {
		return nil, err
	}
	seen := make(map[distributedtxn.ID]struct{})
	var (
		results []RecoveryResult
		errs    []error
	)
	for i := range calls {
		var cursor distributedtxn.ID
		for {
			request := transactionRequest(
				calls[i].req, profile, shardservice.TransactionScanCoordinator, cursor, 0, nil,
			)
			response, err := e.transactionRoundTrip(ctx, calls[i].address, request, profile)
			if err != nil {
				errs = append(errs, err)
				break
			}
			if response.Transaction.Role == shardservice.TransactionRoleNone {
				break
			}
			cursor = response.Transaction.ID
			if _, ok := seen[cursor]; ok {
				continue
			}
			seen[cursor] = struct{}{}
			result, err := e.recoverCoordinator(ctx, snapshot,
				recoveryCoordinator{call: calls[i], response: response}, profile)
			if errors.Is(err, ErrRecoveryNotReady) {
				continue
			}
			if err != nil {
				errs = append(errs, fmt.Errorf("recover %x: %w", cursor, err))
				continue
			}
			results = append(results, result)
		}
	}
	return results, errors.Join(errs...)
}

// legacyRecoveryGate drives legacy-journal recovery from the foreground:
// once when the gateway starts, then from conflicts. No pass can settle a
// coordinator before its recovery lease (DefaultInteractiveTxnLease, which
// every legacy coordinator record carries) runs out, so conflicts run at
// most one pass per lease, and the conflicting caller runs it itself.
// Concurrent conflicts never wait on or repeat a pass in progress.
type legacyRecoveryGate struct {
	running  atomic.Bool
	lastPass atomic.Int64 // Unix nanoseconds the last pass started
	started  sync.Once
}

// RecoverAtStart runs the startup recovery pass, once per executor: it
// settles the coordinators a lost gateway left whose leases already ran
// out. One it cannot settle yet is settled by the first conflict that
// meets its prepared targets after the lease. report receives a pass that
// resolved something or failed; it may be nil.
func (e *Executor) RecoverAtStart(ctx context.Context, report func([]RecoveryResult, error)) {
	if e == nil {
		return
	}
	e.legacyRecovery.started.Do(func() {
		e.legacyRecovery.lastPass.Store(time.Now().UnixNano())
		e.legacyRecovery.running.Store(true)
		defer e.legacyRecovery.running.Store(false)
		results, err := e.RecoverAll(e.recoveryContext(ctx))
		if report != nil && (len(results) != 0 || err != nil) {
			report(results, err)
		}
	})
}

// noteLegacyConflict runs a recovery pass inline when a legacy transaction
// or coherent reader met a prepared target, unless a pass ran within the
// last recovery lease or one is in progress. A pass is a scan of each
// shard's coordinator index and settles only coordinators whose lease ran
// out, so a conflict with a live transaction costs no writes. The pass
// runs under the gateway's internal authority, never the caller's, within
// the caller's deadline; each shard call keeps its own.
func (e *Executor) noteLegacyConflict(ctx context.Context) {
	if e == nil {
		return
	}
	gate := &e.legacyRecovery
	now := time.Now().UnixNano()
	if last := gate.lastPass.Load(); last != 0 && now-last < int64(DefaultInteractiveTxnLease) {
		return
	}
	if !gate.running.CompareAndSwap(false, true) {
		return
	}
	defer gate.running.Store(false)
	gate.lastPass.Store(now)
	pass := e.recoveryContext(context.Background())
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		pass, cancel = context.WithDeadline(pass, deadline)
		defer cancel()
	}
	_, _ = e.RecoverAll(pass)
}

func (e *Executor) recoveryContext(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, present := serviceauthz.FromContext(ctx); present || e == nil || !e.internalAuthority.Valid() {
		return ctx
	}
	authorized, err := serviceauthz.WithAuthority(ctx, e.internalAuthority)
	if err != nil {
		return ctx
	}
	return authorized
}
