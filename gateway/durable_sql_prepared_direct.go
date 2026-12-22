package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// DurableSQLDirectPlan is a client-owned durable recipe, not a server cache.
// Durable outbox clients must fsync it with the identity before execution.
// PG autocommit clients may instead durably reserve never-reused sequences and
// report ambiguous outcomes after a crash. Any retry of an identity must retain
// these exact mutation bytes, including preimage guards;
// evaluating a computed assignment again would change the command identity.
type DurableSQLDirectPlan struct {
	Key               requestledger.RequestKey
	RequestDigest     replication.Digest
	CatalogGeneration uint64
	Target            ReplicatedTransactionTarget
}

// PrepareDirect performs validation and a bounded point preimage read. An
// eligible UPDATE may use the committed leader read because the retained
// mutation carries an exact full-row digest guard checked atomically at apply;
// every other shape uses the original linearizable lowering.
func (executor *DurableSQLRequestExecutor) PrepareDirect(ctx context.Context, key requestledger.RequestKey, tenant []byte, queries []Query) (plan *DurableSQLDirectPlan, err error) {
	defer func() {
		if err != nil {
			err = errors.Join(ErrDurableSQLNotAdmitted, err)
		}
	}()
	if executor == nil || executor.planner == nil || executor.data == nil || ctx == nil || !key.Valid() || key.IssuerSequence == 0 ||
		len(tenant) == 0 || requestledger.Digest(sha256.Sum256(tenant)) != key.TenantDigest {
		return nil, ErrDurableSQLRequest
	}
	if !executor.singleFast || len(queries) != 1 {
		return nil, ErrDurableSQLDirectIneligible
	}
	profile, err := executor.profile(queries)
	if err != nil {
		return nil, err
	}
	if err = validateQueryBatchAdmission(queries, profile); err != nil {
		return nil, err
	}
	if err = validateTypedQueriesSemantic(ctx, queries); err != nil {
		return nil, err
	}
	opctx, cancel := tightenTimeout(ctx, profile.GlobalDeadline)
	defer cancel()
	var lease catalogLease
	var targets []ReplicatedTransactionTarget
	var singlePrepared *PreparedPlan
	var handled bool
	refreshedMiss := false
	for {
		if contextErr := context.Cause(opctx); contextErr != nil {
			return nil, contextErr
		}
		lease = executor.planner.catalog.pinCurrent()
		if lease.snapshot == nil || lease.generation == 0 {
			lease.release()
			return nil, ErrNoCatalog
		}
		singlePrepared = nil
		targets, handled, err = executor.planner.planReplicatedSQLTransactionPrepared(
			opctx, lease.snapshot, queries, profile, executor.data,
			replicatedSQLCommittedLeaderPreimage, true, &singlePrepared,
		)
		if errors.Is(err, errPreparedDirectFallback) {
			singlePrepared = nil
			targets, handled, err = executor.planner.planReplicatedSQLTransactionPrepared(
				opctx, lease.snapshot, queries, profile, executor.data,
				replicatedSQLLinearizablePreimage, true, &singlePrepared,
			)
		}
		if provesCatalogBehind(err) {
			// A replica applied a route this catalog does not publish yet and
			// refused the planning read; nothing was proposed. Wait for the
			// covering publication and plan again.
			lease.release()
			if _, waitErr := awaitReplicatedRouteConvergence(
				opctx, executor.planner.catalog, executor.planner.refresh, err,
			); waitErr != nil {
				return nil, waitErr
			}
			continue
		}
		if !(errors.Is(err, ErrTableNotPlaced) || errors.Is(err, raftservice.ErrServingFence)) || refreshedMiss {
			break
		}
		refreshedMiss = true
		staleGeneration := lease.generation
		lease.release()
		if refreshErr := executor.planner.refreshAfterCatalogMiss(opctx, staleGeneration); refreshErr != nil {
			return nil, preserveCatalogMiss(err, refreshErr)
		}
	}
	defer lease.release()
	if err != nil {
		return nil, err
	}
	if !handled || !preparedDirectEligibleWithPlan(lease.snapshot, singlePrepared, queries, targets) {
		return nil, ErrDurableSQLDirectIneligible
	}
	if contextErr := context.Cause(opctx); contextErr != nil {
		return nil, contextErr
	}
	return &DurableSQLDirectPlan{Key: key, RequestDigest: replicatedSQLTransactionRequestDigest(queries), CatalogGeneration: lease.generation, Target: targets[0]}, nil
}

func preparedDirectEligible(queries []Query, targets []ReplicatedTransactionTarget) bool {
	return preparedDirectEligibleWithSnapshot(nil, queries, targets)
}

func computePreparedDirectUpdateExactPK(snapshot *Snapshot, statement *sqlast.Statement) bool {
	if statement == nil || statement.Kind != sqlast.KindUpdate || statement.Update == nil ||
		statement.Update.Returning != nil || len(statement.Update.OrderBy) != 0 ||
		statement.Update.Limit != nil {
		return false
	}
	if snapshot == nil {
		return statement.Update.Filter != nil && statement.Update.Filter.Where != nil
	}
	entry, ok := snapshot.replicatedTableAtBytes(byteview.Bytes(statement.Update.Table))
	if !ok {
		return false
	}
	profile, ok := snapshot.replicatedTableProfileAt(entry)
	if !ok {
		return false
	}
	return replicatedSQLExactPrimaryFilter(statement.Update.Filter, profile.PrimaryKeys)
}

func directSQLMutationEligibleWithPlan(
	snapshot *Snapshot,
	prepared *PreparedPlan,
	queries []Query,
	targets []ReplicatedTransactionTarget,
) bool {
	if len(queries) != 1 || len(targets) != 1 || len(targets[0].Batches) != 1 {
		return false
	}
	mutations := targets[0].Batches[0].Mutations
	if len(mutations) == 0 {
		return false
	}
	for index := range mutations {
		switch mutations[index].Kind {
		case replication.MutationPut, replication.MutationPutAbsentOrEqual,
			replication.MutationDelete, replication.MutationPutAbsent, replication.MutationPutIfAbsent,
			replication.MutationPutConflict, replication.MutationJSONInt64Delta:
		default:
			return false
		}
	}
	if !containsFoldASCII(queries[0].SQL, "SELECT") && !containsFoldASCII(queries[0].SQL, "RETURNING") {
		return true
	}
	if prepared != nil {
		return !prepared.directMutationDisallowedInsert
	}
	if snapshot != nil && len(queries[0].SQL) <= maxCachedSQLBytes {
		if cached, _ := snapshot.cachedPreparedPlan(queries[0].SQL); cached != nil {
			return !cached.directMutationDisallowedInsert
		}
	}
	return directSQLMutationEligible(queries, targets)
}

func preparedDirectEligibleWithSnapshot(snapshot *Snapshot, queries []Query, targets []ReplicatedTransactionTarget) bool {
	return preparedDirectEligibleWithPlan(snapshot, nil, queries, targets)
}

func preparedDirectEligibleWithPlan(snapshot *Snapshot, prepared *PreparedPlan, queries []Query, targets []ReplicatedTransactionTarget) bool {
	if directSQLMutationEligibleWithPlan(snapshot, prepared, queries, targets) {
		return true
	}
	// Only an exact primary-key equality UPDATE (no scan, ORDER BY, LIMIT, or
	// RETURNING) has a single-row preimage guard covering its complete read set.
	// Do not extend this to scans, multi-key reads or a missing preimage:
	// omitted keys need absence guards, and PutPresent is not an absence guard.
	if len(queries) != 1 || !preparedDirectFullRowGuard(targets) {
		return false
	}
	if prepared != nil && snapshot != nil && prepared.generation == snapshot.Generation() {
		return prepared.preparedDirectUpdateExactPK
	}
	if snapshot != nil && len(queries[0].SQL) <= maxCachedSQLBytes {
		if cached, _ := snapshot.cachedPreparedPlan(queries[0].SQL); cached != nil {
			return cached.preparedDirectUpdateExactPK
		}
		if compiled, err := snapshot.Prepare(context.Background(), queries[0].SQL); err == nil {
			return compiled.preparedDirectUpdateExactPK
		}
	}
	statement, err := sqlast.ParseStatement(queries[0].SQL)
	if err != nil {
		return false
	}
	return computePreparedDirectUpdateExactPK(snapshot, statement)
}

func preparedDirectFullRowGuard(targets []ReplicatedTransactionTarget) bool {
	if len(targets) != 1 || len(targets[0].Batches) != 1 || len(targets[0].Batches[0].Mutations) != 1 {
		return false
	}
	mutation := targets[0].Batches[0].Mutations[0]
	return mutation.Kind == replication.MutationPutDigestEqual && mutation.ExpectedValueLength != 0 &&
		mutation.ExpectedValueDigest != (replication.Digest{})
}

// ExecutePreparedDirect replays the durable recipe without replanning SQL or
// taking a new preimage. A competing write fails the replicated digest guard;
// an exact retry returns the target's retained terminal outcome.
func (executor *DurableSQLRequestExecutor) ExecutePreparedDirect(
	ctx context.Context,
	key requestledger.RequestKey,
	tenant []byte,
	queries []Query,
	plan *DurableSQLDirectPlan,
	priorUnknown bool,
) (DurableSQLRequestResult, error) {
	var snap *Snapshot
	if executor != nil && executor.planner != nil && executor.planner.catalog != nil {
		snap = executor.planner.catalog.Current()
	}
	if executor == nil || executor.data == nil || ctx == nil || plan == nil || plan.Key != key || !key.Valid() ||
		len(tenant) == 0 || requestledger.Digest(sha256.Sum256(tenant)) != key.TenantDigest || plan.CatalogGeneration == 0 ||
		plan.RequestDigest != replicatedSQLTransactionRequestDigest(queries) {
		return DurableSQLRequestResult{}, ErrDurableSQLRequest
	}
	singleTarget := [1]ReplicatedTransactionTarget{plan.Target}
	if !preparedDirectEligibleWithSnapshot(snap, queries, singleTarget[:]) {
		return DurableSQLRequestResult{}, ErrDurableSQLRequest
	}
	profile, err := executor.profile(queries)
	if err != nil {
		return DurableSQLRequestResult{}, err
	}
	if err = validateQueryBatchAdmission(queries, profile); err != nil {
		return DurableSQLRequestResult{}, err
	}
	opctx, cancel := tightenTimeout(ctx, profile.GlobalDeadline)
	defer cancel()
	ledgerKey, err := NewDurableRequestLedgerKey(key, plan.RequestDigest)
	if err != nil {
		return DurableSQLRequestResult{}, err
	}
	direct, err := executor.executeDirect(
		opctx, ledgerKey, tenant, plan.CatalogGeneration, plan.Target, priorUnknown,
	)
	if direct.Result != nil && !direct.duplicate && executor.planner != nil {
		lease := executor.planner.catalog.pinCurrent()
		// Attribute locality only while the prepared route belongs to this
		// catalog generation; a recovered old recipe must not skew a new map.
		if lease.generation == plan.CatalogGeneration {
			executor.observeMutationPressure(lease.snapshot, singleTarget[:])
		}
		lease.release()
	}
	if errors.Is(err, ErrReplicatedTransactionConflict) {
		err = durableSQLAbortedWithRefusal(direct.resultCode, direct.refusal, direct.hasRefusal)
	}
	if errors.Is(err, errReplicatedNotAdmitted) {
		err = errors.Join(ErrDurableSQLNotAdmitted, err)
	}
	var refusal *ReplicatedRefusalError
	if !errors.Is(err, raftservice.ErrOutcomeUnknown) && errors.As(err, &refusal) {
		switch refusal.Code {
		case shardservice.ReplicatedRefusalUnavailable, shardservice.ReplicatedRefusalStaleFence,
			shardservice.ReplicatedRefusalUnauthorized, shardservice.ReplicatedRefusalAdmissionBound,
			shardservice.ReplicatedRefusalProposalRefused,
			shardservice.ReplicatedRefusalMemoryPressure, shardservice.ReplicatedRefusalDiskPressure,
			shardservice.ReplicatedRefusalFrameBudget,
			shardservice.ReplicatedRefusalRowLocked, shardservice.ReplicatedRefusalDeadlock,
			shardservice.ReplicatedRefusalRouteGateDraining:
			// This invocation has a validated pre-admission refusal. An earlier
			// invocation of the same durable recipe may still be unresolved.
			err = errors.Join(ErrDurableSQLNotAdmitted, err)
		}
	}
	if errors.Is(err, ErrDurableSQLNotAdmitted) && executor.planner != nil &&
		!errors.Is(err, ErrReplicatedRouteGateDraining) &&
		(errors.Is(err, raftservice.ErrServingFence) || errors.Is(err, raftserve.ErrProposalRefused)) {
		// Only a certified catalog refresh can authorize a newly planned write.
		// This retained recipe remains unchanged, including on recovery after an
		// earlier invocation with an unknown outcome.
		if refreshErr := executor.planner.refreshAfterCatalogMiss(opctx, plan.CatalogGeneration); refreshErr != nil {
			err = errors.Join(err, refreshErr)
		}
	}
	if err == nil && direct.Result != nil {
		if len(direct.returnDocs) > 0 {
			if docs, ok := decodeReturnDocsInto(nil, direct.returnDocs); ok {
				direct.Result.ReturningDocs = docs
			} else {
				err = ErrReturnDocsUnavailable
			}
		} else if plan.Target.NeedsReturnDocs && direct.Result.RowsAffected > 0 {
			err = ErrReturnDocsUnavailable
		} else if len(plan.Target.ReturningDocs) > 0 {
			direct.Result.ReturningDocs = plan.Target.ReturningDocs
		}
	}
	return direct.DurableSQLRequestResult, err
}

// currentDirectRecoveryTarget resolves the retained logical shard in the
// latest published catalog and changes only its physical serving route. The
// mutation batches, scopes, identity, and request digest remain the original
// durable recipe. A failed refresh may still use the same currently published
// route; any mismatch in its immutable logical contract fails closed.
func (executor *DurableSQLRequestExecutor) currentDirectRecoveryTarget(
	ctx context.Context,
	staleGeneration uint64,
	target ReplicatedTransactionTarget,
) (uint64, ReplicatedTransactionTarget, error) {
	if executor == nil || executor.planner == nil || executor.planner.catalog == nil ||
		ctx == nil || staleGeneration == 0 {
		return 0, ReplicatedTransactionTarget{}, ErrDurableSQLRequest
	}
	lease := executor.planner.catalog.pinCurrent()
	if lease.snapshot == nil || lease.generation == 0 || lease.generation < staleGeneration {
		lease.release()
		return 0, ReplicatedTransactionTarget{}, ErrNoCatalog
	}
	resolve := func(snapshot *Snapshot) (ReplicatedRoute, bool) {
		replicas := make([]ReplicatedEndpoint, 0, ServingReplicaCount)
		route, ok := snapshot.ResolveReplicatedRoute(
			target.Route.Distribution, target.Route.Shard, replicas,
		)
		return route, ok
	}
	currentRoute, resolved := resolve(lease.snapshot)
	diagnoseDirectRecoveryRoute("pinned", staleGeneration, lease.generation, target.Route, currentRoute, resolved, nil)
	if !resolved {
		lease.release()
		return 0, ReplicatedTransactionTarget{}, ErrReplicatedRoute
	}
	// The global catalog generation can advance for an unrelated shard while
	// this retained recipe's own route remains stale. In that case refresh from
	// the generation actually pinned here, rather than treating the unrelated
	// publication as proof that this shard's route was refreshed.
	if lease.generation == staleGeneration || currentRoute.Command == target.Route.Command {
		refreshFloor := lease.generation
		lease.release()
		refreshErr := executor.planner.refreshAfterCatalogMiss(ctx, refreshFloor)
		if contextErr := context.Cause(ctx); contextErr != nil {
			return 0, ReplicatedTransactionTarget{}, errors.Join(refreshErr, contextErr)
		}
		lease = executor.planner.catalog.pinCurrent()
		if lease.snapshot == nil || lease.generation == 0 || lease.generation < refreshFloor {
			lease.release()
			return 0, ReplicatedTransactionTarget{}, errors.Join(refreshErr, ErrNoCatalog)
		}
		currentRoute, resolved = resolve(lease.snapshot)
		diagnoseDirectRecoveryRoute("refreshed", staleGeneration, lease.generation, target.Route, currentRoute, resolved, refreshErr)
		if !resolved {
			lease.release()
			return 0, ReplicatedTransactionTarget{}, errors.Join(ErrReplicatedRoute, refreshErr)
		}
	}
	defer lease.release()
	if !directMutationRouteAdvanceAllowed(target.Route, currentRoute) {
		diagnoseDirectRecoveryRoute("rejected", staleGeneration, lease.generation, target.Route, currentRoute, true, ErrReplicatedRoute)
		return 0, ReplicatedTransactionTarget{}, ErrReplicatedRoute
	}
	target.Route = currentRoute
	return lease.generation, target, nil
}

const directMutationOutcomeRecoveryWindow = 10 * time.Second
const directMutationOutcomeRecoveryAttempts = 64

func (executor *DurableSQLRequestExecutor) retryDirectOutcome(
	ctx context.Context,
	request ReplicatedDirectMutation,
	catalogGeneration uint64,
) (uint64, ReplicatedDirectMutation, ReplicatedDirectMutationResult, error) {
	recoveryCtx, cancel := context.WithTimeout(ctx, directMutationOutcomeRecoveryWindow)
	defer cancel()
	var direct ReplicatedDirectMutationResult
	var err error
	for attempt := 0; attempt < directMutationOutcomeRecoveryAttempts; attempt++ {
		var target ReplicatedTransactionTarget
		originalGeneration := catalogGeneration
		catalogGeneration, target, err = executor.currentDirectRecoveryTarget(
			recoveryCtx, catalogGeneration, request.Target,
		)
		if err != nil {
			// An archived success can settle a removed parent. Never
			// re-propose the parent's command on a successor.
			if errors.Is(err, ErrReplicatedRoute) && executor.localCommit != nil {
				// Inspect immutable metadata without holding up generation
				// drains during an archive read. Recheck before accepting it.
				catalog := executor.planner.catalog
				snap := catalog.Current()
				if snap != nil && snap.Generation() > originalGeneration && snap.certifiesDirectSplit(request.Target.Route) {
					receipt, ok := executor.directCommitReceipt(recoveryCtx, request, snap)
					if catalog.Current() != snap {
						// No command was proposed. Recheck the new catalog
						// against the original identity within the retry budget.
						if attempt+1 < directMutationOutcomeRecoveryAttempts && recoveryCtx.Err() == nil {
							catalogGeneration = originalGeneration
							continue
						}
					} else if ok {
						return snap.Generation(), request, receipt, nil
					}
				}
			}
			return catalogGeneration, request, direct, errors.Join(raftservice.ErrOutcomeUnknown, err)
		}
		var split *Snapshot
		if target.Route.Command.OwnershipEpoch > request.Target.Route.Command.OwnershipEpoch {
			current := executor.planner.catalog.Current()
			if current != nil && current.Generation() == catalogGeneration {
				split = current
			}
		}
		request.Target = target
		if receipt, ok := executor.directCommitReceipt(recoveryCtx, request, split); ok && (split == nil || executor.planner.catalog.Current() == split) {
			return catalogGeneration, request, receipt, nil
		}
		direct, err = executor.data.DirectMutateRecovering(recoveryCtx, request)
		if err == nil || !retryableDirectOutcomeRecovery(err) {
			return catalogGeneration, request, direct, err
		}
		if waitErr := waitReplicatedFailoverRetry(recoveryCtx, attempt); waitErr != nil {
			return catalogGeneration, request, direct, errors.Join(err, waitErr)
		}
	}
	return catalogGeneration, request, direct, err
}

// retryableDirectOutcomeRecovery reports whether another recovery attempt may
// settle an outcome that is still unknown. Every attempt re-drives the same
// request identity, and the target's transaction control applies it at most
// once, so any unknown outcome (a fence change — including a probe observing a
// newer CommandFence whose error joins ErrReplicatedRoute with ErrServingFence —
// a leader change, or an admitted proposal whose result was lost again) is
// retried within the recovery window. Cancellation ends recovery early, and so
// does a structural invalid route (ErrReplicatedRoute without ErrServingFence):
// the logical route changed group/allocation and recovery can never rebind it.
func retryableDirectOutcomeRecovery(err error) bool {
	return err != nil && errors.Is(err, raftservice.ErrOutcomeUnknown) &&
		(!errors.Is(err, ErrReplicatedRoute) || errors.Is(err, raftservice.ErrServingFence)) &&
		!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

func diagnoseDirectRecoveryRoute(
	stage string,
	planGeneration, catalogGeneration uint64,
	old, current ReplicatedRoute,
	resolved bool,
	err error,
) {
	if os.Getenv(durableSQLAbortDiagnosticEnvironment) != "1" {
		return
	}
	table := os.Getenv(durableSQLAbortDiagnosticTableEnvironment)
	if table == "" || !strings.Contains(string(old.Distribution), table) {
		return
	}
	valid := resolved && validReplicatedRoute(current)
	logical := valid && directMutationRouteIdentityMatches(old, current)
	monotone := valid && directMutationFenceAdvanceAllowed(old, current)
	advanced := valid && old.Command != current.Command
	fmt.Fprintf(os.Stderr,
		"VIBEDB_RF3_DIRECT_RECOVERY_ROUTE stage=%s distribution=%s shard=%s plan_generation=%d catalog_generation=%d resolved=%t valid=%t logical_contract=%t monotone_fence=%t target_fence_advanced=%t old_group=%x old_allocation=%d old_fence=%+v current_group=%x current_allocation=%d current_fence=%+v refresh_error=%q\n",
		stage, old.Distribution, old.Shard, planGeneration, catalogGeneration,
		resolved, valid, logical, monotone, advanced, old.Group, old.AllocationGeneration, old.Command,
		current.Group, current.AllocationGeneration, current.Command, err)
}

// DirectMutationRecoverableRoute reports whether a retained direct recipe
// planned against old may be re-driven under its original request identity
// on current: the same logical shard, group and allocation with a fence that
// only advanced. This is exactly the rebinding ExecutePreparedDirect performs
// when called with priorUnknown.
func DirectMutationRecoverableRoute(old, current ReplicatedRoute) bool {
	return directMutationRouteAdvanceAllowed(old, current)
}

func directMutationRouteAdvanceAllowed(old, current ReplicatedRoute) bool {
	return validReplicatedRoute(old) && validReplicatedRoute(current) &&
		directMutationRouteIdentityMatches(old, current) && directMutationFenceAdvanceAllowed(old, current)
}

func directMutationRouteIdentityMatches(old, current ReplicatedRoute) bool {
	return old.Distribution == current.Distribution && old.Shard == current.Shard &&
		old.Group == current.Group &&
		old.AllocationGeneration == current.AllocationGeneration &&
		old.RangeIdentity == current.RangeIdentity && old.LineageDigest == current.LineageDigest &&
		old.ForwardingRuleDigest == current.ForwardingRuleDigest &&
		old.LogicalSchemaDigest == current.LogicalSchemaDigest &&
		old.Command.ActivePolicyGeneration == current.Command.ActivePolicyGeneration &&
		old.Command.ProtectionEpoch == current.Command.ProtectionEpoch &&
		old.Command.SchemaGeneration == current.Command.SchemaGeneration &&
		old.Command.RelationManifestDigest == current.Command.RelationManifestDigest
}

func directMutationFenceAdvanceAllowed(old, current ReplicatedRoute) bool {
	return current.Command.ReplicaSetVersion >= old.Command.ReplicaSetVersion &&
		current.Command.OwnershipEpoch >= old.Command.OwnershipEpoch &&
		current.Command.RoutingVersion >= old.Command.RoutingVersion &&
		current.Command.RouteGeneration >= old.Command.RouteGeneration
}

// RetainsDirectPlan checks the original shard, not the current owner of the
// mutation key. A split can move the key but leave the original lane and its
// outcome on the retained voter group. Execution rechecks the route before
// proposing and never sends the old identity to the new child.
func (executor *DurableSQLRequestExecutor) RetainsDirectPlan(plan *DurableSQLDirectPlan) bool {
	if executor == nil || executor.planner == nil || executor.planner.catalog == nil || plan == nil {
		return false
	}
	lease := executor.planner.catalog.pinCurrent()
	defer lease.release()
	if lease.snapshot == nil || lease.generation <= plan.CatalogGeneration {
		return false
	}
	old := plan.Target.Route
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	current, ok := lease.snapshot.ResolveReplicatedRoute(old.Distribution, old.Shard, replicas[:0])
	if !ok || current.Group != old.Group {
		return executor.localCommit != nil && lease.snapshot.certifiesDirectSplit(old)
	}
	return current.Command.OwnershipEpoch > old.Command.OwnershipEpoch && directMutationRouteAdvanceAllowed(old, current)
}

// Only a certified descendant with the original logical and security fences
// authorizes a receipt lookup after the source has left the directory.
func (s *Snapshot) certifiesDirectSplit(old ReplicatedRoute) bool {
	if s == nil || !validReplicatedRoute(old) {
		return false
	}
	// A descendant may reuse the shard name. The original group identity
	// and a certified path still have to match before reading its receipt.
	if current, present := s.replicatedShardAt(old.Distribution, old.Shard); present && current.group == old.Group {
		return false
	}
	return s.visitDirectChildren(old, nil)
}

// Check each split certificate before trying a surviving receipt holder.
// Looking for a positive receipt never grants authority to apply a retry.
func (s *Snapshot) visitDirectChildren(old ReplicatedRoute, visit func(ReplicatedEndpoint) bool) bool {
	return s.visitReceiptDescendants(old, func(child *replicatedCatalogShard, hints []byte) bool {
		if child.logicalSchema != old.LogicalSchemaDigest || child.command.ActivePolicyGeneration != old.Command.ActivePolicyGeneration || child.command.ProtectionEpoch != old.Command.ProtectionEpoch {
			return false
		}
		return visit == nil || s.visitReceiptVoters(child, hints, visit)
	})
}
