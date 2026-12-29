package gatewayruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pkg/dbjob"
)

var gatewaySchemaDDLOperationDomain = []byte("vibedb/gateway/pgwire-schema-ddl-operation/2\x00")
var gatewaySchemaDDLReleasedPinsDomain = []byte("vibedb/gateway/pgwire-schema-ddl-released-pins/1\x00")
var gatewayTableDropOperationDomain = []byte("vibedb/gateway/pgwire-table-drop-operation/1\x00")

type gatewaySchemaDDLRuntime struct {
	authority *gateway.ReplicatedCatalogAuthority
	executor  *gateway.ReplicatedExecutor
	client    *schemainstall.Client
	builder   gatewaySchemaDDLBuilder
	resumer   gatewaySchemaDDLBuildResumer
	journal   string
	principal serviceauthz.Authority
	refresh   func(context.Context) error
	logf      func(string, ...any)
	jobs      schemaJobs
	// recovery finishes the changes that statements leave open. It is nil until
	// the node serves.
	recovery *schemaRecovery
}

type gatewaySchemaDDLBuilder interface {
	Build(context.Context, rafttransport.NodeID, schemainstall.BuildRequest, string) (
		clusterdriver.ReplicatedSchemaDDLTarget, error,
	)
}

type gatewaySchemaDDLBuildResumer interface {
	ResumeBuild(context.Context, rafttransport.NodeID, [32]byte, raftmember.GroupKey) (
		schemainstall.BuildRequest, string, clusterdriver.ReplicatedSchemaDDLTarget, bool, error,
	)
}

type gatewaySchemaDDLGate struct {
	route    gateway.ReplicatedRoute
	identity routegate.Identity
	binding  routegate.Binding
	epoch    uint64
	applied  uint64
}

// completeGatewayTableDropPostCommit owns the DropTable commit boundary. A
// durable retirement is irreversible even when publication or its response
// fails; only a precommit failure may release the old route gates. The
// committed bit is returned by retire so an outcome-unknown authority write
// can preserve the same fencing rule for the recovery/IF EXISTS retry.

func newGatewaySchemaDDLRuntime(authority *gateway.ReplicatedCatalogAuthority,
	executor *gateway.ReplicatedExecutor, opener *gatewayShardControlOpener,
	readDeadline, writeDeadline rafttransport.DeadlineFunc, journal string,
	principal serviceauthz.Authority, refresh func(context.Context) error,
) (*gatewaySchemaDDLRuntime, error) {
	if authority == nil || executor == nil || opener == nil || journal == "" || refresh == nil {
		return nil, gateway.ErrSchemaRollout
	}
	client, err := schemainstall.NewClient(schemainstall.ClientOptions{
		Opener: opener, ReadDeadline: readDeadline, WriteDeadline: writeDeadline,
	})
	if err != nil {
		return nil, err
	}
	return &gatewaySchemaDDLRuntime{authority: authority, executor: executor,
		client: client, builder: client, resumer: client, journal: journal, principal: principal,
		refresh: refresh}, nil
}

// refreshCommitted runs the directory refresh that follows a committed change.
func (r *gatewaySchemaDDLRuntime) refreshCommitted(ctx context.Context) {
	_ = committedRefresh(r.refresh, r.logf)(ctx)
}

// retryDirectoryAuthorization retries only a definite pre-admission refusal.
// A catalog advance reaches each physical node's service-directory observer
// independently; no proposal can have been admitted when authorization fails.
func (r *gatewaySchemaDDLRuntime) retryDirectoryAuthorization(
	ctx context.Context, attempt func() error,
) error {
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		err := attempt()
		if !errors.Is(err, gateway.ErrReplicatedUnauthorized) || r == nil || r.refresh == nil {
			return err
		}
		if refreshErr := r.refresh(ctx); refreshErr != nil {
			return errors.Join(err, refreshErr)
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, context.Cause(ctx))
		case <-ticker.C:
		}
	}
}

func (r *gatewaySchemaDDLRuntime) readRouteGate(
	ctx context.Context, route gateway.ReplicatedRoute, minApplied uint64,
) (gateway.ReplicatedRouteGateReadResult, error) {
	var observed gateway.ReplicatedRouteGateReadResult
	err := r.retryDirectoryAuthorization(ctx, func() error {
		var readErr error
		observed, readErr = r.executor.ReadRouteGate(ctx, route, minApplied)
		return readErr
	})
	return observed, err
}

// buildOrResume closes the stateless-coordinator cut between durable replica
// materialization and replicated catalog intent publication. A replacement
// gateway deterministically mints the same operation, but has no local journal
// proving that a shard already retained its build. Build is still the fast
// path. Only a conflict or uncertain response performs the read-only resume
// RPC, so successful DDL and every query retain their existing cost.
func (r *gatewaySchemaDDLRuntime) buildOrResume(ctx context.Context,
	node rafttransport.NodeID, request schemainstall.BuildRequest, sql string,
) (schemainstall.BuildRequest, clusterdriver.ReplicatedSchemaDDLTarget, error) {
	var target clusterdriver.ReplicatedSchemaDDLTarget
	if r == nil || r.builder == nil || r.resumer == nil {
		return schemainstall.BuildRequest{}, target, gateway.ErrSchemaRollout
	}
	target, err := r.builder.Build(ctx, node, request, sql)
	if err == nil {
		return request, target, nil
	}
	if !errors.Is(err, schemainstall.ErrOutcomeUnknown) && !errors.Is(err, schemainstall.ErrConflict) {
		return schemainstall.BuildRequest{}, target, err
	}
	retained, retainedSQL, retainedTarget, _, resumeErr :=
		r.resumer.ResumeBuild(ctx, node, request.Operation, request.Group)
	if resumeErr != nil {
		return schemainstall.BuildRequest{}, target, errors.Join(err, resumeErr)
	}
	if retained.Operation != request.Operation || retained.Group != request.Group ||
		retained.AllocationGeneration != request.AllocationGeneration ||
		retained.FromSchemaGeneration != request.FromSchemaGeneration ||
		retained.FromRelationManifestDigest != request.FromRelationManifestDigest ||
		retained.SourceApplied == 0 || retained.SourceApplied > request.SourceApplied ||
		retained.SQLBytes != uint64(len(sql)) || retained.SQLDigest != sha256.Sum256([]byte(sql)) ||
		retainedSQL != sql {
		return schemainstall.BuildRequest{}, target, errors.Join(err, gateway.ErrSchemaRolloutConflict)
	}
	return retained, retainedTarget, nil
}

func (r *gatewaySchemaDDLRuntime) resumeBuild(ctx context.Context, node rafttransport.NodeID,
	operation [32]byte, group raftmember.GroupKey,
) (schemainstall.BuildRequest, string, clusterdriver.ReplicatedSchemaDDLTarget, bool, error) {
	if r == nil {
		return schemainstall.BuildRequest{}, "", clusterdriver.ReplicatedSchemaDDLTarget{}, false, gateway.ErrSchemaRollout
	}
	if r.resumer != nil {
		return r.resumer.ResumeBuild(ctx, node, operation, group)
	}
	if r.client != nil {
		return r.client.ResumeBuild(ctx, node, operation, group)
	}
	return schemainstall.BuildRequest{}, "", clusterdriver.ReplicatedSchemaDDLTarget{}, false, gateway.ErrSchemaRollout
}

func (r *gatewaySchemaDDLRuntime) buildShadow(ctx context.Context, node rafttransport.NodeID,
	request schemainstall.BuildRequest, sql string,
) (bool, error) {
	if r == nil || r.client == nil || !request.Shadow {
		return false, gateway.ErrSchemaRollout
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		noOp, err := r.client.BuildShadow(ctx, node, request, sql)
		// A stopped fused node stalls its TLS handshake as well as storage.
		// Retry only transport timeouts, never certificate or policy failures.
		var transport net.Error
		timedOut := errors.As(err, &transport) && transport.Timeout()
		if !timedOut && !errors.Is(err, schemainstall.ErrOutcomeUnknown) &&
			!errors.Is(err, schemainstall.ErrTransientControlOpen) {
			return noOp, err
		}
		if dbjob.Tracking(ctx) {
			if checkErr := dbjob.Report(ctx, 0); checkErr != nil {
				return false, checkErr
			}
		}
		select {
		case <-ctx.Done():
			return false, errors.Join(err, context.Cause(ctx))
		case <-ticker.C:
		}
	}
}

func (r *gatewaySchemaDDLRuntime) Execute(ctx context.Context, sql string) (resultErr error) {
	if r == nil || ctx == nil {
		return gateway.ErrSchemaRollout
	}
	ctx, err := serviceauthz.WithAuthority(ctx, r.principal)
	if err != nil {
		return err
	}
	current, err := r.authority.Read(ctx)
	if err != nil {
		return fmt.Errorf("read schema catalog head: %w", err)
	}
	admitted, err := gateway.ResolveReplicatedSchemaDDLTable(current, sql)
	if err != nil {
		return err
	}
	if admitted == "" {
		return nil
	}
	source, ok := current.Placement(admitted)
	if !ok {
		return gateway.ErrSchemaRollout
	}
	job, err := r.jobs.enter(ctx, source.Distribution)
	if err != nil {
		return err
	}
	defer job.leave()
	current, err = r.authority.Read(ctx)
	if err != nil {
		return err
	}
	var skipOperation [32]byte
	if probeTable, resolveErr := gateway.ResolveReplicatedSchemaDDLTable(current, sql); resolveErr == nil && probeTable != "" {
		if probeFormatted, _, formatErr := gateway.FormatReplicatedSchemaDDLSQL(current, probeTable, sql); formatErr == nil {
			if derived, opErr := gatewaySchemaDDLOperation(current, probeTable, probeFormatted); opErr == nil {
				skipOperation = derived
				if retained, retErr := r.retainedOperation(ctx, current.ReplicatedShardDescriptors(), probeFormatted, derived); retErr == nil {
					skipOperation = retained
				}
			}
		}
	}
	// Settle any prior nonterminal (Planned/Running) schema rollout owned by a
	// different operation before launching a new one. Without this barrier, a
	// previous rollout that timed out after partial replica activation leaves
	// members ahead of the catalog head and wedges subsequent DDL with 40001.
	if settled, recoverErr := r.settleOpenSchemaChanges(ctx, skipOperation, false); recoverErr != nil {
		return recoverErr
	} else if settled {
		current, err = r.authority.Read(ctx)
		if err != nil {
			return fmt.Errorf("read schema catalog head after recovery: %w", err)
		}
	}
	table, err := gateway.ResolveReplicatedSchemaDDLTable(current, sql)
	if err != nil {
		return fmt.Errorf("resolve distributed schema DDL: %w", err)
	}
	if table == "" {
		return nil
	}
	if placement, ok := current.Placement(table); !ok || table != admitted || placement.Distribution != source.Distribution {
		return gateway.ErrSchemaRolloutConflict
	}
	formattedSQL, uniqueIndexName, err := gateway.FormatReplicatedSchemaDDLSQL(current, table, sql)
	if err != nil {
		return err
	}
	noOp, err := r.executeSchemaRolloutLocked(ctx, formattedSQL, false)
	if err != nil {
		return err
	}
	if noOp || uniqueIndexName == "" {
		return nil
	}
	return r.completeOnlineUniqueIndexLocked(ctx, table, uniqueIndexName, false)
}

func (r *gatewaySchemaDDLRuntime) completeOnlineUniqueIndexLocked(
	ctx context.Context,
	table, indexName string, exclusive bool,
) error {
	// Stage 2: Distributed backfill with uniqueness enforcement over all base
	// shards while concurrent foreground writes maintain the IndexBuilding index.
	latest, err := r.authority.Read(ctx)
	if err != nil {
		return fmt.Errorf("read catalog before unique index backfill: %w", err)
	}
	backfillErr := gateway.ExecuteReplicatedGlobalIndexBackfill(
		ctx, latest, r.executor, table, indexName, gateway.Profile{},
	)
	if backfillErr != nil {
		// Stage 3a: Cleanly abort/drop the incomplete IndexBuilding unique
		// index relation and catalog descriptor so no dangling index remains.
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
		abortSnap, readErr := r.authority.Read(abortCtx)
		if readErr != nil {
			return errors.Join(backfillErr, fmt.Errorf("read catalog to abort unique index %q: %w", indexName, readErr))
		}
		dropSQL := "DROP INDEX " + quoteGatewayDDLIdent(indexName) + " ON " + quoteGatewayDDLIdent(table)
		formattedDrop, _, formatErr := gateway.FormatReplicatedSchemaDDLSQL(abortSnap, table, dropSQL)
		if formatErr != nil {
			return errors.Join(backfillErr, fmt.Errorf("format abort drop for unique index %q: %w", indexName, formatErr))
		}
		if _, abortErr := r.executeSchemaRolloutLocked(abortCtx, formattedDrop, exclusive); abortErr != nil {
			return errors.Join(backfillErr, fmt.Errorf("abort unique index %q after backfill failure: %w", indexName, abortErr))
		}
		return backfillErr
	}
	if !exclusive {
		lane, err := r.jobs.enter(ctx, "")
		if err != nil {
			return err
		}
		defer lane.leave()
	}
	// Stage 3b: Promote the backfilled unique global index from IndexBuilding
	// to IndexReady via pure catalog CAS, then refresh the live control view.
	for {
		latest, err := r.authority.Read(ctx)
		if err != nil {
			return fmt.Errorf("read catalog to promote unique index %q: %w", indexName, err)
		}
		ready, err := gateway.BuildGlobalIndexLifecycleTransition(latest, table, indexName, gateway.IndexReady)
		if err != nil {
			return fmt.Errorf("plan unique index %q promotion to ready: %w", indexName, err)
		}
		if ready == latest {
			break
		}
		publishErr := r.authority.Publish(ctx, latest.Generation(), ready)
		if publishErr == nil {
			break
		}
		if errors.Is(publishErr, gateway.ErrReplicatedCatalogPending) {
			if retryErr := r.authority.RetryPending(ctx); retryErr != nil &&
				!errors.Is(retryErr, gateway.ErrReplicatedCatalogPending) {
				return errors.Join(publishErr, retryErr)
			}
			if ctx.Err() != nil {
				return errors.Join(publishErr, context.Cause(ctx))
			}
			continue
		}
		if errors.Is(publishErr, gateway.ErrStaleGeneration) {
			if ctx.Err() != nil {
				return errors.Join(publishErr, context.Cause(ctx))
			}
			continue
		}
		return fmt.Errorf("publish unique index %q ready transition: %w", indexName, publishErr)
	}
	r.refreshCommitted(ctx)
	return nil
}

func quoteGatewayDDLIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

func (r *gatewaySchemaDDLRuntime) executeSchemaRolloutLocked(ctx context.Context, sql string, exclusive bool) (noOp bool, resultErr error) {
	current, err := r.authority.Read(ctx)
	if err != nil {
		return false, fmt.Errorf("read schema catalog head: %w", err)
	}
	table, err := gateway.ResolveReplicatedSchemaDDLTable(current, sql)
	if err != nil {
		return false, fmt.Errorf("resolve distributed schema DDL: %w", err)
	}
	if table == "" {
		return true, nil
	}
	placement, found := current.Placement(table)
	if !found {
		return false, fmt.Errorf("%w: %s", gateway.ErrSchemaRollout, table)
	}
	descriptors := current.ReplicatedShardDescriptors()
	operation, err := gatewaySchemaDDLOperation(current, table, sql)
	if err != nil {
		return false, fmt.Errorf("derive schema operation: %w", err)
	}
	derived := operation
	operation, err = r.retainedOperation(ctx, descriptors, sql, operation)
	if err != nil {
		return false, fmt.Errorf("resolve retained schema operation: %w", err)
	}
	var lane *schemaJob
	defer func() {
		if lane != nil {
			lane.leave()
		}
	}()
	// token names this rollout's shadows in its job; empty when it builds none.
	var token string
	var gates []gatewaySchemaDDLGate
	defer func() {
		record, operationErr := r.authority.ReadOperation(context.WithoutCancel(ctx), operation)
		if operationErr == nil && record.Kind == gateway.ReplicatedOperationSchema &&
			record.State == gateway.ReplicatedOperationRunning {
			// Running is the no-return boundary: the prepared source cut must
			// remain fenced until exact activation and catalog publication finish.
			// Releasing here would admit a suffix the immutable target did not
			// certify and make crash recovery impossible without weakening proof.
			r.recovery.request()
			return
		}
		if operationErr != nil && !errors.Is(operationErr, gateway.ErrReplicatedOperationMissing) {
			resultErr = errors.Join(resultErr, fmt.Errorf("read schema operation for gate release: %w", operationErr))
			return
		}
		latest, readErr := r.authority.Read(context.WithoutCancel(ctx))
		if readErr != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("read schema catalog for gate release: %w", readErr))
			return
		}
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		for i := len(gates) - 1; i >= 0; i-- {
			if releaseErr := r.releaseGate(releaseCtx, operation, gates[i], latest); releaseErr != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("release schema route gate: %w", releaseErr))
			}
		}
	}()
	existing, operationErr := r.authority.ReadOperation(ctx, operation)
	terminal := operationErr == nil && existing.Kind == gateway.ReplicatedOperationSchema &&
		(existing.State == gateway.ReplicatedOperationComplete ||
			existing.State == gateway.ReplicatedOperationCancelled)
	recovering := operationErr == nil && existing.Kind == gateway.ReplicatedOperationSchema &&
		(existing.State == gateway.ReplicatedOperationRunning ||
			existing.State == gateway.ReplicatedOperationPlanned)
	if operationErr != nil && !errors.Is(operationErr, gateway.ErrReplicatedOperationMissing) {
		return false, fmt.Errorf("read durable schema operation: %w", operationErr)
	}
	if !recovering && !terminal {
		_, statErr := os.Stat(filepath.Join(r.journal, hex.EncodeToString(operation[:])))
		recovering = statErr == nil
		if statErr != nil && !os.IsNotExist(statErr) {
			return false, fmt.Errorf("inspect local schema operation journal: %w", statErr)
		}
	}
	if recovering && !exclusive {
		lane, err = r.jobs.enter(ctx, "")
		if err != nil {
			return false, err
		}
		if err = gateway.SealSchemaJob(ctx); err != nil {
			return false, err
		}
		return r.executeSchemaRolloutLocked(ctx, sql, true)
	}
	// A crash or timeout after Running may leave all or some replicas committed/
	// fenced or already on the authenticated target while the gateway catalog
	// still names the source generation. Reading that stale/fenced data route
	// cannot work—and must not be used as evidence. First obtain read-only
	// resume receipts from every control endpoint. When all RF3 replicas prove
	// this exact operation locally active, OR when the replicated operation is
	// already Running (past the no-return boundary with its source gate fenced)
	// and every RF3 replica proves its retained build receipt, replay the
	// idempotent controller directly without touching the fenced source route.
	if recovering {
		allActive := true
		allResumed := true
		matched := 0
		resumed := make([]gateway.SchemaDDLReplicaBuild, 0, gateway.ServingReplicaCount)
		for _, descriptor := range descriptors {
			if descriptor.Distribution != placement.Distribution {
				continue
			}
			matched++
			for _, replica := range descriptor.Replicas {
				request, retainedSQL, replicaTarget, active, resumeErr :=
					r.resumeBuild(ctx, replica.Node, operation, descriptor.Group)
				if errors.Is(resumeErr, schemainstall.ErrMissing) {
					allActive = false
					allResumed = false
					break
				}
				if resumeErr != nil {
					return false, fmt.Errorf("inspect resumed schema build member %d: %w", replica.Member, resumeErr)
				}
				sourceMatch := request.FromSchemaGeneration == descriptor.Command.SchemaGeneration &&
					request.FromRelationManifestDigest == descriptor.Command.RelationManifestDigest
				targetMatch := !replicaTarget.NoOp && request.FromSchemaGeneration+1 == descriptor.Command.SchemaGeneration &&
					replicaTarget.Proof.Catalog.SchemaGeneration == descriptor.Command.SchemaGeneration &&
					replicaTarget.Proof.Catalog.RelationManifestDigest == descriptor.Command.RelationManifestDigest
				if retainedSQL != sql || request.AllocationGeneration != descriptor.AllocationGeneration ||
					!sourceMatch && !targetMatch {
					return false, fmt.Errorf("%w: resumed schema build member %d differs", gateway.ErrSchemaRolloutConflict, replica.Member)
				}
				allActive = allActive && active
				resumed = append(resumed, gateway.SchemaDDLReplicaBuild{Node: replica.Node,
					Member: replica.Member, Request: request, Target: replicaTarget})
			}
			if !allResumed {
				break
			}
		}
		runningCompleteSet := operationErr == nil && existing.Kind == gateway.ReplicatedOperationSchema &&
			existing.State == gateway.ReplicatedOperationRunning && allResumed
		if (allActive || runningCompleteSet) && matched != 0 {
			if allActive {
				reconciled, applied, reconcileErr := gateway.ReconcileAppliedReplicatedSchemaDDLCatalog(
					current, operation, table, sql, resumed,
				)
				if reconcileErr != nil {
					return false, fmt.Errorf("reconcile applied schema catalog: %w", reconcileErr)
				}
				if applied {
					for reconciled != current {
						publishErr := r.authority.Publish(ctx, current.Generation(), reconciled)
						if !errors.Is(publishErr, gateway.ErrReplicatedCatalogPending) {
							if publishErr != nil {
								return false, fmt.Errorf("publish reconciled schema catalog: %w", publishErr)
							}
							break
						}
						if retryErr := r.authority.RetryPending(ctx); retryErr != nil &&
							!errors.Is(retryErr, gateway.ErrReplicatedCatalogPending) {
							return false, errors.Join(publishErr, retryErr)
						}
						if ctx.Err() != nil {
							return false, errors.Join(publishErr, context.Cause(ctx))
						}
					}
					latest, readErr := r.authority.Read(ctx)
					if readErr != nil {
						return false, readErr
					}
					for _, descriptor := range descriptors {
						if descriptor.Distribution != placement.Distribution {
							continue
						}
						identity, binding := gatewaySchemaDDLGateIdentity(operation, descriptor.Group)
						gate := gatewaySchemaDDLGate{route: gateway.ReplicatedRoute{
							Distribution: descriptor.Distribution, Shard: descriptor.Shard, Group: descriptor.Group,
						}, identity: identity, binding: binding}
						if releaseErr := r.releaseGate(ctx, operation, gate, latest); releaseErr != nil {
							return false, releaseErr
						}
					}
					r.refreshCommitted(ctx)
					return false, nil
				}
			}
			target, plans, planErr := gateway.BuildReplicatedSchemaDDLPlan(current, operation, table, sql, resumed)
			if planErr != nil {
				return false, fmt.Errorf("reconstruct completed schema plan: %w", planErr)
			}
			controller, controllerErr := gateway.NewSchemaRolloutController(gateway.SchemaRolloutControllerOptions{
				Authority: r.authority, Client: r.client, MaxConcurrent: 16,
			})
			if controllerErr != nil {
				return false, controllerErr
			}
			result, controllerErr := controller.Execute(ctx, operation, target, plans)
			if controllerErr != nil {
				return false, fmt.Errorf("publish completed schema plan: %w", controllerErr)
			}
			latest, readErr := r.authority.Read(ctx)
			if readErr != nil {
				return false, readErr
			}
			recoveredGates := make([]gatewaySchemaDDLGate, 0, matched)
			for _, descriptor := range descriptors {
				if descriptor.Distribution != placement.Distribution {
					continue
				}
				var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
				latestRoute, ok := latest.ResolveReplicatedRoute(descriptor.Distribution, descriptor.Shard, replicas[:0])
				if !ok {
					return false, gateway.ErrReplicatedRoute
				}
				identity, binding := gatewaySchemaDDLGateIdentity(operation, descriptor.Group)
				observed, observeErr := r.readRouteGate(ctx, latestRoute, 1)
				if observeErr != nil {
					return false, observeErr
				}
				drain := observed.Status.Drain
				if drain.State == routegate.DrainActive &&
					drain.Identity == identity && drain.Binding == binding &&
					observed.Status.ActivePins == 0 {
					recoveredGates = append(recoveredGates, gatewaySchemaDDLGate{
						route: latestRoute, identity: identity, binding: binding,
						epoch: drain.Epoch, applied: observed.Applied,
					})
				}
			}
			if len(recoveredGates) == matched {
				proof, proofErr := r.drainProof(ctx, result, recoveredGates, plans)
				if proofErr != nil {
					return false, fmt.Errorf("certify recovered distributed schema drain: %w", proofErr)
				}
				if drainErr := r.drainPredecessors(ctx, controller, plans, result.Authorization, proof); drainErr != nil {
					return false, fmt.Errorf("drain recovered distributed schema predecessors: %w", drainErr)
				}
			}
			for _, descriptor := range descriptors {
				if descriptor.Distribution != placement.Distribution {
					continue
				}
				identity, binding := gatewaySchemaDDLGateIdentity(operation, descriptor.Group)
				gate := gatewaySchemaDDLGate{route: gateway.ReplicatedRoute{
					Distribution: descriptor.Distribution, Shard: descriptor.Shard, Group: descriptor.Group,
				}, identity: identity, binding: binding}
				if releaseErr := r.releaseGate(ctx, operation, gate, latest); releaseErr != nil {
					return false, releaseErr
				}
			}
			r.refreshCommitted(ctx)
			return false, nil
		}
	}
	if !recovering {
		if preNoOp, preErr := gateway.ValidateReplicatedSchemaDDL(current, table, sql); preErr != nil {
			return false, preErr
		} else if preNoOp {
			r.refreshCommitted(ctx)
			return true, nil
		}
		if dataErr := gateway.ValidateReplicatedSchemaDDLData(ctx, current, r.executor, table, sql); dataErr != nil {
			return false, dataErr
		}
		// Persist the cleanup identity before contacting the first replica.
		// While the catalog is unchanged any shadow can be discarded. A racing
		// cancellation and the transition to commit compete on the same CAS.
		tracked := !exclusive && dbjob.Tracking(ctx)
		token = hex.EncodeToString(operation[:]) + table
		if !tracked && !exclusive {
			if err := gateway.SealSchemaJob(ctx); err != nil {
				return false, err
			}
		}
		// Every build that can retain a shadow records its token, sealed or
		// not, before the first replica is contacted. The job then holds its
		// table's queue position until the shadow is activated (Consumed) or
		// settled by a monitor (dbjob.RecoverOne), so a later DDL on the table
		// never meets this one's retained shadow.
		if err := dbjob.TrackBuild(ctx, token, sql); err != nil {
			return false, err
		}
		if tracked {
			defer func() {
				if !dbjob.Tracking(ctx) {
					return
				}
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
				defer cancel()
				if err := dbjob.BeforeDiscard(cleanup); err != nil {
					resultErr = errors.Join(resultErr, err)
					return
				}
				if discardErr := r.discardShadows(cleanup, token); discardErr != nil {
					resultErr = errors.Join(resultErr, fmt.Errorf("discard unpublished shadows: %w", discardErr))
					return
				}
				resultErr = errors.Join(resultErr, dbjob.Cleared(cleanup))
			}()
		}
		shadowCount, noOpCount := 0, 0
		for _, descriptor := range descriptors {
			if descriptor.Distribution != placement.Distribution {
				continue
			}
			for _, replica := range descriptor.Replicas {
				request := schemainstall.BuildRequest{Shadow: true, Operation: operation, Group: descriptor.Group,
					AllocationGeneration:       descriptor.AllocationGeneration,
					FromSchemaGeneration:       descriptor.Command.SchemaGeneration,
					FromRelationManifestDigest: descriptor.Command.RelationManifestDigest,
					SQLBytes:                   uint64(len(sql)), SQLDigest: sha256.Sum256([]byte(sql))}
				noOp, shadowErr := r.buildShadow(ctx, replica.Node, request, sql)
				if shadowErr != nil {
					return false, fmt.Errorf("build online schema shadow member %d: %w", replica.Member, shadowErr)
				}
				if tracked {
					if err := dbjob.TrackCheckpoint(ctx, token); err != nil {
						return false, err
					}
				}
				shadowCount++
				if noOp {
					noOpCount++
				}
			}
		}
		if shadowCount == 0 || noOpCount != 0 && noOpCount != shadowCount {
			return false, fmt.Errorf("online schema shadows disagree no-op=%d replicas=%d: %w",
				noOpCount, shadowCount, gateway.ErrSchemaRolloutConflict)
		}
		if noOpCount == shadowCount {
			// A no-op shadow retains nothing on any replica.
			if err := dbjob.Consumed(ctx, token); err != nil {
				return false, err
			}
			r.refreshCommitted(ctx)
			return true, nil
		}
	}
	// Shadows are independent. Rebase the certified plan on the latest
	// catalog head only if the physical source still has the same identity.
	if !exclusive {
		lane, err = r.jobs.enter(ctx, "")
		if err != nil {
			return false, err
		}
		current, err = r.authority.Read(ctx)
		if err != nil {
			return false, err
		}
		if now, e := gatewaySchemaDDLOperation(current, table, sql); e != nil || now != derived {
			return false, gateway.ErrSchemaRolloutConflict
		}
		if _, err = gateway.ValidateReplicatedSchemaDDL(current, table, sql); err != nil {
			return false, err
		}
		descriptors = current.ReplicatedShardDescriptors()
		if err = gateway.SealSchemaJob(ctx); err != nil {
			return false, err
		}
	}
	for _, descriptor := range descriptors {
		if descriptor.Distribution != placement.Distribution {
			continue
		}
		var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
		route, ok := current.ResolveReplicatedRoute(descriptor.Distribution, descriptor.Shard, replicas[:0])
		if !ok {
			return false, fmt.Errorf("resolve schema route for %s/%s: %w", descriptor.Distribution, descriptor.Shard, gateway.ErrReplicatedRoute)
		}
		if recovering {
			identity, binding := gatewaySchemaDDLGateIdentity(operation, route.Group)
			observed, observeErr := r.readRouteGate(ctx, route, 1)
			if observeErr != nil {
				return false, fmt.Errorf("observe recovering schema route gate: %w", observeErr)
			}
			drain := observed.Status.Drain
			if drain.State == routegate.DrainActive && (drain.Identity != identity || drain.Binding != binding) {
				released, releaseErr := r.releaseCompletedSchemaGate(ctx, route, observed)
				if releaseErr != nil || !released {
					return false, fmt.Errorf("recovering schema route gate is owned by another operation: %w",
						errors.Join(releaseErr, gateway.ErrSchemaRolloutConflict))
				}
				observed, observeErr = r.readRouteGate(ctx, route, observed.Applied)
				if observeErr != nil {
					return false, fmt.Errorf("observe released predecessor schema gate: %w", observeErr)
				}
				drain = observed.Status.Drain
			}
			if drain.State == routegate.DrainActive {
				gates = append(gates, gatewaySchemaDDLGate{route: route, identity: identity,
					binding: binding, epoch: drain.Epoch, applied: observed.Applied})
				continue
			}
			if drain.State != routegate.DrainReleased && drain.State != routegate.DrainNone {
				return false, fmt.Errorf("recovering schema route gate state=%d: %w", drain.State, gateway.ErrSchemaRolloutConflict)
			}
			gate, err := r.acquireGate(ctx, operation, route)
			if err != nil {
				return false, fmt.Errorf("recover schema route gate for %s/%s: %w", descriptor.Distribution, descriptor.Shard, err)
			}
			gates = append(gates, gate)
		} else {
			gate, err := r.acquireGate(ctx, operation, route)
			if err != nil {
				return false, fmt.Errorf("acquire schema route gate for %s/%s: %w", descriptor.Distribution, descriptor.Shard, err)
			}
			gates = append(gates, gate)
		}
	}
	if len(gates) == 0 {
		return false, fmt.Errorf("schema DDL matched no replicated route: %w", gateway.ErrSchemaRollout)
	}
	// Re-validate data-dependent constraints under the active exclusive write
	// drain so concurrent writes committed during shadow build cannot violate
	// SET NOT NULL, ADD CHECK, or ALTER COLUMN TYPE.
	if !recovering {
		if dataErr := gateway.ValidateReplicatedSchemaDDLData(ctx, current, r.executor, table, sql); dataErr != nil {
			return false, dataErr
		}
	}
	byGroup := newGroupKeyTable[gatewaySchemaDDLGate](len(gates))
	for _, gate := range gates {
		byGroup.put(gate.route.Group, gate)
	}
	builds := make([]gateway.SchemaDDLReplicaBuild, 0, len(gates)*gateway.ServingReplicaCount)
	for _, descriptor := range descriptors {
		gate, changed := byGroup.get(descriptor.Group)
		if !changed {
			continue
		}
		for _, replica := range descriptor.Replicas {
			if recovering {
				request, retainedSQL, target, _, err := r.resumeBuild(ctx, replica.Node, operation, descriptor.Group)
				if errors.Is(err, schemainstall.ErrMissing) {
					request = schemainstall.BuildRequest{Operation: operation, Group: descriptor.Group,
						AllocationGeneration:       descriptor.AllocationGeneration,
						FromSchemaGeneration:       descriptor.Command.SchemaGeneration,
						FromRelationManifestDigest: descriptor.Command.RelationManifestDigest,
						SourceApplied:              gate.applied, SQLBytes: uint64(len(sql)), SQLDigest: sha256.Sum256([]byte(sql))}
					request, target, err = r.buildOrResume(ctx, replica.Node, request, sql)
					retainedSQL = sql
				}
				if err != nil {
					return false, errors.Join(fmt.Errorf("resume schema build member %d: %w", replica.Member, err), gateway.ErrSchemaRolloutConflict)
				}
				if retainedSQL != sql || request.AllocationGeneration != descriptor.AllocationGeneration ||
					request.FromSchemaGeneration != descriptor.Command.SchemaGeneration ||
					request.FromRelationManifestDigest != descriptor.Command.RelationManifestDigest {
					return false, fmt.Errorf("%w: resumed schema build member %d differs: sql=%t allocation=%t generation=%t manifest=%t",
						gateway.ErrSchemaRolloutConflict, replica.Member, retainedSQL == sql,
						request.AllocationGeneration == descriptor.AllocationGeneration,
						request.FromSchemaGeneration == descriptor.Command.SchemaGeneration,
						request.FromRelationManifestDigest == descriptor.Command.RelationManifestDigest)
				}
				builds = append(builds, gateway.SchemaDDLReplicaBuild{Node: replica.Node,
					Member: replica.Member, Request: request, Target: target})
				continue
			}
			request := schemainstall.BuildRequest{Operation: operation, Group: descriptor.Group,
				AllocationGeneration:       descriptor.AllocationGeneration,
				FromSchemaGeneration:       descriptor.Command.SchemaGeneration,
				FromRelationManifestDigest: descriptor.Command.RelationManifestDigest,
				SourceApplied:              gate.applied, SQLBytes: uint64(len(sql)), SQLDigest: sha256.Sum256([]byte(sql))}
			request, target, err := r.buildOrResume(ctx, replica.Node, request, sql)
			if err != nil {
				return false, fmt.Errorf("build schema target member %d: %w", replica.Member, err)
			}
			builds = append(builds, gateway.SchemaDDLReplicaBuild{Node: replica.Node,
				Member: replica.Member, Request: request, Target: target})
		}
	}
	target, plans, err := gateway.BuildReplicatedSchemaDDLPlan(current, operation, table, sql, builds)
	if err != nil {
		return false, fmt.Errorf("construct distributed schema plan: %w", err)
	}
	if len(plans) == 0 {
		r.refreshCommitted(ctx)
		return true, nil
	}
	controller, err := gateway.NewSchemaRolloutController(gateway.SchemaRolloutControllerOptions{
		Authority: r.authority, Client: r.client, MaxConcurrent: 16,
	})
	if err != nil {
		return false, fmt.Errorf("create schema rollout controller: %w", err)
	}
	result, err := controller.Execute(ctx, operation, target, plans)
	if err != nil {
		return false, fmt.Errorf("execute distributed schema plan: %w", err)
	}
	proof, err := r.drainProof(ctx, result, gates, plans)
	if err != nil {
		return false, fmt.Errorf("certify distributed schema drain: %w", err)
	}
	if err = r.drainPredecessors(ctx, controller, plans, result.Authorization, proof); err != nil {
		return false, fmt.Errorf("drain distributed schema predecessors: %w", err)
	}
	// Activation consumed the shadow: nothing is left for the token to settle.
	if token != "" {
		if err = dbjob.Consumed(ctx, token); err != nil {
			return false, err
		}
	}
	r.refreshCommitted(ctx)
	return false, nil
}

// DropTable cuts one independently provisioned table out of the replicated
// namespace. It reuses the schema traffic gate, but unlike ALTER/TRUNCATE it
// has no target data image: the certified catalog removal is the commit point.
