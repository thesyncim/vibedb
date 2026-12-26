package gatewayruntime

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func (r *gatewaySchemaDDLRuntime) drainProof(ctx context.Context, result gateway.SchemaRolloutResult,
	gates []gatewaySchemaDDLGate, plans []gateway.SchemaRolloutReplicaPlan,
) (schemainstall.DrainProof, error) {
	completed := gateway.ReplicatedOperationDigest(result.Record)
	authorizationDigest := schemainstall.AuthorizationDigest(result.Authorization)
	if result.Record.Kind != gateway.ReplicatedOperationSchema ||
		result.Record.State != gateway.ReplicatedOperationComplete ||
		result.Record.ID != result.Authorization.Operation || completed == ([32]byte{}) ||
		authorizationDigest == ([32]byte{}) || len(gates) == 0 || len(plans) == 0 {
		return schemainstall.DrainProof{}, gateway.ErrSchemaRollout
	}
	targets := make(map[raftmember.GroupKey]schemainstall.Request, len(gates))
	for _, plan := range plans {
		request := plan.Request
		if request.Operation != result.Authorization.Operation {
			return schemainstall.DrainProof{}, gateway.ErrSchemaRolloutConflict
		}
		if prior, found := targets[request.Group]; found &&
			(prior.AllocationGeneration != request.AllocationGeneration ||
				prior.ToSchemaGeneration != request.ToSchemaGeneration ||
				prior.ToRelationManifestDigest != request.ToRelationManifestDigest) {
			return schemainstall.DrainProof{}, gateway.ErrSchemaRolloutConflict
		}
		targets[request.Group] = request
	}
	ordered := slices.Clone(gates)
	latest, err := r.authority.Read(ctx)
	if err != nil || latest.Generation() < result.Authorization.TargetCatalogGeneration {
		return schemainstall.DrainProof{}, errors.Join(err, gateway.ErrSchemaRolloutConflict)
	}
	for index := range ordered {
		var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
		route, found := latest.ResolveReplicatedRoute(
			ordered[index].route.Distribution, ordered[index].route.Shard, replicas[:0],
		)
		target, expected := targets[route.Group]
		if !found || !expected || route.Group != ordered[index].route.Group ||
			route.AllocationGeneration != uint64(target.AllocationGeneration) ||
			route.Command.SchemaGeneration != target.ToSchemaGeneration ||
			route.Command.RelationManifestDigest != target.ToRelationManifestDigest {
			return schemainstall.DrainProof{}, gateway.ErrSchemaRolloutConflict
		}
		// Route-gate state survives schema-generation replacement, but route
		// reads must use the newly committed command carried by the target
		// catalog rather than the fenced predecessor command.
		ordered[index].route = route
	}
	slices.SortFunc(ordered, func(left, right gatewaySchemaDDLGate) int {
		leftGroup, rightGroup := left.route.Group, right.route.Group
		if order := bytes.Compare(leftGroup.ClusterID[:], rightGroup.ClusterID[:]); order != 0 {
			return order
		}
		if order := bytes.Compare(leftGroup.ClusterIncarnation[:], rightGroup.ClusterIncarnation[:]); order != 0 {
			return order
		}
		if order := cmp.Compare(leftGroup.TopologyRecoveryEpoch, rightGroup.TopologyRecoveryEpoch); order != 0 {
			return order
		}
		if order := bytes.Compare(leftGroup.ShardIncarnation[:], rightGroup.ShardIncarnation[:]); order != 0 {
			return order
		}
		return bytes.Compare(leftGroup.GroupID[:], rightGroup.GroupID[:])
	})
	hasher := sha256.New()
	_, _ = hasher.Write(gatewaySchemaDDLReleasedPinsDomain)
	_, _ = hasher.Write(completed[:])
	_, _ = hasher.Write(authorizationDigest[:])
	var scalar [8]byte
	binary.BigEndian.PutUint64(scalar[:], uint64(len(ordered)))
	_, _ = hasher.Write(scalar[:])
	for _, gate := range ordered {
		observed, err := r.readRouteGate(ctx, gate.route, gate.applied)
		if err != nil {
			return schemainstall.DrainProof{}, err
		}
		drain := observed.Status.Drain
		if drain.State != routegate.DrainActive || drain.Identity != gate.identity ||
			drain.Binding != gate.binding || drain.Epoch != gate.epoch || observed.Status.ActivePins != 0 {
			return schemainstall.DrainProof{}, gateway.ErrSchemaRolloutConflict
		}
		group := gate.route.Group
		_, _ = hasher.Write(group.ClusterID[:])
		_, _ = hasher.Write(group.ClusterIncarnation[:])
		binary.BigEndian.PutUint64(scalar[:], group.TopologyRecoveryEpoch)
		_, _ = hasher.Write(scalar[:])
		_, _ = hasher.Write(group.ShardIncarnation[:])
		_, _ = hasher.Write(group.GroupID[:])
		binary.BigEndian.PutUint64(scalar[:], observed.Applied)
		_, _ = hasher.Write(scalar[:])
		binary.BigEndian.PutUint64(scalar[:], observed.Status.Revision)
		_, _ = hasher.Write(scalar[:])
		binary.BigEndian.PutUint64(scalar[:], observed.Status.Epoch)
		_, _ = hasher.Write(scalar[:])
		binary.BigEndian.PutUint64(scalar[:], observed.Status.ReleasedPins)
		_, _ = hasher.Write(scalar[:])
		binary.BigEndian.PutUint64(scalar[:], observed.Status.RetainedRecords)
		_, _ = hasher.Write(scalar[:])
		_, _ = hasher.Write(drain.Identity[:])
		_, _ = hasher.Write(drain.Binding[:])
	}
	var released [32]byte
	hasher.Sum(released[:0])
	return schemainstall.DrainProof{Operation: result.Authorization.Operation,
		TargetCatalogGeneration:       result.Authorization.TargetCatalogGeneration,
		TargetCatalogDigest:           result.Authorization.TargetCatalogDigest,
		ActivationAuthorizationDigest: authorizationDigest,
		CompletedOperationDigest:      completed, ReleasedExecutionPinRoot: released}, nil
}

func (r *gatewaySchemaDDLRuntime) drainPredecessors(
	ctx context.Context,
	controller *gateway.SchemaRolloutController,
	plans []gateway.SchemaRolloutReplicaPlan,
	authorization schemainstall.Authorization,
	proof schemainstall.DrainProof,
) error {
	if controller == nil || ctx == nil {
		return gateway.ErrSchemaRollout
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var lastRetry error
	for {
		if cause := context.Cause(ctx); cause != nil {
			return errors.Join(lastRetry, cause)
		}
		err := controller.Drain(ctx, plans, authorization, proof)
		if err == nil {
			return nil
		}
		if cause := context.Cause(ctx); cause != nil {
			return errors.Join(err, cause)
		}
		if !errors.Is(err, schemainstall.ErrOutcomeUnknown) &&
			!errors.Is(err, schemainstall.ErrTransientControlOpen) {
			return err
		}
		lastRetry = err
		select {
		case <-ctx.Done():
			return errors.Join(err, context.Cause(ctx))
		case <-ticker.C:
		}
	}
}

func gatewaySchemaDDLOperation(snapshot *gateway.Snapshot, table, sql string) ([32]byte, error) {
	placement, found := snapshot.Placement(table)
	if !found {
		return [32]byte{}, gateway.ErrSchemaRollout
	}
	var schemaGeneration uint64
	var logicalSchema [32]byte
	matched := 0
	for _, descriptor := range snapshot.ReplicatedShardDescriptors() {
		if descriptor.Distribution != placement.Distribution {
			continue
		}
		if descriptor.Command.SchemaGeneration == 0 || descriptor.LogicalSchemaDigest == ([32]byte{}) ||
			matched != 0 && (descriptor.Command.SchemaGeneration != schemaGeneration ||
				descriptor.LogicalSchemaDigest != logicalSchema) {
			return [32]byte{}, gateway.ErrSchemaRolloutConflict
		}
		schemaGeneration, logicalSchema = descriptor.Command.SchemaGeneration, descriptor.LogicalSchemaDigest
		matched++
	}
	if matched == 0 {
		return [32]byte{}, gateway.ErrSchemaRollout
	}
	h := sha256.New()
	_, _ = h.Write(gatewaySchemaDDLOperationDomain)
	var generation [8]byte
	binary.LittleEndian.PutUint64(generation[:], schemaGeneration)
	_, _ = h.Write(generation[:])
	_, _ = h.Write(logicalSchema[:])
	_, _ = h.Write([]byte(placement.Distribution))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(table))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(sql))
	var result [32]byte
	h.Sum(result[:0])
	return result, nil
}

func gatewaySchemaDDLGateIdentity(operation [32]byte, group raftmember.GroupKey) (routegate.Identity, routegate.Binding) {
	return schemainstall.SchemaDDLRouteGateIdentity(operation, group)
}

// openGateSession opens the one topology session an operation uses on a
// group's route gate. Every gate step of the operation (acquire, release,
// abandoned and recovered releases) shares its client identity, so they
// share one journal too: a step that finds the session another step left
// active or outcome-unknown resumes it instead of opening a second session
// under the same identity, which the replica group would refuse until the
// first one's lease lapsed.
func (r *gatewaySchemaDDLRuntime) openGateSession(ctx context.Context,
	operation [32]byte, route gateway.ReplicatedRoute,
) (*gateway.NativeSession, error) {
	identity, binding := gatewaySchemaDDLGateIdentity(operation, route.Group)
	var clientID replication.ID128
	var retryHome replication.RetryHome
	copy(clientID[:], identity[:])
	copy(retryHome[:], binding[:])
	directory := filepath.Join(r.journal, hex.EncodeToString(operation[:]))
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, err
	}
	path := filepath.Join(directory, hex.EncodeToString(route.Group.GroupID[:])+"-gate")
	tenant := []byte("schema-ddl")
	journalBinding, err := gateway.NativeSessionJournalBinding(route,
		string(route.Distribution), string(route.Shard), tenant, 1,
		serviceauthz.CapabilityTopology)
	if err != nil {
		return nil, err
	}
	journal, err := gateway.OpenNativeSessionJournal(gateway.NativeSessionJournalOptions{
		Path: path, ClientID: clientID, RetryHome: retryHome,
		MaxCommandBytes: replication.MaxCommandBytes, Binding: journalBinding,
	})
	if err != nil {
		return nil, err
	}
	session, err := gateway.NewNativeSession(gateway.NativeSessionOptions{
		Executor: r.executor, Route: route, Distribution: string(route.Distribution),
		Shard: string(route.Shard), Tenant: tenant, ClientID: clientID, RetryHome: retryHome,
		Resolver: gateway.BaseRelationResolver{Relation: 1}, Journal: journal,
		ProposalCapability: serviceauthz.CapabilityTopology,
		MaxRelationBatches: 1, MaxMutations: 1,
		InitialCommandBytes: 4 << 10, MaxCommandBytes: replication.MaxCommandBytes,
	})
	if err != nil {
		return nil, err
	}
	if session.Status().Pending {
		if _, err := session.RetryPending(ctx); err != nil {
			return nil, err
		}
	}
	if !session.Status().Active {
		if err := r.retryDirectoryAuthorization(ctx, func() error {
			_, openErr := session.Open(ctx, time.Now().Add(2*time.Minute).UnixNano())
			return openErr
		}); err != nil {
			return nil, err
		}
	}
	return session, nil
}

func (r *gatewaySchemaDDLRuntime) acquireGate(ctx context.Context,
	operation [32]byte, route gateway.ReplicatedRoute,
) (acquired gatewaySchemaDDLGate, resultErr error) {
	identity, binding := gatewaySchemaDDLGateIdentity(operation, route.Group)
	// A gate this call fails to return is not in the caller's release list,
	// so a drain it began (or may have begun) is released here, with a context
	// that outlives the caller's cancellation. A failed release is retried by
	// Recover from the operation's journal directory, which openGateSession
	// creates before any BeginExclusive is sent.
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, r.releaseAbandonedDrain(ctx, operation, route.Group))
		}
	}()
	observed, err := r.readRouteGate(ctx, route, 1)
	if err != nil {
		return gatewaySchemaDDLGate{}, err
	}
	drain := observed.Status.Drain
	if (drain.State == routegate.DrainActive || drain.State == routegate.DrainPending) &&
		(drain.Identity != identity || drain.Binding != binding) {
		released, releaseErr := r.releaseCompletedSchemaGate(ctx, route, observed)
		if releaseErr != nil || !released {
			return gatewaySchemaDDLGate{}, errors.Join(releaseErr, gateway.ErrSchemaRolloutConflict)
		}
		observed, err = r.readRouteGate(ctx, route, observed.Applied)
		if err != nil {
			return gatewaySchemaDDLGate{}, err
		}
	}
	session, err := r.openGateSession(ctx, operation, route)
	if err != nil {
		return gatewaySchemaDDLGate{}, err
	}
	// The session is retired before the deferred release opens it again: a
	// cancelled wait for the drain would otherwise leave it active.
	defer func() {
		if resultErr != nil && session != nil {
			retireCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			resultErr = errors.Join(resultErr, session.RetireReleaseAndDestroy(retireCtx))
			cancel()
		}
	}()
	command := routegate.Command{Operation: routegate.OperationBeginExclusive,
		Epoch: observed.Status.Epoch, Identity: identity, Binding: binding}
	if err = r.retryDirectoryAuthorization(ctx, func() error {
		_, routeErr := session.RouteGate(ctx, command)
		return routeErr
	}); err != nil {
		return gatewaySchemaDDLGate{}, err
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		observed, err = r.readRouteGate(ctx, route, 1)
		if err != nil {
			return gatewaySchemaDDLGate{}, err
		}
		drain := observed.Status.Drain
		if drain.Identity != identity || drain.Binding != binding || drain.Epoch != command.Epoch {
			return gatewaySchemaDDLGate{}, gateway.ErrSchemaRolloutConflict
		}
		if drain.State == routegate.DrainActive {
			// Retiring the topology session is itself a replicated publication.
			// Settle it before selecting the immutable source cut, then observe
			// the exact applied index under the still-active route gate.
			retireErr := session.RetireReleaseAndDestroy(ctx)
			session = nil
			if retireErr != nil {
				return gatewaySchemaDDLGate{}, retireErr
			}
			observed, err = r.readRouteGate(ctx, route, observed.Applied)
			if err != nil {
				return gatewaySchemaDDLGate{}, err
			}
			return gatewaySchemaDDLGate{route: route, identity: identity,
				binding: binding, epoch: command.Epoch, applied: observed.Applied}, nil
		}
		if drain.State != routegate.DrainPending {
			return gatewaySchemaDDLGate{}, gateway.ErrSchemaRolloutConflict
		}
		select {
		case <-ctx.Done():
			return gatewaySchemaDDLGate{}, context.Cause(ctx)
		case <-ticker.C:
		}
	}
}

// releaseAbandonedDrain releases operation's drain on group when no durable
// step of the operation still needs it: the replicated operation record has
// not reached Running (the no-return boundary, after which the source cut
// stays fenced until activation) and the catalog holds no pending table
// retirement of it (whose old gates stay fenced until publication). A drain
// another operation owns, or none, is left alone. It runs on a context
// detached from ctx's cancellation and bounded on its own.
func (r *gatewaySchemaDDLRuntime) releaseAbandonedDrain(ctx context.Context,
	operation [32]byte, group raftmember.GroupKey,
) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	record, err := r.authority.ReadOperation(ctx, operation)
	if err == nil && record.Kind == gateway.ReplicatedOperationSchema &&
		record.State == gateway.ReplicatedOperationRunning {
		return nil
	}
	if err != nil && !errors.Is(err, gateway.ErrReplicatedOperationMissing) {
		return fmt.Errorf("read schema operation for abandoned drain release: %w", err)
	}
	current, err := r.authority.Read(ctx)
	if err != nil {
		return fmt.Errorf("read schema catalog for abandoned drain release: %w", err)
	}
	if _, pending, found := current.PendingProvisionedTableRetirement(); found && pending == operation {
		return nil
	}
	for _, descriptor := range current.ReplicatedShardDescriptors() {
		if descriptor.Group != group {
			continue
		}
		var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
		route, ok := current.ResolveReplicatedRoute(descriptor.Distribution, descriptor.Shard, replicas[:0])
		if !ok || route.Group != group {
			return gateway.ErrReplicatedRoute
		}
		observed, err := r.readRouteGate(ctx, route, 1)
		if err != nil {
			return fmt.Errorf("observe abandoned schema drain: %w", err)
		}
		identity, binding := gatewaySchemaDDLGateIdentity(operation, group)
		drain := observed.Status.Drain
		if drain.Identity != identity || drain.Binding != binding ||
			drain.State != routegate.DrainPending && drain.State != routegate.DrainActive {
			return nil
		}
		session, err := r.openGateSession(ctx, operation, route)
		if err != nil {
			return err
		}
		command := routegate.Command{Operation: routegate.OperationReleaseExclusive,
			Epoch: drain.Epoch, Identity: identity, Binding: binding}
		releaseErr := r.retryDirectoryAuthorization(ctx, func() error {
			_, routeErr := session.RouteGate(ctx, command)
			return routeErr
		})
		if releaseErr = errors.Join(releaseErr, session.RetireReleaseAndDestroy(ctx)); releaseErr != nil {
			return releaseErr
		}
		observed, err = r.readRouteGate(ctx, route, observed.Applied)
		if err != nil {
			return fmt.Errorf("observe released schema drain: %w", err)
		}
		if after := observed.Status.Drain; after.Identity == identity &&
			(after.State == routegate.DrainPending || after.State == routegate.DrainActive) {
			return fmt.Errorf("abandoned schema drain refused its release: %w", gateway.ErrSchemaRolloutConflict)
		}
		return nil
	}
	return nil
}

// releaseOrphanedDrains is the reclaimer of drains whose DDL ended between
// BeginExclusive and its operation record without releasing them (a crash,
// or a release that failed). Every BeginExclusive is preceded by the
// operation's journal directory and a gate-session journal named after the
// group's ID, so the directory leads here to every group the operation may
// have drained. A directory whose replicated operation record exists is the
// main Recover loop's (or, for a table drop, recoverRetainedTableDrop's).
func (r *gatewaySchemaDDLRuntime) readRetainedSchemaOperationEntries() ([]os.DirEntry, bool, error) {
	entries, err := os.ReadDir(r.journal)
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	const maxRetainedSchemaOperations = 4096
	if len(entries) > maxRetainedSchemaOperations {
		return nil, false, gateway.ErrSchemaRolloutConflict
	}
	return entries, true, nil
}

func (r *gatewaySchemaDDLRuntime) releaseOrphanedDrains(ctx context.Context) error {
	entries, exists, err := r.readRetainedSchemaOperationEntries()
	if err != nil || !exists || len(entries) == 0 {
		return err
	}
	current, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	drops := make(map[[32]byte]struct{})
	for _, profile := range current.ReplicatedTableProfiles() {
		if operation, dropErr := gatewayTableDropOperation(current, profile.Table); dropErr == nil {
			drops[operation] = struct{}{}
		}
	}
	var releaseErr error
	for _, entry := range entries {
		raw, decodeErr := hex.DecodeString(entry.Name())
		if !entry.IsDir() || decodeErr != nil || len(raw) != sha256.Size {
			continue
		}
		operation := [32]byte(raw)
		if _, drop := drops[operation]; drop {
			continue
		}
		if _, readErr := r.authority.ReadOperation(ctx, operation); !errors.Is(readErr, gateway.ErrReplicatedOperationMissing) {
			if readErr != nil {
				releaseErr = errors.Join(releaseErr, readErr)
			}
			continue
		}
		sessions, readErr := os.ReadDir(filepath.Join(r.journal, entry.Name()))
		if readErr != nil {
			releaseErr = errors.Join(releaseErr, readErr)
			continue
		}
		for _, descriptor := range current.ReplicatedShardDescriptors() {
			prefix := hex.EncodeToString(descriptor.Group.GroupID[:]) + "-"
			named := slices.ContainsFunc(sessions, func(session os.DirEntry) bool {
				return len(session.Name()) > len(prefix) && session.Name()[:len(prefix)] == prefix
			})
			if named {
				releaseErr = errors.Join(releaseErr, r.releaseOrphanedDrain(ctx, operation, descriptor))
			}
		}
	}
	return releaseErr
}

// releaseOrphanedDrain releases the drain unless a statement of this gateway
// has the table's lane: it then waits, and looks again whether the drain is
// still an orphan.
func (r *gatewaySchemaDDLRuntime) releaseOrphanedDrain(ctx context.Context, operation [32]byte,
	descriptor gateway.ReplicatedShardDescriptor,
) error {
	lane, err := r.jobs.enter(ctx, descriptor.Distribution)
	if err != nil {
		return err
	}
	defer lane.leave()
	if _, err = r.authority.ReadOperation(ctx, operation); !errors.Is(err, gateway.ErrReplicatedOperationMissing) {
		return err
	}
	return r.releaseAbandonedDrain(ctx, operation, descriptor.Group)
}

// releaseCompletedSchemaGate reconciles the narrow crash cut where the target
// catalog was committed but the coordinator died before releasing its traffic
// gate. The replicated catalog's Complete record and the gate's exact
// operation-derived identity jointly authorize this cleanup; a running or
// unrelated operation is never displaced.
func (r *gatewaySchemaDDLRuntime) releaseCompletedSchemaGate(ctx context.Context,
	route gateway.ReplicatedRoute, observed gateway.ReplicatedRouteGateReadResult,
) (bool, error) {
	drain := observed.Status.Drain
	if drain.State != routegate.DrainActive && drain.State != routegate.DrainPending {
		return false, nil
	}
	ids, err := r.authority.ReadOperationIDs(ctx)
	if err != nil {
		return false, err
	}
	for _, operation := range ids {
		record, readErr := r.authority.ReadOperation(ctx, operation)
		if readErr != nil {
			return false, readErr
		}
		if record.Kind != gateway.ReplicatedOperationSchema || record.State != gateway.ReplicatedOperationComplete {
			continue
		}
		identity, binding := gatewaySchemaDDLGateIdentity(operation, route.Group)
		if drain.Identity != identity || drain.Binding != binding {
			continue
		}
		session, openErr := r.openGateSession(ctx, operation, route)
		if openErr != nil {
			return false, openErr
		}
		command := routegate.Command{Operation: routegate.OperationReleaseExclusive,
			Epoch: drain.Epoch, Identity: identity, Binding: binding}
		releaseErr := r.retryDirectoryAuthorization(ctx, func() error {
			_, routeErr := session.RouteGate(ctx, command)
			return routeErr
		})
		return true, errors.Join(releaseErr, session.RetireReleaseAndDestroy(ctx))
	}
	return false, nil
}

func (r *gatewaySchemaDDLRuntime) releaseGate(ctx context.Context,
	operation [32]byte, gate gatewaySchemaDDLGate, snapshot *gateway.Snapshot,
) error {
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	route, ok := snapshot.ResolveReplicatedRoute(gate.route.Distribution, gate.route.Shard, replicas[:0])
	if !ok {
		return gateway.ErrReplicatedRoute
	}
	observed, err := r.readRouteGate(ctx, route, 1)
	if err != nil {
		return err
	}
	drain := observed.Status.Drain
	if drain.State == routegate.DrainReleased ||
		drain.State == routegate.DrainNone ||
		drain.Identity != gate.identity ||
		drain.Binding != gate.binding {
		return nil
	}
	session, err := r.openGateSession(ctx, operation, route)
	if err != nil {
		return err
	}
	command := routegate.Command{Operation: routegate.OperationReleaseExclusive,
		Epoch: drain.Epoch, Identity: gate.identity, Binding: gate.binding}
	releaseErr := r.retryDirectoryAuthorization(ctx, func() error {
		_, routeErr := session.RouteGate(ctx, command)
		return routeErr
	})
	return errors.Join(releaseErr, session.RetireReleaseAndDestroy(ctx))
}

// Recover settles every nonterminal schema operation. It runs beside new
// statements and takes the same lanes as they do; until a table's operation is
// settled, its shards refuse the routes of the old catalog. One table that
// can't be settled yet doesn't keep the others from being settled. The
// replicated operation directory is the bounded work list; an authenticated
// shard build receipt supplies the exact retained SQL. Execute then
// revalidates all RF3 receipts and replays the ordinary idempotent controller.
// There is no table scan or query-path branch.
