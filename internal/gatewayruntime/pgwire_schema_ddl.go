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
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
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
		sqldriver.ReplicatedSchemaDDLTarget, error,
	)
}

type gatewaySchemaDDLBuildResumer interface {
	ResumeBuild(context.Context, rafttransport.NodeID, [32]byte, raftmember.GroupKey) (
		schemainstall.BuildRequest, string, sqldriver.ReplicatedSchemaDDLTarget, bool, error,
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
func completeGatewayTableDropPostCommit(
	ctx context.Context,
	retire func(context.Context) (bool, error),
	refresh func(context.Context) error,
	release func(context.Context) error,
) (resultErr error) {
	if ctx == nil || retire == nil {
		return gateway.ErrSchemaRollout
	}
	committed, err := retire(ctx)
	if err != nil {
		if committed {
			return err
		}
		if release != nil {
			return errors.Join(err, release(ctx))
		}
		return err
	}
	if !committed {
		if release != nil {
			return errors.Join(gateway.ErrSchemaRollout, release(ctx))
		}
		return gateway.ErrSchemaRollout
	}
	if refresh == nil {
		return gateway.ErrSchemaRollout
	}
	return refresh(ctx)
}

// retryGatewayTableDropAfterCommit is the exact pending-witness path used by
// IF EXISTS and recovery. It retries the publication barrier without invoking
// the durable retirement or releasing the old route gates.
func retryGatewayTableDropAfterCommit(
	ctx context.Context, pending bool, refresh func(context.Context) error,
) error {
	if ctx == nil || !pending || refresh == nil {
		return gateway.ErrSchemaRollout
	}
	return refresh(ctx)
}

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
) (schemainstall.BuildRequest, sqldriver.ReplicatedSchemaDDLTarget, error) {
	var target sqldriver.ReplicatedSchemaDDLTarget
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
) (schemainstall.BuildRequest, string, sqldriver.ReplicatedSchemaDDLTarget, bool, error) {
	if r == nil {
		return schemainstall.BuildRequest{}, "", sqldriver.ReplicatedSchemaDDLTarget{}, false, gateway.ErrSchemaRollout
	}
	if r.resumer != nil {
		return r.resumer.ResumeBuild(ctx, node, operation, group)
	}
	if r.client != nil {
		return r.client.ResumeBuild(ctx, node, operation, group)
	}
	return schemainstall.BuildRequest{}, "", sqldriver.ReplicatedSchemaDDLTarget{}, false, gateway.ErrSchemaRollout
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

func gatewayTableDropOperation(snapshot *gateway.Snapshot, table string) ([32]byte, error) {
	placement, found := snapshot.Placement(table)
	if !found {
		return [32]byte{}, gateway.ErrSchemaRollout
	}
	h := sha256.New()
	_, _ = h.Write(gatewayTableDropOperationDomain)
	_, _ = h.Write([]byte(placement.Distribution))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(table))
	for _, descriptor := range snapshot.ReplicatedShardDescriptors() {
		if descriptor.Distribution != placement.Distribution {
			continue
		}
		_, _ = h.Write(descriptor.Group.ClusterID[:])
		_, _ = h.Write(descriptor.Group.ClusterIncarnation[:])
		_, _ = h.Write(descriptor.Group.ShardIncarnation[:])
		_, _ = h.Write(descriptor.Group.GroupID[:])
	}
	var result [32]byte
	h.Sum(result[:0])
	return result, nil
}

// retainedOperation resolves pre-v2 operation directories created before the
// operation identity was detached from the global catalog generation. It is
// also a bounded recovery index for a gateway restarted after replicas built
// but before the catalog operation row existed. Replica receipts—not directory
// names—authenticate the SQL and exact source schema.
func (r *gatewaySchemaDDLRuntime) retainedOperation(ctx context.Context,
	descriptors []gateway.ReplicatedShardDescriptor, sql string, current [32]byte,
) ([32]byte, error) {
	entries, err := os.ReadDir(r.journal)
	if os.IsNotExist(err) {
		return current, nil
	}
	if err != nil {
		return [32]byte{}, err
	}
	const maxRetainedSchemaOperations = 4096
	if len(entries) > maxRetainedSchemaOperations {
		return [32]byte{}, gateway.ErrSchemaRolloutConflict
	}
	selected := current
	for _, entry := range entries {
		if !entry.IsDir() || len(entry.Name()) != sha256.Size*2 {
			continue
		}
		raw, decodeErr := hex.DecodeString(entry.Name())
		if decodeErr != nil || len(raw) != sha256.Size {
			continue
		}
		var candidate [32]byte
		copy(candidate[:], raw)
		if candidate == ([32]byte{}) || candidate == current {
			continue
		}
		if r.authority != nil {
			if record, readErr := r.authority.ReadOperation(ctx, candidate); readErr == nil &&
				record.Kind == gateway.ReplicatedOperationSchema &&
				(record.State == gateway.ReplicatedOperationComplete ||
					record.State == gateway.ReplicatedOperationCancelled) {
				continue
			}
		}
		retainedSQL, recoveryErr := r.recoverySQL(ctx, descriptors, candidate)
		if recoveryErr != nil || retainedSQL != sql {
			continue
		}
		if selected != current && selected != candidate {
			return [32]byte{}, gateway.ErrSchemaRolloutConflict
		}
		selected = candidate
	}
	return selected, nil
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
func (r *gatewaySchemaDDLRuntime) Recover(ctx context.Context) error {
	if r == nil || ctx == nil {
		return gateway.ErrSchemaRollout
	}
	ctx, err := serviceauthz.WithAuthority(ctx, r.principal)
	if err != nil {
		return err
	}
	drainErr := r.releaseOrphanedDrains(ctx)
	if drainErr != nil {
		drainErr = fmt.Errorf("release orphaned schema drains: %w", drainErr)
	}
	_, settleErr := r.recoverPendingSchemaOperationsLocked(ctx, [32]byte{}, false)
	return errors.Join(drainErr, settleErr, r.recoverRetainedTableDrop(ctx))
}

func (r *gatewaySchemaDDLRuntime) recoverPendingSchemaOperationsLocked(
	ctx context.Context, skipOperation [32]byte, exclusive bool,
) (bool, error) {
	if r == nil || r.authority == nil {
		return false, gateway.ErrSchemaRollout
	}
	operations, err := r.authority.ReadOperationIDs(ctx)
	if err != nil {
		return false, fmt.Errorf("read schema recovery directory: %w", err)
	}
	settled := false
	var failed error
	for _, operation := range operations {
		if operation == skipOperation {
			continue
		}
		record, readErr := r.authority.ReadOperation(ctx, operation)
		if readErr != nil {
			return settled, fmt.Errorf("read schema recovery operation %x: %w", operation, readErr)
		}
		if record.Kind != gateway.ReplicatedOperationSchema ||
			(record.State != gateway.ReplicatedOperationPlanned &&
				record.State != gateway.ReplicatedOperationRunning) {
			continue
		}
		// A live publisher may own this record. Wait for it, then rescan.
		if !exclusive {
			lane, err := r.jobs.enter(ctx, "")
			if err != nil {
				return false, err
			}
			defer lane.leave()
			return r.recoverPendingSchemaOperationsLocked(ctx, skipOperation, true)
		}
		settleErr := r.settleSchemaOperationLocked(ctx, operation)
		if settleErr != nil && record.State == gateway.ReplicatedOperationPlanned && ctx.Err() == nil {
			// No replica has acted on it yet, so it can be undone, and then it
			// blocks nobody. Past that point it can only be finished.
			if undoErr := r.undoPlannedOperationLocked(ctx, operation); undoErr != nil {
				settleErr = errors.Join(settleErr, undoErr)
			} else {
				if r.logf != nil {
					r.logf("gateway: undid schema change %x: %v", operation, settleErr)
				}
				settleErr = nil
			}
		}
		if settleErr != nil {
			failed = errors.Join(failed, settleErr)
			continue
		}
		settled = true
	}
	return settled, failed
}

// undoPlannedOperationLocked cancels an operation that never reached Running
// and releases the traffic gates it holds.
func (r *gatewaySchemaDDLRuntime) undoPlannedOperationLocked(ctx context.Context, operation [32]byte) error {
	if _, err := r.authority.AbortSchemaRollout(ctx, operation); err != nil {
		return fmt.Errorf("undo schema operation %x: %w", operation, err)
	}
	current, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	for _, descriptor := range current.ReplicatedShardDescriptors() {
		if descriptor.Distribution != gateway.ReplicatedCatalogDistribution && len(descriptor.RequestLedgerRanges) == 0 {
			err = errors.Join(err, r.releaseAbandonedDrain(ctx, operation, descriptor.Group))
		}
	}
	return err
}

// settleSchemaOperationLocked replays one open operation to its end.
func (r *gatewaySchemaDDLRuntime) settleSchemaOperationLocked(ctx context.Context, operation [32]byte) error {
	current, readErr := r.authority.Read(ctx)
	if readErr != nil {
		return fmt.Errorf("read schema recovery catalog: %w", readErr)
	}
	sql, findErr := r.recoverySQL(ctx, current.ReplicatedShardDescriptors(), operation)
	if findErr != nil {
		return fmt.Errorf("recover schema operation %x: %w", operation, findErr)
	}
	table, resolveErr := gateway.ResolveReplicatedSchemaDDLTable(current, sql)
	derived, operationErr := gatewaySchemaDDLOperation(current, table, sql)
	_, legacyJournalErr := os.Stat(filepath.Join(r.journal, hex.EncodeToString(operation[:])))
	legacyBound := legacyJournalErr == nil
	if resolveErr != nil || operationErr != nil || table == "" || derived != operation && !legacyBound {
		return fmt.Errorf("recover schema operation %x SQL binding: %w",
			operation, errors.Join(resolveErr, operationErr, legacyJournalErr, gateway.ErrSchemaRolloutConflict))
	}
	formattedSQL, uniqueIndexName, formatErr := gateway.FormatReplicatedSchemaDDLSQL(current, table, sql)
	if formatErr != nil {
		return fmt.Errorf("format recovered schema operation %x: %w", operation, formatErr)
	}
	noOp, executeErr := r.executeSchemaRolloutLocked(ctx, formattedSQL, true)
	if executeErr != nil {
		return fmt.Errorf("resume schema operation %x: %w", operation, executeErr)
	}
	if !noOp && uniqueIndexName != "" {
		if completeErr := r.completeOnlineUniqueIndexLocked(ctx, table, uniqueIndexName, true); completeErr != nil {
			return fmt.Errorf("complete recovered unique index operation %x: %w", operation, completeErr)
		}
	}
	return nil
}

// settleOpenSchemaChanges finishes the open operations but skipOperation, for
// a statement that can't go on before. A change can wait for a leader or a
// node, so the statement tries again on each event that can unblock it, until
// its own time ends, as it would wait for a lock.
func (r *gatewaySchemaDDLRuntime) settleOpenSchemaChanges(
	ctx context.Context, skipOperation [32]byte, exclusive bool,
) (bool, error) {
	settled := false
	for {
		// Taken before the attempt, so that no event during it is missed.
		var event <-chan struct{}
		if r.recovery != nil {
			event = r.recovery.nextEvent()
		}
		some, err := r.recoverPendingSchemaOperationsLocked(ctx, skipOperation, exclusive)
		settled = settled || some
		if err == nil {
			return settled, nil
		}
		// The recovery watches for the events, and goes on after this
		// statement gave up.
		r.recovery.request()
		select {
		case <-ctx.Done():
			return settled, schemaWaitEnded(ctx, err)
		case <-event:
		}
	}
}

// schemaWaitEnded classifies a wait for another schema change as PostgreSQL
// does for a lock: 55P03 when its time ran out, else the cancellation.
func schemaWaitEnded(ctx context.Context, last error) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return &schemaLockTimeout{last: last}
	}
	return fmt.Errorf("waiting for an unfinished schema change: %w", errors.Join(context.Cause(ctx), last))
}

type schemaLockTimeout struct{ last error }

func (e *schemaLockTimeout) Error() string {
	return "canceling statement due to lock timeout: an earlier schema change has not finished: " + e.last.Error()
}
func (e *schemaLockTimeout) SQLState() string { return "55P03" }
func (e *schemaLockTimeout) Unwrap() error    { return sqldriver.ErrLockNotAvailable }

// enterPublication takes the lane of the single catalog head for a change that
// isn't a schema rollout. An open rollout is bound to the head it started
// from, so it is finished first.
func (r *gatewaySchemaDDLRuntime) enterPublication(ctx context.Context) (*schemaJob, error) {
	lane, err := r.jobs.enter(ctx, "")
	if err != nil {
		return nil, err
	}
	if r.authority == nil {
		return lane, nil
	}
	principal, err := serviceauthz.WithAuthority(ctx, r.principal)
	if err == nil {
		_, err = r.settleOpenSchemaChanges(principal, [32]byte{}, true)
	}
	if err != nil {
		lane.leave()
		return nil, err
	}
	return lane, nil
}

func (r *gatewaySchemaDDLRuntime) recoverRetainedTableDrop(ctx context.Context) error {
	entries, exists, err := r.readRetainedSchemaOperationEntries()
	if err != nil || !exists {
		return err
	}
	retained := bytemap.NewSet(len(entries))
	for _, entry := range entries {
		if entry.IsDir() && len(entry.Name()) == sha256.Size*2 {
			retained.AddString(entry.Name())
		}
	}
	// No statement can start or finish a drop while this looks.
	lane, err := r.jobs.enter(ctx, "")
	if err != nil {
		return err
	}
	defer lane.leave()
	current, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	if table, _, pending := current.PendingProvisionedTableRetirement(); pending {
		if r.refresh == nil {
			return fmt.Errorf("%w: refresh live control directory after pending table retirement %q is unavailable", gateway.ErrSchemaRollout, table)
		}
		if err := r.refresh(ctx); err != nil {
			return fmt.Errorf("refresh live control directory after pending table retirement: %w", err)
		}
		return nil
	}
	var opHex [sha256.Size * 2]byte
	for _, profile := range current.ReplicatedTableProfiles() {
		operation, operationErr := gatewayTableDropOperation(current, profile.Table)
		if operationErr != nil {
			return operationErr
		}
		hex.Encode(opHex[:], operation[:])
		if !retained.Has(opHex[:]) {
			continue
		}
		placement, found := current.Placement(profile.Table)
		if !found {
			continue
		}
		fenced := false
		for _, descriptor := range current.ReplicatedShardDescriptors() {
			if descriptor.Distribution != placement.Distribution {
				continue
			}
			var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
			route, ok := current.ResolveReplicatedRoute(descriptor.Distribution, descriptor.Shard, replicas[:0])
			if !ok {
				return gateway.ErrReplicatedRoute
			}
			observed, readErr := r.readRouteGate(ctx, route, 1)
			if readErr != nil {
				return readErr
			}
			identity, binding := gatewaySchemaDDLGateIdentity(operation, route.Group)
			drain := observed.Status.Drain
			if (drain.State == routegate.DrainPending || drain.State == routegate.DrainActive) &&
				drain.Identity == identity && drain.Binding == binding {
				fenced = true
			}
		}
		if !fenced {
			continue
		}
		if dropErr := r.dropTable(ctx, profile.Table, false); dropErr != nil {
			return fmt.Errorf("resume table retirement %q: %w", profile.Table, dropErr)
		}
		return nil
	}
	return nil
}

func (r *gatewaySchemaDDLRuntime) recoverySQL(ctx context.Context,
	descriptors []gateway.ReplicatedShardDescriptor, operation [32]byte,
) (string, error) {
	if r == nil || r.resumer == nil || len(descriptors) == 0 || operation == ([32]byte{}) {
		return "", gateway.ErrSchemaRollout
	}
	var retained string
	for _, descriptor := range descriptors {
		if descriptor.Distribution == gateway.ReplicatedCatalogDistribution ||
			len(descriptor.RequestLedgerRanges) != 0 {
			continue
		}
		for _, replica := range descriptor.Replicas {
			request, sql, target, _, err := r.resumer.ResumeBuild(ctx, replica.Node, operation, descriptor.Group)
			if errors.Is(err, schemainstall.ErrMissing) {
				continue
			}
			if err != nil {
				return "", err
			}
			sourceMatch := request.FromSchemaGeneration == descriptor.Command.SchemaGeneration &&
				request.FromRelationManifestDigest == descriptor.Command.RelationManifestDigest
			targetMatch := !target.NoOp && request.FromSchemaGeneration+1 == descriptor.Command.SchemaGeneration &&
				target.Proof.Catalog.SchemaGeneration == descriptor.Command.SchemaGeneration &&
				target.Proof.Catalog.RelationManifestDigest == descriptor.Command.RelationManifestDigest
			if sql == "" || request.Operation != operation || request.Group != descriptor.Group ||
				request.AllocationGeneration != descriptor.AllocationGeneration || !sourceMatch && !targetMatch ||
				retained != "" && retained != sql {
				return "", fmt.Errorf("%w: retained member %d binding sql=%t operation=%t group=%t allocation=%t generation=%t(%d/%d) manifest=%t(%x/%x) consistent-sql=%t",
					gateway.ErrSchemaRolloutConflict, replica.Member, sql != "", request.Operation == operation,
					request.Group == descriptor.Group, request.AllocationGeneration == descriptor.AllocationGeneration,
					sourceMatch || targetMatch,
					request.FromSchemaGeneration, descriptor.Command.SchemaGeneration,
					request.FromRelationManifestDigest == descriptor.Command.RelationManifestDigest,
					request.FromRelationManifestDigest, descriptor.Command.RelationManifestDigest,
					retained == "" || retained == sql)
			}
			retained = sql
		}
	}
	if retained == "" {
		return "", errors.Join(schemainstall.ErrMissing, gateway.ErrSchemaRolloutConflict)
	}
	return retained, nil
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
		dropSQL := fmt.Sprintf("DROP INDEX %s ON %s", quoteGatewayDDLIdent(indexName), quoteGatewayDDLIdent(table))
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
	byGroup := make(map[raftmember.GroupKey]gatewaySchemaDDLGate, len(gates))
	for _, gate := range gates {
		byGroup[gate.route.Group] = gate
	}
	builds := make([]gateway.SchemaDDLReplicaBuild, 0, len(gates)*gateway.ServingReplicaCount)
	for _, descriptor := range descriptors {
		gate, changed := byGroup[descriptor.Group]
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
func (r *gatewaySchemaDDLRuntime) DropTable(ctx context.Context, table string, ifExists bool) (resultErr error) {
	if r == nil || ctx == nil || table == "" {
		return gateway.ErrSchemaRollout
	}
	ctx, err := serviceauthz.WithAuthority(ctx, r.principal)
	if err != nil {
		return err
	}
	snap, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	if placement, ok := snap.Placement(table); ok {
		job, err := r.jobs.enter(ctx, placement.Distribution)
		if err != nil {
			return err
		}
		defer job.leave()
	}
	lane, err := r.enterPublication(ctx)
	if err != nil {
		return err
	}
	defer lane.leave()
	if err = gateway.SealSchemaJob(ctx); err != nil {
		return err
	}
	return r.dropTable(ctx, table, ifExists)
}
func (r *gatewaySchemaDDLRuntime) dropTable(ctx context.Context, table string, ifExists bool) (resultErr error) {
	current, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	placement, found := current.Placement(table)
	if !found {
		if pendingTable, _, pending := current.PendingProvisionedTableRetirement(); pending && pendingTable == table {
			if err := retryGatewayTableDropAfterCommit(ctx, true, r.refresh); err != nil {
				if r.refresh == nil {
					return fmt.Errorf("%w: refresh live control directory after pending table retirement %q is unavailable", gateway.ErrSchemaRollout, table)
				}
				return fmt.Errorf("refresh live control directory after pending table retirement retry: %w", err)
			}
			return nil
		}
		if ifExists {
			if r.refresh != nil {
				if err := r.refresh(ctx); err != nil {
					return fmt.Errorf("refresh live control directory after IF EXISTS table retirement retry: %w", err)
				}
			}
			return nil
		}
		return fmt.Errorf("%w: %s", sqldriver.ErrTableNotFound, table)
	}
	operation, err := gatewayTableDropOperation(current, table)
	if err != nil {
		return err
	}
	gates := make([]gatewaySchemaDDLGate, 0, 1)
	committed := false
	released := false
	releaseGates := func(releaseCtx context.Context) error {
		if released {
			return nil
		}
		released = true
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(releaseCtx), 30*time.Second)
		defer cancel()
		var releaseErr error
		for index := len(gates) - 1; index >= 0; index-- {
			releaseErr = errors.Join(releaseErr, r.releaseGate(releaseCtx, operation, gates[index], current))
		}
		return releaseErr
	}
	defer func() {
		if committed {
			return
		}
		resultErr = errors.Join(resultErr, releaseGates(ctx))
	}()
	for _, descriptor := range current.ReplicatedShardDescriptors() {
		if descriptor.Distribution != placement.Distribution {
			continue
		}
		var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
		route, ok := current.ResolveReplicatedRoute(descriptor.Distribution, descriptor.Shard, replicas[:0])
		if !ok || route.Group != descriptor.Group {
			return gateway.ErrReplicatedRoute
		}
		gate, acquireErr := r.acquireGate(ctx, operation, route)
		if acquireErr != nil {
			return acquireErr
		}
		gates = append(gates, gate)
	}
	if len(gates) == 0 {
		return gateway.ErrReplicatedRoute
	}
	retire := func(retireCtx context.Context) (bool, error) {
		if retireErr := r.authority.RetireProvisionedTable(retireCtx, table, operation); retireErr != nil {
			// RetireProvisionedTable can report an outcome-unknown catalog write
			// after the RF3 head has already committed. Preserve the old route
			// gates whenever the durable witness proves that this exact operation
			// owns the committed removal; the next IF EXISTS/recovery pass will
			// retry publication from that witness.
			if observed, readErr := r.authority.Read(retireCtx); readErr == nil {
				pendingTable, pendingOperation, pending := observed.PendingProvisionedTableRetirement()
				if pending && pendingTable == table && pendingOperation == operation {
					committed = true
					return true, retireErr
				}
			}
			return false, retireErr
		}
		// The durable catalog retirement is the commit point. Once it succeeds,
		// publication is a retryable postcommit barrier and the old route gates
		// must remain fenced until the exact current cut is installed.
		committed = true
		return true, nil
	}
	publish := func(publishCtx context.Context) error {
		if refreshErr := r.refresh(publishCtx); refreshErr != nil {
			return fmt.Errorf("refresh live control directory after table retirement: %w", refreshErr)
		}
		return nil
	}
	if err = completeGatewayTableDropPostCommit(ctx, retire, publish, releaseGates); err != nil {
		return err
	}
	return nil
}

func (r *gatewaySchemaDDLRuntime) discardShadows(ctx context.Context, token string) error {
	if len(token) <= 64 {
		return gateway.ErrSchemaRollout
	}
	var operation [32]byte
	if _, err := hex.Decode(operation[:], []byte(token[:64])); err != nil {
		return err
	}
	ctx, err := serviceauthz.WithAuthority(ctx, r.principal)
	if err != nil {
		return err
	}
	head, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	p, ok := head.Placement(token[64:])
	if !ok {
		return gateway.ErrSchemaRolloutConflict
	}
	count := 0
	var result error
	for _, descriptor := range head.ReplicatedShardDescriptors() {
		if descriptor.Distribution != p.Distribution {
			continue
		}
		req := schemainstall.BuildRequest{Operation: operation, Group: descriptor.Group,
			AllocationGeneration: descriptor.AllocationGeneration, FromSchemaGeneration: descriptor.Command.SchemaGeneration,
			FromRelationManifestDigest: descriptor.Command.RelationManifestDigest}
		for _, replica := range descriptor.Replicas {
			count++
			if err := r.client.DiscardShadow(ctx, replica.Node, req); err != nil {
				result = errors.Join(result, fmt.Errorf("member %d: %w", replica.Member, err))
			}
		}
	}
	if count == 0 {
		return gateway.ErrSchemaRollout
	}
	return result
}

// settleSealedShadow settles the shadow of a job that sealed and then ended
// before its change took effect. The durable schema operation record decides:
//
//   - Complete: activation consumed the shadow; the change took effect.
//   - Planned or Running: the rollout passed its point of no return; it is
//     resumed to completion from its plan.
//   - Cancelled, or no record: nothing was activated. If no replica has
//     built its target at the drained cut, the shadow is discarded. A built
//     target cannot be discarded (the replica refuses), so the rollout is
//     resumed exactly as the next DDL of the same plan would resume it.
//
// committed reports whether the change took effect.
func (r *gatewaySchemaDDLRuntime) settleSealedShadow(ctx context.Context, token, plan string) (committed bool, err error) {
	if len(token) <= 64 {
		return false, gateway.ErrSchemaRollout
	}
	var operation [32]byte
	if _, err := hex.Decode(operation[:], []byte(token[:64])); err != nil {
		return false, err
	}
	ctx, err = serviceauthz.WithAuthority(ctx, r.principal)
	if err != nil {
		return false, err
	}
	resume := func() (bool, error) {
		if plan == "" {
			return false, fmt.Errorf("resume sealed schema operation %x without its plan: %w", operation, gateway.ErrSchemaRolloutConflict)
		}
		return true, r.Execute(ctx, plan)
	}
	record, readErr := r.authority.ReadOperation(ctx, operation)
	switch {
	case readErr != nil && !errors.Is(readErr, gateway.ErrReplicatedOperationMissing):
		return false, fmt.Errorf("read sealed schema operation %x: %w", operation, readErr)
	case readErr == nil && record.Kind == gateway.ReplicatedOperationSchema &&
		record.State == gateway.ReplicatedOperationComplete:
		return true, nil
	case readErr == nil && record.Kind == gateway.ReplicatedOperationSchema &&
		(record.State == gateway.ReplicatedOperationPlanned || record.State == gateway.ReplicatedOperationRunning):
		return resume()
	}
	head, err := r.authority.Read(ctx)
	if err != nil {
		return false, err
	}
	placement, ok := head.Placement(token[64:])
	if !ok {
		return false, gateway.ErrSchemaRolloutConflict
	}
	for _, descriptor := range head.ReplicatedShardDescriptors() {
		if descriptor.Distribution != placement.Distribution {
			continue
		}
		for _, replica := range descriptor.Replicas {
			_, _, _, _, buildErr := r.resumeBuild(ctx, replica.Node, operation, descriptor.Group)
			if buildErr == nil {
				return resume()
			}
			if !errors.Is(buildErr, schemainstall.ErrMissing) {
				return false, fmt.Errorf("observe sealed schema build member %d: %w", replica.Member, buildErr)
			}
		}
	}
	// The rollout is rolled back: no drain it began may outlive it. A drain
	// still pending behind a held transaction when its statement ended
	// becomes active once that transaction settles, and would refuse every
	// later DDL of the table.
	var releaseErr error
	for _, descriptor := range head.ReplicatedShardDescriptors() {
		if descriptor.Distribution == placement.Distribution {
			releaseErr = errors.Join(releaseErr, r.releaseAbandonedDrain(ctx, operation, descriptor.Group))
		}
	}
	if releaseErr != nil {
		return false, fmt.Errorf("release sealed schema drains: %w", releaseErr)
	}
	return false, r.discardShadows(ctx, token)
}

// resumeSchemaJob checks the exact source generation and canonical plan before
// re-entering the idempotent shadow builder on another gateway.
func (r *gatewaySchemaDDLRuntime) resumeSchemaJob(ctx context.Context, rec dbjob.Record) error {
	snap, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	table, err := gateway.ResolveReplicatedSchemaDDLTable(snap, rec.Plan)
	if err != nil || table == "" {
		return gateway.ErrSchemaRolloutConflict
	}
	operation, err := gatewaySchemaDDLOperation(snap, table, rec.Plan)
	if err != nil || rec.Checkpoint != hex.EncodeToString(operation[:])+table {
		return gateway.ErrSchemaRolloutConflict
	}
	return r.Execute(ctx, rec.Plan)
}
