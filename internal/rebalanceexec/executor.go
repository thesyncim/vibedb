// Package rebalanceexec composes the evidence-driven replica-move controller
// with gateway and shard-control capabilities without introducing an import
// cycle between gateway and internal/rebalance.
package rebalanceexec

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rebalance"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
	"github.com/thesyncim/vibedb/shardservice"
)

var (
	ErrExecutorConfig   = errors.New("rebalanceexec: invalid replica move executor configuration")
	ErrExecutionFence   = errors.New("rebalanceexec: replica move execution fence conflicts")
	ErrGrantUnavailable = errors.New("rebalanceexec: certified membership grant unavailable")
)

// MoveRoute is one exact controller routing cut. The resolver may retain the
// source and enrolled-target descriptors across catalog publication; ordinary
// data routing must never use those retained control-only endpoints.
type MoveRoute struct {
	Catalog        *gateway.Snapshot
	Membership     gateway.ReplicatedMembershipRoute
	Retiring       gateway.ReplicatedEndpoint
	SnapshotSource gateway.ReplicatedEndpoint
	Target         gateway.ReplicatedEndpoint
	Command        raftservice.CommandFence
}

// MoveRouteResolver supplies the current control-only route for one exact
// operation/action proof. It is the future command wiring boundary for catalog
// history and endpoint enrollment; it grants no membership authority itself.
type MoveRouteResolver interface {
	ResolveReplicaMove(
		context.Context,
		rebalance.OperationID,
		*rebalance.Plan,
		rebalance.ReplicatedMoveExecution,
	) (MoveRoute, error)
}

// MembershipClient is implemented by gateway.ReplicatedExecutor.
type MembershipClient interface {
	ApplyMembership(
		context.Context,
		gateway.ReplicatedMembershipRoute,
		shardservice.ReplicatedMembershipRequest,
	) (gateway.ReplicatedMembershipResult, error)
}

// SnapshotExportRequest binds source preparation/export to the exact journaled
// operation and action proof. The source returns a fixed-width descriptor for
// an already-published artifact; exact retries resume its durable cursor.
type SnapshotExportRequest = snapshottransfer.SourceControlRequest

// SnapshotSource prepares and exports one pinned learner snapshot.
type SnapshotSource interface {
	PrepareReplicaMoveSnapshot(
		context.Context, SnapshotExportRequest,
	) (snapshottransfer.Descriptor, error)
	ReleaseReplicaMoveSnapshot(
		context.Context, SnapshotExportRequest, snapshottransfer.Descriptor,
	) error
}

// SnapshotBootstrapClient is implemented by snapshottransfer.BootstrapControlClient.
type SnapshotBootstrapClient interface {
	Execute(
		context.Context,
		rafttransport.NodeID,
		snapshottransfer.BootstrapRequest,
	) (snapshottransfer.BootstrapRecord, error)
}

// MoveAwaiter performs a bounded wait/poll for non-mutating reconcile actions.
// Observation is still the authority: nil only means the wait completed, and
// the controller re-observes before deriving another action.
type MoveAwaiter interface {
	AwaitReplicaMove(
		context.Context,
		rebalance.OperationID,
		*rebalance.Plan,
		rebalance.ReplicatedMoveExecution,
	) error
}

// OwnershipProposer persists the exact ownership transition on the shard Raft
// group. Nil means admission is durable; outcome-unknown must be returned so
// the controller resolves it from the next observation.
type OwnershipProposer interface {
	ProposeReplicaMoveOwnership(
		context.Context,
		rebalance.OperationID,
		[32]byte,
		gateway.ReplicatedMembershipRoute,
		[]byte,
	) error
}

// CatalogAuthority is the exact gateway catalog-Raft surface used for final
// roster publication and pending-command settlement.
type CatalogAuthority interface {
	PublishReplicaReplacement(
		context.Context, uint64, *gateway.Snapshot, membershipgrant.Grant,
	) error
	PublishReplicaReplacementPostRemove(
		context.Context, uint64, *gateway.Snapshot, membershipgrant.Grant, uint64,
	) error
	FinalizeReplicaReplacement(context.Context, membershipgrant.Grant) error
	RetryPending(context.Context) error
	Read(context.Context) (*gateway.Snapshot, error)
}

// CatalogDrainCertifier returns authority only after every gateway incarnation
// in the exact cluster roster has drained the requested catalog cut.
type CatalogDrainCertifier interface {
	CertifyClusterCatalogDrain(
		context.Context,
		gateway.ClusterCatalogDrainRequest,
	) (gateway.ClusterCatalogDrainCertificate, error)
}

type SourceRetirementRequest struct {
	Survivors            []gateway.ReplicatedEndpoint
	Operation            [32]byte
	Step                 [32]byte
	Group                raftmember.GroupKey
	AllocationGeneration uint64
	Command              raftservice.CommandFence
	Source               gateway.ReplicatedEndpoint
	Target               gateway.ReplicatedEndpoint
	Term                 uint64
}

type SourceRetirer interface {
	RetireReplicaSource(context.Context, SourceRetirementRequest) error
}

type Options struct {
	Directory  MoveDirectory
	Observer   rebalance.ReplicatedMoveObserver
	Routes     MoveRouteResolver
	Grants     membershipgrant.Source
	Membership MembershipClient
	Snapshots  SnapshotSource
	Bootstrap  SnapshotBootstrapClient
	Awaiter    MoveAwaiter
	Ownership  OwnershipProposer
	Catalog    CatalogAuthority
	Drainer    CatalogDrainCertifier
	Retirer    SourceRetirer
}

// Executor is the concrete action composition consumed by
// rebalance.ExecuteReplicatedMoveStep. Every dependency is a narrow existing
// authority or a command-wiring seam; no action is authorized by process-local
// progress.
type Executor struct{ options Options }

func New(options Options) (*Executor, error) {
	if options.Routes == nil || options.Grants == nil || options.Membership == nil ||
		options.Snapshots == nil || options.Bootstrap == nil || options.Awaiter == nil ||
		options.Ownership == nil || options.Catalog == nil || options.Drainer == nil ||
		options.Retirer == nil {
		return nil, ErrExecutorConfig
	}
	return &Executor{options: options}, nil
}

func (executor *Executor) ExecuteReplicaMove(
	ctx context.Context,
	operation rebalance.OperationID,
	plan *rebalance.Plan,
	execution rebalance.ReplicatedMoveExecution,
) error {
	if executor == nil || ctx == nil || plan == nil || operation == (rebalance.OperationID{}) ||
		plan.OperationID() != operation || execution.Proof == ([32]byte{}) ||
		execution.Action.Kind < rebalance.ActionAwaitLeader ||
		execution.Action.Kind >= rebalance.ActionComplete ||
		execution.PublicationApplied == 0 || execution.PublicationReplicaSet == 0 ||
		!validExecutionAction(plan, execution) {
		return ErrExecutionFence
	}
	if key, owned := plan.TransitionKey(); owned && execution.Action.Kind == rebalance.ActionAddLearner {
		owner, ok := executor.options.Catalog.(gateway.DistributionTransitionOwner)
		if !ok {
			return ErrExecutionFence
		}
		if _, err := executor.acquireTransitionOwner(ctx, owner, key); err != nil {
			return err
		}
	}
	switch execution.Action.Kind {
	case rebalance.ActionAwaitLeader, rebalance.ActionAwaitSnapshotInstall,
		rebalance.ActionAwaitCatchUp:
		return executor.options.Awaiter.AwaitReplicaMove(ctx, operation, plan, execution)
	case rebalance.ActionAddLearner, rebalance.ActionPromoteVoter,
		rebalance.ActionTransferLeader, rebalance.ActionRemoveSource:
		return executor.executeMembership(ctx, operation, plan, execution)
	case rebalance.ActionCreateSnapshotBase:
		return executor.executeSnapshot(ctx, operation, plan, execution)
	case rebalance.ActionAdvanceOwnership:
		return executor.executeOwnership(ctx, operation, plan, execution)
	case rebalance.ActionPublishCatalog:
		return executor.executeCatalog(ctx, operation, plan, execution)
	case rebalance.ActionRefreshCatalogFence:
		return executor.executeCatalogRefresh(ctx, operation, plan, execution)
	case rebalance.ActionAwaitCatalogDrain:
		return executor.executeCatalogDrain(ctx, operation, execution)
	case rebalance.ActionRetireSource:
		return executor.executeRetirement(ctx, operation, plan, execution)
	default:
		return ErrExecutionFence
	}
}

func (executor *Executor) executeCatalogDrain(
	ctx context.Context,
	operation rebalance.OperationID,
	execution rebalance.ReplicatedMoveExecution,
) error {
	snapshot, err := executor.options.Catalog.Read(ctx)
	if err != nil || snapshot == nil ||
		snapshot.Generation() != execution.Action.CatalogGeneration {
		return errors.Join(err, ErrExecutionFence)
	}
	digest, err := gateway.CatalogSnapshotDigest(snapshot)
	if err != nil {
		return errors.Join(err, ErrExecutionFence)
	}
	request := gateway.ClusterCatalogDrainRequest{
		Operation: [32]byte(operation), Step: execution.Proof,
		Generation: snapshot.Generation(), CatalogDigest: digest,
	}
	certificate, err := executor.options.Drainer.CertifyClusterCatalogDrain(ctx, request)
	if err != nil || !certificate.ValidFor(request) {
		return errors.Join(err, ErrExecutionFence)
	}
	return nil
}

func (executor *Executor) executeMembership(
	ctx context.Context,
	operation rebalance.OperationID,
	plan *rebalance.Plan,
	execution rebalance.ReplicatedMoveExecution,
) error {
	grant, found, err := executor.options.Grants.ReadMembershipGrant(ctx, plan.Group())
	if err != nil || !found {
		return errors.Join(err, ErrGrantUnavailable)
	}
	if err = ValidateMembershipGrant(plan, grant); err != nil {
		return fmt.Errorf("membership grant does not match move: grant generation=%d source=%d target=%d, move generation=%d source=%d target=%d: %w",
			grant.CatalogGeneration, grant.SourceMember, grant.TargetMember,
			plan.CatalogGeneration(), plan.RetiringMember(), plan.TargetMember(), err)
	}
	cut, err := executor.resolve(ctx, operation, plan, execution)
	if err != nil {
		return fmt.Errorf("resolve membership move route: %w", err)
	}
	if [16]byte(cut.Target.Node) != grant.TargetNode {
		return fmt.Errorf("membership target node differs from grant: route=%x grant=%x: %w", cut.Target.Node, grant.TargetNode, ErrExecutionFence)
	}
	cut.Membership.Serving.Command.ReplicaSetVersion = execution.PublicationReplicaSet
	kind := raftservice.MembershipAddLearner
	switch execution.Action.Kind {
	case rebalance.ActionAddLearner:
		kind = raftservice.MembershipAddLearner
	case rebalance.ActionPromoteVoter:
		kind = raftservice.MembershipPromoteVoter
	case rebalance.ActionTransferLeader:
		kind = raftservice.MembershipTransferLeader
	case rebalance.ActionRemoveSource:
		kind = raftservice.MembershipRemoveVoter
	}
	request := shardservice.ReplicatedMembershipRequest{
		Kind: kind, TransitionID: grant.TransitionID, MetadataEpoch: grant.MetadataEpoch,
		CatalogGeneration:         grant.CatalogGeneration,
		ExpectedReplicaSetVersion: execution.PublicationReplicaSet,
		SourceMember:              plan.RetiringMember(), TargetMember: plan.TargetMember(),
	}
	_, err = executor.options.Membership.ApplyMembership(ctx, cut.Membership, request)
	return err
}

func (executor *Executor) executeSnapshot(
	ctx context.Context,
	operation rebalance.OperationID,
	plan *rebalance.Plan,
	execution rebalance.ReplicatedMoveExecution,
) error {
	cut, err := executor.resolve(ctx, operation, plan, execution)
	if err != nil || cut.Target.Node == ([16]byte{}) || cut.Target.StoreID == ([16]byte{}) ||
		cut.Target.NodeIncarnation == 0 {
		return errors.Join(err, ErrExecutionFence)
	}
	sourceRequest := SnapshotExportRequest{
		Operation: [32]byte(operation), Step: execution.Proof, Group: plan.Group(),
		SourceMember: plan.SnapshotSourceMember(), TargetMember: plan.TargetMember(),
		TargetStore: cut.Target.StoreID, TargetIncarnation: cut.Target.NodeIncarnation,
		ReplicaSetVersion: execution.PublicationReplicaSet,
		SourceNode:        cut.SnapshotSource.Node,
	}
	descriptor, err := executor.options.Snapshots.PrepareReplicaMoveSnapshot(ctx, sourceRequest)
	if err != nil {
		return fmt.Errorf("rebalanceexec: prepare snapshot: %w", err)
	}
	if !descriptor.Valid() || descriptor.Group != plan.Group() ||
		descriptor.SourceMember != plan.SnapshotSourceMember() ||
		descriptor.TargetMember != plan.TargetMember() ||
		descriptor.TargetStore != cut.Target.StoreID ||
		descriptor.TargetIncarnation != cut.Target.NodeIncarnation ||
		descriptor.ReplicaSetVersion != execution.PublicationReplicaSet {
		return ErrExecutionFence
	}
	record, err := executor.options.Bootstrap.Execute(ctx, cut.Target.Node,
		snapshottransfer.BootstrapRequest{
			Operation: [32]byte(operation), Step: execution.Proof, Descriptor: descriptor,
		})
	if err != nil {
		return fmt.Errorf("rebalanceexec: bootstrap snapshot: %w", err)
	}
	if record.State != snapshottransfer.BootstrapComplete ||
		record.Request.Operation != [32]byte(operation) ||
		record.Request.Step != execution.Proof || record.Request.Descriptor != descriptor {
		return ErrExecutionFence
	}
	if err := executor.options.Snapshots.ReleaseReplicaMoveSnapshot(ctx, sourceRequest, descriptor); err != nil {
		return fmt.Errorf("rebalanceexec: release snapshot: %w", err)
	}
	return nil
}

func (executor *Executor) executeOwnership(
	ctx context.Context,
	operation rebalance.OperationID,
	plan *rebalance.Plan,
	execution rebalance.ReplicatedMoveExecution,
) error {
	cut, err := executor.resolve(ctx, operation, plan, execution)
	if err != nil {
		return err
	}
	command, err := plan.OwnershipCommand(execution.PublicationReplicaSet)
	if err != nil {
		return err
	}
	cut.Membership.Serving.Command.ReplicaSetVersion = execution.PublicationReplicaSet
	return executor.options.Ownership.ProposeReplicaMoveOwnership(
		ctx, operation, execution.Proof, cut.Membership, command,
	)
}

func (executor *Executor) executeCatalog(
	ctx context.Context,
	operation rebalance.OperationID,
	plan *rebalance.Plan,
	execution rebalance.ReplicatedMoveExecution,
) error {
	if handled, err := executor.executeCatalogSet(ctx, operation, plan, false); handled {
		return err
	}
	grant, found, err := executor.options.Grants.ReadMembershipGrant(ctx, plan.Group())
	if err != nil || !found {
		return errors.Join(err, ErrGrantUnavailable)
	}
	if err = ValidateMembershipGrant(plan, grant); err != nil {
		return err
	}
	cut, err := executor.resolve(ctx, operation, plan, execution)
	if err != nil || [16]byte(cut.Target.Node) != grant.TargetNode || cut.Catalog == nil ||
		cut.Command.ReplicaSetVersion != execution.PublicationReplicaSet ||
		cut.Command.OwnershipEpoch == 0 || !cut.Command.Valid() {
		return errors.Join(err, ErrExecutionFence)
	}
	if plan.TransitionRequired(cut.Catalog) {
		return executor.executeReceiptPublication(ctx, operation, plan, execution, cut, gateway.TransitionPhasePreRemove)
	}
	target := gateway.ReplicatedReplicaDescriptor{
		Member: cut.Target.Member, Node: cut.Target.Node, StoreID: cut.Target.StoreID,
		NodeIncarnation: cut.Target.NodeIncarnation,
		Endpoint:        distribution.EndpointID(cut.Target.Endpoint),
		NativeEndpoint:  distribution.EndpointID(cut.Target.NativeEndpoint),
		ControlEndpoint: distribution.EndpointID(cut.Target.ControlEndpoint),
	}
	next, err := gateway.BuildReplicaReplacementTransition(
		cut.Catalog, plan.TargetManifest(), plan.NextCatalogGeneration(),
		grant, target, cut.Command,
	)
	if err != nil {
		return replicaReplacementTransitionError(plan, cut, grant, err)
	}
	err = executor.options.Catalog.PublishReplicaReplacement(
		ctx, plan.CatalogGeneration(), next, grant,
	)
	if !errors.Is(err, gateway.ErrReplicatedCatalogPending) {
		return err
	}
	if err = executor.options.Catalog.RetryPending(ctx); err != nil {
		return err
	}
	settled, err := executor.options.Catalog.Read(ctx)
	if err != nil || settled.Generation() != next.Generation() {
		return errors.Join(err, ErrExecutionFence)
	}
	return nil
}

// replicaReplacementTransitionError adds the exact catalog and Raft fence
// evidence needed to diagnose a rejected certified cut. This formatting is
// deliberately confined to the error path; the successful publication path
// does not enumerate descriptors or allocate diagnostic strings.
func replicaReplacementTransitionError(
	plan *rebalance.Plan,
	cut MoveRoute,
	grant membershipgrant.Grant,
	cause error,
) error {
	var old raftservice.CommandFence
	request := plan.Request()
	if cut.Catalog != nil && plan != nil {
		for _, descriptor := range cut.Catalog.ReplicatedShardDescriptors() {
			if descriptor.Group == plan.Group() && descriptor.Distribution == request.Distribution &&
				descriptor.Shard == request.Shard {
				old = descriptor.Command
				break
			}
		}
	}
	targetManifest := plan.TargetManifest()
	version := distribution.RoutingVersion(0)
	var leaders []distribution.EndpointID
	if targetManifest != nil {
		version = targetManifest.Version()
		for shardOrdinal := 0; shardOrdinal < targetManifest.ShardCount(); shardOrdinal++ {
			metadata, ok := targetManifest.ShardMetadataAt(shardOrdinal)
			if !ok || metadata.ID != request.Shard {
				continue
			}
			leaders = make([]distribution.EndpointID, 0, metadata.LeaderCount)
			for leaderOrdinal := 0; leaderOrdinal < metadata.LeaderCount; leaderOrdinal++ {
				if leader, found := targetManifest.ShardLeaderAt(shardOrdinal, leaderOrdinal); found {
					leaders = append(leaders, leader)
				}
			}
			break
		}
	}
	return fmt.Errorf(
		"build certified replica replacement: %w (group=%x grant-initial-rs=%d old-command=[rs=%d policy=%d protection=%d owner=%d schema=%d route=%d route-generation=%d] observed-command=[rs=%d policy=%d protection=%d owner=%d schema=%d route=%d route-generation=%d] target-manifest-version=%d leaders=%q)",
		cause, grant.Group.GroupID, grant.InitialReplicaSetVersion,
		old.ReplicaSetVersion, old.ActivePolicyGeneration, old.ProtectionEpoch,
		old.OwnershipEpoch, old.SchemaGeneration, old.RoutingVersion, old.RouteGeneration,
		cut.Command.ReplicaSetVersion, cut.Command.ActivePolicyGeneration, cut.Command.ProtectionEpoch,
		cut.Command.OwnershipEpoch, cut.Command.SchemaGeneration, cut.Command.RoutingVersion, cut.Command.RouteGeneration,
		version, leaders,
	)
}

func (executor *Executor) executeCatalogRefresh(
	ctx context.Context,
	operation rebalance.OperationID,
	plan *rebalance.Plan,
	execution rebalance.ReplicatedMoveExecution,
) error {
	if handled, err := executor.executeCatalogSet(ctx, operation, plan, true); handled {
		return err
	}
	grant, found, err := executor.options.Grants.ReadMembershipGrant(ctx, plan.Group())
	if err != nil || !found {
		return errors.Join(err, ErrGrantUnavailable)
	}
	if err = ValidateMembershipGrant(plan, grant); err != nil {
		return err
	}
	cut, err := executor.resolve(ctx, operation, plan, execution)
	if err != nil || cut.Catalog == nil ||
		cut.Command.ReplicaSetVersion != execution.Action.ReplicaSetVersion ||
		cut.Command.ReplicaSetVersion != execution.PublicationReplicaSet ||
		!cut.Command.Valid() {
		return errors.Join(err, ErrExecutionFence)
	}
	if plan.TransitionRequired(cut.Catalog) {
		return executor.executeReceiptPublication(ctx, operation, plan, execution, cut, gateway.TransitionPhasePostRemove)
	}
	next, err := gateway.BuildReplicaReplacementPostRemoveTransition(
		cut.Catalog, plan.PostRemoveCatalogGeneration(), grant,
		execution.Action.ReplicaSetVersion,
	)
	if err != nil {
		return err
	}
	err = executor.options.Catalog.PublishReplicaReplacementPostRemove(
		ctx, plan.NextCatalogGeneration(), next, grant,
		execution.Action.ReplicaSetVersion,
	)
	if errors.Is(err, gateway.ErrReplicatedCatalogPending) {
		if err = executor.options.Catalog.RetryPending(ctx); err != nil {
			return err
		}
	}
	if err != nil {
		return err
	}
	settled, err := executor.options.Catalog.Read(ctx)
	if err != nil || settled.Generation() != plan.PostRemoveCatalogGeneration() {
		return errors.Join(err, ErrExecutionFence)
	}
	return nil
}

func (executor *Executor) executeReceiptPublication(
	ctx context.Context,
	operation rebalance.OperationID,
	plan *rebalance.Plan,
	execution rebalance.ReplicatedMoveExecution,
	cut MoveRoute,
	phase gateway.TransitionPhase,
) error {
	publisher, ok := executor.options.Catalog.(gateway.GroupTransitionPublisher)
	if !ok {
		return ErrExecutionFence
	}
	owner, ok := executor.options.Catalog.(gateway.DistributionTransitionOwner)
	if !ok {
		return ErrExecutionFence
	}
	intent, ok := plan.TransitionIntent()
	if !ok || intent.Key.OperationID != [32]byte(operation) {
		return ErrExecutionFence
	}
	lease, err := executor.acquireTransitionOwner(ctx, owner, intent.Key)
	if err != nil || !lease.Valid() || lease.Distribution != intent.Key.Distribution || lease.OperationID != intent.Key.OperationID {
		return errors.Join(err, ErrExecutionFence)
	}
	target := gateway.ReplicatedReplicaDescriptor{
		Member: cut.Target.Member, Node: cut.Target.Node, StoreID: cut.Target.StoreID,
		NodeIncarnation: cut.Target.NodeIncarnation,
		Endpoint:        distribution.EndpointID(cut.Target.Endpoint),
		NativeEndpoint:  distribution.EndpointID(cut.Target.NativeEndpoint),
		ControlEndpoint: distribution.EndpointID(cut.Target.ControlEndpoint),
	}
	if !target.ValidForTransition() {
		return ErrExecutionFence
	}
	next, err := plan.CatalogSnapshotAtHead(cut.Catalog, phase, target, cut.Command)
	if err != nil || next == nil {
		return errors.Join(err, ErrExecutionFence)
	}
	if next.Generation() != execution.Action.CatalogGeneration {
		// Another publication advanced the head after Reconcile derived this
		// generation: the publication lost its compare-and-set.
		return errors.Join(ErrExecutionFence, gateway.ErrReplicatedCatalogConflict)
	}
	receipt, err := publisher.PublishGroupTransition(ctx, lease, intent, phase, next, execution.TransitionReceiptDigest)
	if errors.Is(err, gateway.ErrReplicatedCatalogPending) {
		if err = executor.options.Catalog.RetryPending(ctx); err != nil {
			return err
		}
		receipt, err = publisher.PublishGroupTransition(ctx, lease, intent, phase, next, execution.TransitionReceiptDigest)
	}
	if err != nil {
		return err
	}
	if !receipt.Valid() || receipt.Key != intent.Key || receipt.Phase != phase ||
		receipt.CommittedHeadGeneration != next.Generation() ||
		receipt.CommittedDistributionVersion != intent.TargetDistributionVersion {
		return ErrExecutionFence
	}
	descriptor, found := transitionDescriptor(next, intent.Key.Group)
	if !found || receipt.CommittedGroupDigest != gateway.DigestReplicatedShardDescriptor(descriptor) ||
		receipt.CommittedRouteDigest != gateway.DigestRouteFor(next, intent.Key.Distribution, intent.Key.Shard) {
		return ErrExecutionFence
	}
	return nil
}

func transitionDescriptor(snapshot *gateway.Snapshot, group raftmember.GroupKey) (gateway.ReplicatedShardDescriptor, bool) {
	for _, descriptor := range snapshot.ReplicatedShardDescriptors() {
		if descriptor.Group == group {
			return descriptor, true
		}
	}
	return gateway.ReplicatedShardDescriptor{}, false
}

func (executor *Executor) executeRetirement(
	ctx context.Context,
	operation rebalance.OperationID,
	plan *rebalance.Plan,
	execution rebalance.ReplicatedMoveExecution,
) error {
	grant, found, err := executor.options.Grants.ReadMembershipGrant(ctx, plan.Group())
	if err != nil {
		return err
	}
	if found {
		if err = ValidateMembershipGrant(plan, grant); err != nil {
			return err
		}
	}
	cut, err := executor.resolve(ctx, operation, plan, execution)
	if err != nil || !exactRetiringReplica(cut.Retiring, plan.RetiringReplica()) ||
		cut.Target.Member != plan.TargetMember() || execution.LeaderTerm == 0 {
		return errors.Join(err, ErrExecutionFence)
	}
	// A scheduler-authorized failed-replica replacement cannot require an RPC
	// acknowledgement from the replica whose quorum-certified absence caused
	// the operation. By this action the source is already absent from Raft,
	// both catalog generations have drained, and the target publication is
	// applied; the retirement RPC only accelerates local cleanup. Proactive
	// moves retain the stricter graceful-retirement acknowledgement.
	_, _, failedReplacement := plan.FailedReplicaAuthorizationDigests()
	if !failedReplacement {
		err = executor.options.Retirer.RetireReplicaSource(ctx, SourceRetirementRequest{
			Operation: [32]byte(operation), Step: execution.Proof, Group: plan.Group(),
			AllocationGeneration: cut.Membership.Serving.AllocationGeneration,
			Command:              cut.Command,
			Source:               cut.Retiring, Target: cut.Target, Term: execution.LeaderTerm,
			Survivors: cut.Membership.Serving.Replicas,
		})
		if err != nil {
			return err
		}
	}
	if !found {
		if _, owned := plan.TransitionKey(); owned {
			return executor.releaseReceiptOwner(ctx, plan)
		}
		return nil
	}
	err = executor.options.Catalog.FinalizeReplicaReplacement(ctx, grant)
	if errors.Is(err, gateway.ErrReplicatedCatalogPending) {
		if err = executor.options.Catalog.RetryPending(ctx); err != nil {
			return err
		}
	}
	if err != nil {
		return err
	}
	_, stillPresent, err := executor.options.Grants.ReadMembershipGrant(ctx, plan.Group())
	if err != nil || stillPresent {
		return errors.Join(err, ErrExecutionFence)
	}
	if plan.TransitionRequired(cut.Catalog) {
		if err = executor.releaseReceiptOwner(ctx, plan); err != nil {
			return err
		}
	}
	return nil
}

func (executor *Executor) releaseReceiptOwner(ctx context.Context, plan *rebalance.Plan) error {
	owner, ownerOK := executor.options.Catalog.(gateway.DistributionTransitionOwner)
	reader, readerOK := executor.options.Catalog.(gateway.GroupTransitionReceiptReader)
	if !ownerOK || !readerOK {
		return ErrExecutionFence
	}
	key, ok := plan.TransitionKey()
	if !ok {
		return ErrExecutionFence
	}
	receipt, found, err := reader.ReadGroupPublicationReceipt(ctx, key)
	if err != nil || !found || !receipt.Valid() || receipt.Key != key {
		return errors.Join(err, ErrExecutionFence)
	}
	if releaser, ok := executor.options.Catalog.(interface {
		ReleaseCompletedDistributionTransition(context.Context, gateway.GroupPublicationReceipt) error
	}); ok {
		err := releaser.ReleaseCompletedDistributionTransition(ctx, receipt)
		if errors.Is(err, gateway.ErrReplicatedCatalogPending) {
			if err = executor.options.Catalog.RetryPending(ctx); err != nil {
				return err
			}
			err = releaser.ReleaseCompletedDistributionTransition(ctx, receipt)
		}
		return err
	}
	lease, err := executor.acquireTransitionOwner(ctx, owner, key)
	if err != nil || !lease.Valid() {
		return errors.Join(err, ErrExecutionFence)
	}
	if err = owner.ReleaseDistributionTransition(ctx, lease, receipt); err != nil {
		return err
	}
	return nil
}

func (executor *Executor) resolve(
	ctx context.Context,
	operation rebalance.OperationID,
	plan *rebalance.Plan,
	execution rebalance.ReplicatedMoveExecution,
) (MoveRoute, error) {
	cut, err := executor.options.Routes.ResolveReplicaMove(ctx, operation, plan, execution)
	if err != nil || cut.Membership.Serving.Group != plan.Group() ||
		!exactRetiringReplica(cut.Retiring, plan.RetiringReplica()) ||
		cut.SnapshotSource.Member != plan.SnapshotSourceMember() ||
		cut.Target.Member != plan.TargetMember() {
		return MoveRoute{}, fmt.Errorf("move route identity differs: group=%x expected=%x source=%d expected=%d target=%d expected=%d retiring_exact=%t: %w",
			cut.Membership.Serving.Group.GroupID, plan.Group().GroupID,
			cut.SnapshotSource.Member, plan.SnapshotSourceMember(), cut.Target.Member, plan.TargetMember(),
			exactRetiringReplica(cut.Retiring, plan.RetiringReplica()), errors.Join(err, ErrExecutionFence))
	}
	return cut, nil
}

func exactRetiringReplica(endpoint gateway.ReplicatedEndpoint, identity rebalance.ReplicaIdentity) bool {
	return endpoint.Member == identity.Member && endpoint.Node == identity.Node &&
		endpoint.StoreID == identity.StoreID &&
		endpoint.NodeIncarnation == identity.NodeIncarnation &&
		distribution.EndpointID(endpoint.ControlEndpoint) == identity.ControlEndpoint
}

// ValidateMembershipGrant matches a move against an already-authorized durable
// grant. Group provenance survives unrelated catalog publications; detached
// plans without that proof require their exact original head.
func ValidateMembershipGrant(plan *rebalance.Plan, grant membershipgrant.Grant) error {
	if plan == nil || !grant.Valid() || grant.Group != plan.Group() ||
		grant.SourceMember != plan.RetiringMember() || grant.TargetMember != plan.TargetMember() {
		return ErrExecutionFence
	}
	if intent, found := plan.TransitionIntent(); found {
		if !gateway.GroupTransitionMatchesGrant(intent, grant) {
			return ErrExecutionFence
		}
	} else if grant.CatalogGeneration != plan.CatalogGeneration() {
		return ErrExecutionFence
	}
	return nil
}

func validExecutionAction(plan *rebalance.Plan, execution rebalance.ReplicatedMoveExecution) bool {
	action := execution.Action
	if _, owned := plan.TransitionKey(); owned {
		switch action.Kind {
		case rebalance.ActionPublishCatalog, rebalance.ActionAwaitCatalogDrain:
			return action.Member == 0 && action.CatalogGeneration > plan.CatalogGeneration() && action.ReplicaSetVersion == 0
		case rebalance.ActionRefreshCatalogFence:
			return action.Member == 0 && action.CatalogGeneration > plan.CatalogGeneration() && action.ReplicaSetVersion == execution.PublicationReplicaSet
		}
	}
	switch action.Kind {
	case rebalance.ActionAddLearner, rebalance.ActionAwaitSnapshotInstall,
		rebalance.ActionAwaitCatchUp,
		rebalance.ActionPromoteVoter, rebalance.ActionTransferLeader,
		rebalance.ActionAdvanceOwnership:
		return action.Member == plan.TargetMember() && action.CatalogGeneration == 0 &&
			action.ReplicaSetVersion == 0
	case rebalance.ActionCreateSnapshotBase:
		return action.Member == plan.SnapshotSourceMember() && action.CatalogGeneration == 0 &&
			action.ReplicaSetVersion == 0
	case rebalance.ActionRemoveSource, rebalance.ActionRetireSource:
		return action.Member == plan.RetiringMember() && action.CatalogGeneration == 0 &&
			action.ReplicaSetVersion == 0
	case rebalance.ActionAwaitLeader:
		return action.Member == 0 && action.CatalogGeneration == 0 &&
			action.ReplicaSetVersion == 0
	case rebalance.ActionPublishCatalog:
		return action.Member == 0 && action.CatalogGeneration == plan.NextCatalogGeneration() &&
			action.ReplicaSetVersion == 0
	case rebalance.ActionAwaitCatalogDrain:
		return action.Member == 0 &&
			(action.CatalogGeneration == plan.NextCatalogGeneration() ||
				action.CatalogGeneration == plan.PostRemoveCatalogGeneration()) &&
			action.ReplicaSetVersion == 0
	case rebalance.ActionRefreshCatalogFence:
		return action.Member == 0 &&
			action.CatalogGeneration == plan.PostRemoveCatalogGeneration() &&
			action.ReplicaSetVersion == execution.PublicationReplicaSet
	default:
		return false
	}
}

func (executor *Executor) acquireTransitionOwner(ctx context.Context, owner gateway.DistributionTransitionOwner, key gateway.GroupTransitionKey) (gateway.GroupTransitionOwnerLease, error) {
	lease, err := owner.AcquireDistributionTransition(ctx, key)
	if errors.Is(err, gateway.ErrReplicatedCatalogPending) {
		if err = executor.options.Catalog.RetryPending(ctx); err != nil {
			return gateway.GroupTransitionOwnerLease{}, err
		}
		return owner.AcquireDistributionTransition(ctx, key)
	}
	return lease, err
}
