package gatewayruntime

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rebalance"
	"github.com/thesyncim/vibedb/internal/rebalanceexec"
	"github.com/thesyncim/vibedb/internal/replicaaction"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
	"github.com/thesyncim/vibedb/shardservice"
)

var errGatewayReplicaControl = errors.New("vibedb-gateway: invalid replica control configuration")

// gatewayReplicaSnapshotTimeout bounds learner snapshot bootstrap. Generic
// replica-control RPCs, including source-export prepare, stay on the short
// manifest read timeout so a down peer cannot stall health/observe rounds or
// hot-split p99 for minutes.
const gatewayReplicaSnapshotTimeout = 2 * time.Minute

func gatewayReplicaSnapshotDeadline() time.Time {
	return time.Now().Add(gatewayReplicaSnapshotTimeout)
}

// gatewaySnapshotBootstrapContext keeps learner install on the snapshot budget
// even when the replica-move controller inherited a short RPC deadline. Process
// shutdown still cancels the attempt.
func gatewaySnapshotBootstrapContext(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		return nil, func() {}
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), gatewayReplicaSnapshotTimeout)
	stop := context.AfterFunc(parent, func() {
		if errors.Is(context.Cause(parent), context.Canceled) {
			cancel()
		}
	})
	return ctx, func() {
		stop()
		cancel()
	}
}

type gatewaySnapshotBootstrapClient struct {
	inner *snapshottransfer.BootstrapControlClient
}

func (client gatewaySnapshotBootstrapClient) Execute(
	ctx context.Context,
	target rafttransport.NodeID,
	request snapshottransfer.BootstrapRequest,
) (snapshottransfer.BootstrapRecord, error) {
	if client.inner == nil {
		return snapshottransfer.BootstrapRecord{}, snapshottransfer.ErrBootstrapControl
	}
	if ctx == nil {
		return client.inner.Execute(ctx, target, request)
	}
	ctx, cancel := gatewaySnapshotBootstrapContext(ctx)
	defer cancel()
	return client.inner.Execute(ctx, target, request)
}

type gatewayReplicaRemoteClientOptions struct {
	Opener        *gatewayShardControlOpener
	ReadDeadline  rafttransport.DeadlineFunc
	WriteDeadline rafttransport.DeadlineFunc
	Authority     *gateway.ReplicatedCatalogAuthority
	Replicated    *gateway.ReplicatedExecutor
	Routes        rebalanceexec.MoveRouteResolver
	Observer      rebalance.ReplicatedMoveObserver
	Drainer       rebalanceexec.CatalogDrainCertifier
}

// newGatewayReplicaRemoteClients composes every fixed shard-control client in
// one place. Observer, route-history, and cluster-drain authority are supplied
// explicitly because their durable implementations span catalog and gateway
// control services; this constructor never substitutes local process state.
func newGatewayReplicaRemoteClients(
	options gatewayReplicaRemoteClientOptions,
) (gatewayReplicaMoveControls, error) {
	if options.Opener == nil || options.ReadDeadline == nil || options.WriteDeadline == nil ||
		options.Authority == nil || options.Replicated == nil ||
		options.Drainer == nil {
		return gatewayReplicaMoveControls{}, errGatewayReplicaControl
	}
	// Reserve at least half the shared admission budget for move and backup controls.
	healthConnections := cap(options.Opener.slots) / 2
	observations, err := replicacontrol.NewClient(replicacontrol.ClientOptions{
		MaxHealthRoundConnections: healthConnections,
		Opener:                    options.Opener, ReadDeadline: options.ReadDeadline,
		WriteDeadline: options.WriteDeadline,
	})
	if err != nil {
		return gatewayReplicaMoveControls{}, err
	}
	capacity, err := replicacontrol.NewCapacityClient(replicacontrol.ClientOptions{
		Opener: options.Opener, ReadDeadline: options.ReadDeadline,
		WriteDeadline: options.WriteDeadline,
	})
	if err != nil {
		return gatewayReplicaMoveControls{}, err
	}
	if options.Routes == nil {
		options.Routes = gatewayReplicaMoveRouteResolver{catalog: options.Authority, observer: observations}
	}
	if options.Observer == nil {
		options.Observer = gatewayReplicaMoveObserver{authority: options.Authority,
			remote: observations, drainer: options.Drainer}
	}
	actions, err := replicaaction.NewClient(replicaaction.ClientOptions{
		Opener: options.Opener, ReadDeadline: options.ReadDeadline,
		WriteDeadline: options.WriteDeadline,
	})
	if err != nil {
		return gatewayReplicaMoveControls{}, err
	}
	source, err := snapshottransfer.NewSourceControlClient(snapshottransfer.SourceControlClientOptions{
		Opener: options.Opener, ReadDeadline: options.ReadDeadline,
		WriteDeadline: options.WriteDeadline,
	})
	if err != nil {
		return gatewayReplicaMoveControls{}, err
	}
	bootstrap, err := snapshottransfer.NewBootstrapControlClient(snapshottransfer.BootstrapControlClientOptions{
		Opener: options.Opener, ReadDeadline: gatewayReplicaSnapshotDeadline,
		WriteDeadline: gatewayReplicaSnapshotDeadline,
	})
	if err != nil {
		return gatewayReplicaMoveControls{}, err
	}
	grantInstaller, err := shardservice.NewMembershipGrantControlClient(
		options.Opener, options.ReadDeadline, options.WriteDeadline,
	)
	if err != nil {
		return gatewayReplicaMoveControls{}, err
	}
	enroller, err := rafttransport.NewEnrollmentControlClient(rafttransport.EnrollmentControlClientOptions{
		Opener: options.Opener, ReadDeadline: options.ReadDeadline, WriteDeadline: options.WriteDeadline,
	})
	if err != nil {
		return gatewayReplicaMoveControls{}, err
	}
	remote := &gatewayReplicaRemoteActions{observer: observations, actions: actions,
		routes: options.Routes, native: options.Replicated,
		grants: options.Authority, grantInstaller: grantInstaller}
	return gatewayReplicaMoveControls{
		Observer: options.Observer, HealthObservations: observations, Capacity: capacity,
		GrantInstaller: grantInstaller, Enroller: enroller, Routes: options.Routes,
		Membership: gatewayGrantedMembershipClient{grants: options.Authority,
			installer: grantInstaller, applier: options.Replicated,
			nodes: options.Authority, enroller: enroller},
		Snapshots: source, Bootstrap: gatewaySnapshotBootstrapClient{inner: bootstrap},
		Awaiter: remote, Ownership: remote,
		Drainer: options.Drainer, Retirement: remote,
	}, nil
}

type gatewayReplicaObservationClient interface {
	Observe(context.Context, rafttransport.NodeID, replicacontrol.Request) (replicacontrol.Observation, error)
}

type gatewayReplicaHealthObservationClient interface {
	ObserveHealth(context.Context, rafttransport.NodeID, replicacontrol.Request) (replicacontrol.HealthObservation, error)
}

type gatewayReplicaActionClient interface {
	Execute(context.Context, rafttransport.NodeID, replicaaction.Request) error
}

// gatewayReplicaRemoteActions carries the two mutating post-catch-up actions
// over replicaaction's durable request journal. It obtains the local member
// term immediately before constructing the ServingFence; catalog routing
// metadata alone is deliberately insufficient authority.
type gatewayReplicaRemoteActions struct {
	observer       gatewayReplicaObservationClient
	actions        gatewayReplicaActionClient
	routes         rebalanceexec.MoveRouteResolver
	grants         membershipgrant.Source
	grantInstaller gatewayMembershipGrantInstaller
	native         interface {
		ObserveMembershipLeader(context.Context, gateway.ReplicatedMembershipRoute) (shardservice.ReplicatedMemberState, error)
	}
}

func (remote gatewayReplicaRemoteActions) AwaitReplicaMove(
	ctx context.Context,
	operation rebalance.OperationID,
	plan *rebalance.Plan,
	execution rebalance.ReplicatedMoveExecution,
) error {
	if ctx == nil || plan == nil || remote.observer == nil || remote.routes == nil {
		return errGatewayReplicaControl
	}
	cut, err := remote.routes.ResolveReplicaMove(ctx, operation, plan, execution)
	if err != nil {
		return err
	}
	// No ExpectedReplicaSetVersion here: every case below is a passive status
	// or progress poll, not a membership command, and none of them read the
	// server's staleness comparison back. An unrelated concurrent action on
	// this same group can legitimately advance its replica-set version many
	// times while this await is outstanding; fencing on the version this
	// action was originally journaled against would reject every poll with
	// ErrStale forever once that happens, since the live version can never
	// regress back to match. Mirrors ObserveReplicaMove's own status poll,
	// which already leaves this field zero for the same reason.
	request := replicacontrol.Request{Operation: [32]byte(operation), Step: execution.Proof,
		Group: plan.Group(), TargetMember: plan.TargetMember()}
	var endpoints [gateway.ServingReplicaCount + 1]gateway.ReplicatedEndpoint
	switch execution.Action.Kind {
	case rebalance.ActionAwaitLeader:
		for _, endpoint := range cut.Membership.AppendControlEndpoints(endpoints[:0]) {
			request.TargetMember = endpoint.Member
			observation, observeErr := remote.observer.Observe(ctx, endpoint.Node, request)
			if observeErr == nil && observation.Status.LeaderID != 0 &&
				observation.Status.Term != 0 {
				return nil
			}
			err = errors.Join(err, observeErr)
		}
		return errors.Join(err, errGatewayReplicaControl)
	case rebalance.ActionAwaitSnapshotInstall:
		observation, observeErr := remote.observer.Observe(ctx, cut.Target.Node, request)
		if observeErr != nil || execution.SnapshotBaseDigest == ([32]byte{}) ||
			observation.State.SnapshotBaseDigest != execution.SnapshotBaseDigest {
			return errors.Join(observeErr, errGatewayReplicaControl)
		}
		return nil
	case rebalance.ActionAwaitCatchUp:
		// A snapshot installs committed membership, but its fresh transport
		// registry may not retain the grant authorizing historical ConfChange
		// probes. Deliver that exact grant before waiting for replication;
		// postponing it until promotion deadlocks a learner whose first append
		// replays the already committed AddLearner entry. Reinstall is durable
		// and idempotent, including after a controller or target restart.
		// Once the target is published as serving, promotion has already
		// delivered the grant. Final retirement can remove its catalog record;
		// subsequent ordinary catch-up must not depend on recreating it.
		if cut.Membership.HasEnrolledTarget {
			if err := remote.installCatchUpGrant(ctx, plan, cut); err != nil {
				return err
			}
		}
		for _, endpoint := range cut.Membership.AppendControlEndpoints(endpoints[:0]) {
			observation, observeErr := remote.observer.Observe(ctx, endpoint.Node, request)
			if observeErr == nil && observation.Status.MemberID == observation.Status.LeaderID &&
				observation.ProgressFound && observation.Progress.RecentActive &&
				observation.Progress.Match >= execution.PublicationApplied {
				return nil
			}
			if observeErr == nil && observation.Status.MemberID == observation.Status.LeaderID {
				err = errors.Join(err, fmt.Errorf("learner %d progress from leader %d: found=%t active=%t match=%d required=%d next=%d pending-snapshot=%d paused=%t: %w",
					request.TargetMember, observation.Status.MemberID, observation.ProgressFound,
					observation.Progress.RecentActive, observation.Progress.Match, execution.PublicationApplied,
					observation.Progress.Next, observation.Progress.PendingSnapshot, observation.Progress.FlowPaused,
					errGatewayReplicaControl))
			}
			err = errors.Join(err, observeErr)
		}
		return errors.Join(err, errGatewayReplicaControl)
	default:
		return errGatewayReplicaControl
	}
}

func (remote gatewayReplicaRemoteActions) installCatchUpGrant(
	ctx context.Context, plan *rebalance.Plan, cut rebalanceexec.MoveRoute,
) error {
	if remote.grants == nil || remote.grantInstaller == nil || plan == nil {
		return errGatewayReplicaControl
	}
	grant, found, err := remote.grants.ReadMembershipGrant(ctx, plan.Group())
	if err != nil || !found || rebalanceexec.ValidateMembershipGrant(plan, grant) != nil ||
		cut.Target.Member != grant.TargetMember || [16]byte(cut.Target.Node) != grant.TargetNode {
		return errors.Join(err, errGatewayReplicaControl)
	}
	return remote.grantInstaller.InstallMembershipGrant(ctx, cut.Target.Node, grant)
}

func (remote gatewayReplicaRemoteActions) ProposeReplicaMoveOwnership(
	ctx context.Context,
	operation rebalance.OperationID,
	step [32]byte,
	route gateway.ReplicatedMembershipRoute,
	command []byte,
) error {
	if ctx == nil || remote.native == nil || remote.actions == nil || len(command) == 0 {
		return errGatewayReplicaControl
	}
	transition, err := replicatedstate.OpenOwnershipTransition(command)
	target := route.EnrolledTarget
	if err != nil || !route.HasEnrolledTarget || target.Member != transition.TargetMember {
		return errGatewayReplicaControl
	}
	state, err := remote.native.ObserveMembershipLeader(ctx, route)
	if err != nil {
		return err
	}
	var endpoints [gateway.ServingReplicaCount + 1]gateway.ReplicatedEndpoint
	candidates := route.AppendControlEndpoints(endpoints[:0])
	var leader gateway.ReplicatedEndpoint
	for _, candidate := range candidates {
		if state.Fence.MemberID == candidate.Member && state.LeaderID == candidate.Member &&
			state.Fence.StoreID == candidate.StoreID && state.Fence.NodeIncarnation >= candidate.NodeIncarnation {
			leader = candidate
			break
		}
	}
	if leader.Member == 0 || state.Fence.Group != route.Serving.Group ||
		state.Fence.AllocationGeneration != route.Serving.AllocationGeneration ||
		state.Fence.Command != route.Serving.Command || state.Fence.Term == 0 {
		return errGatewayReplicaControl
	}
	// The request names the leader replica by durable identity only. Its live
	// incarnation and term are runtime observations the leader binds itself,
	// so a leader restart or term change between attempts is not a conflict.
	return remote.actions.Execute(ctx, leader.Node, replicaaction.Request{
		Operation: [32]byte(operation), Step: step, Kind: replicaaction.OwnershipTransition,
		Fence: raftservice.ServingFence{Group: route.Serving.Group,
			AllocationGeneration: route.Serving.AllocationGeneration, Command: route.Serving.Command,
			MemberID: leader.Member, StoreID: leader.StoreID},
		SourceMember: transition.SourceMember, TargetMember: target.Member,
		Command: command,
	})
}

func (remote gatewayReplicaRemoteActions) RetireReplicaSource(
	ctx context.Context, request rebalanceexec.SourceRetirementRequest,
) error {
	if ctx == nil || remote.actions == nil || request.Term == 0 ||
		request.Source.Member == 0 || request.Target.Member == 0 {
		return errGatewayReplicaControl
	}
	var command []byte
	if len(request.Survivors) != 0 {
		locators := make([]replicaaction.RetirementLocator, 0, len(request.Survivors))
		for _, survivor := range request.Survivors {
			locators = append(locators, replicaaction.RetirementLocator{Member: survivor.Member, Address: survivor.ControlAddress})
		}
		var err error
		command, err = replicaaction.EncodeRetirementLocators(locators)
		if err != nil {
			return errors.Join(errGatewayReplicaControl, err)
		}
	}
	// The source replica is named by its store and member, never by the
	// catalog endpoint's runtime incarnation: that is the incarnation recorded
	// at enrollment, and every later adoption of the group on the source node
	// advances it. The source binds its live incarnation itself, so one
	// attempt suffices and a retry after any source restart is the same
	// operation.
	return remote.actions.Execute(ctx, request.Source.Node, replicaaction.Request{
		Operation: request.Operation, Step: request.Step, Kind: replicaaction.SourceRetirement,
		Fence: raftservice.ServingFence{Group: request.Group,
			AllocationGeneration: request.AllocationGeneration, Command: request.Command,
			MemberID: request.Source.Member, StoreID: request.Source.StoreID, Term: request.Term},
		SourceMember: request.Source.Member, TargetMember: request.Target.Member, Command: command,
	})
}
