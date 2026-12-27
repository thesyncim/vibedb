package gatewayruntime

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rebalance"
	"github.com/thesyncim/vibedb/internal/rebalanceexec"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	pb "go.etcd.io/raft/v3/raftpb"
)

type gatewayReplicaCatalogReader interface {
	Read(context.Context) (*gateway.Snapshot, error)
}

type gatewayReplicaMoveAuthority interface {
	gatewayReplicaCatalogReader
	membershipgrant.Source
}

type gatewayReplicaMoveObserver struct {
	authority gatewayReplicaMoveAuthority
	remote    gatewayReplicaObservationClient
	drainer   rebalanceexec.CatalogDrainCertifier
}

type gatewayCatalogDigestVerifier struct{ catalog gatewayReplicaCatalogReader }

func (verifier gatewayCatalogDigestVerifier) VerifyClusterCatalogDigest(
	ctx context.Context, generation uint64, digest [32]byte,
) error {
	if ctx == nil || verifier.catalog == nil || generation == 0 || digest == ([32]byte{}) {
		return gateway.ErrClusterCatalogDrainUnknown
	}
	snapshot, err := verifier.catalog.Read(ctx)
	if err != nil || snapshot == nil || snapshot.Generation() != generation {
		return errors.Join(err, gateway.ErrClusterCatalogDrainUnknown)
	}
	actual, err := gateway.CatalogSnapshotDigest(snapshot)
	if err != nil || actual != digest {
		return errors.Join(err, gateway.ErrClusterCatalogDrainUnknown)
	}
	return nil
}

func (observer gatewayReplicaMoveObserver) ObserveReplicaMove(
	ctx context.Context,
	operation rebalance.OperationID,
	record gateway.ReplicatedOperationRecord,
	initial *rebalance.Plan,
) (rebalance.ReplicatedMoveCut, error) {
	if ctx == nil || operation == (rebalance.OperationID{}) || observer.authority == nil ||
		observer.remote == nil || observer.drainer == nil {
		return rebalance.ReplicatedMoveCut{}, errGatewayReplicaControl
	}
	var request rebalance.MoveRequest
	var sourceGeneration uint64
	var transitionKey gateway.GroupTransitionKey
	var transition gateway.GroupTransitionIntent
	if initial != nil {
		if initial.OperationID() != operation {
			return rebalance.ReplicatedMoveCut{}, errGatewayReplicaControl
		}
		request, sourceGeneration = initial.Request(), initial.CatalogGeneration()
		if intent, ok := initial.TransitionIntent(); ok {
			transitionKey = intent.Key
			transition = intent
		}
	} else {
		identity, err := rebalance.InspectReplicaMoveIntent(record.Intent)
		if err != nil || identity.Operation != operation {
			return rebalance.ReplicatedMoveCut{}, errors.Join(err, errGatewayReplicaControl)
		}
		request, sourceGeneration = identity.Request, identity.SourceGeneration
		transitionKey = identity.TransitionKey
		transition = identity.Transition
	}
	catalog, err := observer.authority.Read(ctx)
	if err != nil || catalog == nil || catalog.Generation() < sourceGeneration ||
		(!transitionKey.Valid() && catalog.Generation() > sourceGeneration+2) {
		return rebalance.ReplicatedMoveCut{}, errors.Join(err, errGatewayReplicaControl)
	}
	var receipt gateway.GroupPublicationReceipt
	var receiptFound bool
	if transitionKey.Valid() {
		reader, ok := observer.authority.(gateway.GroupTransitionReceiptReader)
		if !ok {
			return rebalance.ReplicatedMoveCut{}, gateway.ErrGroupTransition
		}
		receipt, receiptFound, err = reader.ReadGroupPublicationReceipt(ctx, transitionKey)
		if err != nil {
			return rebalance.ReplicatedMoveCut{}, err
		}
	}
	route, err := resolveGatewayReplicaMoveRoute(catalog, request, transition, receipt.Phase)
	if err != nil {
		return rebalance.ReplicatedMoveCut{}, err
	}
	step := record.Proof
	if step == ([32]byte{}) {
		step = gatewayReplicaObservationStep(operation, catalog.Generation())
	}
	observeRequest := replicacontrol.Request{Operation: [32]byte(operation), Step: step,
		Group: request.Group, TargetMember: request.TargetMember}
	// Membership commits before catalog publication. Requiring the old catalog
	// version here prevents observing the very ConfChange this controller just
	// proposed. Discover an authenticated current cut, then reject regressions;
	// the reconciler still validates the exact roster and journaled transition.
	minimumReplicaSet := max(route.Command.ReplicaSetVersion, record.Cursor[4])
	var leader replicacontrol.Observation
	var leaderFound bool
	var observeErrors error
	var endpoints [gateway.ServingReplicaCount + 1]gateway.ReplicatedEndpoint
	candidates := route.Membership.AppendControlEndpoints(endpoints[:0])
	for _, endpoint := range candidates {
		startedAt := time.Now().UTC()
		started := time.Now()
		candidate, observeErr := observer.remote.Observe(ctx, endpoint.Node, observeRequest)
		if observeErr == nil && candidate.Publication.ReplicaSetVersion >= minimumReplicaSet &&
			candidate.Status.MemberID == endpoint.Member && candidate.Status.MemberID == candidate.Status.LeaderID &&
			candidate.Status.Term != 0 {
			leader, leaderFound = candidate, true
			break
		}
		if observeErr != nil {
			observeErrors = errors.Join(observeErrors, fmt.Errorf("observe move candidate member=%d node=%x control=%s started_at=%s elapsed=%s: %w",
				endpoint.Member, endpoint.Node, endpoint.ControlAddress, startedAt.Format(time.RFC3339Nano), time.Since(started), observeErr))
		} else {
			observeErrors = errors.Join(observeErrors, fmt.Errorf("observe move candidate member=%d node=%x control=%s started_at=%s elapsed=%s group=%x member=%d leader=%d term=%d replica-set=%d minimum=%d voters=%v learners=%v: %w",
				endpoint.Member, endpoint.Node, endpoint.ControlAddress, startedAt.Format(time.RFC3339Nano), time.Since(started),
				request.Group.GroupID, candidate.Status.MemberID, candidate.Status.LeaderID, candidate.Status.Term,
				candidate.Publication.ReplicaSetVersion, minimumReplicaSet, candidate.Publication.ConfState.GetVoters(), candidate.Publication.ConfState.GetLearners(), errGatewayReplicaControl))
		}
	}
	if !leaderFound {
		return rebalance.ReplicatedMoveCut{}, errors.Join(observeErrors, errGatewayReplicaControl)
	}
	target, targetErr := observer.remote.Observe(ctx, route.Target.Node, observeRequest)
	targetUnavailableBeforeBootstrap := false
	if targetErr != nil {
		conf := leader.Publication.ConfState
		targetInGroup := slices.Contains(conf.GetVoters(), route.Target.Member) ||
			slices.Contains(conf.GetVotersOutgoing(), route.Target.Member) ||
			slices.Contains(conf.GetLearners(), route.Target.Member) ||
			slices.Contains(conf.GetLearnersNext(), route.Target.Member)
		if !targetInGroup {
			// A newly enrolled physical node has no hosted Raft runtime until
			// the leader adds its member as a learner. Its observation is
			// therefore expected to fail before this membership change; let
			// Reconcile produce the authenticated AddLearner action from the
			// serving leader cut. Once the member enters ConfState, keep the
			// detailed error path below fail-closed.
			target = replicacontrol.Observation{}
		} else if targetIsSoleLearner(conf, route.Target.Member) &&
			replicaMoveCatalogStillEnrollsTarget(catalog, sourceGeneration, transitionKey,
				transition, receipt, receiptFound, request.Group, route) {
			// AddLearner is committed before the target hosts its Raft group. A
			// source-placement cut with this exact learner is sufficient for
			// Reconcile to authorize only snapshot creation (or a passive install
			// wait when a certificate is available). Do not borrow the leader's
			// possibly historical snapshot certificate for this unobserved target;
			// the journaled proof will reject a cut that already requires one.
			target = replicacontrol.Observation{}
			targetUnavailableBeforeBootstrap = true
		} else {
			binding := leader.State.Binding
			leaderFence := raftservice.CommandFence{
				ReplicaSetVersion:      leader.Publication.ReplicaSetVersion,
				ActivePolicyGeneration: binding.ActivePolicyGeneration,
				ProtectionEpoch:        binding.ProtectionEpoch,
				OwnershipEpoch:         binding.OwnershipEpoch,
				SchemaGeneration:       binding.SchemaGeneration,
				RelationManifestDigest: route.Command.RelationManifestDigest,
				RoutingVersion:         binding.RoutingVersion,
				RouteGeneration:        binding.RouteGeneration,
			}
			return rebalance.ReplicatedMoveCut{}, fmt.Errorf(
				"observe replica move target operation=%x group=%x member=%d node=%x journal_state=%d journal_revision=%d journal_cursor=%x catalog_route_command=%+v leader_command=%+v target_binding=unavailable: %w",
				operation, request.Group.GroupID, route.Target.Member, route.Target.Node,
				record.State, record.Revision, record.Cursor, route.Command, leaderFence, targetErr,
			)
		}
	}
	cut := rebalance.ReplicatedMoveCut{Observation: rebalance.Observation{
		Catalog: catalog, Publication: leader.Publication, LeaderStatus: leader.Status,
		LeaderState:  leader.State,
		TargetStatus: target.Status, TargetState: target.State,
		TargetProgress: leader.Progress, ProgressFound: leader.ProgressFound,
	}}
	cut.TransitionReceipt, cut.TransitionReceiptFound = receipt, receiptFound
	if targetUnavailableBeforeBootstrap {
		cut.SnapshotBase = nil
	} else if target.SnapshotBase != nil {
		cut.SnapshotBase = target.SnapshotBase
	} else {
		cut.SnapshotBase = leader.SnapshotBase
	}
	if catalog.Generation() > sourceGeneration && record.Proof != ([32]byte{}) {
		digest, digestErr := gateway.CatalogSnapshotDigest(catalog)
		if digestErr != nil {
			return rebalance.ReplicatedMoveCut{}, digestErr
		}
		drainRequest := gateway.ClusterCatalogDrainRequest{Operation: [32]byte(operation),
			Step: record.Proof, Generation: catalog.Generation(), CatalogDigest: digest}
		certificate, drainErr := observer.drainer.CertifyClusterCatalogDrain(ctx, drainRequest)
		if drainErr == nil && certificate.ValidFor(drainRequest) {
			cut.DrainedCatalogGeneration = catalog.Generation()
		}
	}
	if (!transitionKey.Valid() && catalog.Generation() == sourceGeneration+2) || (cut.TransitionReceiptFound && cut.TransitionReceipt.Phase >= gateway.TransitionPhasePostRemove) {
		_, grantFound, grantErr := observer.authority.ReadMembershipGrant(ctx, request.Group)
		if grantErr != nil {
			return rebalance.ReplicatedMoveCut{}, grantErr
		}
		cut.RetiringReplicaRetired = !grantFound
		if !grantFound && transitionKey.Valid() {
			reader, ok := observer.authority.(interface {
				DistributionTransitionReleased(context.Context, gateway.GroupTransitionKey) (bool, error)
			})
			if !ok {
				return rebalance.ReplicatedMoveCut{}, gateway.ErrGroupTransition
			}
			cut.RetiringReplicaRetired, grantErr = reader.DistributionTransitionReleased(ctx, transitionKey)
			if grantErr != nil {
				return rebalance.ReplicatedMoveCut{}, grantErr
			}
		}
	}
	return cut, nil
}

func targetIsSoleLearner(conf *pb.ConfState, member uint64) bool {
	return conf != nil && member != 0 &&
		slices.Contains(conf.GetLearners(), member) &&
		!slices.Contains(conf.GetVoters(), member) &&
		!slices.Contains(conf.GetVotersOutgoing(), member) &&
		!slices.Contains(conf.GetLearnersNext(), member)
}

func replicaMoveCatalogStillEnrollsTarget(
	catalog *gateway.Snapshot,
	sourceGeneration uint64,
	transitionKey gateway.GroupTransitionKey,
	transition gateway.GroupTransitionIntent,
	receipt gateway.GroupPublicationReceipt,
	receiptFound bool,
	group raftmember.GroupKey,
	route rebalanceexec.MoveRoute,
) bool {
	if catalog == nil || !route.Membership.HasEnrolledTarget ||
		route.Membership.Serving.Group != group || route.Target.Member == 0 ||
		route.Membership.EnrolledTarget != route.Target {
		return false
	}
	if !transitionKey.Valid() {
		return !receiptFound && catalog.Generation() == sourceGeneration
	}
	return transition.Valid() && transition.Key == transitionKey && transition.Key.Group == group &&
		(!receiptFound || receipt.Valid() && receipt.Key == transitionKey &&
			receipt.CommittedHeadGeneration <= catalog.Generation())
}

func gatewayReplicaObservationStep(operation rebalance.OperationID, generation uint64) [32]byte {
	hash := sha256.New()
	hash.Write([]byte("vibedb/gateway/replica-move-observation\x00"))
	hash.Write(operation[:])
	var scalar [8]byte
	binary.LittleEndian.PutUint64(scalar[:], generation)
	hash.Write(scalar[:])
	var step [32]byte
	hash.Sum(step[:0])
	return step
}

// gatewayReplicaMoveRouteResolver rebuilds every action route from the current
// authoritative catalog plus the exact retiring identity persisted in the
// move intent. It therefore remains restart-safe after G+1 removes the source
// from the serving RF3 directory.
type gatewayReplicaMoveRouteResolver struct {
	catalog interface {
		gatewayReplicaCatalogReader
		gateway.GroupTransitionReceiptReader
	}
	observer gatewayReplicaObservationClient
}

func (resolver gatewayReplicaMoveRouteResolver) ResolveReplicaMove(
	ctx context.Context,
	operation rebalance.OperationID,
	plan *rebalance.Plan,
	execution rebalance.ReplicatedMoveExecution,
) (rebalanceexec.MoveRoute, error) {
	if ctx == nil || resolver.catalog == nil || plan == nil || operation == (rebalance.OperationID{}) ||
		operation != plan.OperationID() || execution.Proof == ([32]byte{}) {
		return rebalanceexec.MoveRoute{}, errGatewayReplicaControl
	}
	catalog, err := resolver.catalog.Read(ctx)
	if err != nil || catalog == nil {
		return rebalanceexec.MoveRoute{}, errors.Join(err, errGatewayReplicaControl)
	}
	request := plan.Request()
	transition, _ := plan.TransitionIntent()
	receipt, _, err := resolver.catalog.ReadGroupPublicationReceipt(ctx, transition.Key)
	if err != nil {
		return rebalanceexec.MoveRoute{}, err
	}
	cut, err := resolveGatewayReplicaMoveRoute(catalog, request, transition, receipt.Phase)
	if err != nil {
		return rebalanceexec.MoveRoute{}, err
	}
	switch execution.Action.Kind {
	case rebalance.ActionPublishCatalog, rebalance.ActionRefreshCatalogFence, rebalance.ActionRetireSource:
		// These actions publish or retire a placement that already committed in
		// Raft. The old catalog command cannot describe that newer state.
		command, err := observeGatewayReplicaMoveCommand(ctx, resolver.observer, cut, operation, execution)
		if err != nil {
			return rebalanceexec.MoveRoute{}, err
		}
		cut.Command = command
	}
	return cut, nil
}

func resolveGatewayReplicaMoveRoute(
	catalog *gateway.Snapshot, request rebalance.MoveRequest, transition gateway.GroupTransitionIntent,
	phase gateway.TransitionPhase,
) (rebalanceexec.MoveRoute, error) {
	var workspace [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	membership, found := catalog.ResolveReplicatedMembershipRoute(
		request.Distribution, request.Shard, workspace[:0],
	)
	if !found || membership.Serving.Group != request.Group {
		return rebalanceexec.MoveRoute{}, errGatewayReplicaControl
	}
	cut := rebalanceexec.MoveRoute{Catalog: catalog, Membership: membership,
		Command: membership.Serving.Command}
	for _, endpoint := range membership.Serving.Replicas {
		switch endpoint.Member {
		case request.RetiringMember:
			cut.Retiring = endpoint
		case request.SnapshotSourceMember:
			cut.SnapshotSource = endpoint
		case request.TargetMember:
			cut.Target = endpoint
		}
	}
	if membership.HasEnrolledTarget && membership.EnrolledTarget.Member == request.TargetMember {
		cut.Target = membership.EnrolledTarget
	}
	if cut.Retiring.Member == 0 {
		identity := request.RetiringReplica
		address, addressErr := catalog.Address(identity.ControlEndpoint)
		if addressErr != nil {
			return rebalanceexec.MoveRoute{}, errors.Join(addressErr, errGatewayReplicaControl)
		}
		cut.Retiring = gateway.ReplicatedEndpoint{Member: identity.Member, Node: identity.Node,
			StoreID: identity.StoreID, NodeIncarnation: identity.NodeIncarnation,
			ControlEndpoint: string(identity.ControlEndpoint), ControlAddress: address}
		// The serving catalog changes before Raft removes the source. A restart
		// may elect that still-current voter; recover its native endpoint from
		// the same durable transition that already certifies its control identity.
		if !transition.Valid() || transition.Key.Group != request.Group ||
			transition.SourceMember != request.RetiringMember || transition.TargetMember != request.TargetMember {
			return rebalanceexec.MoveRoute{}, errGatewayReplicaControl
		}
		for _, source := range transition.SourceDescriptor.Replicas {
			if source.Member != identity.Member {
				continue
			}
			if source.Node != identity.Node || source.StoreID != identity.StoreID ||
				source.NodeIncarnation != identity.NodeIncarnation || source.ControlEndpoint != identity.ControlEndpoint {
				return rebalanceexec.MoveRoute{}, errGatewayReplicaControl
			}
			address, addressErr := catalog.Address(source.NativeEndpoint)
			if addressErr != nil {
				return rebalanceexec.MoveRoute{}, errors.Join(addressErr, errGatewayReplicaControl)
			}
			cut.Retiring.NativeEndpoint, cut.Retiring.Address = string(source.NativeEndpoint), address
			break
		}
		if cut.Retiring.NativeEndpoint == "" || membership.HasEnrolledTarget {
			return rebalanceexec.MoveRoute{}, errGatewayReplicaControl
		}
		if phase < gateway.TransitionPhasePostRemove {
			cut.Membership.RetiringSource = cut.Retiring
		}
	}
	if cut.Target.Member != request.TargetMember || cut.SnapshotSource.Member != request.SnapshotSourceMember ||
		cut.Retiring.Member != request.RetiringMember {
		return rebalanceexec.MoveRoute{}, errGatewayReplicaControl
	}
	return cut, nil
}
