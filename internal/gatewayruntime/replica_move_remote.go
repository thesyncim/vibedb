package gatewayruntime

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rebalance"
	"github.com/thesyncim/vibedb/internal/rebalanceexec"
	"github.com/thesyncim/vibedb/internal/replicaaction"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
	"github.com/thesyncim/vibedb/shardservice"
	pb "go.etcd.io/raft/v3/raftpb"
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
	candidates := route.Membership.AppendControlEndpoints(nil)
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

// gatewayShardControlOpener is the one authenticated stream boundary shared by
// the fixed replica-control grammars. The endpoint directory is detached at
// construction and the semaphore is held until the authenticated stream is
// closed, so stalled peers cannot evade the configured connection bound.
type gatewayShardControlOpener struct {
	emptyBucket        []gatewayIdleShardControlConn // one cleared bucket reused across single-stream checks
	mu                 sync.RWMutex
	tls                *rafttransport.PeerTLS
	tlsGeneration      uint64
	deadline           rafttransport.DeadlineFunc
	dial               func(context.Context, string) (net.Conn, error)
	addresses          map[rafttransport.NodeID]string
	members            map[gatewayReplicaControlIdentity]string
	current            map[rafttransport.NodeID]uint64
	revision           uint64
	slots              chan struct{}
	pool               map[gatewayShardControlPoolKey][]gatewayIdleShardControlConn
	idleCount          int
	maxIdlePerEndpoint int
	idleTimeout        time.Duration
	now                func() time.Time
	closed             bool
	closeCtx           context.Context
	closeCancel        context.CancelFunc
	handshakes         atomic.Uint64
}

type gatewayReplicaControlIdentity struct {
	node        rafttransport.NodeID
	incarnation uint64
}

func newGatewayShardControlOpener(
	tls *rafttransport.PeerTLS,
	deadline rafttransport.DeadlineFunc,
	dial func(context.Context, string) (net.Conn, error),
	endpoints []gateway.ReplicatedEndpoint,
	maxConnections int,
) (*gatewayShardControlOpener, error) {
	if tls == nil || deadline == nil || dial == nil || maxConnections <= 0 ||
		maxConnections > 4096 || len(endpoints) == 0 {
		return nil, errGatewayReplicaControl
	}
	addresses := make(map[rafttransport.NodeID]string, len(endpoints))
	members := make(map[gatewayReplicaControlIdentity]string, len(endpoints))
	current := make(map[rafttransport.NodeID]uint64, len(endpoints))
	for _, endpoint := range endpoints {
		if endpoint.Node == (rafttransport.NodeID{}) || endpoint.ControlAddress == "" {
			return nil, errGatewayReplicaControl
		}
		if prior, found := addresses[endpoint.Node]; found && prior != endpoint.ControlAddress {
			return nil, errGatewayReplicaControl
		}
		addresses[endpoint.Node] = endpoint.ControlAddress
		if endpoint.NodeIncarnation == 0 {
			continue
		}
		identity := gatewayReplicaControlIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
		if prior, found := members[identity]; found && prior != endpoint.ControlAddress {
			return nil, errGatewayReplicaControl
		}
		members[identity] = endpoint.ControlAddress
		current[endpoint.Node] = endpoint.NodeIncarnation
	}
	closeCtx, closeCancel := context.WithCancel(context.Background())
	return &gatewayShardControlOpener{
		tls:                tls,
		tlsGeneration:      1,
		deadline:           deadline,
		dial:               dial,
		addresses:          addresses,
		members:            members,
		current:            current,
		revision:           1,
		slots:              make(chan struct{}, maxConnections),
		pool:               make(map[gatewayShardControlPoolKey][]gatewayIdleShardControlConn),
		maxIdlePerEndpoint: min(defaultShardControlMaxIdlePerEndpoint, maxConnections),
		idleTimeout:        defaultShardControlIdleTimeout,
		now:                time.Now,
		closeCtx:           closeCtx,
		closeCancel:        closeCancel,
	}, nil
}

// Update installs a newer certified shard-control directory. Endpoint
// identities are keyed by node incarnation and old addresses are retained so
// an in-flight drain or replay can still reach its captured participant. A
// changed address for an existing identity is rejected rather than silently
// retargeting an authenticated command.
func (opener *gatewayShardControlOpener) Update(
	revision uint64, endpoints []gateway.ReplicatedEndpoint,
) error {
	if opener == nil || revision == 0 || len(endpoints) == 0 {
		return errGatewayReplicaControl
	}
	var toClose []rafttransport.PeerConnection
	opener.mu.Lock()
	if revision < opener.revision {
		opener.mu.Unlock()
		return errGatewayReplicaControl
	}
	if revision == opener.revision {
		for _, endpoint := range endpoints {
			if endpoint.NodeIncarnation == 0 {
				if address, found := opener.addresses[endpoint.Node]; !found || address != endpoint.ControlAddress {
					opener.mu.Unlock()
					return errGatewayReplicaControl
				}
				continue
			}
			identity := gatewayReplicaControlIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
			if address, found := opener.members[identity]; !found || address != endpoint.ControlAddress {
				opener.mu.Unlock()
				return errGatewayReplicaControl
			}
		}
		opener.mu.Unlock()
		return nil
	}
	// Validate the entire update before mutating maps or evicting idle connections.
	for _, endpoint := range endpoints {
		if endpoint.Node == (rafttransport.NodeID{}) || endpoint.ControlAddress == "" {
			opener.mu.Unlock()
			return errGatewayReplicaControl
		}
		if endpoint.NodeIncarnation == 0 {
			if address, found := opener.addresses[endpoint.Node]; found && address != endpoint.ControlAddress {
				opener.mu.Unlock()
				return errGatewayReplicaControl
			}
			continue
		}
		identity := gatewayReplicaControlIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
		if prior, found := opener.members[identity]; found && prior != endpoint.ControlAddress {
			opener.mu.Unlock()
			return errGatewayReplicaControl
		}
	}
	for _, endpoint := range endpoints {
		if endpoint.NodeIncarnation == 0 {
			continue
		}
		identity := gatewayReplicaControlIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
		opener.members[identity] = endpoint.ControlAddress
		if current, found := opener.current[endpoint.Node]; !found || endpoint.NodeIncarnation >= current {
			// The exact identity map above is authoritative. The node map is a
			// fallback for older control clients and follows the newest
			// incarnation monotonically.
			if oldAddress := opener.addresses[endpoint.Node]; oldAddress != "" && oldAddress != endpoint.ControlAddress {
				toClose = opener.evictKeyLocked(gatewayShardControlPoolKey{
					node:    endpoint.Node,
					address: oldAddress,
				}, toClose)
			}
			opener.addresses[endpoint.Node] = endpoint.ControlAddress
			opener.current[endpoint.Node] = endpoint.NodeIncarnation
		}
	}
	opener.revision = revision
	opener.mu.Unlock()
	closePeerConnections(toClose)
	return nil
}

func (opener *gatewayShardControlOpener) DirectoryRevision() uint64 {
	if opener == nil {
		return 0
	}
	opener.mu.RLock()
	defer opener.mu.RUnlock()
	return opener.revision
}

func (opener *gatewayShardControlOpener) OpenShardControl(
	ctx context.Context, node rafttransport.NodeID,
) (rafttransport.PeerConnection, error) {
	if opener == nil || ctx == nil || node == (rafttransport.NodeID{}) {
		return nil, errGatewayReplicaControl
	}
	opener.mu.RLock()
	closed := opener.closed
	address, found := opener.addresses[node]
	opener.mu.RUnlock()
	if closed {
		return nil, net.ErrClosed
	}
	if !found {
		return nil, errGatewayReplicaControl
	}
	return opener.openShardControlAt(ctx, node, address)
}

func (opener *gatewayShardControlOpener) OpenShardControlEndpoint(
	ctx context.Context, endpoint gateway.ReplicatedEndpoint,
) (rafttransport.PeerConnection, error) {
	return opener.openControlEndpointUntil(ctx, endpoint, time.Time{})
}

func (opener *gatewayShardControlOpener) openControlEndpointUntil(ctx context.Context, endpoint gateway.ReplicatedEndpoint, until time.Time) (rafttransport.PeerConnection, error) {
	if opener == nil || endpoint.Node == (rafttransport.NodeID{}) || endpoint.NodeIncarnation == 0 || ctx == nil {
		return nil, errGatewayReplicaControl
	}
	opener.mu.RLock()
	closed := opener.closed
	address, found := opener.members[gatewayReplicaControlIdentity{
		node: endpoint.Node, incarnation: endpoint.NodeIncarnation,
	}]
	opener.mu.RUnlock()
	if closed {
		return nil, net.ErrClosed
	}
	if !found || address != endpoint.ControlAddress {
		return nil, errGatewayReplicaControl
	}
	// The common receipt lookup borrows an already-authenticated stream
	// without a timer. Only waiting for a slot or dialing needs a timed context.
	if !until.IsZero() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !time.Now().Before(until) {
			return nil, context.DeadlineExceeded
		}
		select {
		case opener.slots <- struct{}{}:
			key := gatewayShardControlPoolKey{node: endpoint.Node, address: address}
			if idle, ok, closed := opener.popIdle(key); ok {
				return borrowReceiptConnection(opener, key, idle), nil
			} else if closed {
				<-opener.slots
				return nil, net.ErrClosed
			}
			<-opener.slots
		default:
		}
		if deadline, ok := ctx.Deadline(); !ok || until.Before(deadline) {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, until)
			defer cancel()
		}
	}
	return opener.openShardControlAt(ctx, endpoint.Node, address)
}

func (opener *gatewayShardControlOpener) openShardControlAt(
	ctx context.Context, node rafttransport.NodeID, address string,
) (rafttransport.PeerConnection, error) {
	select {
	case opener.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-opener.closeCtx.Done():
		return nil, net.ErrClosed
	}
	release := func() { <-opener.slots }
	key := gatewayShardControlPoolKey{node: node, address: address}
	if idle, ok, closed := opener.popIdle(key); closed {
		release()
		return nil, net.ErrClosed
	} else if ok {
		return newGatewayPooledPeerConnection(opener, key, idle.conn, idle.tlsGen, true, release), nil
	}
	connection, tlsGen, err := opener.dialFresh(ctx, node, address)
	if err != nil {
		release()
		return nil, err
	}
	return newGatewayPooledPeerConnection(opener, key, connection, tlsGen, false, release), nil
}

type gatewayBoundedPeerConnection struct {
	rafttransport.PeerConnection
	once    sync.Once
	release func()
}

type gatewayControlEndpoint struct {
	Member  gateway.ClusterCatalogDrainMember
	Address string
}

type gatewayClusterControlOpener struct {
	mu        sync.RWMutex
	tls       *rafttransport.PeerTLS
	deadline  rafttransport.DeadlineFunc
	dial      func(context.Context, string) (net.Conn, error)
	addresses map[rafttransport.NodeID]string
	members   map[gateway.ClusterCatalogDrainMember]string
	current   map[rafttransport.NodeID]uint64
	revision  uint64
	slots     chan struct{}
}

func newGatewayClusterControlOpener(
	tls *rafttransport.PeerTLS,
	deadline rafttransport.DeadlineFunc,
	dial func(context.Context, string) (net.Conn, error),
	endpoints []gatewayControlEndpoint,
	maxConnections int,
) (*gatewayClusterControlOpener, error) {
	if tls == nil || deadline == nil || dial == nil || len(endpoints) == 0 ||
		maxConnections <= 0 || maxConnections > gateway.AbsoluteMaxCatalogDrainConcurrency {
		return nil, errGatewayReplicaControl
	}
	addresses := make(map[rafttransport.NodeID]string, len(endpoints))
	members := make(map[gateway.ClusterCatalogDrainMember]string, len(endpoints))
	current := make(map[rafttransport.NodeID]uint64, len(endpoints))
	for _, endpoint := range endpoints {
		if endpoint.Member.Node == (rafttransport.NodeID{}) || endpoint.Member.Incarnation == 0 ||
			endpoint.Address == "" {
			return nil, errGatewayReplicaControl
		}
		if prior, found := addresses[endpoint.Member.Node]; found && prior != endpoint.Address {
			return nil, errGatewayReplicaControl
		}
		addresses[endpoint.Member.Node] = endpoint.Address
		members[endpoint.Member] = endpoint.Address
		current[endpoint.Member.Node] = endpoint.Member.Incarnation
	}
	return &gatewayClusterControlOpener{tls: tls.WithLocalGatewayControlConnections(), deadline: deadline, dial: dial,
		addresses: addresses, members: members, current: current, revision: 1,
		slots: make(chan struct{}, maxConnections)}, nil
}

// Update installs a newer gateway-control directory. Historical member
// identities remain addressable for an immutable drain fence even when they
// disappear from the latest catalog cut. Address substitution for an existing
// incarnation is rejected.
func (opener *gatewayClusterControlOpener) Update(
	revision uint64, endpoints []gatewayControlEndpoint,
) error {
	if opener == nil || revision == 0 || len(endpoints) == 0 {
		return errGatewayReplicaControl
	}
	opener.mu.Lock()
	defer opener.mu.Unlock()
	if revision < opener.revision {
		return errGatewayReplicaControl
	}
	for _, endpoint := range endpoints {
		if endpoint.Member.Node == (rafttransport.NodeID{}) || endpoint.Member.Incarnation == 0 || endpoint.Address == "" {
			return errGatewayReplicaControl
		}
		if prior, found := opener.members[endpoint.Member]; found && prior != endpoint.Address {
			return errGatewayReplicaControl
		}
		if revision == opener.revision {
			if _, found := opener.members[endpoint.Member]; !found {
				return errGatewayReplicaControl
			}
			continue
		}
	}
	if revision == opener.revision {
		return nil
	}
	for _, endpoint := range endpoints {
		opener.members[endpoint.Member] = endpoint.Address
		if current, found := opener.current[endpoint.Member.Node]; !found || endpoint.Member.Incarnation >= current {
			opener.addresses[endpoint.Member.Node] = endpoint.Address
			opener.current[endpoint.Member.Node] = endpoint.Member.Incarnation
		}
	}
	opener.revision = revision
	return nil
}

func (opener *gatewayClusterControlOpener) DirectoryRevision() uint64 {
	if opener == nil {
		return 0
	}
	opener.mu.RLock()
	defer opener.mu.RUnlock()
	return opener.revision
}

func (opener *gatewayClusterControlOpener) peerNodes(exclude rafttransport.NodeID) []rafttransport.NodeID {
	if opener == nil {
		return nil
	}
	opener.mu.RLock()
	nodes := make([]rafttransport.NodeID, 0, len(opener.addresses))
	for node := range opener.addresses {
		if node == (rafttransport.NodeID{}) || node == exclude {
			continue
		}
		nodes = append(nodes, node)
	}
	opener.mu.RUnlock()
	slices.SortFunc(nodes, func(a, b rafttransport.NodeID) int {
		for i := range a {
			if a[i] < b[i] {
				return -1
			}
			if a[i] > b[i] {
				return 1
			}
		}
		return 0
	})
	return nodes
}

func (opener *gatewayClusterControlOpener) OpenGatewayControl(
	ctx context.Context, node rafttransport.NodeID,
) (rafttransport.PeerConnection, error) {
	if opener == nil || ctx == nil || node == (rafttransport.NodeID{}) {
		return nil, errGatewayReplicaControl
	}
	opener.mu.RLock()
	address, found := opener.addresses[node]
	opener.mu.RUnlock()
	if !found {
		return nil, errGatewayReplicaControl
	}
	select {
	case opener.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	raw, err := opener.dial(ctx, address)
	if err != nil || raw == nil {
		<-opener.slots
		if raw != nil {
			_ = raw.Close()
		}
		return nil, errors.Join(err, errGatewayReplicaControl)
	}
	connection, err := opener.tls.Client(
		ctx, raw, node, rafttransport.TrafficGatewayControl, opener.deadline,
	)
	if err != nil {
		_ = raw.Close()
		<-opener.slots
		return nil, err
	}
	return &gatewayBoundedPeerConnection{PeerConnection: connection, release: func() {
		<-opener.slots
	}}, nil
}

// OpenGatewayControlMember selects the exact node incarnation captured by a
// drain fence. It is intentionally an additive seam beside the legacy node
// lookup used by older control clients.
func (opener *gatewayClusterControlOpener) OpenGatewayControlMember(
	ctx context.Context, member gateway.ClusterCatalogDrainMember,
) (rafttransport.PeerConnection, error) {
	if opener == nil || ctx == nil || member.Node == (rafttransport.NodeID{}) || member.Incarnation == 0 {
		return nil, errGatewayReplicaControl
	}
	opener.mu.RLock()
	address, found := opener.members[member]
	opener.mu.RUnlock()
	if !found {
		return nil, errGatewayReplicaControl
	}
	select {
	case opener.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	raw, err := opener.dial(ctx, address)
	if err != nil || raw == nil {
		<-opener.slots
		if raw != nil {
			_ = raw.Close()
		}
		return nil, errors.Join(err, errGatewayReplicaControl)
	}
	connection, err := opener.tls.Client(
		ctx, raw, member.Node, rafttransport.TrafficGatewayControl, opener.deadline,
	)
	if err != nil {
		_ = raw.Close()
		<-opener.slots
		return nil, err
	}
	return &gatewayBoundedPeerConnection{PeerConnection: connection, release: func() {
		<-opener.slots
	}}, nil
}

func newGatewayClusterDrainCertifier(
	trust rafttransport.TrustDomain,
	tls *rafttransport.PeerTLS,
	handshake, readDeadline, writeDeadline rafttransport.DeadlineFunc,
	dial func(context.Context, string) (net.Conn, error),
	endpoints []gatewayControlEndpoint,
	maxConcurrent int,
) (*gateway.ClusterCatalogDrainCoordinator, error) {
	coordinator, _, err := newGatewayClusterDrainCertifierWithOpener(
		trust, tls, handshake, readDeadline, writeDeadline, dial, endpoints, maxConcurrent,
	)
	return coordinator, err
}

func newGatewayClusterDrainCertifierWithOpener(
	trust rafttransport.TrustDomain,
	tls *rafttransport.PeerTLS,
	handshake, readDeadline, writeDeadline rafttransport.DeadlineFunc,
	dial func(context.Context, string) (net.Conn, error),
	endpoints []gatewayControlEndpoint,
	maxConcurrent int,
) (*gateway.ClusterCatalogDrainCoordinator, *gatewayClusterControlOpener, error) {
	if len(endpoints) == 0 {
		return nil, nil, errGatewayReplicaControl
	}
	opener, err := newGatewayClusterControlOpener(
		tls, handshake, dial, endpoints, maxConcurrent,
	)
	if err != nil {
		return nil, nil, err
	}
	client, err := gateway.NewClusterCatalogDrainClient(gateway.ClusterCatalogDrainClientOptions{
		Opener: opener, ReadDeadline: readDeadline, WriteDeadline: writeDeadline,
		MaxConcurrent: maxConcurrent,
	})
	if err != nil {
		return nil, nil, err
	}
	members := make([]gateway.ClusterCatalogDrainMember, len(endpoints))
	for index := range endpoints {
		members[index] = endpoints[index].Member
	}
	coordinator, err := gateway.NewClusterCatalogDrainCoordinator(trust, members, client)
	return coordinator, opener, err
}

func (connection *gatewayBoundedPeerConnection) Close() error {
	err := connection.PeerConnection.Close()
	connection.once.Do(connection.release)
	return err
}

type gatewayMembershipGrantInstaller interface {
	InstallMembershipGrant(context.Context, rafttransport.NodeID, membershipgrant.Grant) error
}

// gatewayNodeRecordReader resolves the catalog-committed physical identity
// (service key, endpoint, incarnation) an AddLearner enrollment certifies to
// every current voter. It is deliberately narrow: only ListNodes, the same
// bounded read the physical-scaling controller already performs.
type gatewayNodeRecordReader interface {
	ListNodes(context.Context) ([]gateway.NodeRecord, error)
}

// gatewayMembershipEnrollmentInstaller publishes one certified physical-peer
// enrollment on a single current voter, ahead of the membership grant that
// references the enrolling node.
type gatewayMembershipEnrollmentInstaller interface {
	EnrollMember(context.Context, rafttransport.NodeID, rafttransport.EnrollmentIntent) (rafttransport.EnrollmentAck, error)
}

type gatewayMembershipApplier interface {
	ApplyMembership(context.Context, gateway.ReplicatedMembershipRoute,
		shardservice.ReplicatedMembershipRequest) (gateway.ReplicatedMembershipResult, error)
}

// gatewayGrantedMembershipClient installs the exact catalog-Raft grant on a
// quorum of the current RF3 voters and the target before proposing ConfChange.
// It still attempts every endpoint. Requiring all three would make replacement
// impossible precisely when one voter has failed; requiring fewer than quorum
// could admit a command which cannot commit.
type gatewayGrantedMembershipClient struct {
	grants    membershipgrant.Source
	installer gatewayMembershipGrantInstaller
	applier   gatewayMembershipApplier
	nodes     gatewayNodeRecordReader
	enroller  gatewayMembershipEnrollmentInstaller
}

func (client gatewayGrantedMembershipClient) ApplyMembership(
	ctx context.Context,
	route gateway.ReplicatedMembershipRoute,
	request shardservice.ReplicatedMembershipRequest,
) (gateway.ReplicatedMembershipResult, error) {
	if ctx == nil || client.grants == nil || client.installer == nil || client.applier == nil {
		return gateway.ReplicatedMembershipResult{}, errGatewayReplicaControl
	}
	grant, found, err := client.grants.ReadMembershipGrant(ctx, route.Serving.Group)
	if err != nil || !found || !grant.Valid() || grant.TransitionID != request.TransitionID ||
		grant.MetadataEpoch != request.MetadataEpoch ||
		grant.CatalogGeneration != request.CatalogGeneration ||
		grant.SourceMember != request.SourceMember || grant.TargetMember != request.TargetMember {
		return gateway.ReplicatedMembershipResult{}, errors.Join(err, errGatewayReplicaControl)
	}
	if err = installGatewayMembershipGrant(
		ctx, route, grant, client.installer, request.Kind, client.nodes, client.enroller,
	); err != nil {
		return gateway.ReplicatedMembershipResult{}, err
	}
	return client.applier.ApplyMembership(ctx, route, request)
}

// installGatewayMembershipGrant makes a pre-change grant available to the
// reachable voter quorum and the exact enrolled target. It always attempts
// every current voter so a certified failed-replica replacement can tolerate
// the absent source without silently reducing the quorum requirement.
//
// AddLearner is the one exception: the enrolled target is, by construction,
// not yet a member of the group when AddLearner is proposed, so it cannot
// hold group authority to accept an install. Requiring its confirmation before
// AddLearner would deadlock empty-node provisioning, so AddLearner's install is
// voters-only. The catch-up preflight delivers the target's grant once snapshot
// bootstrap has registered its execution group, before waiting for replication.
//
// Every current voter's own registry independently requires the enrolling
// target to already be a known member-to-node mapping before it will accept
// a grant naming that target (StaticRegistry.InstallTransitionGrant rejects
// an unenrolled target). For AddLearner specifically that fact does not yet
// exist anywhere: the target has never belonged to this group. This function
// therefore certifies and fans out that one physical-peer enrollment to every
// voter first, deriving it from the same catalog NodeRecord and grant the
// membership-grant install itself already trusts, before attempting install.
func installGatewayMembershipGrant(
	ctx context.Context,
	route gateway.ReplicatedMembershipRoute,
	grant membershipgrant.Grant,
	installer gatewayMembershipGrantInstaller,
	kind raftservice.MembershipKind,
	nodes gatewayNodeRecordReader,
	enroller gatewayMembershipEnrollmentInstaller,
) error {
	if ctx == nil || installer == nil || route.Serving.Group != grant.Group ||
		len(route.Serving.Replicas) != gateway.ServingReplicaCount {
		return errGatewayReplicaControl
	}
	target := route.EnrolledTarget
	if !route.HasEnrolledTarget {
		for _, endpoint := range route.Serving.Replicas {
			if endpoint.Member == grant.TargetMember {
				target = endpoint
			}
		}
	}
	if target.Member != grant.TargetMember || [16]byte(target.Node) != grant.TargetNode {
		return errGatewayReplicaControl
	}
	if kind == raftservice.MembershipAddLearner {
		if nodes == nil || enroller == nil {
			return errGatewayReplicaControl
		}
		intent, err := buildGatewayEnrollmentIntent(ctx, nodes, grant, route.Serving.Replicas)
		if err != nil {
			return errors.Join(err, errGatewayReplicaControl)
		}
		var enrollErrors error
		enrolledVoters := 0
		requiredVoters := 0
		requiredEnrolled := 0
		for _, endpoint := range route.Serving.Replicas {
			optional := endpoint.Member == grant.SourceMember
			if !optional {
				requiredVoters++
			}
			if _, err := enroller.EnrollMember(ctx, endpoint.Node, intent); err != nil {
				enrollErrors = errors.Join(enrollErrors, err)
				continue
			}
			enrolledVoters++
			if !optional {
				requiredEnrolled++
			}
		}
		// The retiring replica may be down. Every other current voter must
		// admit the learner, including the snapshot donor whose TLS allowlist
		// is updated only by this Merge.
		if enrolledVoters < gateway.ServingReplicaCount/2+1 ||
			requiredVoters == 0 || requiredEnrolled != requiredVoters {
			return errors.Join(enrollErrors, errGatewayReplicaControl)
		}
	}
	installedVoters := 0
	targetInstalled := kind == raftservice.MembershipAddLearner
	var installErrors error
	for _, endpoint := range route.Serving.Replicas {
		installErr := installer.InstallMembershipGrant(ctx, endpoint.Node, grant)
		if installErr == nil {
			installedVoters++
			targetInstalled = targetInstalled || endpoint == target
		} else {
			installErrors = errors.Join(installErrors, installErr)
		}
	}
	if route.HasEnrolledTarget && kind != raftservice.MembershipAddLearner {
		// AddLearner cannot install on an in-process empty node: its registry
		// has no group yet, so every attempt is node-not-found and crowds out
		// snapshot bootstrap. The catch-up preflight installs the target grant
		// after RegisterExecutionGroup; later membership actions reconfirm it.
		installErr := installer.InstallMembershipGrant(ctx, target.Node, grant)
		if installErr == nil {
			targetInstalled = true
		} else {
			installErrors = errors.Join(installErrors, installErr)
		}
	}
	if installedVoters < gateway.ServingReplicaCount/2+1 || !targetInstalled {
		return errors.Join(installErrors, errGatewayReplicaControl)
	}
	return nil
}

// gatewayEnrollmentDirectoryRevision is only a starting guess: StaticRegistry
// initializes a voter's peer-directory fencing revision to 1, so this is
// correct without a remote read for a voter's first enrollment ever (e.g. a
// 3-to-4-to-3 scale). A voter that has already committed a later enrollment -
// the ordinary case once a cluster has more than one group - rejects this
// guess, and rafttransport.EnrollmentControlClient.EnrollMember retries once
// using the current revision the rejection itself reports back.
const gatewayEnrollmentDirectoryRevision = 1

// buildGatewayEnrollmentIntent derives the one certified physical-peer
// enrollment intent an AddLearner fanout sends to every current voter, from
// the same catalog NodeRecord and membership grant the install step already
// trusts. It scans the bounded node directory once, without an intermediate
// index, since MaxScalingNodes keeps that walk cheap relative to the network
// round trip it prepares for.
func buildGatewayEnrollmentIntent(
	ctx context.Context, nodes gatewayNodeRecordReader, grant membershipgrant.Grant,
	voters []gateway.ReplicatedEndpoint,
) (rafttransport.EnrollmentIntent, error) {
	rosterMembers := make([]rafttransport.Member, len(voters))
	for index, voter := range voters {
		rosterMembers[index] = rafttransport.Member{
			Group: grant.Group, ReplicaSetVersion: grant.InitialReplicaSetVersion,
			MemberID: voter.Member, Node: rafttransport.NodeID(voter.Node), Role: rafttransport.MemberVoter,
		}
	}
	rosterDigest, err := rafttransport.StableRosterDigest(rosterMembers)
	if err != nil {
		return rafttransport.EnrollmentIntent{}, err
	}
	records, err := nodes.ListNodes(ctx)
	if err != nil {
		return rafttransport.EnrollmentIntent{}, err
	}
	targetNode := rafttransport.NodeID(grant.TargetNode)
	var record gateway.NodeRecord
	found := false
	for index := range records {
		if records[index].NodeID == targetNode {
			record, found = records[index], true
			break
		}
	}
	if !found || record.Lifecycle != gateway.NodeActive {
		return rafttransport.EnrollmentIntent{}, errGatewayReplicaControl
	}
	domain := rafttransport.TrustDomain{
		ClusterID: grant.Group.ClusterID, ClusterIncarnation: grant.Group.ClusterIncarnation,
	}
	peer := rafttransport.PhysicalPeer{
		NodeID: record.NodeID, TrustDomain: domain,
		Incarnation: record.Incarnation, Revision: record.Revision,
		ServiceKeyDigest: [32]byte(record.ServiceKeyDigest), Endpoint: record.DataAddress,
		State: rafttransport.PeerEnrolled,
	}
	member := rafttransport.Member{
		Group: grant.Group, ReplicaSetVersion: grant.InitialReplicaSetVersion,
		MemberID: grant.TargetMember, Node: targetNode, Role: rafttransport.MemberEnrolled,
	}
	return rafttransport.EnrollmentIntent{
		Digest: grant.Digest(), Domain: domain, Peer: peer, Group: grant.Group, Member: member,
		ExpectedRosterDigest: rosterDigest, Grant: grant,
		DirectoryRevision: gatewayEnrollmentDirectoryRevision,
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
	switch execution.Action.Kind {
	case rebalance.ActionAwaitLeader:
		for _, endpoint := range cut.Membership.AppendControlEndpoints(nil) {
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
		leader := cut.Membership.AppendControlEndpoints(nil)
		for _, endpoint := range leader {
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
	targetMember := ownershipTarget(command)
	target := route.EnrolledTarget
	if !route.HasEnrolledTarget || target.Member != targetMember {
		return errGatewayReplicaControl
	}
	state, err := remote.native.ObserveMembershipLeader(ctx, route)
	if err != nil {
		return err
	}
	candidates := route.AppendControlEndpoints(nil)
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
		SourceMember: ownershipSource(command), TargetMember: target.Member,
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

// These tiny decoders use the canonical replicated-state grammar rather than
// interpreting command bytes as strings.
func ownershipSource(command []byte) uint64 {
	transition, err := openOwnershipTransition(command)
	if err != nil {
		return 0
	}
	return transition.source
}

func ownershipTarget(command []byte) uint64 {
	transition, err := openOwnershipTransition(command)
	if err != nil {
		return 0
	}
	return transition.target
}

type ownershipMembers struct{ source, target uint64 }

func openOwnershipTransition(command []byte) (ownershipMembers, error) {
	view, err := replicatedstate.OpenOwnershipTransition(command)
	if err != nil {
		return ownershipMembers{}, err
	}
	return ownershipMembers{source: view.SourceMember, target: view.TargetMember}, nil
}
