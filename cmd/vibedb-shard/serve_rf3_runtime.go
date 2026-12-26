package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/clusterbackupservice"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicaaction"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicemetrics"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/internal/shardcontrol"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"google.golang.org/protobuf/proto"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"
)

func servePreparedRF3WithExecutionLanesAndGateway(
	parent context.Context,
	manifest rf3Manifest,
	executionLaneCount int,
	listen rf3ListenFunc,
	embeddedGateway *rf3ManifestGateway,
	diagnostics <-chan os.Signal,
) (resultErr error) {
	if parent == nil {
		return errRF3Serving
	}
	if listen == nil {
		return errRF3Serving
	}
	if !validRF3ExecutionLanes(executionLaneCount) {
		return fmt.Errorf("%w: execution lanes must be a power of two between 1 and %d", errRF3Serving, multiraft.AbsoluteMaxExecutionLanes)
	}
	if cause := context.Cause(parent); cause != nil {
		return componentShutdownError(cause)
	}
	// io_uring registered-file references can outlive SIGKILL+waitpid. Share
	// one bounded contention deadline across every startup group and recovery
	// branch; never reset it for another file or retry recovery. Uncontended
	// opens remain possible after this deadline: it is not a recovery timeout.
	opening := sqldriver.ReplicatedOpenOptions{
		WriterLockContext: parent, WriterLockDeadline: time.Now().Add(rf3StartupWriterLockWait),
	}
	if manifest.ResourceGuard != nil && manifest.ResourceGuard.DiskGuard() != nil {
		diskMonitor := startRF3DiskGuardMonitor(manifest.ResourceGuard, defaultDiskGuardPollInterval)
		defer diskMonitor.Close()
	}
	var shardReady atomic.Bool
	if err := validateRF3Addresses(manifest); err != nil {
		return err
	}
	profile, err := servicetls.LoadProfile(
		manifest.TLS.Certificate, manifest.TLS.Key, manifest.TLS.Roots,
		manifest.TLS.IdentityOID, time.Now,
	)
	if err != nil {
		return fmt.Errorf("%w: TLS profile: %v", errRF3Serving, err)
	}
	profile = profile.WithLocalServiceConnections()
	policy, err := serviceauthz.LoadFile(manifest.AuthorizationPolicy)
	if err != nil {
		return fmt.Errorf("%w: authorization policy: %v", errRF3Serving, err)
	}
	var frontendProfile *rafttransport.PeerTLS
	var frontendPolicy *serviceauthz.Policy
	if embeddedGateway != nil {
		frontendProfile, frontendPolicy, err = loadRF3EmbeddedGatewayCredentials(manifest, profile, policy)
		if err != nil {
			return err
		}
	}
	credentialReloader, err := newRF3CredentialReloader(manifest, profile, frontendProfile)
	if err != nil {
		return fmt.Errorf("%w: TLS credential reloader: %v", errRF3Serving, err)
	}
	if manifest.credentialReload {
		// Independent of -reload-prepared-groups: signal.Notify fans SIGHUP out
		// to both channels, and neither reload reads the other's state.
		stopCredentialReload := credentialReloader.ServeSignals(parent, logRF3CredentialReload, syscall.SIGHUP)
		defer stopCredentialReload()
	}
	gate, err := serviceauthz.NewGate(policy)
	if err != nil {
		return fmt.Errorf("%w: authorization gate: %v", errRF3Serving, err)
	}
	// The native TLS allowlist is opened after the retained group set is
	// classified. A zero-group physical node has no static roster and follows
	// the node-scoped startup path below; it must not be rejected while the
	// ordinary grouped path still requires its delegate allowlist.
	var nativeTLS *shardservice.ReplicatedServerTLS
	var transportRegistry *rafttransport.StaticRegistry
	currentRegistry := func() *rafttransport.StaticRegistry { return transportRegistry }
	controlTLS, err := newRF3ServiceTLS(manifest, profile, rafttransport.TrafficShardControl,
		rf3ControlNodes(policy), currentRegistry)
	if err != nil {
		return fmt.Errorf("%w: control TLS server: %v", errRF3Serving, err)
	}

	migrationBudget, err := openRF3MigrationBudget(manifest)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, migrationBudget.Close()) }()
	actionJournal, err := replicaaction.OpenFileJournal(
		manifest.ReplicaControl.ActionJournalPath,
		manifest.ReplicaControl.MaxActionRecords,
	)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, actionJournal.Close()) }()
	retirements, err := actionJournal.SourceRetirements(parent)
	if err != nil {
		return err
	}
	initial := manifest
	var promotionReady, promotionActivate chan struct{}
	var promotionGate <-chan struct{}
	if manifest.promotedStart {
		initial, err = rf3PromotionInventory(manifest)
		if err != nil {
			return err
		}
		if initial.promotionBase == "" {
			// Previously active jobs may already have served writes. Never
			// open their replicas until the durable gate has been verified.
			fmt.Fprintln(os.Stderr, "vibedb-shard promotion preflight complete")
			select {
			case <-parent.Done():
				return context.Cause(parent)
			case <-manifest.promotionGate:
			}
			if err = checkRF3Activation(manifest); err != nil {
				return err
			}
		} else {
			promotionReady = make(chan struct{})
			promotionActivate = make(chan struct{})
		}
	}
	adoptedInventory, err := openRF3AdoptedGroupInventory(initial)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, adoptedInventory.Close()) }()
	allRetired, err := rf3RetiredControlEligible(manifest, retirements, adoptedInventory, profile.LocalIdentity().Node)
	if err != nil {
		return err
	}
	if manifest.promotedStart && (allRetired || manifest.NodeLog == nil || embeddedGateway == nil) {
		return errRF3Serving
	}
	if allRetired && manifest.NodeLog == nil {
		return serveRF3RetiredControl(parent, manifest, listen, profile, policy, controlTLS, actionJournal)
	}
	nodeOwner, err := openRF3NodeOwner(manifest, profile, migrationBudget)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, nodeOwner.Close()) }()
	// The checkpoint hold must be installed before any group Runtime ticks.
	preparePITRRuntime(manifest.PITR, profile, nodeOwner)
	if embeddedGateway == nil && (manifest.MetricsHTTPListenAddress != "" || manifest.Observability.OTLPEndpoint != "") {
		shardObs, obsErr := startRF3ShardObservability(parent, rf3ShardObservabilityConfig{
			ListenAddress: manifest.MetricsHTTPListenAddress,
			ResourceGuard: manifest.ResourceGuard,
			NodeMetrics:   manifest.PITR.prometheusWriter(),
			TLS:           []gatewayruntime.ObservedTLSProfile{{Name: "node", Profile: profile}},
			Alive:         func() bool { return parent.Err() == nil },
			Ready: func() (bool, string) {
				if parent.Err() != nil {
					return false, "closing"
				}
				if !shardReady.Load() {
					return false, "starting"
				}
				return true, ""
			},
			OTEL: manifest.Observability,
		})
		if obsErr != nil {
			return obsErr
		}
		defer func() { resultErr = errors.Join(resultErr, shardObs.Close()) }()
	}
	enrollmentPeerStore, err := openRF3EnrollmentPeerStore(manifest.ReplicaControl.SourceDataRoot)
	if err != nil {
		return err
	}
	var enrollmentPeers []rf3EnrollmentPeerReceipt
	if enrollmentPeerStore != nil {
		enrollmentPeers = enrollmentPeerStore.snapshot()
	}
	preparedSet, err := prepareRF3GroupSetOnNodeWithRetirementsAndPeers(initial, profile, opening, nodeOwner, retirements, enrollmentPeers, adoptedInventory)
	if err != nil {
		return err
	}
	closePrepared := func(cause error) error { return closePreparedRF3Groups(preparedSet.groups, cause) }
	if len(preparedSet.groups) == 0 && nodeOwner == nil {
		return errRF3Serving
	}
	nativeTLS, err = shardservice.NewReplicatedServerTLS(
		profile, rf3NativePeerNodes(policy),
	)
	if err != nil {
		return closePrepared(fmt.Errorf("%w: native TLS authority: %v", errRF3Serving, err))
	}
	var base sqldriver.ReplicatedShardStoreIdentity
	if len(preparedSet.groups) != 0 {
		base = preparedSet.groups[0].base
	}
	members, remoteNodes := preparedSet.members, preparedSet.remoteNodes
	// Group retirement does not retire the physical receiver or frontend.
	// Keep the shared services alive while the durable node drain completes.
	nativeConfigured := preparedSet.nativeConfigured || len(preparedSet.groups) == 0
	if len(members) == 0 {
		local := profile.LocalIdentity()
		transportRegistry, err = rafttransport.NewEmptyRegistry(local.Node, local.TrustDomain, rf3TransportRegistryLimits())
	} else {
		transportRegistry, err = newRF3ProvisionedRegistryWithPeers(manifest, profile, members, preparedSet.peerEndpoints,
			rf3TransportRegistryLimits(), preparedSet.enrolledPeers)
	}
	if err != nil {
		return closePrepared(fmt.Errorf("%w: transport roster: %v", errRF3Serving, err))
	}
	grantInstaller, err := openPreparedRF3GrantRouter(preparedSet, transportRegistry)
	if err != nil {
		return closePrepared(fmt.Errorf("%w: restore membership grant: %v", errRF3Serving, err))
	}
	deadline := func() time.Time { return time.Now().Add(rf3NetworkTimeout) }
	membershipControl, err := shardservice.NewMembershipGrantControlService(
		grantInstaller, policy, deadline, deadline,
	)
	if err != nil {
		return closePrepared(fmt.Errorf("%w: membership grant control: %v", errRF3Serving, err))
	}
	enrollmentControl, err := newRF3EnrollmentControlService(transportRegistry, policy, deadline,
		func(intent rafttransport.EnrollmentIntent) error {
			if enrollmentPeerStore == nil {
				return errRF3Serving
			}
			if err := validateRF3EnrollmentGrant(transportRegistry, intent); err != nil {
				return errors.Join(errRF3Serving, err)
			}
			return enrollmentPeerStore.record(intent, intent.Grant)
		})
	if err != nil {
		return closePrepared(fmt.Errorf("%w: enrollment control: %v", errRF3Serving, err))
	}
	for index := range preparedSet.groups {
		item := &preparedSet.groups[index]
		localMember, localErr := transportRegistry.LocalMember(groupFromBinding(item.base.Binding))
		if localErr != nil || localMember != item.base.Binding.MemberID {
			return closePrepared(fmt.Errorf("%w: certificate node does not own retained member for group %d", errRF3Serving, index))
		}
	}

	// The descriptor budget is checked with the same exact bounds the listeners
	// below are served with, and before any of them binds or the incarnation
	// advances, so an unfittable RLIMIT_NOFILE is a restartable startup error
	// instead of EMFILE under load.
	if err := resourceguard.CheckFDBudget(
		rf3ListenerSocketDemand(manifest, len(remoteNodes), nativeConfigured, embeddedGateway)...,
	); err != nil {
		return closePrepared(fmt.Errorf("%w: %w", errRF3Serving, err))
	}
	// Reserve every enabled socket before AdoptRuntime durably advances the node
	// incarnation. A bind failure leaves the prepared member restartable without
	// an unexplained incarnation jump.
	peerListener, err := listen("tcp", manifest.Listeners.Peer)
	if err != nil {
		return closePrepared(fmt.Errorf("listen RF3 peer %q: %w", manifest.Listeners.Peer, err))
	}
	defer peerListener.Close()
	controlListener, err := listen("tcp", manifest.Listeners.Control)
	if err != nil {
		return errors.Join(
			closePrepared(fmt.Errorf("listen RF3 control %q: %w", manifest.Listeners.Control, err)),
			peerListener.Close(),
		)
	}
	defer controlListener.Close()
	snapshotListener, err := listen("tcp", manifest.Listeners.Snapshot)
	if err != nil {
		return errors.Join(
			closePrepared(fmt.Errorf("listen RF3 snapshot %q: %w", manifest.Listeners.Snapshot, err)),
			peerListener.Close(), controlListener.Close(),
		)
	}
	defer snapshotListener.Close()
	var nativeListener net.Listener
	if nativeConfigured {
		nativeListener, err = listen("tcp", manifest.Listeners.Native)
		if err != nil {
			return errors.Join(
				closePrepared(fmt.Errorf("listen RF3 native %q: %w", manifest.Listeners.Native, err)),
				peerListener.Close(),
			)
		}
		defer nativeListener.Close()
	}
	if cause := context.Cause(parent); cause != nil {
		return closePrepared(componentShutdownError(cause))
	}

	runtimes := make([]*raftmember.Runtime, 0, len(preparedSet.groups))
	identities := make([]raftmember.RuntimeIdentity, 0, len(preparedSet.groups))
	commands := make([]raftservice.CommandFence, 0, len(preparedSet.groups))
	readSources := make([]raftservice.ReadSource, 0, len(preparedSet.groups))
	recoverySources := make([]raftservice.TransactionRecoverySource, 0, len(preparedSet.groups))
	closeAdopted := func(cause error) error {
		for _, runtime := range runtimes {
			cause = errors.Join(cause, runtime.Close())
		}
		return cause
	}
	for index := range preparedSet.groups {
		item := &preparedSet.groups[index]
		runtime, adoptErr := item.adoptRuntime()
		if adoptErr != nil {
			remaining := preparedSet.groups[index:]
			if runtime != nil {
				adoptErr = errors.Join(adoptErr, runtime.Close())
				remaining = preparedSet.groups[index+1:]
			}
			return errors.Join(closeAdopted(adoptErr), closePreparedRF3Groups(remaining, nil))
		}
		runtimes = append(runtimes, runtime)
		runtimePublication, publicationErr := runtime.Publication()
		if publicationErr != nil || runtimePublication.ReplicaSetVersion != item.publication.ReplicaSetVersion || !proto.Equal(runtimePublication.ConfState, item.publication.ConfState) {
			return errors.Join(closeAdopted(errors.Join(fmt.Errorf("%w: group %d publication changed during adoption", errRF3Serving, index), publicationErr)), closePreparedRF3Groups(preparedSet.groups[index+1:], nil))
		}
		identity := runtime.Identity()
		identities = append(identities, identity)
		command, commandErr := currentRF3CommandFence(item.apply, identity, runtimePublication)
		if commandErr != nil {
			return errors.Join(closeAdopted(fmt.Errorf("%w: group %d current command fence: %v", errRF3Serving, index, commandErr)), closePreparedRF3Groups(preparedSet.groups[index+1:], nil))
		}
		commands = append(commands, command)
		readSources = append(readSources, item.apply)
		recoverySources = append(recoverySources, item.apply)
	}
	var diagnosticSerial atomic.Uint64
	startupAuthorityExpected := make([]raftmember.GroupKey, 0, len(identities))
	for _, identity := range identities {
		startupAuthorityExpected = append(startupAuthorityExpected, identity.Group)
	}
	readAuthorityCache, startupAuthorityEvidence, authorityErr := configureRF3ReadAuthorities(
		manifest, preparedSet.groups, runtimes, frontendProfile, frontendPolicy,
		profile.LocalIdentity().Node,
	)
	if authorityErr != nil {
		return closeAdopted(authorityErr)
	}
	if readAuthorityCache != nil {
		defer func() { resultErr = errors.Join(resultErr, readAuthorityCache.Close()) }()
	}
	// Capture the configured state immediately after each marker and Configure
	// call, before lanes or serving eligibility can advance. Later SIGUSR1
	// snapshots obtain a fresh detached cut from the same owner lanes.
	emitRF3AuthorityStartupEvidence(manifest, &diagnosticSerial, startupAuthorityEvidence, startupAuthorityExpected)
	restoreGates := make(map[raftmember.GroupKey]*shardservice.RestoreServingGate)
	restoreOperations := make(map[raftmember.GroupKey][32]byte)
	restoreGateList := make([]*shardservice.RestoreServingGate, 0, len(preparedSet.groups))
	for index := range preparedSet.groups {
		item := &preparedSet.groups[index]
		operation := item.restoreOperation
		if operation == ([32]byte{}) {
			continue
		}
		itemGroup := groupFromBinding(item.base.Binding)
		restoreGate, gateErr := shardservice.NewRestoreServingGate(
			identities[index], profile.LocalIdentity().Node, operation,
		)
		if gateErr != nil {
			return closeAdopted(gateErr)
		}
		restoreGates[itemGroup] = restoreGate
		restoreOperations[itemGroup] = operation
		restoreGateList = append(restoreGateList, restoreGate)
	}
	var runtimePublication raftmodel.Publication
	if len(runtimes) != 0 {
		runtimePublication, _ = runtimes[0].Publication()
	}

	servingLimits := rf3RegistryLimitsForGroups(max(1, len(runtimes)))
	// Only fixed group-table capacity grows ahead of enrollment. Proposal,
	// waiter and completion byte arenas retain the shared startup budget.
	servingLimits.MaxGroups = maxRF3ManifestGroups
	servingRegistry, err := raftserve.NewRegistry(servingLimits)
	if err != nil {
		return closeAdopted(err)
	}
	lanes, err := servingRegistry.NewExecutionLanes(executionLaneCount, rf3HostLimitsForGroups(maxRF3ManifestGroups))
	if err != nil {
		return errors.Join(closeAdopted(err), servingRegistry.Close())
	}
	entryClock := newRF3EntryClock()
	if err := lanes.BindEntryClock(entryClock); err != nil {
		return errors.Join(closeAdopted(err), lanes.Close(), servingRegistry.Close())
	}
	for index, runtime := range runtimes {
		if err := lanes.Add(runtime); err != nil {
			// Failed Add leaves this runtime and the remaining suffix owned
			// here; Close on the lanes retires only the adopted prefix.
			for _, unowned := range runtimes[index:] {
				err = errors.Join(err, unowned.Close())
			}
			return errors.Join(err, lanes.Close(), servingRegistry.Close())
		}
	}

	pulse := make(chan struct{}, 1)
	progressMetrics := &raftservice.ProgressMetrics{Leaders: new(raftservice.LeaderWatch)}
	progressMetrics.ProposalFailure = func(group raftmember.GroupKey, reason raftservice.ProposalFailureReason) {
		fmt.Fprintf(os.Stderr, "RF3 proposal admission refused group=%x reason=%s\n", group.GroupID, reason)
	}
	progressMetrics.LeaderTransferSettled = func(report raftservice.LeaderTransferReport) {
		fmt.Fprintf(os.Stderr, "RF3 leader transfer group=%x from=%d to=%d term=%d result=%s pending_ticks=%d admission=%s settlement=%s\n",
			report.Group.GroupID, report.From, report.To, report.Term, report.Result, report.PendingTicks,
			report.Admission, report.Settlement)
	}
	if len(identities) != 0 {
		if err := progressMetrics.ConfigureGroups(identities); err != nil {
			return errors.Join(err, lanes.Close(), servingRegistry.Close())
		}
	}
	peer, err := raftservice.NewAuthenticatedExecutionPeerRuntime(raftservice.AuthenticatedExecutionPeerOptions{
		Registry: transportRegistry, TLS: profile, Dial: rf3RegistryPeerDialer(transportRegistry), Listener: peerListener,
		HandshakeDeadline: deadline, MaxInboundStreams: rf3MaxInboundStreams(len(remoteNodes)),
		TickInterval: rf3TickInterval,
		Execution: raftservice.ExecutionOptions{
			Registry: servingRegistry, Lanes: lanes,
			Members:                    identities,
			CommandFences:              commands,
			ReadSources:                readSources,
			TransactionRecoverySources: recoverySources,
			Pulse:                      pulse,
			Limits:                     rf3OwnerLimits(),
			ProgressMetrics:            progressMetrics,
		},
		Transport: rf3TransportOptions(remoteNodes, deadline),
		Receiver: rafttransport.OrdinaryReceiverOptions{
			ReadDeadline:       deadline,
			RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
		},
	})
	if err != nil {
		return errors.Join(err, lanes.Close(), servingRegistry.Close())
	}
	bindRF3TransportFailureDiagnostics(nodeOwner, peer, transportRegistry)
	// An assembly error after ownership transfer must close every runtime even
	// when the listeners never start. Normal serving takes over this join below.
	peerStarted := false
	defer func() {
		if !peerStarted {
			retireCtx, retire := context.WithCancelCause(context.Background())
			retire(context.Canceled)
			resultErr = finishRF3Serving(errors.Join(resultErr, componentShutdownError(peer.Run(retireCtx))), lanes, servingRegistry)
		}
	}()
	// enrollmentControl was built before this peer - and its transport - could
	// exist (its route has to be ready when controlMux is assembled, well
	// ahead of this construction). Attach the transport now, before the
	// control listener starts accepting connections below, so every
	// enrollment and ordinary traffic share the same registry publication;
	// see EnrollmentControlService.AttachTransport.
	if err := enrollmentControl.AttachTransport(peer.Transport()); err != nil {
		return err
	}
	observationControl, err := replicacontrol.NewService(replicacontrol.ServiceOptions{
		Observer:               peer.Owners(),
		AuthorizeAuthenticated: rf3AuthenticatedReplicaObservationAuthorizer(transportRegistry, policy),
		ReadDeadline:           deadline, WriteDeadline: deadline, MaxConcurrent: 32,
	})
	if err != nil {
		return err
	}
	schemaActivator, err := newRF3SchemaActivator(peer.Owners(), preparedSet.groups, identities)
	if err != nil {
		return err
	}
	backupControl, err := clusterbackupservice.New(clusterbackupservice.Options{
		Owner:            peer.Owners(),
		ReadSnapshotAsOf: rf3BackupAsOfSnapshotReader(peer.Owners(), schemaActivator),
		ReadClock:        rf3BackupClockReader(schemaActivator),
		Authorize: func(identity rafttransport.PeerIdentity, request clusterbackup.LiveRequest) bool {
			local, err := transportRegistry.LocalMember(request.Group)
			return err == nil && local == request.SourceMember &&
				policy.Check(identity.Node, serviceauthz.CapabilityBackup) == serviceauthz.DecisionAllow
		},
		ReadDeadline: deadline, WriteDeadline: deadline,
		ChunkBytes:    int(manifest.ReplicaControl.SourceChunkBytes),
		MaxConcurrent: manifest.ReplicaControl.MaxSourceConcurrent,
	})
	if err != nil {
		return err
	}
	donors, err := newRF3DynamicDonorServices(schemaActivator, transportRegistry, policy, manifest, migrationBudget, deadline)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, donors.Close()) }()
	for _, identity := range identities {
		if err := donors.Register(identity.Group); err != nil {
			return err
		}
	}
	var nativeAuthorities *rf3NativeAuthorities
	if nativeConfigured {
		nativeAuthorities, err = newRF3NativeAuthorities(transportRegistry, gate, preparedSet.groups, identities, restoreGates, restoreOperations)
		if err != nil {
			return err
		}
		nativeAuthorities.adopted = adoptedInventory
	}
	var servingGroups atomic.Int64
	servingGroups.Store(int64(len(identities)))
	nodeRuntime := &rf3NodeRuntime{native: nativeAuthorities, peer: peer, registry: transportRegistry, lanes: lanes,
		serving: servingRegistry, grants: grantInstaller, schemas: schemaActivator, donors: donors,
		actionJournal: actionJournal, servingGroups: &servingGroups}
	actionControl, err := newRF3ReplicaActionControl(actionJournal, peer.Owners(), transportRegistry, policy, deadline,
		profile, rf3ReplicaRetirementCleanup(schemaActivator, nodeRuntime, &servingGroups, nativeAuthorities))
	if err != nil {
		return err
	}
	schemaServices, err := newRF3SchemaControlServices(
		schemaActivator, transportRegistry, policy, manifest.ReplicaControl.SourceDataRoot,
	)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, schemaServices.Close()) }()
	schemaControl, schemaBuildControl := schemaServices.install, schemaServices.build
	var capacityRevision atomic.Uint64
	capacityDirectory, err := newRF3CapacitySourceDirectory(schemaActivator, nil, nil,
		func(ctx context.Context, request replicacontrol.CapacityRequest, samples []replicacontrol.CapacitySourceSample) (replicacontrol.NodeCapacity, error) {
			return RF3CapacityNodeFromOwner(ctx, nodeOwner, manifest.NodeIncarnation, migrationBudget, &capacityRevision, request, samples)
		})
	if err != nil {
		return err
	}
	capacityProvider, err := replicacontrol.NewCapacityProvider(capacityDirectory)
	if err != nil {
		return err
	}
	capacityControl, err := newRF3CapacityControl(transportRegistry, policy, capacityProvider, deadline)
	if err != nil {
		return err
	}
	snapshotTLS, err := newRF3ServiceTLS(manifest, profile, rafttransport.TrafficSnapshot,
		policy.NodesWith(serviceauthz.CapabilityMembership), currentRegistry)
	if err != nil {
		return errors.Join(errRF3Serving, err)
	}
	var childPrepareControl shardcontrol.Handler
	var childPreparer *rf3GroupChildPreparer
	var dynamicChildren *rf3DynamicChildResources
	if nodeOwner != nil {
		dynamicChildren, err = newRF3DynamicChildResources(manifest, nodeOwner, schemaActivator, peer.Owners(), transportRegistry, adoptedInventory.templates)
		if err != nil {
			return err
		}
		defer func() { resultErr = errors.Join(resultErr, dynamicChildren.Close()) }()
	}
	if nativeListener != nil {
		var childErr error
		childPreparer, childErr = newRF3GroupChildPreparer(
			manifest, profile.LocalIdentity().Node,
			peerListener.Addr(), nativeListener.Addr(), controlListener.Addr(), snapshotListener.Addr(),
			dynamicChildren,
		)
		if childErr == nil {
			defer func() { resultErr = errors.Join(resultErr, childPreparer.Close()) }()
			childPreparer.inventory = adoptedInventory
			childErr = adoptedInventory.checkCapacity(childPreparer.slots)
		}
		if childErr == nil {
			concurrency := min(manifest.SplitControl.operationLimit(), 8)
			childPrepareControl, childErr = splitcontroller.NewChildPrepareService(
				splitcontroller.ChildPrepareServiceOptions{
					Preparer: childPreparer,
					Authorize: func(identity rafttransport.PeerIdentity, request splitcontroller.ChildPreparation) bool {
						return request.ReplicaTarget().Node == profile.LocalIdentity().Node &&
							policy.Check(identity.Node, serviceauthz.CapabilityMembership) == serviceauthz.DecisionAllow
					},
					ReadDeadline: deadline, WriteDeadline: deadline,
					MaxConcurrent:    concurrency,
					MaxInflightBytes: uint64(splitcontroller.MaxChildPrepareWireBytes) * uint64(concurrency),
				},
			)
		}
		if childErr != nil {
			return childErr
		}
	}
	var topologyActions func(raftmember.RuntimeIdentity, *splitcontroller.RuntimeStoreLease, *sqldriver.ReplicatedApply) (rf3SplitTopologyActions, error)
	if frontendProfile == nil && len(manifest.GatewaySeeds) != 0 {
		topologyActions = func(identity raftmember.RuntimeIdentity, lease *splitcontroller.RuntimeStoreLease, apply *sqldriver.ReplicatedApply) (rf3SplitTopologyActions, error) {
			return newRF3ProxiedSplitTopologyActions(profile, serviceauthz.Authority{Node: profile.LocalIdentity().Node, Generation: policy.Generation()}, manifest.GatewaySeeds, identity, lease, apply)
		}
	}
	// A split child adopted at runtime receives the schema generation and
	// donor services a restart would give it before it becomes executable.
	var splitRegistrar splitcontroller.ExecutionGroupRegistrar = nodeRuntime
	if adoptedInventory != nil {
		splitRegistrar, err = newRF3SplitChildRegistrar(nodeRuntime, adoptedInventory, schemaActivator, donors, profile.LocalIdentity().Node)
		if err != nil {
			return err
		}
	}
	splitRuntime, splitRuntimeErr := newRF3SplitServingRuntime(rf3SplitServingOptions{
		manifest: manifest, prepared: preparedSet.groups, identities: identities, commands: commands,
		owners: peer.Owners(), registrar: splitRegistrar, profile: profile, policy: policy, deadline: deadline,
		registry:        transportRegistry,
		topologyProfile: frontendProfile,
		topologyActions: topologyActions,
		childPreparer:   childPreparer,
		inventory:       adoptedInventory,
		schemas:         schemaActivator,
		nodeOwner:       nodeOwner,
		children:        dynamicChildren,
	})
	if splitRuntimeErr != nil {
		return splitRuntimeErr
	}
	defer func() { resultErr = errors.Join(resultErr, splitRuntime.Close()) }()
	metricsControl, err := servicemetrics.NewService(servicemetrics.ServiceOptions{
		Provider: &rf3MetricsProvider{owners: peer.Owners(), schemas: schemaActivator,
			backup: backupControl, action: actionControl, donors: donors, split: splitRuntime.action,
			budget: migrationBudget},
		Authorize: func(identity rafttransport.PeerIdentity) bool {
			return policy.Check(identity.Node, serviceauthz.CapabilityTopology) == serviceauthz.DecisionAllow
		},
		ReadDeadline: deadline, WriteDeadline: deadline,
	})
	if err != nil {
		return err
	}
	var restoreServingControl shardcontrol.Handler
	if len(restoreGateList) != 0 {
		restoreServingControl, err = shardservice.NewRestoreServingControlRegistryService(
			restoreGateList, policy, deadline, deadline,
		)
		if err != nil {
			return err
		}
	}
	preparationSource, err := newRF3PreparationSource(schemaActivator, transportRegistry, policy, manifest.ReplicaControl.SourceDataRoot, deadline)
	if err != nil {
		return err
	}
	snapshotMux, err := newRF3SnapshotMux(donors.Data, splitRuntime.artifact)
	if err != nil {
		return err
	}
	var server *shardservice.ReplicatedServer
	if nativeConfigured {
		authorities := nativeAuthorities
		if err == nil {
			server, err = shardservice.NewReplicatedServer(
				peer.Owners(), shardservice.DefaultReplicatedInFlightFrameBytes,
				rf3RequestTimeout,
			)
		}
		if err == nil {
			err = server.BindAuthorization(gate, nil)
		}
		if err == nil {
			err = server.BindServingAuthority(authorities.serving)
		}
		if err == nil {
			err = server.BindConcurrentServingAuthority(authorities.serving)
		}
		if err == nil {
			err = server.BindTransitionalServingAuthority(authorities.transitional)
		}
		if err == nil {
			err = server.BindConcurrentTransitionalServingAuthority(authorities.transitional)
		}
		if err == nil && manifest.ResourceGuard != nil {
			// Only the native client service is gated; Raft peer, snapshot and
			// control listeners keep replication and repair live under pressure.
			err = server.BindResourceAdmission(manifest.ResourceGuard)
		}
		if err != nil {
			return err
		}
	}
	// serve-node reaches this same construction, so both binaries share it.
	bindRF3ReadClock(server)
	var preparedAckControl shardcontrol.Handler
	var preparedAckReader *rf3FrontendDrainPreparedAckCutReader
	var canonicalRows gateway.FrontendDrainRuntimeCutRowReader
	var canonicalSourceControl shardcontrol.Handler
	if server != nil {
		var preparedAckTransport *servicetls.Client
		var readerErr error
		preparedAckReader, preparedAckTransport, readerErr = newRF3FrontendDrainPreparedAckCutReaderWithSources(
			profile, manifest.GatewaySeeds, manifest.CanonicalSourceSeeds, manifest.NodeIncarnation, deadline, deadline,
			filepath.Join(manifest.ReplicaControl.SourceDataRoot, "frontend-drain-source-roster"),
		)
		if readerErr != nil {
			return readerErr
		}
		if preparedAckTransport != nil {
			defer func() { resultErr = errors.Join(resultErr, preparedAckTransport.Close()) }()
		}
		if preparedAckReader != nil {
			defer func() { resultErr = errors.Join(resultErr, preparedAckReader.Close()) }()
		}
		// A receiver with a managed source or embedded gateway must carry the
		// explicit physical incarnation required by ReadLatest. Grouped
		// fixtures without source seeds remain the nonmanaged form and have
		// no refresh binding.
		if rf3ServiceDirectoryRefreshConfigured(manifest, embeddedGateway != nil) {
			if err := server.BindServiceDirectoryRefresh(
				preparedAckReader, profile.LocalIdentity().Node, manifest.NodeIncarnation,
				profile.LocalServiceKeyDigest(),
			); err != nil {
				return err
			}
		}
		var preparedAckInstaller shardservice.FrontendDrainServiceCutInstaller = server
		if !rf3ServiceDirectoryRefreshConfigured(manifest, embeddedGateway != nil) {
			preparedAckInstaller = rf3NonmanagedPreparedAckInstaller{}
		}
		preparedAckService, serviceErr := shardservice.NewFrontendDrainPreparedAckService(
			shardservice.FrontendDrainPreparedAckServiceOptions{
				Reader: preparedAckReader, Installer: preparedAckInstaller,
				TrustDomain:  profile.LocalIdentity().TrustDomain,
				Authorize:    rf3FrontendDrainPreparedAckAuthorizer(profile, policy),
				ReadDeadline: deadline, WriteDeadline: deadline,
			},
		)
		if serviceErr != nil {
			return serviceErr
		}
		preparedAckControl = preparedAckService
		// The physical source endpoint is fenced by the immutable node lifecycle
		// incarnation in the manifest. Group RuntimeIdentity incarnations advance
		// independently on every reopen and must never be advertised as the
		// physical source identity.
		sourceIncarnation := manifest.NodeIncarnation
		if sourceIncarnation != 0 {
			canonicalSource, sourceErr := gatewayruntime.NewFrontendDrainPreparedAckCutReadService(
				gatewayruntime.FrontendDrainPreparedAckCutReadServiceOptions{
					Authorize: rf3CanonicalSourcePeerAuthorizer(profile),
					ReadCut: func(ctx context.Context) (gateway.FrontendDrainRuntimeCut, error) {
						if canonicalRows == nil {
							return gateway.FrontendDrainRuntimeCut{}, fmt.Errorf("%w: canonical frontend drain rows are not bound on source node=%x", errRF3Serving, profile.LocalIdentity().Node)
						}
						return gateway.ReadFrontendDrainRuntimeCutFromRows(ctx, canonicalRows)
					},
					Profile: profile, PolicyGeneration: policy.Generation(),
					TrafficClass: rafttransport.TrafficShardControl,
					SourceNode:   profile.LocalIdentity().Node, SourceIncarnation: sourceIncarnation,
					SourceServiceKeyDigest: profile.LocalServiceKeyDigest(),
					ReadDeadline:           deadline, WriteDeadline: deadline,
				},
			)
			if sourceErr != nil {
				return sourceErr
			}
			canonicalSourceControl = canonicalSource
		}
	}
	var nodeEnrollment *rf3NodeEnrollment
	if nodeOwner != nil && len(manifest.GatewaySeeds) != 0 {
		nodeEnrollment, err = newRF3NodeEnrollment(manifest, profile, policy, gate, migrationBudget, nodeRuntime, nodeOwner, deadline)
		if err != nil {
			return err
		}
		defer func() { resultErr = errors.Join(resultErr, nodeEnrollment.Close()) }()
	}
	services := rf3ControlServices{
		receiptLookup: receiptLookupService{inventory: adoptedInventory, gate: gate, domain: profile.LocalIdentity().TrustDomain},
		membership:    membershipControl, observation: observationControl, metrics: metricsControl,
		backup: backupControl, source: donors.Control, action: actionControl,
		split: splitRuntime.action, schema: schemaControl, planObservation: splitRuntime.observation.service,
		admission: splitRuntime.admission, tail: splitRuntime.tail, terminal: splitRuntime.terminal, childPrepare: childPrepareControl,
		sourceOwner:    splitRuntime.sourceOwner,
		restoreServing: restoreServingControl, schemaBuild: schemaBuildControl, capacity: capacityControl,
		preparation: preparationSource, enrollment: enrollmentControl, preparedAck: preparedAckControl, canonicalSource: canonicalSourceControl,
	}
	if nodeEnrollment != nil {
		services.nodeInfo, services.nodeControl, services.bootstrap = nodeEnrollment.info, nodeEnrollment.control, nodeRuntime.receivers
	}
	controlMux, err := services.mux()
	if err != nil {
		return err
	}

	var preparedGateway *rf3EmbeddedGateway
	if embeddedGateway != nil {
		preparedGateway, err = prepareRF3EmbeddedGateway(manifest, frontendProfile, frontendPolicy, nativeTLS, server)
		if err != nil {
			return err
		}
		preparedGateway.config.NodeTLSProfile = profile
		// Followers install a ReadLatest proof from an authenticated source
		// before they open the semantic catalog. Catalog leaders use the local
		// row reader instead; a seed-less fixture must not wait on an empty
		// source reader that can never succeed.
		if rf3ServiceDirectoryRefreshConfigured(manifest, true) {
			preparedGateway.config.CanonicalFrontendDrainRuntimeSource = preparedAckReader
		}
		defer func() { resultErr = errors.Join(resultErr, preparedGateway.remote.Close()) }()
	}
	if server != nil && rf3ServiceDirectoryRefreshConfigured(manifest, embeddedGateway != nil) {
		if err := server.SetRequireServiceDirectory(true); err != nil {
			return err
		}
	}

	peerCtx, stopPeer := context.WithCancelCause(context.Background())
	controlCtx, stopControl := context.WithCancelCause(context.Background())
	snapshotCtx, stopSnapshot := context.WithCancelCause(context.Background())
	nativeCtx, stopNative := context.WithCancelCause(context.Background())
	defer stopPeer(context.Canceled)
	defer stopControl(context.Canceled)
	defer stopSnapshot(context.Canceled)
	defer stopNative(context.Canceled)
	peerDone := make(chan error, 1)
	peerFinished := false
	peerStarted = true
	go func() { peerDone <- peer.Run(peerCtx) }()
	// Once started, this defer is the sole owner join on every return path,
	// including failures while binding local canonical sources below.
	defer func() {
		stopPeer(context.Canceled)
		if !peerFinished {
			resultErr = errors.Join(resultErr, componentShutdownError(<-peerDone))
		}
		resultErr = finishRF3Serving(resultErr, lanes, servingRegistry)
	}()
	select {
	case <-peer.Started():
	case <-parent.Done():
		return nil
	}
	if !peer.Running() || !peer.Owners().Running() {
		peerErr := <-peerDone
		peerFinished = true
		return errors.Join(errors.New("RF3 peer failed before readiness"), peerErr)
	}
	if nodeEnrollment != nil {
		recoveryCtx, cancelRecovery := context.WithTimeout(parent, rf3EnrollmentRecoveryTimeout)
		err = nodeRuntime.learner.RecoverInstalled(recoveryCtx)
		cancelRecovery()
		if err != nil {
			return err
		}
	}
	pulseDone := make(chan struct{})
	go runRF3Pulse(peerCtx, pulse, pulseDone)
	if manifest.promotedStart {
		// Use the ordinary campaign path only on the preferred voter. One
		// bounded loop per node respects read-authority quarantine and never
		// changes Raft timeouts or the quorum needed for election.
		done := make(chan struct{})
		go func() {
			defer close(done)
			// Allow peer transports to connect, then try at most once per
			// group. Owners serialize observations and enforce election gates.
			timer := time.NewTimer(120 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-peerCtx.Done():
				return
			case <-timer.C:
			}
			ctx, cancel := context.WithTimeout(peerCtx, time.Second)
			defer cancel()
			for _, id := range identities {
				if id.MemberID != 1 {
					continue
				}
				obs, e := peer.Owners().Probe(ctx, id.Group)
				if e == nil && obs.Identity == id && obs.Status.LeaderID == 0 && obs.Status.Applied == 1 {
					_ = peer.Owners().Campaign(ctx, id.Group)
				}
			}
		}()
		defer func() { stopPeer(context.Canceled); <-done }()
	}
	defer func() { stopPeer(context.Canceled); <-pulseDone }()
	var catalogGenesisDone <-chan error
	if manifest.CatalogGenesis != nil {
		if catalogGroup, groupOK := rf3CatalogGenesisGroup(*manifest.CatalogGenesis); groupOK {
			for index := range identities {
				if identities[index].Group != catalogGroup {
					continue
				}
				catalogGenesisDone = startRF3CatalogGenesis(
					parent, manifest.CatalogGenesis, peer.Owners(), actionJournal, profile.LocalIdentity().Node,
					identities[index], commands[index],
				)
				break
			}
		}
	}
	if nodeOwner != nil {
		canonicalRows = newRF3DynamicCatalogRows(peer.Owners(), nodeOwner.store)
	}
	if preparedGateway != nil {
		if err := bindRF3EmbeddedGatewayCanonicalRows(preparedGateway, peer, identities); err != nil {
			return err
		}
		preparedGateway.config.AbortLookup = func(open gatewayruntime.ReceiptOpener, authority serviceauthz.Authority) gateway.SplitAbortLookup {
			return rf3AbortLookup(gate, authority, restoreOperations, adoptedInventory, frontendProfile, open)
		}
		preparedGateway.config.GroupLeaders = progressMetrics.Leaders
		preparedGateway.config.LocalCommit = func(open gatewayruntime.ReceiptOpener) gateway.DirectCommitLookup {
			return rf3DirectCommitLookup(gate, schemaActivator, transportRegistry, restoreOperations, adoptedInventory, frontendProfile, open)
		}
		if canonicalRows == nil {
			canonicalRows = preparedGateway.config.CanonicalFrontendDrainRuntimeRows
		}
		if canonicalRows == nil {
			// The local embedded optimization is intentionally leader-aware and
			// runs before the first election. Keep the physical source route
			// live with the retained catalog owner meanwhile; its serialized
			// probe will begin succeeding as soon as this process is elected,
			// while followers use another authenticated source seed.
			canonicalRows, err = bindRF3RetainedCatalogRows(peer, &preparedSet, commands)
			if err != nil {
				return err
			}
			// Gateway Open reads Config.CanonicalFrontendDrainRuntimeRows, not
			// this local binding. Copy the retained catalog owner onto the
			// embedded config so a first-start leader does not dial an unopened
			// gateway for its own cut.
			preparedGateway.config.CanonicalFrontendDrainRuntimeRows = canonicalRows
		}
	} else if server != nil && canonicalRows == nil {
		canonicalRows, err = bindRF3RetainedCatalogRows(peer, &preparedSet, commands)
		if err != nil {
			return err
		}
	}

	controlAdmission := newRF3AcceptReadyListener(controlListener)
	controlDone := make(chan error, 1)
	go func() {
		controlDone <- controlTLS.Serve(controlCtx, controlAdmission, servicetls.Limits{
			MaxConnections: rf3ControlMaxConnections, MaxHandshakes: rf3ControlMaxHandshakes, HandshakeDeadline: deadline,
		}, func(ctx context.Context, connection rafttransport.PeerConnection) {
			if err := serveRF3ControlStream(ctx, controlMux, connection, rf3ControlIdleTimeout); err != nil && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "RF3 control request failed: %v\n", err)
			}
		})
	}()
	snapshotDone := make(chan error, 1)
	snapshotAdmission := newRF3AcceptReadyListener(snapshotListener)
	snapshotAddress := snapshotListener.Addr().String()
	snapshotConcurrency := rf3SnapshotConcurrency(manifest)
	go func() {
		snapshotDone <- snapshotTLS.Serve(snapshotCtx, snapshotAdmission, servicetls.Limits{
			MaxConnections: snapshotConcurrency, MaxHandshakes: snapshotConcurrency,
			HandshakeDeadline: deadline,
		}, func(ctx context.Context, connection rafttransport.PeerConnection) {
			serveCtx, cancel := context.WithTimeout(ctx, rf3SnapshotBootstrapTimeout)
			defer cancel()
			if err := snapshotMux.Serve(serveCtx, connection); err != nil && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "RF3 snapshot request failed: %v\n", err)
			}
		})
	}()
	var nativeDone chan error
	var nativeAdmission *rf3AcceptReadyListener
	nativeAddress := "fenced"
	if nativeConfigured {
		nativeDone = make(chan error, 1)
		nativeAdmission = newRF3AcceptReadyListener(nativeListener)
		nativeAddress = nativeListener.Addr().String()
		go func() {
			nativeDone <- server.ServeAuthenticated(
				nativeCtx, nativeAdmission, nativeTLS, deadline,
				rf3NativeMaxConnections, rf3NativeMaxHandshakes,
			)
		}()
	}
	var enrollmentRecoveryDone chan error
	var stopEnrollmentRecovery context.CancelFunc
	if nodeEnrollment != nil {
		recoveryCtx, cancel := context.WithCancel(parent)
		stopEnrollmentRecovery = cancel
		enrollmentRecoveryDone = make(chan error, 1)
		go func() {
			if err := waitRF3ServiceAdmission(recoveryCtx, controlAdmission, snapshotAdmission, nativeAdmission); err != nil {
				enrollmentRecoveryDone <- err
				return
			}
			enrollmentRecoveryDone <- nodeRuntime.learner.Reconcile(recoveryCtx)
		}()
		defer func() {
			cancel()
			if enrollmentRecoveryDone != nil {
				<-enrollmentRecoveryDone
			}
		}()
	}
	var (
		serviceCutReady <-chan struct{}
	)
	if server != nil && rf3ServiceDirectoryRefreshConfigured(manifest, embeddedGateway != nil) {
		refreshCtx, cancelRefresh := context.WithCancel(parent)
		ready := make(chan struct{})
		serviceCutReady = ready
		refreshReader := rf3LatestServiceCutReader(preparedAckReader)
		if canonicalRows != nil {
			refreshReader = rf3PreferLocalServiceCutReader{
				local: rf3LocalCatalogServiceCutReader{
					rows: canonicalRows, profile: profile, policyGeneration: policy.Generation(),
				},
				remote: preparedAckReader,
			}
		}
		initialPoll := time.Second
		if manifest.promotedStart {
			initialPoll = 40 * time.Millisecond
		}
		go func() {
			_ = runRF3FrontendDrainServiceCutRefresh(
				refreshCtx, refreshReader, profile, manifest.NodeIncarnation, server,
				initialPoll, ready,
			)
		}()
		defer cancelRefresh()
	}
	if readAuthorityCache != nil {
		readAuthorityCache.Start(nativeCtx)
	}
	var (
		embeddedGatewayState    *rf3EmbeddedGateway
		embeddedGatewayOpened   chan *rf3EmbeddedGateway
		embeddedGatewayDone     chan error
		stopEmbeddedGateway     context.CancelCauseFunc
		embeddedGatewayFinished bool
	)
	if embeddedGateway != nil {
		gatewayCtx, stopGateway := context.WithCancelCause(context.Background())
		stopEmbeddedGateway = stopGateway
		embeddedGatewayOpened = make(chan *rf3EmbeddedGateway, 1)
		embeddedGatewayDone = make(chan error, 1)
		preparedGateway.config.Activation = promotionActivate
		preparedGateway.config.Prepared = promotionReady
		if promotionReady != nil && !preparedGateway.config.ControlParticipantOnly {
			// Only the first child inherits the supervisor's reply pipe.
			ack := os.NewFile(3, "promotion-ack")
			if ack == nil {
				return errors.New("missing promotion pipe")
			}
			defer ack.Close()
			preparedGateway.config.PromotionAck = ack
			preparedGateway.config.PromotionAdvance = manifest.promotionAdvance
		}
		initialCut := serviceCutReady
		go func() {
			state := preparedGateway
			var result error
			defer func() { embeddedGatewayDone <- errors.Join(result, state.remote.Close()) }()
			if err := waitRF3ServiceAdmission(gatewayCtx, controlAdmission, snapshotAdmission, nativeAdmission); err != nil {
				result = err
				return
			}
			if initialCut != nil {
				if err := waitRF3FrontendDrainServiceCutReady(gatewayCtx, initialCut); err != nil {
					result = fmt.Errorf("%w: wait for canonical frontend drain cut: %v", errRF3Serving, err)
					return
				}
			}
			runtime, openErr := gatewayruntime.Open(gatewayCtx, state.config)
			if openErr != nil {
				result = fmt.Errorf("%w: open embedded gateway: %v", errRF3Serving, openErr)
				return
			}
			state.runtime = runtime
			serveDone := make(chan error, 1)
			go func() { serveDone <- state.runtime.Serve(gatewayCtx) }()
			var serveErr error
			select {
			case <-state.runtime.Ready():
				// Publish the state only after optional controllers, PostgreSQL,
				// and every configured frontend listener have started. Open's
				// catalog recovery is already complete at this point.
				embeddedGatewayOpened <- state
				serveErr = <-serveDone
			case serveErr = <-serveDone:
				// A startup failure before Ready must still enter the common
				// node shutdown path, without advertising frontend readiness.
			case <-gatewayCtx.Done():
				serveErr = <-serveDone
			}
			result = errors.Join(serveErr, state.runtime.Close())
		}()
	}
	var primary error
	controlFinished, snapshotFinished, nativeFinished := false, false, false
	frontendStartupCanceled := false
	// Catalog genesis, election, and the first canonical cut regularly take
	// longer than one RPC deadline. Native stays fail-closed until the cut is
	// installed. Do not wait for that cut before advertising process readiness:
	// an external gateway is started only after shards are ready, and blocking
	// here deadlocks first-start refresh against an unopened publisher.
	for primary == nil && !frontendStartupCanceled {
		waitingGateway := embeddedGatewayOpened != nil && embeddedGatewayState == nil
		if !waitingGateway {
			break
		}
		select {
		case <-promotionReady:
			promotionReady = nil
			promotionGate = manifest.promotionGate
			fmt.Fprintln(os.Stderr, "vibedb-shard promotion preflight complete")
		case <-promotionGate:
			promotionGate = nil
			if err := checkRF3Activation(initial); err != nil {
				primary = err
			} else {
				close(promotionActivate)
			}
		case embeddedGatewayState = <-embeddedGatewayOpened:
			embeddedGatewayOpened = nil
		case <-serviceCutReady:
			serviceCutReady = nil
		case <-diagnostics:
			emitRF3DiagnosticSnapshotWithResources(manifest, profile, nodeOwner, server, nil, &diagnosticSerial, adoptedInventory, preparedSet.groups, schemaActivator, progressMetrics, runtimes, peer.Owners(), rf3AuthorityDiagnostics{
				RoundMetrics: peer.Owners().ReadAuthorityRoundMetrics,
				Evidence:     peer.Owners().ReadAuthorityEvidence,
			})
		case err := <-embeddedGatewayDone:
			embeddedGatewayFinished = true
			primary = fmt.Errorf("RF3 embedded gateway stopped during startup: %w", err)
		case err := <-enrollmentRecoveryDone:
			enrollmentRecoveryDone = nil
			if err != nil && parent.Err() == nil {
				primary = fmt.Errorf("RF3 enrollment recovery: %w", err)
			}
		case err := <-catalogGenesisDone:
			catalogGenesisDone = nil
			if err != nil {
				primary = fmt.Errorf("RF3 catalog genesis: %w", err)
			}
		case <-parent.Done():
			// Parent cancellation is the normal lifecycle request.
			frontendStartupCanceled = true
			if stopEmbeddedGateway != nil {
				stopEmbeddedGateway(context.Cause(parent))
			}
		case err := <-peerDone:
			primary, peerFinished = fmt.Errorf("RF3 peer stopped during frontend startup: %w", err), true
		case err := <-controlDone:
			primary, controlFinished = fmt.Errorf("RF3 control listener stopped during frontend startup: %w", err), true
		case err := <-snapshotDone:
			primary, snapshotFinished = fmt.Errorf("RF3 snapshot listener stopped during frontend startup: %w", err), true
		case err := <-nativeDone:
			primary, nativeFinished = fmt.Errorf("RF3 native listener stopped during frontend startup: %w", err), true
		}
	}
	var pitrArchiver *pitrShardArchiver
	if manifest.PITR != nil && manifest.PITR.Enabled() && primary == nil && !frontendStartupCanceled {
		var pitrErr error
		pitrArchiver, pitrErr = startRF3PITRArchiver(parent, manifest.PITR, preparedSet.groups, nodeOwner)
		if pitrErr != nil {
			primary = fmt.Errorf("RF3 PITR archiver startup: %w", pitrErr)
		}
	}
	topology := "RF3"
	if manifest.DevelopmentOnly {
		topology = "RF1-development-only-no-HA"
	}
	if primary == nil && !frontendStartupCanceled {
		shardReady.Store(true)
		gatewayAddress := "disabled"
		if embeddedGatewayState != nil && embeddedGatewayState.runtime.Listener() != nil {
			gatewayAddress = embeddedGatewayState.runtime.Listener().Addr().String()
		}
		fmt.Fprintf(os.Stderr,
			"vibedb-shard %s ready distribution=%q shard=%q member=%d replica-set=%d peer=%s native=%s snapshot=%s control=%s gateway=%s\n",
			topology,
			base.Binding.Distribution, base.Binding.Shard, base.Binding.MemberID,
			runtimePublication.ReplicaSetVersion, peerListener.Addr(), nativeAddress,
			snapshotAddress, controlListener.Addr(), gatewayAddress,
		)
		for {
			select {
			case <-diagnostics:
				emitRF3DiagnosticSnapshotWithResources(manifest, profile, nodeOwner, server, embeddedGatewayState, &diagnosticSerial, adoptedInventory, preparedSet.groups, schemaActivator, progressMetrics, runtimes, peer.Owners(), rf3AuthorityDiagnostics{
					RoundMetrics: peer.Owners().ReadAuthorityRoundMetrics,
					Evidence:     peer.Owners().ReadAuthorityEvidence,
				})
				continue
			case <-manifest.reloadSignals:
				if err := reloadPreparedRF3Groups(parent, &manifest, profile, peer, adoptedInventory, schemaActivator, readAuthorityCache, nodeOwner); err != nil {
					fmt.Fprintf(os.Stderr, "RF3 prepared group reload refused: %v\n", err)
				}
				continue
			case <-parent.Done():
				// A requested shutdown is not an error. Component failures observed below
				// remain visible unless they are the expected cancellation result.
			case err := <-peerDone:
				primary, peerFinished = fmt.Errorf("RF3 peer stopped: %w", err), true
			case err := <-controlDone:
				primary, controlFinished = fmt.Errorf("RF3 control listener stopped: %w", err), true
			case err := <-snapshotDone:
				primary, snapshotFinished = fmt.Errorf("RF3 snapshot listener stopped: %w", err), true
			case err := <-nativeDone:
				primary, nativeFinished = fmt.Errorf("RF3 native listener stopped: %w", err), true
			case err := <-embeddedGatewayDone:
				embeddedGatewayFinished = true
				primary = fmt.Errorf("RF3 embedded gateway stopped: %w", err)
			case err := <-enrollmentRecoveryDone:
				enrollmentRecoveryDone = nil
				if err == nil || parent.Err() != nil {
					continue
				}
				primary = fmt.Errorf("RF3 enrollment recovery: %w", err)
			case err := <-catalogGenesisDone:
				catalogGenesisDone = nil
				if err != nil {
					primary = fmt.Errorf("RF3 catalog genesis: %w", err)
				} else {
					// Finishing the one-time initializer is not a request to stop
					// the physical node. In particular, standalone catalog voters
					// must keep serving the cut that their followers need to open.
					continue
				}
			}
			break
		}
	}

	if stopEnrollmentRecovery != nil {
		stopEnrollmentRecovery()
		if enrollmentRecoveryDone != nil {
			primary = errors.Join(primary, componentShutdownError(<-enrollmentRecoveryDone))
			enrollmentRecoveryDone = nil
		}
	}
	// Fence and join client ingress before retiring Owner/Host/runtime.
	if stopEmbeddedGateway != nil {
		stopEmbeddedGateway(context.Canceled)
		if embeddedGatewayState != nil {
			primary = errors.Join(primary, embeddedGatewayState.runtime.Drain(context.Background()))
		}
		if embeddedGatewayDone != nil && !embeddedGatewayFinished {
			primary = errors.Join(primary, componentShutdownError(<-embeddedGatewayDone))
		}
	}
	if nativeConfigured {
		stopNative(context.Canceled)
		if !nativeFinished {
			primary = errors.Join(primary, componentShutdownError(<-nativeDone))
		}
	}
	stopSnapshot(context.Canceled)
	if !snapshotFinished {
		primary = errors.Join(primary, componentShutdownError(<-snapshotDone))
	}
	stopControl(context.Canceled)
	if !controlFinished {
		primary = errors.Join(primary, componentShutdownError(<-controlDone))
	}
	if pitrArchiver != nil {
		flushCtx, cancelFlush := context.WithTimeout(context.Background(), rf3PITRShutdownFlushTimeout)
		primary = errors.Join(primary, pitrArchiver.Close(flushCtx))
		cancelFlush()
	}
	primary = errors.Join(primary, splitRuntime.Close())
	splitRuntime = nil
	return primary
}
