package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/clusterbackupservice"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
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
)

func servePreparedRF3WithExecutionLanesAndGateway(
	parent context.Context,
	manifest rf3Manifest,
	executionLaneCount int,
	listen rf3ListenFunc,
	embeddedGateway *rf3ManifestGateway,
	diagnostics <-chan os.Signal,
) (resultErr error) {
	if parent == nil || listen == nil {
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

	groups, err := adoptRF3Runtimes(preparedSet.groups)
	if err != nil {
		return err
	}
	runtimes, identities, commands := groups.runtimes, groups.identities, groups.commands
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
		return closeRF3Runtimes(runtimes, authorityErr)
	}
	if readAuthorityCache != nil {
		defer func() { resultErr = errors.Join(resultErr, readAuthorityCache.Close()) }()
	}
	// Capture the configured state immediately after each marker and Configure
	// call, before lanes or serving eligibility can advance. Later SIGUSR1
	// snapshots obtain a fresh detached cut from the same owner lanes.
	emitRF3AuthorityStartupEvidence(manifest, &diagnosticSerial, startupAuthorityEvidence, startupAuthorityExpected)
	restores, err := newRF3RestoreGates(preparedSet.groups, identities, profile.LocalIdentity().Node)
	if err != nil {
		return closeRF3Runtimes(runtimes, err)
	}
	restoreOperations := restores.operations
	var runtimePublication raftmodel.Publication
	if len(runtimes) != 0 {
		runtimePublication, _ = runtimes[0].Publication()
	}

	execution, err := newRF3Execution(&groups, executionLaneCount, transportRegistry, profile, peerListener, remoteNodes, deadline)
	if err != nil {
		return err
	}
	peer, lanes, servingRegistry := execution.peer, execution.lanes, execution.registry
	progressMetrics := execution.progress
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
	// Join enrollment to the peer's registry publication before the control
	// listener can admit the first request.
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
		nativeAuthorities, err = newRF3NativeAuthorities(transportRegistry, gate, preparedSet.groups, identities, restores.byGroup, restoreOperations)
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
		childPreparer, err = newRF3GroupChildPreparer(
			manifest, profile.LocalIdentity().Node,
			peerListener.Addr(), nativeListener.Addr(), controlListener.Addr(), snapshotListener.Addr(),
			dynamicChildren,
		)
		if err != nil {
			return err
		}
		defer func() { resultErr = errors.Join(resultErr, childPreparer.Close()) }()
		childPreparer.inventory = adoptedInventory
		if err := adoptedInventory.checkCapacity(childPreparer.slots); err != nil {
			return err
		}
		concurrency := min(manifest.SplitControl.operationLimit(), 8)
		childPrepareControl, err = splitcontroller.NewChildPrepareService(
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
		if err != nil {
			return err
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
	if len(restores.gates) != 0 {
		restoreServingControl, err = shardservice.NewRestoreServingControlRegistryService(
			restores.gates, policy, deadline, deadline,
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
		server, err = shardservice.NewReplicatedServer(
			peer.Owners(), shardservice.DefaultReplicatedInFlightFrameBytes, rf3RequestTimeout,
		)
		if err != nil {
			return err
		}
		if err := nativeAuthorities.bind(server, gate, manifest.ResourceGuard); err != nil {
			return err
		}
	}
	// serve-node reaches this same construction, so both binaries share it.
	bindRF3ReadClock(server)
	requireDirectory := server != nil && rf3ServiceDirectoryRefreshConfigured(manifest, embeddedGateway != nil)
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
		var managed *shardservice.ReplicatedServer
		if requireDirectory {
			managed = server
		}
		preparedAckControl, err = newRF3PreparedAckService(profile, policy, preparedAckReader, managed, manifest.NodeIncarnation, deadline)
		if err != nil {
			return err
		}
		canonicalSourceControl, err = newRF3CanonicalSourceControl(profile, policy, manifest.NodeIncarnation, deadline, &canonicalRows)
		if err != nil {
			return err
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
		if requireDirectory {
			preparedGateway.config.CanonicalFrontendDrainRuntimeSource = preparedAckReader
		}
		defer func() { resultErr = errors.Join(resultErr, preparedGateway.remote.Close()) }()
	}
	if requireDirectory {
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
	events := rf3ServingEvents{peer: peerDone, initial: &initial}
	peerStarted = true
	go func() { peerDone <- peer.Run(peerCtx) }()
	// Once started, this defer is the sole owner join on every return path,
	// including failures while binding local canonical sources below.
	defer func() {
		stopPeer(context.Canceled)
		if events.peer != nil {
			resultErr = errors.Join(resultErr, componentShutdownError(<-events.peer))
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
		events.peer = nil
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
	go runRF3Pulse(peerCtx, execution.pulse, pulseDone)
	if manifest.promotedStart {
		done := make(chan struct{})
		go runRF3PromotionCampaign(peerCtx, peer.Owners(), identities, done)
		defer func() { stopPeer(context.Canceled); <-done }()
	}
	defer func() { stopPeer(context.Canceled); <-pulseDone }()
	if manifest.CatalogGenesis != nil {
		if catalogGroup, groupOK := rf3CatalogGenesisGroup(*manifest.CatalogGenesis); groupOK {
			for index := range identities {
				if identities[index].Group != catalogGroup {
					continue
				}
				events.genesis = startRF3CatalogGenesis(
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
	}
	if canonicalRows == nil && (preparedGateway != nil || server != nil) {
		// Before the first election the local leader-aware optimization may
		// have no rows. Bind the retained catalog owner so a first-start
		// leader does not dial its unopened gateway for the initial cut.
		canonicalRows, err = bindRF3RetainedCatalogRows(peer, &preparedSet, commands)
		if err != nil {
			return err
		}
		if preparedGateway != nil {
			preparedGateway.config.CanonicalFrontendDrainRuntimeRows = canonicalRows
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
	events.control, events.snapshot, events.native = controlDone, snapshotDone, nativeDone
	var stopEnrollmentRecovery context.CancelFunc
	if nodeEnrollment != nil {
		recoveryCtx, cancel := context.WithCancel(parent)
		stopEnrollmentRecovery = cancel
		enrollmentRecoveryDone := make(chan error, 1)
		events.enrollment = enrollmentRecoveryDone
		go func() {
			if err := waitRF3ServiceAdmission(recoveryCtx, controlAdmission, snapshotAdmission, nativeAdmission); err != nil {
				enrollmentRecoveryDone <- err
				return
			}
			enrollmentRecoveryDone <- nodeRuntime.learner.Reconcile(recoveryCtx)
		}()
		defer func() {
			cancel()
			if events.enrollment != nil {
				<-events.enrollment
			}
		}()
	}
	var serviceCutReady <-chan struct{}
	if requireDirectory {
		refreshCtx, cancelRefresh := context.WithCancel(parent)
		serviceCutReady = startRF3ServiceCutRefresh(refreshCtx, &manifest, preparedAckReader, canonicalRows, profile, policy, server)
		defer cancelRefresh()
	}
	if readAuthorityCache != nil {
		readAuthorityCache.Start(nativeCtx)
	}
	var stopEmbeddedGateway context.CancelCauseFunc
	if preparedGateway != nil {
		gatewayCtx, stopGateway := context.WithCancelCause(context.Background())
		stopEmbeddedGateway = stopGateway
		opened := make(chan *rf3EmbeddedGateway, 1)
		done := make(chan error, 1)
		events.gatewayOpened, events.gatewayDone = opened, done
		events.promotionReady, events.promotionActivate = promotionReady, promotionActivate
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
		go runRF3EmbeddedGateway(gatewayCtx, preparedGateway, controlAdmission, snapshotAdmission, nativeAdmission,
			serviceCutReady, opened, done)
	}

	signals := rf3ServingSignals{
		manifest: &manifest, profile: profile, owner: nodeOwner, node: nodeRuntime,
		server: server, inventory: adoptedInventory, authority: readAuthorityCache,
		progress: progressMetrics, prepared: preparedSet.groups, runtimes: runtimes,
		diagnostics: diagnostics, serial: &diagnosticSerial,
	}
	var primary error
	if events.gatewayOpened != nil {
		primary = events.wait(parent, &signals)
		if primary == nil && events.gatewayOpened != nil {
			stopEmbeddedGateway(context.Cause(parent))
		}
	}
	var pitrArchiver *pitrShardArchiver
	if manifest.PITR != nil && manifest.PITR.Enabled() && primary == nil && events.gatewayOpened == nil {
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
	if primary == nil && events.gatewayOpened == nil {
		shardReady.Store(true)
		gatewayAddress := "disabled"
		if events.gateway != nil && events.gateway.runtime.Listener() != nil {
			gatewayAddress = events.gateway.runtime.Listener().Addr().String()
		}
		fmt.Fprintf(os.Stderr,
			"vibedb-shard %s ready distribution=%q shard=%q member=%d replica-set=%d peer=%s native=%s snapshot=%s control=%s gateway=%s\n",
			topology,
			base.Binding.Distribution, base.Binding.Shard, base.Binding.MemberID,
			runtimePublication.ReplicaSetVersion, peerListener.Addr(), nativeAddress,
			snapshotAddress, controlListener.Addr(), gatewayAddress,
		)
		primary = events.wait(parent, &signals)
	}

	if stopEnrollmentRecovery != nil {
		stopEnrollmentRecovery()
		if events.enrollment != nil {
			primary = errors.Join(primary, componentShutdownError(<-events.enrollment))
			events.enrollment = nil
		}
	}
	// Fence and join client ingress before retiring Owner/Host/runtime.
	if stopEmbeddedGateway != nil {
		stopEmbeddedGateway(context.Canceled)
		if events.gateway != nil {
			primary = errors.Join(primary, events.gateway.runtime.Drain(context.Background()))
		}
		if events.gatewayDone != nil {
			primary = errors.Join(primary, componentShutdownError(<-events.gatewayDone))
		}
	}
	if nativeConfigured {
		stopNative(context.Canceled)
		if events.native != nil {
			primary = errors.Join(primary, componentShutdownError(<-events.native))
		}
	}
	stopSnapshot(context.Canceled)
	if events.snapshot != nil {
		primary = errors.Join(primary, componentShutdownError(<-events.snapshot))
	}
	stopControl(context.Canceled)
	if events.control != nil {
		primary = errors.Join(primary, componentShutdownError(<-events.control))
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
