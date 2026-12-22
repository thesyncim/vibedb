package gatewayruntime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/hotshard"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rebalance"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
)

func (runtime *Runtime) openReplicaControl() error {
	config := runtime.config
	if config.ReplicaControlManifestPath == "" {
		return nil
	}
	if config.DevPlaintext || runtime.config.TLSProfile == nil || runtime.authority == nil ||
		runtime.config.Authorization == nil {
		return fmt.Errorf("%w: replica control requires authenticated catalog and TLS", ErrInvalidConfig)
	}
	profile := runtime.config.TLSProfile
	manifest, err := loadGatewayReplicaControlManifest(
		config.ReplicaControlManifestPath, profile.LocalIdentity().Node,
	)
	if err != nil {
		return fmt.Errorf("load replica control manifest: %w", err)
	}
	if manifest.TLS != (gatewayReplicaTLSReferences{
		Certificate: config.TLSCertificate, Key: config.TLSKey, Roots: config.TLSRoots,
		IdentityOID: config.TLSIdentityOID, AuthorizationPolicy: config.AuthorizationPolicy,
	}) {
		return fmt.Errorf("%w: replica control TLS references do not match frontend", errGatewayReplicaControlManifest)
	}
	manifest, err = runtime.bindReplicaControlManifestToLiveDirectory(manifest, runtime.holder.Current())
	if err != nil {
		return fmt.Errorf("replica control catalog endpoints: %w", err)
	}
	required := serviceauthz.CapabilityTopology
	if !config.ControlParticipantOnly {
		required |= serviceauthz.CapabilityMembership
	}
	if runtime.config.Authorization.Check(profile.LocalIdentity().Node, required) != serviceauthz.DecisionAllow {
		return fmt.Errorf("%w: gateway control identity lacks required authority", ErrInvalidConfig)
	}
	for _, endpoint := range manifest.Gateways {
		if runtime.config.Authorization.Check(endpoint.Member.Node, serviceauthz.CapabilityTopology) != serviceauthz.DecisionAllow {
			return fmt.Errorf("%w: replica control roster contains a gateway without topology authority", ErrInvalidConfig)
		}
	}
	// A replicated catalog authority always owns the node directory in a
	// production control plane. ControlDirectory may override it for a
	// supervisor adapter, but leaving it nil must not silently retain the
	// manifest-only identity roster.
	if config.ControlDirectory != nil || runtime.authority != nil {
		if err := runtime.openControlDirectory(); err != nil {
			return err
		}
	}
	if err := runtime.openCatalogDrainService(manifest, runtime.authority); err != nil {
		return err
	}
	if err := runtime.openSourceTopologyService(manifest); err != nil {
		return err
	}
	handshakeDeadline := servicetls.FixedDeadline(config.TLSHandshakeTimeout)
	readDeadline := servicetls.FixedDeadline(time.Duration(manifest.Bounds.ReadTimeout) * time.Millisecond)
	writeDeadline := servicetls.FixedDeadline(time.Duration(manifest.Bounds.WriteTimeout) * time.Millisecond)
	dial := func(ctx context.Context, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	shardEndpoints := manifest.Shards
	if runtime.controlDirectory != nil {
		shardEndpoints = mergeGatewayShardControlEndpoints(
			shardEndpoints, controlDirectoryShardEndpoints(runtime.controlDirectory),
		)
	}
	shardOpener, err := newGatewayShardControlOpener(
		profile, handshakeDeadline, dial, shardEndpoints, int(manifest.Bounds.MaxConnections),
	)
	if err != nil {
		return fmt.Errorf("open shard control transport: %w", err)
	}
	runtime.controlOpener = shardOpener
	runtime.controlHandshakeDeadline = handshakeDeadline
	runtime.controlReadDeadline = readDeadline
	runtime.controlWriteDeadline = writeDeadline
	// Participant-only gateways do not run replica controllers, but their
	// catalog authority may still need to collect an authenticated live
	// participant cut from another gateway while an operator drains a node.
	// Build the exact-incarnation gateway-control opener before the early return
	// so the participant scanner has the same endpoint and key fences as the
	// controller-enabled runtime.
	trust := profile.LocalIdentity().TrustDomain
	gatewayEndpoints := manifest.Gateways
	if runtime.controlDirectory != nil {
		gatewayEndpoints = mergeGatewayControlEndpoints(
			gatewayEndpoints, controlDirectoryGatewayEndpoints(runtime.controlDirectory),
		)
	}
	drainer, clusterOpener, err := newGatewayClusterDrainCertifierWithOpener(
		trust, profile, handshakeDeadline, readDeadline, writeDeadline, dial,
		gatewayEndpoints, int(manifest.Bounds.MaxConcurrentDrains),
	)
	if err != nil {
		return fmt.Errorf("open catalog drain certifier: %w", err)
	}
	runtime.clusterControlOpener, runtime.drainCoordinator = clusterOpener, drainer
	if config.ControlParticipantOnly {
		// Participants do not run the scaling controller, but their operator
		// endpoint can still be the status reader. Keep the same authenticated
		// node aggregate available there so status does not silently discard
		// pacing evidence when a client is connected to a participant gateway.
		runtime.distributedMetrics, err = newGatewayDistributedMetrics(runtime.holder.Current(), shardOpener)
		if err != nil {
			return fmt.Errorf("open distributed metrics: %w", err)
		}
		if runtime.distributedMetrics != nil {
			if err := runtime.distributedMetrics.UpdateNodeAggregates(controlDirectoryMetricEndpoints(runtime.controlDirectory)); err != nil {
				return fmt.Errorf("add control-directory metric nodes: %w", err)
			}
			runtime.distributedMetricsConcurrency = min(runtime.distributedMetrics.Len(), int(manifest.Bounds.MaxConnections), 64)
		}
		runtime.clusterControlBackend, err = newScalingOperatorBackend(runtime.authority, runtime.authority, runtime.authority)
		if err == nil {
			runtime.clusterControlBackend.distributedMetrics = runtime.distributedMetrics
		}
		return err
	}
	if runtime.config.ScalingReadiness == nil {
		infoClient, infoErr := nodecontrol.NewNodeInfoClient(nodecontrol.NodeInfoClientOptions{Opener: shardOpener, TrustDomain: profile.LocalIdentity().TrustDomain, ReadDeadline: readDeadline, WriteDeadline: writeDeadline})
		if infoErr != nil {
			return infoErr
		}
		runtime.config.ScalingReadiness = scalingNodeReadiness{client: infoClient, domain: profile.LocalIdentity().TrustDomain}
	}

	if err := runtime.openScalingEnrollment(shardOpener, readDeadline, writeDeadline, manifest); err != nil {
		return err
	}
	if config.PGDDLSocket != "" {
		schemaDeadline := servicetls.FixedDeadline(2 * time.Minute)
		runtime.schemaDDL, err = newGatewaySchemaDDLRuntime(
			runtime.authority, runtime.replicated, shardOpener, schemaDeadline, schemaDeadline,
			config.CatalogSessionJournal+".schema-ddl", runtime.config.InternalAuthority,
			runtime.refreshLiveControlDirectory,
		)
		if err != nil {
			return fmt.Errorf("open schema DDL runtime: %w", err)
		}
		runtime.schemaDDL.logf = runtime.config.Logf
	}
	runtime.distributedMetrics, err = newGatewayDistributedMetrics(runtime.holder.Current(), shardOpener)
	if err != nil {
		return fmt.Errorf("open distributed metrics: %w", err)
	}
	if runtime.distributedMetrics != nil {
		if err := runtime.distributedMetrics.UpdateNodeAggregates(controlDirectoryMetricEndpoints(runtime.controlDirectory)); err != nil {
			return fmt.Errorf("add control-directory metric nodes: %w", err)
		}
		runtime.distributedMetricsConcurrency = min(runtime.distributedMetrics.Len(), int(manifest.Bounds.MaxConnections), 64)
	}
	runtime.splitRuntime, err = newGatewayServingSplitRuntime(gatewayServingSplitOptions{
		catalog: runtime.authority, drain: drainer, opener: shardOpener, tls: profile,
		shards: manifest.Shards, dial: dial, handshake: handshakeDeadline,
		read: readDeadline, write: writeDeadline,
		refresh: runtime.refreshLiveControlDirectory,
		protocol: max(time.Duration(manifest.Bounds.ReadTimeout)*time.Millisecond,
			time.Duration(manifest.Bounds.WriteTimeout)*time.Millisecond),
		connections: int(manifest.Bounds.MaxConnections), handshakes: int(manifest.Bounds.MaxHandshakes),
	})
	if err != nil {
		return fmt.Errorf("open serving split runtime: %w", err)
	}
	controls, err := newGatewayReplicaRemoteClients(gatewayReplicaRemoteClientOptions{
		Opener: shardOpener, ReadDeadline: readDeadline, WriteDeadline: writeDeadline,
		Authority: runtime.authority, Replicated: runtime.replicated, Drainer: drainer,
	})
	if err != nil {
		return fmt.Errorf("open replica remote clients: %w", err)
	}
	if config.BackupRepositoryPath != "" {
		runtime.backupRepository, err = clusterbackup.OpenBackupRepository(config.BackupRepositoryPath,
			clusterbackup.RepositoryLimits{MaxBackups: config.BackupMaxBackups,
				MaxArtifacts: config.BackupMaxArtifacts, MaxArtifactBytes: config.BackupMaxArtifactBytes,
				MaxDiskBytes: config.BackupMaxDiskBytes})
		if err != nil {
			return fmt.Errorf("open backup repository: %w", err)
		}
		gate, gateErr := serviceauthz.NewGate(runtime.config.Authorization)
		if gateErr != nil {
			return fmt.Errorf("open backup authorization: %w", gateErr)
		}
		runtime.backupOperator = &gatewayBackupOperatorRuntime{
			authority: runtime.authority, gate: gate, principal: runtime.config.InternalAuthority,
			repository: runtime.backupRepository, opener: shardOpener,
			observer: controls.HealthObservations, read: readDeadline, write: writeDeadline,
		}
	}
	splitFactory := runtime.hotSplitFactory
	if splitFactory == nil {
		splitFactory, err = runtime.newHotSplitFactory(manifest)
		if err != nil {
			return fmt.Errorf("open hot split factory: %w", err)
		}
		runtime.hotSplitFactory = splitFactory
	}
	if !splitFactory.BindOperationJournal(runtime.authority) {
		return fmt.Errorf("%w: hot split operation journal", hotshard.ErrInvalidPressureCut)
	}
	moveController, err := newGatewayReplicaMoveController(runtime.authority, runtime.replicated, controls)
	if err != nil {
		return fmt.Errorf("open replica move controller: %w", err)
	}
	runtime.moveController = moveController
	hotAuthorities := gatewayHotShardOperationAuthorities{splits: splitFactory, journal: runtime.authority}
	if len(manifest.Candidates) != 0 {
		hotAuthorities.moves = gatewayHotReplicaMoveFactory{observations: controls.HealthObservations, grants: runtime.authority}
		hotAuthorities.moveRun = moveController
	}
	if runtime.hotShardRuntime != nil && !runtime.hotShardRuntime.InstallOperationAuthorities(hotAuthorities) {
		return fmt.Errorf("%w: hot-shard operation authorities", hotshard.ErrInvalidPressureCut)
	}
	healthController, err := newGatewayReplicaHealthRuntime(
		runtime.authority, rebalance.ReplicatedFailureAuthority{Source: runtime.authority},
		controls.HealthObservations, manifest, moveController, runtime.authority, controls.GrantInstaller,
		runtime.authority, controls.Enroller,
	)
	if err != nil {
		return fmt.Errorf("open replica health controller: %w", err)
	}
	runtime.healthController = healthController
	healthObservations, ok := controls.HealthObservations.(gatewayReplicaHealthObservationClient)
	if !ok {
		return fmt.Errorf("%w: health-only replica observations unsupported", errGatewayReplicaHealth)
	}
	healthRevisions, err := newGatewayReplicaHealthRevisionController(
		runtime.authority, healthObservations, runtime.authority,
	)
	if err != nil {
		return fmt.Errorf("open replica health revisions: %w", err)
	}
	runtime.healthRevisions = healthRevisions
	if !runtime.config.ControlParticipantOnly {
		scalingController, scalingErr := NewScalingController(ScalingControllerOptions{
			Directory: runtime.authority, Writer: runtime.authority, Catalog: runtime.authority,
			ControllerNode: runtime.config.TLSProfile.LocalIdentity().Node,
			Moves:          runtime.moveController, Provisioner: runtime.config.ScalingProvisioner,
			Capacity: controls.Capacity, Observation: controls.HealthObservations, Readiness: runtime.config.ScalingReadiness,
			Enrollment: runtime.config.ScalingEnrollment, Drain: runtime,
			Interval: time.Duration(manifest.Bounds.ControllerInterval) * time.Millisecond,
			Logf:     runtime.config.Logf,
		})
		if scalingErr != nil {
			return fmt.Errorf("open scaling controller: %w", scalingErr)
		}
		runtime.scalingController = scalingController
		runtime.clusterControlBackend, scalingErr = NewScalingOperatorBackend(scalingController)
		if scalingErr != nil {
			return fmt.Errorf("open cluster control backend: %w", scalingErr)
		}
		runtime.clusterControlBackend.distributedMetrics = runtime.distributedMetrics
	}
	return nil
}

func (runtime *Runtime) startOptionalServices() error {
	if runtime == nil {
		return ErrInvalidConfig
	}
	if runtime.controlDirectory != nil && runtime.controlDirectoryDone == nil {
		done := make(chan struct{})
		runtime.controlDirectoryDone = done
		go runtime.runControlDirectory()
	}
	if runtime.routeSeedControl != nil {
		// A binding-changing catalog head revokes this frontend's route seed.
		// Stop public and control admission before settling the old session; the
		// next startup will recover from the durable seed and native-session
		// journal. This preserves the standalone gateway's quiesced handoff
		// fence for embedded frontends too.
		done := make(chan struct{})
		runtime.routeSeedDone = done
		go func() {
			defer close(done)
			select {
			case <-runtime.routeSeedControl.ShutdownRequired():
				runtime.cancel()
			case <-runtime.ctx.Done():
			}
		}()
	}
	controllerCtx := runtime.controllerContext
	if controllerCtx == nil {
		var err error
		controllerCtx, err = serviceauthz.WithAuthority(runtime.ctx, runtime.config.InternalAuthority)
		if err != nil {
			return fmt.Errorf("establish controller authority: %w", err)
		}
		runtime.controllerContext = controllerCtx
	}
	if runtime.controllerMetrics == nil {
		runtime.controllerMetrics = new(gatewayControllerMetrics)
	}
	controllerCtx = withGatewayControllerMetrics(controllerCtx, runtime.controllerMetrics)
	if service, ok := runtime.durable.(*replicatedDurableRequestService); ok && service.requests != nil {
		controllerCtx = withTopologyRecoveryDemand(controllerCtx, service.requests.RecoveryDemand())
	}
	runtime.controllerContext = controllerCtx
	if runtime.config.SchemaRolloutPlan != "" {
		started := time.Now()
		result, err := executeGatewaySchemaRollout(runtime.ctx, runtime.config.SchemaRolloutPlan,
			runtime.authority, runtime.controlOpener, runtime.controlReadDeadline,
			runtime.controlWriteDeadline, min(int(runtime.replicaControlManifest.Bounds.MaxConnections), 64))
		if err != nil {
			return fmt.Errorf("schema rollout: %w", err)
		}
		printGatewaySchemaRolloutResult(result, time.Since(started))
		if runtime.config.SchemaRolloutOnce {
			runtime.cancel()
			return nil
		}
	}
	if runtime.replicaControlManifest != nil {
		manifest := *runtime.replicaControlManifest
		if !runtime.config.ControlParticipantOnly {
			var err error
			runtime.replicaControllersDone, err = startGatewayReplicaControllers(
				controllerCtx, runtime.healthRevisions, runtime.moveController, runtime.healthController,
				time.Duration(manifest.Bounds.ControllerInterval)*time.Millisecond, runtime.config.Logf,
			)
			if err != nil {
				return fmt.Errorf("start replica controllers: %w", err)
			}
		}
		controlDone := make(chan error, 1)
		runtime.controlDone = controlDone
		go func() {
			listener := &gatewayCancellationListener{Listener: runtime.controlListener,
				ctx: runtime.ctx, cancel: runtime.cancel}
			serveErr := runtime.controlTLS.Serve(runtime.ctx, listener, servicetls.Limits{
				MaxConnections:    int(manifest.Bounds.MaxConnections),
				MaxHandshakes:     int(manifest.Bounds.MaxHandshakes),
				HandshakeDeadline: runtime.controlHandshakeDeadline,
			}, func(connectionContext context.Context, connection rafttransport.PeerConnection) {
				if err := runtime.serveGatewayControlConnection(connectionContext, connection); err != nil &&
					!errors.Is(err, context.Canceled) {
					runtime.config.Logf("gatewayruntime: catalog drain control: %v", err)
				}
			})
			controlDone <- errors.Join(listener.acceptErr, nonCanceledError(serveErr, context.Cause(runtime.ctx)))
			runtime.cancel()
		}()
	}
	if runtime.scalingController != nil {
		done := make(chan struct{})
		runtime.scalingDone = done
		go func() {
			defer close(done)
			runtime.scalingController.Run(controllerCtx)
		}()
	}
	servingContext := runtime.ctx
	// Authenticated public connections receive only their certificate principal.
	// The explicitly selected plaintext development endpoint uses the service
	// authority for native requests, as in the standalone serving path.
	if runtime.clientTLS == nil && runtime.data != nil {
		var err error
		servingContext, err = serviceauthz.WithAuthority(servingContext, runtime.config.InternalAuthority)
		if err != nil {
			return fmt.Errorf("establish serving authority: %w", err)
		}
	}
	servingContext = withGatewayControllerMetrics(servingContext, runtime.controllerMetrics)
	if runtime.ddlForwardOwner != nil {
		servingContext = context.WithValue(servingContext, gatewayDDLForwardContextKey{}, runtime.ddlForwardOwner)
	}
	if runtime.backupOperator != nil {
		servingContext = withGatewayBackupOperator(servingContext, runtime.backupOperator)
	}
	if runtime.distributedMetrics != nil {
		servingContext = withGatewayDistributedMetrics(servingContext, runtime.distributedMetrics)
		done := make(chan struct{})
		runtime.metricsDone = done
		go func() {
			defer close(done)
			if err := runtime.distributedMetrics.RunRefresh(runtime.ctx,
				distributedMetricsRefreshInterval(runtime.config.ControllerInterval),
				runtime.distributedMetricsConcurrency); err != nil && runtime.ctx.Err() == nil {
				runtime.config.Logf("gatewayruntime: distributed metrics refresh: %v", err)
				runtime.setServeError(err)
				runtime.cancel()
			}
		}()
	}
	if runtime.clusterControlBackend != nil {
		server := &clusterControlServer{backend: runtime.clusterControlBackend}
		if runtime.clientTLS != nil {
			server.authorize = func(ctx context.Context, required serviceauthz.Capability) bool {
				return runtime.clientTLS.Authorize(ctx, required, nil) == serviceauthz.DecisionAllow
			}
		}
		servingContext = withClusterControlServer(servingContext, server)
	}
	if runtime.config.ControllerLease != nil {
		done := make(chan struct{})
		runtime.controllerLeaseDone = done
		elector := runtime.config.ControllerLease
		go func() {
			defer close(done)
			_ = elector.Run(controllerCtx)
		}()
	}
	if runtime.hotShardRuntime != nil {
		runtime.hotShardDone = runGatewayHotShardPublisher(
			controllerCtx, runtime.hotShardRuntime, runtime.config.HotShardInterval, runtime.config.Logf,
		)
	}
	if runtime.splitRuntime != nil {
		done := make(chan struct{})
		runtime.splitControllerDone = done
		go func() {
			defer close(done)
			runServingSplitControllerWithLease(controllerCtx, runtime.authority,
				runtime.splitRuntime.controller, runtime.config.ControllerInterval,
				runtime.config.ControllerLease, runtime.config.Logf)
		}()
	}
	if runtime.ledgerScheduler != nil {
		done := make(chan struct{})
		runtime.ledgerControllerDone = done
		go func() {
			defer close(done)
			runLedgerSplitScheduler(controllerCtx, runtime.ledgerScheduler, runtime.config.ControllerInterval, runtime.config.Logf)
		}()
	}
	if service, ok := runtime.durable.(*replicatedDurableRequestService); ok && service.recovery != nil &&
		service.requests != nil {
		done := make(chan struct{})
		runtime.txnRecoveryDone = done
		demands := service.requests.RecoveryDemand().Demands()
		topology := service.requests.RecoveryDemand().TopologyDemands()
		go func() {
			defer close(done)
			runDurableRequestRecovery(controllerCtx, service.recovery, demands, topology,
				runtime.config.ControllerInterval, !runtime.config.ControlParticipantOnly,
				runtime.config.ControllerLease, runtime.config.Logf)
		}()
	}
	if runtime.authority != nil && runtime.replicaControlManifest != nil {
		done := make(chan struct{})
		runtime.jobMonitorDone = done
		go func() { defer close(done); runtime.monitorJobs(controllerCtx) }()
	}
	settle := runtime.settleSchema
	if runtime.schemaDDL != nil {
		settle = runtime.schemaDDL.Recover
	}
	if settle != nil {
		recovery := &schemaRecovery{ctx: controllerCtx, attempt: settle,
			leaders: runtime.config.GroupLeaders, logf: runtime.config.Logf}
		runtime.schemaRecovery.Store(recovery)
		if runtime.schemaDDL != nil {
			runtime.schemaDDL.recovery = recovery
		}
		runtime.exec.OnSchemaRefusal(recovery.start)
		recovery.start()
	}
	runtime.servingContext = servingContext
	return nil
}

// distributedMetricsMinimumRefresh bounds observational metrics polling. Each
// refresh reads every (group, member) slot and node aggregate over its own
// authenticated shard-control exchange, so tying it to a fast controller
// cadence multiplied control traffic without informing any control decision:
// its only readers are cluster status and the metrics endpoint.
const distributedMetricsMinimumRefresh = time.Second

func distributedMetricsRefreshInterval(controllerInterval time.Duration) time.Duration {
	return max(controllerInterval, distributedMetricsMinimumRefresh)
}
