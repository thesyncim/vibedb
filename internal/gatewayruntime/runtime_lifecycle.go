package gatewayruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/pgwire"
)

const (
	defaultDistributedTxnGCInterval = 5 * time.Second

	// DefaultDistributedTxnIdleTimeout is the safe production default for
	// InteractiveCoordinator.IdleTimeout when Config.DistributedTxnIdleTimeout
	// is zero. It ensures abandoned interactive transactions cannot hold
	// participant intents, pin SafeGCTimestamp, or stall split/move barriers
	// indefinitely without disrupting normal interactive clients.
	DefaultDistributedTxnIdleTimeout = 5 * time.Minute

	// DefaultDistributedTxnMaxLifetime is the safe production default for
	// InteractiveCoordinator.MaxLifetime when Config.DistributedTxnMaxLifetime
	// is zero.
	DefaultDistributedTxnMaxLifetime = 30 * time.Minute

	// DisableDistributedTxnTimeout explicitly disables coordinator-level
	// IdleTimeout or MaxLifetime expiration in Config.
	DisableDistributedTxnTimeout = -1
)

func resolveDistributedTxnTimeout(configured, fallback time.Duration) time.Duration {
	if configured < 0 {
		return 0
	}
	if configured == 0 {
		return fallback
	}
	return configured
}

func (runtime *Runtime) runServe() {
	// Every exit, including partial optional-service startup, cancels and joins
	// all users before publishing drain completion or releasing their transport.
	defer runtime.finishDrain()
	// A durable NodeDraining cut may have been restored before Serve starts.
	// Close only the public listener now; optional controls and their contexts
	// remain live for the final decommission acknowledgement.
	if runtime.frontend != nil && runtime.frontend.isDraining() {
		runtime.BeginFrontendDrain()
	}
	logf := runtime.config.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	if err := runtime.startOptionalServices(); err != nil {
		runtime.setServeError(err)
		return
	}
	if runtime.ctx.Err() != nil {
		return
	}

	// The caller may own the PostgreSQL listener separately in an embedded
	// composition. The command configuration uses the same lifecycle and keeps
	// this optional endpoint under the frontend's cancellation context.
	if runtime.config.PGListenAddress != "" {
		if err := runtime.preparePostgreSQL(); err != nil {
			runtime.setServeError(err)
			return
		}
		pg, err := servePGServer(runtime.ctx, runtime.pgPrepared, *runtime.pgOptions, logf, runtime.frontend, runtime.pgPort)
		if runtime.pgPort != nil {
			runtime.setDrainError(runtime.pgPort.close())
			runtime.pgPort = nil
		}
		if err != nil {
			if owned := runtime.notifyBus.Swap(nil); owned != nil {
				_ = owned.Close()
			}
			runtime.setServeError(err)
			return
		}
		runtime.pgPrepared = nil
		if runtime.frontend != nil {
			runtime.frontend.bindPG(pg)
		}
	}

	if runtime.config.MetricsHTTPListenAddress != "" {
		obsSrc := ObservabilitySource{
			Alive: func() bool { return runtime.ctx.Err() == nil },
			Ready: func() (bool, string) {
				if runtime.ctx.Err() != nil {
					return false, "closing"
				}
				if runtime.frontend != nil && runtime.frontend.isDraining() {
					return false, "draining"
				}
				if runtime.holder == nil || runtime.holder.Current() == nil {
					return false, "no_catalog"
				}
				return true, ""
			},
			Metrics: func() gateway.MetricsSnapshot {
				if runtime.exec == nil {
					return gateway.MetricsSnapshot{}
				}
				return runtime.exec.Metrics()
			},
			Dist:       func() *gateway.DistributedMetrics { return runtime.distributedMetrics },
			Controller: func() *gatewayControllerMetrics { return runtime.controllerMetrics },
			DurableRequests: func() gateway.DurableRequestStallSnapshot {
				service, _ := runtime.durable.(*replicatedDurableRequestService)
				return service.stallSnapshot()
			},
			TxnRecovery: func() gateway.DurableRequestRecoverySnapshot {
				service, _ := runtime.durable.(*replicatedDurableRequestService)
				return service.recoverySnapshot()
			},
		}
		if runtime.replicated != nil {
			obsSrc.ReadServing = runtime.replicated.ReadServingSnapshot
		}
		if runtime.config.TLSProfile != nil {
			obsSrc.TLS = append(obsSrc.TLS, ObservedTLSProfile{Name: "gateway", Profile: runtime.config.TLSProfile})
		}
		if runtime.config.NodeTLSProfile != nil {
			obsSrc.TLS = append(obsSrc.TLS, ObservedTLSProfile{Name: "node", Profile: runtime.config.NodeTLSProfile})
		}
		if runtime.config.ControllerLease != nil {
			obsSrc.ControllerLease = runtime.config.ControllerLease.Status
		}
		if runtime.config.ResourceGuard != nil {
			// A scrape refreshes a sample older than the sample interval, so an
			// idle node reports current memory rather than its last admitted
			// request's sample.
			guard := runtime.config.ResourceGuard
			obsSrc.ResourceGuard = func() resourceguard.Snapshot {
				guard.MaybeRefresh()
				return guard.Snapshot()
			}
			if dg := guard.DiskGuard(); dg != nil {
				obsSrc.DiskGuard = func() *resourceguard.DiskSpaceGuard {
					dg.MaybeRefresh()
					return dg
				}
			}
		}
		obsSrc.NodeMetrics = runtime.config.NodeMetrics
		if pgMetrics, ok := runtime.pg.(interface{ MetricsSnapshot() pgwire.MetricsSnapshot }); ok {
			obsSrc.PGWire = pgMetrics.MetricsSnapshot
		}
		if runtime.distCoord != nil {
			coord := runtime.distCoord
			obsSrc.InteractiveTxn = func() InteractiveTxnMetricsSnapshot {
				return InteractiveTxnMetricsSnapshot{
					Active: coord.ActiveTxnCount(),
					Begun:  coord.BegunTxnCount(),
					Reaped: coord.ReapedCount(),
				}
			}
		}
		upgradeCoord := runtime.config.UpgradeCoordinator
		if upgradeCoord == nil {
			var upgradeStore UpgradeStateStore
			statePath := runtime.config.UpgradeStatePath
			if statePath == "" && runtime.config.CatalogSessionJournal != "" {
				statePath = runtime.config.CatalogSessionJournal + ".upgrade-state"
			}
			if statePath != "" {
				fileStore, storeErr := NewFileUpgradeStateStore(statePath)
				if storeErr != nil {
					runtime.setServeError(storeErr)
					return
				}
				upgradeStore = fileStore
			} else {
				upgradeStore = NewMemoryUpgradeStateStore()
			}
			nodeID := fmt.Sprintf("%x", runtime.config.InternalAuthority.Node)
			if runtime.config.InternalAuthority.Node == ([16]byte{}) {
				nodeID = "gateway-local"
			}
			var initErr error
			upgradeCoord, initErr = NewUpgradeCoordinator(runtime.ctx, UpgradeCoordinatorConfig{
				NodeID:    nodeID,
				Endpoint:  runtime.config.MetricsHTTPListenAddress,
				Store:     upgradeStore,
				TLSConfig: runtime.config.MetricsHTTPTLSConfig,
				IsDraining: func() bool {
					return runtime.frontend != nil && runtime.frontend.isDraining()
				},
			})
			if initErr != nil {
				runtime.setServeError(initErr)
				return
			}
		}
		runtime.upgradeCoordinator = upgradeCoord
		obsSrc.UpgradeCoordinator = upgradeCoord
		obsHandler := runtime.newObservabilityHTTPHandler(obsSrc)
		obsSrv, obsLn, obsDone, err := startGatewayObservabilityHTTP(
			runtime.ctx, runtime.config.MetricsHTTPListenAddress,
			runtime.config.MetricsHTTPTLSConfig, obsHandler, logf,
		)
		if err != nil {
			runtime.setServeError(err)
			return
		}
		runtime.observabilityHTTP = obsSrv
		runtime.observabilityListener = obsLn
		runtime.observabilityDone = obsDone
	}

	if runtime.ctx.Err() != nil {
		return
	}
	close(runtime.ready)
	logf("vibedb-gateway serving catalog generation %d on %s",
		runtime.holder.Current().Generation(), runtime.listener.Addr())
	var err error
	frontendListener := &frontendAdmissionListener{Listener: runtime.listener, frontend: runtime.frontend}
	if runtime.clientTLS != nil {
		err = serveAuthenticatedGatewayDurableData(runtime.servingContext, frontendListener,
			runtime.exec, runtime.data, runtime.durable, runtime.clientTLS,
			gatewayClientTLSLimits(runtime.config), logf)
	} else {
		err = serveGatewayDurableData(runtime.servingContext, frontendListener,
			runtime.exec, runtime.data, runtime.durable, logf)
	}
	runtime.setServeError(nonCanceledError(err, context.Cause(runtime.ctx)))
}

func (runtime *Runtime) distributedTxnInstanceSalt() [16]byte {
	if runtime.config.CatalogClientID != (replication.ID128{}) {
		return [16]byte(runtime.config.CatalogClientID)
	}
	if runtime.config.CatalogSessionJournal != "" {
		sum := sha256.Sum256([]byte("vibedb.gatewayruntime.disttxn.salt:" + runtime.config.CatalogSessionJournal))
		var salt [16]byte
		copy(salt[:], sum[:16])
		return salt
	}
	return [16]byte{}
}

func (runtime *Runtime) openDistributedTxnCoordinator() (*distributedtxn.InteractiveCoordinator, error) {
	var (
		decisions     distributedtxn.DecisionStore
		openedJournal *distributedtxn.Journal
	)
	if runtime.config.CatalogSessionJournal != "" {
		journal, err := distributedtxn.OpenJournal(runtime.config.CatalogSessionJournal + ".txn-decisions")
		if err != nil {
			return nil, fmt.Errorf("gatewayruntime: open distributed transaction decision journal: %w", err)
		}
		openedJournal = journal
		decisions = journal
	} else {
		decisions = distributedtxn.NewMemoryDecisionStore()
	}
	closeOnErr := func() {
		if openedJournal != nil {
			_ = openedJournal.Close()
		}
	}

	var refresh gateway.RefreshFunc
	if runtime.authority != nil {
		refresh = runtime.authority.Refresh
	}
	// Large transactions spill to unlinked scratch files beside the
	// gateway's durable state, not to a possibly small temporary volume.
	scratchDir := ""
	if runtime.config.CatalogSessionJournal != "" {
		scratchDir = filepath.Dir(runtime.config.CatalogSessionJournal)
	}
	participantStore, err := gateway.NewReplicatedShardParticipantStore(gateway.ReplicatedShardParticipantStoreOptions{
		ScratchDir:   scratchDir,
		Catalog:      runtime.holder,
		Executor:     runtime.replicated,
		Refresh:      refresh,
		Authority:    runtime.config.InternalAuthority,
		InstanceSalt: runtime.distributedTxnInstanceSalt(),
	})
	if err != nil {
		closeOnErr()
		return nil, err
	}

	idleTimeout := resolveDistributedTxnTimeout(runtime.config.DistributedTxnIdleTimeout, DefaultDistributedTxnIdleTimeout)
	maxLifetime := resolveDistributedTxnTimeout(runtime.config.DistributedTxnMaxLifetime, DefaultDistributedTxnMaxLifetime)
	distCoord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        runtime.exec.HLCClock(),
		Decisions:    decisions,
		Participants: participantStore,
		Isolation:    distributedtxn.IsolationSerializable,
		IdleTimeout:  idleTimeout,
		MaxLifetime:  maxLifetime,
		ReapInterval: runtime.config.DistributedTxnReapInterval,
		ScratchDir:   scratchDir,
	})
	if err != nil {
		closeOnErr()
		return nil, err
	}

	// Resolve any in-doubt, committed, or aborted 2PC transactions persisted by a
	// previous gateway incarnation before admitting new client sessions.
	if err := distCoord.Recover(runtime.ctx); err != nil {
		closeOnErr()
		return nil, fmt.Errorf("gatewayruntime: distributed transaction recovery: %w", err)
	}

	runtime.distDecisionJournal = openedJournal
	runtime.distParticipants = participantStore
	runtime.distCoord = distCoord
	distCoord.StartReaper(runtime.ctx)

	gcInterval := runtime.config.DistributedTxnGCInterval
	if gcInterval <= 0 {
		gcInterval = defaultDistributedTxnGCInterval
	}
	gcRetention := runtime.config.DistributedTxnGCRetention
	gcDone := make(chan struct{})
	runtime.distMVCCGCDone = gcDone
	go func() {
		defer close(gcDone)
		ticker := time.NewTicker(gcInterval)
		defer ticker.Stop()
		for {
			select {
			case <-runtime.ctx.Done():
				return
			case <-ticker.C:
				if safeTS := distCoord.SafeGCTimestamp(gcRetention); !safeTS.IsEmpty() {
					participantStore.GC(safeTS)
				}
				if openedJournal != nil && openedJournal.CompactionOpportunity().Recommended {
					_ = openedJournal.Compact()
				}
			}
		}
	}()

	return distCoord, nil
}

func gatewayClientTLSLimits(config Config) gateway.ClientTLSLimits {
	return gateway.ClientTLSLimits{
		MaxConnections:    config.MaxConnections,
		MaxHandshakes:     config.MaxHandshakes,
		HandshakeDeadline: servicetls.FixedDeadline(config.TLSHandshakeTimeout),
	}
}

func (runtime *Runtime) setServeError(err error) {
	if err == nil {
		return
	}
	runtime.serveMu.Lock()
	runtime.serveErr = errors.Join(runtime.serveErr, err)
	runtime.serveMu.Unlock()
}

func (runtime *Runtime) closeListeners() error {
	if runtime == nil {
		return nil
	}
	var err error
	err = errors.Join(err, closeGatewayListener(runtime.listener))
	err = errors.Join(err, closeGatewayListener(runtime.controlListener))
	if bus := runtime.notifyBus.Swap(nil); bus != nil {
		err = errors.Join(err, bus.Close())
	}
	return err
}

func closeGatewayListener(listener net.Listener) error {
	if listener == nil {
		return nil
	}
	err := listener.Close()
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

func (runtime *Runtime) waitOptionalServices() {
	if runtime == nil {
		return
	}
	if runtime.pgPort != nil {
		runtime.setDrainError(runtime.pgPort.close())
		runtime.pgPort = nil
	}
	// PostgreSQL sessions can retain reply leases and native write outboxes.
	// Join sessions before closing writers, then stop every controller/observer
	// before a live catalog session rollover or terminal seed handoff is retired.
	if runtime.pg != nil {
		runtime.setDrainError(runtime.pg.Close())
	}
	if bus := runtime.notifyBus.Swap(nil); bus != nil {
		runtime.setDrainError(bus.Close())
	}
	if runtime.distCoord != nil {
		runtime.setDrainError(runtime.distCoord.Close())
	}
	if runtime.distMVCCGCDone != nil {
		<-runtime.distMVCCGCDone
	}
	if runtime.observabilityHTTP != nil {
		if err := stopGatewayObservabilityHTTP(runtime.observabilityHTTP, runtime.observabilityDone); err != nil {
			runtime.setDrainError(fmt.Errorf("stop observability HTTP: %w", err))
		}
	}
	if runtime.liveObs != nil {
		if err := runtime.liveObs.Shutdown(nil); err != nil {
			runtime.setDrainError(fmt.Errorf("shutdown live observability: %w", err))
		}
	}
	if runtime.pgWriter != nil {
		runtime.setDrainError(runtime.pgWriter.Close())
	}
	if runtime.pgWriterDone != nil {
		<-runtime.pgWriterDone
	}
	if runtime.controlDone != nil {
		runtime.setServeError(<-runtime.controlDone)
	}
	if runtime.replicaControllersDone != nil {
		<-runtime.replicaControllersDone
	}
	if runtime.scalingDone != nil {
		<-runtime.scalingDone
	}
	if runtime.splitControllerDone != nil {
		<-runtime.splitControllerDone
	}
	if runtime.ledgerControllerDone != nil {
		<-runtime.ledgerControllerDone
	}
	if runtime.txnRecoveryDone != nil {
		<-runtime.txnRecoveryDone
	}
	if runtime.jobMonitorDone != nil {
		<-runtime.jobMonitorDone
	}
	if runtime.controllerLeaseDone != nil {
		<-runtime.controllerLeaseDone
	}
	if runtime.hotShardDone != nil {
		<-runtime.hotShardDone
	}
	if runtime.metricsDone != nil {
		<-runtime.metricsDone
	}
	if runtime.controlDirectoryDone != nil {
		<-runtime.controlDirectoryDone
	}
	if runtime.routeSeedDone != nil {
		<-runtime.routeSeedDone
	}
	if runtime.routeSeedControl != nil {
		if required, err := completeReplicatedCatalogRouteSeedHandoff(
			runtime.routeSeedControl, runtime.config.CatalogAttempts, runtime.config.CatalogAttemptTimeout,
		); required && err != nil {
			runtime.setDrainError(err)
		}
	}
}

func (runtime *Runtime) closeResources() error {
	if runtime == nil {
		return nil
	}
	var err error
	err = errors.Join(err, closeGatewayListener(runtime.listener))
	err = errors.Join(err, closeGatewayListener(runtime.controlListener))
	if bus := runtime.notifyBus.Swap(nil); bus != nil {
		err = errors.Join(err, bus.Close())
	}
	if runtime.splitRuntime != nil {
		err = errors.Join(err, runtime.splitRuntime.Close())
	}
	if runtime.backupRepository != nil {
		err = errors.Join(err, runtime.backupRepository.Close())
	}
	if runtime.controlOpener != nil {
		err = errors.Join(err, runtime.controlOpener.Close())
	}
	if runtime.replicatedPool != nil {
		err = errors.Join(err, runtime.replicatedPool.Close())
	}
	if runtime.shardTLS != nil {
		err = errors.Join(err, runtime.shardTLS.Close())
	}
	if runtime.ddlForwardTLS != nil {
		err = errors.Join(err, runtime.ddlForwardTLS.Close())
	}
	if runtime.distCoord != nil {
		err = errors.Join(err, runtime.distCoord.Close())
	}
	if runtime.distDecisionJournal != nil {
		err = errors.Join(err, runtime.distDecisionJournal.Close())
	}
	if runtime.liveObs != nil {
		err = errors.Join(err, runtime.liveObs.Shutdown(nil))
	}
	// Recovery identities remain exclusively owned until every frontend user,
	// route handoff and owned transport has finished closing. Keep the lock
	// file itself: unlinking it would let a concurrent opener lock a new inode.
	if runtime.journalLock != nil {
		err = errors.Join(err, storeio.UnlockWriter(runtime.journalLock), runtime.journalLock.Close())
	}
	return err
}

// preparePostgreSQL recovers SQL state without binding the public endpoint.
// Promotion calls it during private preflight. Regular starts do it in Serve.
func (runtime *Runtime) preparePostgreSQL() error {
	if runtime.pgPrepared != nil {
		return nil
	}
	writeService, ok := runtime.durable.(postgresDurableService)
	if !ok {
		return fmt.Errorf("gatewayruntime: PostgreSQL requires durable write service")
	}
	writer, err := openPostgresTableWriters(
		runtime.config.CatalogSessionJournal+".pg-writes",
		runtime.config.InternalAuthority, writeService,
	)
	if err != nil {
		return err
	}
	runtime.pgWriter = writer

	writerDone := make(chan struct{})
	runtime.pgWriterDone = writerDone
	go func() {
		defer close(writerDone)
		writer.Run(runtime.ctx)
	}()
	var distCoord *distributedtxn.InteractiveCoordinator
	if runtime.replicated != nil && runtime.holder != nil {
		distCoord, err = runtime.openDistributedTxnCoordinator()
		if err != nil {
			return err
		}
	}
	var viewStore gateway.DistributedViewStore
	var statsStore gateway.DistributedStatisticsStore
	rbacStore := runtime.config.RBACStore
	if runtime.config.CatalogSessionJournal != "" {
		viewStore, err = gateway.NewFileViewStore(runtime.config.CatalogSessionJournal + ".views")
		if err != nil {
			return err
		}
		statsStore, err = gateway.NewFileStatisticsStore(runtime.config.CatalogSessionJournal + ".stats")
		if err != nil {
			return err
		}
		if rbacStore == nil {
			rbacStore, err = NewFileRBACStore(runtime.config.CatalogSessionJournal + ".rbac")
			if err != nil {
				return err
			}
		}
	}
	notifyBus := runtime.openClusterNotificationBus(runtime.config.Logf)
	runtime.pgOptions = &PGEndpointOptions{
		JobAuthority:                    runtime.authority,
		Address:                         runtime.config.PGListenAddress,
		TLSConfig:                       runtime.config.PGTLSConfig,
		Users:                           runtime.config.PGUsers,
		Database:                        runtime.config.PGDatabase,
		MaxConnections:                  runtime.config.PGMaxConnections,
		IdleInTransactionSessionTimeout: runtime.config.PGIdleInTransactionSessionTimeout,
		StatementTimeout:                runtime.config.PGStatementTimeout,
		DistributedTxn:                  distCoord,
		ViewStore:                       viewStore,
		StatsStore:                      statsStore,
		NotificationBus:                 notifyBus,
		RBACStore:                       rbacStore,
		DDLBatch:                        runtime.pgDDLBatch,
	}
	server, err := preparePGServer(runtime.ctx, *runtime.pgOptions, runtime.exec, runtime.config.InternalAuthority, writer.Write, runtime.pgDDL)
	if err != nil {
		return err
	}
	runtime.pg = server
	runtime.pgPrepared = server
	if runtime.config.Prepared != nil {
		if writer.direct != nil {
			if err := writer.direct.prepareFirstIssuer(runtime.ctx); err != nil {
				return fmt.Errorf("private SQL issuer readiness: %w", err)
			}
		}
		if err := checkPrivatePG(runtime.ctx, server, *runtime.pgOptions); err != nil {
			return fmt.Errorf("private SQL readiness: %w", err)
		}
	}
	return nil
}
