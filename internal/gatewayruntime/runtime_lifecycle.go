package gatewayruntime

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/pgwire"
)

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
		writeService, ok := runtime.durable.(postgresDurableService)
		if !ok {
			runtime.setServeError(fmt.Errorf("gatewayruntime: PostgreSQL requires durable write service"))
			return
		}
		writer, err := openPostgresTableWriters(
			runtime.config.CatalogSessionJournal+".pg-writes",
			runtime.config.InternalAuthority, writeService,
		)
		if err != nil {
			runtime.setServeError(err)
			return
		}
		runtime.pgWriter = writer
		writerDone := make(chan struct{})
		runtime.pgWriterDone = writerDone
		go func() {
			defer close(writerDone)
			writer.Run(runtime.ctx)
		}()
		var interactive *gateway.InteractiveCommitter
		if runtime.replicated != nil && runtime.holder != nil {
			interactive, err = runtime.openInteractiveCommitter()
			if err != nil {
				runtime.setServeError(err)
				return
			}
		}
		pg, err := startGatewayPostgreSQLWithOptions(runtime.ctx, PGEndpointOptions{
			Address:        runtime.config.PGListenAddress,
			TLSConfig:      runtime.config.PGTLSConfig,
			Users:          runtime.config.PGUsers,
			Database:       runtime.config.PGDatabase,
			MaxConnections: runtime.config.PGMaxConnections,
			DistributedTxn: interactive,
		}, runtime.exec, runtime.config.InternalAuthority, writer.Write, logf, runtime.frontend, runtime.pgDDL)
		if err != nil {
			runtime.setServeError(err)
			return
		}
		runtime.pg = pg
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
		}
		obsSrc.NodeMetrics = runtime.config.NodeMetrics
		if pgMetrics, ok := runtime.pg.(interface{ MetricsSnapshot() pgwire.MetricsSnapshot }); ok {
			obsSrc.PGWire = pgMetrics.MetricsSnapshot
		}
		obsHandler := NewObservabilityHandler(obsSrc)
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

// openInteractiveCommitter builds the commit side of the PostgreSQL
// endpoint's interactive transactions on the same durable request service the
// autocommit path uses. Each COMMIT is one request on the replicated request
// ledger. The only local state is the persisted identity of its issuer lanes,
// which the gateway owns under its internal authority like the direct
// autocommit pool: a restart reopens the same lanes and reads each lane's
// next sequence from the ledger.
func (runtime *Runtime) openInteractiveCommitter() (*gateway.InteractiveCommitter, error) {
	service, ok := runtime.durable.(*replicatedDurableRequestService)
	if !ok || service == nil || service.executor == nil || service.issuers == nil {
		return nil, fmt.Errorf("gatewayruntime: interactive transactions require the durable request service")
	}
	var refresh gateway.RefreshFunc
	if runtime.authority != nil {
		refresh = runtime.authority.Refresh
	}
	reader, err := gateway.NewReplicatedKeyReader(gateway.ReplicatedKeyReaderOptions{
		Catalog: runtime.holder, Executor: runtime.replicated, Refresh: refresh,
		Authority: runtime.config.InternalAuthority,
	})
	if err != nil {
		return nil, err
	}
	authority := runtime.config.InternalAuthority
	tenant, err := authenticatedIssuerTenantFor(authority)
	if err != nil {
		return nil, err
	}
	if runtime.config.CatalogSessionJournal == "" {
		return nil, fmt.Errorf("gatewayruntime: interactive transactions require a catalog session journal")
	}
	lanes, err := openInteractiveLaneStore(runtime.config.CatalogSessionJournal+".interactive-lanes",
		authority, gateway.DefaultInteractiveCommitLanes)
	if err != nil {
		return nil, fmt.Errorf("gatewayruntime: open interactive commit lanes: %w", err)
	}
	committer, err := gateway.NewInteractiveCommitter(gateway.InteractiveCommitterOptions{
		Requests: service.executor, Reader: reader, Tenant: tenant[:],
		OpenLane: lanes.opener(service.issuers), Lanes: gateway.DefaultInteractiveCommitLanes,
		Logf: runtime.config.Logf,
	})
	if err != nil {
		_ = lanes.Close()
		return nil, err
	}
	runtime.interactive, runtime.interactiveLanes = committer, lanes
	return committer, nil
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
	// PostgreSQL sessions can retain reply leases and native write outboxes.
	// Join sessions before closing writers, then stop every controller/observer
	// before a live catalog session rollover or terminal seed handoff is retired.
	if runtime.pg != nil {
		runtime.setDrainError(runtime.pg.Close())
	}
	if runtime.observabilityHTTP != nil {
		runtime.setDrainError(stopGatewayObservabilityHTTP(runtime.observabilityHTTP, runtime.observabilityDone))
	}
	if runtime.interactive != nil {
		runtime.interactive.Close()
	}
	if runtime.interactiveLanes != nil {
		runtime.setDrainError(runtime.interactiveLanes.Close())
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
	if runtime.txnRecoveryDone != nil {
		<-runtime.txnRecoveryDone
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
	// Recovery identities remain exclusively owned until every frontend user,
	// route handoff and owned transport has finished closing. Keep the lock
	// file itself: unlinking it would let a concurrent opener lock a new inode.
	if runtime.journalLock != nil {
		err = errors.Join(err, storeio.UnlockWriter(runtime.journalLock), runtime.journalLock.Close())
	}
	return err
}
