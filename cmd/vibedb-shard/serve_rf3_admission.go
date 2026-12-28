package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// run owns the peer and joins it after all request paths have stopped.
func (s *rf3Services) run(parent context.Context) (resultErr error) {
	peer := s.execution.peer
	a := rf3Admission{rf3Services: s}
	events := &a.events
	peerCtx, stopPeer := context.WithCancelCause(context.Background())
	peerDone := make(chan error, 1)
	events.peer, events.initial = peerDone, &s.initial
	go func() { peerDone <- peer.Run(peerCtx) }()
	// Once started, this defer is the sole owner join on every return path,
	// including failures while binding local canonical sources below.
	defer func() {
		stopPeer(context.Canceled)
		if events.peer != nil {
			resultErr = errors.Join(resultErr, componentShutdownError(<-events.peer))
		}
		resultErr = finishRF3Serving(resultErr, s.execution.lanes, s.execution.registry)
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
	if s.nodeEnrollment != nil {
		recoveryCtx, cancelRecovery := context.WithTimeout(parent, rf3EnrollmentRecoveryTimeout)
		err := s.node.learner.RecoverInstalled(recoveryCtx)
		cancelRecovery()
		if err != nil {
			return err
		}
	}
	pulseDone := make(chan struct{})
	go runRF3Pulse(peerCtx, s.execution.pulse, pulseDone)
	if s.manifest.promotedStart {
		done := make(chan struct{})
		go runRF3PromotionCampaign(peerCtx, peer.Owners(), s.groups.identities, done)
		defer func() { stopPeer(context.Canceled); <-done }()
	}
	defer func() { stopPeer(context.Canceled); <-pulseDone }()
	if s.manifest.CatalogGenesis != nil {
		genesisCtx, cancel := context.WithCancel(parent)
		events.genesis = s.startGenesis(genesisCtx)
		// The initializer can still be using the journal on a startup failure.
		defer func() {
			cancel()
			if events.genesis != nil {
				resultErr = errors.Join(resultErr, componentShutdownError(<-events.genesis, context.Cause(genesisCtx)))
			}
		}()
	}
	if err := s.bindCatalog(); err != nil {
		return err
	}
	return a.serve(parent)
}

func (s *rf3Services) startGenesis(parent context.Context) <-chan error {
	cfg := s.manifest.CatalogGenesis
	group, ok := rf3CatalogGenesisGroup(*cfg)
	if !ok {
		return nil
	}
	for i, id := range s.groups.identities {
		if id.Group == group {
			return startRF3CatalogGenesis(parent, cfg, s.execution.peer.Owners(), s.journal, s.profile.LocalIdentity().Node, id, s.groups.commands[i])
		}
	}
	return nil
}

func (s *rf3Services) bindCatalog() error {
	peer := s.execution.peer
	if s.owner != nil {
		s.canonicalRows = newRF3DynamicCatalogRows(peer.Owners(), s.owner.store)
	}
	if s.gateway != nil {
		if err := s.gateway.bindCanonicalRows(peer, s.groups.identities); err != nil {
			return err
		}
		s.gateway.config.AbortLookup = func(open gatewayruntime.ReceiptOpener, authority serviceauthz.Authority) gateway.SplitAbortLookup {
			return rf3AbortLookup(s.gate, authority, s.restores.operations, s.inventory, s.frontendProfile, open)
		}
		s.gateway.config.GroupLeaders = s.execution.progress.Leaders
		s.gateway.config.LocalCommit = func(open gatewayruntime.ReceiptOpener) gateway.DirectCommitLookup {
			return rf3DirectCommitLookup(s.gate, s.node.schemas, s.registry, s.restores.operations, s.inventory, s.frontendProfile, open)
		}
		if s.canonicalRows == nil {
			s.canonicalRows = s.gateway.config.CanonicalFrontendDrainRuntimeRows
		}
	}
	if s.canonicalRows == nil && (s.gateway != nil || s.server != nil) {
		// Before the first election the local leader-aware optimization may
		// have no rows. Bind the retained catalog owner so a first-start
		// leader does not dial its unopened gateway for the initial cut.
		rows, err := bindRF3RetainedCatalogRows(peer, &s.prepared, s.groups.commands)
		if err != nil {
			return err
		}
		s.canonicalRows = rows
		if s.gateway != nil {
			s.gateway.config.CanonicalFrontendDrainRuntimeRows = s.canonicalRows
		}
	}
	return nil
}

// rf3Admission tracks only live work. wait clears completed event channels
// so shutdown never tries to join the same goroutine twice.
type rf3Admission struct {
	*rf3Services
	events                                               rf3ServingEvents
	controlAdmission, snapshotAdmission, nativeAdmission *rf3AcceptReadyListener
	stopNative, stopSnapshot, stopControl, stopGateway   context.CancelCauseFunc
	stopEnrollment                                       context.CancelFunc
	archiver                                             *pitrShardArchiver
}

func (a *rf3Admission) serve(parent context.Context) (resultErr error) {
	if a.gateway != nil && a.promotionReady != nil && !a.gateway.config.ControlParticipantOnly {
		// Only the first child inherits the supervisor's reply pipe. Validate
		// it before starting any listener or recovery goroutine.
		ack := os.NewFile(3, "promotion-ack")
		if ack == nil {
			return errors.New("missing promotion pipe")
		}
		// The gateway closes this pipe after the promotion tail. Release it
		// here as well if startup stops before the gateway consumes it.
		defer func() {
			if err := ack.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
				resultErr = errors.Join(resultErr, err)
			}
		}()
		a.gateway.config.PromotionAck = ack
		a.gateway.config.PromotionAdvance = a.manifest.promotionAdvance
	}
	nativeCtx := a.startListeners()
	a.startEnrollment(parent)
	var serviceCutReady <-chan struct{}
	if a.requireDirectory {
		refreshCtx, cancelRefresh := context.WithCancel(parent)
		var refreshDone <-chan error
		serviceCutReady, refreshDone = a.startServiceCutRefresh(refreshCtx)
		defer func() {
			cancelRefresh()
			resultErr = errors.Join(resultErr, componentShutdownError(<-refreshDone, context.Cause(refreshCtx)))
		}()
	}
	defer func() { resultErr = a.drain(resultErr) }()
	if a.authority != nil {
		a.authority.Start(nativeCtx)
	}
	if a.gateway != nil {
		a.startGateway(serviceCutReady)
	}
	return a.wait(parent)
}

func (a *rf3Admission) startListeners() context.Context {
	controlCtx, stopControl := context.WithCancelCause(context.Background())
	snapshotCtx, stopSnapshot := context.WithCancelCause(context.Background())
	nativeCtx, stopNative := context.WithCancelCause(context.Background())
	a.stopControl, a.stopSnapshot, a.stopNative = stopControl, stopSnapshot, stopNative
	deadline := rf3NetworkDeadline
	a.controlAdmission = newRF3AcceptReadyListener(a.listeners.control)
	controlDone := make(chan error, 1)
	go func() {
		controlDone <- a.controlTLS.Serve(controlCtx, a.controlAdmission, servicetls.Limits{
			MaxConnections: rf3ControlMaxConnections, MaxHandshakes: rf3ControlMaxHandshakes, HandshakeDeadline: deadline,
		}, func(ctx context.Context, connection rafttransport.PeerConnection) {
			if err := serveRF3ControlStream(ctx, a.controlMux, connection, rf3ControlIdleTimeout); err != nil && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "RF3 control request failed: %v\n", err)
			}
		})
	}()
	snapshotDone := make(chan error, 1)
	a.snapshotAdmission = newRF3AcceptReadyListener(a.listeners.snapshot)
	snapshotConcurrency := rf3SnapshotConcurrency(a.manifest)
	go func() {
		snapshotDone <- a.snapshotTLS.Serve(snapshotCtx, a.snapshotAdmission, servicetls.Limits{
			MaxConnections: snapshotConcurrency, MaxHandshakes: snapshotConcurrency,
			HandshakeDeadline: deadline,
		}, func(ctx context.Context, connection rafttransport.PeerConnection) {
			serveCtx, cancel := context.WithTimeout(ctx, rf3SnapshotBootstrapTimeout)
			defer cancel()
			if err := a.snapshotMux.Serve(serveCtx, connection); err != nil && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "RF3 snapshot request failed: %v\n", err)
			}
		})
	}()
	var nativeDone chan error
	if a.listeners.native != nil {
		nativeDone = make(chan error, 1)
		a.nativeAdmission = newRF3AcceptReadyListener(a.listeners.native)
		go func() {
			nativeDone <- a.server.ServeAuthenticated(
				nativeCtx, a.nativeAdmission, a.nativeTLS, deadline,
				rf3NativeMaxConnections, rf3NativeMaxHandshakes,
			)
		}()
	}
	a.events.control, a.events.snapshot, a.events.native = controlDone, snapshotDone, nativeDone
	return nativeCtx
}

func (a *rf3Admission) startEnrollment(parent context.Context) {
	if a.nodeEnrollment == nil {
		return
	}
	recoveryCtx, cancel := context.WithCancel(parent)
	a.stopEnrollment = cancel
	enrollmentRecoveryDone := make(chan error, 1)
	a.events.enrollment = enrollmentRecoveryDone
	go func() {
		if err := waitRF3ServiceAdmission(recoveryCtx, a.controlAdmission, a.snapshotAdmission, a.nativeAdmission); err != nil {
			enrollmentRecoveryDone <- err
			return
		}
		enrollmentRecoveryDone <- a.node.learner.Reconcile(recoveryCtx)
	}()
}

func (a *rf3Admission) startGateway(serviceCutReady <-chan struct{}) {
	gatewayCtx, stopGateway := context.WithCancelCause(context.Background())
	a.stopGateway = stopGateway
	opened := make(chan *rf3EmbeddedGateway, 1)
	done := make(chan error, 1)
	a.events.gatewayOpened, a.events.gatewayDone = opened, done
	a.events.promotionReady, a.events.promotionActivate = a.promotionReady, a.promotionActivate
	a.gateway.config.Activation, a.gateway.config.Prepared = a.promotionActivate, a.promotionReady
	go runRF3EmbeddedGateway(gatewayCtx, a.gateway, a.controlAdmission, a.snapshotAdmission, a.nativeAdmission,
		serviceCutReady, opened, done)
}

func (a *rf3Admission) wait(parent context.Context) error {
	signals := rf3ServingSignals{
		manifest: &a.manifest, profile: a.profile, owner: a.owner, node: a.node,
		server: a.server, inventory: a.inventory, authority: a.authority,
		progress: a.execution.progress, prepared: a.prepared.groups, runtimes: a.groups.runtimes,
		diagnostics: a.diagnostics, serial: &a.serial,
	}
	if a.events.gatewayOpened != nil {
		if err := a.events.wait(parent, &signals); err != nil {
			return err
		}
		if a.events.gatewayOpened != nil {
			a.stopGateway(context.Cause(parent))
			return nil
		}
	}
	if cfg := a.manifest.PITR; cfg != nil && cfg.Enabled() {
		var err error
		a.archiver, err = startRF3PITRArchiver(parent, cfg, a.prepared.groups, a.owner)
		if err != nil {
			return fmt.Errorf("RF3 PITR archiver startup: %w", err)
		}
	}
	a.announceReady()
	return a.events.wait(parent, &signals)
}

func (a *rf3Admission) announceReady() {
	var base sqldriver.ReplicatedShardStoreIdentity
	if len(a.prepared.groups) != 0 {
		base = a.prepared.groups[0].base
	}
	nativeAddress := "fenced"
	if a.listeners.native != nil {
		nativeAddress = a.listeners.native.Addr().String()
	}
	topology := "RF3"
	if a.manifest.DevelopmentOnly {
		topology = "RF1-development-only-no-HA"
	}
	a.ready.Store(true)
	gatewayAddress := "disabled"
	if a.events.gateway != nil && a.events.gateway.runtime.Listener() != nil {
		gatewayAddress = a.events.gateway.runtime.Listener().Addr().String()
	}
	fmt.Fprintf(os.Stderr,
		"vibedb-shard %s ready distribution=%q shard=%q member=%d replica-set=%d peer=%s native=%s snapshot=%s control=%s gateway=%s\n",
		topology,
		base.Binding.Distribution, base.Binding.Shard, base.Binding.MemberID,
		a.replicaSetVersion, a.listeners.peer.Addr(), nativeAddress,
		a.listeners.snapshot.Addr().String(), a.listeners.control.Addr(), gatewayAddress,
	)
}

// Fence and join ingress before retiring the split controller and owners.
func (a *rf3Admission) drain(primary error) error {
	events := &a.events
	if a.stopEnrollment != nil {
		a.stopEnrollment()
		if events.enrollment != nil {
			primary = errors.Join(primary, componentShutdownError(<-events.enrollment))
			events.enrollment = nil
		}
	}
	if a.stopGateway != nil {
		a.stopGateway(context.Canceled)
		if events.gateway != nil {
			primary = errors.Join(primary, events.gateway.runtime.Drain(context.Background()))
		}
		if events.gatewayDone != nil {
			primary = errors.Join(primary, componentShutdownError(<-events.gatewayDone))
		}
	}
	a.stopNative(context.Canceled)
	if events.native != nil {
		primary = errors.Join(primary, componentShutdownError(<-events.native))
	}
	a.stopSnapshot(context.Canceled)
	if events.snapshot != nil {
		primary = errors.Join(primary, componentShutdownError(<-events.snapshot))
	}
	a.stopControl(context.Canceled)
	if events.control != nil {
		primary = errors.Join(primary, componentShutdownError(<-events.control))
	}
	if a.archiver != nil {
		flushCtx, cancelFlush := context.WithTimeout(context.Background(), rf3PITRShutdownFlushTimeout)
		primary = errors.Join(primary, a.archiver.Close(flushCtx))
		cancelFlush()
	}
	primary = errors.Join(primary, a.split.Close())
	a.split = nil
	return primary
}
