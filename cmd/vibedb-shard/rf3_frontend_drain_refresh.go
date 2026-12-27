package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/frontenddrain"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/shardcontrol"
	"github.com/thesyncim/vibedb/shardservice"
)

var (
	errRF3FrontendDrainCutRefreshUnavailable = errors.New("vibedb-shard: canonical frontend drain cut refresh unavailable")
	errRF3FrontendDrainCutRefreshState       = errors.New("vibedb-shard: canonical frontend drain cut refresh state mismatch")
)

// Bind the physical source to the immutable node lifecycle incarnation.
// Group runtime incarnations advance independently on reopen. The caller
// binds rows after the peer starts and before admitting control traffic.
func newRF3CanonicalSourceControl(profile *rafttransport.PeerTLS, policy *serviceauthz.Policy,
	incarnation uint64, deadline rafttransport.DeadlineFunc, rows *gateway.FrontendDrainRuntimeCutRowReader,
) (shardcontrol.Handler, error) {
	if incarnation == 0 {
		return nil, nil
	}
	return gatewayruntime.NewFrontendDrainPreparedAckCutReadService(
		gatewayruntime.FrontendDrainPreparedAckCutReadServiceOptions{
			Authorize: rf3CanonicalSourcePeerAuthorizer(profile),
			ReadCut: func(ctx context.Context) (gateway.FrontendDrainRuntimeCut, error) {
				if *rows == nil {
					return gateway.FrontendDrainRuntimeCut{}, fmt.Errorf("%w: canonical frontend drain rows are not bound on source node=%x", errRF3Serving, profile.LocalIdentity().Node)
				}
				return gateway.ReadFrontendDrainRuntimeCutFromRows(ctx, *rows)
			},
			Profile: profile, PolicyGeneration: policy.Generation(),
			TrafficClass: rafttransport.TrafficShardControl,
			SourceNode:   profile.LocalIdentity().Node, SourceIncarnation: incarnation,
			SourceServiceKeyDigest: profile.LocalServiceKeyDigest(),
			ReadDeadline:           deadline, WriteDeadline: deadline,
		},
	)
}

func startRF3ServiceCutRefresh(ctx context.Context, manifest *rf3Manifest,
	reader *rf3FrontendDrainPreparedAckCutReader, rows gateway.FrontendDrainRuntimeCutRowReader,
	profile *rafttransport.PeerTLS, policy *serviceauthz.Policy, server *shardservice.ReplicatedServer,
) <-chan struct{} {
	ready := make(chan struct{})
	var source rf3LatestServiceCutReader = reader
	if rows != nil {
		source = rf3PreferLocalServiceCutReader{
			local:  rf3LocalCatalogServiceCutReader{rows: rows, profile: profile, policyGeneration: policy.Generation()},
			remote: reader,
		}
	}
	initialPoll := time.Second
	if manifest.promotedStart {
		initialPoll = 40 * time.Millisecond
	}
	go runRF3FrontendDrainServiceCutRefresh(ctx, source, profile, manifest.NodeIncarnation, server, initialPoll, ready)
	return ready
}

type rf3LatestServiceCutReader interface {
	ReadLatestServiceCut(context.Context, frontenddrain.ServiceCutReadLatestRequest) (frontenddrain.ServiceCut, error)
}

// rf3LocalCatalogServiceCutReader projects the locally owned catalog rows into
// a complete service cut. Catalog leaders install this proof without dialing a
// gateway that has not opened yet.
type rf3LocalCatalogServiceCutReader struct {
	rows             gateway.FrontendDrainRuntimeCutRowReader
	profile          *rafttransport.PeerTLS
	policyGeneration uint64
}

func (reader rf3LocalCatalogServiceCutReader) ReadLatestServiceCut(
	ctx context.Context, query frontenddrain.ServiceCutReadLatestRequest,
) (frontenddrain.ServiceCut, error) {
	if ctx == nil || reader.rows == nil || reader.profile == nil || reader.policyGeneration == 0 || !query.Valid() {
		return frontenddrain.ServiceCut{}, errRF3FrontendDrainCutRefreshUnavailable
	}
	source, err := gateway.ReadFrontendDrainRuntimeCutFromRows(ctx, reader.rows)
	if err != nil {
		return frontenddrain.ServiceCut{}, err
	}
	cut, err := gatewayruntime.PreparedAckCutFromFrontendDrainRuntimeCut(
		ctx, source, reader.profile, reader.policyGeneration)
	if err != nil {
		return frontenddrain.ServiceCut{}, err
	}
	if !cut.Valid() || !cut.AtLeastFloor(query.SourceFloor) {
		return frontenddrain.ServiceCut{}, errRF3FrontendDrainCutRefreshState
	}
	return cut, nil
}

// rf3PreferLocalServiceCutReader tries the local catalog owner first and
// falls back to the authenticated remote source. Followers keep using the
// remote path; a missing local source never disables it.
type rf3PreferLocalServiceCutReader struct {
	local  rf3LatestServiceCutReader
	remote rf3LatestServiceCutReader
}

func (reader rf3PreferLocalServiceCutReader) ReadLatestServiceCut(
	ctx context.Context, query frontenddrain.ServiceCutReadLatestRequest,
) (frontenddrain.ServiceCut, error) {
	if reader.local != nil {
		cut, err := reader.local.ReadLatestServiceCut(ctx, query)
		if err == nil {
			return cut, nil
		}
	}
	if reader.remote == nil {
		return frontenddrain.ServiceCut{}, errRF3FrontendDrainCutRefreshUnavailable
	}
	return reader.remote.ReadLatestServiceCut(ctx, query)
}

// refreshRF3FrontendDrainServiceCut performs one bounded authoritative
// recovery read and installs the returned complete cut before any request can
// use the native receiver. The source floor is read from the retained server
// state; caller-supplied coordinates never authorize a newer cut.
func refreshRF3FrontendDrainServiceCut(
	ctx context.Context,
	reader rf3LatestServiceCutReader,
	profile *rafttransport.PeerTLS,
	localIncarnation uint64,
	server *shardservice.ReplicatedServer,
) error {
	if ctx == nil || reader == nil || profile == nil || server == nil || localIncarnation == 0 {
		return errRF3FrontendDrainCutRefreshUnavailable
	}
	identity := profile.LocalIdentity()
	if identity.Node == (rafttransport.NodeID{}) || identity.TrustDomain.ClusterID == ([16]byte{}) ||
		identity.TrustDomain.ClusterIncarnation == ([16]byte{}) || profile.LocalServiceKeyDigest() == ([32]byte{}) {
		return errRF3FrontendDrainCutRefreshUnavailable
	}
	floor, haveFloor := server.ServiceCutCoordinates()
	if !haveFloor {
		floor = frontenddrain.PreparedAckCutReadFloor{}
	} else if !floor.Valid() || floor == (frontenddrain.PreparedAckCutReadFloor{}) {
		return errRF3FrontendDrainCutRefreshState
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return errors.Join(errRF3FrontendDrainCutRefreshUnavailable, err)
	}
	query := frontenddrain.ServiceCutReadLatestRequest{
		Operation: frontenddrain.ReadLatest, Nonce: nonce,
		ReceiverNode: identity.Node, ReceiverIncarnation: localIncarnation,
		ReceiverServiceKeyDigest: profile.LocalServiceKeyDigest(), SourceFloor: floor,
	}
	cut, err := reader.ReadLatestServiceCut(ctx, query)
	if err != nil {
		return errors.Join(errRF3FrontendDrainCutRefreshUnavailable, err)
	}
	if !cut.Valid() || !cut.AtLeastFloor(floor) {
		return errRF3FrontendDrainCutRefreshState
	}
	if haveFloor && cut.ReadFloor() == floor {
		return nil
	}
	applied, err := server.InstallFrontendDrainServiceCut(ctx, cut)
	if err != nil {
		return errors.Join(errRF3FrontendDrainCutRefreshState, err)
	}
	if applied != cut.ServiceDirectoryRevision {
		return fmt.Errorf("%w: applied revision=%d cut revision=%d", errRF3FrontendDrainCutRefreshState, applied, cut.ServiceDirectoryRevision)
	}
	got, ok := server.ServiceCutCoordinates()
	if !ok || got != cut.ReadFloor() {
		return errRF3FrontendDrainCutRefreshState
	}
	return nil
}

const (
	rf3FrontendDrainSteadyRefreshInterval = 5 * time.Second
	rf3FrontendDrainDrainingMaxBackoff    = 60 * time.Second
)

func rf3LocalNodeLifecycle(
	server *shardservice.ReplicatedServer,
	profile *rafttransport.PeerTLS,
	localIncarnation uint64,
) (serviceauthz.ServiceLifecycle, bool) {
	if server == nil || profile == nil || localIncarnation == 0 {
		return 0, false
	}
	gate := server.ServiceDirectoryGate()
	if gate == nil {
		return 0, false
	}
	cut, ok := gate.Cut()
	if !ok {
		return 0, false
	}
	localNode := profile.LocalIdentity().Node
	localKey := profile.LocalServiceKeyDigest()
	for _, binding := range cut.Bindings {
		if binding.Principal == localNode &&
			binding.PhysicalNode == localNode &&
			binding.PhysicalIncarnation == localIncarnation &&
			binding.KeyDigest == localKey {
			return binding.Lifecycle, true
		}
	}
	return 0, false
}

// runRF3FrontendDrainServiceCutRefresh retries bounded source reads until the
// first complete cut is installed, then refreshes the same retained receiver
// on a fixed cadence. A missing source keeps readiness closed and never opens
// the static Policy fallback.
func runRF3FrontendDrainServiceCutRefresh(
	ctx context.Context,
	reader rf3LatestServiceCutReader,
	profile *rafttransport.PeerTLS,
	localIncarnation uint64,
	server *shardservice.ReplicatedServer,
	interval time.Duration,
	ready chan<- struct{},
) error {
	if ctx == nil || reader == nil || profile == nil || server == nil || ready == nil {
		return errRF3FrontendDrainCutRefreshUnavailable
	}
	if interval <= 0 {
		interval = time.Second
	}
	readyClosed := false
	drainingFailures := 0
	lastError := ""
	lastErrorReport := time.Time{}
	closeReady := func() {
		if !readyClosed {
			close(ready)
			readyClosed = true
		}
	}
	reportError := func(err error) {
		if err == nil {
			return
		}
		now := time.Now()
		message := err.Error()
		if message == lastError && !lastErrorReport.IsZero() && now.Sub(lastErrorReport) < 30*time.Second {
			return
		}
		lastError, lastErrorReport = message, now
		fmt.Fprintf(os.Stderr, "RF3 frontend drain service cut refresh: %v\n", err)
	}
	for {
		if readyClosed {
			if lifecycle, ok := rf3LocalNodeLifecycle(server, profile, localIncarnation); ok &&
				lifecycle == serviceauthz.ServiceDecommissioned {
				return nil
			}
		}
		attemptCtx, cancel := context.WithTimeout(ctx, rf3NetworkTimeout)
		err := refreshRF3FrontendDrainServiceCut(attemptCtx, reader, profile, localIncarnation, server)
		cancel()
		if err == nil {
			closeReady()
			drainingFailures = 0
			if lifecycle, ok := rf3LocalNodeLifecycle(server, profile, localIncarnation); ok &&
				lifecycle == serviceauthz.ServiceDecommissioned {
				return nil
			}
		} else if !readyClosed {
			// Keep readiness closed while the canonical gate is unavailable. Emit
			// the first/current failure at a bounded rate so startup diagnostics can
			// distinguish a missing source from an installed-gate denial.
			reportError(err)
		} else {
			lifecycle, ok := rf3LocalNodeLifecycle(server, profile, localIncarnation)
			if ok && lifecycle == serviceauthz.ServiceDecommissioned {
				return nil
			}
			if ok && lifecycle == serviceauthz.ServiceDraining {
				drainingFailures++
			}
		}
		wait := interval
		if readyClosed && wait < rf3FrontendDrainSteadyRefreshInterval {
			wait = rf3FrontendDrainSteadyRefreshInterval
		}
		if readyClosed && drainingFailures > 0 {
			// Once a draining node is retired remotely, surviving sources reject
			// ReadLatest with EOF. Back off cleanly without error logging until
			// the process stops or observes its own terminal cut.
			shift := min(drainingFailures, 4)
			backedOff := wait << shift
			if backedOff > rf3FrontendDrainDrainingMaxBackoff {
				backedOff = rf3FrontendDrainDrainingMaxBackoff
			}
			wait = backedOff
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			// Readiness is a success-only latch. Cancellation is delivered through
			// the shared context to the waiter; closing this channel here would
			// incorrectly release a gateway during supervisor teardown.
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return nil
		case <-timer.C:
		}
	}
}

func waitRF3FrontendDrainServiceCutReady(ctx context.Context, ready <-chan struct{}) error {
	if ctx == nil || ready == nil {
		return errRF3FrontendDrainCutRefreshUnavailable
	}
	select {
	case <-ready:
		if serverReady := context.Cause(ctx); serverReady != nil {
			return serverReady
		}
		return nil
	case <-ctx.Done():
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		return context.Canceled
	}
}
