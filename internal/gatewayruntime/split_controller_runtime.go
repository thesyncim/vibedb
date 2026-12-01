package gatewayruntime

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/controllerlease"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
)

const (
	gatewaySplitRouteCapacity        = 4096
	gatewaySplitLeaderHintCapacity   = 4096
	gatewaySplitAdmissionAttempts    = 3
	gatewaySplitObservationAttempts  = 3
	gatewaySplitAdmissionConcurrency = 8
)

// gatewayServingSplitRuntime is the shipped gateway-owned split controller.
// The replica-control manifest supplies only authenticated transport
// coordinates. Catalog RF3 and each admitted PlanIntent remain the route and
// topology authorities.
type gatewayServingSplitRuntime struct {
	controller *splitcontroller.ControllerService
	client     *splitcontroller.AuthenticatedShardControlClient
}

type gatewayServingSplitOptions struct {
	catalog     *gateway.ReplicatedCatalogAuthority
	drain       splitcontroller.ClusterCatalogDrainCertifier
	opener      splitcontroller.PlanObservationStreamOpener
	tls         *rafttransport.PeerTLS
	shards      []gateway.ReplicatedEndpoint
	dial        func(context.Context, string) (net.Conn, error)
	handshake   rafttransport.DeadlineFunc
	read        rafttransport.DeadlineFunc
	write       rafttransport.DeadlineFunc
	protocol    time.Duration
	connections int
	handshakes  int
	refresh     func(context.Context) error
}

func newGatewayServingSplitRuntime(
	options gatewayServingSplitOptions,
) (*gatewayServingSplitRuntime, error) {
	if options.catalog == nil || options.drain == nil || options.opener == nil ||
		options.tls == nil || len(options.shards) == 0 || options.dial == nil ||
		options.handshake == nil || options.read == nil || options.write == nil ||
		options.protocol <= 0 || options.connections <= 0 || options.handshakes <= 0 {
		return nil, splitcontroller.ErrControllerTrigger
	}

	directory, err := splitcontroller.NewPreparedPlanObservationPeerDirectory(options.catalog)
	if err != nil {
		return nil, err
	}
	observations, err := splitcontroller.NewNetworkPlanObservationClient(
		splitcontroller.NetworkPlanObservationClientOptions{
			Opener: options.opener, Directory: directory,
			ReadDeadline: options.read, WriteDeadline: options.write,
			MaxConcurrent:    autosplit.MaxSplitChildren,
			MaxResponseBytes: splitcontroller.MaxPlanObservationResponseBytes,
		},
	)
	if err != nil {
		return nil, err
	}
	observer, err := splitcontroller.NewCoherentPlanObserver(splitcontroller.CoherentPlanObserverOptions{
		Catalog: options.catalog, Observations: observations,
		CatalogDrain:  splitcontroller.ClusterPlanCatalogDrainAuthority{Certifier: options.drain},
		MaxConcurrent: autosplit.MaxSplitChildren, MaxAttempts: gatewaySplitObservationAttempts,
	})
	if err != nil {
		return nil, err
	}
	routes, err := splitcontroller.NewDynamicShardActionRoutes(gatewaySplitRouteCapacity)
	if err != nil {
		return nil, err
	}

	admissionConcurrency := min(options.connections, gatewaySplitAdmissionConcurrency)
	prepareClient, err := splitcontroller.NewChildPrepareClient(splitcontroller.ChildPrepareClientOptions{
		Opener: options.opener, ReadDeadline: options.read, WriteDeadline: options.write, MaxConcurrent: admissionConcurrency,
		MaxInflightBytes: uint64(splitcontroller.MaxChildPrepareWireBytes) * uint64(admissionConcurrency),
	})
	if err != nil {
		return nil, err
	}
	admission, err := splitcontroller.NewPlanAdmissionClient(splitcontroller.PlanAdmissionClientOptions{
		Opener: options.opener, ReadDeadline: options.read, WriteDeadline: options.write,
		MaxConcurrent:    admissionConcurrency,
		MaxInflightBytes: uint64(splitcontroller.MaxPlanAdmissionRequestBytes) * uint64(admissionConcurrency),
	})
	if err != nil {
		return nil, err
	}
	coordinator, err := splitcontroller.NewRF3PlanAdmissionCoordinator(
		splitcontroller.RF3PlanAdmissionCoordinatorOptions{
			Client: admission, Routes: routes, MaxConcurrent: admissionConcurrency,
			MaxAttempts: gatewaySplitAdmissionAttempts,
		},
	)
	if err != nil {
		return nil, err
	}
	terminalClient, err := splitcontroller.NewTerminalRetirementClient(
		options.opener, options.read, options.write,
	)
	if err != nil {
		return nil, err
	}
	terminal, err := splitcontroller.NewRF3TerminalRetirementCoordinator(
		terminalClient, gatewaySplitAdmissionAttempts,
	)
	if err != nil {
		return nil, err
	}
	ownerClient, err := splitcontroller.NewSourceOwnerRestoreClient(
		options.opener, options.read, options.write,
	)
	if err != nil {
		return nil, err
	}
	owners, err := splitcontroller.NewRF3SourceOwnerRestorer(ownerClient)
	if err != nil {
		return nil, err
	}

	client, err := splitcontroller.NewAuthenticatedShardControlClient(
		splitcontroller.AuthenticatedShardControlClientOptions{
			TLS: options.tls, Endpoints: options.shards, Dial: options.dial,
			HandshakeDeadline: options.handshake, ProtocolTimeout: options.protocol,
			MaxConnections: options.connections, MaxHandshakes: options.handshakes,
		},
	)
	if err != nil {
		return nil, err
	}
	router, err := splitcontroller.NewRoutedShardControl(splitcontroller.ShardControlRouterOptions{
		Resolver: routes, Client: client, MaxAttempts: gateway.ServingReplicaCount,
		AttemptTimeout: options.protocol, HintCapacity: gatewaySplitLeaderHintCapacity,
	})
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	controller, err := splitcontroller.NewServingControllerService(
		options.catalog, observer, router, coordinator,
		splitcontroller.CatalogGatewaySplitActions{Authority: options.catalog, Terminal: terminal, Refresh: options.refresh},
		gatewayCommittedChildPreparer{client: prepareClient}, owners,
	)
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	return &gatewayServingSplitRuntime{controller: controller, client: client}, nil
}

func (runtime *gatewayServingSplitRuntime) Close() error {
	if runtime == nil || runtime.client == nil {
		return nil
	}
	return runtime.client.Close()
}

func runServingSplitController(
	ctx context.Context,
	directory splitcontroller.ControllerDirectory,
	controller *splitcontroller.ControllerService,
	interval time.Duration,
	logf func(string, ...any),
) {
	runServingSplitControllerWithLease(ctx, directory, controller, interval, nil, logf)
}

func runServingSplitControllerWithLease(
	ctx context.Context,
	directory splitcontroller.ControllerDirectory,
	controller *splitcontroller.ControllerService,
	interval time.Duration,
	elector *controllerlease.Elector,
	logf func(string, ...any),
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var highestEpoch uint64
	runServingSplitControllerLoop(ctx, func(ctx context.Context) (splitcontroller.ControllerPass, error) {
		passCtx := ctx
		var leaseEpoch uint64
		if elector != nil {
			epoch, ok := elector.Lease()
			if !ok {
				return splitcontroller.ControllerPass{}, nil
			}
			if highestEpoch != 0 {
				if err := controllerlease.Guard(epoch, highestEpoch); err != nil {
					return splitcontroller.ControllerPass{}, err
				}
			}
			highestEpoch = epoch
			leaseEpoch = epoch
			passCtx = controllerlease.WithEpoch(ctx, epoch)
		}
		started := time.Now()
		pass, err := splitcontroller.RunDirectControllerPass(passCtx, directory, controller)
		if err == nil && elector != nil {
			if verifyErr := elector.VerifyEpoch(leaseEpoch); verifyErr != nil {
				err = verifyErr
			}
		}
		gatewayControllerMetricsFromContext(passCtx).observeSplit(pass, err, time.Since(started))
		demandTopologyRecovery(passCtx, uint64(pass.Barriers[splitcontroller.BarrierSourceTransactionsActive]))
		return pass, err
	}, func(ctx context.Context) bool {
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
			return true
		}
	}, logf)
}

func runServingSplitControllerLoop(
	ctx context.Context,
	runPass func(context.Context) (splitcontroller.ControllerPass, error),
	waitForNext func(context.Context) bool,
	logf func(string, ...any),
) {
	for {
		if ctx.Err() != nil {
			return
		}
		pass, err := runPass(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			logf("gateway: split controller: %v", err)
		} else if pass.Triggered != 0 {
			logf("gateway: split controller attempted %d/%d operation(s), progressed %d, completed %d",
				pass.Triggered, pass.Discovered, pass.Progressed, pass.Completed)
		}
		for _, barrier := range pass.Waiting {
			logf("gateway: split controller: %v", barrier)
		}
		// A successful pass durably advances at most one step per operation. Run
		// the next bounded step immediately while there is proven progress; the
		// configured interval is the idle/error retry cadence, not an artificial
		// delay between already-authorized topology actions.
		if err == nil && pass.Progressed != 0 {
			continue
		}
		if !waitForNext(ctx) {
			return
		}
	}
}
