package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/shardservice"
)

// A promoted node tries the ordinary campaign path once per preferred
// voter. The owners still enforce read-authority quarantine and election gates.
func runRF3PromotionCampaign(peerCtx context.Context, owners *raftservice.ExecutionOwners, identities []raftmember.RuntimeIdentity, done chan<- struct{}) {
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
		obs, e := owners.Probe(ctx, id.Group)
		if e == nil && obs.Identity == id && obs.Status.LeaderID == 0 && obs.Status.Applied == 1 {
			_ = owners.Campaign(ctx, id.Group)
		}
	}
}

// The gateway may open the catalog only after every local service accepts
// connections. Readiness is published after all frontend listeners start.
func runRF3EmbeddedGateway(ctx context.Context, state *rf3EmbeddedGateway,
	control, snapshot, native *rf3AcceptReadyListener, initialCut <-chan struct{},
	opened chan<- *rf3EmbeddedGateway, done chan<- error,
) {
	var result error
	defer func() { done <- errors.Join(result, state.remote.Close()) }()
	if err := waitRF3ServiceAdmission(ctx, control, snapshot, native); err != nil {
		result = err
		return
	}
	if initialCut != nil {
		if err := waitRF3FrontendDrainServiceCutReady(ctx, initialCut); err != nil {
			result = fmt.Errorf("%w: wait for canonical frontend drain cut: %v", errRF3Serving, err)
			return
		}
	}
	runtime, err := gatewayruntime.Open(ctx, state.config)
	if err != nil {
		result = fmt.Errorf("%w: open embedded gateway: %v", errRF3Serving, err)
		return
	}
	state.runtime = runtime
	serveDone := make(chan error, 1)
	go func() { serveDone <- runtime.Serve(ctx) }()
	var serveErr error
	select {
	case <-runtime.Ready():
		opened <- state
		serveErr = <-serveDone
	case serveErr = <-serveDone:
		// A failure before Ready still enters the common shutdown path.
	case <-ctx.Done():
		serveErr = <-serveDone
	}
	result = errors.Join(serveErr, runtime.Close())
}

// Only the serving goroutine consumes these channels. Clearing a completed
// channel transfers its result to the caller and prevents a second join.
type rf3ServingEvents struct {
	peer, control, snapshot, native <-chan error
	enrollment, genesis             <-chan error
	gatewayDone                     <-chan error
	gatewayOpened                   <-chan *rf3EmbeddedGateway
	gateway                         *rf3EmbeddedGateway
	promotionReady                  <-chan struct{}
	promotionActivate               chan<- struct{}
	initial                         *rf3Manifest
}

type rf3ServingSignals struct {
	manifest    *rf3Manifest
	profile     *rafttransport.PeerTLS
	owner       *rf3NodeOwner
	node        *rf3NodeRuntime
	server      *shardservice.ReplicatedServer
	inventory   *rf3AdoptedGroupInventory
	authority   *rf3ReadAuthorityIncarnationCache
	progress    *raftservice.ProgressMetrics
	prepared    []preparedRF3Group
	runtimes    []*raftmember.Runtime
	diagnostics <-chan os.Signal
	serial      *atomic.Uint64
}

func (s *rf3ServingSignals) diagnose(gateway *rf3EmbeddedGateway) {
	owners := s.node.peer.Owners()
	emitRF3DiagnosticSnapshotWithResources(*s.manifest, s.profile, s.owner, s.server, gateway, s.serial,
		s.inventory, s.prepared, s.node.schemas, s.progress, s.runtimes, owners, rf3AuthorityDiagnostics{
			RoundMetrics: owners.ReadAuthorityRoundMetrics,
			Evidence:     owners.ReadAuthorityEvidence,
		})
}

// wait returns when the pending gateway opens, a component fails, or the
// parent requests shutdown. Reload is enabled only in the serving phase.
// The gateway itself waits for the initial service cut. Standalone shards
// must advertise readiness before an external gateway can publish that cut.
func (e *rf3ServingEvents) wait(ctx context.Context, signals *rf3ServingSignals) error {
	var promotionGate <-chan struct{}
	var reload <-chan os.Signal
	var startup, frontendStartup string
	if e.gatewayOpened != nil {
		startup, frontendStartup = " during startup", " during frontend startup"
	}
	for {
		if e.gatewayOpened == nil {
			reload = signals.manifest.reloadSignals
		}
		select {
		case <-e.promotionReady:
			e.promotionReady = nil
			promotionGate = signals.manifest.promotionGate
			fmt.Fprintln(os.Stderr, "vibedb-shard promotion preflight complete")
		case <-promotionGate:
			promotionGate = nil
			if err := checkRF3Activation(*e.initial); err != nil {
				return err
			}
			close(e.promotionActivate)
		case e.gateway = <-e.gatewayOpened:
			e.gatewayOpened = nil
			e.promotionReady = nil
			return nil
		case <-signals.diagnostics:
			signals.diagnose(e.gateway)
		case <-reload:
			if err := reloadPreparedRF3Groups(ctx, signals.manifest, signals.profile, signals.node.peer,
				signals.inventory, signals.node.schemas, signals.authority, signals.owner); err != nil {
				fmt.Fprintf(os.Stderr, "RF3 prepared group reload refused: %v\n", err)
			}
		case <-ctx.Done():
			return nil
		case err := <-e.enrollment:
			e.enrollment = nil
			if err != nil && ctx.Err() == nil {
				return fmt.Errorf("RF3 enrollment recovery: %w", err)
			}
		case err := <-e.genesis:
			// Finishing the one-time initializer leaves the node serving.
			e.genesis = nil
			if err != nil {
				return fmt.Errorf("RF3 catalog genesis: %w", err)
			}
		case err := <-e.peer:
			e.peer = nil
			return fmt.Errorf("RF3 peer stopped%s: %w", frontendStartup, err)
		case err := <-e.control:
			e.control = nil
			return fmt.Errorf("RF3 control listener stopped%s: %w", frontendStartup, err)
		case err := <-e.snapshot:
			e.snapshot = nil
			return fmt.Errorf("RF3 snapshot listener stopped%s: %w", frontendStartup, err)
		case err := <-e.native:
			e.native = nil
			return fmt.Errorf("RF3 native listener stopped%s: %w", frontendStartup, err)
		case err := <-e.gatewayDone:
			e.gatewayDone = nil
			return fmt.Errorf("RF3 embedded gateway stopped%s: %w", startup, err)
		}
	}
}
