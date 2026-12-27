package gatewayruntime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rebalanceexec"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/scaling"
)

var (
	ErrScalingControllerConfig  = errors.New("gatewayruntime: invalid scaling controller configuration")
	ErrScalingControllerBlocked = errors.New("gatewayruntime: scaling operation is blocked")
)

// scalingCatalogReader is intentionally smaller than ReplicatedCatalogAuthority
// so the reconciler can be tested against a linearizable catalog adapter.  In
// production Runtime always supplies the authority itself.
type scalingCatalogReader interface {
	Read(context.Context) (*gateway.Snapshot, error)
}

// scalingCapacityReader is the client side of the authenticated capacity
// protocol.  A missing reader is a hard blocker; zero demand is never used as
// a substitute for a cold or unavailable replica observation.
type scalingCapacityReader interface {
	Observe(context.Context, rafttransport.NodeID, replicacontrol.CapacityRequest) (replicacontrol.CapacityObservation, error)
}

// ScalingNodeReadiness verifies that an empty physical target has completed
// its local identity/schema/storage reservation.  Implementations must inspect
// the target's durable state through authenticated control; returning nil is
// the only point at which Joining can become Active.
type ScalingNodeReadiness interface {
	VerifyNode(context.Context, gateway.NodeRecord) (gateway.NodeRecord, error)
}

// ScalingFrontendDrainPreparer closes one local frontend admission and
// persists its exact continuation proof before the physical node lifecycle
// crosses Active -> Draining. A remote gateway may implement this seam over
// its authenticated control endpoint; a nil preparer preserves the existing
// post-cut reconciliation for adapters that do not own a frontend.
type ScalingFrontendDrainPreparer interface {
	PrepareFrontendDrain(context.Context, gateway.NodeRecord) error
}

// ScalingFrontendDrainLifecycleAcknowledger applies the exact committed
// service cut to every currently serving frontend/storage receiver after a
// lifecycle boundary.  The same operation is replayable for Enforcing and
// Retired cuts, so a lost response or controller restart cannot skip the
// receiver barrier.
type ScalingFrontendDrainLifecycleAcknowledger interface {
	AcknowledgeFrontendDrainLifecycle(context.Context, gateway.NodeRecord, [32]byte) error
}

// ScalingEnrollmentBuilder supplies the immutable public preparation material
// for one group. It is intentionally required at admission time: the
// controller cannot derive a target member, store identity, or schema digest
// from a route alone without risking a side effect against the wrong source.
// A node-control deployment supplies the shared preparation-spec builder.
type ScalingEnrollmentBuilder interface {
	// The final argument is the up-to-date voter that supplies the snapshot.
	BuildEnrollment(context.Context, gateway.ScalingIntent, scaling.ReplicaMove, gateway.ReplicatedMembershipRoute, gateway.NodeRecord, uint64) (gateway.GroupEnrollmentIntent, error)
}

// ScalingControllerOptions wires concrete replicated authorities and the
// already-shipped rebalance controller.  Optional dependencies fail closed by
// retaining a bounded blocker in the durable intent; they never turn missing
// capacity, readiness, or enrollment evidence into an inferred success.
type ScalingControllerOptions struct {
	Directory gateway.DirectoryReader
	Writer    gateway.DirectoryWriter
	Catalog   scalingCatalogReader
	// ControllerNode identifies the one configured topology controller. A
	// controller retirement is rejected before frontend admission or physical
	// reservations can close; this architecture has no controller handoff.
	ControllerNode rafttransport.NodeID
	Moves          *rebalanceexec.Controller
	Provisioner    gateway.NodeProvisioner
	Capacity       scalingCapacityReader
	Observation    gatewayReplicaObservationClient
	Readiness      ScalingNodeReadiness
	Enrollment     ScalingEnrollmentBuilder
	Drain          ScalingFrontendDrainPreparer
	Interval       time.Duration
	Logf           func(string, ...any)
}

// ScalingController resumes durable scaling and enrollment intents on every
// pass. Only the rebalance controller executes admitted moves. The mutex protects
// only the pass guard; durable revisions remain the source of truth and make
// concurrent controller instances harmless (one loses the catalog CAS).
type ScalingController struct {
	directory      gateway.DirectoryReader
	writer         gateway.DirectoryWriter
	catalog        scalingCatalogReader
	controllerNode rafttransport.NodeID
	moves          *rebalanceexec.Controller
	provision      gateway.NodeProvisioner
	capacity       scalingCapacityReader
	observation    gatewayReplicaObservationClient
	readiness      ScalingNodeReadiness
	enrollment     ScalingEnrollmentBuilder
	drain          ScalingFrontendDrainPreparer
	interval       time.Duration
	logf           func(string, ...any)
	passMu         sync.Mutex
}

type ScalingControllerPass struct {
	Discovered uint32
	Advanced   uint32
	Completed  uint32
	Moves      uint32
	Blocked    uint32
}

func NewScalingController(options ScalingControllerOptions) (*ScalingController, error) {
	if options.Directory == nil || options.Writer == nil || options.Catalog == nil {
		return nil, ErrScalingControllerConfig
	}
	// These two authorities are part of the enrollment safety boundary.  A
	// controller that can only append a generic Reserved/Prepared row would
	// strand physical reservations and could never prove the catalog cut that
	// authorizes the learner.  Fail at construction so a shipped runtime cannot
	// quietly run with an implementation that can only make progress up to a
	// local side effect.
	if _, ok := options.Writer.(gateway.EnrollmentPreparationClaimer); !ok {
		return nil, fmt.Errorf("%w: enrollment preparation claimer is unavailable", ErrScalingControllerConfig)
	}
	if _, ok := options.Writer.(gateway.EnrollmentReceiptPublisher); !ok {
		return nil, fmt.Errorf("%w: enrollment receipt publisher is unavailable", ErrScalingControllerConfig)
	}
	if options.Moves != nil {
		if _, ok := options.Writer.(gateway.EnrollmentMoveAdmitter); !ok {
			return nil, fmt.Errorf("%w: atomic enrollment move admission is unavailable", ErrScalingControllerConfig)
		}
	}
	if options.Interval <= 0 {
		options.Interval = time.Second
	}
	if options.Logf == nil {
		options.Logf = func(string, ...any) {}
	}
	return &ScalingController{directory: options.Directory, writer: options.Writer,
		catalog: options.Catalog, controllerNode: options.ControllerNode, moves: options.Moves, provision: options.Provisioner,
		capacity: options.Capacity, observation: options.Observation, readiness: options.Readiness,
		enrollment: options.Enrollment, drain: options.Drain, interval: options.Interval, logf: options.Logf}, nil
}

// Run starts the bounded, restart-safe reconciliation loop.  Context
// cancellation stops observation only; no durable intent is cancelled.
func (controller *ScalingController) Run(ctx context.Context) {
	if controller == nil || ctx == nil {
		return
	}
	ticker := time.NewTicker(controller.interval)
	defer ticker.Stop()
	for {
		_, err := controller.RunPass(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			controller.logf("gateway: scaling controller: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// RunPass rediscovers every unfinished scaling intent and advances each one
// through at most one durable boundary.  The complete route inventory is
// planned in one pass, so catalog, internal, request-ledger, and application
// groups are treated identically.
func (controller *ScalingController) RunPass(ctx context.Context) (ScalingControllerPass, error) {
	if controller == nil || ctx == nil {
		return ScalingControllerPass{}, ErrScalingControllerConfig
	}
	controller.passMu.Lock()
	defer controller.passMu.Unlock()
	intents, err := controller.directory.ListScalingIntents(ctx)
	if err != nil {
		return ScalingControllerPass{}, err
	}
	pass := ScalingControllerPass{Discovered: uint32(len(intents))}
	var failures error
	for _, intent := range intents {
		if err := ctx.Err(); err != nil {
			return pass, errors.Join(failures, err)
		}
		if intent.State >= gateway.ScalingComplete {
			continue
		}
		advanced, completed, moves, blocked, stepErr := controller.advance(ctx, intent)
		if advanced {
			pass.Advanced++
		}
		if completed {
			pass.Completed++
		}
		pass.Moves += uint32(moves)
		if blocked {
			pass.Blocked++
		}
		failures = errors.Join(failures, stepErr)
	}
	if controller.moves != nil {
		started := time.Now()
		movePass, moveErr := controller.moves.RunPass(ctx)
		observeMovePass(ctx, movePass, moveErr, time.Since(started), controller.logf)
		failures = errors.Join(failures, moveErr)
	}
	return pass, failures
}

func (controller *ScalingController) advance(ctx context.Context, intent gateway.ScalingIntent) (advanced, completed bool, moves int, blocked bool, err error) {
	if intent.State == gateway.ScalingReserved {
		next := intent
		next.State = gateway.ScalingRunning
		next.Revision++
		next.DirectoryRevision = next.Revision
		if err = controller.writer.PutScalingIntent(ctx, next, intent.Revision); err != nil {
			return false, false, 0, false, err
		}
		intent = next
		advanced = true
	}
	if intent.State != gateway.ScalingRunning {
		return advanced, false, 0, false, nil
	}
	if intent.Request.Kind == gateway.ScalingScaleOut {
		if promoted, promoteErr := controller.activateJoiningTargets(ctx, intent); promoteErr != nil {
			return advanced, false, 0, true, promoteErr
		} else if promoted {
			advanced = true
		}
	}

	resumed, resumeErr := controller.resumeEnrollments(ctx, intent)
	if resumeErr != nil {
		recordErr := controller.recordBlocker(ctx, intent, scalingBlockerFromError(resumeErr))
		return advanced, false, 0, true, errors.Join(resumeErr, recordErr)
	}
	if synchronized, syncErr := controller.reconcileIntentProgress(ctx, intent); syncErr != nil {
		return advanced, false, 0, true, syncErr
	} else if synchronized != nil {
		intent = *synchronized
		advanced = true
	}
	if resumed {
		// A durable enrollment is a live reservation. Re-open it before asking
		// the planner for another target; otherwise every restart would create a
		// second reservation or strand Prepared state behind InFlight.
		return true, false, 0, false, nil
	}

	// Decommission has a strict terminal proof path. It is checked before
	// planning so a restart after the final move can retire without another
	// speculative reservation.
	if intent.Request.Kind == gateway.ScalingDecommission {
		if done, retireErr := controller.reconcileRetirement(ctx, intent); retireErr != nil {
			return advanced, false, 0, true, retireErr
		} else if done {
			return true, true, 0, false, nil
		}
		// The retirement scan may have persisted fresh evidence or blockers.
		// Never admit a move against the pre-scan revision.
		refreshed, readErr := controller.directory.ReadScalingIntent(ctx, intent.ID)
		if readErr != nil {
			return advanced, false, 0, true, readErr
		}
		intent = refreshed
	}

	plan, planErr := controller.plan(ctx, intent)
	if planErr != nil {
		return advanced, false, 0, true, controller.recordBlocker(ctx, intent, scalingBlockerFromError(planErr))
	}
	if plan.State == scaling.PlacementBlocked {
		return advanced, false, 0, true, controller.recordPlacementBlockers(ctx, intent, plan.Blockers)
	}
	if len(plan.Moves) == 0 {
		if intent.Request.Kind == gateway.ScalingDecommission {
			return advanced, false, 0, true, controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{
				Code: "evacuation_pending", Detail: "decommission references remain after this placement cut"})
		}
		// A scale-out or rebalance may settle with replicas that no target
		// can legally receive (every remaining target shares a failure domain
		// with, or already is, another member of the group). That is a
		// terminal outcome, not a blocker; record it on the completed intent so
		// status reports it instead of completing silently.
		completion := intent
		completion.Unplaced = scalingUnplaced(plan.Unplaced)
		_, err = controller.completeIntent(ctx, completion, nil)
		if err != nil {
			return advanced, false, 0, false, err
		}
		for _, unplaced := range completion.Unplaced {
			if controller.logf == nil {
				break
			}
			controller.logf("gateway: scaling intent %x complete; %d replicas left in place: %s",
				intent.ID[:8], unplaced.Replicas, unplaced.Code)
		}
		return true, true, 0, false, nil
	}

	// A node-control provisioner is mandatory before a move can be admitted.
	// This is a durable blocker rather than a process-local retry loop.
	if controller.provision == nil {
		return advanced, false, 0, true, controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{
			Code: "provisioner_unavailable", Detail: "authenticated physical node provisioner is not configured"})
	}
	if err = controller.admitMoves(ctx, intent, plan); err != nil {
		recordErr := controller.recordBlocker(ctx, intent, scalingBlockerFromError(err))
		return advanced, false, len(plan.Moves), true, errors.Join(err, recordErr)
	}
	return true, false, len(plan.Moves), false, nil
}

func (controller *ScalingController) activateJoiningTargets(ctx context.Context, intent gateway.ScalingIntent) (bool, error) {
	changed := false
	for _, target := range intent.Request.Targets {
		node, err := controller.directory.ReadNode(ctx, target.NodeID, target.Incarnation)
		if errors.Is(err, gateway.ErrScalingNodeMissing) {
			continue
		}
		if err != nil {
			return changed, err
		}
		if node.Lifecycle != gateway.NodeJoining {
			continue
		}
		if controller.readiness == nil {
			return changed, controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{
				Code: "target_not_verified", Detail: "empty physical target has no authenticated readiness verifier", Node: node.NodeID, Revision: node.Revision})
		}
		verified, verifyErr := controller.readiness.VerifyNode(ctx, node)
		if verifyErr != nil {
			return changed, controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{
				Code: "target_not_ready", Detail: boundedScalingError(verifyErr), Node: node.NodeID, Revision: node.Revision})
		}
		next := verified
		next.Lifecycle = gateway.NodeActive
		next.Revision++
		if snapshot, readErr := controller.catalog.Read(ctx); readErr == nil && snapshot != nil {
			next.CatalogGeneration = snapshot.Generation()
		}
		if err = controller.writer.PutNode(ctx, next, node.Revision); err != nil {
			return changed, err
		}
		changed = true
	}
	return changed, nil
}

func scalingUnplaced(advisories []scaling.PlacementAdvisory) []gateway.ScalingUnplaced {
	if len(advisories) == 0 {
		return nil
	}
	result := make([]gateway.ScalingUnplaced, 0, min(len(advisories), gateway.MaxScalingUnplaced))
	for _, advisory := range advisories {
		if len(result) == gateway.MaxScalingUnplaced {
			break
		}
		result = append(result, gateway.ScalingUnplaced{Code: advisory.Code, Replicas: advisory.Replicas})
	}
	return result
}

func (controller *ScalingController) recordPlacementBlockers(ctx context.Context, intent gateway.ScalingIntent, blockers []scaling.PlacementBlocker) error {
	blockers = blockers[:min(len(blockers), gateway.MaxScalingBlockers)]
	converted := make([]gateway.ScalingBlocker, 0, len(blockers))
	for _, blocker := range blockers {
		converted = append(converted, gateway.ScalingBlocker{Code: blocker.Code, Detail: blocker.Detail,
			Group: blocker.Group, Shard: blocker.Shard, ReplicaOrdinal: blocker.ReplicaOrdinal,
			Node: blocker.Node, Revision: blocker.Revision})
	}
	if len(converted) == 0 {
		converted = append(converted, gateway.ScalingBlocker{Code: "placement_blocked", Detail: "placement planner returned no admissible target"})
	}
	return controller.recordBlockers(ctx, intent, converted)
}

func (controller *ScalingController) recordBlocker(ctx context.Context, intent gateway.ScalingIntent, blocker gateway.ScalingBlocker) error {
	return controller.recordBlockers(ctx, intent, []gateway.ScalingBlocker{blocker})
}

func (controller *ScalingController) recordBlockers(ctx context.Context, intent gateway.ScalingIntent, blockers []gateway.ScalingBlocker) error {
	return controller.recordEvidence(ctx, intent, intent.Evidence, blockers)
}

func (controller *ScalingController) recordEvidence(ctx context.Context, intent gateway.ScalingIntent, evidence gateway.SafeToStopEvidence, blockers []gateway.ScalingBlocker) error {
	blockers = blockers[:min(len(blockers), gateway.MaxScalingBlockers)]
	if evidence == intent.Evidence && slices.Equal(blockers, intent.Blockers) {
		return nil
	}
	next := intent
	next.Evidence = evidence
	next.Blockers = slices.Clone(blockers)
	next.Revision++
	next.DirectoryRevision = next.Revision
	return controller.writer.PutScalingIntent(ctx, next, intent.Revision)
}

func scalingBlockerFromError(err error) gateway.ScalingBlocker {
	var stale *staleReplicaError
	if errors.As(err, &stale) {
		return gateway.ScalingBlocker{Code: "replica_not_up_to_date", Detail: boundedScalingError(err), Group: stale.group}
	}
	return gateway.ScalingBlocker{Code: "controller_error", Detail: boundedScalingError(err)}
}

func boundedScalingError(err error) string {
	if err == nil {
		return ""
	}
	message := err.Error()
	if len(message) > gateway.MaxScalingStringBytes {
		message = message[:gateway.MaxScalingStringBytes]
	}
	return strings.ReplaceAll(strings.ReplaceAll(message, "\x00", ""), "\n", " ")
}

var _ gateway.DirectoryReader = (*gateway.ReplicatedCatalogAuthority)(nil)
var _ gateway.DirectoryWriter = (*gateway.ReplicatedCatalogAuthority)(nil)
