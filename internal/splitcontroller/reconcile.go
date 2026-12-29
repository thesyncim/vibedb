// Package splitcontroller derives one safe next step for an online range
// split from independently durable authorities. Reconcile maps one coherent
// observation to an action. Source progress is member-local, so an observation
// can lag what the split already did; the catalog operation row's phase
// high-water mark is the authority Resume holds every derived action to.
package splitcontroller

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"go.etcd.io/raft/v3"
)

var (
	ErrInvalidPlan             = errors.New("splitcontroller: invalid online split plan")
	ErrTopologyConflict        = errors.New("splitcontroller: observed authority conflicts with split plan")
	ErrSessionTransferRequired = errors.New("splitcontroller: retained session transfer is required")
)

// ActionKind identifies the one safe next operation derived by Reconcile.
// Await and Complete mutate nothing. Every other action must still use the
// exact proof-checking primitive and generation CAS named by the plan.
type ActionKind uint8

const (
	ActionAwaitSourceLeader ActionKind = iota + 1
	ActionStartCapture
	ActionBuildArtifacts
	ActionStageChild
	ActionCatchUpTail
	ActionSealSource
	ActionCertifyCutover
	ActionActivateChild
	ActionCreateChildWAL
	ActionAdoptChildRuntime
	ActionAwaitChildReady
	ActionPublishCatalog
	ActionAwaitCatalogDrain
	ActionPruneRetained
	ActionComplete
)

// Action is a constant-size next-step result. Child is populated only for a
// destination action. CatalogGeneration is populated for publish and drain.
type Action struct {
	Kind              ActionKind
	Child             uint8
	CatalogGeneration uint64
}

// ChildPhase is the monotonic durable progress observed for one non-retained
// child. Absence is represented by a nil ChildObservation, so zero is invalid.
type ChildPhase uint8

const (
	ChildPhaseActivated ChildPhase = iota + 1
	ChildPhaseWALCreated
	ChildPhaseRuntimeAdopted
)

// ChildObservation is a detached scheduler cut for one non-retained child.
// Each later phase requires all earlier exact identities to remain present.
type ChildObservation struct {
	Child uint8
	Phase ChildPhase

	ApplyIdentity clusterdriver.ReplicatedApplyIdentity
	ApplyProfile  clusterdriver.ReplicatedApplyCapacityProfile

	WALBinding clusterdriver.ReplicatedShardStoreBinding

	RuntimeIdentity raftmember.RuntimeIdentity

	// ReadyReplicas is a cold control-plane proof assembled from independent
	// raftservice.Owner probes. Publication requires a majority of the exact
	// manifest replica count to report the same live term and leader after
	// applying the certified cut. A leader's progress tracker alone is not an
	// apply proof for followers, so every slot is one member-local ServingState.
	ReadyReplicas []raftservice.ServingState

	// Members retains independently authenticated local lifecycle evidence.
	// Store IDs, apply storage and WAL bindings differ across RF3 replicas;
	// they must be checked against each prepared member, never equated.
	Members []ChildReplicaObservation `json:"members,omitempty"`
}

type ChildReplicaObservation struct {
	Member          uint64
	Phase           ChildPhase
	ApplyIdentity   clusterdriver.ReplicatedApplyIdentity
	ApplyProfile    clusterdriver.ReplicatedApplyCapacityProfile
	WALBinding      clusterdriver.ReplicatedShardStoreBinding
	RuntimeIdentity raftmember.RuntimeIdentity
}

// Observation is one detached control-loop cut. Pointers distinguish absent
// durable evidence from valid zero-free proof values. Child slots are indexed
// by split-child ordinal, not by target order.
type Observation struct {
	Catalog      *gateway.Snapshot
	SourceState  replicatedstate.State
	SourceStatus raftmember.RuntimeStatus
	// SourceServing is the authenticated full serving fence used by mutating
	// source actions. SourceStatus remains the compact reconciliation view.
	SourceServing raftservice.ServingState
	SourceNode    rafttransport.NodeID
	// CaptureHead is the detached, wire-safe source-capture publication head.
	// Local runtimes may also provide Capture for execution; reconciliation
	// accepts either representation but requires them to agree when both exist.
	CaptureHead uint64
	Capture     *rangesplit.SourceCapture

	Artifacts   *rangesplit.ChildArtifactSet
	Tail        *rangesplit.TailCursor
	Stages      [autosplit.MaxSplitChildren]*rangesplit.ChildStageCursor
	Certificate *rangesplit.CutoverCertificate
	Children    [autosplit.MaxSplitChildren]*ChildObservation
	Prune       *rangesplit.RetainedPruneCursor
	// Release is read from the same source cut as SourceState. A split
	// completes only once it shows the capture retired and the operation's
	// source sessions released.
	Release SourceRelease

	OlderCatalogDrained      bool
	CatalogDrainCertificate  gateway.ClusterCatalogDrainCertificate
	RetainedPruneCertificate gateway.RetainedPruneCertificate
}

func observationCaptureHead(observed Observation) (uint64, bool) {
	if observed.Capture == nil {
		return observed.CaptureHead, observed.CaptureHead != 0
	}
	head := observed.Capture.Head()
	if observed.CaptureHead != 0 && observed.CaptureHead != head {
		return 0, false
	}
	return head, head != 0
}

// Reconcile proves the one safe next step from independently durable state.
// It performs no I/O, publication, proposal, allocation, or ownership change.
func (plan *Plan) Reconcile(observed Observation) (Action, error) {
	if plan == nil || observed.Catalog == nil {
		return Action{}, ErrInvalidPlan
	}
	catalog, err := plan.catalogStage(observed.Catalog)
	if err != nil {
		rebased, changed, rebaseErr := plan.RebaseUnrelatedCatalog(observed.Catalog)
		if rebaseErr != nil || !changed {
			return Action{}, err
		}
		plan = rebased
		catalog, err = plan.catalogStage(observed.Catalog)
		if err != nil {
			return Action{}, err
		}
	}
	if catalog == catalogTarget {
		return plan.reconcilePublished(&observed)
	}

	if err := plan.validateSourceObservation(observed); err != nil {
		return Action{}, err
	}
	captureHead, hasCapture := observationCaptureHead(observed)
	if !hasCapture {
		return observed.sourceAction(ActionStartCapture), nil
	}
	if captureHead != observed.SourceState.Applied {
		return Action{}, fmt.Errorf("%w: capture head %d differs from source applied %d", ErrTopologyConflict, captureHead, observed.SourceState.Applied)
	}
	if observed.Artifacts == nil {
		return Action{Kind: ActionBuildArtifacts}, nil
	}
	initial, err := plan.partitioner.InitialTailCursor(*observed.Artifacts)
	sourceGeneration := plan.sourceRouteGeneration()
	if err != nil || initial.SourceCoordinates().RouteGeneration != sourceGeneration {
		return Action{}, fmt.Errorf("%w: artifact source generation=%d expected=%d: %w", ErrTopologyConflict, initial.SourceCoordinates().RouteGeneration, sourceGeneration, err)
	}
	if action, ok, err := plan.stageAction(&observed, initial); ok || err != nil {
		return action, err
	}
	if observed.Tail == nil {
		return Action{Kind: ActionCatchUpTail}, nil
	}
	tail := *observed.Tail
	if plan.partitioner.ValidateTailCursor(tail) != nil ||
		tail.SourceCut().Applied < initial.SourceCut().Applied {
		return Action{}, ErrTopologyConflict
	}
	if !tail.Sealed() {
		if captureHead < tail.SourceCut().Applied {
			return Action{}, ErrTopologyConflict
		}
		if captureHead > tail.SourceCut().Applied {
			return Action{Kind: ActionCatchUpTail}, nil
		}
		if !plan.sourceStateMatchesCut(observed.SourceState, tail) {
			return Action{}, ErrTopologyConflict
		}
		if !plan.stagesMatchTail(&observed, tail) {
			return Action{Kind: ActionCatchUpTail}, nil
		}
		if !sourceSessionsEmpty(observed.SourceState) {
			return Action{}, ErrSessionTransferRequired
		}
		return observed.sourceAction(ActionSealSource), nil
	}
	if !plan.stagesMatchTail(&observed, tail) {
		return Action{Kind: ActionCatchUpTail}, nil
	}
	if observed.Certificate == nil {
		if !cutHolds(observed.SourceState, tail.SourceCut(), tail.SourceCoordinates()) {
			return Action{}, ErrTopologyConflict
		}
		return Action{Kind: ActionCertifyCutover}, nil
	}
	certificate := *observed.Certificate
	if plan.partitioner.VerifyCutoverCertificate(certificate) != nil ||
		certificate.SourceCut() != tail.SourceCut() ||
		certificate.SourceCoordinates() != tail.SourceCoordinates() {
		return Action{}, ErrTopologyConflict
	}
	if observed.Prune != nil || !plan.sourceStateAfterCutover(observed.SourceState, certificate) {
		return Action{}, ErrTopologyConflict
	}
	if action, ok, err := plan.childAction(observed, certificate); ok || err != nil {
		return action, err
	}
	if plan.partitioner.ValidatePublicationTransition(
		plan.sourceManifest, plan.targetManifest, plan.planSourceGeneration(), plan.planTargetRouteGeneration(),
		certificate,
	) != nil {
		return Action{}, ErrTopologyConflict
	}
	if !sourceSessionsEmpty(observed.SourceState) {
		return Action{}, ErrSessionTransferRequired
	}
	return Action{Kind: ActionPublishCatalog, CatalogGeneration: plan.next}, nil
}

// reconcilePublished requires evidence of the child cut before allowing
// the old catalog to drain. The source may then be ahead of its cursor by
// one or more entries that the pruner must verify against the capture.
func (p *Plan) reconcilePublished(observed *Observation) (Action, error) {
	if err := p.validatePublishedPreparation(*observed); err != nil {
		return Action{}, err
	}
	if !observed.OlderCatalogDrained {
		return Action{Kind: ActionAwaitCatalogDrain, CatalogGeneration: observed.Catalog.Generation()}, nil
	}
	if err := p.validateSourceObservation(*observed); err != nil {
		return Action{}, err
	}
	step, err := p.retainedSourceStep(*observed)
	if err != nil {
		return Action{}, err
	}
	certificate := *observed.Certificate
	if step == retainedStepPrune {
		if p.sourceStateAheadOfPrune(observed.SourceState, certificate, observed.Prune) {
			head, ok := observationCaptureHead(*observed)
			if !ok || head != observed.SourceState.Applied {
				return Action{}, ErrTopologyConflict
			}
		} else if !p.sourceStateAfterPublication(observed.SourceState, certificate, observed.Prune) ||
			observed.Prune != nil && observed.Prune.Phase() == rangesplit.RetainedPruneComplete {
			return Action{}, ErrTopologyConflict
		}
	} else {
		manifest, ok := observed.Catalog.Manifest(p.source.Distribution)
		if !ok || p.partitioner.ValidateRetainedPruneAuthority(
			manifest, p.planTargetRouteGeneration(), certificate,
		) != nil {
			return Action{}, ErrTopologyConflict
		}
		if step == retainedStepDone {
			return Action{Kind: ActionComplete}, nil
		}
	}
	// Capture retirement and session settlement run under the same
	// committed retained-prune wave as the deletes they follow.
	return observed.sourceAction(ActionPruneRetained), nil
}

func (observed *Observation) sourceAction(kind ActionKind) Action {
	if !sourceLeader(observed.SourceStatus, observed.SourceState) {
		return Action{Kind: ActionAwaitSourceLeader}
	}
	return Action{Kind: kind}
}

func sourceSessionsEmpty(state replicatedstate.State) bool {
	return state.SessionCount == 0 && state.SessionSlotCount == 0
}

type catalogStage uint8

const (
	catalogSource catalogStage = iota + 1
	catalogTarget
)

func (p *Plan) catalogStage(snapshot *gateway.Snapshot) (catalogStage, error) {
	manifest, ok := snapshot.Manifest(p.source.Distribution)
	if !ok {
		return 0, ErrTopologyConflict
	}
	gen := snapshot.Generation()
	if gen == p.current {
		if !manifest.Equal(p.sourceManifest) {
			return 0, ErrTopologyConflict
		}
		return catalogSource, nil
	}
	if gen >= p.planTargetRouteGeneration() &&
		p.partitioner.ValidatePublishedManifestTransition(p.sourceManifest, manifest) == nil &&
		p.publishedSourceRouteMatches(snapshot) {
		return catalogTarget, nil
	}
	return 0, ErrTopologyConflict
}

func (p *Plan) publishedSourceRouteMatches(snapshot *gateway.Snapshot) bool {
	if p == nil || snapshot == nil {
		return false
	}
	if p.sourceAuthority == nil {
		return true
	}
	var endpoints [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	route, replicated := snapshot.ResolveReplicatedRoute(
		p.source.Distribution, p.source.Shard, endpoints[:0],
	)
	if !replicated {
		return false
	}
	retained := p.children[p.retained]
	return route.AllocationGeneration == uint64(retained.AllocationGeneration) &&
		p.sourceAuthority.matchesPublishedRoute(
			&route, uint64(retained.OwnershipEpoch), uint64(p.targetManifest.Version()), p.planTargetRouteGeneration(),
		)
}

func (p *Plan) validateSourceObservation(observed Observation) error {
	state := observed.SourceState
	binding := state.Binding
	if state.Applied == 0 || state.LastTerm == 0 ||
		state.DataChainDigest == ([32]byte{}) || state.LastEntryDigest == ([32]byte{}) ||
		state.SnapshotBaseDigest == ([32]byte{}) ||
		binding.Distribution != string(p.source.Distribution) ||
		binding.Shard != string(p.source.Shard) ||
		binding.AllocationGeneration != uint64(p.source.AllocationGeneration) {
		return ErrTopologyConflict
	}
	initial := p.sourceBindingInitial(binding)
	sealed := p.sourceBindingSealed(binding)
	if !initial && !sealed {
		return fmt.Errorf("%w: source binding is neither initial nor sealed: %+v", ErrTopologyConflict, binding)
	}
	proofSealed := observed.Certificate != nil || observed.Tail != nil && observed.Tail.Sealed()
	if proofSealed && !sealed {
		return ErrTopologyConflict
	}
	return nil
}

func (p *Plan) sourceBindingInitial(binding replicatedstate.Binding) bool {
	if p == nil {
		return false
	}
	routing, generation := uint64(p.source.RoutingVersion), p.planSourceGeneration()
	if p.sourceAuthority != nil {
		if !p.sourceBindingAuthorityMatches(binding) {
			return false
		}
		routing, generation = p.sourceAuthority.Command.RoutingVersion, p.sourceAuthority.Command.RouteGeneration
	}
	return binding.OwnershipEpoch == uint64(p.source.OwnershipEpoch) && binding.RoutingVersion == routing &&
		binding.RouteGeneration == generation && binding.OwnedRange == p.source.Range
}

func (p *Plan) sourceBindingSealed(binding replicatedstate.Binding) bool {
	if p == nil {
		return false
	}
	if p.sourceAuthority != nil && !p.sourceBindingAuthorityMatches(binding) {
		return false
	}
	retained := p.children[p.retained]
	return binding.OwnershipEpoch == uint64(retained.OwnershipEpoch) &&
		binding.RoutingVersion == uint64(p.targetManifest.Version()) &&
		binding.RouteGeneration == p.planTargetRouteGeneration() && binding.OwnedRange == retained.Range
}

func bindingMatchesCoordinates(binding *replicatedstate.Binding, coordinates rangesplit.TailSourceCoordinates) bool {
	return binding.OwnershipEpoch == coordinates.OwnershipEpoch &&
		binding.RoutingVersion == coordinates.RoutingVersion &&
		binding.RouteGeneration == coordinates.RouteGeneration
}

func exactSourceCut(state *replicatedstate.State, cut rangesplit.ChildArtifactSourceCut, coordinates rangesplit.TailSourceCoordinates) bool {
	return state.Applied == cut.Applied && state.LastTerm == cut.Term &&
		state.DataChainDigest == cut.DataChainDigest && state.LastEntryDigest == cut.EntryDigest &&
		state.SnapshotBaseDigest == cut.BaseDigest && bindingMatchesCoordinates(&state.Binding, coordinates)
}

func (p *Plan) sourceStateMatchesCut(state replicatedstate.State, tail rangesplit.TailCursor) bool {
	return exactSourceCut(&state, tail.SourceCut(), tail.SourceCoordinates())
}

func (p *Plan) sourceStateAfterCutover(
	state replicatedstate.State,
	certificate rangesplit.CutoverCertificate,
) bool {
	return state.Binding.OwnedRange == p.children[p.retained].Range &&
		cutHolds(state, certificate.SourceCut(), certificate.SourceCoordinates())
}

// cutHolds reports whether state still stands at a sealed cut. A sealed cut
// holds under a non-data suffix: an entry that applies no data (a leader's
// empty entry, a membership change) advances Applied but leaves the binding
// coordinates, snapshot base, and data chain unchanged, while every data
// mutation advances the data chain. At the cut index the entry must be the
// cut's own entry.
func cutHolds(
	state replicatedstate.State,
	cut rangesplit.ChildArtifactSourceCut,
	coordinates rangesplit.TailSourceCoordinates,
) bool {
	if !bindingMatchesCoordinates(&state.Binding, coordinates) ||
		state.SnapshotBaseDigest != cut.BaseDigest ||
		state.DataChainDigest != cut.DataChainDigest || state.Applied < cut.Applied {
		return false
	}
	if state.Applied == cut.Applied {
		return state.LastTerm == cut.Term && state.LastEntryDigest == cut.EntryDigest
	}
	return state.LastTerm >= cut.Term
}

func (p *Plan) sourceStateAfterPublication(
	state replicatedstate.State,
	certificate rangesplit.CutoverCertificate,
	prune *rangesplit.RetainedPruneCursor,
) bool {
	if prune == nil {
		return p.sourceStateAfterCutover(state, certificate)
	}
	cut := certificate.SourceCut()
	coordinates := certificate.SourceCoordinates()
	return state.Binding.OwnedRange == p.children[p.retained].Range &&
		state.SnapshotBaseDigest == cut.BaseDigest && state.Applied >= cut.Applied &&
		prune.SourceCoordinates() == coordinates && exactSourceCut(&state, prune.SourceCut(), coordinates)
}

func (p *Plan) validatePublishedPreparation(observed Observation) error {
	if observed.Certificate == nil {
		return ErrTopologyConflict
	}
	certificate := *observed.Certificate
	if p.partitioner.ValidatePublicationTransition(
		p.sourceManifest, p.targetManifest, p.planSourceGeneration(), p.planTargetRouteGeneration(), certificate,
	) != nil {
		return ErrTopologyConflict
	}
	if _, ok, err := p.childAction(observed, certificate); ok || err != nil {
		if err != nil {
			return err
		}
		return ErrTopologyConflict
	}
	return nil
}

func sourceLeader(status raftmember.RuntimeStatus, state replicatedstate.State) bool {
	return status.MemberID != 0 && status.MemberID == status.LeaderID &&
		status.RaftState == raft.StateLeader && status.Term != 0 &&
		status.Applied == state.Applied && status.Applied <= status.Commit
}
