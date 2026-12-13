package rebalance

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// ownershipApplyingExecutor applies an executed ownership step to the
// observation the way the group does: the target's binding advances and the
// leader's publication moves past the step. publishErrs fail the next catalog
// publications in order.
type ownershipApplyingExecutor struct {
	*moveActionExecutor
	observer    *fixedMoveObserver
	apply       bool
	publishErrs []error
	// awaitApplies, when set, is the state the target reaches while a
	// catch-up wait runs.
	awaitApplies *replicatedstate.State
	// published, when set, is the catalog every later observation serves once
	// a publication succeeds, as the published head does.
	published *gateway.Snapshot
}

func (executor *ownershipApplyingExecutor) ExecuteReplicaMove(
	ctx context.Context, operation OperationID, plan *Plan, execution ReplicatedMoveExecution,
) error {
	if execution.Action.Kind == ActionPublishCatalog && len(executor.publishErrs) != 0 {
		executor.moveActionExecutor.fail = executor.publishErrs[0]
		executor.publishErrs = executor.publishErrs[1:]
	}
	if err := executor.moveActionExecutor.ExecuteReplicaMove(ctx, operation, plan, execution); err != nil {
		return err
	}
	if execution.Action.Kind == ActionPublishCatalog && executor.published != nil {
		executor.observer.cut.Catalog = executor.published
	}
	if execution.Action.Kind == ActionAwaitCatchUp && executor.awaitApplies != nil {
		cut := &executor.observer.cut
		cut.TargetState = *executor.awaitApplies
		cut.TargetStatus.Applied = cut.TargetState.Applied
		cut.TargetProgress.Match, cut.TargetProgress.Next = cut.TargetState.Applied, cut.TargetState.Applied+1
	}
	if execution.Action.Kind == ActionAdvanceOwnership && executor.apply {
		cut := &executor.observer.cut
		state := cut.TargetState
		state.Binding.OwnershipEpoch++
		state.Binding.RoutingVersion++
		state.Binding.RouteGeneration++
		state.Applied++
		cut.TargetState = state
		cut.Publication.Applied = state.Applied
		cut.LeaderStatus.Applied, cut.LeaderStatus.Commit = state.Applied, state.Applied
		cut.TargetStatus.Applied = state.Applied
		cut.TargetProgress.Match, cut.TargetProgress.Next = state.Applied, state.Applied+1
	}
	return nil
}

func newOwnershipTurnFixture(t *testing.T) (*Plan, *memoryMoveJournal, *fixedMoveObserver, *ownershipApplyingExecutor) {
	t.Helper()
	initial, catalog := moveTestPlan(t)
	plan := bindMoveTestPlan(initial)
	state := plan.baseState
	state.Applied, state.ReplicaSetVersion, state.ConfState = 9, 9, plan.voterConf
	observer := &fixedMoveObserver{cut: ReplicatedMoveCut{Observation: Observation{
		Catalog: catalog,
		Publication: raftmodel.Publication{
			Applied: 9, ReplicaSetVersion: 9, ConfState: plan.voterConf,
		},
		LeaderStatus:   leaderStatus(plan.TargetMember(), 9),
		TargetStatus:   raftmember.RuntimeStatus{MemberID: plan.TargetMember(), Applied: 9},
		TargetState:    state,
		TargetProgress: raftmodel.MemberProgress{Match: 9, Next: 10, RecentActive: true},
		ProgressFound:  true,
	}, SnapshotBase: &replicatedstate.SnapshotBaseCertificate{
		Manifest: replicatedstate.SnapshotArtifactManifest{State: plan.baseState},
		Digest:   plan.baseDigest,
	}}}
	journal := &memoryMoveJournal{}
	record, err := PrepareReplicatedMoveRecord(t.Context(), plan, observer)
	if err != nil {
		t.Fatalf("PrepareReplicatedMoveRecord: %v", err)
	}
	if err = journal.SubmitOperation(t.Context(), record); err != nil {
		t.Fatalf("SubmitOperation: %v", err)
	}
	executor := &ownershipApplyingExecutor{
		moveActionExecutor: &moveActionExecutor{journal: journal}, observer: observer, apply: true,
	}
	return plan, journal, observer, executor
}

func executedKinds(executor *ownershipApplyingExecutor) []ActionKind {
	kinds := make([]ActionKind, 0, len(executor.executions))
	for _, execution := range executor.executions {
		kinds = append(kinds, execution.Action.Kind)
	}
	return kinds
}

// The ownership step fences every statement routed with the previous command
// until the catalog publishes the new route. The controller runs one turn per
// move per pass and starts the next pass only after every move's turn
// returns, so a turn that stopped after the ownership step left this group's
// writes refused for as long as any other group's step took. The turn must
// carry the move through its publication.
func TestReplicatedMoveTurnPublishesCatalogInOwnershipTurn(t *testing.T) {
	plan, journal, _, executor := newOwnershipTurnFixture(t)
	action, err := ExecuteReplicatedMoveTurn(t.Context(), plan.OperationID(), journal, executor.observer, executor)
	kinds := executedKinds(executor)
	if err != nil || action.Kind != ActionPublishCatalog || len(kinds) != 2 ||
		kinds[0] != ActionAdvanceOwnership || kinds[1] != ActionPublishCatalog {
		t.Fatalf("ownership turn action=%v executed=%v err=%v", action.Kind, kinds, err)
	}
	if journal.record.State != gateway.ReplicatedOperationRunning ||
		journal.record.Cursor[3] != replicaMoveCursorApplied ||
		ActionKind(journal.record.Cursor[0]) != ActionPublishCatalog {
		t.Fatalf("publication did not settle in the ownership turn: record=%+v", journal.record)
	}
}

// A publication that loses its compare-and-set to another group's publication
// is re-derived from the new head in the same turn instead of waiting for the
// next pass (and its failure backoff).
func TestReplicatedMoveTurnReresolvesLostPublication(t *testing.T) {
	plan, journal, _, executor := newOwnershipTurnFixture(t)
	executor.publishErrs = []error{errors.Join(errors.New("head advanced"), gateway.ErrReplicatedCatalogConflict)}
	action, err := ExecuteReplicatedMoveTurn(t.Context(), plan.OperationID(), journal, executor.observer, executor)
	kinds := executedKinds(executor)
	if err != nil || action.Kind != ActionPublishCatalog || len(kinds) != 3 ||
		kinds[0] != ActionAdvanceOwnership || kinds[1] != ActionPublishCatalog || kinds[2] != ActionPublishCatalog {
		t.Fatalf("contended publication turn action=%v executed=%v err=%v", action.Kind, kinds, err)
	}
	if ActionKind(journal.record.Cursor[0]) != ActionPublishCatalog || journal.record.Cursor[3] != replicaMoveCursorApplied {
		t.Fatalf("contended publication did not settle: record=%+v", journal.record)
	}
}

// A turn ends without spinning when the step it ran is not yet observable:
// Reconcile derives the applied ownership step again and the next turn
// resumes from a fresh observation. Any other publication failure surfaces.
func TestReplicatedMoveTurnStopsWithoutProgressOrOnFailure(t *testing.T) {
	plan, journal, _, executor := newOwnershipTurnFixture(t)
	executor.apply = false
	action, err := ExecuteReplicatedMoveTurn(t.Context(), plan.OperationID(), journal, executor.observer, executor)
	if kinds := executedKinds(executor); err != nil || action.Kind != ActionAdvanceOwnership || len(kinds) != 1 {
		t.Fatalf("unobserved ownership turn action=%v executed=%v err=%v", action.Kind, kinds, err)
	}

	plan, journal, _, executor = newOwnershipTurnFixture(t)
	failed := errors.New("publication refused")
	executor.publishErrs = []error{failed}
	action, err = ExecuteReplicatedMoveTurn(t.Context(), plan.OperationID(), journal, executor.observer, executor)
	if kinds := executedKinds(executor); !errors.Is(err, failed) || action.Kind != ActionPublishCatalog || len(kinds) != 2 {
		t.Fatalf("failed publication turn action=%v executed=%v err=%v", action.Kind, kinds, err)
	}
}

// A turn that starts inside the window (the leader applied the ownership step
// in an earlier turn, the target has not yet, and the catalog still names the
// previous route) waits for the target and publishes in the same turn: the
// window is keyed on the observed state, not on the action the turn ran.
func TestReplicatedMoveTurnClosesOwnershipWindowOpenedEarlier(t *testing.T) {
	plan, journal, observer, executor := newOwnershipTurnFixture(t)
	executor.apply = false
	if action, err := ExecuteReplicatedMoveTurn(t.Context(), plan.OperationID(), journal, observer, executor); err != nil ||
		action.Kind != ActionAdvanceOwnership {
		t.Fatalf("first turn action=%v err=%v", action.Kind, err)
	}
	// The leader applied the ownership step after the first turn returned;
	// the target has not, so Reconcile derives a catch-up wait first.
	cut := &observer.cut
	applied := cut.TargetState
	applied.Binding.OwnershipEpoch++
	applied.Binding.RoutingVersion++
	applied.Binding.RouteGeneration++
	applied.Applied++
	cut.LeaderState = applied
	cut.Publication.Applied = applied.Applied
	cut.LeaderStatus.Applied, cut.LeaderStatus.Commit = applied.Applied, applied.Applied
	executor.awaitApplies = &applied
	executor.executions = nil
	action, err := ExecuteReplicatedMoveTurn(t.Context(), plan.OperationID(), journal, observer, executor)
	kinds := executedKinds(executor)
	if err != nil || action.Kind != ActionPublishCatalog || len(kinds) != 2 ||
		kinds[0] != ActionAwaitCatchUp || kinds[1] != ActionPublishCatalog {
		t.Fatalf("turn inside the ownership window action=%v executed=%v err=%v", action.Kind, kinds, err)
	}
}

// openOwnershipWindowAtPublication leaves a move where a restart or a refused
// publication leaves it: the group applied the ownership step, the target
// caught up, and the catalog still names the previous route, so the next turn
// derives the publication first.
func openOwnershipWindowAtPublication(
	t *testing.T, plan *Plan, journal *memoryMoveJournal, observer *fixedMoveObserver, executor *ownershipApplyingExecutor,
) {
	t.Helper()
	refused := errors.New("publication refused")
	executor.publishErrs = []error{refused}
	if _, err := ExecuteReplicatedMoveTurn(t.Context(), plan.OperationID(), journal, observer, executor); !errors.Is(err, refused) {
		t.Fatalf("opening turn err=%v, want the refused publication", err)
	}
	observer.cut.LeaderState = observer.cut.TargetState
	executor.executions = nil
}

// The publication closes the window, so a turn that starts at the publication
// ends with it: the steps Reconcile derives after a publication are not part
// of the window and belong to later turns.
func TestReplicatedMoveTurnStartingAtPublicationEndsThere(t *testing.T) {
	plan, journal, observer, executor := newOwnershipTurnFixture(t)
	openOwnershipWindowAtPublication(t, plan, journal, observer, executor)
	published, err := plan.CatalogSnapshot(observer.cut.Catalog)
	if err != nil {
		t.Fatalf("CatalogSnapshot: %v", err)
	}
	executor.published = published
	action, err := ExecuteReplicatedMoveTurn(t.Context(), plan.OperationID(), journal, observer, executor)
	if kinds := executedKinds(executor); err != nil || action.Kind != ActionPublishCatalog ||
		len(kinds) != 1 || kinds[0] != ActionPublishCatalog {
		t.Fatalf("turn starting at the publication action=%v executed=%v err=%v", action.Kind, kinds, err)
	}
}

// A turn that starts at the publication and loses its compare-and-set is still
// inside the window, so it re-derives the publication from the new head in the
// same turn exactly as a publication that follows the ownership step does.
func TestReplicatedMoveTurnReresolvesPublicationLostAtTurnStart(t *testing.T) {
	plan, journal, observer, executor := newOwnershipTurnFixture(t)
	openOwnershipWindowAtPublication(t, plan, journal, observer, executor)
	executor.publishErrs = []error{errors.Join(errors.New("head advanced"), gateway.ErrReplicatedCatalogConflict)}
	action, err := ExecuteReplicatedMoveTurn(t.Context(), plan.OperationID(), journal, observer, executor)
	kinds := executedKinds(executor)
	if err != nil || action.Kind != ActionPublishCatalog || len(kinds) != 2 ||
		kinds[0] != ActionPublishCatalog || kinds[1] != ActionPublishCatalog {
		t.Fatalf("publication lost at turn start action=%v executed=%v err=%v", action.Kind, kinds, err)
	}
	if ActionKind(journal.record.Cursor[0]) != ActionPublishCatalog || journal.record.Cursor[3] != replicaMoveCursorApplied {
		t.Fatalf("publication lost at turn start did not settle: record=%+v", journal.record)
	}
}

// A publication that keeps losing its compare-and-set ends the turn with the
// conflict after a bounded number of attempts instead of spinning.
func TestReplicatedMoveTurnBoundsLostPublications(t *testing.T) {
	plan, journal, _, executor := newOwnershipTurnFixture(t)
	for range 2 * ownershipPublicationSteps {
		executor.publishErrs = append(executor.publishErrs,
			errors.Join(errors.New("head advanced"), gateway.ErrReplicatedCatalogConflict))
	}
	action, err := ExecuteReplicatedMoveTurn(t.Context(), plan.OperationID(), journal, executor.observer, executor)
	kinds := executedKinds(executor)
	if !errors.Is(err, gateway.ErrReplicatedCatalogConflict) || action.Kind != ActionPublishCatalog ||
		len(kinds) != 1+ownershipPublicationSteps {
		t.Fatalf("contended turn action=%v executed=%d err=%v", action.Kind, len(kinds), err)
	}
}
