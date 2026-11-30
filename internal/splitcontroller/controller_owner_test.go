package splitcontroller

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/shardcontrol"
	"go.etcd.io/raft/v3"
)

type noSourceOwnerRestore struct{}

func (noSourceOwnerRestore) RestoreSourceOwner(context.Context, *gateway.Snapshot, *Plan, uint64) error {
	return nil
}

// leadershipRestorer records every restore offered; restore, when set, runs
// with the number of offers made so far.
type leadershipRestorer struct {
	owners  []uint64
	restore func(calls int)
}

func (restorer *leadershipRestorer) RestoreSourceOwner(
	_ context.Context, _ *gateway.Snapshot, _ *Plan, owner uint64,
) error {
	restorer.owners = append(restorer.owners, owner)
	if restorer.restore != nil {
		restorer.restore(len(restorer.owners))
	}
	return nil
}

// flowBoundaryFor returns the first real-flow boundary whose action is kind.
func flowBoundaryFor(t *testing.T, kind ActionKind) (*Plan, flowBoundary) {
	t.Helper()
	var plan *Plan
	var found *flowBoundary
	runRealProofFlow(t, func(recorded *Plan, boundary flowBoundary) {
		if found == nil && boundary.action.Kind == kind {
			plan, found = recorded, &boundary
		}
	})
	if found == nil {
		t.Fatalf("flow has no %d boundary", kind)
	}
	return plan, *found
}

type ownerHarness struct {
	journal  *memoryReplicatedOperationJournal
	catalog  *testControllerCatalog
	observer *viewPlanObserver
	router   *frameRecordingRouter
	restorer *leadershipRestorer
	service  *ControllerService
	row      gateway.ReplicatedOperationRecord
}

// newOwnerHarness binds a controller to a row naming action at its phase,
// with the given evidence owner, as a fresh successor would find it.
func newOwnerHarness(t *testing.T, plan *Plan, boundary flowBoundary, action Action, owner uint64) *ownerHarness {
	t.Helper()
	phase, ok := phaseOf(plan, action, boundary.observed)
	if !ok {
		t.Fatalf("action %d has no phase", action.Kind)
	}
	intent, err := AppendPlanIntent(nil, boundary.observed.Catalog, plan)
	if err != nil {
		t.Fatal(err)
	}
	id := [32]byte(plan.OperationID())
	cursor := operationCursor(action, phase, owner)
	row := gateway.ReplicatedOperationRecord{
		ID: id, Kind: gateway.ReplicatedOperationSplit, State: gateway.ReplicatedOperationRunning,
		Revision: 7, CatalogGeneration: boundary.observed.Catalog.Generation(), Cursor: cursor,
		Proof: operationProof(id, cursor), IntentDigest: sha256.Sum256(intent), Intent: intent,
	}
	harness := &ownerHarness{
		journal:  &memoryReplicatedOperationJournal{record: row, present: true},
		observer: &viewPlanObserver{operation: plan.OperationID(), view: testView(boundary.observed)},
		router:   new(frameRecordingRouter), restorer: new(leadershipRestorer), row: row,
	}
	harness.catalog = &testControllerCatalog{memoryReplicatedOperationJournal: harness.journal, catalog: boundary.observed.Catalog}
	harness.service, err = NewControllerService(harness.catalog, harness.observer, harness.router)
	if err != nil {
		t.Fatal(err)
	}
	harness.service.owners = harness.restorer
	return harness
}

func (harness *ownerHarness) pass(t *testing.T) ControllerPass {
	t.Helper()
	pass, err := RunDirectControllerPass(t.Context(), harness.catalog, harness.service)
	if err != nil {
		t.Fatalf("pass=%+v err=%v", pass, err)
	}
	return pass
}

func followerView(observed Observation, member, leader uint64) SourceView {
	observed.SourceStatus.MemberID, observed.SourceStatus.LeaderID = member, leader
	observed.SourceStatus.RaftState = raft.StateFollower
	return SourceView{Observed: observed, Member: member, Leader: leader}
}

func TestOwnerNotLeaderRestoresLeadership(t *testing.T) {
	plan, seal := flowBoundaryFor(t, ActionSealSource)
	harness := newOwnerHarness(t, plan, seal, seal.action, 1)
	// The owner answers as a follower of member 3. The seal needs the leader.
	harness.observer.view = followerView(seal.observed, 1, 3)
	harness.restorer.restore = func(calls int) {
		if calls == 2 {
			// The first offer moved leadership; the second pass finds it back.
			harness.observer.view = testView(seal.observed)
		}
	}
	first := harness.pass(t)
	if first.Barriers[BarrierSourceOwnerNotLeader] != 1 || len(harness.router.sent()) != 0 ||
		len(harness.restorer.owners) != 1 || harness.restorer.owners[0] != 1 {
		t.Fatalf("first pass=%+v frames=%d restores=%v", first, len(harness.router.sent()), harness.restorer.owners)
	}
	second := harness.pass(t)
	action, ok := rowAction(harness.journal.record)
	if second.Barriers != ([BarrierReasonCount]uint16{}) || second.Triggered != 1 || !ok ||
		action.Kind != ActionSealSource || len(harness.router.sent()) != 1 || len(harness.restorer.owners) != 2 ||
		SplitRowOwner(harness.journal.record) != 1 {
		t.Fatalf("restored pass=%+v cursor=%v frames=%d restores=%v",
			second, harness.journal.record.Cursor, len(harness.router.sent()), harness.restorer.owners)
	}
}

func TestOwnerUnreachableWaitsAndResumes(t *testing.T) {
	plan, seal := flowBoundaryFor(t, ActionSealSource)
	harness := newOwnerHarness(t, plan, seal, seal.action, 1)
	// The owner is down: member 3 leads and answers, without the evidence.
	leader := withoutSourceEvidence(seal.observed)
	leader.SourceStatus.MemberID, leader.SourceStatus.LeaderID = 3, 3
	harness.observer.view = testView(leader)
	for pass := 0; pass < 3; pass++ {
		waiting := harness.pass(t)
		if waiting.Barriers[BarrierSourceOwnerUnreachable] != 1 || len(harness.router.sent()) != 0 {
			t.Fatalf("owner down pass %d=%+v frames=%d", pass, waiting, len(harness.router.sent()))
		}
	}
	want := harness.row
	want.Revision++
	want.Cursor[gateway.SplitCursorBarrier] = uint64(BarrierSourceOwnerUnreachable)
	if !harness.journal.record.Equal(want) || len(harness.journal.published) != 1 {
		t.Fatalf("waiting row=%+v rows=%d", harness.journal.record, len(harness.journal.published))
	}
	// The owner returns as leader: the split resumes where it stopped.
	harness.observer.view = testView(seal.observed)
	resumed := harness.pass(t)
	action, ok := rowAction(harness.journal.record)
	if resumed.Triggered != 1 || !ok || action.Kind != ActionSealSource || len(harness.router.sent()) != 1 ||
		harness.journal.record.Cursor[gateway.SplitCursorBarrier] != 0 {
		t.Fatalf("resumed pass=%+v cursor=%v frames=%d", resumed, harness.journal.record.Cursor, len(harness.router.sent()))
	}
	if len(harness.restorer.owners) != 4 {
		t.Fatalf("restore offered %d times, want every pass", len(harness.restorer.owners))
	}
}

func TestSourceEvidenceReadOnlyFromOwner(t *testing.T) {
	plan, snapshot, _, _ := testPlan(t)
	state := testSourceState(plan)
	evidence := func(status raftmember.RuntimeStatus) SourcePlanObservation {
		cut := SourcePlanObservation{State: state, Status: status, CaptureHead: state.Applied}
		cut.Artifacts, cut.Tail = new(rangesplit.ChildArtifactSet), new(rangesplit.TailCursor)
		return cut
	}
	leader := evidence(testLeaderStatus(state))
	owner := evidence(raftmember.RuntimeStatus{MemberID: 2, LeaderID: 1, Term: state.LastTerm,
		Commit: state.Applied, Applied: state.Applied, RaftState: raft.StateFollower})
	catalog := &coherentObserverCatalog{
		memoryReplicatedOperationJournal: new(memoryReplicatedOperationJournal),
		snapshots:                        []*gateway.Snapshot{snapshot},
	}
	client := &coherentObservationClient{members: []SourcePlanObservation{leader, owner}}
	observer, err := NewCoherentPlanObserver(CoherentPlanObserverOptions{
		Catalog: catalog, Observations: client, CatalogDrain: new(coherentDrainAuthority),
		MaxConcurrent: 2, MaxAttempts: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	// The leader carries evidence too, but only the owner's is read.
	view, err := observer.ObservePlan(t.Context(), plan, SourceSelection{Phase: PhaseSeal, Owner: 2})
	if err != nil || view.Member != 2 || view.Leader != 1 || view.Observed.SourceStatus.MemberID != 2 {
		t.Fatalf("owner view member=%d leader=%d err=%v", view.Member, view.Leader, err)
	}
	// Without an answer from the owner, no other member's evidence stands in.
	client.members = []SourcePlanObservation{leader}
	view, err = observer.ObservePlan(t.Context(), plan, SourceSelection{Phase: PhaseSeal, Owner: 2})
	if err != nil || view.Member == 2 {
		t.Fatalf("missing owner view member=%d err=%v", view.Member, err)
	}
	row := gateway.ReplicatedOperationRecord{Kind: gateway.ReplicatedOperationSplit,
		Cursor: operationCursor(Action{Kind: ActionCatchUpTail}, PhaseSeal, 2)}
	if decision, err := Resume(plan, row, view); err != nil || decision.Barrier != BarrierSourceOwnerUnreachable {
		t.Fatalf("missing owner decision=%+v err=%v", decision, err)
	}
}

func TestBuildArtifactsPinsTheCaptureOwner(t *testing.T) {
	plan, build := flowBoundaryFor(t, ActionBuildArtifacts)
	harness := newOwnerHarness(t, plan, build, Action{Kind: ActionStartCapture}, 0)
	harness.pass(t)
	if action, ok := rowAction(harness.journal.record); !ok || action.Kind != ActionBuildArtifacts ||
		SplitRowOwner(harness.journal.record) != build.observed.SourceStatus.MemberID {
		t.Fatalf("artifact cursor=%v", harness.journal.record.Cursor)
	}
	requests, err := openRemoteExecution(harness.journal.record, Action{Kind: ActionBuildArtifacts})
	if err != nil || len(requests) != 1 {
		t.Fatalf("artifact wave requests=%d err=%v", len(requests), err)
	}
	target, err := OpenRemoteActionTarget(requests[0])
	if err != nil || target.Member != SplitRowOwner(harness.journal.record) {
		t.Fatalf("artifact target member=%d err=%v", target.Member, err)
	}
}

func TestSealWaitsForSourceTransactions(t *testing.T) {
	plan, seal := flowBoundaryFor(t, ActionSealSource)
	harness := newOwnerHarness(t, plan, seal, seal.action, 1)
	busy := seal.observed
	busy.SourceState.ActiveTransactionCount = 1
	harness.observer.view = testView(busy)
	waiting := harness.pass(t)
	if waiting.Barriers[BarrierSourceTransactionsActive] != 1 || len(harness.router.sent()) != 0 ||
		len(harness.journal.record.Execution) != 0 {
		t.Fatalf("busy pass=%+v frames=%d", waiting, len(harness.router.sent()))
	}
	harness.observer.view = testView(seal.observed)
	if sealed := harness.pass(t); sealed.Triggered != 1 || len(harness.router.sent()) != 1 {
		t.Fatalf("quiet pass=%+v frames=%d", sealed, len(harness.router.sent()))
	}
}

// A journaled seal the source refuses while a transaction is open waits as
// pending_wave. Once the source applies past the seal's cut, the destination
// answers with a definite Conflict, the wave settles, and the split decides
// again from a fresh observation.
func TestRefusedSealWaveClearsOnceTheSourceMovesOn(t *testing.T) {
	var plan *Plan
	var boundaries []flowBoundary
	runRealProofFlow(t, func(recorded *Plan, boundary flowBoundary) {
		plan = recorded
		boundaries = append(boundaries, boundary)
	})
	seal := -1
	for index := range boundaries {
		if boundaries[index].action.Kind == ActionSealSource {
			seal = index
			break
		}
	}
	if seal < 0 || seal+1 >= len(boundaries) {
		t.Fatal("flow has no seal followed by a later boundary")
	}
	harness := newOwnerHarness(t, plan, boundaries[seal], boundaries[seal].action, 1)
	requests, execution, err := buildRemoteExecution(plan, boundaries[seal].observed, boundaries[seal].action, harness.row.Revision, false)
	if err != nil || len(requests) != 1 {
		t.Fatalf("seal wave requests=%d err=%v", len(requests), err)
	}
	harness.journal.record.Execution, harness.journal.record.ExecutionRevision = execution, harness.row.Revision
	harness.router.fail = errors.New("invalid ownership transition: 1 active transaction(s)")
	for pass := 0; pass < 2; pass++ {
		if waiting := harness.pass(t); waiting.Barriers[BarrierPendingWave] != 1 || harness.journal.record.ExecutionSettled {
			t.Fatalf("refused replay %d pass=%+v", pass, waiting)
		}
	}
	harness.router.fail, harness.router.code = nil, shardcontrol.ResultConflict
	if settled := harness.pass(t); settled.Triggered != 1 || !harness.journal.record.ExecutionSettled {
		t.Fatalf("conflict replay pass=%+v settled=%t", settled, harness.journal.record.ExecutionSettled)
	}
	// The source sealed in the meantime: the next pass reads it and moves on.
	harness.router.code = 0
	harness.observer.view = testView(boundaries[seal+1].observed)
	harness.pass(t)
	if action, ok := rowAction(harness.journal.record); !ok || action != boundaries[seal+1].action ||
		harness.journal.record.Cursor[gateway.SplitCursorBarrier] != 0 {
		t.Fatalf("after settled conflict cursor=%v want %+v", harness.journal.record.Cursor, boundaries[seal+1].action)
	}
}

type fakeSourceOwnerLeadership struct {
	serving   raftservice.ServingState
	probeErr  error
	transfers []uint64
}

func (leadership *fakeSourceOwnerLeadership) Probe(context.Context, raftmember.GroupKey) (raftservice.ServingState, error) {
	return leadership.serving, leadership.probeErr
}

func (leadership *fakeSourceOwnerLeadership) TransferSplitSourceLeadership(
	_ context.Context, _ raftservice.ServingFence, target uint64,
) error {
	leadership.transfers = append(leadership.transfers, target)
	return nil
}

func TestRestoreSourceOwnerTransfersOnlyFromAnotherLeader(t *testing.T) {
	request := SourceOwnerRestore{
		Operation: OperationID{1}, PlanDigest: [32]byte{2}, Owner: 2,
		Group: raftmember.GroupKey{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2},
			TopologyRecoveryEpoch: 1, ShardIncarnation: [16]byte{3}, GroupID: [16]byte{4}},
	}
	opened, err := openSourceOwnerRestore(appendSourceOwnerRestore(nil, request))
	if err != nil || opened != request {
		t.Fatalf("request round trip=%+v err=%v", opened, err)
	}
	for _, check := range []struct {
		name   string
		status raftmember.RuntimeStatus
		err    error
		want   SourceOwnerRestoreResult
	}{
		{"leader hands off", raftmember.RuntimeStatus{MemberID: 3, LeaderID: 3, RaftState: raft.StateLeader}, nil, SourceOwnerRestoreTransferred},
		{"owner leads", raftmember.RuntimeStatus{MemberID: 2, LeaderID: 2, RaftState: raft.StateLeader}, nil, SourceOwnerRestoreIdle},
		{"follower", raftmember.RuntimeStatus{MemberID: 1, LeaderID: 3, RaftState: raft.StateFollower}, nil, SourceOwnerRestoreIdle},
		{"group not hosted", raftmember.RuntimeStatus{}, errors.New("no owner"), SourceOwnerRestoreIdle},
	} {
		leadership := &fakeSourceOwnerLeadership{serving: raftservice.ServingState{Status: check.status}, probeErr: check.err}
		result, err := RestoreSourceOwner(t.Context(), leadership, request)
		transferred := len(leadership.transfers) == 1 && leadership.transfers[0] == 2
		if err != nil || result != check.want || transferred != (check.want == SourceOwnerRestoreTransferred) {
			t.Fatalf("%s result=%d transfers=%v err=%v", check.name, result, leadership.transfers, err)
		}
		response := appendSourceOwnerRestoreResponse(nil, request, result)
		if got, err := openSourceOwnerRestoreResponse(response, request); err != nil || got != result {
			t.Fatalf("%s response=%d err=%v", check.name, got, err)
		}
	}
}
