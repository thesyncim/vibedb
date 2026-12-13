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

// newLeaderTransferStepFixture is a voter-stage move whose retiring member
// leads and whose target has caught up: Reconcile derives the leader transfer.
func newLeaderTransferStepFixture(t *testing.T) (*Plan, *memoryMoveJournal, *fixedMoveObserver, *moveActionExecutor) {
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
		LeaderStatus:   leaderStatus(plan.RetiringMember(), 9),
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
	return plan, journal, observer, &moveActionExecutor{journal: journal}
}

func transferStepRecord(t *testing.T, journal *memoryMoveJournal, phase uint64) {
	t.Helper()
	if journal.record.State != gateway.ReplicatedOperationRunning ||
		ActionKind(journal.record.Cursor[0]) != ActionTransferLeader || journal.record.Cursor[3] != phase {
		t.Fatalf("transfer record state=%d cursor=%v, want transfer-leader phase %d",
			journal.record.State, journal.record.Cursor, phase)
	}
}

// A transfer the executor reports as accepted while the retiring member still
// leads did not take effect. The step must not record it as applied: it waits
// on a typed barrier with the action still executing, and the next step
// dispatches the same transfer again.
func TestReplicatedMoveTransferWithoutLeaderChangeIsNotApplied(t *testing.T) {
	plan, journal, observer, executor := newLeaderTransferStepFixture(t)
	action, err := ExecuteReplicatedMoveStep(t.Context(), plan.OperationID(), nil, journal, observer, executor)
	barrier, waiting := MoveBarrier(err)
	if action.Kind != ActionTransferLeader || !waiting || barrier.Reason != BarrierLeaderTransferNotEffective ||
		len(executor.calls) != 1 {
		t.Fatalf("ineffective transfer action=%v err=%v calls=%d", action.Kind, err, len(executor.calls))
	}
	transferStepRecord(t, journal, replicaMoveCursorExecuting)

	executor.leadership = observer
	action, err = ExecuteReplicatedMoveStep(t.Context(), plan.OperationID(), nil, journal, observer, executor)
	if err != nil || action.Kind != ActionTransferLeader || len(executor.calls) != 2 ||
		executor.executions[0].Proof != executor.executions[1].Proof {
		t.Fatalf("retried transfer action=%v err=%v calls=%d", action.Kind, err, len(executor.calls))
	}
	transferStepRecord(t, journal, replicaMoveCursorApplied)
}

// A refused or aborted transfer reports its cause through the same barrier.
func TestReplicatedMoveTransferRefusalWaitsOnBarrier(t *testing.T) {
	plan, journal, observer, executor := newLeaderTransferStepFixture(t)
	refused := errors.New("transfer aborted with the source still leading")
	executor.fail = refused
	action, err := ExecuteReplicatedMoveStep(t.Context(), plan.OperationID(), nil, journal, observer, executor)
	barrier, waiting := MoveBarrier(err)
	if action.Kind != ActionTransferLeader || !waiting || barrier.Reason != BarrierLeaderTransferNotEffective ||
		!errors.Is(barrier.Cause, refused) {
		t.Fatalf("refused transfer action=%v err=%v", action.Kind, err)
	}
	transferStepRecord(t, journal, replicaMoveCursorExecuting)
}

// A transfer whose reply was lost but whose leader change is observed took
// effect: the step is applied without another dispatch.
func TestReplicatedMoveTransferObservedLeaderChangeSettlesLostReply(t *testing.T) {
	plan, journal, observer, executor := newLeaderTransferStepFixture(t)
	executor.fail = errors.New("reply lost")
	// The transfer took effect; only its reply was lost.
	moved := leaderStatus(plan.TargetMember(), observer.cut.LeaderStatus.Commit)
	moved.Term = observer.cut.LeaderStatus.Term + 1
	observing := &leaderAfterExecuteObserver{fixedMoveObserver: observer, after: moved, executor: executor}
	action, err := ExecuteReplicatedMoveStep(t.Context(), plan.OperationID(), nil, journal, observing, executor)
	if err != nil || action.Kind != ActionTransferLeader || len(executor.calls) != 1 {
		t.Fatalf("lost-reply transfer action=%v err=%v calls=%d", action.Kind, err, len(executor.calls))
	}
	transferStepRecord(t, journal, replicaMoveCursorApplied)
}

// leaderAfterExecuteObserver reports after as the leader once the executor
// has run.
type leaderAfterExecuteObserver struct {
	*fixedMoveObserver
	after    raftmember.RuntimeStatus
	executor *moveActionExecutor
}

func (observer *leaderAfterExecuteObserver) ObserveReplicaMove(
	ctx context.Context, operation OperationID, record gateway.ReplicatedOperationRecord, plan *Plan,
) (ReplicatedMoveCut, error) {
	if len(observer.executor.calls) != 0 {
		observer.cut.LeaderStatus = observer.after
	}
	return observer.fixedMoveObserver.ObserveReplicaMove(ctx, operation, record, plan)
}
