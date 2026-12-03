package rebalance

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// A dispatched advance-ownership action whose outcome is unknown must be
// retried under the step it was dispatched with. The leader journals the
// action under (operation, kind) and refuses any other step for it as a
// conflict, so a retry under a re-derived step can never settle. A busy group
// briefly shows the target behind the leader's publication between attempts;
// Reconcile then answers await-catch-up, which must not replace the executing
// witness.
func TestReplicatedMoveOwnershipRetryKeepsDispatchedStepAcrossTargetLag(t *testing.T) {
	initial, catalog := moveTestPlan(t)
	plan := bindMoveTestPlan(initial)
	state := plan.baseState
	state.Applied, state.ReplicaSetVersion, state.ConfState = 9, 9, plan.voterConf
	observer := &fixedMoveObserver{cut: ReplicatedMoveCut{Observation: Observation{
		Catalog: catalog,
		Publication: raftmodel.Publication{
			Applied: 9, ReplicaSetVersion: 9, ConfState: plan.voterConf,
		},
		LeaderStatus: leaderStatus(plan.TargetMember(), 9),
		TargetStatus: raftmember.RuntimeStatus{MemberID: plan.TargetMember(), Applied: 9},
		TargetState:  state,
		TargetProgress: raftmodel.MemberProgress{
			Match: 9, Next: 10, RecentActive: true,
		},
		ProgressFound: true,
	}, SnapshotBase: &replicatedstate.SnapshotBaseCertificate{
		Manifest: replicatedstate.SnapshotArtifactManifest{State: plan.baseState},
		Digest:   plan.baseDigest,
	}}}
	journal := &memoryMoveJournal{}
	unknown := errors.New("ownership action outcome is unknown")
	executor := &moveActionExecutor{journal: journal, fail: unknown}
	action, err := ExecuteReplicatedMoveStep(t.Context(), plan.OperationID(), plan, journal, observer, executor)
	if !errors.Is(err, unknown) || action.Kind != ActionAdvanceOwnership || len(executor.executions) != 1 {
		t.Fatalf("first ownership attempt action=%+v executions=%d err=%v", action, len(executor.executions), err)
	}
	dispatched := executor.executions[0]

	// Unrelated writes advance the leader's publication; the target has not
	// applied them yet when the next pass observes.
	observer.cut.Publication.Applied = 12
	observer.cut.LeaderStatus.Applied, observer.cut.LeaderStatus.Commit = 12, 12
	if _, err = ExecuteReplicatedMoveStep(t.Context(), plan.OperationID(), nil, journal, observer, executor); err != nil &&
		!errors.Is(err, ErrReplicatedMove) {
		t.Fatalf("lagging-target pass err=%v", err)
	}

	// The target catches up; ownership has still not applied.
	observer.cut.TargetState.Applied = 12
	observer.cut.TargetStatus.Applied = 12
	observer.cut.TargetProgress.Match, observer.cut.TargetProgress.Next = 12, 13
	action, err = ExecuteReplicatedMoveStep(t.Context(), plan.OperationID(), nil, journal, observer, executor)
	if err != nil || action.Kind != ActionAdvanceOwnership {
		t.Fatalf("caught-up pass action=%+v err=%v", action, err)
	}
	var retries []ReplicatedMoveExecution
	for _, execution := range executor.executions[1:] {
		if execution.Action.Kind == ActionAdvanceOwnership {
			retries = append(retries, execution)
		}
	}
	if len(retries) == 0 {
		t.Fatal("ownership was never retried")
	}
	for _, retry := range retries {
		if retry.Proof != dispatched.Proof || retry.PublicationReplicaSet != dispatched.PublicationReplicaSet {
			t.Fatalf("ownership retried under step %x replica-set %d; dispatched step %x replica-set %d",
				retry.Proof, retry.PublicationReplicaSet, dispatched.Proof, dispatched.PublicationReplicaSet)
		}
	}
	if journal.record.State != gateway.ReplicatedOperationRunning || journal.record.Cursor[3] != replicaMoveCursorApplied {
		t.Fatalf("ownership did not settle: record=%+v", journal.record)
	}
}
