package rebalance

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// A move whose ownership step is next while the group's leader holds an open
// transaction waits on a named barrier: it neither journals the step nor
// proposes the transition the group would refuse. Once the transaction
// settles, the same move proposes the step.
func TestReplicatedMoveOwnershipWaitsForSourceTransactions(t *testing.T) {
	initial, catalog := moveTestPlan(t)
	plan := bindMoveTestPlan(initial)
	state := plan.baseState
	state.Applied, state.ReplicaSetVersion, state.ConfState = 9, 9, plan.voterConf
	busy := state
	busy.ActiveTransactionCount = 1
	observer := &fixedMoveObserver{cut: ReplicatedMoveCut{Observation: Observation{
		Catalog: catalog,
		Publication: raftmodel.Publication{
			Applied: 9, ReplicaSetVersion: 9, ConfState: plan.voterConf,
		},
		LeaderStatus:   leaderStatus(plan.TargetMember(), 9),
		LeaderState:    busy,
		TargetStatus:   raftmember.RuntimeStatus{MemberID: plan.TargetMember(), Applied: 9},
		TargetState:    state,
		TargetProgress: raftmodel.MemberProgress{Match: 9, Next: 10, RecentActive: true},
		ProgressFound:  true,
	}, SnapshotBase: &replicatedstate.SnapshotBaseCertificate{
		Manifest: replicatedstate.SnapshotArtifactManifest{State: plan.baseState},
		Digest:   plan.baseDigest,
	}}}
	journal := &memoryMoveJournal{}
	executor := &moveActionExecutor{journal: journal}

	for pass := range 2 {
		action, err := ExecuteReplicatedMoveStep(
			t.Context(), plan.OperationID(), plan, journal, observer, executor,
		)
		barrier, waiting := MoveBarrier(err)
		if !waiting || !errors.Is(err, ErrMoveWaiting) ||
			barrier.Reason != BarrierSourceTransactionsActive ||
			barrier.Reason.String() != "source_transactions_active" ||
			action.Kind != ActionAdvanceOwnership || len(executor.executions) != 0 ||
			journal.record.State == gateway.ReplicatedOperationRunning {
			t.Fatalf("pass %d: busy group action=%+v executions=%d record=%+v err=%v",
				pass, action, len(executor.executions), journal.record, err)
		}
	}

	observer.cut.LeaderState = state
	action, err := ExecuteReplicatedMoveStep(
		t.Context(), plan.OperationID(), nil, journal, observer, executor,
	)
	if err != nil || action.Kind != ActionAdvanceOwnership || len(executor.executions) != 1 ||
		executor.executions[0].Action.Kind != ActionAdvanceOwnership {
		t.Fatalf("settled group action=%+v executions=%+v err=%v", action, executor.executions, err)
	}
}
