package rebalanceexec

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rebalance"
	pb "go.etcd.io/raft/v3/raftpb"
)

type backoffTrackingExecutor struct {
	failID   rebalance.OperationID
	failErr  error
	failMode atomic.Bool
	attempts atomic.Int32
}

func (e *backoffTrackingExecutor) ExecuteReplicaMove(
	_ context.Context, op rebalance.OperationID, _ *rebalance.Plan, _ rebalance.ReplicatedMoveExecution,
) error {
	if op == e.failID {
		e.attempts.Add(1)
		if e.failMode.Load() {
			return e.failErr
		}
	}
	return nil
}

func TestControllerMoveFailureBackoffAndConcurrencyBudget(t *testing.T) {
	journal := &moveControllerJournal{records: make(map[[32]byte]gateway.ReplicatedOperationRecord)}
	observer := &parallelMoveTestObserver{cuts: make(map[raftmember.GroupKey]rebalance.ReplicatedMoveCut)}
	publication := raftmodel.Publication{
		Applied: 5, ReplicaSetVersion: 4,
		ConfState: &pb.ConfState{Voters: []uint64{1, 3, 4}},
	}

	makePlan := func(id byte) *rebalance.Plan {
		basePlan, fixture := newExecutorFixture(t)
		req := basePlan.Request()
		req.Group.GroupID[0] = id
		req.Group.ShardIncarnation[0] = id
		plan, err := rebalance.PlanReplicaMove(fixture.cut.Catalog, publication, req)
		if err != nil {
			t.Fatal(err)
		}
		observer.cuts[plan.Group()] = rebalance.ReplicatedMoveCut{
			Observation: rebalance.Observation{
				Catalog: fixture.cut.Catalog, Publication: publication,
				LeaderStatus: leaderStatusForController(1, 5),
			},
		}
		record, err := rebalance.PrepareReplicatedMoveRecord(context.Background(), plan, observer)
		if err != nil {
			t.Fatal(err)
		}
		if err := journal.SubmitOperation(context.Background(), record); err != nil {
			t.Fatal(err)
		}
		return plan
	}

	failingPlan := makePlan(1)
	healthyPlan := makePlan(2)

	failErr := errors.New("target node unreachable")
	exec := &backoffTrackingExecutor{failID: failingPlan.OperationID(), failErr: failErr}
	exec.failMode.Store(true)

	nodeBudget, err := migrationbudget.New(migrationbudget.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer nodeBudget.Close()
	concBudget, err := migrationbudget.NewConcurrencyBudget(migrationbudget.ConcurrencyPolicy{
		MaxClusterSplits:   2,
		MaxPerTableSplits:  1,
		MaxClusterMoves:    4,
		MaxPerNodeMoves:    2,
		MaxTotalOperations: 4,
		NodeBudget:         nodeBudget,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer concBudget.Close()

	controller, err := NewController(journal, journal, observer, exec)
	if err != nil {
		t.Fatal(err)
	}
	controller.SetFailureBackoff(2, 8)
	controller.SetConcurrencyBudget(concBudget)
	controller.SetMaxConcurrentMoves(4)

	// Pass 1: failingPlan fails (enters 2-pass backoff -> skip pass 2, retry pass 3);
	// healthyPlan advances cleanly!
	pass1, err := controller.RunPass(context.Background())
	if !errors.Is(err, failErr) || pass1.Advanced != 1 || exec.attempts.Load() != 1 {
		t.Fatalf("pass 1 = (%+v, attempts=%d, err=%v)", pass1, exec.attempts.Load(), err)
	}

	// Pass 2: failingPlan MUST be skipped by backoff (attempts remains 1!).
	pass2, err := controller.RunPass(context.Background())
	if err != nil || pass2.BackoffSkipped != 1 || exec.attempts.Load() != 1 {
		t.Fatalf("pass 2 did not skip backed-off move: pass=%+v attempts=%d err=%v", pass2, exec.attempts.Load(), err)
	}

	// Pass 3: failingPlan retries (attempts=2), fails again -> backoff doubles to 4 passes (passes 4..6 skipped!).
	pass3, err := controller.RunPass(context.Background())
	if !errors.Is(err, failErr) || exec.attempts.Load() != 2 {
		t.Fatalf("pass 3 = (%+v, attempts=%d, err=%v)", pass3, exec.attempts.Load(), err)
	}
	for p := 4; p <= 6; p++ {
		pass, passErr := controller.RunPass(context.Background())
		if passErr != nil || pass.BackoffSkipped != 1 || exec.attempts.Load() != 2 {
			t.Fatalf("pass %d did not honor doubled backoff: pass=%+v attempts=%d err=%v", p, pass, exec.attempts.Load(), passErr)
		}
	}

	// Foreground pressure pause must defer move execution without marking failures!
	nodeBudget.ApplyPressure(migrationbudget.PressureSample{Sequence: 1, Initial: true, QueueCapacity: 10})
	nodeBudget.ApplyPressure(migrationbudget.PressureSample{Sequence: 2, QueueDepth: 10, QueueCapacity: 10})
	nodeBudget.ApplyPressure(migrationbudget.PressureSample{Sequence: 3, QueueDepth: 10, QueueCapacity: 10})
	exec.failMode.Store(false)
	pausedPass, err := controller.RunPass(context.Background())
	if err != nil || pausedPass.BudgetDeferred != 2 || exec.attempts.Load() != 2 {
		t.Fatalf("pressure pause did not defer moves: pass=%+v attempts=%d err=%v", pausedPass, exec.attempts.Load(), err)
	}

	// Recover pressure -> failingPlan retries on next pass and succeeds cleanly!
	for seq := uint64(4); seq <= 6; seq++ {
		nodeBudget.ApplyPressure(migrationbudget.PressureSample{Sequence: seq, QueueCapacity: 10})
	}
	recoveredPass, err := controller.RunPass(context.Background())
	if err != nil || recoveredPass.Advanced < 1 || exec.attempts.Load() != 3 {
		t.Fatalf("post-recovery pass = (%+v, attempts=%d, err=%v)", recoveredPass, exec.attempts.Load(), err)
	}
	_ = healthyPlan
}
