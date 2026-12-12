package splitcontroller

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
)

func TestCandidatePlannerSplitFailureBackoffAndBudgetThrash(t *testing.T) {
	validPlan, _, _, _ := testPlan(t)
	budget, err := migrationbudget.NewConcurrencyBudget(migrationbudget.ConcurrencyPolicy{
		MaxClusterSplits:   2,
		MaxPerTableSplits:  1,
		MaxClusterMoves:    2,
		MaxPerNodeMoves:    1,
		MaxTotalOperations: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()

	planner := NewCandidatePlannerWithPolicy(CandidatePlannerPolicy{
		FailureBackoffBaseCuts: 2,
		FailureBackoffMaxCuts:  8,
		CooldownCuts:           3,
		Budget:                 budget,
	})

	failingHot := SplitCandidate{
		Key:         SplitCandidateKey{Distribution: "orders", Shard: "s-hot-fail", Allocation: 1},
		PressurePPM: 990_000,
	}
	sameTable := SplitCandidate{
		Key:         SplitCandidateKey{Distribution: "orders", Shard: "s-orders-2", Allocation: 2},
		PressurePPM: 950_000,
	}
	otherTable := SplitCandidate{
		Key:         SplitCandidateKey{Distribution: "users", Shard: "s-users-1", Allocation: 3},
		PressurePPM: 910_000,
	}

	failCalls := 0
	build := func(_ context.Context, cand SplitCandidate) (*Plan, error) {
		if cand.Key == failingHot.Key {
			failCalls++
			return nil, errors.New("destination stage full")
		}
		return validPlan, nil
	}

	// Cut 1 (gen 10): failingHot fails and enters backoff [1, 3), sameTable wins and holds
	// the per-table "orders" concurrency lease.
	res1, err := planner.PlanNext(t.Context(), 10, 1, []SplitCandidate{failingHot, sameTable, otherTable}, build)
	if err != nil || res1.Selected != validPlan || res1.Candidate.Key != sameTable.Key || res1.Lease == nil {
		t.Fatalf("cut 1 = (%+v, %v), want sameTable with lease", res1, err)
	}
	if failCalls != 1 || !planner.IsBackedOff(2, failingHot.Key) {
		t.Fatalf("expected failingHot backed off at cut 2: failCalls=%d", failCalls)
	}

	// Cut 2 (gen 11 - catalogGeneration bumped by unrelated table!):
	// - failingHot MUST STILL be skipped by cross-generation failure backoff (no retry storm!).
	// - sameTable is cooling AND "orders" per-table cap is held by res1.Lease.
	// - otherTable ("users") MUST still be selected without starvation!
	res2, err := planner.PlanNext(t.Context(), 11, 2, []SplitCandidate{failingHot, sameTable, otherTable}, build)
	if err != nil || res2.Selected != validPlan || res2.Candidate.Key != otherTable.Key || res2.Lease == nil {
		t.Fatalf("cut 2 = (%+v, %v), want otherTable with lease", res2, err)
	}
	if failCalls != 1 {
		t.Fatalf("cross-generation retry storm invoked failingHot %d times, want 1", failCalls)
	}

	// Cluster cap (2) is now full (res1 + res2 leases held): 3rd split must be budget-deferred.
	third := SplitCandidate{
		Key:         SplitCandidateKey{Distribution: "events", Shard: "s-events-1", Allocation: 4},
		PressurePPM: 930_000,
	}
	res3, err := planner.PlanNext(t.Context(), 12, 3, []SplitCandidate{third}, build)
	if err != nil || res3.Selected != nil || len(res3.Skipped) != 1 ||
		!errors.Is(res3.Skipped[0].Err, migrationbudget.ErrClusterConcurrencyLimit) {
		t.Fatalf("cut 3 cluster cap = (%+v, %v)", res3, err)
	}

	res1.Lease.Release()
	res2.Lease.Release()

	// Cut 3 (gen 12): failingHot's 2-cut backoff expired (1+2=3); fails again -> backoff doubles to 4 cuts [3, 7)!
	res4, err := planner.PlanNext(t.Context(), 12, 3, []SplitCandidate{failingHot}, build)
	if err != nil || res4.Selected != nil || failCalls != 2 {
		t.Fatalf("cut 3 retry = (%+v, failCalls=%d, err=%v)", res4, failCalls, err)
	}
	for cut := uint64(4); cut <= 6; cut++ {
		if !planner.IsBackedOff(cut, failingHot.Key) {
			t.Fatalf("expected exponential backoff at cut %d", cut)
		}
		_, _ = planner.PlanNext(t.Context(), 12+cut, cut, []SplitCandidate{failingHot}, build)
	}
	if failCalls != 2 {
		t.Fatalf("failingHot retried during exponential backoff window: failCalls=%d, want 2", failCalls)
	}
}

func TestDirectControllerSplitCooldownBackoffAndBudgetSuppression(t *testing.T) {
	_, base, observer, router, splitRecord := newDirectControllerLoopFixture(t)
	stuck := [32]byte{0x99}
	stuckErr := errors.New("persistent storage read failure")
	readCalls := 0
	directory := &countingMixedDirectory{
		mixedControllerDirectory: &mixedControllerDirectory{
			testControllerCatalog: base,
			ids:                   [][32]byte{stuck, splitRecord.ID},
			errors:                map[[32]byte]error{stuck: stuckErr},
		},
		onRead: func(id [32]byte) {
			if id == stuck {
				readCalls++
			}
		},
	}

	nodeBudget, err := migrationbudget.New(migrationbudget.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer nodeBudget.Close()
	concBudget, err := migrationbudget.NewConcurrencyBudget(migrationbudget.ConcurrencyPolicy{
		MaxClusterSplits:   2,
		MaxPerTableSplits:  2,
		MaxClusterMoves:    2,
		MaxPerNodeMoves:    1,
		MaxTotalOperations: 2,
		NodeBudget:         nodeBudget,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer concBudget.Close()

	controller, err := NewControllerService(directory, observer, router)
	if err != nil {
		t.Fatal(err)
	}
	controller.SetFailureBackoff(2, 8)
	controller.SetConcurrencyBudget(concBudget)

	// Pass 1: stuck fails -> enters 2-pass backoff (next retry at pass 3); healthy splitRecord advances!
	pass1, err := RunDirectControllerPass(t.Context(), directory, controller)
	if !errors.Is(err, stuckErr) || pass1.Triggered != 1 || pass1.Progressed != 1 || readCalls != 1 {
		t.Fatalf("pass 1 = (%+v, readCalls=%d, err=%v)", pass1, readCalls, err)
	}

	// Pass 2: stuck MUST be backoff-skipped (readCalls stays 1!).
	pass2, err := RunDirectControllerPass(t.Context(), directory, controller)
	if err != nil || pass2.BackoffSkipped != 1 || readCalls != 1 {
		t.Fatalf("pass 2 did not skip backed-off split: pass=%+v readCalls=%d err=%v", pass2, readCalls, err)
	}

	// Pass 3: stuck retries (readCalls=2), fails again -> doubles backoff to 4 passes (passes 4..6 skipped!).
	pass3, err := RunDirectControllerPass(t.Context(), directory, controller)
	if !errors.Is(err, stuckErr) || readCalls != 2 {
		t.Fatalf("pass 3 retry = (%+v, readCalls=%d, err=%v)", pass3, readCalls, err)
	}
	for p := 4; p <= 5; p++ {
		pass, passErr := RunDirectControllerPass(t.Context(), directory, controller)
		if passErr != nil || pass.BackoffSkipped != 1 || readCalls != 2 {
			t.Fatalf("pass %d did not honor doubled backoff: pass=%+v readCalls=%d err=%v", p, pass, readCalls, passErr)
		}
	}

	// Pass 6: pause foreground pressure while stuck is still in its 4-pass backoff
	// window -> stuck is backoff-skipped AND healthy splitRecord is budget-deferred!
	nodeBudget.ApplyPressure(migrationbudget.PressureSample{Sequence: 1, Initial: true, QueueCapacity: 10})
	nodeBudget.ApplyPressure(migrationbudget.PressureSample{Sequence: 2, QueueDepth: 10, QueueCapacity: 10})
	nodeBudget.ApplyPressure(migrationbudget.PressureSample{Sequence: 3, QueueDepth: 10, QueueCapacity: 10})
	pausedPass, err := RunDirectControllerPass(t.Context(), directory, controller)
	if err != nil || pausedPass.BackoffSkipped != 1 || pausedPass.BudgetDeferred != 1 || pausedPass.Triggered != 0 || readCalls != 2 {
		t.Fatalf("foreground pressure pause did not defer split cleanly: pass=%+v readCalls=%d err=%v", pausedPass, readCalls, err)
	}

	// Pass 7: doubled 4-pass backoff (3 + 4 = 7) expires and stuck retries once.
	pass7, err := RunDirectControllerPass(t.Context(), directory, controller)
	if !errors.Is(err, stuckErr) || readCalls != 3 || pass7.BudgetDeferred != 1 {
		t.Fatalf("pass 7 backoff expiry = (%+v, readCalls=%d, err=%v)", pass7, readCalls, err)
	}
}

type countingMixedDirectory struct {
	*mixedControllerDirectory
	onRead func([32]byte)
}

func (d *countingMixedDirectory) ReadOperation(ctx context.Context, id [32]byte) (gateway.ReplicatedOperationRecord, error) {
	if d.onRead != nil {
		d.onRead(id)
	}
	return d.mixedControllerDirectory.ReadOperation(ctx, id)
}
