package splitcontroller

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
)

func TestCandidatePlannerAntiStarvationSkipsUnplannableHotShard(t *testing.T) {
	validPlan, _, _, _ := testPlan(t)
	planner := NewCandidatePlanner()

	hotUnplannable := SplitCandidate{
		Key:         SplitCandidateKey{Distribution: "users", Shard: "shard-hot-unplannable", Allocation: 1},
		PressurePPM: 990_000,
	}
	secondHot := SplitCandidate{
		Key:         SplitCandidateKey{Distribution: "orders", Shard: "shard-plannable", Allocation: 2},
		PressurePPM: 920_000,
	}
	candidates := []SplitCandidate{secondHot, hotUnplannable}

	var calls []distribution.ShardID
	unplannableErr := errors.Join(ErrInvalidPlan, errors.New("insufficient destination capacity"))
	build := func(_ context.Context, cand SplitCandidate) (*Plan, error) {
		calls = append(calls, cand.Key.Shard)
		if cand.Key == hotUnplannable.Key {
			return nil, unplannableErr
		}
		return validPlan, nil
	}

	// Cut 1 at catalog generation 10: hotUnplannable is evaluated first (higher pressure),
	// fails pre-admission, is skipped, and secondHot is cleanly selected instead of starving!
	res, err := planner.PlanNext(t.Context(), 10, 1, candidates, build)
	if err != nil {
		t.Fatalf("PlanNext cut 1: %v", err)
	}
	if res.Selected != validPlan || res.Candidate.Key != secondHot.Key {
		t.Fatalf("selected = (%v, %+v), want secondHot", res.Selected != nil, res.Candidate)
	}
	if len(res.Skipped) != 1 || res.Skipped[0].Candidate.Key != hotUnplannable.Key || !errors.Is(res.Skipped[0].Err, ErrInvalidPlan) {
		t.Fatalf("skipped = %+v, want hotUnplannable", res.Skipped)
	}
	if len(calls) != 2 || calls[0] != hotUnplannable.Key.Shard || calls[1] != secondHot.Key.Shard {
		t.Fatalf("build calls = %v, want [hotUnplannable, secondHot]", calls)
	}
	if !planner.IsSkipped(10, hotUnplannable.Key) {
		t.Fatal("expected hotUnplannable to remain skipped for catalog generation 10")
	}

	// Cut 2 at the same catalog generation 10: hotUnplannable is skipped immediately
	// without re-invoking build, and secondHot is evaluated directly.
	calls = nil
	res2, err := planner.PlanNext(t.Context(), 10, 2, candidates, build)
	if err != nil || res2.Selected != validPlan || res2.Candidate.Key != secondHot.Key {
		t.Fatalf("PlanNext cut 2 = (%+v, %v)", res2, err)
	}
	if len(calls) != 1 || calls[0] != secondHot.Key.Shard {
		t.Fatalf("cut 2 should skip cached unplannable shard without calling build: calls=%v", calls)
	}

	// If ALL split candidates are unplannable, PlanNext returns (Selected==nil, err==nil)
	// so the caller can fall through to replica moves instead of failing the pass.
	allUnplannable, err := planner.PlanNext(t.Context(), 10, 3, []SplitCandidate{hotUnplannable}, build)
	if err != nil || allUnplannable.Selected != nil || len(allUnplannable.Skipped) != 1 {
		t.Fatalf("all-unplannable cut = (%+v, %v), want nil selected and nil error so moves are not starved", allUnplannable, err)
	}

	// Catalog generation advances to 11: skip set clears and hotUnplannable is re-evaluated!
	if planner.IsSkipped(11, hotUnplannable.Key) {
		t.Fatal("new catalog generation must not inherit prior generation skips")
	}
	calls = nil
	res3, err := planner.PlanNext(t.Context(), 11, 4, candidates, func(_ context.Context, cand SplitCandidate) (*Plan, error) {
		calls = append(calls, cand.Key.Shard)
		return validPlan, nil
	})
	if err != nil || res3.Selected != validPlan || res3.Candidate.Key != hotUnplannable.Key {
		t.Fatalf("generation 11 should re-evaluate hotUnplannable: res=%+v err=%v", res3, err)
	}
	if len(calls) != 1 || calls[0] != hotUnplannable.Key.Shard {
		t.Fatalf("generation 11 calls = %v, want [hotUnplannable]", calls)
	}
}

func TestCandidatePlannerDoesNotCacheCancellation(t *testing.T) {
	planner := NewCandidatePlanner()
	cand := SplitCandidate{
		Key:         SplitCandidateKey{Distribution: "users", Shard: "s1", Allocation: 1},
		PressurePPM: 950_000,
	}
	_, err := planner.PlanNext(t.Context(), 5, 1, []SplitCandidate{cand}, func(context.Context, SplitCandidate) (*Plan, error) {
		return nil, context.DeadlineExceeded
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if planner.IsSkipped(5, cand.Key) {
		t.Fatal("transient deadline cancellation must not mark candidate unplannable")
	}
}
