package splitcontroller

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
)

// SplitCandidateKey uniquely identifies one shard incarnation evaluated as a
// split candidate within a catalog generation / pressure cut.
type SplitCandidateKey struct {
	Distribution distribution.DistributionName
	Shard        distribution.ShardID
	Allocation   distribution.ShardAllocationGeneration
}

// SplitCandidate is one ranked hot-shard split candidate for a pressure cut.
type SplitCandidate struct {
	Key         SplitCandidateKey
	PressurePPM uint64
}

// CandidateSkip records one hot shard that was refused before admission and
// skipped for the current pressure cut / catalog generation.
type CandidateSkip struct {
	Candidate SplitCandidate
	Err       error
}

// CandidatePlanResult is the outcome of evaluating a ranked candidate list.
// When every candidate was unplannable, Selected is nil and error is nil so
// the caller can fall through to other splits or replica moves instead of
// starving the pass.
type CandidatePlanResult struct {
	Selected  *Plan
	Candidate SplitCandidate
	Skipped   []CandidateSkip
}

// CandidatePlanner prevents an unplannable hot shard (one refused before
// admission, e.g. missing schema/placement/capacity/geometry) from starving
// lower-pressure splits and replica moves in the same pressure cut or catalog
// generation.
//
// Once a candidate is refused before admission, it is remembered as skipped
// for the current catalog generation and pressure cut; when either the catalog
// generation changes or Reset is called, the skip set clears automatically so
// previously unplannable shards are re-evaluated against fresh topology.
type CandidatePlanner struct {
	mu                sync.Mutex
	catalogGeneration uint64
	pressureCut       uint64
	skipped           map[SplitCandidateKey]error
}

// NewCandidatePlanner creates an empty anti-starvation split candidate planner.
func NewCandidatePlanner() *CandidatePlanner {
	return &CandidatePlanner{
		skipped: make(map[SplitCandidateKey]error),
	}
}

// Reset clears any cached unplannable candidates.
func (planner *CandidatePlanner) Reset() {
	if planner == nil {
		return
	}
	planner.mu.Lock()
	clear(planner.skipped)
	planner.catalogGeneration = 0
	planner.pressureCut = 0
	planner.mu.Unlock()
}

// IsSkipped reports whether key is currently skipped for catalogGeneration.
func (planner *CandidatePlanner) IsSkipped(catalogGeneration uint64, key SplitCandidateKey) bool {
	if planner == nil {
		return false
	}
	planner.mu.Lock()
	defer planner.mu.Unlock()
	if planner.catalogGeneration != catalogGeneration {
		return false
	}
	_, found := planner.skipped[key]
	return found
}

// PlanNext evaluates candidates in descending pressure order (tie-broken
// deterministically by Distribution, Shard, Allocation) and returns the first
// candidate that build successfully plans before admission.
//
// Candidates already marked unplannable for catalogGeneration (or refused by
// build with a non-cancellation error) are recorded in result.Skipped and
// skipped so the controller evaluates the next candidate rather than starving
// other splits and replica moves.
func (planner *CandidatePlanner) PlanNext(
	ctx context.Context,
	catalogGeneration uint64,
	pressureCut uint64,
	candidates []SplitCandidate,
	build func(context.Context, SplitCandidate) (*Plan, error),
) (CandidatePlanResult, error) {
	if planner == nil || ctx == nil || build == nil || catalogGeneration == 0 {
		return CandidatePlanResult{}, ErrInvalidPlan
	}
	if err := ctx.Err(); err != nil {
		return CandidatePlanResult{}, err
	}

	planner.mu.Lock()
	if planner.skipped == nil {
		planner.skipped = make(map[SplitCandidateKey]error)
	}
	if planner.catalogGeneration != catalogGeneration {
		clear(planner.skipped)
		planner.catalogGeneration = catalogGeneration
	}
	planner.pressureCut = pressureCut
	planner.mu.Unlock()

	ordered := slices.Clone(candidates)
	slices.SortStableFunc(ordered, compareSplitCandidates)

	var result CandidatePlanResult
	for _, candidate := range ordered {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		planner.mu.Lock()
		prevErr, alreadySkipped := planner.skipped[candidate.Key]
		planner.mu.Unlock()
		if alreadySkipped {
			result.Skipped = append(result.Skipped, CandidateSkip{
				Candidate: candidate,
				Err:       prevErr,
			})
			continue
		}

		plan, err := build(ctx, candidate)
		if err == nil && plan != nil {
			result.Selected = plan
			result.Candidate = candidate
			return result, nil
		}
		if err == nil {
			err = ErrInvalidPlan
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return result, err
		}
		planner.mu.Lock()
		if planner.catalogGeneration == catalogGeneration {
			planner.skipped[candidate.Key] = err
		}
		planner.mu.Unlock()
		result.Skipped = append(result.Skipped, CandidateSkip{
			Candidate: candidate,
			Err:       err,
		})
	}
	return result, nil
}

func compareSplitCandidates(left, right SplitCandidate) int {
	if left.PressurePPM != right.PressurePPM {
		if left.PressurePPM > right.PressurePPM {
			return -1
		}
		return 1
	}
	if order := cmp.Compare(left.Key.Distribution, right.Key.Distribution); order != 0 {
		return order
	}
	if order := cmp.Compare(left.Key.Shard, right.Key.Shard); order != 0 {
		return order
	}
	return cmp.Compare(left.Key.Allocation, right.Key.Allocation)
}
