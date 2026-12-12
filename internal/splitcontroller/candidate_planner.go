package splitcontroller

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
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
// When every candidate was unplannable or budget-deferred, Selected is nil and
// error is nil so the caller can fall through to other splits or replica moves
// instead of starving the pass. When CandidatePlannerPolicy.Budget is configured
// and Selected is non-nil, Lease carries the acquired split permit that the
// caller must Release once the split finishes or aborts.
type CandidatePlanResult struct {
	Selected  *Plan
	Candidate SplitCandidate
	Skipped   []CandidateSkip
	Lease     *migrationbudget.ScopeLease
}

// CandidatePlannerPolicy configures optional cross-generation failure backoff,
// post-split cooldowns, and cluster/per-table concurrency budget enforcement.
// Zero values preserve the default single-generation anti-starvation behavior.
type CandidatePlannerPolicy struct {
	FailureBackoffBaseCuts uint64
	FailureBackoffMaxCuts  uint64
	CooldownCuts           uint64
	Budget                 *migrationbudget.ConcurrencyBudget
}

type candidateBackoffState struct {
	backoffUntil uint64
	failures     uint8
	lastErr      error
}

// CandidatePlanner prevents an unplannable hot shard (one refused before
// admission, e.g. missing schema/placement/capacity/geometry) from starving
// lower-pressure splits and replica moves in the same pressure cut or catalog
// generation.
//
// Once a candidate is refused before admission, it is remembered as skipped
// for the current catalog generation and pressure cut; when either the catalog
// generation changes or Reset is called, the generation-local skip set clears
// automatically so previously unplannable shards are re-evaluated against fresh
// topology. When FailureBackoffBaseCuts is configured, repeated failures also
// engage capped exponential backoff in pressureCut units across catalog
// generations to prevent retry storms in active multi-table clusters.
type CandidatePlanner struct {
	mu                sync.Mutex
	policy            CandidatePlannerPolicy
	catalogGeneration uint64
	pressureCut       uint64
	skipped           map[SplitCandidateKey]error
	backoff           map[SplitCandidateKey]candidateBackoffState
	cooldownUntil     map[SplitCandidateKey]uint64
	orderBuf          []SplitCandidate
}

// NewCandidatePlanner creates an empty anti-starvation split candidate planner.
func NewCandidatePlanner() *CandidatePlanner {
	return NewCandidatePlannerWithPolicy(CandidatePlannerPolicy{})
}

// NewCandidatePlannerWithPolicy creates an anti-starvation split candidate
// planner with optional cross-generation failure backoff, cooldown, and
// cluster/per-table split concurrency budgeting.
func NewCandidatePlannerWithPolicy(policy CandidatePlannerPolicy) *CandidatePlanner {
	return &CandidatePlanner{
		policy:        policy,
		skipped:       make(map[SplitCandidateKey]error),
		backoff:       make(map[SplitCandidateKey]candidateBackoffState),
		cooldownUntil: make(map[SplitCandidateKey]uint64),
	}
}

// Reset clears any cached unplannable candidates, failure backoffs, and
// cooldowns.
func (planner *CandidatePlanner) Reset() {
	if planner == nil {
		return
	}
	planner.mu.Lock()
	clear(planner.skipped)
	clear(planner.backoff)
	clear(planner.cooldownUntil)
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

// IsBackedOff reports whether key is currently suppressed by failure backoff or
// post-split cooldown at pressureCut.
func (planner *CandidatePlanner) IsBackedOff(pressureCut uint64, key SplitCandidateKey) bool {
	if planner == nil {
		return false
	}
	planner.mu.Lock()
	defer planner.mu.Unlock()
	if st, found := planner.backoff[key]; found && pressureCut < st.backoffUntil {
		return true
	}
	if until, found := planner.cooldownUntil[key]; found && pressureCut < until {
		return true
	}
	return false
}

// RecordSplitFailure records a failed or aborted split attempt after planning
// and engages capped exponential backoff in pressureCut units.
func (planner *CandidatePlanner) RecordSplitFailure(key SplitCandidateKey, pressureCut uint64, cause error) uint64 {
	if planner == nil {
		return 0
	}
	planner.mu.Lock()
	defer planner.mu.Unlock()
	return planner.recordFailureLocked(key, pressureCut, cause)
}

// RecordSplitSuccess clears any accumulated failure backoff for key and arms
// post-split cooldown when CooldownCuts is configured.
func (planner *CandidatePlanner) RecordSplitSuccess(key SplitCandidateKey, pressureCut uint64) {
	if planner == nil {
		return
	}
	planner.mu.Lock()
	defer planner.mu.Unlock()
	delete(planner.backoff, key)
	if planner.policy.CooldownCuts > 0 {
		if planner.cooldownUntil == nil {
			planner.cooldownUntil = make(map[SplitCandidateKey]uint64)
		}
		if pressureCut > math.MaxUint64-planner.policy.CooldownCuts {
			planner.cooldownUntil[key] = math.MaxUint64
		} else {
			planner.cooldownUntil[key] = pressureCut + planner.policy.CooldownCuts
		}
	}
}

func (planner *CandidatePlanner) recordFailureLocked(key SplitCandidateKey, pressureCut uint64, cause error) uint64 {
	if planner.policy.FailureBackoffBaseCuts == 0 {
		return 0
	}
	if planner.backoff == nil {
		planner.backoff = make(map[SplitCandidateKey]candidateBackoffState)
	}
	st := planner.backoff[key]
	if st.failures < 16 {
		st.failures++
	}
	base := planner.policy.FailureBackoffBaseCuts
	ceiling := planner.policy.FailureBackoffMaxCuts
	if ceiling < base {
		ceiling = max(base*16, 64)
	}
	delay := base
	for step := uint8(1); step < st.failures && delay < ceiling; step++ {
		if delay > ceiling-delay {
			delay = ceiling
			break
		}
		delay <<= 1
	}
	if delay > ceiling {
		delay = ceiling
	}
	if pressureCut > math.MaxUint64-delay {
		st.backoffUntil = math.MaxUint64
	} else {
		st.backoffUntil = pressureCut + delay
	}
	st.lastErr = cause
	planner.backoff[key] = st
	return delay
}

// PlanNext evaluates candidates in descending pressure order (tie-broken
// deterministically by Distribution, Shard, Allocation) and returns the first
// candidate that build successfully plans before admission.
//
// Candidates already marked unplannable for catalogGeneration, currently under
// failure backoff/cooldown, rejected by the concurrency budget, or refused by
// build with a non-cancellation error are recorded in result.Skipped and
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

	var result CandidatePlanResult
	planner.mu.Lock()
	if planner.skipped == nil {
		planner.skipped = make(map[SplitCandidateKey]error)
	}
	if planner.catalogGeneration != catalogGeneration {
		clear(planner.skipped)
		planner.catalogGeneration = catalogGeneration
	}
	planner.pressureCut = pressureCut
	// Prune expired cooldown/backoff entries lazily to keep memory bounded.
	for key, until := range planner.cooldownUntil {
		if pressureCut >= until {
			delete(planner.cooldownUntil, key)
		}
	}
	if cap(planner.orderBuf) < len(candidates) {
		planner.orderBuf = make([]SplitCandidate, len(candidates))
	} else {
		planner.orderBuf = planner.orderBuf[:len(candidates)]
	}
	copy(planner.orderBuf, candidates)
	slices.SortStableFunc(planner.orderBuf, compareSplitCandidates)

	// Partition into already-skipped vs eligible under a single lock instead of
	// locking/unlocking on every candidate.
	eligible := make([]SplitCandidate, 0, len(planner.orderBuf))
	for _, candidate := range planner.orderBuf {
		if prevErr, alreadySkipped := planner.skipped[candidate.Key]; alreadySkipped {
			result.Skipped = append(result.Skipped, CandidateSkip{
				Candidate: candidate,
				Err:       prevErr,
			})
			continue
		}
		if st, backedOff := planner.backoff[candidate.Key]; backedOff && pressureCut < st.backoffUntil {
			err := st.lastErr
			if err == nil {
				err = ErrInvalidPlan
			}
			result.Skipped = append(result.Skipped, CandidateSkip{
				Candidate: candidate,
				Err:       err,
			})
			continue
		}
		if until, cooling := planner.cooldownUntil[candidate.Key]; cooling && pressureCut < until {
			result.Skipped = append(result.Skipped, CandidateSkip{
				Candidate: candidate,
				Err:       ErrInvalidPlan,
			})
			continue
		}
		eligible = append(eligible, candidate)
	}
	budget := planner.policy.Budget
	planner.mu.Unlock()

	for _, candidate := range eligible {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		var lease *migrationbudget.ScopeLease
		if budget != nil {
			var budgetErr error
			lease, budgetErr = budget.TryAcquireSplit(string(candidate.Key.Distribution))
			if budgetErr != nil {
				result.Skipped = append(result.Skipped, CandidateSkip{
					Candidate: candidate,
					Err:       budgetErr,
				})
				continue
			}
		}

		plan, err := build(ctx, candidate)
		if err == nil && plan != nil {
			planner.mu.Lock()
			delete(planner.backoff, candidate.Key)
			if planner.policy.CooldownCuts > 0 {
				if planner.cooldownUntil == nil {
					planner.cooldownUntil = make(map[SplitCandidateKey]uint64)
				}
				if pressureCut > math.MaxUint64-planner.policy.CooldownCuts {
					planner.cooldownUntil[candidate.Key] = math.MaxUint64
				} else {
					planner.cooldownUntil[candidate.Key] = pressureCut + planner.policy.CooldownCuts
				}
			}
			planner.mu.Unlock()
			result.Selected = plan
			result.Candidate = candidate
			result.Lease = lease
			return result, nil
		}
		if lease != nil {
			lease.Release()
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
		planner.recordFailureLocked(candidate.Key, pressureCut, err)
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
