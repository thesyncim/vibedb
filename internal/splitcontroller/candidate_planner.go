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

type candidateSkipEntry struct {
	key SplitCandidateKey
	err error
}

type candidateBackoffState struct {
	key          SplitCandidateKey
	backoffUntil uint64
	failures     uint8
	lastErr      error
}

type candidateCooldownEntry struct {
	key   SplitCandidateKey
	until uint64
}

func findSkipEntry(entries []candidateSkipEntry, key SplitCandidateKey) int {
	for i := range entries {
		if entries[i].key == key {
			return i
		}
	}
	return -1
}

func findBackoffEntry(entries []candidateBackoffState, key SplitCandidateKey) int {
	for i := range entries {
		if entries[i].key == key {
			return i
		}
	}
	return -1
}

func findCooldownEntry(entries []candidateCooldownEntry, key SplitCandidateKey) int {
	for i := range entries {
		if entries[i].key == key {
			return i
		}
	}
	return -1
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
	skipped           []candidateSkipEntry
	backoff           []candidateBackoffState
	cooldownUntil     []candidateCooldownEntry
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
		policy: policy,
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
	planner.skipped = planner.skipped[:0]
	clear(planner.backoff)
	planner.backoff = planner.backoff[:0]
	clear(planner.cooldownUntil)
	planner.cooldownUntil = planner.cooldownUntil[:0]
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
	return findSkipEntry(planner.skipped, key) >= 0
}

// IsBackedOff reports whether key is currently suppressed by failure backoff or
// post-split cooldown at pressureCut.
func (planner *CandidatePlanner) IsBackedOff(pressureCut uint64, key SplitCandidateKey) bool {
	if planner == nil {
		return false
	}
	planner.mu.Lock()
	defer planner.mu.Unlock()
	if idx := findBackoffEntry(planner.backoff, key); idx >= 0 && pressureCut < planner.backoff[idx].backoffUntil {
		return true
	}
	if idx := findCooldownEntry(planner.cooldownUntil, key); idx >= 0 && pressureCut < planner.cooldownUntil[idx].until {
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

func (planner *CandidatePlanner) clearBackoffLocked(key SplitCandidateKey) {
	if idx := findBackoffEntry(planner.backoff, key); idx >= 0 {
		last := len(planner.backoff) - 1
		planner.backoff[idx] = planner.backoff[last]
		planner.backoff[last] = candidateBackoffState{}
		planner.backoff = planner.backoff[:last]
	}
}

func (planner *CandidatePlanner) setCooldownLocked(key SplitCandidateKey, pressureCut uint64) {
	until := uint64(math.MaxUint64)
	if pressureCut <= math.MaxUint64-planner.policy.CooldownCuts {
		until = pressureCut + planner.policy.CooldownCuts
	}
	if idx := findCooldownEntry(planner.cooldownUntil, key); idx >= 0 {
		planner.cooldownUntil[idx].until = until
		return
	}
	planner.cooldownUntil = append(planner.cooldownUntil, candidateCooldownEntry{key: key, until: until})
}

// RecordSplitSuccess clears any accumulated failure backoff for key and arms
// post-split cooldown when CooldownCuts is configured.
func (planner *CandidatePlanner) RecordSplitSuccess(key SplitCandidateKey, pressureCut uint64) {
	if planner == nil {
		return
	}
	planner.mu.Lock()
	defer planner.mu.Unlock()
	planner.clearBackoffLocked(key)
	if planner.policy.CooldownCuts > 0 {
		planner.setCooldownLocked(key, pressureCut)
	}
}

func (planner *CandidatePlanner) recordFailureLocked(key SplitCandidateKey, pressureCut uint64, cause error) uint64 {
	if planner.policy.FailureBackoffBaseCuts == 0 {
		return 0
	}
	idx := findBackoffEntry(planner.backoff, key)
	var st candidateBackoffState
	if idx >= 0 {
		st = planner.backoff[idx]
	} else {
		st.key = key
	}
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
	if idx >= 0 {
		planner.backoff[idx] = st
	} else {
		planner.backoff = append(planner.backoff, st)
	}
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
	if planner.catalogGeneration != catalogGeneration {
		clear(planner.skipped)
		planner.skipped = planner.skipped[:0]
		planner.catalogGeneration = catalogGeneration
	}
	planner.pressureCut = pressureCut
	// Prune expired cooldown entries lazily to keep memory bounded.
	if len(planner.cooldownUntil) > 0 {
		kept := planner.cooldownUntil[:0]
		for i := range planner.cooldownUntil {
			if pressureCut < planner.cooldownUntil[i].until {
				kept = append(kept, planner.cooldownUntil[i])
			}
		}
		clear(planner.cooldownUntil[len(kept):])
		planner.cooldownUntil = kept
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
		if idx := findSkipEntry(planner.skipped, candidate.Key); idx >= 0 {
			result.Skipped = append(result.Skipped, CandidateSkip{
				Candidate: candidate,
				Err:       planner.skipped[idx].err,
			})
			continue
		}
		if idx := findBackoffEntry(planner.backoff, candidate.Key); idx >= 0 && pressureCut < planner.backoff[idx].backoffUntil {
			err := planner.backoff[idx].lastErr
			if err == nil {
				err = ErrInvalidPlan
			}
			result.Skipped = append(result.Skipped, CandidateSkip{
				Candidate: candidate,
				Err:       err,
			})
			continue
		}
		if idx := findCooldownEntry(planner.cooldownUntil, candidate.Key); idx >= 0 && pressureCut < planner.cooldownUntil[idx].until {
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
			planner.clearBackoffLocked(candidate.Key)
			if planner.policy.CooldownCuts > 0 {
				planner.setCooldownLocked(candidate.Key, pressureCut)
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
			if idx := findSkipEntry(planner.skipped, candidate.Key); idx >= 0 {
				planner.skipped[idx].err = err
			} else {
				planner.skipped = append(planner.skipped, candidateSkipEntry{key: candidate.Key, err: err})
			}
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
