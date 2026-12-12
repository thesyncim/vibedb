package autosplit

import (
	"math/bits"

	"github.com/thesyncim/vibedb/distribution"
)

// TrackerPolicy controls sustained-evidence admission. WindowCount is bounded
// to 64; RequiredWindows qualifies that many of the last WindowCount windows.
// FailureCooldownWindows and MaxFailureCooldownWindows bound exponential
// backoff after failed or aborted split attempts so a failing range cannot
// retry in a tight storm loop.
type TrackerPolicy struct {
	WindowCount               uint8
	RequiredWindows           uint8
	CooldownWindows           uint16
	MaxBoundaryDrift          uint8
	TriggerPressurePPM        uint64
	FailureCooldownWindows    uint16
	MaxFailureCooldownWindows uint16
}

// DefaultTrackerPolicy returns an asymmetric anti-flap policy: six qualifying
// windows out of eight, followed by an eight-window cooldown and capped
// exponential failure backoff (8, 16, 32, 64, 128 windows).
func DefaultTrackerPolicy() TrackerPolicy {
	return TrackerPolicy{
		WindowCount: 8, RequiredWindows: 6, CooldownWindows: 8,
		MaxBoundaryDrift: 1, TriggerPressurePPM: 900_000,
		FailureCooldownWindows: 8, MaxFailureCooldownWindows: 128,
	}
}

const (
	trackerKindMask    uint8 = 0x03
	trackerFailShift   uint8 = 2
	maxTrackerFailures uint8 = 63
)

// Tracker is the fixed-space sustained-hotness state for one source shard.
// Observe advances exactly one evidence window and reports whether a
// recommendation has qualified now.
type Tracker struct {
	source       SourceIdentity
	lastSequence uint64

	history uint64
	fast    uint64
	slow    uint64

	cooldown     uint16
	unsplittable uint16
	seen         uint8
	anchorBin    uint8
	// kindAndFailures packs RecommendationKind (low 2 bits) and consecutive
	// split failure count (high 6 bits, 0..63) to keep Tracker strictly <=128B.
	kindAndFailures uint8
	stable          bool
	anchorBucket    distribution.KeyspacePoint
}

// TrackerCheckpoint is the complete fixed-size restart image of one sustained
// hotness tracker. It contains only logical evidence-window state: wall-clock
// time never enters split qualification or cooldown decisions.
//
// The checkpoint is intentionally a value rather than an encoded document.
// The replicated controller that owns it remains responsible for binding the
// value to its catalog generation and durable authority revision.
type TrackerCheckpoint struct {
	Source       SourceIdentity
	LastSequence uint64
	History      uint64
	Fast         uint64
	Slow         uint64
	Cooldown     uint16
	Unsplittable uint16
	Seen         uint8
	AnchorBin    uint8
	LastKind     RecommendationKind
	Stable       bool
	AnchorBucket distribution.KeyspacePoint
	Failures     uint8
}

// Checkpoint returns a detached, allocation-free restart image.
func (t *Tracker) Checkpoint() TrackerCheckpoint {
	if t == nil {
		return TrackerCheckpoint{}
	}
	return TrackerCheckpoint{
		Source: t.source, LastSequence: t.lastSequence,
		History: t.history, Fast: t.fast, Slow: t.slow,
		Cooldown: t.cooldown, Unsplittable: t.unsplittable, Seen: t.seen, AnchorBin: t.anchorBin,
		LastKind: t.lastKind(), Stable: t.stable, AnchorBucket: t.anchorBucket,
		Failures: t.failureCount(),
	}
}

// RestoreTracker validates and restores one checkpoint. Empty checkpoints are
// legal and restore the zero tracker. Malformed history, anchors, or source
// identities fail closed instead of manufacturing hotness evidence.
func RestoreTracker(checkpoint TrackerCheckpoint) (Tracker, bool) {
	if checkpoint == (TrackerCheckpoint{}) {
		return Tracker{}, true
	}
	if !checkpoint.Source.valid() || checkpoint.LastSequence == 0 ||
		checkpoint.Seen > 64 || checkpoint.LastKind > RecommendationUnsplittableBucket ||
		checkpoint.Failures > maxTrackerFailures ||
		(checkpoint.Stable && checkpoint.LastKind != RecommendationBinarySplit &&
			checkpoint.LastKind != RecommendationIsolateBucket) ||
		(!checkpoint.Stable && (checkpoint.AnchorBin != 0 ||
			checkpoint.AnchorBucket != (distribution.KeyspacePoint{}) ||
			checkpoint.LastKind != RecommendationNone)) {
		return Tracker{}, false
	}
	if checkpoint.Seen < 64 && checkpoint.History>>checkpoint.Seen != 0 {
		return Tracker{}, false
	}
	return Tracker{
		source: checkpoint.Source, lastSequence: checkpoint.LastSequence,
		history: checkpoint.History, fast: checkpoint.Fast, slow: checkpoint.Slow,
		cooldown: checkpoint.Cooldown, unsplittable: checkpoint.Unsplittable, seen: checkpoint.Seen,
		anchorBin:       checkpoint.AnchorBin,
		kindAndFailures: packKindAndFailures(checkpoint.LastKind, checkpoint.Failures),
		stable:          checkpoint.Stable, anchorBucket: checkpoint.AnchorBucket,
	}, true
}

// Observe consumes one recommendation window. It applies fast (1/2) and slow
// (1/8) fixed-point EWMAs, boundary stability, N-of-M evidence, and cooldown.
// A qualification is admitted immediately; see Qualify for deferral.
func (t *Tracker) Observe(rec Recommendation, policy TrackerPolicy) bool {
	if !t.Qualify(rec, policy) {
		return false
	}
	t.Admit(policy)
	return true
}

// Admit consumes a qualification reported by Qualify: it starts the anti-flap
// cooldown and clears the sustained run. A caller whose scheduler declines a
// qualified source skips Admit, so the retained evidence qualifies again on
// the next contiguous hot window instead of being spent on work never done.
func (t *Tracker) Admit(policy TrackerPolicy) {
	if t == nil {
		return
	}
	if t.cooldown < policy.CooldownWindows {
		t.cooldown = policy.CooldownWindows
	}
	t.history, t.seen = 0, 0
}

// RecordFailure applies capped exponential backoff in logical evidence windows
// after a failed or aborted split attempt on this exact source incarnation. It
// clears sustained evidence and the stability anchor so the range must cool
// down and re-establish sustained load before retrying, preventing tight retry
// storms. It returns the resulting cooldown window count.
func (t *Tracker) RecordFailure(policy TrackerPolicy) uint16 {
	if t == nil {
		return 0
	}
	failures := t.failureCount()
	if failures < maxTrackerFailures {
		failures++
		t.setFailureCount(failures)
	}
	base := policy.FailureCooldownWindows
	if base == 0 {
		base = policy.CooldownWindows
	}
	if base == 0 {
		base = 1
	}
	ceiling := policy.MaxFailureCooldownWindows
	if ceiling == 0 {
		ceiling = max(base*16, 64)
		if ceiling < base {
			ceiling = ^uint16(0)
		}
	}
	if ceiling < base {
		ceiling = base
	}
	delay := uint32(base)
	for step := uint8(1); step < failures && delay < uint32(ceiling); step++ {
		delay <<= 1
	}
	if delay > uint32(ceiling) {
		delay = uint32(ceiling)
	}
	if delay > uint32(^uint16(0)) {
		delay = uint32(^uint16(0))
	}
	if uint16(delay) > t.cooldown {
		t.cooldown = uint16(delay)
	}
	t.resetEvidence()
	return t.cooldown
}

// RecordSuccess clears consecutive split failure backoff for this tracker.
func (t *Tracker) RecordSuccess() {
	if t == nil {
		return
	}
	t.setFailureCount(0)
}

// CooldownRemaining reports remaining anti-flap or failure-backoff windows.
func (t *Tracker) CooldownRemaining() uint16 {
	if t == nil {
		return 0
	}
	return t.cooldown
}

// FailureCount reports consecutive recorded split failures on this incarnation.
func (t *Tracker) FailureCount() uint8 {
	if t == nil {
		return 0
	}
	return t.failureCount()
}

// Qualify advances exactly one evidence window like Observe but does not
// consume a qualification. It is side-effect free beyond that window.
func (t *Tracker) Qualify(rec Recommendation, policy TrackerPolicy) bool {
	if t == nil {
		return false
	}
	policy = normalizeTrackerPolicy(policy)
	if rec.WindowSequence == 0 || !rec.Source.valid() {
		return false
	}
	if t.source != rec.Source {
		// Never combine evidence across a routing generation, ownership epoch,
		// allocation, range, shard, or distribution. Adopt the new source as a
		// fresh window; its sequence belongs to a distinct incarnation.
		*t = Tracker{source: rec.Source}
	} else if t.lastSequence != 0 {
		if rec.WindowSequence <= t.lastSequence {
			// Replayed and regressed evidence cannot advance time, cool down, or
			// alter the current qualification window.
			return false
		}
		if rec.WindowSequence != t.lastSequence+1 {
			// Sustained evidence means contiguous windows. A gap starts a new run,
			// while retaining any active anti-flap cooldown conservatively.
			t.resetEvidence()
			t.unsplittable = 0
		}
	}
	t.lastSequence = rec.WindowSequence
	// The streak counts contiguous evidence windows, never time. Past its
	// fixed width it folds back to UnsplittableStreakPeriod instead of
	// wrapping into a short streak, so a long streak keeps recurring at that
	// period rather than freezing.
	switch {
	case rec.Kind != RecommendationUnsplittableBucket:
		t.unsplittable = 0
	case t.unsplittable == ^uint16(0):
		t.unsplittable = UnsplittableStreakPeriod
	default:
		t.unsplittable++
	}

	qualifies := actionableRecommendation(rec)
	if qualifies && t.stable && !t.sameTarget(rec, policy) {
		// Drift is bounded against the first candidate in the sustained run, not
		// merely the preceding window, so a boundary cannot walk cumulatively.
		t.resetEvidence()
	}
	pressure := rec.CurrentPressurePPM
	if t.seen == 0 {
		t.fast, t.slow = pressure, pressure
	} else {
		t.fast = average(t.fast, pressure)
		t.slow = saturatingAdd(saturatingMul(t.slow, 7), pressure) / 8
	}

	if qualifies {
		if !t.stable {
			t.anchorBin = rec.CandidateBin
			t.anchorBucket = rec.HotBucketStart
			t.setLastKind(rec.Kind)
			t.stable = true
		}
	}

	mask := uint64(1)<<policy.WindowCount - 1
	t.history = (t.history << 1) & mask
	if qualifies {
		t.history |= 1
	} else if t.history == 0 {
		t.clearAnchor()
	}
	if t.seen < policy.WindowCount {
		t.seen++
	}
	if t.cooldown != 0 {
		t.cooldown--
		return false
	}
	if t.seen < policy.WindowCount ||
		uint8(bits.OnesCount64(t.history)) < policy.RequiredWindows ||
		t.fast < policy.TriggerPressurePPM || t.slow < policy.TriggerPressurePPM {
		return false
	}
	return true
}

func (t *Tracker) resetEvidence() {
	t.history = 0
	t.fast = 0
	t.slow = 0
	t.seen = 0
	t.clearAnchor()
}

func (t *Tracker) clearAnchor() {
	t.anchorBin = 0
	t.anchorBucket = distribution.KeyspacePoint{}
	t.setLastKind(RecommendationNone)
	t.stable = false
}

func (t *Tracker) lastKind() RecommendationKind {
	return RecommendationKind(t.kindAndFailures & trackerKindMask)
}

func (t *Tracker) setLastKind(kind RecommendationKind) {
	t.kindAndFailures = (t.kindAndFailures &^ trackerKindMask) | (uint8(kind) & trackerKindMask)
}

func (t *Tracker) failureCount() uint8 {
	return t.kindAndFailures >> trackerFailShift
}

func (t *Tracker) setFailureCount(count uint8) {
	if count > maxTrackerFailures {
		count = maxTrackerFailures
	}
	t.kindAndFailures = (t.kindAndFailures & trackerKindMask) | (count << trackerFailShift)
}

func packKindAndFailures(kind RecommendationKind, failures uint8) uint8 {
	if failures > maxTrackerFailures {
		failures = maxTrackerFailures
	}
	return (uint8(kind) & trackerKindMask) | (failures << trackerFailShift)
}

func (t *Tracker) sameTarget(rec Recommendation, policy TrackerPolicy) bool {
	if rec.Kind != t.lastKind() {
		return false
	}
	switch rec.Kind {
	case RecommendationBinarySplit:
		return distance(rec.CandidateBin, t.anchorBin) <= policy.MaxBoundaryDrift
	case RecommendationIsolateBucket:
		return rec.HotBucketStart == t.anchorBucket
	default:
		return false
	}
}

func actionableRecommendation(rec Recommendation) bool {
	if rec.Reason != ReasonNone || rec.BenefitPPM == 0 {
		return false
	}
	switch rec.Kind {
	case RecommendationBinarySplit:
		return rec.BoundaryCount == 1 && rec.CandidateBin > 0 &&
			rec.CandidateBin < BinCount &&
			rec.Boundaries[0] == boundaryForRange(rec.Source.Range, int(rec.CandidateBin))
	case RecommendationIsolateBucket:
		if !rec.Source.Range.Contains(rec.HotBucketStart) ||
			!distribution.VirtualBucketBoundary(rec.HotBucketStart, rec.Source.BucketBits) ||
			rec.CandidateBin >= BinCount ||
			int(rec.CandidateBin) != binForRange(rec.Source.Range, rec.HotBucketStart) {
			return false
		}
		var boundaries [2]distribution.KeyspacePoint
		count := isolationBoundaries(
			rec.Source.Range, rec.Source.BucketBits, rec.HotBucketStart, &boundaries,
		)
		return count != 0 && rec.BoundaryCount == count && rec.Boundaries == boundaries
	default:
		return false
	}
}

// UnsplittableStreakPeriod is the largest power-of-two streak. A streak longer
// than the counter's width revisits it every UnsplittableStreakPeriod windows.
const UnsplittableStreakPeriod = uint16(1) << 15

// UnsplittableStreak reports how many contiguous windows, ending with the
// latest one, recommended an unsplittable hot bucket, folded into
// [UnsplittableStreakPeriod, 2*UnsplittableStreakPeriod) once it outgrows its
// width. Splitting cannot relieve such a source; only moving replicas can.
func (t *Tracker) UnsplittableStreak() uint16 {
	if t == nil {
		return 0
	}
	return t.unsplittable
}

// Pressures reports the current fast and slow fixed-point EWMAs.
func (t *Tracker) Pressures() (fast, slow uint64) {
	if t == nil {
		return 0, 0
	}
	return t.fast, t.slow
}

func normalizeTrackerPolicy(policy TrackerPolicy) TrackerPolicy {
	if policy.WindowCount == 0 || policy.WindowCount > 64 {
		policy.WindowCount = 8
	}
	if policy.RequiredWindows == 0 || policy.RequiredWindows > policy.WindowCount {
		policy.RequiredWindows = policy.WindowCount
	}
	return policy
}

func distance(a, b uint8) uint8 {
	if a >= b {
		return a - b
	}
	return b - a
}

func average(a, b uint64) uint64 { return (a & b) + ((a ^ b) >> 1) }

func saturatingMul(value, multiplier uint64) uint64 {
	if multiplier != 0 && value > ^uint64(0)/multiplier {
		return ^uint64(0)
	}
	return value * multiplier
}

func saturatingAdd(a, b uint64) uint64 {
	if ^uint64(0)-a < b {
		return ^uint64(0)
	}
	return a + b
}
