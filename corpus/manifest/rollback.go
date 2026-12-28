package manifest

import (
	"fmt"
	"maps"
	"math"
	"slices"
)

// PlanRollback builds the roll-forward manifest that republishes the immutable
// closure of the retained earlier generation targetGen under generation
// CurrentGen()+1, tagged with RollbackMeta{RollbackOf: targetGen}.
//
// PlanRollback never moves CURRENT and never reuses a generation number. The
// returned manifest carries no PublishedAtUnix or ManifestSHA256; pass it to
// StageCandidate (to run a promotion gate) or to Publish. Publish re-checks
// that the target is still live, that its digest still matches, and that the
// candidate's closure is identical to the target's.
func (m *Manager) PlanRollback(targetGen uint64) (*GenerationManifest, error) {
	if m == nil || m.closed.Load() {
		return nil, ErrClosed
	}
	if perr := m.checkPoisoned(); perr != nil {
		return nil, perr
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed.Load() {
		return nil, ErrClosed
	}
	cur := m.currentGen
	if cur == 0 {
		return nil, ErrNoGeneration
	}
	if cur == math.MaxUint64 {
		return nil, fmt.Errorf("%w: generation counter exhausted", ErrNonMonotonicGen)
	}
	if targetGen == 0 || targetGen >= cur {
		return nil, fmt.Errorf("%w: target generation %d must be earlier than current generation %d",
			ErrInvalidRollback, targetGen, cur)
	}
	slot, _ := m.gens.Get(targetGen)
	if slot == nil {
		return nil, fmt.Errorf("%w: rollback target generation %d", ErrGenerationNotFound, targetGen)
	}
	plan := slot.manifest.Clone()
	plan.Gen = cur + 1
	plan.PublishedAtUnix = 0
	plan.ManifestSHA256 = ""
	plan.Rollback = &RollbackMeta{
		RollbackOf:           targetGen,
		TargetManifestSHA256: slot.manifest.ManifestSHA256,
	}
	return plan, nil
}

// checkRollbackTarget verifies that cand's rollback metadata names a live
// generation with the recorded digest and an identical artifact closure.
func (m *Manager) checkRollbackTarget(cand *GenerationManifest) error {
	rb := cand.Rollback
	if rb == nil {
		return nil
	}
	m.mu.RLock()
	slot, _ := m.gens.Get(rb.RollbackOf)
	m.mu.RUnlock()
	if slot == nil {
		return fmt.Errorf("%w: %w: target generation %d is not retained",
			ErrInvalidRollback, ErrGenerationNotFound, rb.RollbackOf)
	}
	target := slot.manifest
	if target.ManifestSHA256 != rb.TargetManifestSHA256 {
		return fmt.Errorf("%w: target generation %d digest is %s, rollback records %s",
			ErrInvalidRollback, rb.RollbackOf, target.ManifestSHA256, rb.TargetManifestSHA256)
	}
	if !sameClosure(target, cand) {
		return fmt.Errorf("%w: candidate closure differs from target generation %d",
			ErrInvalidRollback, rb.RollbackOf)
	}
	return nil
}

// sameClosure reports whether a and b pin the same artifacts and carry the
// same aggregate statistics and freshness (everything except the generation
// number, publication time, rollback metadata, and digest).
func sameClosure(a, b *GenerationManifest) bool {
	if a.Base != b.Base || a.LexStats != b.LexStats {
		return false
	}
	if (a.ShadowBitmap == nil) != (b.ShadowBitmap == nil) {
		return false
	}
	if a.ShadowBitmap != nil && *a.ShadowBitmap != *b.ShadowBitmap {
		return false
	}
	return slices.Equal(a.Deltas, b.Deltas) &&
		slices.Equal(a.Sidecars, b.Sidecars) &&
		maps.Equal(a.Freshness, b.Freshness)
}
